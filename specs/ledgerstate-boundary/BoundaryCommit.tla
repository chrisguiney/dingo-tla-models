-------------------------- MODULE BoundaryCommit --------------------------
(***************************************************************************)
(* The epoch rollover around its transaction: the fences before it, the   *)
(* commit and its callbacks (the ratification job's pinned read), the     *)
(* publish of the new epoch, era, pparams and nonce, the epoch-transition *)
(* event, the first block of the new epoch, and peer rollbacks that may   *)
(* run at any point of it. Mode = "current" is the code at 9c3aae104;      *)
(* Mode = "target" is the plan's boundary.Runner (publish through          *)
(* tip.Store.Publish after the commit, job handoff from the commit hook). *)
(* The phases inside the transaction are BoundaryOrder's.                 *)
(*                                                                         *)
(* Dingo (base 9c3aae104), ledger/state.go processBlocksFromSource:       *)
(*   [C1] 8548-8570 a block past the epoch end sets needsEpochRollover    *)
(*        (9604, 9675); under ls.RLock the loop copies currentEpoch,      *)
(*        currentEra, currentPParams and currentTip.                      *)
(*   [C2] 8707 fenceRewardPrecompute (RewardJob's BFence); 8721           *)
(*        beginTxValidationTransition (the publication fence, M-LEAF).    *)
(*   [C3] 8711-8719 SubmitAsyncDBTxn: the worker pool, no writer mutex,  *)
(*        no tip check (state.go 376-394); only with a pending unticked   *)
(*        Leios closure submitBlockApplyDBTxn (tip check under            *)
(*        transactionEventMutex). 8723-8877 the body: unticked closure,   *)
(*        era authorization, era transitions, then the rollover.          *)
(*   [C4] database/txn.go Commit: the Badger commit, then the AfterCommit *)
(*        callbacks on the committing worker: the ratification job pins  *)
(*        its read (ratification_deferred.go 101-131), compaction is      *)
(*        queued (epochengine/reward_calculation.go 1291). Other ledger   *)
(*        writers commit concurrently (shared commitBarrier, M-WRITE).    *)
(*   [C5] 8878-8893 on error: finishValidationTransition, reject or       *)
(*        complete the read result, return: nothing published.            *)
(*   [C6] 8896-8930 ls.Lock: era transitions, epochCache, currentEpoch,   *)
(*        currentEra, currentPParams, ledgerEpoch, epoch metric; then     *)
(*        publishSnapshotsLocked; ls.Unlock; finishValidationTransition.  *)
(*        The tip (currentTip) is not changed.                            *)
(*   [C7] 8932-8948 Scheduler.ChangeInterval; 8950-9002 EpochTransition   *)
(*        event (only for epoch+1; carries the nonce; the reward          *)
(*        precompute subscriber starts the next round from it,            *)
(*        reward_precompute_schedule.go 93-125; the snapshot manager      *)
(*        logs a conceptual rotation and prunes, snapshot/manager.go      *)
(*        617-664, rotation.go 1121-1145); 9004-9147 HardFork events;     *)
(*        9149-9164 nonce cleanup (own transaction).                      *)
(*   [C8] the next chunk applies the boundary block with the tip check    *)
(*        against currentTip under transactionEventMutex (729-767).       *)
(*   [C9] peer rollback (5506-5703, 4692-5259): holds chainsyncMutex and  *)
(*        the gather lock, which the apply goroutine does not hold during *)
(*        the rollover (the reader holds it only while gathering, 6942-   *)
(*        6975); truncates in its own SubmitAsyncDBTxn (4942) every row   *)
(*        stamped after the point (database/truncate.go 126), so a point  *)
(*        before a boundary's slot removes that boundary; then re-reads    *)
(*        the epochs from the database and publishes them with the new    *)
(*        tip under ls.Lock (5158-5215).                                  *)
(*                                                                         *)
(* Plan (target): ~/Write path.md "Epoch boundary" sequence diagram and   *)
(* ~/Design.md: publish through tip.Store after commit; jobs started      *)
(* through the runners. P6 decision: no new serialization, so the         *)
(* rollover still takes no writer mutex.                                  *)
(*                                                                         *)
(* Abstracted: epochs are integers; one rollover per epoch; the           *)
(* transaction body is one step that commits or aborts; a tip is an       *)
(* epoch plus a version that changes on every block apply and truncation; *)
(* the scheduler, HardFork events and nonce cleanup follow the event in   *)
(* the same order and are not separate steps. A failed boundary block or *)
(* a restart ends the loop (the restart is M-APPLY's). The precompute     *)
(* fence and the ratification record are RewardJob's and GovJob's. No     *)
(* reference implementation rule covers this; properties are UNSOURCED    *)
(* against cardano-node and stated from the code's comments and the plan. *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,         \* "current" or "target"
    Mut,          \* target mutations, one per *Bug.cfg
    K,            \* boundaries the loop crosses
    RB,           \* peer-rollback goroutines, at most one rollback each
    FailAllowed   \* TRUE: a rollover transaction may abort

ASSUME Mode \in {"current", "target"}
ASSUME Mut \subseteq {"PublishBeforeCommit", "HandoffLate", "FenceEarly"}
ASSUME Mode = "current" => Mut = {}

\* In English: "Epoch numbers the model uses."
\* Literally: "0 .. K."
Epochs == 0 .. K

VARIABLES
    lp,     \* the apply goroutine: pc, k (boundaries crossed), n (attempts
            \* started), snap (epoch read), base (tip version read)
    rows,   \* durable: epochs whose boundary rows are committed (0 = genesis)
    tip,    \* durable: [e |-> epoch of the last applied block, v |-> version]
    pub,    \* in-memory published: [e |-> currentEpoch, v |-> tip version]
    fence,  \* the rollover's publication-fence bracket is open
    rb,     \* rollback goroutine -> [pc, p]
    log,    \* observable sequence of [k |-> kind, e |-> epoch, n |-> attempt]
    gh      \* ghosts: committed (epochs), aborted and published (attempts)

vars == <<lp, rows, tip, pub, fence, rb, log, gh>>

\* In English: "The largest number in a non-empty set."
\* Literally: "the n in S with no larger element of S."
Max(S) == CHOOSE n \in S : \A m \in S : m <= n

Init ==
    /\ lp = [pc |-> "l_snap", k |-> 0, n |-> 0, snap |-> 0, base |-> 0]
    /\ rows = {0}
    /\ tip = [e |-> 0, v |-> 0]
    /\ pub = [e |-> 0, v |-> 0]
    /\ fence = FALSE
    /\ rb = [r \in RB |-> [pc |-> "r_start", p |-> 0]]
    /\ log = <<>>
    /\ gh = [committed |-> {0}, aborted |-> {}, published |-> {}]

-----------------------------------------------------------------------------
(* The apply goroutine crossing boundaries.                                *)

\* In English: "[C1] Read the published epoch and tip under the read lock,
\*   or stop after K boundaries."
\* Literally: "pc l_snap; k = K -> l_done; else snap, base from pub and pc
\*   l_fence."
LSnap ==
    /\ lp.pc = "l_snap"
    /\ lp' = IF lp.k >= K THEN [lp EXCEPT !.pc = "l_done"]
             ELSE [lp EXCEPT !.pc = "l_fence", !.n = @ + 1, !.snap = pub.e,
                             !.base = pub.v]
    /\ UNCHANGED <<rows, tip, pub, fence, rb, log, gh>>

\* In English: "[C2] Bump the precompute fence and open the publication-fence
\*   bracket. Under the PublishBeforeCommit mutation the new epoch is
\*   published here."
\* Literally: "pc l_fence -> l_txn, fence TRUE; with the mutation pub.e is
\*   snap+1 and logged."
LFence ==
    /\ lp.pc = "l_fence"
    /\ lp' = [lp EXCEPT !.pc = "l_txn"]
    /\ fence' = TRUE
    /\ IF "PublishBeforeCommit" \in Mut
       THEN /\ pub' = [pub EXCEPT !.e = lp.snap + 1]
            /\ log' = Append(log, [k |-> "publish", e |-> lp.snap + 1, n |-> lp.n])
            /\ gh' = [gh EXCEPT !.published = @ \cup {lp.n}]
       ELSE UNCHANGED <<pub, log, gh>>
    /\ UNCHANGED <<rows, tip, rb>>

\* In English: "[C3][C4] The rollover transaction commits the new epoch's
\*   boundary rows, whatever the durable tip is now (no tip check)."
\* Literally: "pc l_txn -> l_cb; snap+1 joins rows and committed; logged."
LCommit ==
    /\ lp.pc = "l_txn"
    /\ lp' = [lp EXCEPT !.pc = "l_cb"]
    /\ rows' = rows \cup {lp.snap + 1}
    /\ log' = Append(log, [k |-> "commit", e |-> lp.snap + 1, n |-> lp.n])
    /\ gh' = [gh EXCEPT !.committed = @ \cup {lp.snap + 1}]
    /\ UNCHANGED <<tip, pub, fence, rb>>

\* In English: "[C5] The transaction fails: close the bracket and return;
\*   nothing is published and no job starts."
\* Literally: "FailAllowed, pc l_txn -> l_done, fence FALSE, aborted gains
\*   this attempt."
LAbort ==
    /\ FailAllowed
    /\ lp.pc = "l_txn"
    /\ lp' = [lp EXCEPT !.pc = "l_done"]
    /\ fence' = FALSE
    /\ log' = Append(log, [k |-> "abort", e |-> lp.snap + 1, n |-> lp.n])
    /\ gh' = [gh EXCEPT !.aborted = @ \cup {lp.n}]
    /\ UNCHANGED <<rows, tip, pub, rb>>

\* In English: "[C4] The commit callback: the ratification job pins its read
\*   now, on the committing goroutine (unless the HandoffLate mutation
\*   moves it after the next block). Under FenceEarly the bracket closes
\*   here, before the publish."
\* Literally: "pc l_cb -> l_pub; log job unless HandoffLate; fence FALSE
\*   under FenceEarly."
LCallback ==
    /\ lp.pc = "l_cb"
    /\ lp' = [lp EXCEPT !.pc = "l_pub"]
    /\ IF "HandoffLate" \in Mut THEN UNCHANGED log
       ELSE /\ log' = Append(log, [k |-> "job", e |-> lp.snap + 1, n |-> lp.n])
    /\ fence' = IF "FenceEarly" \in Mut THEN FALSE ELSE fence
    /\ UNCHANGED <<rows, tip, pub, rb, gh>>

\* In English: "[C6] Publish the new epoch (with era, pparams and nonce) under
\*   the lock; the published tip is not touched. Current: the ls fields
\*   and publishSnapshotsLocked; target: tip.Store.Publish."
\* Literally: "pc l_pub -> l_fin; pub.e is snap+1 and logged, unless the
\*   PublishBeforeCommit mutation already did it."
LPublish ==
    /\ lp.pc = "l_pub"
    /\ lp' = [lp EXCEPT !.pc = "l_fin"]
    /\ IF "PublishBeforeCommit" \in Mut THEN UNCHANGED <<pub, log, gh>>
       ELSE /\ pub' = [pub EXCEPT !.e = lp.snap + 1]
            /\ log' = Append(log, [k |-> "publish", e |-> lp.snap + 1, n |-> lp.n])
            /\ gh' = [gh EXCEPT !.published = @ \cup {lp.n}]
    /\ UNCHANGED <<rows, tip, fence, rb>>

\* In English: "[C6] finishValidationTransition closes the bracket."
\* Literally: "pc l_fin -> l_evt, fence FALSE."
LFinish ==
    /\ lp.pc = "l_fin"
    /\ lp' = [lp EXCEPT !.pc = "l_evt"]
    /\ fence' = FALSE
    /\ UNCHANGED <<rows, tip, pub, rb, log, gh>>

\* In English: "[C7] The epoch-transition event (the next reward round and
\*   the snapshot manager's rotation hang off it), then the HardFork
\*   events and the nonce cleanup."
\* Literally: "pc l_evt -> l_block; log epoch_evt for snap+1."
LEvent ==
    /\ lp.pc = "l_evt"
    /\ lp' = [lp EXCEPT !.pc = "l_block"]
    /\ log' = Append(log, [k |-> "epoch_evt", e |-> lp.snap + 1, n |-> lp.n])
    /\ UNCHANGED <<rows, tip, pub, fence, rb, gh>>

\* In English: "[C8] The boundary block: applied if the published tip is
\*   still the one the loop read, which moves the durable and published
\*   tip into the new epoch; otherwise the pipeline restarts."
\* Literally: "pc l_block; pub.v = base -> tip and pub.v advance, k+1, pc
\*   l_late under HandoffLate else l_snap; otherwise log restart, l_done."
LBlock ==
    /\ lp.pc = "l_block"
    /\ IF pub.v = lp.base
       THEN /\ tip' = [e |-> lp.snap + 1, v |-> tip.v + 1]
            /\ pub' = [e |-> pub.e, v |-> tip.v + 1]
            /\ lp' = [lp EXCEPT !.k = @ + 1,
                       !.pc = IF "HandoffLate" \in Mut THEN "l_late"
                              ELSE "l_snap"]
            /\ log' = Append(log, [k |-> "block", e |-> lp.snap + 1, n |-> lp.n])
       ELSE /\ lp' = [lp EXCEPT !.pc = "l_done"]
            /\ log' = Append(log, [k |-> "restart", e |-> lp.snap + 1, n |-> lp.n])
            /\ UNCHANGED <<tip, pub>>
    /\ UNCHANGED <<rows, fence, rb, gh>>

\* In English: "HandoffLate mutation: the job pins its read only now, after
\*   the next block committed."
\* Literally: "pc l_late -> l_snap; log job."
LLate ==
    /\ lp.pc = "l_late"
    /\ lp' = [lp EXCEPT !.pc = "l_snap"]
    /\ log' = Append(log, [k |-> "job", e |-> lp.snap + 1, n |-> lp.n])
    /\ UNCHANGED <<rows, tip, pub, fence, rb, gh>>

Loop == LSnap \/ LFence \/ LCommit \/ LAbort \/ LCallback \/ LPublish
        \/ LFinish \/ LEvent \/ LBlock \/ LLate

-----------------------------------------------------------------------------
(* Peer rollbacks.                                                        *)

\* In English: "[C9] A peer rollback either never happens or truncates to a
\*   point inside epoch p, before the durable tip block: every boundary
\*   after p goes, and the tip moves back to p with a new version."
\* Literally: "pc r_start; either r_done, or for some p in 0 .. tip.e:
\*   rows keeps only epochs <= p, tip is [p, v+1], pc r_pub."
RTruncate(r) ==
    /\ rb[r].pc = "r_start"
    /\ \/ /\ rb' = [rb EXCEPT ![r].pc = "r_done"]
          /\ UNCHANGED <<rows, tip, log>>
       \/ \E p \in 0 .. tip.e :
            /\ rows' = {e \in rows : e <= p}
            /\ tip' = [e |-> p, v |-> tip.v + 1]
            /\ rb' = [rb EXCEPT ![r] = [pc |-> "r_pub", p |-> p]]
            /\ log' = Append(log, [k |-> "trunc", e |-> p, n |-> 0])
    /\ UNCHANGED <<lp, pub, fence, gh>>

\* In English: "[C9] Re-read the epochs from the database and publish them
\*   with the new tip."
\* Literally: "pc r_pub -> r_done; pub is the largest row and the durable
\*   tip version."
RPublish(r) ==
    /\ rb[r].pc = "r_pub"
    /\ rb' = [rb EXCEPT ![r].pc = "r_done"]
    /\ pub' = [e |-> Max(rows), v |-> tip.v]
    /\ log' = Append(log, [k |-> "rb_publish", e |-> Max(rows), n |-> 0])
    /\ UNCHANGED <<lp, rows, tip, fence, gh>>

Rollback(r) == RTruncate(r) \/ RPublish(r)

\* In English: "Everything has stopped."
\* Literally: "loop done, every rollback done, nothing changes."
Terminated ==
    /\ lp.pc = "l_done"
    /\ \A r \in RB : rb[r].pc = "r_done"
    /\ UNCHANGED vars

Next == Loop \/ (\E r \in RB : Rollback(r)) \/ Terminated

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Loop) /\ \A r \in RB : WF_vars(Rollback(r))

Perms == Permutations(RB)

-----------------------------------------------------------------------------
(* Properties.                                                             *)

TypeOK ==
    /\ lp.pc \in {"l_snap", "l_fence", "l_txn", "l_cb", "l_pub", "l_fin",
                  "l_evt", "l_block", "l_late", "l_done"}
    /\ lp.k \in 0 .. K
    /\ lp.n \in Nat
    /\ rows \subseteq Epochs
    /\ tip.e \in Epochs /\ pub.e \in Epochs
    /\ fence \in BOOLEAN
    /\ \A r \in RB : rb[r].pc \in {"r_start", "r_pub", "r_done"}

\* In English: "The published epoch was committed by some boundary: no
\*   epoch, era, pparams or nonce is published before its transaction
\*   commits."
\* Literally: "pub.e is in committed."
PubAfterCommit == pub.e \in gh.committed

\* In English: "A rollover attempt whose transaction aborted is never
\*   published (attempts, not epochs: a rollback can make the loop cross
\*   the same boundary again)."
\* Literally: "aborted and published are disjoint."
NoPublishOnAbort == gh.aborted \cap gh.published = {}

\* In English: "The ratification job's read sees the committed boundary and
\*   nothing of the new epoch: each attempt's job pins its read before
\*   that attempt's boundary block commits."
\* Literally: "no job entry of attempt n has a block entry of attempt n
\*   before it."
JobPinned ==
    \A i \in DOMAIN log :
      log[i].k = "job" =>
        ~\E j \in 1 .. i - 1 : log[j].k = "block" /\ log[j].n = log[i].n

\* In English: "The publication-fence bracket is open from before the
\*   transaction until after the publish."
\* Literally: "pc l_txn, l_cb or l_pub implies fence."
FenceBracket == lp.pc \in {"l_txn", "l_cb", "l_pub"} => fence

\* In English: "For each attempt, the event follows the publish, which
\*   follows the commit, and the job pin follows the commit."
\* Literally: "every epoch_evt at i has a publish before it with a commit
\*   before that; every job at i has a commit before it."
EventOrder ==
    \A i \in DOMAIN log :
      /\ log[i].k = "epoch_evt" =>
           \E j \in 1 .. i - 1 :
             /\ log[j] = [log[i] EXCEPT !.k = "publish"]
             /\ \E h \in 1 .. j - 1 : log[h] = [log[i] EXCEPT !.k = "commit"]
      /\ log[i].k = "job" =>
           \E j \in 1 .. i - 1 : log[j] = [log[i] EXCEPT !.k = "commit"]

\* In English: "Nothing is in flight: the loop is between boundaries or
\*   stopped and no rollback is between its truncation and its publish."
\* Literally: "pc l_snap or l_done and every rollback at r_start or r_done."
Quiet == lp.pc \in {"l_snap", "l_done"}
         /\ \A r \in RB : rb[r].pc \in {"r_start", "r_done"}

\* In English: "When nothing is in flight, the published epoch is the
\*   newest durable boundary. Fails today (F-B1): a rollback that truncates
\*   between the rollover's commit and its publish is overwritten by the
\*   rollover's publish."
\* Literally: "Quiet implies pub.e = Max(rows)."
PublishedDurable == Quiet => pub.e = Max(rows)

\* In English: "No boundary row lies beyond the epoch after the durable tip.
\*   Fails today (F-B1): a rollback that truncates before the rollover's
\*   transaction runs lets the rollover commit on top of the truncated
\*   ledger."
\* Literally: "every e in rows is at most tip.e + 1."
RowsOnTip == \A e \in rows : e <= tip.e + 1

\* In English: "Everything stops."
\* Literally: "eventually the loop and every rollback are done."
Terminates == <>(lp.pc = "l_done" /\ \A r \in RB : rb[r].pc = "r_done")
=============================================================================
