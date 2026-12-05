---------------------------- MODULE LedgerWrite ----------------------------
(***************************************************************************)
(* The ledger write path of Dingo: how block-apply chunks, rollbacks and   *)
(* background jobs reach the database, in what order their post-commit     *)
(* steps and events run, and what tip readers see. One spec, three shapes: *)
(* Mode = "current" is the code at ad15becff (the refactor tip, P4 done);  *)
(* Mode = "target" with Plan = "owner" is P6 as the user decided it (the   *)
(* writer owns the mutex, the pool and the post-commit list; other        *)
(* writers keep their own transactions); Plan = "single" is the plan's     *)
(* single writer (every background job and the peer's ledger truncation    *)
(* also go through the writer). Base 9c3aae104 of the first version of     *)
(* this model: see DRIFT.md (W1..W7) for what moved.                       *)
(*                                                                         *)
(* Pin: the tip machine (Plan = "machine") models the P6 writer phase at   *)
(* dingo ledgerstate-writer commit e3846ec09 (R1-R8: the fence is folded   *)
(* into tip.Shell, so production publishes through StartPublish,           *)
(* StartPin and StartTransition; the post-commit steps still run from the  *)
(* database AfterCommit/OnFinish callbacks until R9). Line numbers for the *)
(* machine plan below are of that commit's ledger/state.go unless a file   *)
(* is named. Map of the actions the review changed (DRIFT D78-D81):        *)
(*   PeerStartM, PeerGrantB, PeerPick  state.go 5459-5470 (kind, StartTurn)*)
(*       and 5548-5600 (gather 5560, drain 5595, settle 5599)              *)
(*   PeerIntent, PeerIntentGrant, PeerIntentLeave   settlePriorRollback-   *)
(*       Intent, rollback_intent.go 488-516 (startWrite(Intent) 492)       *)
(*   PeerGather, PeerLockF   blockInsertMutex 5623, generation 5625,       *)
(*       startWriteIn(PeerRewind) 5626, chain truncation 5631              *)
(*   PeerBegin, PeerSub, PeerRefused   transition 4398 and the truncation  *)
(*       job 4891, DatabaseWorkerPool.Submit 330-340, 5708 (error path)    *)
(*   RecovStartM, RecovPick   reconcile 12485 (boundary kind 12478)        *)
(*   RecovGather, RecovInsLock, RecovLockM   gather 12684, drain 12687,    *)
(*       ins 12700, generation 12702, startWriteIn(Reconcile) 12710        *)
(*   RecovFence, RecovBegin, RecovSub   fence 4797 and transition 4889     *)
(*       inside the write turn                                             *)
(*   IntentStart .. IntentLeaveB   rollback_intent.go 193-194, 474-475,    *)
(*       654-655 (withRollbackBoundary(Intent) then startWrite(Intent))    *)
(*   CloseShut, WorkExit   Close state.go 3442, markClosed tip_turns.go    *)
(*       109, DatabaseWorkerPool.Shutdown 820                              *)
(* The other plans (current, owner, single) keep their earlier pins.       *)
(*                                                                         *)
(* Dingo (base 9c3aae104):                                                 *)
(*   [D1] ledger/state.go submitBlockApplyDBTxn 729-767: under             *)
(*        transactionEventMutex, check the in-memory tip and the block,    *)
(*        then submitDBTxnOperation (376-394), which waits for a           *)
(*        DatabaseWorkerPool worker (state.go 175-360; 5 workers, queue    *)
(*        50). In the worker the transaction re-checks the durable tip     *)
(*        (GetTip), runs the chunk body and commits.                       *)
(*   [D2] database/txn.go Commit 1231-1391: writeRetreatingTip, blob       *)
(*        commit, BlobStore.Sync and the metadata commit only when the     *)
(*        transaction holds a metadata store (a ledger-role database has   *)
(*        none since 82f0aff46, so a ledger commit is one Badger commit),  *)
(*        then the AfterCommit callbacks in registration order             *)
(*        (dispatchAfterCommit 945-960), on the committing goroutine,      *)
(*        before Commit returns.                                           *)
(*   [D3] ledger/state.go 10057-10123: after submitBlockApplyDBTxn         *)
(*        returns (mutex released) the chunk goroutine takes ls.Lock,      *)
(*        sets currentTip and calls publishSnapshotsLocked (2737-2770:     *)
(*        consensus pointer, then tip pointer, one generation), then       *)
(*        publishes the tip event with no lock held.                       *)
(*   [D4] ledger/state.go rollbackChainAndStateDeferredDepthIf 5585-5703:  *)
(*        the peer-driven rollback (called with chainsyncMutex held)       *)
(*        takes blockPipelineGatherMutex for the rest of the function,     *)
(*        then chainsyncBlockfetchMutex and transactionEventMutex around   *)
(*        the chain truncation, whose preflight emits the undo events of   *)
(*        the committed blocks above the point; it releases both and only  *)
(*        then rolls the ledger back (rollbackWithBlocks, 4596 ->          *)
(*        rollbackWithBlocksAndIntentOptions 4692-5330): read currentTip,  *)
(*        return if it is the point, take rewardPrecomputeWriteMu to bump  *)
(*        the job fences (4848-4871), SubmitAsyncDBTxn the truncation      *)
(*        (4942), then ls.Lock, currentTip, publishSnapshotsLocked (5161-  *)
(*        5259). No transactionEventMutex around this second half.         *)
(*   [D5] ledger/block_event.go rollbackAppliedStateWithUndo 993-1027,     *)
(*        state.go processChainIteratorRollback 5840-5905 and the          *)
(*        reconciliation rollbacks 12706-12720, 12842-13010: the applied-  *)
(*        state rollback holds transactionEventMutex across the read, the  *)
(*        fence bump, the truncation transaction, the undo events          *)
(*        (emitted after the commit, 4957-4959) and the publish.           *)
(*   [D6] Background writers open their own write transaction on their own *)
(*        goroutine, not through the pool and not under                    *)
(*        transactionEventMutex: reward precompute                         *)
(*        (reward_precompute_schedule.go 356-358) and ratification         *)
(*        (ratification_deferred.go 199-206) hold rewardPrecomputeWriteMu  *)
(*        across theirs; credit compaction (reward_credit_compaction.go    *)
(*        161) holds nothing.                                              *)
(*   [D7] AfterCommit registration order in a chunk transaction: deferred  *)
(*        header marker deletes (chainsync.go 1085, during the block       *)
(*        step), the live-set batch apply (utxo_set.go 490, at the first   *)
(*        staging call: state.go 9945 or delta.go 341), then the           *)
(*        transaction events of each block (delta.go 425, block order;     *)
(*        each publishes ledger.tx then ledger.utxo on ordered lanes,      *)
(*        block_event.go 425-474). Marker deletes are blob-only            *)
(*        transactions of their own and are left out here.                 *)
(*   [D8] ledger/state.go 2203-2242, 7021, 7141: the chain reader gathers  *)
(*        a batch under blockPipelineGatherMutex's read side; blocks       *)
(*        gathered before a rollback takes its write side are applied      *)
(*        afterwards (the documented window at 5395-5410).                 *)
(*                                                                         *)
(*   [D9] (ad15becff) ledger/state.go 1776-1780, 4402-4410, 5386:          *)
(*        rollbackMutex ("rbm") serializes every rollback path (peer,      *)
(*        iterator, reconciliation, recovery); it existed at 9c3aae104 but *)
(*        the first version of this model left it out.                     *)
(*   [D10] (ad15becff) ledger/state.go 2076-2086, 5504-5508;               *)
(*        replay_recovery.go 1118-1133, 1290-1305; fetch_deps.go 266-310:  *)
(*        blockInsertMutex ("ins") replaces chainsyncBlockfetchMutex in the*)
(*        peer rollback and both recovery rewinds: rbm -> fence Begin ->   *)
(*        [gather] -> ins -> transactionEventMutex. Every chain insert     *)
(*        takes ins alone, with the pump's lock released and no pin held.  *)
(*   [D11] (ad15becff) the generation fence (ledger/internal/tip/fence.go; *)
(*        state.go 15219, 2564): Begin is the fence's write side, taken    *)
(*        and dropped, before every durable transition; Publish holds it   *)
(*        exclusively around the two snapshot stores; both wait for every  *)
(*        shared holder (a header pin). A pin holder (header admission:    *)
(*        intake -> pin -> fetch) must never wait for a lock a Begin or    *)
(*        Publish waiter holds. Modelled as the lock "pin" (read side) and *)
(*        the guard Free("pin") (write side, rank "gf").                   *)
(*   [D12] (ad15becff) database/txn.go 1235-1275, 930-1100: Commit        *)
(*        drains OnFinish callbacks ("finish") first, then the AfterCommit *)
(*        callbacks in registration order, on the committing goroutine.    *)
(*                                                                         *)
(* Plan = "machine" models the tip machine of DESIGN-tip-machine.md        *)
(* (sections 1-3, 9) against Dingo 9963ede29 (the programs were re-read at *)
(* that commit; the README lists the three gaps and the one drift, R2):    *)
(*   TurnReq, TakeT      Request and Enter for the boundary turn           *)
(*                       (state.go 4514 withRollbackBoundary, 5500) and    *)
(*                       the write turn (lockTxnEvent: chunk state.go 791, *)
(*                       peer 5647, iterator 5867, reconcile 12569 and     *)
(*                       12723); FIFO grant is the design's choice, the    *)
(*                       code's sync.Mutex barges                          *)
(*   ApplyStep, RecovStep, PeerStep   the Run/Done loop of Commit on the   *)
(*                       caller's goroutine (design section 3, U1); today  *)
(*                       the steps run on the pool worker inside Commit    *)
(*                       (database/txn.go dispatchOnFinish and             *)
(*                       dispatchAfterCommit)                              *)
(*   ApplyLeave, ReleaseT   Leave after the last step (design: Leave is    *)
(*                       refused before stepped)                           *)
(*   PeerStartM, PeerGrantB, RecovStartM, RecovGrantB, ApplyHealGrantB/W   *)
(*                       the rollbacks' waits for their turns              *)
(*   RecovGather, RecovInsLock, RecovLockM   reconcile takes gather, then   *)
(*                       blockInsertMutex, then asks for the write turn    *)
(*                       (state.go 12713, new since ad15becff)             *)
(* The shell's own lock is not modelled: each input is one atomic action.  *)
(*                                                                         *)
(* Features of the machine plan (switches in Mut, not mutations), Dingo    *)
(* 9963ede29 (ad26505b0 differs in ledger/state.go in comments only):      *)
(*   Rollover   a rollover job of the chunk goroutine holds the boundary   *)
(*              turn from admission to publication (state.go 8869-8896:    *)
(*              withRollbackBoundary, the gate opts.gated at 8870, the     *)
(*              boundary transaction through submitBlockApplyDBTxn, then   *)
(*              publishEpochRollover). It is a chunk with no block: label  *)
(*              a_rq, a_rg. One rollover per run, between block 1 and 2.   *)
(*   Seal       Close's first act, markClosed (state.go 4508-4512), takes  *)
(*              the boundary turn, sets the sealed flag and leaves; the    *)
(*              fork switch's preflight refuses when it is set             *)
(*              (fork_candidate.go 104, label p_sealchk). The boundary     *)
(*              Request of a fork switch is refused once sealed             *)
(*              (turns/machine.go Request, ErrSealed; state.go 5444).       *)
(*              The sealed flag is read off the closer's step (Sealed),    *)
(*              not a variable.                                            *)
(*   Close      Q24 against dingo ecf30968c: Seal folded into one         *)
(*              tip.Shell.Close input that takes no turn, refuses every    *)
(*              later top-level request and every queued ticket            *)
(*              (CloseInput, CloseOut), then waits until no turn is held   *)
(*              (CloseDrained); closed is stored after (Stored). A         *)
(*              proposal: at ecf30968c Seal is still the code              *)
(*              (tip_turns.go 109-120, turns/machine.go 176, 262-271).     *)
(*              Q24b (re-read at dingo ledgerstate-writer 8c87b0061, where *)
(*              the same lines hold): LedgerState.Close first stops and    *)
(*              joins the producers, rollback sources before the apply     *)
(*              loop that heals after them (CloseStop, CloseRollbacks,     *)
(*              CloseProducers, ApplyStop), then gives tip.Close its one   *)
(*              input (CloseInput, CloseDrained). The                      *)
(*              mutation TipFirst is the first pass's order (tip.Close     *)
(*              first, the producers stopped after).                       *)
(*   MultiBlock a chunk takes up to BatchMax blocks; its post-commit       *)
(*              steps are in registration order, marker(b1), sets,         *)
(*              events(b1), marker(b2), events(b2) (delta.go 425; D7).     *)
(*                                                                         *)
(* Plan (target): ~/Write path.md "After" and ~/Code rules.md "Locks":     *)
(* one writer owns the serialization mutex and is the only submitter       *)
(* path; post-commit steps are an ordered list on the job; tip.Store       *)
(* Publish is the only publisher; readers use the atomic snapshot.         *)
(*                                                                         *)
(* Goroutines: the chunk-apply goroutine ("apply"), the peer-driven        *)
(* rollback ("peer"), the applied-state rollback ("recov"), background     *)
(* submitters (Submitters), pool workers (Workers), tip readers (Readers), *)
(* the chain ("ext", blocks arrive), the ordered-lane subscriber ("sub")   *)
(* and Close ("closer"). Locks: chainsyncMutex ("intake"),                 *)
(* blockPipelineGatherMutex ("gather"), chainsyncBlockfetchMutex           *)
(* ("fetch"), transactionEventMutex / the writer mutex ("tem"), the        *)
(* embedded RWMutex ("ls", RLock readers in rlocks), rewardPrecomputeWriteMu*)
(* ("fence"), rollbackMutex ("rbm"), blockInsertMutex ("ins") and the      *)
(* generation pin ("pin", held by header admission "hdr").                 *)
(*                                                                         *)
(* Abstracted: one block per chunk; a block's slot is its height; the      *)
(* epoch rollover, Leios closures, deferred header markers and the live    *)
(* set's own store are not modelled (the rollover is a writer job of the   *)
(* chunk goroutine like a chunk without a tip check); the chain iterator's *)
(* own rollback is a heal step that republishes the durable tip; Badger    *)
(* write conflicts are not modelled (no two modelled writers write the     *)
(* same key unguarded); the pool queue never fills (5 workers, queue 50,   *)
(* at most one job per submitter).                                         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,             \* "current" (ad15becff) or "target" (P6)
    Plan,             \* target only: "owner" (ownership only) or "single"
    PeerKind,         \* "peer" (chain-sync rollback) or "replay" (recovery)
    Pin,              \* TRUE: a header admission holds the generation pin
    IntentPending,    \* TRUE: the rollback's preflight finishes an intent
    Mut,              \* set of mutation names, see ASSUME below
    PeerRollback,     \* TRUE: the peer-driven rollback [D4] may run once
    AppliedRollback,  \* TRUE: the applied-state rollback [D5] may run once
    Submitters,       \* background writers [D6] (symmetric)
    Workers,          \* pool workers (symmetric)
    Readers,          \* tip readers
    ReaderMode,       \* "rlock": embedded RWMutex; "atomic": snapshots
    MaxBlocks,        \* blocks the chain receives in all
    MaxJobs,          \* jobs per background submitter
    BatchMax,         \* blocks the reader gathers at once
    LaneCap           \* ordered-lane capacity

ASSUME Mode \in {"current", "target"}
ASSUME Plan \in {"owner", "single", "machine"}
ASSUME PeerKind \in {"peer", "replay"}
ASSUME Mut \subseteq {"PublishBeforeCommit", "PostOrderSwapped",
                      "EventsBeforeCommit", "PostAfterRelease",
                      "BypassWriter", "FenceOutsideWriter",
                      "PublishInWriter", "NoReentry", "ReentryUnlocks",
                      "StepSkipped", "MarkersLast", "FetchNotIns",
                      "InsertNoLock", "InsertUnderWriter",
                      "InsInsideWriter", "PinTakesIns",
                      "LeaveBeforeSteps", "GrantWhileHeld",
                      "GrantDuringCommit", "Barge", "UndoOutsideTurn",
                      "StepsUnacked", "NoBoundary",
                      "PinIgnoresWriters", "HealRecheck",
                      "Rollover", "Seal", "MultiBlock",
                      "RolloverNoBoundary", "RolloverUngated",
                      "SealNoBoundary", "SealNoRequestRefusal", "FlatOrder",
                      "FuseTurn", "HdrFuse",
                      "Broadcast", "WakeTakeLate", "WakeBeforeGrant",
                      "WakeDropped",
                      "ParentRule", "KindMatch", "StaleParent",
                      "LeaveWithChild",
                      "AbandonLate", "IntentUser", "IntentNoBoundary",
                      "GatherUnderWrite", "RecovApplied",
                      "SubmitIgnoresClose",
                      "Close", "CloseKeepsQueue", "CloseNoDrain",
                      "CloseNoRequestRefusal", "TipFirst", "StopNoHeal", "ApplyFirst"}
\* The machine plan models the writer phase P6 as a tip machine: the
\* mutations that route work around or inside the writer mutex do not apply.
ASSUME (Plan = "machine" /\ Mode = "target") =>
          Mut \cap {"BypassWriter", "FenceOutsideWriter", "PublishInWriter",
                    "PostAfterRelease", "InsertUnderWriter", "InsInsideWriter",
                    "PublishBeforeCommit"} = {}
\* The three features and their mutations exist in the machine plan only.
ASSUME Mut \cap {"Rollover", "Seal", "MultiBlock", "RolloverNoBoundary",
                 "RolloverUngated", "SealNoBoundary", "SealNoRequestRefusal",
                 "FlatOrder"} # {}
          => (Plan = "machine" /\ Mode = "target")
ASSUME ReaderMode \in {"rlock", "atomic"}
\* The shell's broadcast wake (Wake below) is a feature of the machine plan.
ASSUME Mut \cap {"Broadcast", "WakeTakeLate", "WakeBeforeGrant", "WakeDropped"}
          # {} => (Plan = "machine" /\ Mode = "target" /\ "Broadcast" \in Mut)

\* The write-turn parent rule (ParentRule) and its three mutations exist in the
\* machine plan only, and a mutation needs the rule it changes.
ASSUME Mut \cap {"ParentRule", "KindMatch", "StaleParent", "LeaveWithChild"}
          # {} => (Plan = "machine" /\ Mode = "target")
ASSUME Mut \cap {"KindMatch", "StaleParent", "LeaveWithChild"} # {}
          => "ParentRule" \in Mut
\* The turn-level features added with the e3846ec09 re-pin exist in the
\* machine plan only: the abandon mutation, the Intent boundary user, the
\* gather-order mutation, the recovery kinds and the close-race mutation.
ASSUME Mut \cap {"AbandonLate", "IntentUser", "IntentNoBoundary",
                 "GatherUnderWrite", "RecovApplied", "SubmitIgnoresClose"}
          # {} => (Plan = "machine" /\ Mode = "target")
ASSUME "IntentNoBoundary" \in Mut => "IntentUser" \in Mut
\* The Close feature (Q24's single tip.Shell.Close, refusal of every later and
\* queued top-level request, wait for the held turns) replaces Seal; its
\* mutations need it. It is modelled for the processes of the Seal configs:
\* not with the Intent user, the fused grant or the broadcast wake (DRIFT).
ASSUME Mut \cap {"Close", "CloseKeepsQueue", "CloseNoDrain",
                 "CloseNoRequestRefusal", "TipFirst", "StopNoHeal", "ApplyFirst"} # {}
          => (Plan = "machine" /\ Mode = "target" /\ "Close" \in Mut)
ASSUME "Close" \in Mut
          => Mut \cap {"Seal", "SealNoBoundary", "SealNoRequestRefusal",
                       "IntentUser", "FuseTurn", "Broadcast"} = {}
ASSUME ~("KindMatch" \in Mut /\ "StaleParent" \in Mut)

\* In English: "The goroutines with a fixed name."
\* Literally: "Named is the set of these six strings."
Named == {"apply", "peer", "recov", "ext", "sub", "closer", "hdr", "intent"}

\* In English: "Every goroutine of the model."
\* Literally: "Procs is the union of Named, Submitters, Workers, Readers."
Procs == Named \cup Submitters \cup Workers \cup Readers

\* In English: "The locks, and their place in the plan's lock order
\* (outermost first); "db" is waiting for a pool worker, which sits just
\* inside the writer mutex."
\* Literally: "Locks is the set of six names; Rank maps each lock name,
\* and db, to a number."
Locks == {"intake", "rbm", "gather", "pin", "ins", "fetch", "tem", "ls",
          "fence"}
\* In English: "The rank of each lock in the plan's order; "db" is waiting
\*   for a pool worker, just inside the writer."
\* Literally: "a record from lock names, and db, to numbers."
Rank == [intake |-> 10, rbm |-> 12, gather |-> 15, pin |-> 17, ins |-> 18,
         fetch |-> 20, tem |-> 30, db |-> 35, ls |-> 50, gf |-> 55,
         fence |-> 60]

\* In English: "A worker with no job."
\* Literally: "the record with kind none."
NoJob == [kind |-> "none"]

VARIABLES
    pc,        \* goroutine -> step label
    chain,     \* the primary chain: a sequence of block ids by height
    nextId,    \* the next fresh block id
    dur,       \* the durable ledger: blocks the ledger has committed
    cur,       \* LedgerState.currentTip, as the block sequence it ends
    gen,       \* snapshotGenerationCounter
    csnap,     \* generation of the published consensus snapshot
    tsnap,     \* published tip snapshot: [gen, tip]
    pubSet,    \* every tip ever fully published
    owner,     \* lock -> holding goroutine or "none"
    rlocks,    \* readers holding the embedded RWMutex's read side
    queue,     \* the pool's task queue
    res,       \* goroutine -> result of its last submitted job
    out,       \* goroutine -> what its truncation job left: [tip, removed]
    wjob,      \* worker -> job it runs
    wi,        \* worker -> post-commit steps it has run for the job
    wcom,      \* worker -> its job has committed
    wset,      \* worker -> the live-set change its commit staged: [add, del]
    open,      \* goroutines with an open write transaction
    lane,      \* ledger.tx ordered lane (Apply/Undo events)
    evHist,    \* every event ever enqueued on the lane, in order
    applyLog,  \* blocks in the order their chunks committed
    setHas,    \* blocks in the in-memory live set
    batch,     \* blocks the reader gathered, not yet applied
    snap,      \* the apply goroutine's tip snapshot for its chunk
    cand,      \* the block of the current chunk
    rbP,       \* the rollback point of "peer"/"recov" (a height)
    rbTip,     \* the chain prefix the peer rollback truncated to
    undoQ,     \* goroutine -> undo events it still has to emit
    sj,        \* submitter -> jobs it has finished
    rres,      \* reader -> the tip it last read
    rcg,       \* reader -> consensus generation it loaded
    closed,    \* the pool: "open", "shut" (Shutdown ran) or "refused" (a submit
               \* after Shutdown was refused: the run ended by shutdown)
    okDurable, \* every publish so far named the durable tip
    okMono,    \* no publish lowered the block number except a rollback
    okChunk,   \* every chunk publish named a committed block
    okPost,    \* post-commit steps ran in the fixed order
    okPostCom, \* post-commit steps ran only after their commit
    okSets,    \* the live set held a block before its Apply event
    okExcl,    \* no rollback acted inside a chunk's check..post window
    ro,        \* machine: the rollover's state: none, live or done
    stage,     \* machine: stage of the write turn's transaction
    waitq,     \* machine: tickets waiting for a turn, oldest first
    mi,        \* machine: process -> post-commit steps it has run
    ms,        \* machine: process -> the live-set change its commit staged
    act,       \* the step taken, for trace export (write-only: see vw)
    wk         \* machine, Wake = "broadcast": the wake protocol (WkInit)

\* In English: "Every variable, for stuttering steps."
\* Literally: "the tuple of all variables."
vars == <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
          rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
          applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres,
          rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom, okSets,
          okExcl, ro, stage, waitq, mi, ms, act>>

\* In English: "Everything but act and wk. act is written by every step and
\* read by no action and no property."
\* Literally: "the tuple of every variable except act and wk."
nv == <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
        rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
        applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres,
        rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom, okSets,
        okExcl, ro, stage, waitq, mi, ms>>

\* In English: "The part of a state TLC fingerprints (the VIEW): everything but
\* act. A VIEW without act merges only states that behave identically: the
\* counts of distinct states do not change, and the trace exporter still sees
\* act on the states it prints. wk is in it: the wake steps read it, so states
\* that differ in wk are different states."
\* Literally: "nv and wk. A VIEW is the part of a state TLC fingerprints; two
\* states with the same view count as one."
vw == <<nv, wk>>

\* In English: "The machine's own variables: the stage of the write turn's
\* transaction, the queue of tickets, and the per-process step cursor and
\* staged live-set change. They never change outside Plan = "machine"."
\* Literally: "the tuple of stage, waitq, mi and ms."
turn == <<stage, waitq, mi, ms>>

\* In English: "Every variable except the ticket queue, for the action that
\* only joins the queue."
\* Literally: "the tuple of every variable but waitq."
NoQ == <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
         rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
         applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres,
         rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom, okSets,
         okExcl, stage, mi, ms>>

-----------------------------------------------------------------------------
(* Helpers *)

\* In English: "The smaller of a and b."
\* Literally: "if a is at most b then a else b."
Min(a, b) == IF a <= b THEN a ELSE b

\* In English: "s is a prefix of t."
\* Literally: "the length of s is at most t's, and t's first Len(s)
\*   elements are s." SubSeq(t, m, n) is t's elements m through n.
IsPrefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s

\* In English: "The length of the longest common prefix of s and t."
\* Literally: "the n from 0 to the shorter length such that the first n
\*   elements agree and either n is the shorter length or the next
\*   elements differ."
Common(s, t) ==
    CHOOSE n \in 0..Min(Len(s), Len(t)) :
        /\ SubSeq(s, 1, n) = SubSeq(t, 1, n)
        /\ (n = Min(Len(s), Len(t)) \/ s[n + 1] # t[n + 1])

\* In English: "The set of blocks in a sequence."
\* Literally: "the set of s[i] for every index i of s."
Range(s) == {s[i] : i \in 1..Len(s)}

\* In English: "Undo events for the blocks of s above height p, tip first."
\* Literally: "a sequence of Len(s) - p undo records whose i-th names
\*   s[Len(s) + 1 - i], or the empty sequence when s is not above p."
UndoAbove(s, p) ==
    IF Len(s) <= p THEN <<>>
    ELSE [i \in 1..(Len(s) - p) |-> [k |-> "undo", b |-> s[Len(s) + 1 - i]]]

\* In English: "The goroutine is target-shaped: in the target, and not
\* mutated to bypass the writer."
\* Literally: "Mode is target."
Target == Mode = "target"

\* In English: "The plan's single writer: background jobs and the peer's
\* ledger truncation also go through the writer."
\* Literally: "Mode is target and Plan is single."
Single == Target /\ Plan = "single"

\* In English: "The user's P6 decision: the writer owns the mutex, the pool
\* and the post-commit list; other writers keep their own transactions."
\* Literally: "Mode is target and Plan is owner."
Owner == Target /\ Plan = "owner"

\* In English: "The tip machine (DESIGN-tip-machine.md): the two turns are
\* granted in request order, and the write turn is held from its grant until
\* the last post-commit step has been acknowledged. Pins are machine state
\* (decision 8): only Begin and Publish wait for them, as in the owner plan."
\* Literally: "Mode is target and Plan is machine."
Machine == Target /\ Plan = "machine"

\* In English: "A writer has asked the machine to begin a durable transition
\* or to publish and has not been admitted: it is at one of its Begin or Publish
\* steps. In the machine's terms it is queued behind a pin, or counted in and
\* waiting to run. Entering the step is the call; the model's step is atomic
\* when no pin is held, so a writer sitting at the step with the pin free is
\* one the machine has already admitted. A publish is admitted and stored in
\* one step, so a publish in flight is the same state."
\* Literally: "some process is at a_begin, p_begin, q_begin, a_pub2, p_pub2 or
\* q_pub2."
WriterWaiting ==
    \E p \in Procs : pc[p] \in {"a_begin", "p_begin", "q_begin", "a_pub2",
                               "p_pub2", "q_pub2"}

\* In English: "The mutation that drops the refusal: a pin is granted whatever
\* writer waits, so the writer waits for the pin to drain (the park variant)."
\* Literally: "PinIgnoresWriters is a mutation."
RefuseIgnored == "PinIgnoresWriters" \in Mut

\* In English: "The Seal feature is on: Close starts by sealing the ledger
\* under the boundary turn, and the chain-sync rollback is a fork switch
\* whose preflight reads the sealed flag."
\* Literally: "Machine and Seal or Close is a feature."
SealOn == Machine /\ ("Seal" \in Mut \/ "Close" \in Mut)

\* In English: "The Close feature is on (Q24, dingo ledgerstate-writer
\* ecf30968c as the base it changes): Close is one tip.Shell.Close input that
\* refuses every later top-level turn request and every queued ticket, takes
\* no turn of its own, and waits until no turn is held; the facade stores
\* closed after that. Without it, Seal is the code at ecf30968c."
\* Literally: "Machine and Close is a feature."
CloseOn == Machine /\ "Close" \in Mut

\* In English: "The Close feature in the close order the user ruled (Q24b):
\* LedgerState.Close stops the producers (the apply loop, peer rollbacks,
\* reconciliation) and joins them, so their in-flight write turns finish and
\* publish, before tip.Close refuses anything. The mutation TipFirst is the
\* first pass's order: tip.Close refuses first, the producers run on until
\* refused or done."
\* Literally: "CloseOn and TipFirst is not in Mut."
OrderedClose == CloseOn /\ "TipFirst" \notin Mut

\* In English: "Ordered Close has begun: the rollback sources (peer rollbacks,
\* reconciliation) are told to stop; the facade refuses a new rollback. Work
\* already started runs on. The flag is not a variable: it is true exactly
\* from the closer's first step on."
\* Literally: "OrderedClose and the closer has left c_idle."
Stopping == OrderedClose /\ pc["closer"] # "c_idle"

\* In English: "The apply loop's context is cancelled: after the rollback
\* sources were joined (CloseRollbacks), because the apply loop is the one
\* that heals a stale publish a rollback left (F-W1), so it must outlive
\* them. Mutation ApplyFirst cancels it together with the rollback sources."
\* Literally: "OrderedClose and the closer is past c_stop (past c_idle under
\*   ApplyFirst)."
ApplyStopping ==
    /\ OrderedClose
    /\ pc["closer"] \notin ({"c_idle"} \cup
                             (IF "ApplyFirst" \in Mut THEN {} ELSE {"c_stop"}))

\* In English: "The chain-sync rollback is a fork switch that checks the
\* sealed flag in its preflight (fork_candidate.go 104)."
\* Literally: "SealOn and PeerKind is peer."
ForkOn == SealOn /\ PeerKind = "peer"

\* In English: "The steps from a rollover's admission (the boundary grant)
\* to its publication's end."
\* Literally: "the set of the apply goroutine's labels a_rg through a_pub2 on
\*   the chunk path."
RoFlight == {"a_rg", "a_begin", "a_lockW", "a_check", "a_prepub", "a_submit",
             "a_wait", "a_step", "a_leave", "a_pub1", "a_pub2"}

\* In English: "The ledger is sealed: Close has begun (markClosed stored the
\* closed flag, state.go 4508-4512). The flag is not a variable: it is true
\* exactly from the closer's sealing step on."
\* Literally: "the closer is at c_held, c_sealed, c_wait or done."
Sealed == pc["closer"] \in {"c_held", "c_sealed", "c_wait", "done"}

\* In English: "The facade's closed flag is stored. Seal: the same step as the
\* seal (inside markClosed's turn). Close: after tip.Close returned, when no
\* turn is held (c_sealed is the closer's step after the drain)."
\* Literally: "under CloseOn the closer is at c_sealed, c_wait or done;
\*   otherwise Sealed."
Stored == IF CloseOn THEN pc["closer"] \in {"c_sealed", "c_wait", "done"}
                     ELSE Sealed

\* In English: "The shell's shutdown call has returned: markClosed (Seal) or
\* tip.Close (Close). The closer is past c_held."
\* Literally: "the closer is at c_sealed, c_wait or done."
ShellDone == pc["closer"] \in {"c_sealed", "c_wait", "done"}

\* In English: "The pool refuses a submit: the machine plan, the pool has been
\* shut down, and the pool is the real one (not the SubmitIgnoresClose
\* mutation, a pool that queues an operation nobody will run).
\* DatabaseWorkerPool.Submit answers an operation submitted after Shutdown with
\* an error result (state.go 330-340) and the caller returns that error."
\* Literally: "Machine, closed is not "open", and SubmitIgnoresClose is not a
\*   mutation."
PoolRefuses == Machine /\ closed # "open" /\ "SubmitIgnoresClose" \notin Mut

\* In English: "The boundary turn, which was rollbackMutex: who holds it. The
\* machine keeps the holder in the same map as the locks, so the owner plan
\* and the machine plan share every lock program."
\* Literally: "the holder recorded for the lock rbm."
boundary == owner["rbm"]

\* In English: "The write turn, which was transactionEventMutex: who holds
\* it."
\* Literally: "the holder recorded for the lock tem."
write == owner["tem"]

\* In English: "The fix (not the refactor): publication happens inside the
\* writer mutex, and the peer rollback keeps the mutex from its chain
\* truncation through its tip read, truncation and publish."
\* Literally: "PublishInWriter is a mutation."
Fix == "PublishInWriter" \in Mut

\* In English: "The blocks a chunk of at most BatchMax takes: one, unless
\* the MultiBlock feature is on."
\* Literally: "BatchMax if MultiBlock is a feature, else 1."
ChunkMax == IF "MultiBlock" \in Mut THEN BatchMax ELSE 1

\* In English: "The tail of a chunk's recorded step list for blocks 2..n: each
\* later block registers its marker delete and then its transaction events
\* (the live-set apply registers once, at the first staging call)."
\* Literally: "a sequence of 2(n-1) steps alternating markers, txEvents."
RecTail(n) == [j \in 1..(2 * (n - 1)) |-> IF j % 2 = 1 THEN "markers"
                                                         ELSE "txEvents"]

\* In English: "n copies of step x."
\* Literally: "the sequence of length n whose every element is x."
Rep(x, n) == [i \in 1..n |-> x]

\* In English: "The recorded post-commit order of a chunk of n blocks [D7]:
\* OnFinish callbacks first, then in registration order marker(b1), the
\* live-set apply, events(b1), marker(b2), events(b2) ... A rollover (n = 0)
\* registers a boundary row and no events."
\* Literally: "<<finish, markers, sets, txEvents>> followed by RecTail(n); for
\*   n = 0, <<finish, sets>>."
Rec(n) == IF n = 0 THEN <<"finish", "sets">>
          ELSE <<"finish", "markers", "sets", "txEvents">> \o RecTail(n)

\* In English: "The flat order a one-block model would generalise to: every
\* marker, then the sets, then every event."
\* Literally: "<<finish>>, n markers, sets, n txEvents."
Flat(n) == <<"finish">> \o Rep("markers", n) \o <<"sets">>
           \o Rep("txEvents", n)

\* In English: "The post-commit steps each kind of job must run, in order
\* [D7]: a chunk of n blocks runs Rec(n); a truncation applies the live set;
\* a background job settles its fence and queues compaction."
\* Literally: "CanonN(k, n) is Rec(n) for a chunk, <<finish, sets>> for a
\*   truncation, <<finish, settle, compaction>> otherwise."
CanonN(k, n) == CASE k = "chunk" -> Rec(n)
                  [] k = "trunc" -> <<"finish", "sets">>
                  [] OTHER       -> <<"finish", "settle", "compaction">>

\* In English: "The canonical list of a one-block chunk or another kind."
\* Literally: "CanonN(k, 1)."
Canon(k) == CanonN(k, 1)

\* In English: "The list a job of kind k with n blocks actually carries: the
\* canonical one, except for the order mutations."
\* Literally: "for a chunk of at least one block: the swapped, markers-last,
\*   skipped-step or flat list under its mutation; otherwise CanonN(k, n)."
StepsN(k, n) ==
    CASE k = "chunk" /\ n >= 1 /\ "PostOrderSwapped" \in Mut
           -> <<"finish", "markers", "txEvents", "sets">> \o RecTail(n)
      [] k = "chunk" /\ n >= 1 /\ "MarkersLast" \in Mut
           -> <<"finish", "sets">> \o Rep("txEvents", n) \o Rep("markers", n)
      [] k = "chunk" /\ n >= 1 /\ "StepSkipped" \in Mut
           -> SubSeq(Rec(n), 1, Len(Rec(n)) - 1)
      [] k = "chunk" /\ n >= 1 /\ "FlatOrder" \in Mut
           -> Flat(n)
      [] OTHER -> CanonN(k, n)

\* In English: "The list a one-block job or a non-chunk job carries."
\* Literally: "StepsN(k, 1)."
Steps(k) == StepsN(k, 1)

\* In English: "The number of blocks a job of kind k with block list b
\* carries: a chunk's length, one for any other kind."
\* Literally: "Len(b) for a chunk, else 1."
NBlk(k, b) == IF k = "chunk" THEN Len(b) ELSE 1

\* In English: "The step list and canonical list of a pool job."
\* Literally: "StepsN and CanonN at the job's kind and block count."
JobSteps(j) == StepsN(j.kind, NBlk(j.kind, IF j.kind = "chunk" THEN j.blk
                                              ELSE <<>>))
JobCanon(j) == CanonN(j.kind, NBlk(j.kind, IF j.kind = "chunk" THEN j.blk
                                              ELSE <<>>))

\* In English: "How many transaction-event steps the first i steps of list l
\* contain: the block (1-based) whose events step is the i-th."
\* Literally: "the number of j up to i with l[j] = txEvents."
TxIdx(l, i) == Cardinality({j \in 1..i : l[j] = "txEvents"})

\* In English: "The locks a goroutine holds."
\* Literally: "the set of locks l whose owner is p."
Holds(p) == {l \in Locks : owner[l] = p}

\* In English: "Lock l is free."
\* Literally: "the owner of l is none."
Free(l) == owner[l] = "none"

\* In English: "Goroutine p takes lock l, which is free."
\* Literally: "l is free and owner next is owner with l mapped to p."
Take(p, l) == Free(l) /\ owner' = [owner EXCEPT ![l] = p]

\* In English: "Goroutine p releases the set of locks L."
\* Literally: "owner next maps each l in L to none, the rest unchanged."
Release(L) == owner' = [l \in Locks |-> IF l \in L THEN "none" ELSE owner[l]]

\* In English: "The turn level a lock name stands for: b for the boundary
\* turn (rbm), w for the write turn (tem)."
\* Literally: "b when l is rbm, else w."
Lv(l) == IF l = "rbm" THEN "b" ELSE "w"

\* In English: "A ticket: process p waits for the turn at level lv."
\* Literally: "the record of the level and the process."
Ticket(p, lv) == [lv |-> lv, who |-> p]

\* In English: "Process p has a ticket for level lv in the queue."
\* Literally: "the ticket is one of the elements of waitq."
Queued(p, lv) == \E i \in 1..Len(waitq) : waitq[i] = Ticket(p, lv)

\* In English: "p's ticket for level lv is the oldest of that level: the
\* grant order is the request order."
\* Literally: "p's ticket is at some index i of waitq and no earlier ticket
\*   has level lv."
IsHead(p, lv) ==
    \E i \in 1..Len(waitq) :
        /\ waitq[i] = Ticket(p, lv)
        /\ \A j \in 1..(i - 1) : waitq[j].lv # lv

\* In English: "The queue s without p's ticket for level lv."
\* Literally: "the elements before and after the ticket, joined." CHOOSE
\*   picks the one index at which the ticket sits.
Remove(s, p, lv) ==
    LET i == CHOOSE i \in 1..Len(s) : s[i] = Ticket(p, lv)
    IN SubSeq(s, 1, i - 1) \o SubSeq(s, i + 1, Len(s))

\* In English: "No process has a ticket for level lv in the queue."
\* Literally: "no element of waitq has level lv."
NoTicketAt(lv) == \A i \in 1..Len(waitq) : waitq[i].lv # lv

\* In English: "The write-turn parent rule is on (turns.Machine.RequestWithin,
\* ledger/internal/tip/internal/turns/machine.go): a rollback's write request
\* must name the boundary ticket held now, by identity, and the boundary cannot
\* be left while a write request naming it is held or queued."
\* Literally: "Machine and ParentRule is a feature."
ParentOn == Machine /\ "ParentRule" \in Mut

\* In English: "The goroutines whose write request is a rollback's and so names
\* a boundary: the peer rewind, the applied-state rollback (reconciliation and
\* recovery) and the apply goroutine's iterator rollback. The chunk, the
\* rollover and Close are not rollback kinds: their write request names none."
\* Literally: "the set of peer, recov and apply."
RbProcs == {"peer", "recov", "apply"}

\* In English: "p is at the step that requests the write turn as a rollback:
\* the iterator rollback's a_hw, the peer rewind's p_lockW, the applied-state
\* rollback's q_lock."
\* Literally: "p is apply at a_hw, peer at p_lockW or recov at q_lock."
RbWrite(p) ==
    \/ p = "apply" /\ pc[p] = "a_hw"
    \/ p = "peer" /\ pc[p] = "p_lockW"
    \/ p = "recov" /\ pc[p] = "q_lock"

\* In English: "The kind (turns.Kind) of the boundary turn p holds. The model
\* abstracts a goroutine's kind to the goroutine: recov is the applied-state
\* rollback reached from recovery (boundary RecoveryRewind), the case the old
\* rule refused; the reconciliation path, whose boundary and write kinds were
\* equal, is the same program with equal kinds."
\* Literally: "a name chosen by p."
BKind(p) ==
    CASE p = "peer" -> IF PeerKind = "peer" THEN (IF ForkOn THEN "ForkSwitch"
                                                  ELSE "PeerRewind")
                                            ELSE "RecoveryRewind"
      [] p = "recov" -> IF "RecovApplied" \in Mut THEN "RecoveryRewind"
                                                  ELSE "Reconcile"
      [] p = "apply" -> IF ro = "live" THEN "Rollover" ELSE "IteratorRollback"
      [] p = "closer" -> "Close"
      [] p = "intent" -> "Intent"
      [] OTHER -> "Chunk"

\* In English: "The kind of the write request p makes as a rollback (e3846ec09):
\* the chain-sync rewind writes as PeerRewind inside a ForkSwitch or PeerRewind
\* boundary (state.go 5626 startWriteIn(PeerRewind)); the recovery rewind as
\* RecoveryRewind (replay_recovery.go 1198, 1380); reconciliation as Reconcile
\* (state.go 12554, 12710); the applied-state rollback of the recovery path as
\* AppliedRollback inside a RecoveryRewind boundary (block_event.go 997), which
\* is the shape the RecovApplied mutation gives recov; the iterator rollback as
\* IteratorRollback (state.go 5849)."
\* Literally: "PeerRewind for peer under PeerKind peer; AppliedRollback for recov
\*   under RecovApplied; else BKind(p) except that the boundary kind
\*   ForkSwitch is not a write kind."
WKind(p) ==
    CASE p = "peer" /\ PeerKind = "peer" -> "PeerRewind"
      [] p = "recov" /\ "RecovApplied" \in Mut -> "AppliedRollback"
      [] OTHER -> BKind(p)

\* In English: "The check made when p asks for the write turn as a rollback.
\* The rule: the boundary held now is the one p names (its own, by identity).
\* KindMatch (the rule before): the held boundary is of the same kind as the
\* write, whoever holds it, so a recovery's AppliedRollback is refused inside
\* its RecoveryRewind boundary. StaleParent: some boundary is held, not
\* necessarily the named one. A refused request is an error returned to the
\* caller and changes no state, so it is a step that is not enabled."
\* Literally: "boundary is p; or, under a mutation, boundary is held with p's
\* write kind equal to its kind (KindMatch), or boundary is held at all
\* (StaleParent)."
ParentOK(p) ==
    CASE "KindMatch" \in Mut -> boundary # "none" /\ BKind(boundary) = WKind(p)
      [] "StaleParent" \in Mut -> boundary # "none"
      [] OTHER -> boundary = p

\* In English: "p's write request may be made now: it is not a rollback's, or
\* the parent rule is off, or the check passes."
\* Literally: "not (ParentOn and RbWrite(p)), or ParentOK(p)."
WriteAdmitted(p) == ~(ParentOn /\ RbWrite(p)) \/ ParentOK(p)

\* In English: "A rollback's write request by p is held or waiting: a write
\* request that names p's boundary."
\* Literally: "for peer and recov: p holds the write turn or has a write
\* ticket queued; for apply: it holds the write turn in an iterator rollback
\* or has a ticket queued at a_hw."
WriteInside(p) ==
    IF p = "apply"
    THEN \/ write = p /\ pc[p] \in {"a_heal", "a_healU", "a_heal1"}
         \/ pc[p] = "a_hw" /\ Queued(p, "w")
    ELSE write = p \/ Queued(p, "w")

\* In English: "The machine grants level l (and, in the same step, the other
\* locks in more) to p: p holds the oldest ticket and the turn is free. The
\* write turn then starts at stage entered. Mutations: GrantWhileHeld grants
\* the write turn though it is held; Barge grants to any ticket, not the
\* oldest. With the ParentRule feature a rollback's write turn is granted
\* only when WriteAdmitted (RequestWithin's check)."
\* Literally: "the lock and every lock in more are free (or the mutation),
\*   p's ticket is the oldest (or merely queued, under Barge); owner next
\*   gives them to p; waitq next drops the ticket; stage next is entered for
\*   the write turn; the step cursors and staged changes are unchanged."
TakeT(p, l, more) ==
    /\ \/ Free(l)
       \/ /\ l = "tem" /\ "GrantWhileHeld" \in Mut
    /\ \A m \in more : Free(m)
    /\ l = "tem" => WriteAdmitted(p)
    /\ \/ /\ IF "Barge" \in Mut THEN Queued(p, Lv(l)) ELSE IsHead(p, Lv(l))
          /\ waitq' = Remove(waitq, p, Lv(l))
       \/ /\ "FuseTurn" \in Mut
          /\ NoTicketAt(Lv(l))
          /\ waitq' = waitq
    /\ owner' = [x \in Locks |-> IF x = l \/ x \in more THEN p ELSE owner[x]]
    /\ stage' = IF l = "tem" THEN "entered" ELSE stage
    /\ UNCHANGED <<mi, ms>>

\* In English: "Take a turn lock in the machine plan (through the queue) and
\* any other lock, or a turn lock in the other plans, as the plain lock."
\* Literally: "TakeT when the machine is on and l is a turn; otherwise Take
\*   with the machine's variables unchanged."
TakeLk(p, l) ==
    IF Machine /\ l \in {"rbm", "tem"}
    THEN TakeT(p, l, {})
    ELSE Take(p, l) /\ UNCHANGED turn

\* In English: "Release the locks in L; when the write turn is among them in
\* the machine plan, its transaction's stage returns to none (Leave)."
\* Literally: "Release(L); stage next is none if the machine is on, tem is in
\*   L and held, else unchanged; the queue, cursors and staged changes are
\*   unchanged."
ReleaseT(L) ==
    /\ Release(L)
    /\ IF Machine /\ "tem" \in L /\ write # "none"
       THEN stage' = "none"
       ELSE UNCHANGED stage
    /\ UNCHANGED <<waitq, mi, ms>>

\* In English: "The turns process p is at a step that waits for (machine
\* plan): the step requests them by joining the queue."
\* Literally: "by p and its step: the write turn at a_lockW, a_hw, p_lockW and
\*   q_lock, the boundary turn at a_hq, p_bq and q_bq; none when the
\*   machine is off (or, under a mutation, for the turn it skips)."
NeedTurns(p) ==
    CASE ~Machine -> {}
      [] p = "apply" /\ pc[p] = "a_lockW" -> {"w"}
      [] p = "apply" /\ pc[p] = "a_hq" -> {"b"}
      [] p = "apply" /\ pc[p] = "a_rq" /\ "RolloverNoBoundary" \notin Mut
           -> {"b"}
      [] p = "closer" /\ pc[p] = "c_bq" -> {"b"}
      [] p = "apply" /\ pc[p] = "a_hw" -> {"w"}
      [] p = "peer" /\ pc[p] = "p_bq" /\ "NoBoundary" \notin Mut -> {"b"}
      [] p = "peer" /\ pc[p] = "p_lockW" /\ "UndoOutsideTurn" \notin Mut -> {"w"}
      [] p = "peer" /\ pc[p] = "p_iq" -> {"w"}
      [] p = "intent" /\ pc[p] = "i_bq" -> {"b"}
      [] p = "intent" /\ pc[p] = "i_wq" -> {"w"}
      [] p = "recov" /\ pc[p] = "q_bq" -> {"b"}
      [] p = "recov" /\ pc[p] = "q_lock" -> {"w"}
      [] OTHER -> {}

\* In English: "The turn process p's step needs is free, nobody queued for that
\* level, and the grant action's other guards hold: the request would be
\* granted at once. Under FuseTurn the grant action then also fires with no
\* ticket (request and grant in one step, the design's Request input on a free
\* turn); the ticket is still taken whenever the grant has to wait."
\* Literally: "for each level p needs: no ticket of that level, and its lock is
\*   free (the write turn also when held, under GrantWhileHeld); plus, under
\*   AbandonLate only, the earlier model's guard of the grant step: a
\*   non-empty chain at p_bq, a non-empty durable ledger at q_bq."
GrantReady(p) ==
    /\ \A lv \in NeedTurns(p) :
          /\ NoTicketAt(lv)
          /\ \/ Free(IF lv = "b" THEN "rbm" ELSE "tem")
             \/ /\ lv = "w" /\ "GrantWhileHeld" \in Mut
    /\ CASE p = "peer" /\ pc[p] = "p_bq" /\ "AbandonLate" \in Mut -> Len(chain) >= 1
         [] p = "recov" /\ pc[p] = "q_bq" /\ "AbandonLate" \in Mut -> Len(dur) >= 1
         [] OTHER -> TRUE

\* In English: "The peer's boundary Request is refused: it is a fork switch
\* (ForkOn), the ledger is sealed, and it has not queued. turns.Machine.Request
\* returns ErrSealed for a Boundary request of kind ForkSwitch once sealed
\* (turns/machine.go 176), and the caller treats that as a refusal
\* (state.go 5444, errForkSwitchClosed). Mutation SealNoRequestRefusal drops
\* the refusal, leaving only the preflight's (PeerSealCheck) for a switch
\* queued before the seal."
\* Literally: "ForkOn, not CloseOn (Close refuses through CloseRefuses), no
\*   SealNoRequestRefusal, peer is at p_bq with no boundary ticket, and
\*   Sealed."
SealRefusesRequest ==
    /\ ForkOn /\ ~CloseOn
    /\ "SealNoRequestRefusal" \notin Mut
    /\ pc["peer"] = "p_bq"
    /\ ~Queued("peer", "b")
    /\ Sealed

\* In English: "Close feature: p is at a top-level turn request (one that names
\* no held boundary): the chunk's write request (a_lockW), the iterator
\* rollback's and the rollover's boundary requests (a_hq, a_rq), the peer's
\* and reconciliation's boundary requests (p_bq, q_bq)."
\* Literally: "p and its label are one of those five pairs."
TopReq(p) ==
    \/ p = "apply" /\ pc[p] \in {"a_lockW", "a_hq", "a_rq"}
    \/ p = "peer" /\ pc[p] = "p_bq"
    \/ p = "recov" /\ pc[p] = "q_bq"

\* In English: "The level of p's top-level request: write for the chunk,
\* boundary otherwise."
\* Literally: "w when apply is at a_lockW, else b."
TopLv(p) == IF p = "apply" /\ pc[p] = "a_lockW" THEN "w" ELSE "b"

\* In English: "Close feature: the shell refuses p's request: Close has run
\* (Sealed), p is at a top-level request and has no ticket for it. In Go,
\* turns.Machine.Request returns the closed error for every kind after Close
\* (ecf30968c refuses only ForkSwitch, turns/machine.go 176). Mutation
\* CloseNoRequestRefusal drops it."
\* Literally: "CloseOn, not the mutation, Sealed, TopReq(p) and p has no
\*   ticket at TopLv(p)."
CloseRefuses(p) ==
    /\ CloseOn /\ "CloseNoRequestRefusal" \notin Mut
    /\ Sealed /\ TopReq(p) /\ ~Queued(p, TopLv(p))

\* In English: "Process p joins the queue for the turns its step needs and
\* has not yet requested (the Request input; the boundary ticket first). A
\* refused fork switch does not join (SealRefusesRequest)."
\* Literally: "some needed level has no ticket of p; waitq next appends the
\*   missing tickets, boundary first; nothing else changes."
TurnReq(p) ==
    /\ \E lv \in NeedTurns(p) : ~Queued(p, lv)
    /\ ~(p = "peer" /\ SealRefusesRequest)
    /\ ~CloseRefuses(p)
    /\ WriteAdmitted(p)
    /\ "FuseTurn" \in Mut => ~GrantReady(p)
    /\ waitq' = waitq
         \o (IF "b" \in NeedTurns(p) /\ ~Queued(p, "b")
             THEN <<Ticket(p, "b")>> ELSE <<>>)
         \o (IF "w" \in NeedTurns(p) /\ ~Queued(p, "w")
             THEN <<Ticket(p, "w")>> ELSE <<>>)
    /\ UNCHANGED NoQ

\* In English: "The steps at which the apply goroutine has passed its tip
\* check and not yet finished its chunk's post-commit steps."
\* Literally: "the set of the two strings a_submit and a_wait."
InFlight == IF Machine THEN {"a_submit", "a_wait", "a_step", "a_leave"}
                       ELSE {"a_submit", "a_wait"}

\* In English: "A rollback acts now: if the apply goroutine is inside its
\* check..post window, remember that the exclusion broke."
\* Literally: "okExcl next is okExcl and the apply goroutine's step is not
\*   in InFlight."
NoteRollbackAct == okExcl' = (okExcl /\ pc["apply"] \notin InFlight)

\* In English: "The replay-recovery rewind runs on the apply goroutine, so
\* the apply goroutine does nothing else while it runs."
\* Literally: "PeerKind is replay and peer is neither idle nor done."
ReplayBusy == PeerKind = "replay" /\ pc["peer"] \notin {"p_idle", "done"}

\* In English: "Where the rollback goes once its preflight accepted it."
\* Literally: "p_intent if IntentPending, else p_undo."
AfterChk == IF IntentPending /\ ~Machine THEN "p_intent" ELSE "p_undo"

\* In English: "Where the rollback goes once it holds its locks: to the fork
\* switch's sealed check (Seal feature), else to finish a pending rollback
\* intent first, or straight to its undo events."
\* Literally: "p_sealchk if ForkOn, else AfterChk."
AfterLocks == IF ForkOn THEN "p_sealchk" ELSE AfterChk


\* In English: "The first of the two locks the rollback takes before its
\* chain truncation: blockInsertMutex, then the writer mutex; reversed under
\* the InsInsideWriter mutation."
\* Literally: "p_lockW under InsInsideWriter, else p_lockF."
FirstLock == IF "InsInsideWriter" \in Mut THEN "p_lockW" ELSE "p_lockF"

\* In English: "Where the peer goes once it holds the gather lock (a chain-sync
\* rollback) or its boundary (a recovery rewind): in the machine plan to settle
\* a pending rollback intent first, as a write turn of kind Intent
\* (settlePriorRollbackIntent, rollback_intent.go 488-492, called at state.go
\* 5599 and replay_recovery.go 1119, 1134), and then to its first lock; in the
\* other plans straight to its first lock (they settle the intent later, at
\* AfterChk)."
\* Literally: "p_iq if the machine is on and IntentPending, else FirstLock."
AfterGather == IF Machine /\ IntentPending THEN "p_iq" ELSE FirstLock

\* In English: "Where the peer goes once the boundary turn is its own and it
\* has picked a rollback point: a chain-sync rollback takes the gather lock; a
\* recovery rewind goes on to settle its intent or to its first lock."
\* Literally: "p_gather for PeerKind peer, else AfterGather."
AfterPick == IF PeerKind = "peer" THEN "p_gather" ELSE AfterGather

\* In English: "Machine plan (e3846ec09): the durable transition's Begin comes
\* after the chain truncation, in the ledger half (state.go 4889
\* beginTxValidationTransition, after the fence bump at 4833), not before the
\* peer's locks. A recovery or reconciliation takes it inside its write turn
\* (rollbackWithBlocksRetainingIntent runs inside the write turn)."
\* Literally: "Machine."
BeginLate == Machine

-----------------------------------------------------------------------------
(* Publication [D3], tip.Store.Publish in the target *)

\* In English: "Goroutine p starts publishing tip t for cause c: it takes
\* the embedded lock's write side (no reader holds the read side), sets
\* currentTip and stores the consensus snapshot of a new generation. Checks:
\* the tip is durable, and the block number does not fall except through a
\* rollback."
\* Literally: "ls is free and rlocks is empty; owner next maps ls to p; cur
\*   next is t; gen and csnap next are gen + 1; okDurable next is okDurable
\*   and t = dur; okMono next is okMono and (t is at least as long as the
\*   published tip or c is rollback)."
Pub1(p, t, c) ==
    /\ Free("ls") /\ rlocks = {}
    /\ owner' = [owner EXCEPT !["ls"] = p]
    /\ cur' = t
    /\ gen' = gen + 1
    /\ csnap' = gen + 1
    /\ okDurable' = (okDurable /\ t = dur)
    /\ okMono' = (okMono /\ (Len(t) >= Len(tsnap.tip) \/ c = "rollback"))

\* In English: "The second store: the tip snapshot of the same generation,
\* under the generation fence's write side (so no header pin is held); then
\* the publication is complete."
\* Literally: "no pin is held; tsnap next is [gen |-> csnap, tip |-> cur];
\*   pubSet next adds cur."
Pub2 ==
    /\ Free("pin")
    /\ tsnap' = [gen |-> csnap, tip |-> cur]
    /\ pubSet' = pubSet \cup {cur}

-----------------------------------------------------------------------------
(* The shape of a shell step in act (the full vocabulary is further down) *)

\* In English: "A step the coordinator never sees, made by process p."
\* Literally: "a record with the step's name and the process."
Sh(n, p) == [shell |-> n, by |-> p]

-----------------------------------------------------------------------------
(* Wake: how a parked turn request learns of its grant *)
(* Dingo e6f96e352, ledger/internal/tip/shell.go: StartTurn 164, apply 301,
   eval 314, broadcast 341, swap 346, pending 356.
   "hold"      (Mut without "Broadcast"; every config before this section)
               A grant and the waiter that holds the turn are one action:
               TakeT. No channel is modelled; the waiter is woken by the
               machine's state.
   "broadcast" (Mut has "Broadcast")
               TakeT is the machine's grant: the apply hold, no channel work.
               The shell then does, in steps of their own:
                 BSwapC     swap `changed` and close the old channel
                 WRecheck   pending: ask the machine and, not granted, take
                            the current channel, in ONE hold
                 WObs       pending: the machine says granted, the call
                            returns (StartTurn's loop, line 179-182)
               A waiter that was granted does not run on until WObs: its
               other steps are blocked (WkTrack). *)

\* In English: "The wake protocol of the shell is on."
\* Literally: "Broadcast is a feature."
Bc == "Broadcast" \in Mut

\* In English: "The wake state. st[p]: p's relation to the channel it last
\* took (open: asleep on the current channel; closed: the channel it took
\* was swapped out and closed; checked: WakeTakeLate, rechecked but no channel
\* taken yet; none). gr: processes the machine granted a turn whose call has
\* not returned. cb: grant effects whose swap the shell has not done. tk:
\* WakeBeforeGrant's swaps that ran ahead of a grant. A channel has no number:
\* open means the channel the next swap closes."
\* Literally: "the record with those four fields, all idle."
WkInit == [st |-> [p \in Procs |-> "none"], gr |-> {}, cb |-> 0, tk |-> 0]

\* In English: "The processes a step granted a turn: those that gained the
\* boundary or write turn in it."
\* Literally: "p did not hold the lock and holds it next, for rbm or tem."
GrantedP == {p \in Procs : \E l \in {"rbm", "tem"} : owner[l] # p /\ owner'[l] = p}

\* In English: "Process p still has a ticket in the queue next."
\* Literally: "some element of waitq' is p's."
WaitsNext(p) == \E i \in 1..Len(waitq') : waitq'[i].who = p
Waits(p) == \E i \in 1..Len(waitq) : waitq[i].who = p

\* In English: "What every machine step adds to the wake state, and what a
\* granted process may not do before its call returns. WakeDropped: a grant
\* emits no broadcast. WakeBeforeGrant: a grant needs a swap that ran ahead of
\* it and emits none after."
\* Literally: "a process in gr keeps its step, step count and staged change;
\*   with BeforeGrant a grant needs tk > 0 and uses one; gr gains the granted
\*   processes, cb one per grant (none under the two mutations); a process
\*   with no ticket and no grant is back to none."
WkTrack ==
    /\ \A p \in wk.gr : pc'[p] = pc[p]
    /\ \A p \in wk.gr \cap {"apply", "peer", "recov"} :
          mi'[p] = mi[p] /\ ms'[p] = ms[p]
    /\ (Bc /\ "WakeBeforeGrant" \in Mut /\ GrantedP # {}) => wk.tk > 0
    /\ wk' = IF ~Bc THEN wk ELSE
         [st |-> [p \in Procs |->
                    IF p \in wk.gr \/ p \in GrantedP \/ WaitsNext(p)
                      THEN wk.st[p] ELSE "none"],
          gr |-> wk.gr \cup GrantedP,
          cb |-> wk.cb + (IF GrantedP = {} \/ "WakeDropped" \in Mut
                                          \/ "WakeBeforeGrant" \in Mut
                            THEN 0 ELSE 1),
          tk |-> IF "WakeBeforeGrant" \in Mut /\ GrantedP # {}
                   THEN wk.tk - 1 ELSE wk.tk]

CloseOpen == [p \in Procs |-> IF wk.st[p] = "open" THEN "closed" ELSE wk.st[p]]

\* In English: "The shell swaps `changed` and closes the old channel, once for
\* each grant effect it still owes: every process asleep on it wakes."
BSwapC ==
    /\ Bc /\ wk.cb > 0
    /\ wk' = [wk EXCEPT !.cb = @ - 1, !.st = CloseOpen]
    /\ act' = Sh("SwapChanged", "shell")
    /\ UNCHANGED nv

\* In English: "pending, for a waiting process: in one hold the machine says
\* it is not granted, so the process takes the current channel. WakeTakeLate
\* splits it: the channel is taken in a later hold (WTake)."
WRecheck(p) ==
    /\ Bc /\ p \notin wk.gr /\ Waits(p) /\ wk.st[p] \in {"none", "closed"}
    /\ wk' = [wk EXCEPT !.st[p] = IF "WakeTakeLate" \in Mut THEN "checked" ELSE "open"]
    /\ act' = Sh("Pending", p)
    /\ UNCHANGED nv

WTake(p) ==
    /\ Bc /\ wk.st[p] = "checked"
    /\ wk' = [wk EXCEPT !.st[p] = "open"]
    /\ act' = Sh("TakeChannel", p)
    /\ UNCHANGED nv

\* In English: "pending, for a granted process: the machine says granted, so
\* the call returns. Not possible while it sleeps on an open channel."
WObs(p) ==
    /\ Bc /\ p \in wk.gr /\ wk.st[p] \in {"none", "closed"}
    /\ wk' = [wk EXCEPT !.gr = @ \ {p}, !.st[p] = "none"]
    /\ act' = Sh("GrantObserved", p)
    /\ UNCHANGED nv

\* In English: "WakeBeforeGrant: the broadcast runs before the hold that
\* grants, while someone waits."
BPre ==
    /\ Bc /\ "WakeBeforeGrant" \in Mut /\ wk.tk = 0 /\ \E p \in Procs : Waits(p)
    /\ wk' = [wk EXCEPT !.tk = 1, !.st = CloseOpen]
    /\ act' = Sh("SwapChanged", "shell")
    /\ UNCHANGED nv

WkStep == BSwapC \/ BPre \/ \E p \in Procs : WRecheck(p) \/ WTake(p) \/ WObs(p)

\* In English: "Wake = broadcast: a process the machine has granted a turn is
\* not asleep on a channel unless a swap is still to come that will close it."
\* Literally: "for every process in gr with st open or checked, cb > 0."
NoLostWake ==
    \A p \in wk.gr : wk.st[p] \in {"open", "checked"} => wk.cb > 0

-----------------------------------------------------------------------------
\* In English: "Nothing has happened: an empty chain and ledger, every
\*   goroutine at its first step, every lock free, every check still
\*   holding."
\* Literally: "each variable equals the value listed for it."
Init ==
    /\ pc = [p \in Procs |->
               CASE p = "apply"  -> "a_idle"
                 [] p = "peer"   -> IF PeerRollback THEN "p_idle" ELSE "done"
                 [] p = "recov"  -> IF AppliedRollback THEN "q_idle" ELSE "done"
                 [] p = "ext"    -> "x_idle"
                 [] p = "sub"    -> "u_idle"
                 [] p = "closer" -> "c_idle"
                 [] p = "intent" -> IF "IntentUser" \in Mut THEN "i_idle" ELSE "done"
                 [] p = "hdr"    -> IF Pin THEN "h_idle" ELSE "done"
                 [] p \in Submitters -> "s_idle"
                 [] p \in Workers    -> "w_idle"
                 [] OTHER            -> "rd_idle"]
    /\ chain = <<>>
    /\ nextId = 1
    /\ dur = <<>>
    /\ cur = <<>>
    /\ gen = 0
    /\ csnap = 0
    /\ tsnap = [gen |-> 0, tip |-> <<>>]
    /\ pubSet = {<<>>}
    /\ owner = [l \in Locks |-> "none"]
    /\ rlocks = {}
    /\ queue = <<>>
    /\ res = [p \in Procs |-> "none"]
    /\ out = [p \in Procs |-> [tip |-> <<>>, removed |-> <<>>]]
    /\ wjob = [w \in Workers |-> NoJob]
    /\ wi = [w \in Workers |-> 0]
    /\ wcom = [w \in Workers |-> FALSE]
    /\ wset = [w \in Workers |-> [add |-> {}, del |-> {}]]
    /\ open = {}
    /\ lane = <<>>
    /\ evHist = <<>>
    /\ applyLog = <<>>
    /\ setHas = {}
    /\ batch = <<>>
    /\ snap = <<>>
    /\ cand = <<>>
    /\ ro = "none"
    /\ rbP = [p \in {"peer", "recov"} |-> 0]
    /\ rbTip = <<>>
    /\ undoQ = [p \in {"apply", "peer", "recov"} |-> <<>>]
    /\ sj = [s \in Submitters |-> 0]
    /\ rres = [r \in Readers |-> <<>>]
    /\ rcg = [r \in Readers |-> 0]
    /\ closed = "open"
    /\ okDurable = TRUE
    /\ okMono = TRUE
    /\ okChunk = TRUE
    /\ okPost = TRUE
    /\ okPostCom = TRUE
    /\ okSets = TRUE
    /\ okExcl = TRUE
    /\ stage = "none"
    /\ waitq = <<>>
    /\ mi = [p \in {"apply", "peer", "recov"} |-> 0]
    /\ ms = [p \in {"apply", "peer", "recov"} |->
               [add |-> {}, del |-> {}, pend |-> FALSE]]
    /\ act = [init |-> TRUE]
    /\ wk = WkInit

\* In English: "Move goroutine p to step l."
\* Literally: "pc next is pc with p mapped to l."
Goto(p, l) == pc' = [pc EXCEPT ![p] = l]

-----------------------------------------------------------------------------
(* The step taken (act), for trace export *)

\* scripts/model-traces.py documents the vocabulary. In the machine plan a
\* step of a goroutine that asks for, holds or leaves a turn is an input of
\* the Go coordinator (ledger/internal/tip/internal/state, machine.go), named
\* after its method; every other step is a shell step, an effect the shell
\* performs, or an environment step. The turn inputs are read off what the
\* step did to the owner, the ticket queue and the stage, so no action needs
\* its own label. The pins, the transition count and the publication counter
\* of the coordinator are not variables here (the fence is a lock and a
\* publication a lock pair), so Pin, Unpin, Begin, Finish, Publish and
\* PublishDone are inputs of LedgerLeaf's traces, not of these.

\* A goroutine that is a model value (a submitter, a worker, a reader) is
\* named by ToString, a string: TLC's symmetry reduction rewrites the model
\* values inside every variable and picks each state's representative from the
\* whole state, so a model value in act makes the VIEW merge fewer states.

\* In English: "The name Go's turns package gives a level."
\* Literally: "Boundary for b, Write for w."
LvName(lv) == IF lv = "b" THEN "Boundary" ELSE "Write"

\* In English: "The kind (turns.Kind) of a request that is neither a rollback's
\* nor an Intent step's: the apply goroutine's chunk, which a rollover also
\* writes as (tip_commit.go 45 startWrite(Chunk) inside the Rollover
\* boundary), and Close's boundary request. The rollover's and the iterator
\* rollback's boundary kinds are BKind's."
\* Literally: "Close for the closer, else Chunk."
KindOf(p) == IF p = "closer" THEN "Close" ELSE "Chunk"

\* In English: "The kind (turns.Kind) p passes when it requests the turn at
\* level lv, the kind e3846ec09 passes at that call: the rewinds name their
\* own kinds (BKind at the boundary, WKind at the write turn: a ForkSwitch
\* boundary holds a PeerRewind write), the peer's Intent settle is a plain
\* Intent write (rollback_intent.go 492), the Intent boundary user passes
\* Intent at both levels, a rollover's write is a Chunk, and the iterator
\* rollback is IteratorRollback at both levels."
\* Literally: "Intent for the intent user and for the peer at p_iq; BKind at the
\*   boundary and WKind at the write turn for peer, recov and the iterator
\*   rollback; the apply goroutine's boundary request at a_rq is Rollover;
\*   every other request is KindOf."
ReqKind(p, lv) ==
    CASE p = "intent" -> "Intent"
      [] p = "peer" /\ pc[p] = "p_iq" -> "Intent"
      [] p \in {"peer", "recov"} -> IF lv = "b" THEN BKind(p) ELSE WKind(p)
      [] p = "apply" /\ lv = "b" -> BKind(p)
      [] p = "apply" /\ pc[p] = "a_hw" -> "IteratorRollback"
      [] OTHER -> KindOf(p)

\* In English: "The act of p's request for the turn at level lv: the Request
\* input. A rollback's write request under the parent rule also names the
\* boundary turn it is inside (RequestWithin's parent): the requester's own,
\* held by identity, so the field is the requester's name."
\* Literally: "Request with the kind; with within = p when the parent rule is
\*   on and p's step asks for the write turn as a rollback."
ReqAct(p, lv) ==
    IF lv = "w" /\ ParentOn /\ RbWrite(p)
    THEN [input |-> [op |-> "Request", by |-> p, level |-> LvName(lv),
                     kind |-> ReqKind(p, lv), within |-> p]]
    ELSE [input |-> [op |-> "Request", by |-> p, level |-> LvName(lv),
                     kind |-> ReqKind(p, lv)]]

\* In English: "The turns the step gave to p, and the turns it took from p."
\* Literally: "the turn locks (rbm, tem) whose owner next is p and was not,
\*   and the ones whose owner was p and next is not."
Gained(p) == {l \in {"rbm", "tem"} : owner[l] # p /\ owner'[l] = p}
Lost(p) == {l \in {"rbm", "tem"} : owner[l] = p /\ owner'[l] # p}

\* In English: "The levels p left in this step, write turn first (the
\* coordinator refuses to leave the boundary while its write turn is inside)."
\* Literally: "a sequence of Write and Boundary names."
LeftLevels(p) ==
    (IF "tem" \in Lost(p) THEN <<"Write">> ELSE <<>>)
    \o (IF "rbm" \in Lost(p) THEN <<"Boundary">> ELSE <<>>)

\* In English: "The act of a step by p in the machine plan: Committing,
\* StepsStarted or StepsDone when the stage of the write turn's transaction
\* moved there; Leave when p gave up a turn; Abandon when its waiting ticket
\* went without a grant; Request when it joined the queue; a grant is not an
\* input (the shell wakes the waiter), except under FuseTurn, where a free
\* turn is granted by the Request itself. Any other step, and every step of
\* the other plans, is dflt."
\* Literally: "dflt unless the machine is on and the step changed the stage,
\*   the owners or the queue; the first of those that applies names the act."
TurnAct(p, dflt) ==
    IF ~Machine THEN dflt
    ELSE IF stage' = "committing" /\ stage # "committing"
      THEN [input |-> [op |-> "Committing", by |-> p]]
    ELSE IF stage' = "stepping" /\ stage # "stepping"
      THEN [input |-> [op |-> "StepsStarted", by |-> p]]
    ELSE IF stage' = "stepped" /\ stage # "stepped"
      THEN [input |-> [op |-> "StepsDone", by |-> p]]
    ELSE IF Lost(p) # {}
      THEN [input |-> [op |-> "Leave", by |-> p, levels |-> LeftLevels(p)]]
    ELSE IF Len(waitq') < Len(waitq) /\ Gained(p) = {}
      THEN LET lv == CHOOSE v \in {"b", "w"} :
                       Queued(p, v)
                       /\ ~(\E i \in 1..Len(waitq') : waitq'[i] = Ticket(p, v))
           IN [input |-> [op |-> "Abandon", by |-> p, level |-> LvName(lv)]]
    ELSE IF Len(waitq') > Len(waitq)
      THEN ReqAct(p, waitq'[Len(waitq')].lv)
    ELSE IF Gained(p) # {}
      THEN LET l == CHOOSE x \in Gained(p) : TRUE
           IN IF waitq' = waitq
                THEN ReqAct(p, Lv(l))
                ELSE [shell |-> "Granted", by |-> p, level |-> LvName(Lv(l))]
    ELSE dflt

-----------------------------------------------------------------------------
(* The chain: blocks arrive (block fetch adds them to the primary chain). *)

\* In English: "A new block arrives on the primary chain."
\* Literally: "ext is idle, nextId is at most MaxBlocks, chain next appends
\*   nextId, nextId next is one more; nothing else changes."
ExtAdd ==
    /\ pc["ext"] = "x_idle"
    /\ nextId <= MaxBlocks
    /\ "InsertUnderWriter" \notin Mut
    /\ "InsertNoLock" \in Mut \/ Free("ins")
    /\ chain' = Append(chain, nextId)
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<pc, dur, cur, gen, csnap, tsnap, pubSet, owner, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Mutation: the chain insert is a writer job, so it takes the
\* writer mutex first and blockInsertMutex under it (the order the transitional
\* chainInserter would have if the writer owned the insert)."
\* Literally: "ext is idle with blocks left and takes tem; it goes to
\*   x_lockI."
ExtLockW ==
    /\ pc["ext"] = "x_idle"
    /\ nextId <= MaxBlocks
    /\ "InsertUnderWriter" \in Mut
    /\ Take("ext", "tem")
    /\ Goto("ext", "x_lockI")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Under that mutation: then blockInsertMutex."
\* Literally: "ext is at x_lockI and takes ins; it goes to x_add."
ExtLockI ==
    /\ pc["ext"] = "x_lockI"
    /\ Take("ext", "ins")
    /\ Goto("ext", "x_add")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Under that mutation: add the block and release both."
\* Literally: "ext is at x_add; chain next appends nextId; ext releases tem
\*   and ins and goes idle."
ExtAddU ==
    /\ pc["ext"] = "x_add"
    /\ chain' = Append(chain, nextId)
    /\ nextId' = nextId + 1
    /\ Release({"tem", "ins"} \cap Holds("ext"))
    /\ Goto("ext", "x_idle")
    /\ UNCHANGED <<dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Every block has arrived."
\* Literally: "ext is idle and nextId exceeds MaxBlocks; ext goes to done."
ExtDone ==
    /\ pc["ext"] = "x_idle"
    /\ nextId > MaxBlocks
    /\ Goto("ext", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, batch, snap, cand, rbP, rbTip,
                   undoQ, sj, rres, rcg, closed, okDurable, okMono, okChunk,
                   okPost, okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

-----------------------------------------------------------------------------
(* Post-commit steps on the caller's goroutine (machine plan, U1) *)

\* In English: "Process p runs the next post-commit step of its job kind k
\* (machine plan), on its own goroutine: sets applies the staged live-set
\* change; txEvents enqueues the Apply event of block blk (blocking while the
\* lane is full); the other steps touch nothing modelled. Checks: the step is
\* the canonical one at its position, and the live set holds the block when
\* its event is enqueued. Mutation StepsUnacked: the sets step is handed to
\* another goroutine and not waited for (it is applied by AsyncSets)."
\* Literally: "with step the next of Steps(k): txEvents needs room on the lane
\*   and appends the Apply event to lane and evHist, checking blk is in
\*   setHas; sets applies ms[p] to setHas (or only marks it pending under the
\*   mutation); okPost checks the step against Canon; the cursor mi[p] rises."
StepEffect(p, k, blks) ==
    LET lst  == StepsN(k, NBlk(k, blks))
        step == lst[mi[p] + 1]
    IN
    /\ IF step = "txEvents"
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, [k |-> "apply",
                                     b |-> blks[TxIdx(lst, mi[p] + 1)]])
            /\ evHist' = Append(evHist, [k |-> "apply",
                                         b |-> blks[TxIdx(lst, mi[p] + 1)]])
            /\ okSets' = (okSets /\ blks[TxIdx(lst, mi[p] + 1)] \in setHas)
            /\ UNCHANGED <<setHas, ms>>
       ELSE IF step = "sets"
       THEN /\ IF "StepsUnacked" \in Mut
               THEN /\ ms' = [ms EXCEPT ![p].pend = TRUE]
                    /\ UNCHANGED setHas
               ELSE /\ setHas' = (setHas \ ms[p].del) \cup ms[p].add
                    /\ UNCHANGED ms
            /\ UNCHANGED <<lane, evHist, okSets>>
       ELSE UNCHANGED <<lane, evHist, okSets, setHas, ms>>
    /\ okPost' = (okPost /\ step = CanonN(k, NBlk(k, blks))[mi[p] + 1])
    /\ mi' = [mi EXCEPT ![p] = mi[p] + 1]

-----------------------------------------------------------------------------
(* The chunk-apply goroutine [D1] [D3] [D8] *)

\* In English: "The variables most apply steps leave alone."
\* Literally: "a tuple of variables."
ApplyVars == <<chain, nextId, dur, gen, csnap, tsnap, pubSet, rlocks, queue,
               out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
               setHas, rbP, rbTip, undoQ, sj, rres, rcg, closed, okDurable,
               okMono, okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "The reader gathers the blocks after the tip, unless a
\* rollback holds the gather lock's write side [D8]."
\* Literally: "apply is idle, cur is dur and a prefix of chain and the
\*   chain is longer, the batch is empty and gather is free; batch next is
\*   the chain blocks after cur, at most BatchMax of them."
ApplyGather ==
    /\ pc["apply"] = "a_idle"
    /\ ~ApplyStopping
    /\ cur = dur /\ IsPrefix(cur, chain) /\ Len(chain) > Len(cur)
    /\ batch = <<>>
    /\ Free("gather")
    /\ batch' = SubSeq(chain, Len(cur) + 1,
                       Min(Len(cur) + BatchMax, Len(chain)))
    /\ UNCHANGED <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet,
                   owner, rlocks, queue, res, out, wjob, wi, wcom, wset, open,
                   lane, evHist, applyLog, setHas, snap, cand, rbP, rbTip,
                   undoQ, sj, rres, rcg, closed, okDurable, okMono, okChunk,
                   okPost, okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Start a chunk with the next gathered blocks (one, or up to
\* BatchMax under MultiBlock): copy the tip."
\* Literally: "apply is idle with a non-empty batch and cur equal to dur;
\*   snap next is cur; for some n from 1 to the smaller of ChunkMax and the
\*   batch length, cand next is the batch's first n blocks and batch next the
\*   rest; apply goes to a_begin."
ApplyStart ==
    /\ pc["apply"] = "a_idle"
    /\ ~ApplyStopping
    /\ batch # <<>>
    /\ cur = dur
    /\ snap' = cur
    /\ \E n \in 1..Min(ChunkMax, Len(batch)) :
          /\ cand' = SubSeq(batch, 1, n)
          /\ batch' = SubSeq(batch, n + 1, Len(batch))
    /\ Goto("apply", "a_begin")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Rollover feature: the epoch rollover's job starts before the
\* next gathered block (a boundary-crossing batch deferred its remainder):
\* it copies the tip and has no block. It happens once, when exactly one block
\* is on the ledger (the epoch boundary sits between block 1 and block 2);
\* RoTrack marks it live."
\* Literally: "apply is idle with a non-empty batch, cur equal to dur and of
\*   length 1, and no rollover yet; snap next is cur, cand next is empty;
\*   apply goes to a_rq."
ApplyStartRo ==
    /\ "Rollover" \in Mut
    /\ pc["apply"] = "a_idle"
    /\ ~ApplyStopping
    /\ ro = "none"
    /\ batch # <<>>
    /\ cur = dur /\ Len(cur) = 1
    /\ snap' = cur
    /\ cand' = <<>>
    /\ Goto("apply", "a_rq")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, batch, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "The rollover is granted the boundary turn
\* (withRollbackBoundary, state.go 8870-8872: its ticket is the oldest of the
\* level and the turn is free). Mutation RolloverNoBoundary: it proceeds
\* without the turn (the code before the rollover held the boundary, F-B1)."
\* Literally: "apply is at a_rq; TakeT gives apply the boundary turn (or
\*   nothing under the mutation); apply goes to a_rg."
ApplyRoGrant ==
    /\ pc["apply"] = "a_rq"
    /\ IF "RolloverNoBoundary" \in Mut
       THEN UNCHANGED <<owner, turn>>
       ELSE TakeT("apply", "rbm", {})
    /\ Goto("apply", "a_rg")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "The gate opts.gated (state.go 8870-8882): inside the boundary
\* the rollover checks that its base is still on the primary chain, and
\* otherwise is stale (staleRollover): the boundary is left and the batch is
\* dropped. Mutation RolloverUngated: no check."
\* Literally: "apply is at a_rg; if snap is a prefix of chain (or under the
\*   mutation) apply goes to a_begin; otherwise it releases the boundary,
\*   empties the batch and goes to a_idle."
ApplyRoGate ==
    /\ pc["apply"] = "a_rg"
    /\ IF "RolloverUngated" \in Mut \/ IsPrefix(snap, chain)
       THEN /\ Goto("apply", "a_begin")
            /\ UNCHANGED <<owner, batch, turn>>
       ELSE /\ ReleaseT({"rbm"} \cap Holds("apply"))
            /\ batch' = <<>>
            /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<cur, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Begin the durable transition (fence.Begin, state.go 15219):
\* the generation fence's write side is taken and dropped at once, which
\* waits for a header pin to be released."
\* Literally: "apply is at a_begin and no pin is held; apply goes to a_lockW."
ApplyBegin ==
    /\ pc["apply"] = "a_begin"
    /\ Free("pin")
    /\ Goto("apply", "a_lockW")
    /\ UNCHANGED <<cur, batch, snap, cand, res, owner>> /\ UNCHANGED ApplyVars
    /\ UNCHANGED turn

\* In English: "Take transactionEventMutex (the writer mutex)."
\* Literally: "apply is at a_lockW and takes tem; it goes to a_check."
ApplyLockW ==
    /\ pc["apply"] = "a_lockW"
    /\ TakeLk("apply", "tem")
    /\ Goto("apply", "a_check")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "The tip check [D1]: the in-memory tip and the durable tip
\* are still the snapshot and the block is still on the chain; otherwise the
\* chunk is stale, the batch is dropped and the pipeline restarts."
\* Literally: "apply is at a_check; if cur and dur are snap and cand is on
\*   the chain, go to a_prepub under the mutation, else a_submit; otherwise
\*   release tem, empty the batch and go to a_idle."
ApplyCheck ==
    /\ pc["apply"] = "a_check"
    /\ IF cur = snap /\ dur = snap /\ Range(cand) \subseteq Range(chain)
       THEN /\ Goto("apply", IF "PublishBeforeCommit" \in Mut
                             THEN "a_prepub" ELSE "a_submit")
            /\ UNCHANGED <<owner, batch, turn>>
       ELSE /\ ReleaseT({"tem", "rbm"} \cap Holds("apply"))
            /\ batch' = <<>>
            /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<cur, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Mutation: publish the chunk's tip before it commits."
\* Literally: "apply is at a_prepub, ls is free and no reader holds it;
\*   with t the snapshot extended by cand, cur, gen, csnap, tsnap and pubSet
\*   record a full publication of t, and the checks are updated; apply goes
\*   to a_submit."
ApplyPrePub ==
    /\ pc["apply"] = "a_prepub"
    /\ Free("ls") /\ rlocks = {}
    /\ LET t == snap \o cand IN
       /\ cur' = t
       /\ gen' = gen + 1
       /\ csnap' = gen + 1
       /\ tsnap' = [gen |-> gen + 1, tip |-> t]
       /\ pubSet' = pubSet \cup {t}
       /\ okDurable' = (okDurable /\ t = dur)
       /\ okMono' = (okMono /\ Len(t) >= Len(tsnap.tip))
    /\ okChunk' = (okChunk /\ Range(cand) \subseteq Range(applyLog))
    /\ Goto("apply", "a_submit")
    /\ UNCHANGED <<chain, nextId, dur, owner, rlocks, queue, res, out, wjob,
                   wi, wcom, wset, open, lane, evHist, applyLog, setHas, batch,
                   snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed, okPost,
                   okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Submit the chunk job to the pool and wait for it."
\* Literally: "apply is at a_submit; queue next appends a chunk job for
\*   cand on snap; apply goes to a_wait."
ApplySubmit ==
    /\ pc["apply"] = "a_submit"
    /\ ~PoolRefuses
    /\ queue' = Append(queue, [kind |-> "chunk", own |-> "apply",
                               blk |-> cand, base |-> snap, fence |-> FALSE])
    /\ Goto("apply", "a_wait")
    /\ IF Machine
       THEN /\ stage' = "committing"
            /\ UNCHANGED <<waitq, mi, ms>>
            /\ IF "GrantDuringCommit" \in Mut
               THEN owner' = [owner EXCEPT !["tem"] = "none"]
               ELSE UNCHANGED owner
            /\ IF "EventsBeforeCommit" \in Mut
               THEN /\ Len(lane) < LaneCap
                    /\ cand # <<>>
                    /\ lane' = Append(lane, [k |-> "apply", b |-> Head(cand)])
                    /\ evHist' = Append(evHist,
                                        [k |-> "apply", b |-> Head(cand)])
               ELSE UNCHANGED <<lane, evHist>>
       ELSE UNCHANGED <<turn, owner, lane, evHist>>
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet,
                   rlocks, res, out, wjob, wi, wcom, wset, open,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "The result arrives. Stale: release the mutex and restart.
\* Committed: release the mutex (in the fix, keep it until published) and
\* go publish."
\* Literally: "apply is at a_wait and its result is set; the result is
\*   cleared; if stale, release tem, empty the batch and go idle; else
\*   release tem unless PublishInWriter, and go to a_pub1 (or idle when the
\*   tip was published before the commit)."
ApplyResult ==
    /\ pc["apply"] = "a_wait"
    /\ res["apply"] # "none"
    /\ res' = [res EXCEPT !["apply"] = "none"]
    /\ IF res["apply"] = "stale"
       THEN /\ ReleaseT({"tem", "rbm"} \cap Holds("apply"))
            /\ batch' = <<>> /\ Goto("apply", "a_idle")
       ELSE /\ IF Machine
               THEN /\ Goto("apply", "a_step")
                    /\ mi' = [mi EXCEPT !["apply"] = 0]
                    /\ IF "LeaveBeforeSteps" \in Mut
                       THEN /\ owner' = [owner EXCEPT !["tem"] = "none"]
                            /\ stage' = "none"
                       ELSE /\ UNCHANGED owner /\ stage' = "stepping"
                    /\ UNCHANGED <<waitq, ms>>
               ELSE /\ IF "PublishInWriter" \in Mut THEN UNCHANGED owner
                                                     ELSE Release({"tem"})
                    /\ UNCHANGED turn
                    /\ Goto("apply", IF "PublishBeforeCommit" \in Mut
                                     THEN "a_idle" ELSE "a_pub1")
            /\ UNCHANGED batch
    /\ UNCHANGED <<cur, snap, cand>> /\ UNCHANGED ApplyVars

\* In English: "Publish the chunk's tip [D3]: ls.Lock, currentTip, the
\* consensus pointer."
\* Literally: "apply is at a_pub1; Pub1 of snap extended by cand, cause
\*   apply; okChunk next requires cand in applyLog; apply goes to a_pub2."
ApplyPub1 ==
    /\ pc["apply"] = "a_pub1"
    /\ Pub1("apply", snap \o cand, "apply")
    /\ okChunk' = (okChunk /\ Range(cand) \subseteq Range(applyLog))
    /\ Goto("apply", "a_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okPost, okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "The tip pointer; unlock (and in the fix the writer mutex);
\* the tip event is then published with no lock held."
\* Literally: "apply is at a_pub2; Pub2; release ls and tem where held;
\*   apply goes idle."
ApplyPub2 ==
    /\ pc["apply"] = "a_pub2"
    /\ Pub2
    /\ ReleaseT({"ls", "tem", "rbm"} \cap Holds("apply"))
    /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, rlocks, queue, res,
                   out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
                   setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "The in-memory tip is not the durable one, or the durable
\* ledger is not on the chain (a rollback raced this goroutine): the chain
\* iterator's rollback (processChainIteratorRollback, state.go 5840-5905)
\* takes the mutex, rolls the ledger back to its common ancestor with the
\* chain, emits undo events for the durable blocks it removes (read from
\* the durable tip), and publishes. The pipeline restart that precedes it
\* is abstracted."
\* Literally: "apply is idle, cur differs from dur or dur is not a prefix
\*   of chain, the gather lock is free (the iterator reads the chain under
\*   it); apply takes tem, drops its batch and goes to a_heal."
ApplyHeal ==
    /\ pc["apply"] = "a_idle"
    /\ cur # dur \/ ~IsPrefix(dur, chain)
    /\ IF Machine
       THEN /\ Goto("apply", "a_hq")
            /\ UNCHANGED owner
       ELSE /\ Free("gather")
            /\ Free("rbm") /\ Free("tem")
            /\ owner' = [owner EXCEPT !["rbm"] = "apply", !["tem"] = "apply"]
            /\ Goto("apply", "a_heal")
    /\ batch' = <<>>
    /\ UNCHANGED turn
    /\ UNCHANGED <<cur, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Machine plan: the iterator rollback is granted the boundary
\* turn (withRollbackBoundary); it requests the write turn only after it holds
\* the boundary, as the code does, so a ticket for the write turn never waits
\* behind a holder that needs the boundary."
\* Literally: "apply is at a_hq; TakeT gives apply the boundary turn; apply
\*   goes to a_hw."
ApplyHealGrantB ==
    /\ Machine
    /\ pc["apply"] = "a_hq"
    /\ TakeT("apply", "rbm", {})
    /\ Goto("apply", "a_hw")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Machine plan: then the write turn (its ticket is the oldest of
\* its level and the turn is free); the rollback starts. The earlier model also
\* required the gather lock to be free; it always is while apply holds the
\* boundary, because every holder of gather holds the boundary too."
\* Literally: "apply is at a_hw; TakeT gives apply the write turn; apply goes
\*   to a_heal."
ApplyHealGrantW ==
    /\ Machine
    /\ pc["apply"] = "a_hw"
    /\ TakeT("apply", "tem", {})
    /\ Goto("apply", "a_heal")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Machine plan: the chunk goroutine runs the next post-commit
\* step of its own transaction after the commit returned (the shell's
\* acknowledged Run/Done loop, on the caller's goroutine). The write turn is
\* still held; after the last step the stage is stepped."
\* Literally: "apply is at a_step with a step left; StepEffect runs it; after
\*   the last step apply goes to a_leave (or to a_pub1 under
\*   LeaveBeforeSteps, which left already) and the stage is stepped while
\*   apply holds the write turn."
ApplyStep ==
    /\ Machine
    /\ pc["apply"] = "a_step"
    /\ mi["apply"] < Len(StepsN("chunk", Len(cand)))
    /\ StepEffect("apply", "chunk", cand)
    /\ IF mi["apply"] + 1 = Len(StepsN("chunk", Len(cand)))
       THEN /\ Goto("apply", IF "LeaveBeforeSteps" \in Mut
                             THEN "a_pub1" ELSE "a_leave")
            /\ IF write = "apply" THEN stage' = "stepped"
                                   ELSE UNCHANGED stage
       ELSE UNCHANGED <<pc, stage>>
    /\ UNCHANGED <<waitq, owner, cur, batch, snap, cand, res>>
    /\ UNCHANGED <<chain, nextId, dur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, out, wjob, wi, wcom, wset, open, applyLog, rbP,
                   rbTip, undoQ, sj, rres, rcg, closed, okDurable, okMono,
                   okChunk, okPostCom, okExcl>>

\* In English: "The iterator rollback is needed: the in-memory tip is not the
\* durable one, or the durable ledger is not on the chain."
\* Literally: "cur differs from dur or dur is not a prefix of chain."
HealNeeded == cur # dur \/ ~IsPrefix(dur, chain)

\* In English: "Mutation HealRecheck (machine plan): the iterator rollback
\* re-reads the tips once it holds both turns, and gives them back if a
\* rollback that held the boundary first has already repaired them. The code
\* (processChainIteratorRollback, state.go 5859-5920) decides outside the
\* boundary and does not look again before it publishes; the owner plan
\* decides and locks in one step, so it never heals a repaired ledger."
\* Literally: "apply is at a_heal under HealRecheck and HealNeeded is false:
\* it releases both turns and goes to a_idle."
ApplyHealSkip ==
    /\ Machine /\ "HealRecheck" \in Mut
    /\ pc["apply"] = "a_heal"
    /\ ~HealNeeded
    /\ ReleaseT({"tem", "rbm"})
    /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Machine plan: the chunk goroutine leaves the write turn, after
\* the last step was acknowledged (Leave), and goes to publish."
\* Literally: "apply is at a_leave; it releases the write turn (stage back to
\*   none); apply goes to a_pub1."
ApplyLeave ==
    /\ Machine
    /\ pc["apply"] = "a_leave"
    /\ ReleaseT({"tem"})
    /\ Goto("apply", "a_pub1")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Truncate the durable ledger to its common ancestor with the
\* chain, and queue the undo events of what it removed."
\* Literally: "with n the common prefix length of dur and chain, dur next
\*   is its first n blocks and the undo queue of apply is the undo events
\*   of dur above n."
ApplyHealTrunc ==
    /\ pc["apply"] = "a_heal"
    /\ "HealRecheck" \in Mut => HealNeeded
    /\ LET n == Common(dur, chain) IN
       /\ dur' = SubSeq(dur, 1, n)
       /\ undoQ' = [undoQ EXCEPT !["apply"] = UndoAbove(dur, n)]
       /\ setHas' = setHas \ Range(SubSeq(dur, n + 1, Len(dur)))
    /\ Goto("apply", "a_healU")
    /\ UNCHANGED <<chain, nextId, cur, gen, csnap, tsnap, pubSet, owner, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, batch, snap, cand, rbP, rbTip, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Emit the undo events, mutex held, then publish."
\* Literally: "if the undo queue of apply is not empty and the lane has
\*   room, move its head to the lane and to evHist; otherwise go to
\*   a_heal1."
ApplyHealUndo ==
    /\ pc["apply"] = "a_healU"
    /\ IF undoQ["apply"] # <<>>
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, Head(undoQ["apply"]))
            /\ evHist' = Append(evHist, Head(undoQ["apply"]))
            /\ undoQ' = [undoQ EXCEPT !["apply"] = Tail(undoQ["apply"])]
            /\ UNCHANGED pc
       ELSE /\ Goto("apply", "a_heal1")
            /\ UNCHANGED <<lane, evHist, undoQ>>
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, sj, rres,
                   rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Publish the durable tip as a rollback."
\* Literally: "Pub1 of dur by apply for cause rollback; go to a_pub2."
ApplyHeal1 ==
    /\ pc["apply"] = "a_heal1"
    /\ Pub1("apply", dur, "rollback")
    /\ Goto("apply", "a_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okChunk, okPost, okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Nothing left to apply and nothing else will change the
\* chain or the ledger: the goroutine ends (Close cancels it)."
\* Literally: "apply is idle, cur is dur, the batch is empty, the chain is
\*   cur, and ext, peer and recov are done; apply goes to done."
ApplyDone ==
    /\ pc["apply"] = "a_idle"
    /\ cur = dur /\ batch = <<>> /\ chain = cur
    /\ pc["ext"] = "done" /\ pc["peer"] = "done" /\ pc["recov"] = "done"
    /\ Goto("apply", "done")
    /\ UNCHANGED <<cur, owner, batch, snap, cand, res>> /\ UNCHANGED ApplyVars
    /\ UNCHANGED turn

\* In English: "The pool refused the chunk's submit: the chunk fails with the
\* pool's error, the write turn and the boundary (a rollover's) are left by the
\* deferred endWrite and the boundary's End, and the block-apply goroutine ends
\* with the batch dropped (Close is shutting the ledger down). Nothing repairs
\* the ledger after this, so closed becomes "refused", which exempts the
\* convergence properties: they describe a run that ends by itself, not one
\* that Close cut short."
\* Literally: "apply is at a_submit and PoolRefuses; closed next is refused; it
\*   releases what it holds, empties its batch and goes to done."
ApplyRefused ==
    /\ pc["apply"] = "a_submit"
    /\ PoolRefuses
    /\ closed' = "refused"
    /\ ReleaseT(Holds("apply"))
    /\ batch' = <<>>
    /\ Goto("apply", "done")
    /\ UNCHANGED <<cur, snap, cand, res>>
    /\ UNCHANGED <<chain, nextId, dur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, rbP, rbTip, undoQ, sj, rres, rcg,
                   okDurable, okMono, okChunk, okPost, okPostCom, okSets,
                   okExcl>>

\* In English: "Ordered Close: the apply loop observes its cancelled context at
\* rest and returns. It starts no new chunk (ApplyGather, ApplyStart and
\* ApplyStartRo are off once ApplyStopping) and drops a batch it gathered. It
\* returns only with the in-memory tip equal to the durable one: a stale
\* publish (F-W1) left by its last chunk is healed first (ApplyHeal stays
\* enabled), so the heal is in-flight work Close waits for, not work it
\* refuses. Mutation StopNoHeal: the loop returns with a stale publish in
\* place. Go (8c87b0061): ledgerProcessBlocks returns on processCtx
\* (state.go 3194) without that check; the design adds it."
\* Literally: "ApplyStopping, apply is at a_idle and cur is dur (any tip under
\*   StopNoHeal); the batch empties
\*   and apply goes to done."
ApplyStop ==
    /\ ApplyStopping
    /\ pc["apply"] = "a_idle"
    /\ "StopNoHeal" \in Mut \/ cur = dur
    /\ batch' = <<>>
    /\ Goto("apply", "done")
    /\ UNCHANGED <<cur, owner, snap, cand, res>> /\ UNCHANGED ApplyVars
    /\ UNCHANGED turn

\* In English: "Any step of the apply goroutine."
\* Literally: "the disjunction of its actions."
Apply == ~ReplayBusy /\
         (
     \/ ApplyGather /\ act' = TurnAct("apply", Sh("ApplyGather", "apply"))
     \/ ApplyStart /\ act' = TurnAct("apply", Sh("ApplyStart", "apply"))
     \/ ApplyBegin /\ act' = TurnAct("apply", Sh("ApplyBegin", "apply"))
     \/ ApplyLockW /\ act' = TurnAct("apply", Sh("ApplyLockW", "apply"))
     \/ ApplyCheck /\ act' = TurnAct("apply", Sh("ApplyCheck", "apply"))
     \/ ApplyPrePub /\ act' = TurnAct("apply", Sh("ApplyPrePub", "apply"))
     \/ ApplySubmit /\ act' = TurnAct("apply", Sh("ApplySubmit", "apply"))
     \/ ApplyResult /\ act' = TurnAct("apply", Sh("ApplyResult", "apply"))
     \/ ApplyPub1 /\ act' = TurnAct("apply", Sh("ApplyPub1", "apply"))
     \/ ApplyPub2 /\ act' = TurnAct("apply", Sh("ApplyPub2", "apply"))
     \/ ApplyHeal /\ act' = TurnAct("apply", Sh("ApplyHeal", "apply"))
     \/ ApplyHealTrunc /\ act' = TurnAct("apply", Sh("ApplyHealTrunc", "apply"))
     \/ ApplyHealUndo /\ act' = TurnAct("apply", Sh("ApplyHealUndo", "apply"))
     \/ ApplyHeal1 /\ act' = TurnAct("apply", Sh("ApplyHeal1", "apply"))
     \/ ApplyDone /\ act' = TurnAct("apply", Sh("ApplyDone", "apply"))
     \/ ApplyStop /\ act' = TurnAct("apply", Sh("ApplyStop", "apply"))
     \/ ApplyHealGrantB /\ act' = TurnAct("apply", Sh("ApplyHealGrantB", "apply"))
     \/ ApplyHealGrantW /\ act' = TurnAct("apply", Sh("ApplyHealGrantW", "apply"))
     \/ ApplyHealSkip /\ act' = TurnAct("apply", Sh("ApplyHealSkip", "apply"))
     \/ ApplyRefused /\ act' = TurnAct("apply", Sh("ApplyRefused", "apply"))
     \/ ApplyStep /\ act' = TurnAct("apply", [perform |-> "PostCommitStep", by |-> "apply", n |-> mi["apply"] + 1])
     \/ TurnReq("apply") /\ act' = TurnAct("apply", Sh("TurnReq", "apply"))
     \/ ApplyLeave /\ act' = TurnAct("apply", Sh("ApplyLeave", "apply"))
     \/ ApplyStartRo /\ act' = TurnAct("apply", Sh("ApplyStartRo", "apply"))
     \/ ApplyRoGrant /\ act' = TurnAct("apply", Sh("ApplyRoGrant", "apply"))
     \/ ApplyRoGate /\ act' = TurnAct("apply", Sh("ApplyRoGate", "apply"))
         )

-----------------------------------------------------------------------------
(* The peer-driven rollback [D4] *)

\* In English: "The variables most peer steps leave alone."
\* Literally: "a tuple of variables."
PeerVars == <<nextId, dur, gen, csnap, tsnap, pubSet, rlocks, out, wjob, wi,
              wcom, wset, open, applyLog, setHas, batch, snap, cand, sj, rres,
              rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom,
              okSets>>

\* In English: "A rollback to height p below the chain tip. A chain-sync
\* rollback (PeerKind peer) is reached with chainsyncMutex held; it takes
\* rollbackMutex. A replay-recovery rewind (PeerKind replay) runs on the
\* apply goroutine, which must be idle, and takes rollbackMutex only. Or no
\* rollback happens."
\* Literally: "peer is idle; either the chain is not empty, some p below
\*   its length becomes rbP of peer, rbm is free and becomes peer's, and
\*   for a chain-sync rollback intake is free and becomes peer's too, for a
\*   recovery the apply goroutine is idle; peer goes to p_begin; or it goes
\*   to done."
PeerStart ==
    /\ ~Machine
    /\ pc["peer"] = "p_idle"
    /\ \/ /\ Len(chain) >= 1
          /\ \E p \in 0..(Len(chain) - 1) :
                rbP' = [rbP EXCEPT !["peer"] = p]
          /\ Free("rbm")
          /\ IF PeerKind = "peer"
             THEN /\ Free("intake")
                  /\ owner' = [owner EXCEPT !["intake"] = "peer",
                                            !["rbm"] = "peer"]
             ELSE /\ pc["apply"] = "a_idle"
                  /\ owner' = [owner EXCEPT !["rbm"] = "peer"]
          /\ Goto("peer", "p_begin")
       \/ /\ Goto("peer", "done") /\ UNCHANGED <<owner, rbP>>
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbTip, undoQ, okExcl>>
    /\ UNCHANGED turn
    /\ UNCHANGED PeerVars

\* In English: "Machine plan: the peer rollback decides to run. A chain-sync
\* rollback is reached with chainsyncMutex held, so it takes intake now; a
\* recovery rewind needs the apply goroutine idle. It then waits for the
\* boundary turn. Or no rollback happens. The caller reads nothing of the chain
\* here: whether there is anything to roll back is found out after the grant
\* (PeerPick); AbandonLate restores the guard of the earlier model. Once
\* ordered Close is Stopping a new rollback does not start: the facade
\* refuses it before any turn request (the chain-sync handler's subscription
\* is removed and waited for, state.go 3666-3693 at 8c87b0061)."
\* Literally: "peer is idle; unless Stopping, intake becomes peer's (or apply
\*   is idle) and peer goes to p_bq; or peer goes to done."
PeerStartM ==
    /\ Machine
    /\ pc["peer"] = "p_idle"
    /\ \/ /\ ~Stopping
          /\ "AbandonLate" \in Mut => Len(chain) >= 1
          /\ IF PeerKind = "peer"
             THEN /\ Free("intake")
                  /\ owner' = [owner EXCEPT !["intake"] = "peer"]
             ELSE /\ pc["apply"] = "a_idle"
                  /\ UNCHANGED owner
          /\ Goto("peer", "p_bq")
       \/ /\ Goto("peer", "done") /\ UNCHANGED owner
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, turn>>
    /\ UNCHANGED PeerVars

\* In English: "Machine plan: the peer rollback is granted the boundary turn
\* (its ticket is the oldest of that level and the turn is free). The grant
\* looks at nothing: StartTurn returns when the machine has granted (shell.go
\* start), whatever the chain holds. AbandonLate restores the earlier model's
\* guard on the grant, which read the chain the waiter does not hold."
\* Literally: "peer is at p_bq (and, under AbandonLate, the chain is not
\*   empty); TakeT gives peer the boundary turn; peer goes to p_pick."
PeerGrantB ==
    /\ Machine
    /\ pc["peer"] = "p_bq"
    /\ "AbandonLate" \in Mut => Len(chain) >= 1
    /\ IF "NoBoundary" \in Mut
       THEN UNCHANGED <<owner, turn>>
       ELSE TakeT("peer", "rbm", {})
    /\ Goto("peer", "p_pick")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Machine plan: holding the boundary, the peer looks at the chain
\* (resolveRollbackTarget under the boundary: rollbacks truncate the chain only
\* inside it) and either picks a rollback point below its tip, or finds nothing
\* to roll back and leaves the boundary and intake (the caller returns an
\* error). Granted and then empty is a state Go has: the chain can be empty
\* when the turn is granted."
\* Literally: "peer is at p_pick; if the chain is not empty, some p below its
\*   length becomes rbP of peer and peer goes to AfterPick; otherwise peer
\*   releases everything it holds and goes to done."
PeerPick ==
    /\ Machine
    /\ pc["peer"] = "p_pick"
    /\ IF Len(chain) >= 1
       THEN /\ \E p \in 0..(Len(chain) - 1) : rbP' = [rbP EXCEPT !["peer"] = p]
            /\ Goto("peer", AfterPick)
            /\ UNCHANGED <<owner, turn>>
       ELSE /\ ReleaseT(Holds("peer"))
            /\ Goto("peer", "done")
            /\ UNCHANGED rbP
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "AbandonLate (the earlier model; Go never does this): the chain
\* was rewound to nothing while the peer waited, so its rollback has no target:
\* it abandons its ticket and ends. Production abandons nothing: every turn
\* request uses context.WithoutCancel (tip_turns.go 110, 132, 154, 171) and the
\* machine refuses an Abandon of a ticket that was granted (ErrNotQueued)."
\* Literally: "peer is at p_bq and the chain is empty; the ticket (if any) is
\*   dropped; peer releases intake and goes to done."
PeerAbandon ==
    /\ Machine /\ "AbandonLate" \in Mut
    /\ pc["peer"] = "p_bq"
    /\ chain = <<>>
    /\ waitq' = IF Queued("peer", "b") THEN Remove(waitq, "peer", "b")
                                         ELSE waitq
    /\ Release(Holds("peer"))
    /\ Goto("peer", "done")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, stage, mi, ms>>
    /\ UNCHANGED PeerVars

\* In English: "Machine plan, Seal feature: the fork switch's boundary Request
\* returns ErrSealed (the ledger is sealed), so it gives up as at a preflight
\* refusal: it holds only intake, which it releases, and ends. It never joined
\* the queue and changed no turn. The act is the Request with refused =
\* Sealed, an input Go also refuses."
\* Literally: "SealRefusesRequest; peer releases what it holds (intake) and goes
\*   to done; the queue is unchanged."
PeerRefuseReq ==
    /\ Machine
    /\ SealRefusesRequest
    /\ Release(Holds("peer"))
    /\ Goto("peer", "done")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, stage, mi, ms, waitq>>
    /\ UNCHANGED PeerVars

\* In English: "Begin the durable transition (the generation fence's write
\* side, taken and dropped: it waits for a header pin to be released). In the
\* machine plan this is the ledger half's Begin (state.go 4889), reached from
\* p_read with the boundary, intake and gather held and ins and the write turn
\* given back; in the other plans it comes first, as at ad15becff."
\* Literally: "peer is at p_begin and no pin is held; in the machine plan it
\*   goes to p_sub, else a chain-sync rollback goes to p_gather and a recovery
\*   to its first lock."
PeerBegin ==
    /\ pc["peer"] = "p_begin"
    /\ Free("pin")
    /\ Goto("peer", IF BeginLate THEN "p_sub"
                    ELSE IF PeerKind = "peer" THEN "p_gather" ELSE FirstLock)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, owner>>
    /\ UNCHANGED PeerVars
    /\ UNCHANGED turn

\* In English: "Take blockPipelineGatherMutex's write side for the rest of
\* the rollback (a chain-sync rollback only)."
\* Literally: "peer is at p_gather and takes gather; it goes to AfterGather."
PeerGather ==
    /\ pc["peer"] = "p_gather"
    /\ Take("peer", "gather")
    /\ Goto("peer", AfterGather)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars
    /\ UNCHANGED turn

\* In English: "Take blockInsertMutex (state.go 5504, replay_recovery.go 1118
\* and 1290), which excludes every chain insert; under FetchNotIns,
\* chainsyncBlockfetchMutex instead, as at 9c3aae104."
\* Literally: "peer is at p_lockF and takes ins (fetch under the mutation);
\*   it goes to p_lockW, or to AfterLocks under InsInsideWriter."
PeerLockF ==
    /\ pc["peer"] = "p_lockF"
    /\ Take("peer", IF "FetchNotIns" \in Mut THEN "fetch" ELSE "ins")
    /\ Goto("peer", IF "InsInsideWriter" \in Mut THEN AfterLocks ELSE "p_lockW")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars
    /\ UNCHANGED turn

\* In English: "Take transactionEventMutex; the preflight reads the
\* committed blocks above the point to undo."
\* Literally: "peer is at p_lockW and takes tem; its undo queue becomes the
\*   undo events of dur above rbP; it goes to AfterLocks, or to p_lockF
\*   under InsInsideWriter."
PeerLockW ==
    /\ pc["peer"] = "p_lockW"
    /\ IF Machine /\ "UndoOutsideTurn" \in Mut
       THEN UNCHANGED <<owner, turn>>
       ELSE TakeLk("peer", "tem")
    /\ undoQ' = [undoQ EXCEPT !["peer"] = UndoAbove(dur, rbP["peer"])]
    /\ Goto("peer", IF "InsInsideWriter" \in Mut THEN "p_lockF" ELSE AfterLocks)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "The fork switch's preflight (fork_candidate.go 98-106): inside
\* the boundary, with the write turn held, it refuses when the ledger is
\* sealed. A refusal happens before any chain truncation: it gives back every
\* turn and lock and ends the rollback."
\* Literally: "peer is at p_sealchk; if Sealed, peer releases everything it
\*   holds, clears its undo queue and goes to done; otherwise it goes to
\*   AfterChk."
PeerSealCheck ==
    /\ pc["peer"] = "p_sealchk"
    /\ IF Stored
       THEN /\ ReleaseT(Holds("peer"))
            /\ undoQ' = [undoQ EXCEPT !["peer"] = <<>>]
            /\ Goto("peer", "done")
       ELSE /\ Goto("peer", AfterChk)
            /\ UNCHANGED <<owner, undoQ, turn>>
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "The preflight finishes a pending rollback intent first
\* (recoverRollbackIntentLocked, rollback_intent.go 475-552), which runs a
\* ledger rollback of its own: it waits for ls and the fence's write side
\* while holding what the caller holds. Only the wait is modelled."
\* Literally: "peer is at p_intent; ls is free with no read holder and no
\*   pin is held; peer goes to p_undo."
PeerIntent ==
    /\ pc["peer"] = "p_intent"
    /\ Free("ls") /\ rlocks = {} /\ Free("pin")
    /\ Goto("peer", IF Machine THEN "p_il" ELSE "p_undo")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, owner>>
    /\ UNCHANGED PeerVars
    /\ UNCHANGED turn

\* In English: "Machine plan: the peer's settle of a prior intent asks for the
\* write turn as an Intent request, naming no boundary (startWrite, not
\* startWriteIn): it is granted in request order behind a chunk that holds the
\* turn (rollback_intent.go 492)."
\* Literally: "peer is at p_iq; TakeT gives peer the write turn; peer goes to
\*   p_intent."
PeerIntentGrant ==
    /\ Machine
    /\ pc["peer"] = "p_iq"
    /\ TakeT("peer", "tem", {})
    /\ Goto("peer", "p_intent")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Machine plan: the settle returns and its write turn is left
\* (endWrite), the boundary kept; the peer goes on to take blockInsertMutex."
\* Literally: "peer is at p_il; it releases the write turn and goes to
\*   FirstLock."
PeerIntentLeave ==
    /\ Machine
    /\ pc["peer"] = "p_il"
    /\ ReleaseT({"tem"} \cap Holds("peer"))
    /\ Goto("peer", FirstLock)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Emit each undo event on the ordered lane (blocking while it
\* is full), then truncate the chain and release both mutexes."
\* Literally: "peer is at p_undo; if its undo queue is not empty and the
\*   lane has room, the head moves to the lane and evHist; otherwise chain
\*   and rbTip next are the first rbP blocks, fetch and tem (only fetch in
\*   the fix) are released and peer goes to p_read. Either way okExcl notes a
\*   rollback act."
PeerUndo ==
    /\ pc["peer"] = "p_undo"
    /\ IF undoQ["peer"] # <<>>
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, Head(undoQ["peer"]))
            /\ evHist' = Append(evHist, Head(undoQ["peer"]))
            /\ undoQ' = [undoQ EXCEPT !["peer"] = Tail(undoQ["peer"])]
            /\ NoteRollbackAct
            /\ UNCHANGED <<chain, rbTip, owner, pc, turn>>
       ELSE /\ chain' = SubSeq(chain, 1, rbP["peer"])
            /\ rbTip' = SubSeq(chain, 1, rbP["peer"])
            /\ ReleaseT((IF Fix THEN {"ins", "fetch"}
                                  ELSE {"ins", "fetch", "tem"})
                        \cap Holds("peer"))
            /\ NoteRollbackAct
            /\ Goto("peer", "p_read")
            /\ UNCHANGED <<lane, evHist, undoQ>>
    /\ UNCHANGED <<cur, queue, res, rbP>>
    /\ UNCHANGED PeerVars

\* In English: "Read currentTip: if it is the point, the ledger is done;
\* otherwise take rewardPrecomputeWriteMu briefly to bump the fences."
\* Literally: "peer is at p_read; if cur is rbTip, release every lock and
\*   go to done; otherwise fence is free and peer goes to p_lockW2 in the
\*   target (not in the fix), to p_begin in the machine plan, else p_sub."
PeerRead ==
    /\ pc["peer"] = "p_read"
    /\ IF cur = rbTip
       THEN /\ ReleaseT(Holds("peer")) /\ Goto("peer", "done")
       ELSE /\ Free("fence")
            /\ Goto("peer", IF Single /\ ~Fix THEN "p_lockW2"
                         ELSE IF BeginLate THEN "p_begin" ELSE "p_sub")
            /\ UNCHANGED <<owner, turn>>
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Target: the truncation is a writer job."
\* Literally: "peer is at p_lockW2 and takes tem; it goes to p_sub."
PeerLockW2 ==
    /\ pc["peer"] = "p_lockW2"
    /\ Take("peer", "tem")
    /\ Goto("peer", "p_sub")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars
    /\ UNCHANGED turn

\* In English: "Submit the truncation to the pool and wait."
\* Literally: "peer is at p_sub; queue next appends a truncation job to
\*   rbP; peer goes to p_wait."
PeerSub ==
    /\ pc["peer"] = "p_sub"
    /\ ~PoolRefuses
    /\ queue' = Append(queue, [kind |-> "trunc", own |-> "peer",
                               tgt |-> rbP["peer"], fence |-> FALSE])
    /\ Goto("peer", "p_wait")
    /\ UNCHANGED <<chain, cur, owner, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars
    /\ UNCHANGED turn

\* In English: "The truncation committed; release the writer mutex (target)
\* unless the fix publishes under it."
\* Literally: "peer is at p_wait with its result set; the result is
\*   cleared; tem is released if held, unless PublishInWriter; peer goes to
\*   p_pub1."
PeerResult ==
    /\ pc["peer"] = "p_wait"
    /\ res["peer"] # "none"
    /\ res' = [res EXCEPT !["peer"] = "none"]
    /\ IF Machine
       THEN /\ Goto("peer", "p_step")
            /\ mi' = [mi EXCEPT !["peer"] = 0]
            /\ UNCHANGED <<owner, stage, waitq, ms>>
       ELSE /\ IF "PublishInWriter" \in Mut THEN UNCHANGED owner
                                             ELSE Release({"tem"} \cap Holds("peer"))
            /\ Goto("peer", "p_pub1")
            /\ UNCHANGED turn
    /\ UNCHANGED <<chain, cur, queue, lane, evHist, rbP, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Machine plan: the peer's truncation job committed; its ledger
\* half runs the job's post-commit steps on its own goroutine, with no write
\* turn (the peer's ledger half stays outside the writer)."
\* Literally: "peer is at p_step with a step left; StepEffect runs it; after
\*   the last step peer goes to p_pub1."
PeerStep ==
    /\ Machine
    /\ pc["peer"] = "p_step"
    /\ mi["peer"] < Len(Steps("trunc"))
    /\ StepEffect("peer", "trunc", <<>>)
    /\ IF mi["peer"] + 1 = Len(Steps("trunc"))
       THEN Goto("peer", "p_pub1") ELSE UNCHANGED pc
    /\ UNCHANGED <<waitq, stage, owner, chain, cur, queue, res, rbP, rbTip,
                   undoQ, okExcl>>
    /\ UNCHANGED <<nextId, dur, gen, csnap, tsnap, pubSet, rlocks, out, wjob,
                   wi, wcom, wset, open, applyLog, batch, snap, cand, sj, rres,
                   rcg, closed, okDurable, okMono, okChunk, okPostCom>>

\* In English: "Publish the truncation's tip [D4]."
\* Literally: "peer is at p_pub1; Pub1 of its truncation's tip, cause
\*   rollback; peer goes to p_pub2."
PeerPub1 ==
    /\ pc["peer"] = "p_pub1"
    /\ Pub1("peer", out["peer"].tip, "rollback")
    /\ Goto("peer", "p_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okChunk, okPost, okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Finish publishing and release every lock."
\* Literally: "peer is at p_pub2; Pub2; release every lock peer holds; peer
\*   goes to done."
PeerPub2 ==
    /\ pc["peer"] = "p_pub2"
    /\ Pub2
    /\ ReleaseT(Holds("peer"))
    /\ Goto("peer", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, rlocks, queue, res,
                   out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
                   setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "The pool refused the peer's truncation job after its chain
\* truncation: the ledger half returns an error with the chain rewound and the
\* ledger not (reportFailedLedgerRollbackAfterTruncation, state.go 5700-5720),
\* which is fatal for the process. The peer leaves its turns and locks and ends;
\* closed becomes "refused", which exempts the convergence properties."
\* Literally: "peer is at p_sub and PoolRefuses; closed next is fatal; peer
\*   releases everything it holds and goes to done."
PeerRefused ==
    /\ pc["peer"] = "p_sub"
    /\ PoolRefuses
    /\ closed' = "refused"
    /\ ReleaseT(Holds("peer"))
    /\ Goto("peer", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Any step of the peer rollback."
\* Literally: "the disjunction of its actions."
Peer ==
    \/ PeerStart /\ act' = TurnAct("peer", Sh("PeerStart", "peer"))
    \/ PeerBegin /\ act' = TurnAct("peer", Sh("PeerBegin", "peer"))
    \/ PeerGather /\ act' = TurnAct("peer", Sh("PeerGather", "peer"))
    \/ PeerLockF /\ act' = TurnAct("peer", Sh("PeerLockF", "peer"))
    \/ PeerLockW /\ act' = TurnAct("peer", Sh("PeerLockW", "peer"))
    \/ PeerIntent /\ act' = TurnAct("peer", Sh("PeerIntent", "peer"))
    \/ PeerUndo /\ act' = TurnAct("peer", Sh("PeerUndo", "peer"))
    \/ PeerRead /\ act' = TurnAct("peer", Sh("PeerRead", "peer"))
    \/ PeerLockW2 /\ act' = TurnAct("peer", Sh("PeerLockW2", "peer"))
    \/ PeerSub /\ act' = TurnAct("peer", Sh("PeerSub", "peer"))
    \/ PeerResult /\ act' = TurnAct("peer", Sh("PeerResult", "peer"))
    \/ PeerPub1 /\ act' = TurnAct("peer", Sh("PeerPub1", "peer"))
    \/ PeerPub2 /\ act' = TurnAct("peer", Sh("PeerPub2", "peer"))
    \/ PeerStartM /\ act' = TurnAct("peer", Sh("PeerStartM", "peer"))
    \/ PeerGrantB /\ act' = TurnAct("peer", Sh("PeerGrantB", "peer"))
    \/ PeerAbandon /\ act' = TurnAct("peer", Sh("PeerAbandon", "peer"))
    \/ PeerPick /\ act' = TurnAct("peer", Sh("PeerPick", "peer"))
    \/ PeerRefused /\ act' = TurnAct("peer", Sh("PeerRefused", "peer"))
    \/ PeerIntentGrant /\ act' = TurnAct("peer", Sh("PeerIntentGrant", "peer"))
    \/ PeerIntentLeave /\ act' = TurnAct("peer", Sh("PeerIntentLeave", "peer"))
    \/ PeerRefuseReq
       /\ act' = [input |-> [op |-> "Request", by |-> "peer",
                            level |-> "Boundary", kind |-> "ForkSwitch",
                            refused |-> "Sealed"]]
    \/ PeerStep /\ act' = TurnAct("peer", [perform |-> "PostCommitStep", by |-> "peer", n |-> mi["peer"] + 1])
    \/ PeerSealCheck /\ act' = TurnAct("peer", Sh("PeerSealCheck", "peer"))
    \/ TurnReq("peer") /\ act' = TurnAct("peer", Sh("TurnReq", "peer"))

-----------------------------------------------------------------------------
(* The applied-state rollback [D5]: the mutex is held throughout. *)

\* In English: "The variables most reconciliation steps leave alone."
\* Literally: "a tuple of variables."
RecovVars == <<nextId, dur, gen, csnap, tsnap, pubSet, rlocks, out,
               wjob, wi, wcom, wset, open, applyLog, setHas, batch, snap, cand,
               rbTip, sj, rres, rcg, closed, okDurable, okMono, okChunk,
               okPost, okPostCom, okSets>>

\* In English: "Reconciliation picks an ancestor at height p and takes
\* rollbackMutex (withRollbackBoundary, state.go 12332)."
\* Literally: "either dur is not empty, some p below its length becomes
\*   rbP of recov, rbm is free and becomes recov's, and recov goes to
\*   q_begin; or recov does not run."
RecovStart ==
    /\ ~Machine
    /\ pc["recov"] = "q_idle"
    /\ \/ /\ Len(dur) >= 1
          /\ \E p \in 0..(Len(dur) - 1) : rbP' = [rbP EXCEPT !["recov"] = p]
          /\ Take("recov", "rbm")
          /\ Goto("recov", "q_begin")
       \/ /\ Goto("recov", "done") /\ UNCHANGED <<owner, rbP>>
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, undoQ, okExcl>>
    /\ UNCHANGED turn
    /\ UNCHANGED RecovVars

\* In English: "Machine plan: reconciliation decides to run and waits for the
\* boundary turn, or does not run. Whether the ledger holds anything to roll
\* back is found out after the grant (RecovPick); AbandonLate restores the
\* earlier model's guard on the durable ledger. Once ordered Close is
\* Stopping it does not start (as the peer)."
\* Literally: "recov is idle; unless Stopping recov goes to q_bq; or recov
\*   goes to done."
RecovStartM ==
    /\ Machine
    /\ pc["recov"] = "q_idle"
    /\ \/ /\ ~Stopping
          /\ ("AbandonLate" \in Mut => Len(dur) >= 1) /\ Goto("recov", "q_bq")
       \/ /\ Goto("recov", "done")
    /\ UNCHANGED <<chain, cur, owner, queue, res, lane, evHist, rbP, undoQ,
                   okExcl, turn>>
    /\ UNCHANGED RecovVars

\* In English: "Machine plan: reconciliation is granted the boundary turn. The
\* grant reads nothing (AbandonLate restores the earlier guard on the durable
\* ledger, state the waiter does not hold)."
\* Literally: "recov is at q_bq (and, under AbandonLate, dur is not empty);
\*   TakeT gives recov the boundary turn; recov goes to q_pick."
RecovGrantB ==
    /\ Machine
    /\ pc["recov"] = "q_bq"
    /\ "AbandonLate" \in Mut => Len(dur) >= 1
    /\ TakeT("recov", "rbm", {})
    /\ Goto("recov", "q_pick")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED RecovVars

\* In English: "Machine plan: holding the boundary, reconciliation compares the
\* chain tip with the ledger tip (reconcilePrimaryChainTipWithLedgerTipLocked,
\* state.go 12476-12480) and either picks an ancestor below the durable tip, or
\* finds nothing to reconcile and leaves the boundary."
\* Literally: "recov is at q_pick; if the durable ledger is not empty, some p
\*   below its length becomes rbP of recov and recov goes to q_gather (to
\*   q_lock under GatherUnderWrite);
\*   otherwise recov releases the boundary and goes to done."
RecovPick ==
    /\ Machine
    /\ pc["recov"] = "q_pick"
    /\ IF Len(dur) >= 1
       THEN /\ \E p \in 0..(Len(dur) - 1) : rbP' = [rbP EXCEPT !["recov"] = p]
            /\ Goto("recov", IF "GatherUnderWrite" \in Mut THEN "q_lock"
                                                           ELSE "q_gather")
            /\ UNCHANGED <<owner, turn>>
       ELSE /\ ReleaseT(Holds("recov"))
            /\ Goto("recov", "done")
            /\ UNCHANGED rbP
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, undoQ, okExcl>>
    /\ UNCHANGED RecovVars

\* In English: "AbandonLate (the earlier model; Go never does this): the durable
\* ledger was emptied while reconciliation waited: it abandons its ticket and
\* ends. See PeerAbandon."
\* Literally: "recov is at q_bq and dur is empty; the ticket (if any) is
\*   dropped; recov goes to done."
RecovAbandon ==
    /\ Machine /\ "AbandonLate" \in Mut
    /\ pc["recov"] = "q_bq"
    /\ dur = <<>>
    /\ waitq' = IF Queued("recov", "b") THEN Remove(waitq, "recov", "b")
                                          ELSE waitq
    /\ Goto("recov", "done")
    /\ UNCHANGED <<chain, cur, owner, queue, res, lane, evHist, rbP, undoQ,
                   okExcl, stage, mi, ms>>
    /\ UNCHANGED RecovVars

\* In English: "Machine plan: reconciliation takes blockPipelineGatherMutex's
\* write side (state.go 12684; the heal branch's 12546), then the chain insert
\* mutex (12700), and only then asks for the write turn (12710): Go's order,
\* where the earlier model took the turn, gather and ins in one step. Under
\* GatherUnderWrite the gather lock is taken after the write turn."
\* Literally: "recov is at q_gather and takes gather; it goes to q_ins."
RecovGather ==
    /\ Machine
    /\ pc["recov"] = "q_gather"
    /\ Take("recov", "gather")
    /\ Goto("recov", "q_ins")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED RecovVars
    /\ UNCHANGED turn

\* In English: "Machine plan: reconciliation takes blockInsertMutex."
\* Literally: "recov is at q_ins and takes ins; it goes to q_lock, or to q_view
\*   under GatherUnderWrite."
RecovInsLock ==
    /\ Machine
    /\ pc["recov"] = "q_ins"
    /\ Take("recov", "ins")
    /\ Goto("recov", IF "GatherUnderWrite" \in Mut THEN "q_view" ELSE "q_lock")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED RecovVars
    /\ UNCHANGED turn

\* In English: "Begin the durable transition: wait for a header pin. In the
\* machine plan it follows the fence bump, with the boundary, gather, ins and
\* the write turn held (state.go 4889 inside the write turn of 12710); in the
\* other plans it comes first."
\* Literally: "recov is at q_begin and no pin is held; recov goes to q_sub in
\*   the machine plan, else to q_lock."
RecovBegin ==
    /\ pc["recov"] = "q_begin"
    /\ Free("pin")
    /\ Goto("recov", IF BeginLate THEN "q_sub" ELSE "q_lock")
    /\ UNCHANGED <<cur, owner, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>
    /\ UNCHANGED turn

\* In English: "Take the gather lock and then transactionEventMutex [D5]."
\* Literally: "recov is at q_lock; gather and tem are free and become
\*   recov's; recov goes to q_view."
RecovLock ==
    /\ ~Machine
    /\ pc["recov"] = "q_lock"
    /\ Free("gather") /\ Free("tem")
    /\ owner' = [owner EXCEPT !["gather"] = "recov", !["tem"] = "recov"]
    /\ Goto("recov", "q_view")
    /\ UNCHANGED <<cur, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED turn
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Machine plan: reconciliation, holding gather and ins, is
\* granted the write turn (its ticket was requested at q_lock, behind any
\* chunk that holds the turn), as startWriteIn(Reconcile) does."
\* Literally: "recov is at q_lock; TakeT gives recov the write turn; recov goes
\*   to q_view, or to q_gather under GatherUnderWrite."
RecovLockM ==
    /\ Machine
    /\ pc["recov"] = "q_lock"
    /\ TakeT("recov", "tem", {})
    /\ Goto("recov", IF "GatherUnderWrite" \in Mut THEN "q_gather" ELSE "q_view")
    /\ UNCHANGED <<cur, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Under the mutex, read currentTip and build the undo list
\* from the applied blocks above the ancestor up to that tip's height
\* (reconciliationUndoBlocks, block_event.go 882-930), then rewind the
\* primary chain to the ancestor."
\* Literally: "undoQ of recov next is the undo events of the first
\*   Min(Len(cur), Len(dur)) blocks of dur above rbP; chain next is its
\*   first rbP blocks."
RecovView ==
    /\ pc["recov"] = "q_view"
    /\ undoQ' = [undoQ EXCEPT !["recov"] =
                    UndoAbove(SubSeq(dur, 1, Min(Len(cur), Len(dur))),
                              rbP["recov"])]
    /\ chain' = SubSeq(chain, 1, Min(rbP["recov"], Len(chain)))
    /\ NoteRollbackAct
    /\ Goto("recov", "q_fence")
    /\ UNCHANGED <<cur, owner, queue, res, lane, evHist, rbP>>
    /\ UNCHANGED RecovVars
    /\ UNCHANGED turn

\* In English: "Bump the job fences under rewardPrecomputeWriteMu, with the
\*   writer mutex held (order: writer, then the job's leaf lock)."
\* Literally: "recov is at q_fence and fence is free; recov goes to q_begin in
\*   the machine plan, else to q_sub."
RecovFence ==
    /\ pc["recov"] = "q_fence"
    /\ Free("fence")
    /\ Goto("recov", IF BeginLate THEN "q_begin" ELSE "q_sub")
    /\ UNCHANGED <<cur, owner, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>
    /\ UNCHANGED turn

\* In English: "Submit the truncation; the mutex is already held (the
\* current code marks the context; the target writer must run a job for a
\* holder without taking its mutex again)."
\* Literally: "recov is at q_sub; queue next appends a truncation job to
\*   rbP of recov; recov goes to q_wait. Under NoReentry the writer takes
\*   its mutex again, which recov already holds."
RecovSub ==
    /\ pc["recov"] = "q_sub"
    /\ ~PoolRefuses
    /\ "NoReentry" \in Mut => Free("tem")
    /\ queue' = Append(queue, [kind |-> "trunc", own |-> "recov",
                               tgt |-> rbP["recov"], fence |-> FALSE])
    /\ Goto("recov", "q_wait")
    /\ IF Machine THEN stage' = "committing" ELSE UNCHANGED stage
    /\ UNCHANGED <<waitq, mi, ms>>
    /\ UNCHANGED <<cur, owner, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "The truncation committed."
\* Literally: "recov is at q_wait with its result set; the result is
\*   cleared; recov goes to q_undo."
RecovResult ==
    /\ pc["recov"] = "q_wait"
    /\ res["recov"] # "none"
    /\ res' = [res EXCEPT !["recov"] = "none"]
    /\ IF Machine
       THEN /\ Goto("recov", "q_step")
            /\ mi' = [mi EXCEPT !["recov"] = 0]
            /\ IF "ReentryUnlocks" \in Mut
               THEN /\ Release({"tem"}) /\ stage' = "none"
               ELSE /\ UNCHANGED owner /\ stage' = "stepping"
            /\ UNCHANGED <<waitq, ms>>
       ELSE /\ Goto("recov", "q_undo")
            /\ IF "ReentryUnlocks" \in Mut THEN Release({"tem"})
                                             ELSE UNCHANGED owner
            /\ UNCHANGED turn
    /\ UNCHANGED <<cur, queue, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Machine plan: reconciliation runs the truncation's post-commit
\* steps on its own goroutine, write turn held; after the last the stage is
\* stepped and the undo events follow."
\* Literally: "recov is at q_step with a step left; StepEffect runs it; after
\*   the last step recov goes to q_undo and the stage is stepped."
RecovStep ==
    /\ Machine
    /\ pc["recov"] = "q_step"
    /\ mi["recov"] < Len(Steps("trunc"))
    /\ StepEffect("recov", "trunc", <<>>)
    /\ IF mi["recov"] + 1 = Len(Steps("trunc"))
       THEN /\ Goto("recov", "q_undo")
            /\ IF write = "recov" THEN stage' = "stepped"
                                   ELSE UNCHANGED stage
       ELSE UNCHANGED <<pc, stage>>
    /\ UNCHANGED <<waitq, owner, chain, cur, queue, res, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED <<nextId, dur, gen, csnap, tsnap, pubSet, rlocks, out, wjob,
                   wi, wcom, wset, open, applyLog, batch, snap, cand, sj, rres,
                   rcg, closed, okDurable, okMono, okChunk, okPostCom>>

\* In English: "Emit the undo events after the commit, mutex held."
\* Literally: "recov is at q_undo; if its undo queue is not empty and the
\*   lane has room, the head moves to the lane and evHist; otherwise recov
\*   goes to q_pub1."
RecovUndo ==
    /\ pc["recov"] = "q_undo"
    /\ IF undoQ["recov"] # <<>>
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, Head(undoQ["recov"]))
            /\ evHist' = Append(evHist, Head(undoQ["recov"]))
            /\ undoQ' = [undoQ EXCEPT !["recov"] = Tail(undoQ["recov"])]
            /\ NoteRollbackAct
            /\ UNCHANGED pc
       ELSE /\ Goto("recov", "q_pub1")
            /\ UNCHANGED <<lane, evHist, undoQ, okExcl>>
    /\ UNCHANGED <<cur, owner, queue, res, rbP>>
    /\ UNCHANGED <<chain, RecovVars>>
    /\ UNCHANGED turn

\* In English: "Publish the truncation's tip, mutex held."
\* Literally: "recov is at q_pub1; Pub1 of its truncation's tip, cause
\*   rollback; recov goes to q_pub2."
RecovPub1 ==
    /\ pc["recov"] = "q_pub1"
    /\ Pub1("recov", out["recov"].tip, "rollback")
    /\ Goto("recov", "q_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okChunk, okPost, okPostCom, okSets, okExcl>>
    /\ UNCHANGED turn

\* In English: "Finish publishing; release gather, tem and ls."
\* Literally: "recov is at q_pub2; Pub2; release every lock recov holds;
\*   recov goes to done."
RecovPub2 ==
    /\ pc["recov"] = "q_pub2"
    /\ Pub2
    /\ ReleaseT(Holds("recov"))
    /\ Goto("recov", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, rlocks, queue, res,
                   out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
                   setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "The pool refused reconciliation's truncation job: the rollback
\* returns the error with its intent retained for replay at the next start (the
\* chain was rewound, the ledger not). Reconciliation leaves its turns and
\* locks and ends; closed becomes "refused", which exempts the convergence
\* properties."
\* Literally: "recov is at q_sub and PoolRefuses; closed next is fatal; recov
\*   releases everything it holds and goes to done."
RecovRefused ==
    /\ pc["recov"] = "q_sub"
    /\ PoolRefuses
    /\ closed' = "refused"
    /\ ReleaseT(Holds("recov"))
    /\ Goto("recov", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Any step of the reconciliation rollback."
\* Literally: "the disjunction of its actions."
Recov ==
    \/ RecovStart /\ act' = TurnAct("recov", Sh("RecovStart", "recov"))
    \/ RecovBegin /\ act' = TurnAct("recov", Sh("RecovBegin", "recov"))
    \/ RecovLock /\ act' = TurnAct("recov", Sh("RecovLock", "recov"))
    \/ RecovView /\ act' = TurnAct("recov", Sh("RecovView", "recov"))
    \/ RecovFence /\ act' = TurnAct("recov", Sh("RecovFence", "recov"))
    \/ RecovSub /\ act' = TurnAct("recov", Sh("RecovSub", "recov"))
    \/ RecovResult /\ act' = TurnAct("recov", Sh("RecovResult", "recov"))
    \/ RecovUndo /\ act' = TurnAct("recov", Sh("RecovUndo", "recov"))
    \/ RecovPub1 /\ act' = TurnAct("recov", Sh("RecovPub1", "recov"))
    \/ RecovPub2 /\ act' = TurnAct("recov", Sh("RecovPub2", "recov"))
    \/ RecovStartM /\ act' = TurnAct("recov", Sh("RecovStartM", "recov"))
    \/ RecovGrantB /\ act' = TurnAct("recov", Sh("RecovGrantB", "recov"))
    \/ RecovAbandon /\ act' = TurnAct("recov", Sh("RecovAbandon", "recov"))
    \/ RecovPick /\ act' = TurnAct("recov", Sh("RecovPick", "recov"))
    \/ RecovRefused /\ act' = TurnAct("recov", Sh("RecovRefused", "recov"))
    \/ RecovGather /\ act' = TurnAct("recov", Sh("RecovGather", "recov"))
    \/ RecovInsLock /\ act' = TurnAct("recov", Sh("RecovInsLock", "recov"))
    \/ RecovLockM /\ act' = TurnAct("recov", Sh("RecovLockM", "recov"))
    \/ RecovStep /\ act' = TurnAct("recov", [perform |-> "PostCommitStep", by |-> "recov", n |-> mi["recov"] + 1])
    \/ TurnReq("recov") /\ act' = TurnAct("recov", Sh("TurnReq", "recov"))

-----------------------------------------------------------------------------
(* Background submitters [D6] *)

\* In English: "The variables background submitter steps leave alone."
\* Literally: "a tuple of variables."
SubVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks, out,
             wjob, wi, wcom, wset, lane, evHist, applyLog, setHas, batch,
             snap, cand, rbP, rbTip, undoQ, rres, rcg, closed, okDurable,
             okMono, okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "Does submitter s open its transaction itself (the current
\* code, or the bypass mutation)?"
\* Literally: "Mode is not the single writer and FenceOutsideWriter is not a
\*   mutation, or BypassWriter is a mutation." In the owner plan a
\*   background job keeps its own transaction; FenceOutsideWriter models
\*   routing it through the writer while it holds the fence lock.
Direct == (~Single /\ "FenceOutsideWriter" \notin Mut)
          \/ "BypassWriter" \in Mut

\* In English: "A background submitter starts its next job, or ends after
\*   MaxJobs."
\* Literally: "s is idle; if fewer than MaxJobs are done, go to s_fence
\*   when direct or under FenceOutsideWriter, else s_lockW; otherwise go to
\*   done."
SubStart(s) ==
    /\ pc[s] = "s_idle"
    /\ IF sj[s] < MaxJobs
       THEN Goto(s, IF Direct \/ "FenceOutsideWriter" \in Mut
                    THEN "s_fence" ELSE "s_lockW")
       ELSE Goto(s, "done")
    /\ UNCHANGED <<owner, queue, res, open, sj>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "Take rewardPrecomputeWriteMu."
\* Literally: "s is at s_fence and takes fence; it goes to s_open when
\*   direct, else s_lockW."
SubFence(s) ==
    /\ pc[s] = "s_fence"
    /\ Take(s, "fence")
    /\ Goto(s, IF Direct THEN "s_open" ELSE "s_lockW")
    /\ UNCHANGED <<queue, res, open, sj>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "Current: open a write transaction on this goroutine."
\* Literally: "s is at s_open; open next adds s; s goes to s_commit."
SubOpen(s) ==
    /\ pc[s] = "s_open"
    /\ open' = open \cup {s}
    /\ Goto(s, "s_commit")
    /\ UNCHANGED <<owner, queue, res, sj>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "Commit; the post-commit steps (settle, queue compaction)
\* touch nothing modelled; release the lock."
\* Literally: "s is at s_commit; open next removes s; fence is released;
\*   its job count rises by one; s goes idle."
SubCommit(s) ==
    /\ pc[s] = "s_commit"
    /\ open' = open \ {s}
    /\ Release({"fence"})
    /\ sj' = [sj EXCEPT ![s] = sj[s] + 1]
    /\ Goto(s, "s_idle")
    /\ UNCHANGED <<queue, res>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "Target: take the writer mutex, submit the job."
\* Literally: "s is at s_lockW and takes tem; it goes to s_sub."
SubLockW(s) ==
    /\ pc[s] = "s_lockW"
    /\ Take(s, "tem")
    /\ Goto(s, "s_sub")
    /\ UNCHANGED <<queue, res, open, sj>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "Submit the job; it takes the fence lock inside unless s
\*   already holds it."
\* Literally: "s is at s_sub; queue next appends a background job whose
\*   fence flag says whether s does not hold fence; s goes to s_wait."
SubSub(s) ==
    /\ pc[s] = "s_sub"
    /\ queue' = Append(queue, [kind |-> "bg", own |-> s,
                               fence |-> owner["fence"] # s])
    /\ Goto(s, "s_wait")
    /\ UNCHANGED <<owner, res, open, sj>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "The job is done: release every lock and count it."
\* Literally: "s is at s_wait with its result set; the result is cleared;
\*   every lock s holds is released; its job count rises; s goes idle."
SubResult(s) ==
    /\ pc[s] = "s_wait"
    /\ res[s] # "none"
    /\ res' = [res EXCEPT ![s] = "none"]
    /\ Release(Holds(s))
    /\ sj' = [sj EXCEPT ![s] = sj[s] + 1]
    /\ Goto(s, "s_idle")
    /\ UNCHANGED <<queue, open>> /\ UNCHANGED SubVars
    /\ UNCHANGED turn

\* In English: "Any step of background submitter s."
\* Literally: "the disjunction of its actions."
Sub(s) ==
    \/ SubStart(s) /\ act' = Sh("SubStart", ToString(s))
    \/ SubFence(s) /\ act' = Sh("SubFence", ToString(s))
    \/ SubOpen(s) /\ act' = Sh("SubOpen", ToString(s))
    \/ SubCommit(s) /\ act' = Sh("SubCommit", ToString(s))
    \/ SubLockW(s) /\ act' = Sh("SubLockW", ToString(s))
    \/ SubSub(s) /\ act' = Sh("SubSub", ToString(s))
    \/ SubResult(s) /\ act' = Sh("SubResult", ToString(s))

-----------------------------------------------------------------------------
(* Pool workers [D1] [D2] *)

\* In English: "The variables worker steps leave alone."
\* Literally: "a tuple of variables."
WorkVars == <<chain, nextId, cur, gen, csnap, tsnap, pubSet, rlocks, batch,
              snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed, okDurable,
              okMono, okChunk>>

\* In English: "Is job j valid at its commit: a chunk whose base is the
\* durable tip and whose block extends it on the chain (the in-transaction
\* GetTip check and the prev-hash check)?"
\* Literally: "dur is the job's base, and the base extended by its block is
\*   a prefix of chain."
ChunkValid(j) ==
    /\ dur = j.base
    /\ (j.blk = <<>> \/ IsPrefix(j.base \o j.blk, chain))

\* In English: "An idle worker takes the next job from the queue."
\* Literally: "w is idle and the queue is not empty; w's job next is the
\*   head, the queue its tail, its step count 0 and commit flag FALSE; w goes
\*   to w_open."
WorkTake(w) ==
    /\ pc[w] = "w_idle"
    /\ queue # <<>>
    /\ wjob' = [wjob EXCEPT ![w] = Head(queue)]
    /\ queue' = Tail(queue)
    /\ wi' = [wi EXCEPT ![w] = 0]
    /\ wcom' = [wcom EXCEPT ![w] = FALSE]
    /\ Goto(w, "w_open")
    /\ UNCHANGED <<dur, owner, res, out, wset, open, lane, evHist, applyLog,
                   setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>
    /\ UNCHANGED turn

\* In English: "Begin the read-write transaction; a target background job
\* takes its fence lock inside the job."
\* Literally: "w is at w_open; open next adds the job's owner; w goes to
\*   w_fence for a fenced job, to w_post for a chunk under
\*   EventsBeforeCommit, else to w_commit."
WorkOpen(w) ==
    /\ pc[w] = "w_open"
    /\ open' = open \cup {wjob[w].own}
    /\ Goto(w, CASE wjob[w].fence -> "w_fence"
                 [] wjob[w].kind = "chunk" /\ "EventsBeforeCommit" \in Mut
                       /\ ~Machine
                       -> "w_post"
                 [] OTHER -> "w_commit")
    /\ UNCHANGED <<dur, owner, queue, res, out, wjob, wi, wcom, wset, lane,
                   evHist, applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>
    /\ UNCHANGED turn

\* In English: "Take the fence lock inside the job (target background
\*   job)."
\* Literally: "w is at w_fence and takes fence; it goes to w_commit."
WorkFence(w) ==
    /\ pc[w] = "w_fence"
    /\ Take(w, "fence")
    /\ Goto(w, "w_commit")
    /\ UNCHANGED <<dur, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>
    /\ UNCHANGED turn

\* In English: "Run the body and commit. A stale chunk rolls back and
\* reports it. A truncation drops the durable blocks above its point and
\* reports what is left and what it removed."
\* Literally: "w is at w_commit; by the job's kind: a chunk that is not
\*   valid closes its transaction, reports stale and frees the worker; a
\*   valid chunk appends its block to dur and applyLog and stages its block
\*   for the live set; a truncation keeps dur's first tgt blocks, stages the
\*   removed ones for deletion and reports the rest; any other job only
\*   commits. Every commit closes the transaction and sets the commit flag; a
\*   truncation's commit is a rollback act for okExcl."
WorkCommit(w) ==
    /\ pc[w] = "w_commit"
    /\ LET j == wjob[w] IN
       CASE j.kind = "chunk" /\ ~ChunkValid(j) ->
              /\ open' = open \ {j.own}
              /\ res' = [res EXCEPT ![j.own] = "stale"]
              /\ wjob' = [wjob EXCEPT ![w] = NoJob]
              /\ Goto(w, "w_idle")
              /\ UNCHANGED <<dur, out, wcom, wset, applyLog, ms>>
         [] j.kind = "chunk" ->
              /\ dur' = dur \o j.blk
              /\ applyLog' = applyLog \o j.blk
              /\ IF Machine
                 THEN /\ ms' = [ms EXCEPT ![j.own] =
                                   [add |-> Range(j.blk), del |-> {},
                                    pend |-> FALSE]]
                      /\ UNCHANGED wset
                 ELSE /\ wset' = [wset EXCEPT ![w] =
                                     [add |-> Range(j.blk), del |-> {}]]
                      /\ UNCHANGED ms
              /\ open' = open \ {j.own}
              /\ wcom' = [wcom EXCEPT ![w] = TRUE]
              /\ res' = IF "PostAfterRelease" \in Mut
                        THEN [res EXCEPT ![j.own] = "ok"] ELSE res
              /\ Goto(w, IF Machine \/ wi[w] = Len(JobSteps(j)) THEN "w_res"
                         ELSE "w_post")
              /\ UNCHANGED wjob /\ UNCHANGED out
         [] j.kind = "trunc" ->
              /\ LET keep == SubSeq(dur, 1, Min(j.tgt, Len(dur)))
                     staged == [add |-> {},
                                del |->
                                  Range(SubSeq(dur, Len(keep) + 1, Len(dur)))]
                 IN
                 /\ dur' = keep
                 /\ IF Machine
                    THEN /\ ms' = [ms EXCEPT ![j.own] =
                                      [add |-> {}, del |-> staged.del,
                                       pend |-> FALSE]]
                         /\ UNCHANGED wset
                    ELSE /\ wset' = [wset EXCEPT ![w] = staged]
                         /\ UNCHANGED ms
                 /\ out' = [out EXCEPT ![j.own] =
                              [tip |-> keep,
                               removed |-> IF Len(dur) > j.tgt
                                           THEN SubSeq(dur, j.tgt + 1, Len(dur))
                                           ELSE <<>>]]
              /\ open' = open \ {j.own}
              /\ wcom' = [wcom EXCEPT ![w] = TRUE]
              /\ Goto(w, IF Machine THEN "w_res" ELSE "w_post")
              /\ UNCHANGED wjob /\ UNCHANGED <<res, applyLog>>
         [] OTHER ->
              /\ open' = open \ {j.own}
              /\ wcom' = [wcom EXCEPT ![w] = TRUE]
              /\ Goto(w, IF Machine THEN "w_res" ELSE "w_post")
              /\ UNCHANGED wjob /\ UNCHANGED <<dur, res, out, wset, applyLog, ms>>
    /\ UNCHANGED <<owner, queue, wi, lane, evHist, setHas, okPost,
                   okPostCom, okSets, stage, waitq, mi>>
    /\ UNCHANGED WorkVars
    /\ IF wjob[w].kind = "trunc" THEN NoteRollbackAct ELSE UNCHANGED okExcl

\* In English: "Run the next post-commit step in list order [D2]: sets
\* applies the batch to the live set; txEvents enqueues the Apply event
\* (blocking while the lane is full). Checks: the step is the canonical one
\* at its position, the commit happened, and the live set holds the block
\* when its event is enqueued."
\* Literally: "w is at w_post; with step the next of the job's steps:
\*   txEvents needs room on the lane and appends the Apply event to lane and
\*   evHist, checking the block is in setHas; sets applies the staged change
\*   to setHas; okPost checks the step against Canon, okPostCom that the job
\*   committed; the step count rises; w stays at w_post until the last step,
\*   then goes to w_res, or to w_commit when it has not committed yet."
WorkPost(w) ==
    /\ pc[w] = "w_post"
    /\ LET j    == wjob[w]
           step == JobSteps(j)[wi[w] + 1]
           last == wi[w] + 1 = Len(JobSteps(j))
       IN
       /\ IF step = "txEvents"
          THEN /\ Len(lane) < LaneCap
               /\ lane' = Append(lane, [k |-> "apply",
                                       b |-> j.blk[TxIdx(JobSteps(j),
                                                         wi[w] + 1)]])
               /\ evHist' = Append(evHist, [k |-> "apply",
                                           b |-> j.blk[TxIdx(JobSteps(j),
                                                             wi[w] + 1)]])
               /\ okSets' = (okSets /\ j.blk[TxIdx(JobSteps(j), wi[w] + 1)]
                                        \in setHas)
               /\ UNCHANGED setHas
          ELSE /\ setHas' = IF step = "sets"
                             THEN (setHas \ wset[w].del) \cup wset[w].add
                             ELSE setHas
               /\ UNCHANGED <<lane, evHist, okSets>>
       /\ okPost' = (okPost /\ step = JobCanon(j)[wi[w] + 1])
       /\ okPostCom' = (okPostCom /\ wcom[w])
       /\ wi' = [wi EXCEPT ![w] = wi[w] + 1]
       /\ Goto(w, IF ~last THEN "w_post"
                  ELSE IF wcom[w] THEN "w_res" ELSE "w_commit")
    /\ UNCHANGED <<dur, owner, queue, res, out, wjob, wcom, wset, open,
                   applyLog>>
    /\ UNCHANGED <<WorkVars, okExcl>>
    /\ UNCHANGED turn

\* In English: "Deliver the result to the waiting submitter and release a
\* fence lock taken inside the job."
\* Literally: "w is at w_res; the owner's result becomes ok (already set
\*   under PostAfterRelease for a chunk); every lock w holds is released; w's
\*   job becomes NoJob; w goes idle."
WorkResult(w) ==
    /\ pc[w] = "w_res"
    /\ res' = IF wjob[w].kind = "chunk" /\ "PostAfterRelease" \in Mut
              THEN res ELSE [res EXCEPT ![wjob[w].own] = "ok"]
    /\ Release(Holds(w))
    /\ wjob' = [wjob EXCEPT ![w] = NoJob]
    /\ Goto(w, "w_idle")
    /\ UNCHANGED <<dur, queue, out, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>
    /\ UNCHANGED turn

\* In English: "After Shutdown closes the queue, an idle worker exits."
\* Literally: "w is idle, the pool is closed and the queue is empty; w goes
\*   to done."
WorkExit(w) ==
    /\ pc[w] = "w_idle"
    /\ closed # "open" /\ queue = <<>>
    /\ Goto(w, "done")
    /\ UNCHANGED <<dur, owner, queue, res, out, wjob, wi, wcom, wset, open,
                   lane, evHist, applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>
    /\ UNCHANGED turn

\* In English: "Any step of worker w."
\* Literally: "the disjunction of its actions."
Work(w) ==
    \/ WorkTake(w) /\ act' = Sh("WorkTake", ToString(w))
    \/ WorkOpen(w) /\ act' = Sh("WorkOpen", ToString(w))
    \/ WorkFence(w) /\ act' = Sh("WorkFence", ToString(w))
    \/ WorkCommit(w) /\ act' = Sh("WorkCommit", ToString(w))
    \/ WorkPost(w) /\ act' = Sh("WorkPost", ToString(w))
    \/ WorkResult(w) /\ act' = Sh("WorkResult", ToString(w))
    \/ WorkExit(w) /\ act' = Sh("WorkExit", ToString(w))

-----------------------------------------------------------------------------
(* Header admission: chainsyncMutex, the generation pin, then the inner lock *)

\* In English: "The variables header-admission steps leave alone."
\* Literally: "a tuple of variables."
HdrVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks, queue,
             res, out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
             setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
             closed, okDurable, okMono, okChunk, okPost, okPostCom, okSets,
             okExcl>>

\* In English: "Header admission takes chainsyncMutex."
\* Literally: "hdr is idle and takes intake; it goes to h_pin."
HdrStart ==
    /\ pc["hdr"] = "h_idle"
    /\ Take("hdr", "intake")
    /\ Goto("hdr", "h_pin")
    /\ UNCHANGED HdrVars
    /\ UNCHANGED turn

\* In English: "Under HdrFuse the header admission takes the pin and the inner
\* lock in one step. Sound only while nothing else reads or takes the inner
\* lock (chainsyncBlockfetchMutex), which holds unless a mutation routes the
\* peer's insert lock to it (FetchNotIns) or the pin holder to blockInsertMutex
\* (PinTakesIns): then the step that takes the inner lock is where those
\* mutations conflict, so it stays separate."
\* Literally: "HdrFuse is in Mut and neither FetchNotIns nor PinTakesIns is."
HdrFused == "HdrFuse" \in Mut /\ Mut \cap {"FetchNotIns", "PinTakesIns"} = {}

\* In English: "Take the generation pin (the fence's shared side,
\* chainsync.go: a header crypto-verification pin)."
\* Literally: "hdr is at h_pin and takes pin; it goes to h_inner."
HdrPin ==
    /\ pc["hdr"] = "h_pin"
    /\ Machine => (RefuseIgnored \/ ~WriterWaiting)
    /\ IF HdrFused
       THEN /\ Free("pin") /\ Free("fetch")
            /\ owner' = [owner EXCEPT !["pin"] = "hdr", !["fetch"] = "hdr"]
            /\ Goto("hdr", "h_end")
       ELSE /\ Take("hdr", "pin")
            /\ Goto("hdr", "h_inner")
    /\ UNCHANGED HdrVars
    /\ UNCHANGED turn

\* In English: "Machine plan, pin variant refuse (DESIGN-tip-machine.md decision
\* 11): a pin request that meets a queued writer or an in-flight publish fails
\* at once; the header admission gives up (generations.go Pin returns not
\* current, header_admission_settle.go returns nil, false). Go: M3's Pin input
\* answers Refused while queued > 0 or a publish is admitted."
\* Literally: "hdr is at h_pin, the plan is the machine and a writer waits at a
\* Begin or Publish step: hdr releases intake and ends at h_failed."
HdrRefuse ==
    /\ Machine
    /\ pc["hdr"] = "h_pin"
    /\ ~RefuseIgnored /\ WriterWaiting
    /\ Release(Holds("hdr"))
    /\ Goto("hdr", "h_failed")
    /\ UNCHANGED HdrVars
    /\ UNCHANGED turn

\* In English: "Under the pin, take chainsyncBlockfetchMutex (or, under
\* PinTakesIns, blockInsertMutex)."
\* Literally: "hdr is at h_inner and takes fetch (ins under the mutation);
\*   it goes to h_end."
HdrInner ==
    /\ pc["hdr"] = "h_inner"
    /\ Take("hdr", IF "PinTakesIns" \in Mut THEN "ins" ELSE "fetch")
    /\ Goto("hdr", "h_end")
    /\ UNCHANGED HdrVars
    /\ UNCHANGED turn

\* In English: "Admit the header and release everything."
\* Literally: "hdr is at h_end; it releases every lock it holds and ends."
HdrEnd ==
    /\ pc["hdr"] = "h_end"
    /\ Release(Holds("hdr"))
    /\ Goto("hdr", "done")
    /\ UNCHANGED HdrVars
    /\ UNCHANGED turn

\* In English: "Any step of header admission."
\* Literally: "the disjunction of its actions."
Hdr ==
    \/ HdrStart /\ act' = Sh("HdrStart", "hdr")
    \/ HdrPin /\ act' = Sh("HdrPin", "hdr")
    \/ HdrRefuse /\ act' = Sh("HdrRefuse", "hdr")
    \/ HdrInner /\ act' = Sh("HdrInner", "hdr")
    \/ HdrEnd /\ act' = Sh("HdrEnd", "hdr")

-----------------------------------------------------------------------------
(* The Intent boundary user (rollback_intent.go, e3846ec09) *)
(* Three callers run a rollback-intent body inside their own boundary turn and
   write turn, both of kind Intent, and name no rollback's boundary:
     ReleaseRolledBackBlocks      rollback_intent.go 193-194
     recoverRollbackIntent        rollback_intent.go 474-475
     repeatInterruptedTipRevert   rollback_intent.go 654-655
   The model keeps one process, "intent", that runs once (IntentUser). Its
   body, recoverRollbackIntentLocked, runs a ledger rollback of its own; only
   its turns and the lock waits of its publication are modelled (it waits for
   ls and the fence's write side, as the peer's settle does). What it changes
   in the chain and the ledger is not modelled: DRIFT D81. *)

\* In English: "The variables the intent user's steps leave alone."
\* Literally: "every variable except pc, owner and the turn variables."
IntentVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                okPostCom, okSets, okExcl>>

\* In English: "The intent user starts: it asks for the boundary turn, or under
\* IntentNoBoundary goes straight to the write turn."
\* Literally: "intent is at i_idle; it goes to i_bq, or to i_wq under the
\*   mutation."
IntentStart ==
    /\ "IntentUser" \in Mut
    /\ pc["intent"] = "i_idle"
    /\ Goto("intent", IF "IntentNoBoundary" \in Mut THEN "i_wq" ELSE "i_bq")
    /\ UNCHANGED <<owner, turn>> /\ UNCHANGED IntentVars

\* In English: "The intent user is granted the boundary turn
\* (withRollbackBoundary(Intent))."
\* Literally: "intent is at i_bq; TakeT gives it the boundary turn; it goes to
\*   i_wq."
IntentGrantB ==
    /\ pc["intent"] = "i_bq"
    /\ TakeT("intent", "rbm", {})
    /\ Goto("intent", "i_wq")
    /\ UNCHANGED IntentVars

\* In English: "Inside the boundary it is granted the write turn
\* (startWrite(Intent): no parent named, so no ErrNoBoundary)."
\* Literally: "intent is at i_wq; TakeT gives it the write turn; it goes to
\*   i_run."
IntentGrantW ==
    /\ pc["intent"] = "i_wq"
    /\ TakeT("intent", "tem", {})
    /\ Goto("intent", "i_run")
    /\ UNCHANGED IntentVars

\* In English: "The body publishes: it waits for ls and for the fence's write
\* side while it holds both turns."
\* Literally: "intent is at i_run; ls is free with no read holder and no pin is
\*   held; it goes to i_lw."
IntentRun ==
    /\ pc["intent"] = "i_run"
    /\ Free("ls") /\ rlocks = {} /\ Free("pin")
    /\ Goto("intent", "i_lw")
    /\ UNCHANGED <<owner, turn>> /\ UNCHANGED IntentVars

\* In English: "The body returns: the write turn is left first (endWrite)."
\* Literally: "intent is at i_lw; it releases the write turn and goes to i_lb."
IntentLeaveW ==
    /\ pc["intent"] = "i_lw"
    /\ ReleaseT({"tem"} \cap Holds("intent"))
    /\ Goto("intent", "i_lb")
    /\ UNCHANGED IntentVars

\* In English: "Then the boundary turn is left."
\* Literally: "intent is at i_lb; it releases the boundary turn and goes to done."
IntentLeaveB ==
    /\ pc["intent"] = "i_lb"
    /\ ReleaseT({"rbm"} \cap Holds("intent"))
    /\ Goto("intent", "done")
    /\ UNCHANGED IntentVars

\* In English: "Any step of the intent user."
\* Literally: "the disjunction of its actions and its ticket requests."
IntentUsr ==
    \/ IntentStart /\ act' = Sh("IntentStart", "intent")
    \/ IntentGrantB /\ act' = TurnAct("intent", Sh("IntentGrantB", "intent"))
    \/ IntentGrantW /\ act' = TurnAct("intent", Sh("IntentGrantW", "intent"))
    \/ IntentRun /\ act' = TurnAct("intent", Sh("IntentRun", "intent"))
    \/ IntentLeaveW /\ act' = TurnAct("intent", Sh("IntentLeaveW", "intent"))
    \/ IntentLeaveB /\ act' = TurnAct("intent", Sh("IntentLeaveB", "intent"))
    \/ TurnReq("intent") /\ act' = TurnAct("intent", Sh("TurnReq", "intent"))

-----------------------------------------------------------------------------
(* Tip readers, the ordered-lane subscriber and Close *)

\* In English: "The variables reader, subscriber and Close steps leave
\*   alone."
\* Literally: "a tuple of variables."
OtherVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
               queue, res, out, wjob, wi, wcom, wset, open, evHist, applyLog,
               setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, okDurable,
               okMono, okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "An RLock reader reads currentTip under the read side; an
\* atomic reader (loadStateSnapshots) loads the consensus generation, then
\* the tip snapshot, and retries until the generations match."
\* Literally: "r is idle; in rlock mode ls is free, r joins rlocks and rres
\*   of r is cur; in atomic mode rcg of r is csnap; r goes to rd_end."
ReadStart(r) ==
    /\ pc[r] = "rd_idle"
    /\ IF ReaderMode = "rlock"
       THEN /\ Free("ls")
            /\ rlocks' = rlocks \cup {r}
            /\ rres' = [rres EXCEPT ![r] = cur]
            /\ UNCHANGED rcg
       ELSE /\ rcg' = [rcg EXCEPT ![r] = csnap]
            /\ UNCHANGED <<rlocks, rres>>
    /\ Goto(r, "rd_end")
    /\ UNCHANGED <<lane, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "The reader finishes: the RLock reader releases the read
\*   side; the atomic reader keeps the tip snapshot only when its generation
\*   matches the one it loaded."
\* Literally: "r is at rd_end; in rlock mode r leaves rlocks; in atomic
\*   mode, if tsnap's generation is rcg of r then rres of r is tsnap's tip; r
\*   goes idle."
ReadEnd(r) ==
    /\ pc[r] = "rd_end"
    /\ IF ReaderMode = "rlock"
       THEN /\ rlocks' = rlocks \ {r} /\ Goto(r, "rd_idle")
            /\ UNCHANGED <<rres, rcg>>
       ELSE /\ UNCHANGED <<rlocks, rcg>>
            /\ IF tsnap.gen = rcg[r]
               THEN /\ rres' = [rres EXCEPT ![r] = tsnap.tip]
                    /\ Goto(r, "rd_idle")
               ELSE /\ UNCHANGED rres
                    /\ Goto(r, "rd_idle")
    /\ UNCHANGED <<lane, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "The subscriber consumes the lane's head."
\* Literally: "sub is idle and the lane is not empty; lane next is its
\*   tail."
SubscriberTake ==
    /\ pc["sub"] = "u_idle"
    /\ lane # <<>>
    /\ lane' = Tail(lane)
    /\ UNCHANGED <<pc, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "The goroutines that submit work are done."
\* Literally: "apply, peer and recov are done, and so is every submitter."
WritersDone ==
    /\ pc["apply"] = "done" /\ pc["peer"] = "done" /\ pc["recov"] = "done"
    /\ pc["intent"] = "done"
    /\ \A s \in Submitters : pc[s] = "done"

\* In English: "The subscriber ends once the lane is empty and nothing can
\*   publish."
\* Literally: "sub is idle, the lane is empty, WritersDone holds and every
\*   worker is done; sub goes to done."
SubscriberDone ==
    /\ pc["sub"] = "u_idle"
    /\ lane = <<>> /\ WritersDone /\ \A w \in Workers : pc[w] = "done"
    /\ Goto("sub", "done")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "Close shuts the pool down (no new task) and then waits for every
\* worker to exit. In the machine plan it does so at any time after the seal:
\* Close's waits on the apply goroutine, the fork switches and the blockfetch
\* continuations all carry timeouts (state.go 3548-3640), so none of them
\* orders the shutdown, and DatabaseWorkerPool.Submit refuses an operation
\* after Shutdown (state.go 330-340) instead of queueing it; Shutdown's own wait
\* is for the operations already accepted (state.go 820-852). The earlier
\* models, and the other plans, shut down only once every writer had returned,
\* which read other goroutines' program counters (T10)."
\* Literally: "closer is at its pre-shutdown step and the plan is the machine
\*   (or WritersDone holds); closed next is "shut"; closer goes to c_wait."
CloseShut ==
    /\ pc["closer"] = IF SealOn THEN "c_sealed" ELSE "c_idle"
    /\ Machine \/ WritersDone
    /\ closed' = "shut"
    /\ Goto("closer", "c_wait")
    /\ UNCHANGED <<lane, rlocks, rres, rcg>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "OtherVars without the lock owner, for the sealing steps that
\* take or give back the boundary turn."
\* Literally: "OtherVars minus owner."
SealVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, queue, res,
              out, wjob, wi, wcom, wset, open, evHist, applyLog, setHas, batch,
              snap, cand, rbP, rbTip, undoQ, sj, okDurable, okMono, okChunk,
              okPost, okPostCom, okSets, okExcl>>

\* In English: "Seal feature: Close starts (markClosed, state.go 4508-4512) by
\* asking for the boundary turn, in step with the rollbacks. Mutation
\* SealNoBoundary: it stores the flag without the turn."
\* Literally: "closer is idle; it goes to c_bq, or to c_sealed under the
\*   mutation."
CloseSealReq ==
    /\ SealOn /\ ~CloseOn
    /\ pc["closer"] = "c_idle"
    /\ Goto("closer", IF "SealNoBoundary" \in Mut THEN "c_sealed" ELSE "c_bq")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "The closer is granted the boundary turn; the flag is stored
\* while it holds it (Lock, Store, Unlock)."
\* Literally: "closer is at c_bq; TakeT gives it the boundary turn; it goes to
\*   c_held, where Sealed is true."
CloseSealGrant ==
    /\ pc["closer"] = "c_bq"
    /\ TakeT("closer", "rbm", {})
    /\ Goto("closer", "c_held")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED SealVars

\* In English: "markClosed returns: the boundary turn is left."
\* Literally: "closer is at c_held; it releases the boundary turn and goes to
\*   c_sealed."
CloseSealRel ==
    /\ ~CloseOn
    /\ pc["closer"] = "c_held"
    /\ ReleaseT({"rbm"})
    /\ Goto("closer", "c_sealed")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED SealVars

\* In English: "Ordered Close, step 1 (LedgerState.Close computes its one
\* deadline and cancels the producers' context): from here on the producers
\* start nothing new (Stopping). Go (8c87b0061): today's Close cancels
\* processBlocks (state.go 3572) only after markClosed (3474); the design moves that
\* cancel, the event-bus unsubscribe and the reconcile and intent stops to the
\* front."
\* Literally: "OrderedClose and closer is at c_idle; closer goes to c_stop."
CloseStop ==
    /\ OrderedClose
    /\ pc["closer"] = "c_idle"
    /\ Goto("closer", "c_stop")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "Ordered Close, step 2: join the rollback sources (the peer
\* rollback and reconciliation return, each with its write turn's commit,
\* post-commit steps and publication finished), then cancel the apply loop's
\* context. Under ApplyFirst the apply loop was cancelled at step 1 and is
\* joined here too."
\* Literally: "closer is at c_stop, peer and recov are done (and apply under
\*   ApplyFirst); closer goes to c_apply."
CloseRollbacks ==
    /\ OrderedClose
    /\ pc["closer"] = "c_stop"
    /\ \A p \in {"peer", "recov"} : pc[p] = "done"
    /\ "ApplyFirst" \in Mut => pc["apply"] = "done"
    /\ Goto("closer", "c_apply")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "Ordered Close, step 3: join the apply loop, which returned
\* with its last chunk published and any stale publish healed. Only then does
\* tip.Close run."
\* Literally: "closer is at c_apply and apply is done; closer goes to c_tip."
CloseProducers ==
    /\ OrderedClose
    /\ pc["closer"] = "c_apply"
    /\ pc["apply"] = "done"
    /\ Goto("closer", "c_tip")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "Close feature: tip.Close's one input (turns.Machine.Close in the
\* design). Every later top-level request is refused from here on (Sealed),
\* and every queued ticket is refused now: its waiter's StartTurn returns the
\* closed error and the goroutine stops (it releases what it holds and ends).
\* A write ticket of the boundary's holder (RequestWithin) is kept: that
\* holder's rollback runs whole. Close takes no turn. The input runs on a
\* settled machine (Go grants inside Leave, so no level is free with a ticket
\* waiting). CloseKeepsQueue refuses only later requests. Under ordered Close
\* it runs at c_tip, after the producers were joined, so it finds nothing
\* held or queued (CloseNeverRefuses holds, MachineCloseOrderedNoRefusal);
\* under TipFirst it runs first, at c_idle."
\* Literally: "closer is at c_tip (ordered) or c_idle (TipFirst); no free
\*   level has a ticket; gone is every
\*   process with a ticket other than the boundary holder's write; unless
\*   CloseKeepsQueue, waitq next keeps only the boundary holder's write
\*   ticket and each process in gone releases its locks and goes to done;
\*   closer goes to c_held."
CloseInput ==
    /\ CloseOn
    /\ pc["closer"] = IF OrderedClose THEN "c_tip" ELSE "c_idle"
    /\ \A lv \in {"b", "w"} :
          Free(IF lv = "b" THEN "rbm" ELSE "tem") => NoTicketAt(lv)
    /\ LET kept(t) == t.lv = "w" /\ t.who = boundary
           gone == IF "CloseKeepsQueue" \in Mut THEN {}
                  ELSE {waitq[i].who : i \in {j \in 1..Len(waitq) :
                                                  ~kept(waitq[j])}}
       IN /\ waitq' = IF "CloseKeepsQueue" \in Mut THEN waitq
                      ELSE SelectSeq(waitq, kept)
          /\ owner' = [l \in Locks |-> IF owner[l] \in gone THEN "none"
                                                          ELSE owner[l]]
          /\ pc' = [p \in Procs |-> IF p \in gone THEN "done"
                                    ELSE IF p = "closer" THEN "c_held"
                                    ELSE pc[p]]
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed, stage, mi, ms>>
    /\ UNCHANGED SealVars

\* In English: "Close feature: tip.Close waits until no turn is held (the
\* chunk holding the write turn commits and runs its steps; a rollback holding
\* the boundary, granted before Close, finishes), then returns; the facade
\* stores closed. CloseNoDrain returns without waiting."
\* Literally: "closer is at c_held; both turns are free (or the mutation);
\*   closer goes to c_sealed."
CloseDrained ==
    /\ CloseOn
    /\ pc["closer"] = "c_held"
    /\ "CloseNoDrain" \in Mut \/ (Free("rbm") /\ Free("tem"))
    /\ Goto("closer", "c_sealed")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

\* In English: "Any sealing step of Close."
\* Literally: "the disjunction of its actions and its ticket request."
CloseSeal ==
    \/ CloseSealReq /\ act' = Sh("CloseSealReq", "closer")
    \* the flag is stored while the closer holds the boundary: turns.Seal
    \/ CloseSealGrant /\ act' = IF Machine
                                THEN [input |-> [op |-> "Seal", by |-> "closer"]]
                                ELSE Sh("CloseSealGrant", "closer")
    \/ CloseSealRel /\ act' = TurnAct("closer", Sh("CloseSealRel", "closer"))
    \/ CloseStop /\ act' = Sh("CloseStop", "closer")
    \/ CloseRollbacks /\ act' = Sh("CloseRollbacks", "closer")
    \/ CloseProducers /\ act' = Sh("CloseProducers", "closer")
    \/ CloseInput /\ act' = [input |-> [op |-> "Close", by |-> "closer"]]
    \/ CloseDrained /\ act' = Sh("CloseDrained", "closer")
    \/ TurnReq("closer") /\ act' = TurnAct("closer", Sh("TurnReq", "closer"))

\* In English: "Close returns once every worker has exited."
\* Literally: "closer is at c_wait and every worker is done; closer goes to
\*   done."
CloseJoin ==
    /\ pc["closer"] = "c_wait"
    /\ \A w \in Workers : pc[w] = "done"
    /\ Goto("closer", "done")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars
    /\ UNCHANGED turn

-----------------------------------------------------------------------------
(* The mutation StepsUnacked: a step handed to another goroutine *)

\* In English: "Mutation StepsUnacked: the goroutine that was handed a live-set
\* change applies it, at some later point, with no ordering against the
\* caller's next step."
\* Literally: "some process has a pending change; setHas next applies it and
\*   it is no longer pending."
AsyncSets ==
    /\ "StepsUnacked" \in Mut
    /\ \E p \in {"apply", "peer", "recov"} :
          /\ ms[p].pend
          /\ setHas' = (setHas \ ms[p].del) \cup ms[p].add
          /\ ms' = [ms EXCEPT ![p].pend = FALSE]
    /\ UNCHANGED <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet,
                   owner, rlocks, queue, res, out, wjob, wi, wcom, wset, open,
                   lane, evHist, applyLog, batch, snap, cand, rbP, rbTip,
                   undoQ, sj, rres, rcg, closed, okDurable, okMono, okChunk,
                   okPost, okPostCom, okSets, okExcl, stage, waitq, mi>>

-----------------------------------------------------------------------------
\* In English: "Every goroutine but the readers has ended, and every reader
\* is between reads."
\* Literally: "every goroutine but the readers is at done and every reader
\*   is at rd_idle."
Terminated ==
    /\ \A p \in Procs \ Readers : pc[p] = "done" \/ (p = "hdr" /\ pc[p] = "h_failed")
    /\ \A r \in Readers : pc[r] = "rd_idle"

\* In English: "The chain's steps (blocks arrive, or the chain ends), with
\* their act."
\* Literally: "the five actions, each conjoined with the assignment of act next."
Ext ==
    \/ ExtAdd /\ act' = [env |-> "BlockArrives"]
    \/ ExtLockW /\ act' = Sh("ExtLockW", "ext")
    \/ ExtLockI /\ act' = Sh("ExtLockI", "ext")
    \/ ExtAddU /\ act' = [env |-> "BlockArrives"]
    \/ ExtDone /\ act' = [env |-> "ChainEnds"]

\* In English: "The subscriber's steps, with their act."
\* Literally: "the two actions, each conjoined with the assignment of act next."
Subscribe ==
    \/ SubscriberTake /\ act' = Sh("SubscriberTake", "sub")
    \/ SubscriberDone /\ act' = Sh("SubscriberDone", "sub")

\* In English: "Close's steps, with their act."
\* Literally: "the shut, join and sealing steps."
Close ==
    \/ CloseShut /\ act' = Sh("CloseShut", "closer")
    \/ CloseJoin /\ act' = Sh("CloseJoin", "closer")
    \/ CloseSeal

\* In English: "Mutation LeaveWithChild: p leaves the boundary turn while its
\* write request is held or waiting (turns.Machine.Leave without the
\* ErrWriteInside refusal). With the guard the call is refused and changes
\* nothing, so the step exists only under the mutation."
\* Literally: "LeaveWithChild is on, p holds the boundary and a write request
\* of p is inside it; rbm becomes free; nothing else changes."
EarlyLeave(p) ==
    /\ ParentOn /\ "LeaveWithChild" \in Mut
    /\ p \in RbProcs /\ boundary = p /\ WriteInside(p)
    /\ owner' = [owner EXCEPT !["rbm"] = "none"]
    /\ UNCHANGED <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open,
                   lane, evHist, applyLog, setHas, batch, snap, cand, rbP,
                   rbTip, undoQ, sj, rres, rcg, closed, okDurable, okMono,
                   okChunk, okPost, okPostCom, okSets, okExcl, stage, waitq,
                   mi, ms>>

\* In English: "Close feature: p's top-level request is refused (CloseRefuses):
\* it releases what it holds and ends, as a goroutine whose call returned the
\* closed error stops quietly. Its act is the Request with refused = Closed,
\* an input the coordinator refuses."
\* Literally: "CloseRefuses(p); p releases its locks and goes to done; the
\*   queue is unchanged."
CloseOut(p) ==
    /\ CloseRefuses(p)
    /\ ReleaseT(Holds(p))
    /\ Goto(p, "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "The act of a refused request: the Request input with its kind
\* and refused = Closed."
\* Literally: "a Request record of p at TopLv(p) with ReqKind and refused."
RefusedAct(p) ==
    [input |-> [op |-> "Request", by |-> p, level |-> LvName(TopLv(p)),
                kind |-> ReqKind(p, TopLv(p)), refused |-> "Closed"]]

\* In English: "Some goroutine takes a step."
\* Literally: "the disjunction of every action of every goroutine."
Core ==
    \/ Ext
    \/ Apply \/ Peer
    \/ Recov \/ Hdr \/ IntentUsr
    \/ \E s \in Submitters : Sub(s)
    \/ \E w \in Workers : Work(w)
    \/ \E r \in Readers :
          \/ ReadStart(r) /\ act' = Sh("ReadStart", ToString(r))
          \/ ReadEnd(r) /\ act' = Sh("ReadEnd", ToString(r))
    \/ Subscribe
    \/ Close
    \/ \E p \in RbProcs : EarlyLeave(p) /\ act' = Sh("EarlyLeave", p)
    \/ \E p \in {"apply", "peer", "recov"} : CloseOut(p) /\ act' = RefusedAct(p)
    \/ AsyncSets /\ act' = Sh("AsyncSets", "async")

\* In English: "The rollover's state follows the apply goroutine's step, so no
\* action needs to mention it: it becomes live when the apply goroutine
\* starts the rollover (label a_rq), and done when the apply goroutine is idle
\* or done again; otherwise it keeps its value."
\* Literally: "ro next is live if apply next is at a_rq; done if apply next
\*   is at a_idle or done and ro is live; else ro."
RoTrack ==
    ro' = CASE pc'["apply"] = "a_rq" -> "live"
            [] pc'["apply"] \in {"a_idle", "done"} /\ ro = "live" -> "done"
            [] OTHER -> ro

\* In English: "Some goroutine takes a step, or everything has ended and
\*   the state stutters."
\* Literally: "the disjunction of every action, and Terminated with vars
\*   unchanged."
\* In English: "Both trackers: the rollover's state and the wake state follow
\* the step, so no action needs to mention them."
Track == RoTrack /\ WkTrack

Next ==
    \/ (Core /\ Track)
    \/ WkStep
    \/ (Terminated /\ UNCHANGED <<vars, wk>>)

\* In English: "Start in Init; every step is a Next step or changes
\*   nothing."
\* Literally: "Init and always [Next] over vars."
allv == <<vars, wk>>
Spec == Init /\ [][Next]_allv

\* In English: "Every goroutine but the readers keeps taking an enabled
\* step (weak fairness); readers are not required to run."
\* Literally: "Spec, and weak fairness for the chain, apply, peer, recov,
\*   each submitter, each worker, the subscriber and Close." Each fair action is
\*   conjoined with RoTrack so that its next-state relation assigns every
\*   variable (the rollover's state is set only there).
FairSpec == Spec /\ WF_allv(Ext /\ Track)
            /\ WF_allv(Hdr /\ Track) /\ WF_allv(Apply /\ Track)
            /\ WF_allv(Peer /\ Track) /\ WF_allv(Recov /\ Track)
            /\ \A s \in Submitters : WF_allv(Sub(s) /\ Track)
            /\ \A w \in Workers : WF_allv(Work(w) /\ Track)
            /\ WF_allv(Subscribe /\ Track)
            /\ WF_allv(Close /\ Track)
            \* Wake = "broadcast": the shell's swap and each process's
            \* recheck and return run when enabled (vacuous under "hold").
            /\ WF_allv(BSwapC) /\ WF_allv(BPre)
            /\ \A q \in Procs : WF_allv(WRecheck(q) \/ WTake(q) \/ WObs(q))

-----------------------------------------------------------------------------
(* Properties *)

\* In English: "Submitters are interchangeable, and so are workers: TLC
\* checks one state of each family of renamed states."
\* Literally: "Perms is the set of permutations of Submitters together with
\*   those of Workers." Permutations(S) is every one-to-one map of S onto
\*   itself (module TLC).
Perms == Permutations(Submitters) \cup Permutations(Workers)

\* In English: "Locks are held by goroutines, open transactions belong to
\*   goroutines, the lane holds at most LaneCap events."
\* Literally: "every lock's owner is a goroutine or none; open is a subset
\*   of Procs; the lane's length is at most LaneCap."
TypeOK ==
    /\ \A l \in Locks : owner[l] \in Procs \cup {"none"}
    /\ ro \in {"none", "live", "done"}
    /\ open \subseteq Procs
    /\ Len(lane) <= LaneCap
    /\ stage \in {"none", "entered", "committing", "stepping", "stepped"}
    /\ Len(waitq) <= 6
    /\ closed \in {"open", "shut", "refused"}

\* In English: "At most one write transaction is open: the single writer."
\* Literally: "open has at most one element."
SingleWriter == Cardinality(open) <= 1

\* In English: "Block-apply and applied-state rollback transactions never
\* overlap."
\* Literally: "open contains not both apply and recov."
ApplyRecovExclusive == ~({"apply", "recov"} \subseteq open)

\* In English: "No rollback commits a truncation or emits an undo event
\* between a chunk's passed tip check and the end of its post-commit
\* steps."
\* Literally: "okExcl is TRUE."
RollbackExcluded == okExcl

\* In English: "Post-commit steps ran in each job's fixed order."
\* Literally: "okPost is TRUE."
PostOrder == okPost
\* In English: "Post-commit steps ran only after their commit."
\* Literally: "okPostCom is TRUE."
PostAfterCommit == okPostCom
\* In English: "The live set held each block before its Apply event."
\* Literally: "okSets is TRUE."
SetsBeforeEvents == okSets

\* In English: "Per block, the lane alternates Apply and Undo, starting with
\* Apply: no Undo of a block whose Apply was not published, no Apply twice."
\* Literally: "for every index i of evHist, with a and u the numbers of
\*   Apply and Undo events of the same block before i: an Apply has a = u,
\*   an Undo has a = u + 1."
CountBefore(i, kind, b) ==
    Cardinality({j \in 1..(i - 1) : evHist[j].k = kind /\ evHist[j].b = b})
\* In English: "Per block, the lane alternates Apply and Undo, starting
\*   with Apply."
\* Literally: "for every index i of evHist, with a and u the numbers of
\*   Apply and Undo events of the same block before i: an Apply has a = u, an
\*   Undo has a = u + 1."
EventsAlternate ==
    \A i \in 1..Len(evHist) :
        LET e == evHist[i]
            a == CountBefore(i, "apply", e.b)
            u == CountBefore(i, "undo", e.b)
        IN IF e.k = "apply" THEN a = u ELSE a = u + 1

\* In English: "Apply events are enqueued in the order their chunks
\* committed."
\* Literally: "the sequence of the blocks of Apply events in evHist is a
\*   prefix of applyLog."
IsApply(e) == e.k = "apply"
\* In English: "The blocks of the Apply events, in lane order."
\* Literally: "with a the subsequence of evHist whose events are Apply
\*   events, the sequence of their blocks."
ApplySeq == LET a == SelectSeq(evHist, IsApply) IN [i \in 1..Len(a) |-> a[i].b]
\* In English: "Apply events are enqueued in the order their chunks
\*   committed."
\* Literally: "ApplySeq is a prefix of applyLog."
ApplyInCommitOrder == IsPrefix(ApplySeq, applyLog)

\* In English: "Every publish named the durable tip at that moment."
\* Literally: "okDurable is TRUE."
PublishedIsDurable == okDurable

\* In English: "A chunk publishes only a block that committed."
\* Literally: "okChunk is TRUE."
ChunkPublishCommitted == okChunk

\* In English: "The published block number never decreases except through
\* a rollback (tip.Store.Publish's post-condition)."
\* Literally: "okMono is TRUE."
PublishMonotone == okMono

\* In English: "Whenever the embedded lock is free, currentTip is the
\* published tip snapshot and both snapshots carry one generation: an RLock
\* read and an atomic read see the same value."
\* Literally: "if ls is free then cur is tsnap's tip and csnap is tsnap's
\*   generation."
FieldMatchesSnapshot ==
    Free("ls") => (cur = tsnap.tip /\ csnap = tsnap.gen)

\* In English: "Every tip a reader read was fully published."
\* Literally: "for every reader r, rres of r is in pubSet."
ReadersSeePublished == \A r \in Readers : rres[r] \in pubSet

\* In English: "A goroutine waiting for a lock, or for a pool worker, holds
\* only locks earlier in the plan's order."
\* Literally: "by p's step: tem at the writer-lock steps and at an idle
\*   apply that must heal, db at the steps waiting for a result, ls at the
\*   publish steps, fetch at p_lockF, fence at the fence steps, none
\*   otherwise."
Wants(p) ==
    CASE pc[p] \in {"a_lockW", "p_lockW", "p_lockW2", "s_lockW", "q_lock",
                    "x_lockW"} -> "tem"
      [] pc[p] = "a_idle" /\ (cur # dur \/ ~IsPrefix(dur, chain)) -> "tem"
      [] pc[p] = "q_sub" /\ "NoReentry" \in Mut              -> "tem"
      [] pc[p] \in {"a_hq", "p_bq", "q_bq", "a_rq", "c_bq", "i_bq"} -> "rbm"
      [] pc[p] \in {"p_iq", "i_wq"}                            -> "tem"
      [] pc[p] = "q_gather"                                    -> "gather"
      [] pc[p] = "q_ins"                                       -> "ins"
      [] pc[p] = "i_run"                                       -> "ls"
      [] pc[p] = "a_hw"                                        -> "tem"
      [] pc[p] \in {"a_wait", "p_wait", "q_wait", "s_wait"}    -> "db"
      [] pc[p] \in {"a_pub1", "a_prepub", "a_heal1", "p_pub1",
                    "q_pub1", "p_intent"}                      -> "ls"
      [] pc[p] \in {"a_begin", "p_begin", "q_begin", "a_pub2", "p_pub2",
                    "q_pub2"}                                  -> "gf"
      [] pc[p] = "p_lockF" /\ "FetchNotIns" \in Mut           -> "fetch"
      [] pc[p] = "x_lockI"
         \/ (pc[p] = "p_lockF" /\ "FetchNotIns" \notin Mut)    -> "ins"
      [] pc[p] = "p_gather"                                    -> "gather"
      [] pc[p] = "h_idle"                                      -> "intake"
      [] pc[p] = "h_pin"                                       -> "pin"
      [] pc[p] = "h_inner" /\ "PinTakesIns" \in Mut           -> "ins"
      [] pc[p] = "h_inner"                                     -> "fetch"
      [] pc[p] \in {"p_read", "q_fence", "s_fence", "w_fence"} -> "fence"
      [] OTHER                                                 -> "none"
\* In English: "A goroutine waiting for a lock, or for a pool worker, holds
\*   only locks earlier in the plan's order."
\* Literally: "for every goroutine p that wants something, every lock p
\*   holds has a smaller rank than what it wants."
LockOrder ==
    \A p \in Procs : Wants(p) # "none" =>
        \A l \in Holds(p) : Rank[l] < Rank[Wants(p)]

\* In English: "No goroutine blocks on a full ordered lane while it, or the
\* submitter waiting for its job, holds a lock."
\* Literally: "the lane is full and p is at an undo step with undo events
\*   left, or p is a worker about to run its txEvents step."
BlockedOnLane(p) ==
    /\ Len(lane) = LaneCap
    /\ \/ pc[p] = "p_undo" /\ undoQ["peer"] # <<>>
       \/ pc[p] = "q_undo" /\ undoQ["recov"] # <<>>
       \/ pc[p] = "a_healU" /\ undoQ["apply"] # <<>>
       \/ p \in Workers /\ pc[p] = "w_post"
          /\ JobSteps(wjob[p])[wi[p] + 1] = "txEvents"
       \/ p = "apply" /\ pc[p] = "a_step"
          /\ mi[p] < Len(StepsN("chunk", Len(cand)))
          /\ StepsN("chunk", Len(cand))[mi[p] + 1] = "txEvents"
\* In English: "No goroutine blocks on a full ordered lane while it, or the
\*   submitter waiting for its job, holds a lock."
\* Literally: "for every goroutine p blocked on the lane: p holds no lock
\*   and, if p is a worker, neither does its job's owner."
NoLockAcrossBlockingPublish ==
    \A p \in Procs : BlockedOnLane(p) =>
        /\ Holds(p) = {}
        /\ p \in Workers => Holds(wjob[p].own) = {}

\* In English: "The locks a header-admission goroutine holding the generation
\* pin may wait for: chainsyncBlockfetchMutex, and blockInsertMutex under the
\* PinTakesIns mutation."
\* Literally: "{fetch}, plus ins under PinTakesIns."
PinWants == IF "PinTakesIns" \in Mut THEN {"fetch", "ins"} ELSE {"fetch"}

\* In English: "Nobody waits for ls or the fence's write side (a durable
\* transition's begin, a publication) while holding a lock that a pin holder
\* may wait for: the pin holder would never release the pin."
\* Literally: "for every goroutine p waiting for ls or gf, p holds none of
\*   PinWants."
PinSafe ==
    \A p \in Procs : Wants(p) \in {"ls", "gf"} => Holds(p) \cap PinWants = {}

\* In English: "The writer never waits for its own mutex: a caller that
\* already holds it runs its job re-entrantly."
\* Literally: "no goroutine wants tem while owning it."
NoSelfWait == \A p \in Procs : ~(Wants(p) = "tem" /\ owner["tem"] = p)

\* In English: "A re-entrant job's return does not release the mutex its
\* caller still holds: the applied-state rollback holds the writer mutex
\* from its read to its publish."
\* Literally: "while recov is past its truncation job and before its
\*   publish ends, recov holds tem."
ReentryKeepsLock ==
    pc["recov"] \in {"q_undo", "q_pub1", "q_pub2"} => owner["tem"] = "recov"

\* In English: "Every post-commit step list ran to its end before the job
\* reported its result."
\* Literally: "a worker about to deliver its result has run every step of
\*   the canonical list."
StepsComplete ==
    /\ \A w \in Workers :
          (pc[w] = "w_res" /\ ~Machine) => wi[w] = Len(JobCanon(wjob[w]))
    /\ Machine =>
         /\ (pc["apply"] = "a_leave" => mi["apply"] = Len(Rec(Len(cand))))
         /\ (pc["recov"] \in {"q_undo", "q_pub1", "q_pub2"}
               => mi["recov"] = Len(Canon("trunc")))
         /\ (pc["peer"] \in {"p_pub1", "p_pub2"}
               => mi["peer"] = Len(Canon("trunc")))

\* In English: "No transaction's Apply event reached the lane before the
\* transaction committed."
\* Literally: "every Apply event in evHist names a block in applyLog."
EventsAfterCommit ==
    \A i \in 1..Len(evHist) :
        evHist[i].k = "apply" => evHist[i].b \in Range(applyLog)

\* In English: "No chain insert ran while a rollback held blockInsertMutex
\* (an action property: every step that adds a block finds ins free)."
\* Literally: "always, a step that changes nextId starts with ins free or
\*   held by the insert itself (the InsertUnderWriter mutation)."
InsertExcluded ==
    [][nextId' # nextId => owner["ins"] \in {"none", "ext"}]_vars

\* In English: "Once everything has run, the published tip is the durable
\* tip. A run in which the pool refused a submit (closed = refused: Close cut
\* the work short) is exempt, except under ordered Close, where the pool is
\* shut only after the producers were joined, so the exemption never applies
\* and the property is unconditional ("Close means Close", Q24b). The first
\* pass's exemption for a heal Close refused (DRIFT D86) is gone: under
\* TipFirst that run fails here (MachineCloseTipFirstBug)."
\* Literally: "Terminated, and either no pool refusal or OrderedClose,
\*   implies tsnap's tip is dur."
ConvergedTip ==
    (Terminated /\ (closed # "refused" \/ OrderedClose))
        => tsnap.tip = dur

\* In English: "Once everything has run, the subscriber's view of the lane
\* (blocks with more Applies than Undos) is the durable ledger."
\* Literally: "Terminated implies: the set of applied blocks b whose Apply
\*   count in evHist exceeds their Undo count equals the set of dur's
\*   blocks; the exemption as ConvergedTip's."
ConvergedEvents ==
    (Terminated /\ (closed # "refused" \/ OrderedClose)) =>
        {b \in Range(applyLog) :
            CountBefore(Len(evHist) + 1, "apply", b)
              > CountBefore(Len(evHist) + 1, "undo", b)}
          = Range(dur)

\* In English: "Machine plan: while a process runs its transaction's
\* post-commit steps it holds the write turn (the shell may release its lock
\* before it performs a step, never the turn). Go check: Leave refuses a
\* ticket whose transaction is not stepped (check.Pre in tip.Transitions.Leave)."
\* Literally: "the apply goroutine at a_step or a_leave holds the write turn,
\*   and so does reconciliation at q_step."
TurnHeldThroughSteps ==
    Machine =>
        /\ (pc["apply"] \in {"a_step", "a_leave"} => write = "apply")
        /\ (pc["recov"] = "q_step" => write = "recov")

\* In English: "The write-turn parent rule (Machine plan): a rollback's write
\* request, held or waiting, names the boundary held now, by identity: it is
\* the holder's own. Go check: RequestWithin refuses a parent that does not
\* hold the boundary (ErrNoBoundary) and Leave refuses the boundary while a
\* write request names it (ErrWriteInside); the debug invariants "a rollback's
\* write is inside a boundary" and "a write naming a parent is inside that exact
\* boundary" in turns.Machine.checkInvariants."
\* Literally: "for peer, recov and apply: if a rollback write of p is held or
\* waiting then p holds the boundary turn."
WriteInsideBoundary ==
    Machine => \A p \in RbProcs : WriteInside(p) => boundary = p

\* In English: "Probe, not a rule (a Bug config): the applied-state rollback
\* never reaches its truncation. It fails under KindMatch, the rule before the
\* parent rule, where its AppliedRollback write was refused inside its
\* RecoveryRewind boundary and the recovery stalled."
\* Literally: "no state has recov at q_lock holding the boundary, the write
\* turn free and the request not admitted."
RecovNotRefused ==
    ~(pc["recov"] = "q_lock" /\ boundary = "recov" /\ write = "none"
      /\ ~WriteAdmitted("recov"))

\* In English: "The applied-state rollback ends: it does not stall at its write
\* request."
\* Literally: "eventually recov is at done."
RecovEnds == <>(pc["recov"] = "done")

\* In English: "The peer rewind ends: it does not stall at its write request."
\* Literally: "eventually peer is at done."
PeerEnds == <>(pc["peer"] = "done")

\* In English: "Machine plan: the write turn is never free while a turn-bound
\* transaction is committing or stepping, so no grant can start during a
\* commit. Go check: check.Post in Commit after the pool returns."
\* Literally: "if the stage is committing or stepping then the write turn is
\*   held."
NoGrantDuringCommit ==
    Machine => (stage \in {"committing", "stepping"} => write # "none")

\* In English: "Machine plan (action property): a turn that is held changes
\* hands only by being left: no grant overwrites a holder. Go check:
\* check.Pre in Enter (the level is free when granted)."
\* Literally: "always, for each turn, if it is held and its holder changes, it
\*   becomes free."
NoGrantWhileHeld ==
    [][\A l \in {"rbm", "tem"} :
          (owner[l] # "none" /\ owner'[l] # owner[l]) => owner'[l] = "none"]_vars

\* In English: "Machine plan (action property): a turn is granted to the
\* process holding the oldest ticket of its level: grant order is request
\* order. Go check: check.Post in Enter (the granted ticket was the queue's
\* head)."
\* Literally: "always, when a free turn gets a holder, that holder's ticket
\*   is at an index of the old queue and no earlier ticket has its level."
FifoGrant ==
    [][Machine =>
        \A l \in {"rbm", "tem"} :
          (owner[l] = "none" /\ owner'[l] # "none") =>
            \/ \E i \in 1..Len(waitq) :
                  /\ waitq[i] = Ticket(owner'[l], Lv(l))
                  /\ \A j \in 1..(i - 1) : waitq[j].lv # Lv(l)
            \/ /\ "FuseTurn" \in Mut   \* request and grant fused: nobody queued
               /\ NoTicketAt(Lv(l))
               /\ waitq' = waitq]_vars

\* In English: "Machine plan: a rollback emits its Undo events only inside its
\* own write turn (the peer's preflight, the iterator rollback, reconciliation).
\* Go check: check.Held on the turn view in validateAndEmitRollbackUndo and in
\* the undo emitters of the iterator and applied-state rollbacks."
\* Literally: "while a rollback has undo events left to emit, it holds the write
\*   turn."
UndoInsideTurn ==
    Machine =>
        /\ (pc["peer"] = "p_undo" /\ undoQ["peer"] # <<>> => write = "peer")
        /\ (pc["recov"] = "q_undo" /\ undoQ["recov"] # <<>> => write = "recov")
        /\ (pc["apply"] = "a_healU" /\ undoQ["apply"] # <<>> => write = "apply")

\* In English: "Machine plan, refinement of the owner plan's lock programs: the
\* write turn is held exactly where the writer mutex is held in the owner
\* plan's programs (the apply goroutine's a_pub2 is shared by a chunk, which
\* does not hold it, and an iterator rollback, which does, so only the
\* implication is stated there). Go check: check.Held on the turn view."
\* Literally: "for each process, write is that process iff its step is in the
\*   set of steps at which the owner plan holds tem."
WriteMatchesProgram ==
    Machine =>
        /\ (write = "apply" =>
               pc["apply"] \in {"a_check", "a_prepub", "a_submit", "a_wait",
                                "a_step", "a_leave", "a_heal", "a_healU",
                                "a_heal1", "a_pub2"})
        /\ (pc["apply"] \in {"a_check", "a_submit", "a_wait", "a_step",
                              "a_leave", "a_heal", "a_healU", "a_heal1"}
              => write = "apply")
        /\ (write = "peer" <=> pc["peer"] \in {"p_sealchk", "p_intent",
                                              "p_il", "p_undo"})
        /\ (write = "recov" <=>
               pc["recov"] \in {"q_view", "q_fence", "q_begin", "q_sub",
                                "q_wait", "q_step", "q_undo", "q_pub1",
                                "q_pub2"}
                               \cup (IF "GatherUnderWrite" \in Mut
                                     THEN {"q_gather", "q_ins"} ELSE {}))
        /\ (write = "intent" <=> pc["intent"] \in {"i_run", "i_lw"})

\* In English: "Machine plan, refinement: the boundary turn is held exactly
\* where rollbackMutex is held in the owner plan's programs."
\* Literally: "boundary is peer iff peer is between its decision and its end,
\*   likewise recov; the apply goroutine holds it only inside an iterator
\*   rollback."
BoundaryMatchesProgram ==
    Machine =>
        /\ (boundary = "peer" <=> pc["peer"] \notin {"p_idle", "p_bq", "done"})
        /\ (boundary = "recov" <=> pc["recov"] \notin {"q_idle", "q_bq", "done"})
        /\ (boundary = "closer" <=> pc["closer"] = "c_held" /\ ~CloseOn)
        /\ ("IntentNoBoundary" \notin Mut =>
               (boundary = "intent" <=>
                  pc["intent"] \in {"i_wq", "i_run", "i_lw", "i_lb"}))
        /\ (boundary = "apply" =>
               pc["apply"] \in {"a_hw", "a_heal", "a_healU", "a_heal1",
                                "a_pub2"}
                               \cup (IF ro = "live" THEN RoFlight ELSE {}))
        /\ (ro = "live" /\ pc["apply"] \in RoFlight => boundary = "apply")
        /\ (pc["apply"] \in {"a_hw", "a_heal", "a_healU", "a_heal1"}
              => boundary = "apply")

\* In English: "Machine plan, pin variant refuse (action property): a header
\* admission is granted its pin only when no writer waits at a Begin or Publish
\* step. Go check: check.Pre(queued == 0 && !publishing) where Pin admits a
\* reader."
\* Literally: "always, when hdr moves from h_pin to h_inner (to h_end under
\*   HdrFuse, which takes the inner lock in the same step), no process is at a
\*   Begin or Publish step."
RefuseKeepsOut ==
    [][(pc["hdr"] = "h_pin" /\ pc'["hdr"] \in {"h_inner", "h_end"})
          => ~WriterWaiting]_vars

\* In English: "Rollover feature: no rollback is inside its boundary section
\* while a rollover is between its admission and its publication (a rollback
\* either precedes the admission or follows the publication, state.go
\* 8869-8872). Go check: check.Pre in the boundary grant that the grant is
\* free, and check.Held(boundary) in the rollover's transaction and
\* publication."
\* Literally: "if the rollover is live and the apply goroutine is in
\*   RoFlight, the peer is before its boundary grant or done, and so is
\*   reconciliation."
RolloverExcludesRollback ==
    Machine =>
        (ro = "live" /\ pc["apply"] \in RoFlight =>
            /\ pc["peer"] \in {"p_idle", "p_bq", "done"}
            /\ pc["recov"] \in {"q_idle", "q_bq", "done"})

\* In English: "Rollover feature: a committed rollover's base is on the
\* primary chain (the boundary row sits on durable blocks that the chain
\* still has). Go check: check.Pre in the rollover's post-commit step that
\* the base point is on chain (the gate's predicate); the runner's
\* BoundaryOnDurable is the same property in the rollback spec."
\* Literally: "if the rollover is live and past its commit, snap is a prefix
\*   of chain."
RolloverOnChain ==
    Machine =>
        (ro = "live" /\ pc["apply"] \in {"a_step", "a_leave", "a_pub1",
                                          "a_pub2"}
           => IsPrefix(snap, chain))

\* In English: "Seal feature: no fork switch is inside its rollback (past its
\* preflight, up to the end of its ledger half) while the ledger is sealed.
\* The preflight reads the flag under the boundary and the seal needs the
\* boundary, so a switch is refused whole or runs whole: it is never split
\* into a rollback with no install by the seal. Go check: check.Held(boundary)
\* in markClosed's store, and check.Pre(!sealed) at the first chain
\* truncation of a fork switch."
\* Literally: "when ForkOn and the ledger is sealed, peer is not at
\*   p_intent, p_undo, p_read, p_lockW2, p_sub, p_wait, p_step, p_pub1,
\*   p_pub2."
SealExcludesSwitch ==
    ForkOn =>
        (Stored => pc["peer"] \notin {"p_undo", "p_read",
                                      "p_lockW2", "p_sub", "p_wait",
                                      "p_step", "p_pub1", "p_pub2"})

\* In English: "Seal feature: no fork switch joins the boundary queue once the
\* ledger is sealed; its Request is refused (SealRefusesRequest). The preflight
\* (SealExcludesSwitch) still covers one queued before the seal, so dropping the
\* refusal (SealNoRequestRefusal) breaks only this property."
\* Literally: "no step, taken while Sealed, queues a boundary ticket of peer."
NoRequestAfterSeal ==
    [][ForkOn => ~(Sealed /\ ~Queued("peer", "b") /\ Queued("peer", "b")')]_allv

\* In English: "Probe, not a rule (a Bug config): the fork switch's preflight
\* never refuses. It fails when a switch reaches its check with the ledger
\* sealed, which shows SealExcludesSwitch is not vacuous."
\* Literally: "peer is not at p_sealchk while Sealed."
SealNeverRefuses == ~(pc["peer"] = "p_sealchk" /\ Stored)

\* In English: "Probe, not a rule (a Bug config): no rollover reaches its
\* publication. It fails when one does, which shows RolloverExcludesRollback
\* and RolloverOnChain are not vacuous."
\* Literally: "no state has a live rollover at a_pub2."
RolloverNeverPublishes == ~(ro = "live" /\ pc["apply"] = "a_pub2")

\* In English: "Probe, not a rule (a Bug config): Close never refuses a
\* request. It fails when a top-level request meets the refusal, which shows
\* NoWorkAfterClose and NoRequestAfterClose are not vacuous under Close."
\* Literally: "no process p has CloseRefuses(p)."
CloseNeverRefuses == \A p \in {"apply", "peer", "recov"} : ~CloseRefuses(p)

\* In English: "Probe, not a rule (a Bug config): no chunk runs its steps with
\* two blocks. It fails when one does."
\* Literally: "apply is not at a_step with two blocks."
BatchNeverTwoBlocks == ~(pc["apply"] = "a_step" /\ Len(cand) = 2)

\* In English: "Probe, not a rule (a Bug config): the iterator rollback runs
\* although the ledger needs no rollback (a stale decision: a rollback holding
\* the boundary repaired the tips between the request and the grant)."
\* Literally: "apply at a_heal implies HealNeeded."
HealWasNeeded == pc["apply"] = "a_heal" => HealNeeded

\* In English: "Probe, not a rule (a Bug config): a header admission is refused.
\* It fails when the refusal is reachable."
\* Literally: "hdr is never at h_failed."
HdrNeverRefused == pc["hdr"] # "h_failed"

\* In English: "Wake = broadcast: a process the machine granted a turn eventually
\* returns from its wait. A lost wake leaves it in gr forever."
\* Literally: "every process in gr eventually leaves gr, when Broadcast is on."
TurnWaitersReturn ==
    \A p \in Procs : (Bc /\ p \in wk.gr) ~> (p \notin wk.gr)

\* In English: "Every submitted job completes and Close joins every worker."
\* Literally: "eventually always: the queue is empty and every worker has
\*   no job."
JobsComplete == <>[](queue = <<>> /\ \A w \in Workers : wjob[w] = NoJob)
\* In English: "The header admission completes: it is not deadlocked with a
\* rollback over the pin and the locks beneath it."
\* Literally: "eventually hdr is at done."
HdrAdmits == <>(pc["hdr"] \in {"done", "h_failed"})
\* In English: "Close returns."
\* Literally: "eventually closer is at done."
CloseJoins == <>(pc["closer"] = "done")

\* In English: "Machine plan (action property): a waiting turn request leaves
\* the queue without a grant only while it is still queued: it was not at the
\* head of a free level, because the machine grants in the input that frees the
\* level (Leave), so a ticket the model shows at the head of a free level has
\* been granted and a later Abandon would return ErrNotQueued
\* (turns.Machine.Abandon). Production abandons nothing at all (every request
\* uses context.WithoutCancel); the earlier model's PeerAbandon and
\* RecovAbandon did, in exactly those states. Go check: check.Post
\* in Shell.abandon (shell.go 405-420)."
\* Literally: "always, a step that sends peer or recov from its boundary request
\*   to done while its boundary ticket leaves the queue does not start with that
\*   ticket at the head of a free boundary."
AbandonOnlyWhileQueued ==
    [][\A p \in {"peer", "recov"} :
          (pc[p] \in {"p_bq", "q_bq"} /\ pc'[p] = "done"
             /\ Queued(p, "b") /\ ~Queued(p, "b")')
          => ~(IsHead(p, "b") /\ Free("rbm"))]_vars

\* In English: "Probe, not a rule (a Bug config): the peer never finds an empty
\* chain once it holds the boundary. It fails at the first such state, which
\* shows the model has the grant-then-nothing-to-roll-back interleaving Go has
\* (the earlier model could not reach it: its grant waited for a chain)."
\* Literally: "peer is not at p_pick with an empty chain."
NeverGrantedEmpty == ~(pc["peer"] = "p_pick" /\ chain = <<>>)

\* In English: "Machine plan with the Intent boundary user: the intent body runs
\* inside the boundary turn, so no rollback holds it at the same time. Go check:
\* check.Held(boundary) in recoverRollbackIntentLocked's callers, which take
\* withRollbackBoundary(Intent) first (rollback_intent.go 193, 474, 654)."
\* Literally: "intent at i_run or i_lw implies it holds the boundary."
IntentHoldsBoundary ==
    pc["intent"] \in {"i_run", "i_lw"} => boundary = "intent"

\* In English: "Seal or Close feature (P10 rule 3.5, NoWorkAfterClose): once
\* the shell's refusal has run (Sealed), no new work is granted: no process
\* but the closer is granted the boundary turn (a rollback, a rollover or the
\* iterator rollback starting), and the chunk is not granted the write turn.
\* The code at ecf30968c (Seal) breaks it with every kind but ForkSwitch;
\* Close keeps it by refusing later requests and queued tickets.
\* Literally: "always, when SealOn and Sealed, no step makes a process other
\*   than closer the boundary holder, and no step gives apply the write turn
\*   from a_lockW."
NoWorkAfterClose ==
    [][SealOn /\ Sealed =>
         /\ ~(boundary' \notin {"none", "closer"} /\ boundary' # boundary)
         /\ ~(pc["apply"] = "a_lockW" /\ write' = "apply" /\ write # "apply")]_allv

\* In English: "Close feature: no top-level request joins the queue after the
\* refusal (it is refused at the Request). Mutation CloseNoRequestRefusal."
\* Literally: "always, when CloseOn and Sealed, no step adds a ticket of p at
\*   TopLv(p) while p is at a top-level request."
NoRequestAfterClose ==
    [][CloseOn /\ Sealed =>
         \A p \in {"apply", "peer", "recov"} :
            ~(TopReq(p) /\ ~Queued(p, TopLv(p)) /\ Queued(p, TopLv(p))')]_allv

\* In English: "Seal or Close feature (development-guidelines 0.11.0): once the
\* shell's shutdown call has returned, no turn is held or queued, and none is
\* granted later. Seal: markClosed returns with a chunk's write turn held and
\* grants after it. Close: CloseNoDrain."
\* Literally: "SealOn and ShellDone imply both turns are free and the queue is
\*   empty."
NoHandleAfterClose ==
    SealOn /\ ShellDone => (Free("rbm") /\ Free("tem") /\ waitq = <<>>)
=============================================================================
