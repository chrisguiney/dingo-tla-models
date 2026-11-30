----------------------------- MODULE ApplyLoop -----------------------------
(***************************************************************************)
(* Dingo's block-apply loop: the chain reader goroutine and its decode     *)
(* stage, the apply goroutine that cuts read results into chunks, the      *)
(* per-chunk lock sequence, the epoch rollover step, the restart after a   *)
(* failed chunk, a peer rollback racing all of it, and Close. Mode =       *)
(* "current" is the code at 9c3aae104; Mode = "target" is the refactor     *)
(* plan's apply.Loop (one owner, one context, one join point; the same     *)
(* per-chunk sequence). The write path inside a chunk is LedgerWrite's,    *)
(* the rollover's inside is BoundaryOrder's and BoundaryCommit's.          *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/state.go unless named):                   *)
(*   [A1] Start 3290-3316: blockPipeline.Start, `go                        *)
(*        drainBlockPipelineErrors` (3302; 7281, exits when the pipeline's *)
(*        Errors channel closes), then processBlocksWG.Go(                 *)
(*        ledgerProcessBlocks(processCtx)), processCtx its own child.      *)
(*   [A2] ledgerProcessBlocksWithAttempt 8014-8180: the restart loop. An   *)
(*        attempt that returns an error (not halt) backs off and starts a  *)
(*        new attempt; nil or a cancelled ctx ends the goroutine.          *)
(*   [A3] runLedgerReadChainAttempt 7806-7821: attemptCtx, an unbuffered   *)
(*        result channel, `go readChain`; processBlocksFromSource; then    *)
(*        cancel and wait for the reader (readChainDone).                  *)
(*   [A4] ledgerReadChain 6658-6895: snapshot currentTip under ls.RLock;   *)
(*        FromPointContext; a missing start point runs                     *)
(*        reconcilePrimaryChainTipWithLedgerTip (gather write lock, then   *)
(*        transactionEventMutex, 12842) and retries.                       *)
(*   [A5] ledgerReadChainIterator 6908-7171: per pass, gather up to        *)
(*        batchSize (50) blocks. The gather read lock is taken before a    *)
(*        non-blocking iter.Next (7021) and, on the blocking path (pass    *)
(*        starts at the chain tip with an empty batch), only AFTER the     *)
(*        blocking Next returns (7141). Held through decode, released      *)
(*        after it (7166). A rollback marker trims the batch at its point  *)
(*        or drops it and sends the rollback (7183-7200). Each result is sent on    *)
(*        the unbuffered channel and the reader waits for result.done.     *)
(*   [A6] decodeReadChainBatchWithError 7401-7690: `go` submit goroutine   *)
(*        (Submit with a ctx detached from the attempt's), drain Results   *)
(*        with no ctx case (only submitDone, a drain timeout after a       *)
(*        submit error, Results); deferred cancelSubmit + <-submitExited.  *)
(*        A stopped pipeline closes Results: the decode returns an error.  *)
(*   [A7] processBlocksFromSource 8458-10175: receive (9168-9240) or use   *)
(*        cachedNextBatch; per chunk of at most batchSize blocks (9285;    *)
(*        Leios announcement and endorser readiness may end it earlier,    *)
(*        9290, 9319): capture the snapshot under ls.RLock                 *)
(*        (captureBlockApplyStateSnapshot 645-662), then                   *)
(*        submitBlockApplyDBTxn (729-767): transactionEventMutex; in-      *)
(*        memory tip == snapshot tip and candidate block on the chain,     *)
(*        else errStaleChainIterator; the worker's Txn.Do checks the ctx   *)
(*        once (database/txn.go 1187-1199), re-checks the durable tip,     *)
(*        runs the body: per-chunk goroutines (replay header jobs 9527,    *)
(*        UTxO prefetch 9581, signature preverify 9587), each stopped by a *)
(*        defer before the body returns; blocks in order with the parent   *)
(*        check (ledgerProcessBlock 10233); the first block at or past the *)
(*        snapshot epoch's end (9602) or needing a mid-epoch era switch    *)
(*        (9656-9679) ends the chunk and becomes cachedNextBatch; commit;  *)
(*        AfterCommit events (LedgerWrite) under the mutex.                *)
(*   [A8] 10050-10122: after the mutex is released: ls.Lock, currentTip =  *)
(*        pendingTip, publishSnapshotsLocked, unlock, publishTipEvent.     *)
(*        Only when the chunk applied a block.                             *)
(*   [A9] 8548-9164: the rollover (BoundaryCommit): snapshot, a            *)
(*        transaction on the pool with no mutex and no tip check, publish  *)
(*        epoch/era/pparams under ls.Lock (currentTip untouched).          *)
(*   [A10] 9227-9240 a rollback result: processChainIteratorRollback       *)
(*        (5840-5905) under transactionEventMutex: roll the durable ledger *)
(*        back, re-read epochs from the database, publish.                 *)
(*   [A11] 9981-10046: a failed chunk: recovery (rollback runner, not      *)
(*        modelled), else completeReadResult and return an error: the      *)
(*        attempt restarts and its reader starts from currentTip [A4].     *)
(*   [A12] Close 3573-3741: publishCancel; start blockPipeline.Stop in a   *)
(*        goroutine that also waits for the error drain;                   *)
(*        processBlocksCancel; wait processBlocksWG (bounded by            *)
(*        CloseProcessBlocksDrainTimeout); wait the pipeline stop          *)
(*        (bounded); later the database worker pool shuts down.            *)
(*   [A13] peer rollback rollbackChainAndStateDeferredDepthIf 5585-5703:   *)
(*        gather write lock for the whole call; transactionEventMutex      *)
(*        around the chain truncation and its undo events; then the ledger *)
(*        truncation transaction and the publish outside the mutex         *)
(*        (4942, 5158-5215), epochs re-read from the database.             *)
(*                                                                         *)
(* Plan (target): ~/Design.md apply.Loop; ~/Code rules.md "Goroutines"     *)
(* (Start/Close, one context, one wait group bounded by Close's ctx),      *)
(* "Indentation and method size" (per-chunk type, modes chosen once);      *)
(* ~/Write path.md (same per-chunk lock sequence; tip.Store.Publish the    *)
(* only publisher); ~/Migration.md phase 9.                                *)
(*                                                                         *)
(* Abstracted: a block is an id with a height and a parent; its epoch is   *)
(* its height's; the era switch cut is the epoch cut; the Leios cuts and   *)
(* readiness waits, the ingest gate, the coalescing waits and the empty    *)
(* result the reader sends each time it reaches the tip are left out (no   *)
(* ledger effect); decode errors and recovery are folded into Faults (a    *)
(* chunk or rollover that fails transiently); the publication fence is     *)
(* LedgerLeaf's; ls.RWMutex sections are single steps; one peer rollback.  *)
(* No reference implementation rule covers Dingo's loop; the properties    *)
(* are UNSOURCED against cardano-node and stated from the code's comments  *)
(* and the plan. Chain order and once-per-extension follow BBODY/LEDGERS   *)
(* applying each block once to the state its predecessor produced.         *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,      \* "current" or "target"
    Mut,       \* target mutations, one per *Bug.cfg
    EL,        \* blocks per epoch
    MaxH,      \* longest chain
    MaxIds,    \* block ids in all (a rollback's replacement blocks are new)
    ChunkMax,  \* blocks per chunk (batchSize)
    BatchMax,  \* blocks per reader pass (batchSize)
    Peer,      \* TRUE: one peer rollback may run
    Faults,    \* transient chunk or rollover failures allowed
    CloseOn,   \* TRUE: Close runs
    Timeouts   \* TRUE: Close's waits may give up at their deadline

ASSUME Mode \in {"current", "target"}
ASSUME Mut \subseteq {"CutBySize", "ResumeStale", "NoSubmitJoin",
                      "StopAfterWait", "PubBeforeCommit"}
ASSUME Mode = "current" => Mut = {}
ASSUME EL \in Nat \ {0} /\ MaxH \in Nat /\ MaxIds \in Nat
ASSUME ChunkMax \in Nat \ {0} /\ BatchMax \in Nat \ {0}
ASSUME Peer \in BOOLEAN /\ CloseOn \in BOOLEAN /\ Timeouts \in BOOLEAN
ASSUME Faults \in Nat

\* In English: "Block ids; 0 stands for genesis (no block)."
\* Literally: "1 .. MaxIds."
Ids == 1 .. MaxIds

VARIABLES
    chain,  \* the primary chain: a sequence of block ids
    par,    \* id -> parent id (0 = genesis)
    ht,     \* id -> height
    nid,    \* next fresh id
    dur,    \* durable ledger: the applied blocks in order
    rows,   \* durable: epochs whose boundary rows are committed
    ptip,   \* in-memory and published tip (currentTip; LedgerWrite shows
            \* the field and the snapshot agree with ls free)
    pep,    \* in-memory and published epoch (currentEpoch)
    cnt,    \* id -> Apply events minus Undo events on the ledger.tx lane
    a,      \* the apply goroutine
    r,      \* the reader goroutine of the current attempt
    sub,    \* the decode submit goroutine: none, run, or done (returned)
    ed,     \* the pipeline error-drain goroutine is alive
    pipe,   \* the decode pipeline: run, stopping, stopped
    pcg,    \* per-chunk goroutines (prefetch, preverify, replay) alive
    tem,    \* transactionEventMutex holder: none, apply, peer, reader
    gw,     \* blockPipelineGatherMutex write lock held (by the peer)
    pr,     \* the peer rollback goroutine
    cl,     \* the Close caller
    rdone,  \* result.done of the result the reader waits on is closed
    flt,    \* faults used
    db,     \* the database worker pool accepts work
    gh      \* ghosts: applied-ever set, commit-time violations, restarts

vars == <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub, ed,
          pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

-----------------------------------------------------------------------------
(* Helpers.                                                                *)

\* In English: "The larger of two numbers."
\* Literally: "x if x >= y, else y."
Max2(x, y) == IF x >= y THEN x ELSE y

\* In English: "The smaller of two numbers."
\* Literally: "x if x <= y, else y."
Min2(x, y) == IF x <= y THEN x ELSE y

\* In English: "The largest number in a non-empty set."
\* Literally: "the n in S with no larger element of S."
Max(S) == CHOOSE n \in S : \A m \in S : m <= n

\* In English: "The last id of a sequence, or 0 (genesis) for the empty one."
\* Literally: "0 if s is empty, else s[Len(s)]."
Last(s) == IF s = <<>> THEN 0 ELSE s[Len(s)]

\* In English: "The ids in a sequence."
\* Literally: "the set of s[i] for i in the domain of s."
Range(s) == {s[i] : i \in DOMAIN s}

\* In English: "s is a prefix of t."
\* Literally: "Len(s) <= Len(t) and the first Len(s) elements of t are s."
IsPrefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s

\* In English: "The length of the longest common prefix of s and t."
\* Literally: "the k up to the shorter length whose prefixes agree and that
\*   is either that length or followed by differing elements."
LCP(s, t) ==
    CHOOSE k \in 0 .. Min2(Len(s), Len(t)) :
      /\ SubSeq(s, 1, k) = SubSeq(t, 1, k)
      /\ (k = Min2(Len(s), Len(t)) \/ s[k + 1] # t[k + 1])

\* In English: "The epoch of a height (height 0, genesis, is in epoch 0)."
\* Literally: "0 for h = 0, else (h - 1) div EL."
EpH(h) == IF h = 0 THEN 0 ELSE (h - 1) \div EL

\* In English: "The epoch of a block."
\* Literally: "EpH of its height."
Ep(id) == EpH(ht[id])

\* In English: "The block is on the primary chain."
\* Literally: "some position of chain holds id."
OnChain(id) == \E i \in DOMAIN chain : chain[i] = id

\* In English: "Boundary rows that survive a truncation to height h: those of
\*   epochs that started at or before h (a boundary is stamped with its
\*   boundary block's slot, database/truncate.go 126)."
\* Literally: "the e in rows with e <= EpH(h)."
RowsAt(h) == {e \in rows : e <= EpH(h)}

\* In English: "The lane after undoing the given blocks."
\* Literally: "cnt with 1 subtracted for each id in S."
Undo(S) == [i \in Ids |-> IF i \in S THEN cnt[i] - 1 ELSE cnt[i]]

\* In English: "Results the reader sends: a batch of blocks, a rollback to a
\*   height, or an error."
\* Literally: "records with k blocks/rollback/err."
NoMsg == [k |-> "none", b |-> <<>>, p |-> 0]

-----------------------------------------------------------------------------
(* The chunk cut [A7]. The body applies blocks in order and stops at the   *)
(* first block past the snapshot epoch, which it examines and leaves for   *)
(* the rollover. "CutBySize" is the mutation that cuts by size only.       *)

\* In English: "How many blocks a chunk may look at."
\* Literally: "the smaller of ChunkMax and the result's length."
Lim(res) == Min2(ChunkMax, Len(res))

\* In English: "Some block the chunk looks at is past the snapshot epoch."
\* Literally: "some k up to Lim with Ep(res[k]) > e."
HasCut(res, e) == \E k \in 1 .. Lim(res) : Ep(res[k]) > e

\* In English: "How many blocks the chunk applies."
\* Literally: "under CutBySize, Lim; else one less than the first k past e,
\*   or Lim when there is none."
ChunkN(res, e) ==
    IF "CutBySize" \in Mut \/ ~HasCut(res, e) THEN Lim(res)
    ELSE (CHOOSE k \in 1 .. Lim(res) :
            Ep(res[k]) > e /\ \A j \in 1 .. k - 1 : Ep(res[j]) <= e) - 1

\* In English: "The chunk ends at an epoch boundary: the rollover follows."
\* Literally: "not CutBySize and HasCut."
Rolls(res, e) == "CutBySize" \notin Mut /\ HasCut(res, e)

\* In English: "The last block the chunk examines (blockApplyCandidatePoint):
\*   the boundary block when it rolls, else its last applied block."
\* Literally: "res[n + 1] if it rolls, else res[n]."
Cand(res, e) ==
    IF Rolls(res, e) THEN res[ChunkN(res, e) + 1] ELSE res[ChunkN(res, e)]

-----------------------------------------------------------------------------

\* In English: "The attempt's context is cancelled: by the apply goroutine
\*   after a failure, or by Close."
\* Literally: "a.actx or cl.cancel."
Cancelled == a.actx \/ cl.cancel

\* In English: "The chain may still grow."
\* Literally: "Len(chain) < MaxH and a fresh id is left."
CanGrow == Len(chain) < MaxH /\ nid <= MaxIds

\* In English: "The reader may take the gather read lock now: no writer holds
\*   it and none waits (Go's RWMutex makes new readers wait behind a pending
\*   writer)."
\* Literally: "gw is FALSE and the peer is not at p_gw."
CanRLock == ~gw /\ pr.pc # "p_gw"

\* In English: "A fresh reader pass state."
\* Literally: "empty batch, no lock, no locked blocks, no rollback."
Pass(pc, it) == [pc |-> pc, it |-> it, rb |-> <<>>, rbl |-> {}, lk |-> FALSE,
                 rbk |-> -1, out |-> NoMsg]

\* In English: "Empty chain and ledger at genesis; the apply goroutine about to start its first attempt; pipeline and error drain running."
\* Literally: "each variable at its initial value."
Init ==
    /\ chain = <<>>
    /\ par = [i \in Ids |-> 0]
    /\ ht = [i \in Ids |-> 0]
    /\ nid = 1
    /\ dur = <<>>
    /\ rows = {0}
    /\ ptip = <<>>
    /\ pep = 0
    /\ cnt = [i \in Ids |-> 0]
    /\ a = [pc |-> "a_start", res |-> <<>>, st |-> <<>>, se |-> 0, n |-> 0,
            roll |-> FALSE, cand |-> 0, tgt |-> 0, actx |-> FALSE, rbp |-> 0]
    /\ r = Pass("r_none", <<>>)
    /\ sub = "none"
    /\ ed = TRUE
    /\ pipe = "run"
    /\ pcg = FALSE
    /\ tem = "none"
    /\ gw = FALSE
    /\ pr = [pc |-> IF Peer THEN "p_idle" ELSE "p_done", h |-> 0, und |-> {}]
    /\ cl = [pc |-> IF CloseOn THEN "c_idle" ELSE "c_off", cancel |-> FALSE]
    /\ rdone = FALSE
    /\ flt = 0
    /\ db = TRUE
    /\ gh = [ever |-> {}, bad |-> {}, last |-> <<>>, timedOut |-> FALSE]

-----------------------------------------------------------------------------
(* The network: blocks reach the primary chain.                            *)

\* In English: "A new block extends the chain."
\* Literally: "a fresh id with the chain's last block as parent and the next
\*   height is appended."
NetGrow ==
    /\ CanGrow
    /\ chain' = Append(chain, nid)
    /\ par' = [par EXCEPT ![nid] = Last(chain)]
    /\ ht' = [ht EXCEPT ![nid] = Len(chain) + 1]
    /\ nid' = nid + 1
    /\ UNCHANGED <<dur, rows, ptip, pep, cnt, a, r, sub, ed, pipe, pcg, tem,
                   gw, pr, cl, rdone, flt, db, gh>>

-----------------------------------------------------------------------------
(* The apply goroutine [A2] [A3] [A7]-[A11].                               *)

\* In English: "Start an attempt: a fresh attempt context and its reader
\*   goroutine; with the loop's context already cancelled, exit."
\* Literally: "pc a_start: if cl.cancel then a_done, else a_recv with a
\*   reader at r_start."
AStart ==
    /\ a.pc = "a_start"
    /\ IF cl.cancel
       THEN /\ a' = [a EXCEPT !.pc = "a_done"]
            /\ UNCHANGED <<r, rdone>>
       ELSE /\ a' = [a EXCEPT !.pc = "a_recv", !.actx = FALSE, !.res = <<>>]
            /\ r' = Pass("r_start", <<>>)
            /\ rdone' = FALSE
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, flt, db, gh>>

\* In English: "Take the next work: the cached remainder of the last result
\*   (cachedNextBatch), or the reader's next result from the unbuffered
\*   channel, or stop on a cancelled context."
\* Literally: "pc a_recv: res non-empty -> a_snap; else rendezvous with a
\*   reader at r_send (blocks -> a_snap, rollback -> a_irb, error ->
\*   a_fail); or Cancelled -> a_stop."
ARecv ==
    /\ a.pc = "a_recv"
    /\ \/ /\ a.res # <<>>
          /\ a' = [a EXCEPT !.pc = "a_snap"]
          /\ UNCHANGED r
       \/ /\ a.res = <<>>
          /\ r.pc = "r_send"
          /\ r' = [r EXCEPT !.pc = "r_wait"]
          /\ a' = CASE r.out.k = "blocks" ->
                         [a EXCEPT !.pc = "a_snap", !.res = r.out.b]
                    [] r.out.k = "rollback" ->
                         [a EXCEPT !.pc = "a_irb", !.rbp = r.out.p]
                    [] OTHER -> [a EXCEPT !.pc = "a_fail"]
       \/ /\ a.res = <<>>
          /\ Cancelled
          /\ a' = [a EXCEPT !.pc = "a_stop"]
          /\ UNCHANGED r
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A10] A rollback result: under transactionEventMutex roll the
\*   durable ledger back to the point, undo the removed blocks, re-read the
\*   epochs and publish; then signal the reader."
\* Literally: "pc a_irb, tem free: dur cut to rbp, Undo the rest, rows cut,
\*   ptip = dur', pep = Max(rows'), rdone, back to a_recv."
AIterRollback ==
    /\ a.pc = "a_irb"
    /\ tem = "none"
    /\ LET p == Min2(a.rbp, Len(dur))
           nd == SubSeq(dur, 1, p)
           nr == RowsAt(p)
       IN /\ dur' = nd
          /\ cnt' = Undo(Range(SubSeq(dur, p + 1, Len(dur))))
          /\ rows' = nr
          /\ ptip' = nd
          /\ pep' = Max(nr)
    /\ rdone' = TRUE
    /\ a' = [a EXCEPT !.pc = "a_recv"]
    /\ UNCHANGED <<chain, par, ht, nid, r, sub, ed, pipe, pcg, tem, gw, pr, cl,
                   flt, db, gh>>

\* In English: "[A7] Capture the snapshot (tip, epoch) and cut the chunk."
\* Literally: "pc a_snap -> a_lock with st = ptip, se = pep, n, roll, cand."
ASnap ==
    /\ a.pc = "a_snap"
    /\ a' = [a EXCEPT !.pc = "a_lock", !.st = ptip, !.se = pep,
                      !.n = ChunkN(a.res, pep), !.roll = Rolls(a.res, pep),
                      !.cand = Cand(a.res, pep)]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A7] Take transactionEventMutex."
\* Literally: "pc a_lock, tem free -> tem apply, a_check."
ALock ==
    /\ a.pc = "a_lock"
    /\ tem = "none"
    /\ tem' = "apply"
    /\ a' = [a EXCEPT !.pc = "a_check"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "The chunk passes every check before its body applies a
\*   block: in-memory tip and candidate block, pool open, context, durable
\*   tip, parent of the first block. ResumeStale drops the tip and parent
\*   checks."
\* Literally: "the conjunction of those conditions, the tip ones TRUE under
\*   ResumeStale."
ChunkOK ==
    /\ "ResumeStale" \in Mut \/ (ptip = a.st /\ OnChain(a.cand))
    /\ db
    /\ ~Cancelled
    /\ "ResumeStale" \in Mut \/ dur = a.st
    /\ "ResumeStale" \in Mut \/ a.n = 0 \/ par[a.res[1]] = Last(a.st)

\* In English: "[A7] The checks under the mutex and in the worker; on
\*   success the body starts its per-chunk goroutines; on failure (or a
\*   transient fault) the mutex is released and the attempt fails [A11]."
\* Literally: "pc a_check: ChunkOK and no fault taken -> a_body, pcg; else
\*   tem free, a_fail (a fault counts in flt)."
ACheck ==
    /\ a.pc = "a_check"
    /\ \/ /\ ChunkOK
          /\ a' = [a EXCEPT !.pc = "a_body"]
          /\ pcg' = TRUE
          /\ ptip' = IF "PubBeforeCommit" \in Mut /\ a.n > 0
                     THEN a.st \o SubSeq(a.res, 1, a.n) ELSE ptip
          /\ UNCHANGED <<tem, flt>>
       \/ /\ ~ChunkOK
          /\ a' = [a EXCEPT !.pc = "a_fail"]
          /\ tem' = "none"
          /\ UNCHANGED <<pcg, ptip, flt>>
       \/ /\ ChunkOK
          /\ flt < Faults
          /\ flt' = flt + 1
          /\ a' = [a EXCEPT !.pc = "a_fail"]
          /\ tem' = "none"
          /\ UNCHANGED <<pcg, ptip>>
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, pep, cnt, r, sub, ed, pipe,
                   gw, pr, cl, rdone, db, gh>>

\* In English: "[A7] The deferred stops join the per-chunk goroutines before
\*   the body returns, so before the commit."
\* Literally: "pc a_body -> a_commit, pcg FALSE."
ABody ==
    /\ a.pc = "a_body"
    /\ pcg' = FALSE
    /\ a' = [a EXCEPT !.pc = "a_commit"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "Violations a chunk commit records: a block not on the chain,
\*   a chunk over size or with a block past its snapshot epoch (the cut), a
\*   chunk spanning epochs, a block applied outside the epoch of the newest
\*   durable boundary, a commit after Close returned, live per-chunk
\*   goroutines."
\* Literally: "the set of tags whose condition holds for blocks B."
CommitBad(B) ==
    {t \in {"offchain", "cut", "span", "epoch", "afterclose", "pcg"} :
       \/ t = "offchain" /\ \E i \in DOMAIN B : ~OnChain(B[i])
       \/ t = "cut" /\ (Len(B) > ChunkMax \/ \E i \in DOMAIN B : Ep(B[i]) > a.se)
       \/ t = "span" /\ (Len(B) > ChunkMax
                         \/ \E i, j \in DOMAIN B : Ep(B[i]) # Ep(B[j]))
       \/ t = "epoch" /\ \E i \in DOMAIN B : Ep(B[i]) # Max(rows)
       \/ t = "afterclose" /\ cl.pc = "c_done"
       \/ t = "pcg" /\ pcg}

\* In English: "[A7] Commit the chunk; its Apply events are enqueued in the
\*   AfterCommit callbacks, still under the mutex."
\* Literally: "pc a_commit: dur extended by the n blocks, cnt + 1 each, ever
\*   and bad updated, a_unlock."
ACommit ==
    /\ a.pc = "a_commit"
    /\ LET B == SubSeq(a.res, 1, a.n)
       IN /\ dur' = dur \o B
          /\ cnt' = [i \in Ids |-> IF i \in Range(B) THEN cnt[i] + 1
                                   ELSE cnt[i]]
          /\ gh' = [gh EXCEPT !.ever = @ \cup Range(B),
                              !.bad = @ \cup CommitBad(B)]
    /\ a' = [a EXCEPT !.pc = "a_unlock"]
    /\ UNCHANGED <<chain, par, ht, nid, rows, ptip, pep, r, sub, ed, pipe, pcg,
                   tem, gw, pr, cl, rdone, flt, db>>

\* In English: "[A7] The worker returns; the mutex is released."
\* Literally: "pc a_unlock -> a_pub (applied a block) or a_next; tem free."
AUnlock ==
    /\ a.pc = "a_unlock"
    /\ tem' = "none"
    /\ a' = [a EXCEPT !.pc = IF a.n > 0 THEN "a_pub" ELSE "a_next"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A8] Publish the chunk's tip (snapshot tip plus the applied
\*   blocks, not re-read from the database) and send the tip event. Target:
\*   tip.Store.Publish at the same point."
\* Literally: "pc a_pub -> a_next, ptip = st o applied (already done under
\*   PubBeforeCommit)."
APub ==
    /\ a.pc = "a_pub"
    /\ ptip' = IF "PubBeforeCommit" \in Mut THEN ptip
               ELSE a.st \o SubSeq(a.res, 1, a.n)
    /\ a' = [a EXCEPT !.pc = "a_next"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, pep, cnt, r, sub, ed, pipe,
                   pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A7] Drop the applied blocks from the result. A rolling chunk
\*   goes to the rollover with the boundary block first in the remainder;
\*   otherwise the next chunk, or, with the result used up, signal the
\*   reader."
\* Literally: "pc a_next: res without n blocks; roll -> a_rsnap; empty ->
\*   rdone, a_recv; else a_snap."
ANext ==
    /\ a.pc = "a_next"
    /\ LET rest == SubSeq(a.res, a.n + 1, Len(a.res))
       IN /\ a' = [a EXCEPT !.res = rest,
                            !.pc = IF a.roll THEN "a_rsnap"
                                   ELSE IF rest = <<>> THEN "a_recv"
                                   ELSE "a_snap"]
          /\ rdone' = IF ~a.roll /\ rest = <<>> THEN TRUE ELSE rdone
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, flt, db, gh>>

\* In English: "[A9] The rollover's snapshot; its target epoch is the
\*   boundary block's."
\* Literally: "pc a_rsnap -> a_rtxn with tgt = Ep(res[1])."
ARSnap ==
    /\ a.pc = "a_rsnap"
    /\ a' = [a EXCEPT !.pc = "a_rtxn", !.tgt = Ep(a.res[1])]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A9] The rollover transaction: no mutex, no tip check; it
\*   commits the boundary rows, or fails (closed pool, cancelled context,
\*   transient fault) and the attempt restarts."
\* Literally: "pc a_rtxn: ok -> rows + tgt, a_rpub; else a_fail."
ARTxn ==
    /\ a.pc = "a_rtxn"
    /\ \/ /\ db /\ ~Cancelled
          /\ rows' = rows \cup {a.tgt}
          /\ a' = [a EXCEPT !.pc = "a_rpub"]
          /\ gh' = [gh EXCEPT !.bad = @ \cup
                      (IF cl.pc = "c_done" THEN {"afterclose"} ELSE {})]
          /\ UNCHANGED flt
       \/ /\ ~db \/ Cancelled
          /\ a' = [a EXCEPT !.pc = "a_fail"]
          /\ UNCHANGED <<rows, gh, flt>>
       \/ /\ db /\ ~Cancelled /\ flt < Faults
          /\ flt' = flt + 1
          /\ a' = [a EXCEPT !.pc = "a_fail"]
          /\ UNCHANGED <<rows, gh>>
    /\ UNCHANGED <<chain, par, ht, nid, dur, ptip, pep, cnt, r, sub, ed, pipe,
                   pcg, tem, gw, pr, cl, rdone, db>>

\* In English: "[A9] Publish the new epoch (the tip is untouched), then go on
\*   with the boundary block."
\* Literally: "pc a_rpub -> a_snap, pep = tgt."
ARPub ==
    /\ a.pc = "a_rpub"
    /\ pep' = a.tgt
    /\ a' = [a EXCEPT !.pc = "a_snap"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, cnt, r, sub, ed, pipe,
                   pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A11] A failed chunk or rollover: completeReadResult, return
\*   the error; runLedgerReadChainAttempt cancels the attempt."
\* Literally: "pc a_fail -> a_join, actx, rdone."
AFail ==
    /\ a.pc = "a_fail"
    /\ a' = [a EXCEPT !.pc = "a_join", !.actx = TRUE]
    /\ rdone' = TRUE
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, flt, db, gh>>

\* In English: "The receive saw a cancelled context: return it."
\* Literally: "pc a_stop -> a_join, actx."
AStop ==
    /\ a.pc = "a_stop"
    /\ a' = [a EXCEPT !.pc = "a_join", !.actx = TRUE]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A3] Wait for the reader to exit, then [A2] stop for good if
\*   the loop's context is cancelled, else start the next attempt."
\* Literally: "pc a_join, reader at r_exit -> a_done or a_start."
AJoin ==
    /\ a.pc = "a_join"
    /\ r.pc = "r_exit"
    /\ a' = [a EXCEPT !.pc = IF cl.cancel THEN "a_done" ELSE "a_start"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, r, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "A step of the apply goroutine."
\* Literally: "the disjunction of its actions."
Apply == AStart \/ ARecv \/ AIterRollback \/ ASnap \/ ALock \/ ACheck
         \/ ABody \/ ACommit \/ AUnlock \/ APub \/ ANext \/ ARSnap \/ ARTxn
         \/ ARPub \/ AFail \/ AStop \/ AJoin

-----------------------------------------------------------------------------
(* The reader goroutine [A4]-[A6].                                         *)

\* In English: "[A4] Start from the published tip (ResumeStale: from where
\*   the previous attempt started); if that point is not on the chain,
\*   reconcile first: gather write lock and transactionEventMutex, roll the
\*   durable ledger back to its common prefix with the chain, re-read the
\*   epochs, publish, retry."
\* Literally: "pc r_start: Cancelled -> r_exit; start on the chain ->
\*   r_gather from it; else (locks free) dur cut to its LCP with chain."
RStart ==
    /\ r.pc = "r_start"
    /\ LET start == IF "ResumeStale" \in Mut THEN gh.last ELSE ptip
       IN \/ /\ Cancelled
             /\ r' = [r EXCEPT !.pc = "r_exit"]
             /\ UNCHANGED <<dur, rows, ptip, pep, cnt, gh>>
          \/ /\ ~Cancelled
             /\ IsPrefix(start, chain)
             /\ r' = Pass("r_gather", start)
             /\ gh' = [gh EXCEPT !.last = ptip]
             /\ UNCHANGED <<dur, rows, ptip, pep, cnt>>
          \/ /\ ~Cancelled
             /\ ~IsPrefix(start, chain)
             /\ ~gw /\ tem = "none"
             /\ LET p == LCP(dur, chain)
                    nd == SubSeq(dur, 1, p)
                    nr == RowsAt(p)
                IN /\ dur' = nd
                   /\ cnt' = Undo(Range(SubSeq(dur, p + 1, Len(dur))))
                   /\ rows' = nr
                   /\ ptip' = nd
                   /\ pep' = Max(nr)
             /\ UNCHANGED <<r, gh>>
    /\ UNCHANGED <<chain, par, ht, nid, a, sub, ed, pipe, pcg, tem, gw, pr, cl,
                   rdone, flt, db>>

\* In English: "[A5] One non-blocking iter.Next under the gather read lock
\*   (taken first if not held): the next block joins the batch (a full batch
\*   goes to decode); at the tip a non-empty batch goes to decode and an
\*   empty one releases the lock for a blocking Next; an iterator whose
\*   position left the chain returns a rollback marker, which trims the
\*   batch at its point or drops it and sends the rollback."
\* Literally: "pc r_gather: Cancelled -> r_exit; else the case on it vs
\*   chain."
RGather ==
    /\ r.pc = "r_gather"
    /\ \/ /\ Cancelled
          /\ r' = [r EXCEPT !.pc = "r_exit", !.lk = FALSE]
       \/ /\ ~Cancelled
          /\ r.lk \/ CanRLock
          /\ IsPrefix(r.it, chain)
          /\ Len(chain) > Len(r.it)
          /\ LET b == chain[Len(r.it) + 1]
                 nb == Append(r.rb, b)
             IN r' = [r EXCEPT !.lk = TRUE, !.it = Append(r.it, b), !.rb = nb,
                               !.rbl = @ \cup {b},
                               !.pc = IF Len(nb) = BatchMax THEN "r_dec"
                                      ELSE "r_gather"]
       \/ /\ ~Cancelled
          /\ r.lk \/ CanRLock
          /\ IsPrefix(r.it, chain)
          /\ Len(chain) = Len(r.it)
          /\ r' = IF r.rb # <<>> THEN [r EXCEPT !.lk = TRUE, !.pc = "r_dec"]
                  ELSE [r EXCEPT !.lk = FALSE, !.pc = "r_block"]
       \/ /\ ~Cancelled
          /\ r.lk \/ CanRLock
          /\ ~IsPrefix(r.it, chain)
          /\ LET p == LCP(r.it, chain)
                 base == Len(r.it) - Len(r.rb)
             IN r' = IF p > base
                     THEN [r EXCEPT !.lk = TRUE, !.it = SubSeq(r.it, 1, p),
                                    !.rb = SubSeq(r.rb, 1, p - base),
                                    !.rbl = @ \cap
                                      Range(SubSeq(r.rb, 1, p - base)),
                                    !.pc = "r_dec"]
                     ELSE [r EXCEPT !.lk = TRUE, !.it = SubSeq(r.it, 1, p),
                                    !.rb = <<>>, !.rbk = p, !.pc = "r_dec"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A5] The blocking Next, with no lock: it returns when the
\*   chain grows (one block) or the position left it (a rollback marker);
\*   the gather lock is taken only afterwards."
\* Literally: "pc r_block: Cancelled -> r_exit; a new block -> rb = <<b>>,
\*   r_lock; position off the chain -> rbk, r_lock."
RBlock ==
    /\ r.pc = "r_block"
    /\ \/ /\ Cancelled
          /\ r' = [r EXCEPT !.pc = "r_exit"]
       \/ /\ ~Cancelled
          /\ IsPrefix(r.it, chain)
          /\ Len(chain) > Len(r.it)
          /\ LET b == chain[Len(r.it) + 1]
             IN r' = [r EXCEPT !.it = Append(r.it, b), !.rb = <<b>>,
                               !.pc = "r_lock"]
       \/ /\ ~Cancelled
          /\ ~IsPrefix(r.it, chain)
          /\ LET p == LCP(r.it, chain)
             IN r' = [r EXCEPT !.it = SubSeq(r.it, 1, p), !.rbk = p,
                               !.pc = "r_lock"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A5] Take the gather read lock after the blocking Next
\*   returned (a blocking acquisition that ignores the context), then go on
\*   gathering, or decode at once for a rollback marker."
\* Literally: "pc r_lock, CanRLock -> lk, r_dec if rbk set else r_gather."
RLockAfter ==
    /\ r.pc = "r_lock"
    /\ CanRLock
    /\ r' = [r EXCEPT !.lk = TRUE,
                      !.pc = IF r.rbk >= 0 THEN "r_dec" ELSE "r_gather"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A6] Decode the batch: start the submit goroutine; an empty
\*   batch (a rollback marker only) skips decode and releases the lock."
\* Literally: "pc r_dec: rb empty -> r_send with the rollback, lk FALSE;
\*   else sub run, r_drain."
RDec ==
    /\ r.pc = "r_dec"
    /\ IF r.rb = <<>>
       THEN /\ r' = [r EXCEPT !.lk = FALSE, !.pc = "r_send",
                              !.out = [k |-> "rollback", b |-> <<>>,
                                       p |-> r.rbk]]
            /\ UNCHANGED sub
       ELSE /\ sub' = "run"
            /\ r' = [r EXCEPT !.pc = "r_drain"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, ed, pipe,
                   pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A6] The submit goroutine submits the batch; on a stopped
\*   pipeline Submit fails. Either way it then returns."
\* Literally: "sub run -> done."
SubStep ==
    /\ sub = "run"
    /\ sub' = "done"
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A6] Drain the results (no context case): a running pipeline
\*   delivers them once the batch is submitted; a stopped one has closed
\*   Results and the decode fails. The deferred join waits for the submit
\*   goroutine (NoSubmitJoin: the error path does not, and the goroutine is
\*   outside the loop's wait group). Then release the
\*   gather lock; a rollback marker cached behind a trimmed batch is not
\*   sent."
\* Literally: "pc r_drain: (pipe run, sub done) -> blocks; (pipe stopped,
\*   sub done or NoSubmitJoin) -> err; sub none when joined; lk FALSE,
\*   r_send."
RDrain ==
    /\ r.pc = "r_drain"
    /\ \/ /\ pipe = "run" /\ sub = "done"
          /\ sub' = "none"
          /\ r' = [r EXCEPT !.lk = FALSE, !.pc = "r_send",
                            !.out = [k |-> "blocks", b |-> r.rb, p |-> 0]]
       \/ /\ pipe = "stopped"
          /\ sub = "done" \/ "NoSubmitJoin" \in Mut
          /\ sub' = IF sub = "done" THEN "none" ELSE sub
          /\ r' = [r EXCEPT !.lk = FALSE, !.pc = "r_send",
                            !.out = [k |-> "err", b |-> <<>>, p |-> 0]]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, ed, pipe,
                   pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A5] The send selects on the context; the rendezvous itself
\*   is ARecv's."
\* Literally: "pc r_send, Cancelled -> r_exit."
RSendCancel ==
    /\ r.pc = "r_send"
    /\ Cancelled
    /\ r' = [r EXCEPT !.pc = "r_exit"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "[A5] Wait for result.done, or the context: then the next
\*   pass, or exit."
\* Literally: "pc r_wait: rdone -> fresh pass at r_gather, rdone FALSE;
\*   Cancelled -> r_exit."
RWait ==
    /\ r.pc = "r_wait"
    /\ \/ /\ rdone
          /\ r' = Pass("r_gather", r.it)
          /\ rdone' = FALSE
       \/ /\ Cancelled
          /\ r' = [r EXCEPT !.pc = "r_exit"]
          /\ UNCHANGED rdone
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, sub, ed,
                   pipe, pcg, tem, gw, pr, cl, flt, db, gh>>

\* In English: "A step of the reader goroutine."
\* Literally: "the disjunction of its actions."
Reader == RStart \/ RGather \/ RBlock \/ RLockAfter \/ RDec \/ RDrain
          \/ RSendCancel \/ RWait

-----------------------------------------------------------------------------
(* The peer rollback [A13], once, to a height below the chain tip.         *)

\* In English: "Choose a rollback point below the chain tip, or never roll
\*   back."
\* Literally: "pc p_idle: -> p_gw with h < Len(chain), or -> p_done."
PStart ==
    /\ pr.pc = "p_idle"
    /\ \/ \E h \in 0 .. Len(chain) - 1 : pr' = [pr EXCEPT !.pc = "p_gw", !.h = h]
       \/ pr' = [pr EXCEPT !.pc = "p_done"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pipe, pcg, tem, gw, cl, rdone, flt, db, gh>>

\* In English: "Take the gather write lock (no reader holds it)."
\* Literally: "pc p_gw, gw free, reader not holding -> gw, p_tem."
PGather ==
    /\ pr.pc = "p_gw"
    /\ ~gw /\ ~r.lk
    /\ gw' = TRUE
    /\ pr' = [pr EXCEPT !.pc = "p_tem"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pipe, pcg, tem, cl, rdone, flt, db, gh>>

\* In English: "Take transactionEventMutex."
\* Literally: "pc p_tem, tem free -> tem peer, p_trunc."
PTem ==
    /\ pr.pc = "p_tem"
    /\ tem = "none"
    /\ tem' = "peer"
    /\ pr' = [pr EXCEPT !.pc = "p_trunc"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pipe, pcg, gw, cl, rdone, flt, db, gh>>

\* In English: "Truncate the chain to the point; its preflight undoes the
\*   committed blocks above it; release the mutex."
\* Literally: "pc p_trunc: chain cut to h, Undo dur above h, und, tem free,
\*   p_ltrunc."
PTrunc ==
    /\ pr.pc = "p_trunc"
    /\ LET U == Range(SubSeq(dur, pr.h + 1, Len(dur)))
       IN /\ cnt' = Undo(U)
          /\ pr' = [pr EXCEPT !.pc = "p_ltrunc", !.und = U]
    /\ chain' = SubSeq(chain, 1, Min2(pr.h, Len(chain)))
    /\ tem' = "none"
    /\ UNCHANGED <<par, ht, nid, dur, rows, ptip, pep, a, r, sub, ed, pipe, pcg,
                   gw, cl, rdone, flt, db, gh>>

\* In English: "The ledger truncation transaction, outside the mutex: rows
\*   stamped after the point go, blocks above it go (any not undone by the
\*   preflight are undone now)."
\* Literally: "pc p_ltrunc: dur cut to h, rows cut, Undo the rest, p_pub."
PLTrunc ==
    /\ pr.pc = "p_ltrunc"
    /\ LET p == Min2(pr.h, Len(dur))
       IN /\ dur' = SubSeq(dur, 1, p)
          /\ cnt' = Undo(Range(SubSeq(dur, p + 1, Len(dur))) \ pr.und)
          /\ rows' = RowsAt(pr.h)
    /\ pr' = [pr EXCEPT !.pc = "p_pub"]
    /\ UNCHANGED <<chain, par, ht, nid, ptip, pep, a, r, sub, ed, pipe, pcg,
                   tem, gw, cl, rdone, flt, db, gh>>

\* In English: "Publish the truncated tip and the epochs re-read from the
\*   database; release the gather lock."
\* Literally: "pc p_pub: ptip = dur, pep = Max(rows), gw free, p_done."
PPub ==
    /\ pr.pc = "p_pub"
    /\ ptip' = dur
    /\ pep' = Max(rows)
    /\ gw' = FALSE
    /\ pr' = [pr EXCEPT !.pc = "p_done"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, cnt, a, r, sub, ed, pipe,
                   pcg, tem, cl, rdone, flt, db, gh>>

\* In English: "A step of the peer rollback."
\* Literally: "the disjunction of its actions."
PeerRB == PStart \/ PGather \/ PTem \/ PTrunc \/ PLTrunc \/ PPub

-----------------------------------------------------------------------------
(* The decode pipeline's own stop and the error drain [A1] [A12].          *)

\* In English: "Pipeline.Stop finishes: Results and Errors close."
\* Literally: "pipe stopping -> stopped."
PipeStop ==
    /\ pipe = "stopping"
    /\ pipe' = "stopped"
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

\* In English: "The error drain's range over Errors ends."
\* Literally: "ed and pipe stopped -> ed FALSE."
EDExit ==
    /\ ed /\ pipe = "stopped"
    /\ ed' = FALSE
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   pipe, pcg, tem, gw, pr, cl, rdone, flt, db, gh>>

-----------------------------------------------------------------------------
(* Close [A12]. Current: cancel the loop and start the pipeline stop, wait *)
(* the apply goroutine (which joined its reader), wait the pipeline stop   *)
(* (which waited the error drain), shut the pool. Target: Loop.Close       *)
(* cancels its one context, stops the pipeline, waits its one wait group   *)
(* (apply, reader, submit, error drain), bounded by Close's ctx deadline.  *)
(* StopAfterWait: the target waits before stopping the pipeline.           *)

\* In English: "Close begins: cancel, and (not under StopAfterWait) start the
\*   pipeline stop."
\* Literally: "pc c_idle -> c_join, cancel; pipe stopping unless
\*   StopAfterWait."
CBegin ==
    /\ cl.pc = "c_idle"
    /\ cl' = [cl EXCEPT !.pc = "c_join", !.cancel = TRUE]
    /\ pipe' = IF "StopAfterWait" \in Mut THEN pipe ELSE "stopping"
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pcg, tem, gw, pr, rdone, flt, db, gh>>

\* In English: "Everything the loop owns has exited."
\* Literally: "apply done, reader exited or never started, submit not
\*   running, error drain gone, no per-chunk goroutine."
AllJoined == a.pc = "a_done" /\ r.pc \in {"r_exit", "r_none"}
             /\ sub # "run" /\ ~ed /\ ~pcg

\* In English: "What the target's one wait group waits for: everything the
\*   loop owns, except a submit goroutine started outside the group
\*   (NoSubmitJoin)."
\* Literally: "AllJoined, with the sub conjunct dropped under NoSubmitJoin."
GroupJoined == a.pc = "a_done" /\ r.pc \in {"r_exit", "r_none"}
               /\ (sub # "run" \/ "NoSubmitJoin" \in Mut) /\ ~ed /\ ~pcg

\* In English: "Close's wait: current waits for the apply goroutine, then
\*   for the pipeline stop; target waits for its whole group. With Timeouts
\*   a wait may give up at its deadline."
\* Literally: "pc c_join: the wait condition -> c_jpipe (current) or
\*   c_shut; or Timeouts -> same with timedOut."
CJoin ==
    /\ cl.pc = "c_join"
    /\ LET ready == IF Mode = "current" THEN a.pc = "a_done" ELSE GroupJoined
           nextPc == IF Mode = "current" THEN "c_jpipe" ELSE "c_shut"
       IN \/ /\ ready
             /\ cl' = [cl EXCEPT !.pc = nextPc]
             /\ UNCHANGED gh
          \/ /\ Timeouts /\ ~ready
             /\ cl' = [cl EXCEPT !.pc = nextPc]
             /\ gh' = [gh EXCEPT !.timedOut = TRUE]
    /\ pipe' = IF "StopAfterWait" \in Mut /\ pipe = "run" THEN "stopping"
               ELSE pipe
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pcg, tem, gw, pr, rdone, flt, db>>

\* In English: "Current only: wait for the pipeline stop goroutine, which
\*   waits for the error drain."
\* Literally: "pc c_jpipe: pipe stopped and no ed (or a timeout) -> c_shut."
CJoinPipe ==
    /\ cl.pc = "c_jpipe"
    /\ \/ /\ pipe = "stopped" /\ ~ed
          /\ UNCHANGED gh
       \/ /\ Timeouts /\ ~(pipe = "stopped" /\ ~ed)
          /\ gh' = [gh EXCEPT !.timedOut = TRUE]
    /\ cl' = [cl EXCEPT !.pc = "c_shut"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pipe, pcg, tem, gw, pr, rdone, flt, db>>

\* In English: "The database worker pool shuts down after the work in flight
\*   (bounded): Close returns."
\* Literally: "pc c_shut: no chunk in its body or commit (or a timeout) ->
\*   db FALSE, c_done."
CShut ==
    /\ cl.pc = "c_shut"
    /\ \/ /\ a.pc \notin {"a_body", "a_commit"}
          /\ UNCHANGED gh
       \/ /\ Timeouts /\ a.pc \in {"a_body", "a_commit"}
          /\ gh' = [gh EXCEPT !.timedOut = TRUE]
    /\ db' = FALSE
    /\ cl' = [cl EXCEPT !.pc = "c_done"]
    /\ UNCHANGED <<chain, par, ht, nid, dur, rows, ptip, pep, cnt, a, r, sub,
                   ed, pipe, pcg, tem, gw, pr, rdone, flt>>

\* In English: "A step of the Close caller."
\* Literally: "the disjunction of its actions."
CloseStep == CBegin \/ CJoin \/ CJoinPipe \/ CShut

-----------------------------------------------------------------------------

\* In English: "Nothing is left to do: the chain is full, the peer is done,
\*   Close is done or never runs, and the loop is either stopped or waiting
\*   for a block that will not come."
\* Literally: "~CanGrow, p_done, c_done or c_off, and (a_done or the apply
\*   goroutine at a_recv with nothing cached and the reader blocked at the
\*   chain tip)."
Quiescent ==
    /\ ~CanGrow
    /\ pr.pc = "p_done"
    /\ cl.pc \in {"c_done", "c_off"}
    /\ \/ a.pc = "a_done"
       \/ /\ a.pc = "a_recv" /\ a.res = <<>> /\ ~Cancelled
          /\ r.pc = "r_block" /\ r.it = chain

\* In English: "Once quiescent, the system stutters (not a deadlock)."
\* Literally: "Quiescent and nothing changes."
Done == Quiescent /\ UNCHANGED vars

\* In English: "Any process takes a step, or the system has finished."
\* Literally: "the disjunction of every process step and Done."
Next == NetGrow \/ Apply \/ Reader \/ SubStep \/ PeerRB \/ PipeStop \/ EDExit
        \/ CloseStep \/ Done

\* In English: "Start in Init and take Next steps (or stutter)."
\* Literally: "Init and always [Next]_vars."
Spec == Init /\ [][Next]_vars

\* In English: "Every goroutine keeps taking steps it can take."
\* Literally: "weak fairness on each process's actions."
FairSpec == Spec /\ WF_vars(NetGrow) /\ WF_vars(Apply) /\ WF_vars(Reader)
            /\ WF_vars(SubStep) /\ WF_vars(PeerRB) /\ WF_vars(PipeStop)
            /\ WF_vars(EDExit) /\ WF_vars(CloseStep)

-----------------------------------------------------------------------------
(* Properties.                                                             *)

\* In English: "Variables hold values of the expected kinds."
\* Literally: "membership of each variable in its type."
TypeOK ==
    /\ tem \in {"none", "apply", "peer", "reader"}
    /\ sub \in {"none", "run", "done"}
    /\ pipe \in {"run", "stopping", "stopped"}
    /\ ed \in BOOLEAN /\ pcg \in BOOLEAN /\ gw \in BOOLEAN
    /\ flt \in 0 .. Faults
    /\ Range(dur) \subseteq Ids
    /\ 0 \in rows

\* In English: "Blocks are applied in chain order: each durable block's
\*   parent is the block before it (genesis for the first)."
\* Literally: "for every i, par[dur[i]] is dur[i-1], or 0 for i = 1."
ChainOrder ==
    \A i \in DOMAIN dur : par[dur[i]] = IF i = 1 THEN 0 ELSE dur[i - 1]

\* In English: "Each block's Apply events lead its Undo events by zero or
\*   one: a block is applied at most once per chain extension."
\* Literally: "every cnt[i] is 0 or 1."
ApplyOnce == \A i \in Ids : cnt[i] \in {0, 1}

\* In English: "Every committed block was on the primary chain when its
\*   chunk committed (the tip check under the mutex is the backstop for
\*   stale reads)."
\* Literally: "offchain not in bad."
CommitOnChain == "offchain" \notin gh.bad

\* In English: "The cut: a chunk holds at most ChunkMax blocks and none past
\*   the end of the epoch its snapshot read."
\* Literally: "cut not in bad."
ChunkCut == "cut" \notin gh.bad

\* In English: "Chunk boundaries in real epochs: a chunk holds at most
\*   ChunkMax blocks, all of one epoch (ChunkCut plus a snapshot epoch that
\*   is the blocks' own)."
\* Literally: "span not in bad."
ChunkInEpoch == "span" \notin gh.bad

\* In English: "Every block is applied in the epoch of the newest durable
\*   boundary: the rollover of its epoch committed before it and no later
\*   rollover did."
\* Literally: "epoch not in bad."
InEpoch == "epoch" \notin gh.bad

\* In English: "Per-chunk goroutines have been joined at every commit."
\* Literally: "pcg not in bad."
PerChunkJoined == "pcg" \notin gh.bad

\* In English: "The published tip names only blocks whose commit and Apply
\*   events happened (publish after commit)."
\* Literally: "every id in ptip is in ever."
PubCommitted == Range(ptip) \subseteq gh.ever

\* In English: "While the reader holds the gather read lock, every block it
\*   gathered under that lock is still on the chain."
\* Literally: "lk implies every id in rbl is on the chain."
GatheredUnderLock == r.lk => \A b \in r.rbl : OnChain(b)

\* In English: "While the reader holds the gather read lock, every block in
\*   its batch is on the chain (probe: fails today for the block a blocking
\*   Next returned before the lock was taken)."
\* Literally: "lk implies every id in rb is on the chain."
GatheredOnChain == r.lk => \A i \in DOMAIN r.rb : OnChain(r.rb[i])

\* In English: "When Close returned within its deadlines, every goroutine
\*   of the loop has been joined."
\* Literally: "c_done and not timedOut imply AllJoined."
CloseJoins == cl.pc = "c_done" /\ ~gh.timedOut => AllJoined

\* In English: "Nothing commits after Close returned."
\* Literally: "afterclose not in bad."
NoWriteAfterClose == "afterclose" \notin gh.bad

\* In English: "Close returns."
\* Literally: "eventually c_done."
CloseReturns == <>(cl.pc = "c_done")

\* In English: "The ledger catches up: eventually the durable ledger is the
\*   whole chain and stays so."
\* Literally: "eventually always dur = chain."
CatchesUp == <>[](dur = chain)
=============================================================================
