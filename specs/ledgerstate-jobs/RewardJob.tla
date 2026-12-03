----------------------------- MODULE RewardJob -----------------------------
(***************************************************************************)
(* The reward precompute worker and reward credit compaction of Dingo's   *)
(* LedgerState, against the epoch boundary that consumes a round and the  *)
(* rollbacks that invalidate one. Mode = "current" is the code at         *)
(* fb10c7e19 (first modelled at 9c3aae104); Mode = "target" is the        *)
(* refactor plan's rewardjob.Runner (P7).                                 *)
(*                                                                         *)
(* Dingo (fb10c7e19, ledger/; the job files are unchanged since           *)
(* 9c3aae104, only state.go's line numbers moved):                        *)
(*   [R1] reward_precompute_schedule.go queueRewardPrecompute 117-147:     *)
(*        under rewardPrecomputeMu the newest transition replaces the     *)
(*        pending one; a worker is started (go runRewardPrecompute, 125)  *)
(*        only when none is running, after rewardPrecomputeWG.Add(1).     *)
(*        Callers: the EpochTransition subscriber (93-109), start-up      *)
(*        (state.go 3081), the rollback bracket's exit (state.go 4758,    *)
(*        4791) and the retry release (schedule 205-212).                 *)
(*   [R2] runRewardPrecompute 216-241: take pending under the mutex until *)
(*        none is left or the ledger is closed, then clear running.       *)
(*   [R3] reward_precompute_chunked.go 438-520: a round resolves in a     *)
(*        read transaction (epochengine ResolveStakeRewardPrecomputeRound *)
(*        reward_precompute_chunked.go 253-273: the transaction is open   *)
(*        and RewardRoundCredited has read it before 295-296 load         *)
(*        rewardInputGeneration and rewardPrecomputeFence), then writes   *)
(*        one chunk per transaction holding rewardPrecomputeWriteMu from  *)
(*        its guard through its commit. Guard (483-515): no rollback      *)
(*        active, generation and fence unchanged, mark snapshot row       *)
(*        unchanged, round not credited. The loop stops on ls.closed      *)
(*        between chunks (457).                                           *)
(*   [R4] reward_precompute_schedule.go precomputeStakeRewardsSinglePass  *)
(*        331-390 (pre-Allegra and bootstrap rounds): calculation in a    *)
(*        read transaction (generation loaded at epochengine              *)
(*        reward_calculation.go 770, after the read at 2686), then under  *)
(*        rewardPrecomputeWriteMu one write transaction whose guard is:   *)
(*        not already applied, StakeRewardPrecomputeSnapshotGuardOK       *)
(*        (reward_calculation.go 2624-2663: no rollback active,           *)
(*        generation unchanged, mark snapshot unchanged). No fence check. *)
(*   [R5] reward_precompute_chunked.go fenceRewardPrecompute 25-32: the   *)
(*        boundary bumps rewardPrecomputeFence under                      *)
(*        rewardPrecomputeWriteMu before its transaction opens            *)
(*        (state.go 8541; mid_epoch_era.go 197). The boundary uses a      *)
(*        complete precompute or computes the round inline in its own     *)
(*        transaction (epochengine ApplyStakeRewards).                    *)
(*   [R6] state.go rollbackWithBlocksAndIntentOptions 4716-4799: under    *)
(*        rewardPrecomputeWriteMu then rewardPrecomputeMu: active+1,      *)
(*        generation+1, pending and retry cleared (a snapshot of both is  *)
(*        kept for a failed truncation); truncation (4745-4756); on exit  *)
(*        under rewardPrecomputeMu generation+1, active-1, and the last   *)
(*        rollback out queues the start-up precompute and compaction      *)
(*        (committed path, 4757-4760). The caller holds rollbackMutex     *)
(*        (withRollbackBoundary 4399, peer 5383, reconciliation 12329,    *)
(*        recoveries): rollbacks never overlap, but enforceDurableTipFloor*)
(*        (5191, inside the outer bracket, after its commit) can start a  *)
(*        nested rollbackWithBlocks (13019) on the same goroutine.        *)
(*   [R7] reward_credit_compaction.go 46-110: queueRewardCreditCompaction *)
(*        coalesces under rewardPrecomputeMu and starts its job with      *)
(*        rewardCreditCompactionWG.Go (59); called from the boundary's    *)
(*        AfterCommit (epoch_engine.go 81, the engine host), start-up     *)
(*        (state.go 3082) and the rollback exit (4760, 4799).             *)
(*        compactRewardCreditChunk 133-185 holds rewardPrecomputeWriteMu  *)
(*        and skips while a rollback is active.                           *)
(*   [R8] state.go Close 3402: markClosed (4393) stores closed under      *)
(*        rollbackMutex, so a rollback in progress finishes first; block  *)
(*        processing joined (3540), subscribers joined (3610-3650), then  *)
(*        (3678-3684) rewardPrecomputeMu taken once, pending cleared, then*)
(*        rewardPrecomputeWG.Wait and rewardCreditCompactionWG.Wait.      *)
(*   [R9] the pre-Babbage retry: deferStakeRewardPrecompute              *)
(*        (schedule 160-184) records a retry (generation captured at the  *)
(*        round's resolve) under rewardPrecomputeMu unless a rollback is  *)
(*        active or the generation moved; maybeQueueStakeRewardPrecompute-*)
(*        Retry (188-212, from state.go 9984 after a chunk's publish)     *)
(*        releases it once the tip reaches the cutoff, again unless a     *)
(*        rollback is active or the generation moved.                     *)
(*                                                                         *)
(* Plan (target): ~/Write path.md "Epoch boundary", ~/Code rules.md       *)
(* "Goroutines": the fences are fields of rewardjob.Runner and each write *)
(* checks them as a pre-condition; the runner starts its goroutines in    *)
(* Start and joins them in Close with one context and one wait group;     *)
(* callers and commit callbacks only enqueue (a flag the goroutine        *)
(* clears, never a blocking send). With BgWriter a job takes the writer   *)
(* mutex before rewardPrecomputeWriteMu (the plan, user decision).        *)
(*                                                                         *)
(* Abstracted: a rollback changes the reward inputs (ver), deletes the    *)
(* precompute rows of every uncredited round, and may or may not change   *)
(* the mark snapshot row; its truncation never overlaps the boundary's  *)
(* own transaction (Badger would fail one of the two) but may land before *)
(* the fence bump, before the read, or between the commit and its         *)
(* callback; with DropRollback it may also remove the latest committed    *)
(* boundary, once. The EpochTransition subscriber                         *)
(* is folded into the boundary's after-commit step. Compaction does one   *)
(* chunk per run and never fails (no retry timer). The rollback's         *)
(* restore-on-failure path is left out (it restores the retry with the    *)
(* new generation, state.go 4779, so a restored retry is never stale).    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Mode,              \* "current" (9c3aae104) or "target" (the plan)
    Mut,               \* mutations of the target, each for a *Bug.cfg
    R,                 \* boundaries, and so reward rounds, 1..R
    Single,            \* rounds that take the single-pass path [R4]
    Chunks,            \* chunk transactions per round
    RB,                \* rollback goroutines, one rollback each (symmetric)
    RollbackMovesMark, \* TRUE: a rollback may change the mark snapshot row
    GenRead,           \* "after": fences loaded after the read snapshot
                       \* (the code); "before": loaded first (a fix)
    BgWriter,          \* TRUE: background writes take the writer mutex
    RecovHoldsWriter,  \* TRUE: rollbacks hold the writer mutex across
                       \* their bracket (the reconciliation rollback)
    Compaction,        \* TRUE: model credit compaction [R7]
    DropRollback,      \* TRUE: one rollback may remove the latest boundary
    RbSerial,          \* TRUE: every rollback holds rollbackMutex, and
                       \* Close stores closed under it (the code);
                       \* FALSE: rollbacks overlap and closed is stored
                       \* at any time (the earlier model, a control)
    Nested,            \* TRUE: a rollback may start a nested rollback
                       \* inside its bracket (enforceDurableTipFloor)
    Retry,             \* TRUE: model the pre-Babbage retry slot [R9]
    Probe              \* "": none; else the name of a state predicate
                       \* whose reachability the config asks about

ASSUME Mode \in {"current", "target"}
ASSUME Mut \subseteq {"UniformFence", "NoFenceCheck", "FenceOutsideWriter",
                      "SpawnFromCallback", "NoJoin", "RetryNoGenCheck"}
ASSUME Single \subseteq 1..R
ASSUME GenRead \in {"after", "before"}
ASSUME DropRollback \in BOOLEAN
ASSUME RbSerial \in BOOLEAN /\ Nested \in BOOLEAN /\ Retry \in BOOLEAN

\* In English: "The goroutines with a fixed name: the block goroutine that
\*   runs boundaries, the precompute worker, the compaction job, Close."
\* Literally: "Named is the set of the four strings."
Named == {"bnd", "rp", "cp", "cl"}

\* In English: "Every goroutine of the model."
\* Literally: "Procs is the union of Named and RB."
Procs == Named \cup RB

\* In English: "The locks: rollbackMutex, the writer mutex
\*   (transactionEventMutex), rewardPrecomputeWriteMu and
\*   rewardPrecomputeMu."
\* Literally: "Locks is the set of the four strings."
Locks == {"rbm", "tem", "wmu", "pmu"}

\* In English: "Each lock's place in the order, outermost first, numbered
\*   as in the ledgerstate-write model (rollbackMutex 12, the writer
\*   mutex 30, rewardPrecomputeWriteMu 60); rewardPrecomputeMu is a leaf
\*   taken inside the others."
\* Literally: "Rank is a record mapping each lock name to a number."
Rank == [rbm |-> 12, tem |-> 30, wmu |-> 60, pmu |-> 62]

\* In English: "The locks a background write takes, in order: the fence
\*   lock alone today; the writer mutex then the fence lock in M-WRITE's
\*   target; the reverse under the FenceOutsideWriter mutation."
\* Literally: "a tuple of lock names chosen by BgWriter and Mut."
JobLocks == IF ~BgWriter THEN <<"wmu">>
            ELSE IF "FenceOutsideWriter" \in Mut THEN <<"wmu", "tem">>
            ELSE <<"tem", "wmu">>

\* In English: "How many locks a background write takes."
\* Literally: "the number of elements of the domain of JobLocks."
NJobLocks == Cardinality(DOMAIN JobLocks)

\* In English: "Is the compaction goroutine owned by the runner? In the
\*   target, unless the mutation keeps today's spawn from the callback."
\* Literally: "true iff Mode is target and SpawnFromCallback is not in Mut."
CpOwned == Mode = "target" /\ "SpawnFromCallback" \notin Mut

VARIABLES
    pc,    \* goroutine -> step label
    own,   \* lock -> owning goroutine or "none"
    lk,    \* goroutine -> how many of JobLocks it holds
    db,    \* durable state: ver, mark, done, fresh, credited, consumed
    fz,    \* fences: gen, active, fence
    q,     \* coalescing and join state (rewardPrecomputeMu, wait groups)
    life,  \* closed, ctxDone, dbClosed
    b,     \* the block goroutine: k, fenced, cons
    w,     \* the worker's round: round, ver, mark, gen, fence
    gh     \* ghost flags for the safety properties

vars == <<pc, own, lk, db, fz, q, life, b, w, gh>>

\* In English: "Is lock l free?"
\* Literally: "own of l equals none."
Free(l) == own[l] = "none"

Init ==
    /\ pc = [p \in Procs |->
               CASE p = "bnd" -> "b_fence"
                 [] p = "rp"  -> "rp_loop"
                 [] p = "cp"  -> IF CpOwned THEN "cp_wait" ELSE "off"
                 [] p = "cl"  -> "c_start"
                 [] OTHER     -> "r_start"]
    /\ own = [l \in Locks |-> "none"]
    /\ lk = [p \in Procs |-> 0]
    \* ver: reward-input version; mark: identity of the mark snapshot row;
    \* done: chunks written per round; fresh: every write of the round
    \* came from inputs at the current ver; consumed: "", "pre", "inline"
    /\ db = [ver |-> 0, mark |-> 0,
             done |-> [r \in 1..R |-> 0],
             fresh |-> [r \in 1..R |-> TRUE],
             credited |-> [r \in 1..R |-> FALSE],
             consumed |-> [r \in 1..R |-> ""]]
    \* nest: per rollback, 1 while it runs its nested bracket
    /\ fz = [gen |-> 0, active |-> 0, fence |-> 0,
             nest |-> [p \in RB |-> 0]]
    \* start-up queues the in-progress round and starts the worker
    /\ q = [pending |-> 1, running |-> TRUE,
            cpBusy |-> FALSE, cpAgain |-> FALSE,
            rpWG |-> IF Mode = "current" THEN 1 ELSE 0, cpWG |-> 0,
            rjWG |-> IF Mode = "current" THEN 0
                     ELSE IF CpOwned THEN 2 ELSE 1,
            sig |-> FALSE, csig |-> FALSE,
            \* the pre-Babbage retry slot: set, the generation and the
            \* round it captured
            rtSet |-> FALSE, rtGen |-> 0, rtRound |-> 0]
    /\ life = [closed |-> FALSE, ctxDone |-> FALSE, dbClosed |-> FALSE,
             dropUsed |-> FALSE]
    /\ b = [k |-> 1, fenced |-> 0, cons |-> "", rm |-> FALSE]
    /\ w = [round |-> 0, ver |-> 0, mark |-> 0, gen |-> 0, fence |-> 0]
    /\ gh = [stale |-> FALSE, staleUse |-> FALSE, inBnd |-> FALSE,
             fenceMoved |-> FALSE, inRb |-> FALSE, late |-> FALSE,
             mismatch |-> FALSE, spawn |-> FALSE, staleRel |-> FALSE]

-----------------------------------------------------------------------------
(* Queueing: pure functions of the state, applied by whoever holds         *)
(* rewardPrecomputeMu. They return the new q and pc so one step can queue *)
(* both jobs.                                                              *)

\* In English: "Does queueing round r start the precompute worker?"
\* Literally: "true iff not closed, r is a round and no worker runs."
RpStarts(r) == ~life.closed /\ r \in 1..R /\ ~q.running

\* In English: "q after queueing round r [R1]: the pending round is
\*   replaced; a worker that does not run is marked running and either
\*   counted in today's wait group or woken in the runner."
\* Literally: "q0 with pending, running, rpWG and sig updated."
QRp(q0, r) ==
    IF life.closed \/ r \notin 1..R THEN q0
    ELSE [q0 EXCEPT !.pending = r, !.running = TRUE,
                    !.rpWG = IF Mode = "current" /\ ~q0.running
                             THEN @ + 1 ELSE @,
                    !.sig = IF Mode = "target" /\ ~q0.running
                            THEN TRUE ELSE @]

\* In English: "Today the queueing goroutine starts the worker itself."
\* Literally: "pc0 with rp mapped to rp_loop when current and RpStarts."
PcRp(pc0, r) == IF Mode = "current" /\ RpStarts(r)
                THEN [pc0 EXCEPT !["rp"] = "rp_loop"] ELSE pc0

\* In English: "q after queueing compaction [R7]: a request while it runs
\*   makes it run again; otherwise it is marked busy and counted in
\*   today's wait group or woken in the runner (not counted at all under
\*   SpawnFromCallback)."
\* Literally: "q0 with cpBusy, cpAgain, cpWG and csig updated."
QCp(q0) ==
    IF ~Compaction \/ life.closed THEN q0
    ELSE IF q0.cpBusy THEN [q0 EXCEPT !.cpAgain = TRUE]
    ELSE [q0 EXCEPT !.cpBusy = TRUE,
                    !.cpWG = IF Mode = "current" THEN @ + 1 ELSE @,
                    !.csig = IF CpOwned THEN TRUE ELSE @]

\* In English: "Unless the runner owns it, queueing starts the compaction
\*   goroutine from the queueing goroutine."
\* Literally: "pc0 with cp mapped to cp_run when compaction is idle, not
\*   closed and not owned by the runner."
PcCp(pc0) == IF Compaction /\ ~life.closed /\ ~q.cpBusy /\ ~CpOwned
             THEN [pc0 EXCEPT !["cp"] = "cp_run"] ELSE pc0

\* In English: "Goroutine p releases every lock it holds."
\* Literally: "own maps each lock p owns to none; the rest unchanged."
Released(p) == [l \in Locks |-> IF own[l] = p THEN "none" ELSE own[l]]

\* In English: "Does the queueing step that produced pc1 have to start a job
\*   goroutine itself? Records that one was started by a callback or a
\*   bracket rather than by the runner's Start: a goroutine that was off
\*   is now running."
\* Literally: "gh with spawn or-ed with: rp or cp went from off to a
\*   running label."
SpawnGh(pc1) ==
    [gh EXCEPT !.spawn = @ \/ (pc["rp"] = "off" /\ pc1["rp"] = "rp_loop")
                          \/ (pc["cp"] = "off" /\ pc1["cp"] = "cp_run")]

\* In English: "Goroutine p takes the next lock of JobLocks once it is free
\*   and moves to next after the last one."
\* Literally: "with l the (lk[p]+1)th lock, l is free, p owns it after,
\*   lk[p] grows by one and pc[p] is next when that was the last lock."
TakeJobLock(p, next) ==
    LET l == JobLocks[lk[p] + 1] IN
    /\ Free(l)
    /\ own' = [own EXCEPT ![l] = p]
    /\ lk' = [lk EXCEPT ![p] = @ + 1]
    /\ pc' = IF lk[p] + 1 = NJobLocks THEN [pc EXCEPT ![p] = next] ELSE pc
    /\ UNCHANGED <<db, fz, q, life, b, w, gh>>

\* In English: "Record a background write committing now: whether it came
\*   from inputs a rollback since changed, whether it lands while the
\*   boundary of its round is fenced, whether the fence moved since its
\*   round loaded it, while a rollback is active, or after Close
\*   returned. rnd is 0 for compaction."
\* Literally: "gh with each flag or-ed with its condition."
WriteFlags(rnd, wver) ==
    [gh EXCEPT !.stale = @ \/ (rnd > 0 /\ wver # db.ver),
               !.inBnd = @ \/ (rnd > 0 /\ b.fenced = rnd),
               !.fenceMoved = @ \/ (rnd > 0 /\ w.fence # fz.fence),
               !.inRb = @ \/ fz.active # 0,
               !.late = @ \/ life.dbClosed]

-----------------------------------------------------------------------------
(* The block goroutine: boundary k consumes round k [R5].                 *)

\* In English: "Bump the fence under rewardPrecomputeWriteMu before the
\*   boundary transaction opens; stop once closed or past the last round."
\* Literally: "pc of bnd is b_fence; if closed or k > R it becomes b_done;
\*   otherwise wmu is free (taken and released in this step), fence grows
\*   by one, fenced becomes k and pc becomes b_open."
BFence ==
    /\ pc["bnd"] = "b_fence"
    /\ IF life.closed \/ b.k > R
       THEN /\ pc' = [pc EXCEPT !["bnd"] = "b_done"]
            /\ UNCHANGED <<fz, b>>
       ELSE /\ Free("wmu")
            /\ fz' = [fz EXCEPT !.fence = @ + 1]
            /\ b' = [b EXCEPT !.fenced = b.k]
            /\ pc' = [pc EXCEPT !["bnd"] = "b_open"]
    /\ UNCHANGED <<own, lk, db, q, life, w, gh>>

\* In English: "The boundary transaction reads round k's precompute: a
\*   complete one is used, otherwise the round is computed inline."
\* Literally: "pc of bnd is b_open, no rollback is truncating; cons is pre
\*   when every chunk of round k is written, else inline."
BOpen ==
    /\ pc["bnd"] = "b_open"
    /\ b' = [b EXCEPT !.cons = IF db.done[b.k] = Chunks THEN "pre"
                               ELSE "inline"]
    /\ pc' = [pc EXCEPT !["bnd"] = "b_commit"]
    /\ UNCHANGED <<own, lk, db, fz, q, life, w, gh>>

\* In English: "The boundary commits: round k is credited with what it
\*   read; a used precompute must have come from current inputs."
\* Literally: "pc of bnd is b_commit; credited and consumed of k are set;
\*   staleUse records using a round that is not fresh; fenced is 0."
BCommit ==
    /\ pc["bnd"] = "b_commit"
    /\ db' = [db EXCEPT !.credited[b.k] = TRUE, !.consumed[b.k] = b.cons]
    /\ gh' = [gh EXCEPT !.staleUse = @ \/ (b.cons = "pre"
                                          /\ ~db.fresh[b.k])]
    /\ b' = [b EXCEPT !.fenced = 0]
    /\ pc' = [pc EXCEPT !["bnd"] = "b_after"]
    /\ UNCHANGED <<own, lk, fz, q, life, w>>

\* In English: "After the commit, holding rewardPrecomputeMu: queue
\*   compaction (the AfterCommit registration) and the next round (the
\*   EpochTransition subscriber), then go on to the next boundary."
\* Literally: "pc of bnd is b_after and pmu is free; q and pc become the
\*   queued forms for round k+1 and compaction; k grows by one."
BAfter ==
    /\ pc["bnd"] = "b_after"
    /\ Free("pmu")
    /\ q' = QCp(QRp(q, b.k + 1))
    /\ pc' = PcCp(PcRp([pc EXCEPT !["bnd"] = "b_fence"], b.k + 1))
    /\ gh' = SpawnGh(pc')
    /\ b' = [b EXCEPT !.k = IF b.rm THEN b.k ELSE b.k + 1, !.rm = FALSE]
    /\ UNCHANGED <<own, lk, db, fz, life, w>>

\* In English: "Between boundaries the block goroutine, after a chunk's
\*   publish, releases a deferred pre-Babbage retry once the tip has
\*   reached its cutoff (any time, in the model). It queues the retry's
\*   round only if no rollback is active and the generation is the one the
\*   retry captured [R9]."
\* Literally: "Retry, bnd at b_fence, a retry is set, pmu free, not closed;
\*   the retry is cleared; when the checks pass (or the mutation skips
\*   them) its round is queued (QRp); staleRel records a queue that
\*   happened although a rollback is active or the generation moved."
RtRel ==
    /\ Retry /\ pc["bnd"] = "b_fence" /\ q.rtSet /\ Free("pmu")
    /\ ~life.closed
    /\ LET fresh == fz.active = 0 /\ q.rtGen = fz.gen
           ok == "RetryNoGenCheck" \in Mut \/ fresh IN
       /\ q' = IF ok THEN QRp([q EXCEPT !.rtSet = FALSE], q.rtRound)
                ELSE [q EXCEPT !.rtSet = FALSE]
       /\ pc' = IF ok THEN PcRp(pc, q.rtRound) ELSE pc
       /\ gh' = [SpawnGh(pc') EXCEPT !.staleRel = @ \/ (ok /\ ~fresh)]
    /\ UNCHANGED <<own, lk, db, fz, life, b, w>>

-----------------------------------------------------------------------------
(* The precompute worker [R2]-[R4]. Today it is started by whoever queues *)
(* and ends when nothing is pending ("off"); in the target it is the      *)
(* runner's goroutine, waiting for a wake-up ("rp_wait").                 *)

\* In English: "Take the pending round under rewardPrecomputeMu, or stop
\*   when nothing is pending or the ledger is closed."
\* Literally: "pc of rp is rp_loop and pmu free; if closed or nothing
\*   pending: pending 0, running false, and today rpWG-1 and off, in the
\*   target rp_wait; else round is pending, pending 0, and the next step
\*   loads the fences (before) or opens the snapshot (after)."
RpLoop ==
    /\ pc["rp"] = "rp_loop"
    /\ Free("pmu")
    /\ IF life.closed \/ q.pending = 0
       THEN /\ q' = [q EXCEPT !.pending = 0, !.running = FALSE,
                              !.rpWG = IF Mode = "current" THEN @ - 1
                                       ELSE @]
            /\ pc' = [pc EXCEPT !["rp"] = IF Mode = "current" THEN "off"
                                          ELSE "rp_wait"]
            /\ UNCHANGED w
       ELSE /\ w' = [w EXCEPT !.round = q.pending]
            /\ q' = [q EXCEPT !.pending = 0]
            /\ pc' = [pc EXCEPT !["rp"] = IF GenRead = "before"
                                          THEN "rp_gen0" ELSE "rp_snap"]
    /\ UNCHANGED <<own, lk, db, fz, life, b, gh>>

\* In English: "The runner's goroutine waits for a wake-up or for Close."
\* Literally: "pc of rp is rp_wait; with sig it clears it and loops; with
\*   ctxDone it exits and leaves the runner's wait group."
RpWait ==
    /\ pc["rp"] = "rp_wait"
    /\ \/ /\ q.sig
          /\ q' = [q EXCEPT !.sig = FALSE]
          /\ pc' = [pc EXCEPT !["rp"] = "rp_loop"]
       \/ /\ life.ctxDone /\ ~q.sig
          /\ q' = [q EXCEPT !.rjWG = @ - 1]
          /\ pc' = [pc EXCEPT !["rp"] = "rp_exit"]
    /\ UNCHANGED <<own, lk, db, fz, life, b, w, gh>>

\* In English: "Load the generation and fence (the fix: before reading)."
\* Literally: "pc of rp is rp_gen0; w.gen and w.fence take fz's values."
RpGen0 ==
    /\ pc["rp"] = "rp_gen0"
    /\ w' = [w EXCEPT !.gen = fz.gen, !.fence = fz.fence]
    /\ pc' = [pc EXCEPT !["rp"] = "rp_snap"]
    /\ UNCHANGED <<own, lk, db, fz, q, life, b, gh>>

\* In English: "Open the read snapshot: a credited round is skipped;
\*   otherwise the round's inputs and mark row are read."
\* Literally: "pc of rp is rp_snap; credited round -> rp_loop; else w.ver
\*   and w.mark take db's values and the next step loads the fences
\*   (after) or starts chunking (before)."
RpSnap ==
    /\ pc["rp"] = "rp_snap"
    /\ IF db.credited[w.round]
       THEN /\ pc' = [pc EXCEPT !["rp"] = "rp_loop"]
            /\ UNCHANGED w
       ELSE /\ w' = [w EXCEPT !.ver = db.ver, !.mark = db.mark]
            /\ pc' = [pc EXCEPT !["rp"] = IF GenRead = "after"
                                          THEN "rp_gen" ELSE "rp_chunk"]
    /\ UNCHANGED <<own, lk, db, fz, q, life, b, gh>>

\* In English: "Load the generation and fence after the snapshot (the code)."
\* Literally: "pc of rp is rp_gen; w.gen and w.fence take fz's values."
RpGen ==
    /\ pc["rp"] = "rp_gen"
    /\ w' = [w EXCEPT !.gen = fz.gen, !.fence = fz.fence]
    /\ pc' = [pc EXCEPT !["rp"] = "rp_chunk"]
    /\ UNCHANGED <<own, lk, db, fz, q, life, b, gh>>

\* In English: "Before each chunk the chunked loop stops once closed."
\* Literally: "pc of rp is rp_chunk; closed chunked round -> rp_loop, else
\*   rp_lock."
RpChunk ==
    /\ pc["rp"] = "rp_chunk"
    /\ \/ pc' = [pc EXCEPT !["rp"] = IF life.closed /\ w.round \notin Single
                                    THEN "rp_loop" ELSE "rp_lock"]
       \/ /\ Retry /\ db.done[w.round] = 0
          /\ pc' = [pc EXCEPT !["rp"] = "rp_defer"]
    /\ UNCHANGED <<own, lk, db, fz, q, life, b, w, gh>>

\* In English: "The round's resolve found the reward prefilter slot not
\*   reached: it records a retry under rewardPrecomputeMu, unless a
\*   rollback is active or the generation it captured has moved, and
\*   writes nothing [R9]."
\* Literally: "pc of rp is rp_defer and pmu free; rtSet with the captured
\*   generation and the round when no rollback is active and the
\*   generation is unchanged (always under RetryNoGenCheck); pc rp_loop."
RpDefer ==
    /\ pc["rp"] = "rp_defer" /\ Free("pmu")
    /\ q' = IF "RetryNoGenCheck" \in Mut
                \/ (fz.active = 0 /\ fz.gen = w.gen)
            THEN [q EXCEPT !.rtSet = TRUE, !.rtGen = w.gen,
                            !.rtRound = w.round]
            ELSE q
    /\ pc' = [pc EXCEPT !["rp"] = "rp_loop"]
    /\ UNCHANGED <<own, lk, db, fz, life, b, w, gh>>

\* In English: "Take the write locks of the chunk."
\* Literally: "TakeJobLock of rp, then rp_check."
RpLock == pc["rp"] = "rp_lock" /\ TakeJobLock("rp", "rp_check")

\* In English: "Today's guard of a chunk write [R3]."
\* Literally: "no rollback active, gen, fence and mark as captured, round
\*   not credited, chunks left."
ChunkGuard ==
    /\ fz.active = 0 /\ fz.gen = w.gen /\ fz.fence = w.fence
    /\ db.mark = w.mark /\ ~db.credited[w.round]
    /\ db.done[w.round] < Chunks

\* In English: "Today's guard of a single-pass write [R4]: no fence."
\* Literally: "as ChunkGuard without the fence conjunct."
SingleGuard ==
    /\ fz.active = 0 /\ fz.gen = w.gen
    /\ db.mark = w.mark /\ ~db.credited[w.round]
    /\ db.done[w.round] < Chunks

\* In English: "The guard today's code checks for the worker's round."
\* Literally: "SingleGuard for a single-pass round, else ChunkGuard."
TodayGuard == IF w.round \in Single THEN SingleGuard ELSE ChunkGuard

\* In English: "The guard this mode checks: the target's runner checks the
\*   same fence set per write, except under the mutations that make the
\*   fence check uniform or drop it."
\* Literally: "TodayGuard, or with the fence added (UniformFence) or
\*   removed (NoFenceCheck) in the target."
ModeGuard ==
    IF Mode = "target" /\ "UniformFence" \in Mut /\ w.round \in Single
    THEN SingleGuard /\ fz.fence = w.fence
    ELSE IF Mode = "target" /\ "NoFenceCheck" \in Mut
    THEN SingleGuard
    ELSE TodayGuard

\* In English: "Check the guard in the write transaction: pass to the
\*   commit, or release the locks and drop the round."
\* Literally: "pc of rp is rp_check; mismatch records ModeGuard differing
\*   from TodayGuard; if ModeGuard rp_commit, else release and rp_loop."
RpCheck ==
    /\ pc["rp"] = "rp_check"
    /\ gh' = [gh EXCEPT !.mismatch = @ \/ (ModeGuard # TodayGuard)]
    /\ IF ModeGuard
       THEN /\ pc' = [pc EXCEPT !["rp"] = "rp_commit"]
            /\ UNCHANGED <<own, lk>>
       ELSE /\ own' = Released("rp") /\ lk' = [lk EXCEPT !["rp"] = 0]
            /\ pc' = [pc EXCEPT !["rp"] = "rp_loop"]
    /\ UNCHANGED <<db, fz, q, life, b, w>>

\* In English: "Commit one chunk (a single-pass round writes all of it),
\*   release the locks, and continue the round or take the next."
\* Literally: "pc of rp is rp_commit; done grows, fresh is and-ed with
\*   w.ver = ver, write flags recorded, locks released; more chunks ->
\*   rp_chunk, else rp_loop."
RpCommit ==
    /\ pc["rp"] = "rp_commit"
    /\ LET r == w.round
           n == IF r \in Single THEN Chunks ELSE db.done[r] + 1 IN
       /\ db' = [db EXCEPT !.done[r] = n,
                           !.fresh[r] = @ /\ w.ver = db.ver]
       /\ pc' = [pc EXCEPT !["rp"] = IF n < Chunks THEN "rp_chunk"
                                     ELSE "rp_loop"]
    /\ gh' = WriteFlags(w.round, w.ver)
    /\ own' = Released("rp") /\ lk' = [lk EXCEPT !["rp"] = 0]
    /\ UNCHANGED <<fz, q, life, b, w>>

-----------------------------------------------------------------------------
(* Credit compaction [R7].                                                *)

\* In English: "A compaction run starts: stop at once if closed."
\* Literally: "pc of cp is cp_run; closed -> cp_fin, else cp_lock."
CpRun ==
    /\ pc["cp"] = "cp_run"
    /\ pc' = [pc EXCEPT !["cp"] = IF life.closed THEN "cp_fin" ELSE "cp_lock"]
    /\ UNCHANGED <<own, lk, db, fz, q, life, b, w, gh>>

\* In English: "Take the write locks of a compaction chunk."
\* Literally: "TakeJobLock of cp, then cp_check."
CpLock == pc["cp"] = "cp_lock" /\ TakeJobLock("cp", "cp_check")

\* In English: "Skip while a rollback is active, else commit one chunk;
\*   release the locks either way."
\* Literally: "pc of cp is cp_check; write flags recorded when no rollback
\*   is active; locks released; pc cp_fin."
CpCheck ==
    /\ pc["cp"] = "cp_check"
    /\ gh' = IF fz.active = 0 THEN WriteFlags(0, 0) ELSE gh
    /\ own' = Released("cp") /\ lk' = [lk EXCEPT !["cp"] = 0]
    /\ pc' = [pc EXCEPT !["cp"] = "cp_fin"]
    /\ UNCHANGED <<db, fz, q, life, b, w>>

\* In English: "After a run, under rewardPrecomputeMu: run again if asked
\*   and not closed; otherwise clear busy and end (today) or wait (target)."
\* Literally: "pc of cp is cp_fin and pmu free; again -> cp_run with
\*   cpAgain cleared; else cpBusy false, cpWG-1 today, and off or cp_wait."
CpFin ==
    /\ pc["cp"] = "cp_fin"
    /\ Free("pmu")
    /\ IF q.cpAgain /\ ~life.closed
       THEN /\ q' = [q EXCEPT !.cpAgain = FALSE]
            /\ pc' = [pc EXCEPT !["cp"] = "cp_run"]
       ELSE /\ q' = [q EXCEPT !.cpAgain = FALSE, !.cpBusy = FALSE,
                              !.cpWG = IF Mode = "current" THEN @ - 1
                                       ELSE @]
            /\ pc' = [pc EXCEPT !["cp"] = IF CpOwned THEN "cp_wait"
                                          ELSE "off"]
    /\ UNCHANGED <<own, lk, db, fz, life, b, w, gh>>

\* In English: "The runner's compaction goroutine waits for a wake-up or
\*   for Close."
\* Literally: "pc of cp is cp_wait; csig -> cleared, cp_run; ctxDone ->
\*   rjWG-1, cp_exit."
CpWait ==
    /\ pc["cp"] = "cp_wait"
    /\ \/ /\ q.csig
          /\ q' = [q EXCEPT !.csig = FALSE]
          /\ pc' = [pc EXCEPT !["cp"] = "cp_run"]
       \/ /\ life.ctxDone /\ ~q.csig
          /\ q' = [q EXCEPT !.rjWG = @ - 1]
          /\ pc' = [pc EXCEPT !["cp"] = "cp_exit"]
    /\ UNCHANGED <<own, lk, db, fz, life, b, w, gh>>

-----------------------------------------------------------------------------
(* Rollbacks [R6]; each RB goroutine runs one.                             *)

\* In English: "A rollback starts unless closed: it takes rollbackMutex
\*   (every rollback path does), and the reconciliation rollback then
\*   takes the writer mutex."
\* Literally: "pc of p is r_start; closed -> r_done; else rbm is taken
\*   (RbSerial) and pc is r_lockT or r_bump."
RStart(p) ==
    /\ pc[p] = "r_start"
    /\ IF RbSerial /\ ~life.closed
       THEN Free("rbm") /\ own' = [own EXCEPT !["rbm"] = p]
       ELSE UNCHANGED own
    /\ pc' = [pc EXCEPT ![p] = IF life.closed THEN "r_done"
                               ELSE IF RecovHoldsWriter THEN "r_lockT"
                               ELSE "r_bump"]
    /\ UNCHANGED <<lk, db, fz, q, life, b, w, gh>>

\* In English: "Take the writer mutex."
\* Literally: "pc of p is r_lockT, tem free; p owns tem; pc r_bump."
RLockT(p) ==
    /\ pc[p] = "r_lockT" /\ Free("tem")
    /\ own' = [own EXCEPT !["tem"] = p]
    /\ pc' = [pc EXCEPT ![p] = "r_bump"]
    /\ UNCHANGED <<lk, db, fz, q, life, b, w, gh>>

\* In English: "Under rewardPrecomputeWriteMu then rewardPrecomputeMu:
\*   mark a rollback active, bump the generation, drop pending work."
\* Literally: "pc of p is r_bump, wmu and pmu free; active and gen grow by
\*   one, pending is 0; pc r_trunc."
RBump(p) ==
    /\ pc[p] = "r_bump" /\ Free("wmu") /\ Free("pmu")
    /\ fz' = [fz EXCEPT !.active = @ + 1, !.gen = @ + 1]
    /\ q' = [q EXCEPT !.pending = 0, !.rtSet = FALSE]
    /\ pc' = [pc EXCEPT ![p] = "r_trunc"]
    /\ UNCHANGED <<own, lk, db, life, b, w, gh>>

\* In English: "The latest boundary whose transaction committed: the one
\*   committing now while its callback is pending, else the one before
\*   the next."
\* Literally: "k at b_after, else k - 1."
Latest == IF pc["bnd"] = "b_after" THEN b.k ELSE b.k - 1

\* In English: "The truncation commits, never inside the boundary
\*   transaction (at b_commit): the reward inputs change, every uncredited
\*   round loses its precompute rows, and the mark row may change. It
\*   lands before the boundary's fence bump, after it and before the
\*   transaction reads, or after its commit and before its callback
\*   (the gather lock is held only while gathering, state.go 6942-6975;
\*   the rollover takes no lock a peer rollback takes). With DropRollback,
\*   once, it also removes the latest committed boundary L: L's round is
\*   uncredited again and the block goroutine redoes L; if L's callback
\*   has not run yet it still runs, queues the next round and does not
\*   advance k."
\* Literally: "pc of p is r_trunc and bnd is not at b_commit; ver grows;
\*   done and fresh reset for uncredited rounds; mark grows or not; or,
\*   when the drop is allowed, bnd is at b_fence or b_after, L = Latest
\*   is at least 1 and credited, credited, done, fresh and consumed of L
\*   are reset, dropUsed is set, and at b_after rm is set, else k = L."
RTrunc(p) ==
    /\ pc[p] = "r_trunc" /\ pc["bnd"] # "b_commit"
    /\ \/ /\ \E m \in IF RollbackMovesMark THEN {db.mark, db.mark + 1}
                        ELSE {db.mark} :
                  db' = [db EXCEPT
                           !.ver = @ + 1, !.mark = m,
                           !.done = [r \in 1..R |-> IF db.credited[r]
                                                    THEN @[r] ELSE 0],
                           !.fresh = [r \in 1..R |-> IF db.credited[r]
                                                     THEN @[r] ELSE TRUE]]
          /\ UNCHANGED <<life, b>>
       \/ /\ DropRollback /\ ~life.dropUsed
          /\ pc["bnd"] \in {"b_fence", "b_after"}
          /\ Latest >= 1 /\ db.credited[Latest]
          /\ LET L == Latest IN
             /\ \E m \in IF RollbackMovesMark THEN {db.mark, db.mark + 1}
                          ELSE {db.mark} :
                  db' = [db EXCEPT
                           !.ver = @ + 1, !.mark = m,
                           !.credited[L] = FALSE,
                           !.consumed[L] = "",
                           !.done = [r \in 1..R |-> IF db.credited[r] /\ r # L
                                                    THEN @[r] ELSE 0],
                           !.fresh = [r \in 1..R |-> IF db.credited[r] /\ r # L
                                                     THEN @[r] ELSE TRUE]]
             /\ b' = IF pc["bnd"] = "b_after" THEN [b EXCEPT !.rm = TRUE]
                     ELSE [b EXCEPT !.k = L]
          /\ life' = [life EXCEPT !.dropUsed = TRUE]
    /\ pc' = [pc EXCEPT ![p] = IF Nested /\ fz.nest[p] = 0 THEN "r_floor"
                               ELSE "r_end"]
    /\ UNCHANGED <<own, lk, fz, q, w, gh>>

\* In English: "After the commit the outer rollback's enforceDurableTipFloor
\*   may find the tip above the applied floor and run a nested rollback
\*   (its own bracket, on the same goroutine, while the outer bracket is
\*   still open) [R6], or not."
\* Literally: "pc of p is r_floor; either pc r_end, or (Nested) nest of p is
\*   1 and pc r_bump."
RFloor(p) ==
    /\ pc[p] = "r_floor"
    /\ \/ pc' = [pc EXCEPT ![p] = "r_end"]
          /\ UNCHANGED fz
       \/ pc' = [pc EXCEPT ![p] = "r_bump"]
          /\ fz' = [fz EXCEPT !.nest[p] = 1]
    /\ UNCHANGED <<own, lk, db, q, life, b, w, gh>>

\* In English: "On exit, under rewardPrecomputeMu: bump the generation
\*   again and end the bracket; the last rollback out queues the start-up
\*   precompute of the round in progress and compaction. Release the
\*   writer mutex."
\* Literally: "pc of p is r_end, pmu free; gen+1, active-1; when active
\*   becomes 0, q and pc are the queued forms for round k and compaction;
\*   p releases its locks; pc r_done."
REnd(p) ==
    /\ pc[p] = "r_end" /\ Free("pmu")
    /\ fz' = [fz EXCEPT !.gen = @ + 1, !.active = @ - 1, !.nest[p] = 0]
    /\ IF fz.nest[p] = 1
       THEN \* the nested bracket ends; the outer one is still open
            /\ pc' = [pc EXCEPT ![p] = "r_end"]
            /\ own' = own
            /\ UNCHANGED <<q, gh>>
       ELSE /\ own' = Released(p)
            /\ IF fz.active = 1
               THEN /\ q' = QCp(QRp(q, b.k))
                    /\ pc' = PcCp(PcRp([pc EXCEPT ![p] = "r_done"], b.k))
                    /\ gh' = SpawnGh(pc')
               ELSE /\ pc' = [pc EXCEPT ![p] = "r_done"]
                    /\ UNCHANGED <<q, gh>>
    /\ UNCHANGED <<lk, db, life, b, w>>

-----------------------------------------------------------------------------
(* Close [R8]; in the target, rewardjob.Runner.Close.                      *)

\* In English: "Close marks the ledger closed (markClosed, under
\*   rollbackMutex: a rollback in progress finishes first)."
\* Literally: "pc of cl is c_start; rbm free (RbSerial); closed true; pc
\*   c_wait."
CStart ==
    /\ pc["cl"] = "c_start"
    /\ \/ ~RbSerial
       \/ Free("rbm")
    /\ life' = [life EXCEPT !.closed = TRUE]
    /\ pc' = [pc EXCEPT !["cl"] = "c_wait"]
    /\ UNCHANGED <<own, lk, db, fz, q, b, w, gh>>

\* In English: "Close joins block processing and the subscribers (the
\*   rollbacks run on them), then clears pending work under
\*   rewardPrecomputeMu."
\* Literally: "pc of cl is c_wait, bnd done, every rollback done, pmu free;
\*   pending 0; pc c_join."
CWait ==
    /\ pc["cl"] = "c_wait"
    /\ pc["bnd"] = "b_done" /\ \A p \in RB : pc[p] = "r_done"
    /\ Free("pmu")
    /\ q' = [q EXCEPT !.pending = 0, !.rtSet = FALSE]
    /\ pc' = [pc EXCEPT !["cl"] = "c_join"]
    /\ UNCHANGED <<own, lk, db, fz, life, b, w, gh>>

\* In English: "Close joins the jobs: today both wait groups; in the
\*   target it cancels the runner's context and waits on its one group.
\*   Then storage may close."
\* Literally: "pc of cl is c_join; current: rpWG and cpWG are 0, dbClosed,
\*   c_done; target: ctxDone set and pc c_join2."
CJoin ==
    /\ pc["cl"] = "c_join"
    /\ IF Mode = "current"
       THEN /\ q.rpWG = 0 /\ q.cpWG = 0
            /\ life' = [life EXCEPT !.dbClosed = TRUE]
            /\ pc' = [pc EXCEPT !["cl"] = "c_done"]
       ELSE /\ life' = [life EXCEPT !.ctxDone = TRUE]
            /\ pc' = [pc EXCEPT !["cl"] = "c_join2"]
    /\ UNCHANGED <<own, lk, db, fz, q, b, w, gh>>

\* In English: "The runner's Close waits on its one wait group."
\* Literally: "pc of cl is c_join2 and rjWG is 0 (not waited for under the
\*   NoJoin mutation); dbClosed; c_done."
CJoin2 ==
    /\ pc["cl"] = "c_join2" /\ (q.rjWG = 0 \/ "NoJoin" \in Mut)
    /\ life' = [life EXCEPT !.dbClosed = TRUE]
    /\ pc' = [pc EXCEPT !["cl"] = "c_done"]
    /\ UNCHANGED <<own, lk, db, fz, q, b, w, gh>>

-----------------------------------------------------------------------------

\* In English: "Every goroutine has finished or, for the jobs, ended."
\* Literally: "bnd done, cl done, every rollback done, rp and cp idle or
\*   exited."
Terminated ==
    /\ pc["bnd"] = "b_done" /\ pc["cl"] = "c_done"
    /\ \A p \in RB : pc[p] = "r_done"
    /\ pc["rp"] \in {"off", "rp_exit"}
    /\ pc["cp"] \in {"off", "cp_exit"}

\* In English: "One step of some goroutine, or the final stutter."
\* Literally: "the disjunction of every action, or Terminated with vars
\*   unchanged."
Next ==
    \/ BFence \/ BOpen \/ BCommit \/ BAfter \/ RtRel
    \/ RpLoop \/ RpWait \/ RpGen0 \/ RpSnap \/ RpGen \/ RpChunk \/ RpLock
    \/ RpCheck \/ RpCommit \/ RpDefer
    \/ CpRun \/ CpLock \/ CpCheck \/ CpFin \/ CpWait
    \/ \E p \in RB : RStart(p) \/ RLockT(p) \/ RBump(p) \/ RTrunc(p)
                     \/ RFloor(p) \/ REnd(p)
    \/ CStart \/ CWait \/ CJoin \/ CJoin2
    \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* In English: "Every goroutine keeps taking steps while it can."
\* Literally: "weak fairness of each goroutine's actions."
FairSpec ==
    /\ Spec
    /\ WF_vars(BFence \/ BOpen \/ BCommit \/ BAfter)
    /\ WF_vars(RpLoop \/ RpWait \/ RpGen0 \/ RpSnap \/ RpGen \/ RpChunk
               \/ RpLock \/ RpCheck \/ RpCommit \/ RpDefer)
    /\ WF_vars(CpRun \/ CpLock \/ CpCheck \/ CpFin \/ CpWait)
    /\ \A p \in RB : WF_vars(RStart(p) \/ RLockT(p) \/ RBump(p)
                             \/ RTrunc(p) \/ RFloor(p) \/ REnd(p))
    /\ WF_vars(CStart \/ CWait \/ CJoin \/ CJoin2)

\* In English: "Rollback goroutines are interchangeable."
\* Literally: "the permutations of RB."
Perms == Permutations(RB)

-----------------------------------------------------------------------------
(* Properties.                                                             *)

\* In English: "The variables keep their shapes."
\* Literally: "pc maps goroutines to strings, own maps locks to owners,
\*   counters are naturals."
TypeOK ==
    /\ pc \in [Procs -> STRING]
    /\ own \in [Locks -> Procs \cup {"none"}]
    /\ fz.active \in Nat /\ q.rpWG \in 0..1 /\ q.cpWG \in 0..1
    /\ q.pending \in 0..R /\ q.rtRound \in 0..R

\* In English: "The lock goroutine p is waiting for, if any."
\* Literally: "the next JobLocks element at rp_lock/cp_lock, tem at
\*   r_lockT, wmu at r_bump, pmu at the steps that take it, else none."
Wants(p) ==
    CASE pc[p] \in {"rp_lock", "cp_lock"} -> JobLocks[lk[p] + 1]
      [] pc[p] = "r_start" /\ RbSerial -> "rbm"
      [] pc[p] = "c_start" /\ RbSerial -> "rbm"
      [] pc[p] = "r_lockT" -> "tem"
      [] pc[p] = "r_bump"  -> "wmu"
      [] pc[p] = "b_fence" -> "wmu"
      [] pc[p] \in {"b_after", "rp_loop", "cp_fin", "r_end", "c_wait",
                    "rp_defer"}
                           -> "pmu"
      [] OTHER             -> "none"

\* In English: "A goroutine waits for a lock only while holding locks
\*   earlier in the order."
\* Literally: "for every goroutine p wanting a lock l, every lock p owns
\*   has a smaller rank than l."
LockOrder ==
    \A p \in Procs :
        Wants(p) # "none" =>
            \A l \in Locks : own[l] = p => Rank[l] < Rank[Wants(p)]

\* In English: "No precompute write commits from inputs a rollback has
\*   changed since the round read them."
\* Literally: "the stale flag is false."
NoStaleWrite == ~gh.stale

\* In English: "A boundary uses only a precompute computed from the inputs
\*   it applies to."
\* Literally: "the staleUse flag is false."
ConsumeFresh == ~gh.staleUse

\* In English: "No precompute write for a round commits between its
\*   boundary's fence bump and its commit. Today's code does not have
\*   this: a round resolved after the bump loads the new fence."
\* Literally: "the inBnd flag is false."
NoWriteInBoundary == ~gh.inBnd

\* In English: "No precompute write commits once the fence has moved since
\*   its round loaded it: the stale-job class the fence exists for."
\* Literally: "the fenceMoved flag is false."
FenceHeld == ~gh.fenceMoved

\* In English: "No background write commits while a rollback is active."
\* Literally: "the inRb flag is false."
NoWriteWhileRollback == ~gh.inRb

\* In English: "No background write commits after Close returned."
\* Literally: "the late flag is false."
NoWriteAfterClose == ~gh.late

\* In English: "The target checks, at every write, exactly the fences
\*   today's code checks there."
\* Literally: "the mismatch flag is false."
GuardsMatchToday == ~gh.mismatch

\* In English: "Once Close returned, no job goroutine is running."
\* Literally: "cl at c_done implies rp and cp idle or exited."
CloseJoins ==
    pc["cl"] = "c_done" =>
        pc["rp"] \in {"off", "rp_exit"} /\ pc["cp"] \in {"off", "cp_exit"}

\* In English: "Probe: never one boundary using a precompute and another
\*   computing inline. Expected to fail: both outcomes are reachable."
\* Literally: "there are no rounds r1, r2 consumed pre and inline."
NotBothKinds ==
    ~(\E r1, r2 \in 1..R : db.consumed[r1] = "pre"
                           /\ db.consumed[r2] = "inline")

\* In English: "Liveness: everything ends."
\* Literally: "eventually always Terminated."
Terminates == <>[]Terminated

\* In English: "Liveness: a queued round is taken by the worker unless
\*   the ledger closes."
\* Literally: "always, pending non-zero leads to pending zero."
PendingServed == [](q.pending # 0 => <>(q.pending = 0))

\* In English: "In the target no job goroutine is ever started by a commit
\*   callback or a rollback bracket: they only enqueue on the runner's
\*   goroutines, which exist from Start."
\* Literally: "in target mode the spawn flag is false."
EnqueueNotRun == Mode = "target" => ~gh.spawn

\* In English: "A deferred retry is queued only while no rollback is active
\*   and the generation is the one the round captured (an abandoned
\*   generation never reinstalls work)."
\* Literally: "the staleRel flag is false."
RetryFresh == ~gh.staleRel

\* In English: "The state predicates a Probe config can ask about. Each is a
\*   state of the job a test may want to put the code in."
\* Literally: "a set of names."
ProbeNames ==
    {"", "RunPend", "RunPendRetry", "RunNoPendRetry", "RetryIdle", "MidRound",
     "RunIdleWorker", "ActiveMidTrunc", "ActiveIdle", "GenEvenActive",
     "GenOddIdle", "GenAdvanced", "RetryStale", "CompactBusyNoWorker",
     "CompactAgain", "PendingOnly", "ClosedWhileActive"}

ASSUME Probe \in ProbeNames

\* In English: "The state predicate named by Probe."
\* Literally: "a CASE over the probe name."
ProbePred ==
    CASE Probe = "RunPend" -> q.running /\ q.pending # 0
      [] Probe = "RunPendRetry" -> q.running /\ q.pending # 0 /\ q.rtSet
      [] Probe = "RunNoPendRetry" -> q.running /\ q.pending = 0 /\ q.rtSet
      [] Probe = "RetryIdle" -> q.rtSet /\ ~q.running
      [] Probe = "MidRound" ->
            q.running /\ q.pending = 0
            /\ pc["rp"] \in {"rp_snap", "rp_gen", "rp_gen0", "rp_chunk",
                             "rp_lock", "rp_check", "rp_commit"}
      [] Probe = "RunIdleWorker" ->
            q.running /\ pc["rp"] \in {"off", "rp_wait"} /\ ~q.sig
      [] Probe = "ActiveMidTrunc" ->
            fz.active > 0 /\ \E p \in RB : pc[p] = "r_trunc"
      [] Probe = "ActiveIdle" ->
            fz.active > 0
            /\ \A p \in RB : pc[p] \in {"r_start", "r_done", "r_lockT"}
      [] Probe = "GenEvenActive" -> fz.gen % 2 = 0 /\ fz.active > 0
      [] Probe = "GenOddIdle" -> fz.gen % 2 = 1 /\ fz.active = 0
      [] Probe = "GenAdvanced" -> fz.gen >= 2 /\ fz.active = 0
      [] Probe = "RetryStale" ->
            q.rtSet /\ (q.rtGen # fz.gen \/ fz.active > 0)
      [] Probe = "CompactBusyNoWorker" ->
            q.cpBusy /\ pc["cp"] = "off"
      [] Probe = "CompactAgain" -> q.cpBusy /\ q.cpAgain
      [] Probe = "PendingOnly" -> q.pending # 0 /\ ~q.running
      [] Probe = "ClosedWhileActive" -> life.closed /\ fz.active > 0
      [] OTHER -> FALSE

\* In English: "Reachability probe: the predicate named by Probe never
\*   holds. A *Bug config that fails it shows the state is reachable (the
\*   trace is how); a pass config shows it is not."
\* Literally: "not ProbePred."
ProbeUnreached == ~ProbePred
=============================================================================
