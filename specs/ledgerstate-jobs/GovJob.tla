------------------------------ MODULE GovJob ------------------------------
(***************************************************************************)
(* The deferred ratification job of Dingo's LedgerState: started from a   *)
(* boundary's commit callback, decided on a pinned read, written by its    *)
(* own transaction or by the next boundary, dropped by a rollback that    *)
(* removes its boundary, retried after a rollback, joined by Close.       *)
(* Mode = "current" is the code at 9c3aae104; Mode = "target" is the plan's *)
(* govjob.Runner.                                                         *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/ratification_deferred.go):               *)
(*   [G1] deferBoundaryJob 76-133: the boundary transaction saves the     *)
(*        pending record with ID = ratificationSeq.Add(1) (86); its       *)
(*        AfterCommit (101) pins a read, then under ratificationMu        *)
(*        settles the previous job, publishes this one, reads ls.closed   *)
(*        and, if open, ratificationWG.Add(1); after unlocking it starts  *)
(*        the job goroutine (125). Registered from chainsync.go 10427.    *)
(*   [G2] runRatificationJob 135-181: decide on the pinned read, close    *)
(*        decided under ratificationMu, then applyRatificationJob.        *)
(*   [G3] applyRatificationJob 184-222: under ratificationMu skip if      *)
(*        applying, not the current job, or closed; then hold             *)
(*        rewardPrecomputeWriteMu, skip while a rollback is active, and   *)
(*        write in a transaction of its own; writeRatificationDecision-   *)
(*        WithOptions 238-260 calls epochengine ApplyDecidedRatification  *)
(*        (ratification.go 127-166: load the record, return unless it is  *)
(*        this job's, write marks, delete the record) and registers       *)
(*        AfterCommit(job.settle) (258).                                  *)
(*   [G4] consumePendingRatificationWithOptions 267-300 (chainsync.go     *)
(*        9823), first in the next boundary's transaction: load the       *)
(*        record; a record without the matching published job fails the   *)
(*        boundary ("has no job; restart"); wait for decided or Close;    *)
(*        write the decision through the same ApplyDecidedRatification.   *)
(*        The boundary takes rewardPrecomputeWriteMu only for its fence   *)
(*        bump before the transaction (state.go 8707), not across it.     *)
(*   [G5] discardPendingRatificationAfterSlot 393-413: a rollback that     *)
(*        removes the job's boundary registers an AfterCommit that clears *)
(*        the published job and settles it; the record goes with the      *)
(*        set's journal.                                                  *)
(*   [G6] retryRatificationApply 416-431, deferred by the rollback        *)
(*        bracket (state.go 4872): a decided job is re-applied by         *)
(*        go applyRatificationJob (430), a goroutine in no wait group.    *)
(*   [G7] state.go Close: closed = true (3604), block processing joined   *)
(*        with a deadline (3700-3717), subscribers joined (3784-3810),    *)
(*        ratificationWG.Wait (3856) without ratificationMu.              *)
(*                                                                         *)
(* Plan (target): ~/Code rules.md "Goroutines" rule 2: the commit         *)
(* callback and the rollback enqueue work on govjob.Runner, whose one     *)
(* goroutine (started in Start, joined in Close) runs it; the job keeps   *)
(* today's checks (published job, closed, rollback active, record ID).    *)
(*                                                                         *)
(* Abstracted: decide always succeeds; reads in a write transaction see   *)
(* the latest committed state (the set's unpinned readers merge every     *)
(* committed batch, utxo_set.go 573-587); with Badger's conflict          *)
(* detection instead, the same interleaving makes the later commit fail.  *)
(* A rollback removes at most the latest boundary, once. It may commit    *)
(* before a boundary's transaction or, with RolloverRB, between a         *)
(* boundary's commit and the end of its commit callback (the gather lock  *)
(* is held only while gathering, state.go 6942-6975, and the rollover     *)
(* takes no lock a peer rollback takes; M-BOUNDARY F-B1); it is not       *)
(* overlapped with the transaction itself. The fence bump's own effect on *)
(* precompute is RewardJob's. rewardPrecomputeWriteMu is the only lock    *)
(* held across                                                            *)
(* steps; ratificationMu sections are single steps.                       *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,          \* "current" or "target"
    Mut,           \* mutations of the target
    K,             \* boundaries
    RB,            \* rollback goroutines, one rollback each (symmetric)
    DropRollback,  \* TRUE: one rollback may remove the latest boundary
    DrainTimeout,  \* TRUE: Close's block-processing join may time out
    RolloverRB,    \* TRUE: a rollback may land during a rollover (F-B1)
    Wk             \* model value: the runner's goroutine (target)

ASSUME RolloverRB \in BOOLEAN
ASSUME Mode \in {"current", "target"}
ASSUME Mut \subseteq {"SpawnFromCallback", "NoRecordCheck"}

\* In English: "Job IDs: one per boundary, one more for a boundary redone
\*   after the rollback removed it."
\* Literally: "1 .. K, plus one when DropRollback."
Ids == 1 .. (K + IF DropRollback THEN 1 ELSE 0)

\* In English: "Who can run a job's steps: today a goroutine per job and a
\*   retry goroutine per rollback; in the target the runner's goroutine."
\* Literally: "the union of Ids, RB and {Wk}."
Actors == Ids \cup RB \cup {Wk}

\* In English: "Does the commit callback start the job goroutine itself?
\*   Today, and under the mutation that keeps it in the target."
\* Literally: "Mode is current or SpawnFromCallback is in Mut."
CbSpawns == Mode = "current" \/ "SpawnFromCallback" \in Mut

VARIABLES
    pc,     \* bnd, cl and rollback goroutines -> label
    pa,     \* actor -> label ("idle" before it starts, "exit" after)
    aj,     \* actor -> job ID it is working on
    ar,     \* actor -> its transaction read this job's record
    wmu,    \* rewardPrecomputeWriteMu: owning actor or 0
    st,     \* durable: ratRec, applied, saved, dropped
    jb,     \* in-memory: seq, ratJob, decided, settled, applying
    bd,     \* the boundary goroutine: k, job, read, cbClosed and per-
            \* boundary undo data prevRec, app, prevJob, idOf
    life,   \* closed, ctxDone, dbClosed, jWG, active, dropUsed
    tq,     \* the runner's task queue (target)
    gh      \* ghost flags

vars == <<pc, pa, aj, ar, wmu, st, jb, bd, life, tq, gh>>

Init ==
    /\ pc = [p \in {"bnd", "cl"} \cup RB |->
               CASE p = "bnd" -> "b_fence"
                 [] p = "cl"  -> "c_start"
                 [] OTHER     -> "r_start"]
    /\ pa = [a \in Actors |-> IF a = Wk /\ Mode = "target" THEN "w_next"
                              ELSE "idle"]
    /\ aj = [a \in Actors |-> 0]
    /\ ar = [a \in Actors |-> FALSE]
    /\ wmu = 0
    /\ st = [ratRec |-> 0, applied |-> [i \in Ids |-> 0],
             saved |-> {}, dropped |-> [i \in Ids |-> FALSE]]
    /\ jb = [seq |-> 0, ratJob |-> 0,
             decided |-> [i \in Ids |-> FALSE],
             settled |-> [i \in Ids |-> FALSE],
             applying |-> [i \in Ids |-> FALSE]]
    /\ bd = [k |-> 1, job |-> 0, read |-> FALSE, cbClosed |-> FALSE,
             rm |-> FALSE,
             prevRec |-> [x \in 1..K |-> 0], app |-> [x \in 1..K |-> FALSE],
             prevJob |-> [x \in 1..K |-> 0], idOf |-> [x \in 1..K |-> 0]]
    /\ life = [closed |-> FALSE, ctxDone |-> FALSE, dbClosed |-> FALSE,
               jWG |-> 0, active |-> 0, dropUsed |-> FALSE]
    /\ tq = <<>>
    /\ gh = [double |-> FALSE, late |-> FALSE, bndErr |-> FALSE]

-----------------------------------------------------------------------------
(* The boundary goroutine.                                                 *)

\* In English: "The fence bump under rewardPrecomputeWriteMu before the
\*   transaction; stop once closed or past the last boundary."
\* Literally: "pc of bnd is b_fence; closed or k > K -> b_done; else wmu
\*   free and pc b_open."
BFence ==
    /\ pc["bnd"] = "b_fence"
    /\ IF life.closed \/ bd.k > K
       THEN pc' = [pc EXCEPT !["bnd"] = "b_done"]
       ELSE wmu = 0 /\ pc' = [pc EXCEPT !["bnd"] = "b_open"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, life, tq, gh>>

\* In English: "Load the pending record; with none, go on to save this
\*   boundary's; with one, it must belong to the published job, or the
\*   boundary fails [G4]."
\* Literally: "pc of bnd is b_open; ratRec 0 -> b_commit; else job takes
\*   ratJob, and a missing or different job sets bndErr and b_done, else
\*   b_wait."
BOpen ==
    /\ pc["bnd"] = "b_open"
    /\ bd' = [bd EXCEPT !.job = jb.ratJob, !.read = FALSE]
    /\ IF st.ratRec = 0
       THEN /\ pc' = [pc EXCEPT !["bnd"] = "b_commit"]
            /\ UNCHANGED gh
       ELSE IF jb.ratJob = 0 \/ jb.ratJob # st.ratRec
       THEN /\ gh' = [gh EXCEPT !.bndErr = TRUE]
            /\ pc' = [pc EXCEPT !["bnd"] = "b_done"]
       ELSE /\ pc' = [pc EXCEPT !["bnd"] = "b_wait"]
            /\ UNCHANGED gh
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, life, tq>>

\* In English: "Wait for the job to decide, or for Close."
\* Literally: "pc of bnd is b_wait; decided -> b_read; closed -> b_done."
BWait ==
    /\ pc["bnd"] = "b_wait"
    /\ \/ jb.decided[bd.job] /\ pc' = [pc EXCEPT !["bnd"] = "b_read"]
       \/ life.closed /\ pc' = [pc EXCEPT !["bnd"] = "b_done"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, life, tq, gh>>

\* In English: "ApplyDecidedRatification in the boundary transaction reads
\*   whether the record is still this job's."
\* Literally: "pc of bnd is b_read; read is ratRec = job; pc b_commit."
BRead ==
    /\ pc["bnd"] = "b_read"
    /\ bd' = [bd EXCEPT !.read = (st.ratRec = bd.job)]
    /\ pc' = [pc EXCEPT !["bnd"] = "b_commit"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, life, tq, gh>>

\* In English: "The boundary commits: it writes the previous decision if
\*   its read found the record, and saves its own record under a fresh ID;
\*   what it replaced is kept so a rollback can undo it."
\* Literally: "pc of bnd is b_commit; with n = seq + 1: seq is n; applied
\*   of job grows when read (double flagged if it was already applied);
\*   ratRec is n; n is saved; the undo data of k are recorded."
BCommit ==
    /\ pc["bnd"] = "b_commit"
    /\ LET n == jb.seq + 1 IN
       /\ jb' = [jb EXCEPT !.seq = n]
       /\ st' = [st EXCEPT !.ratRec = n, !.saved = @ \cup {n},
                    !.applied = IF bd.read
                                THEN [@ EXCEPT ![bd.job] = @ + 1] ELSE @]
       /\ gh' = [gh EXCEPT !.double = @ \/ (bd.read
                                            /\ st.applied[bd.job] > 0)]
       /\ bd' = [bd EXCEPT !.prevRec[bd.k] = st.ratRec,
                           !.app[bd.k] = bd.read,
                           !.prevJob[bd.k] = bd.job,
                           !.idOf[bd.k] = n]
    /\ pc' = [pc EXCEPT !["bnd"] = "b_cb1"]
    /\ UNCHANGED <<pa, aj, ar, wmu, life, tq>>

\* In English: "The commit callback, under ratificationMu: settle the
\*   previous job, publish this one, and read closed. In the target it
\*   enqueues the job on the runner instead (the runner refuses after
\*   Close)."
\* Literally: "pc of bnd is b_cb1; the published job is settled and
\*   replaced by idOf[k]; cbClosed is closed; unless the callback spawns,
\*   the run task is appended if open; pc b_cb2."
BCb1 ==
    /\ pc["bnd"] = "b_cb1"
    /\ LET n == bd.idOf[bd.k] IN
       /\ jb' = [jb EXCEPT !.ratJob = n,
                    !.settled = IF jb.ratJob # 0
                                THEN [@ EXCEPT ![jb.ratJob] = TRUE] ELSE @]
       /\ bd' = [bd EXCEPT !.cbClosed = life.closed]
       /\ tq' = IF ~CbSpawns /\ ~life.closed
                THEN Append(tq, [k |-> "run", i |-> n]) ELSE tq
    /\ pc' = [pc EXCEPT !["bnd"] = "b_cb2"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, life, gh>>

\* In English: "The callback joins ratificationWG and starts the job
\*   goroutine (when it spawns and saw the ledger open); the boundary goes
\*   on. The Add is in the same ratificationMu section as the closed read
\*   in the code, but Close takes no ratificationMu before its Wait, so
\*   the two are separate steps here."
\* Literally: "pc of bnd is b_cb2; when CbSpawns and not cbClosed the
\*   actor idOf[k] starts at j_decide on its own job and, today, jWG
\*   grows; k grows; b_fence."
BCb2 ==
    /\ pc["bnd"] = "b_cb2"
    /\ LET n == bd.idOf[bd.k] IN
       IF CbSpawns /\ ~bd.cbClosed
       THEN /\ pa' = [pa EXCEPT ![n] = "j_decide"]
            /\ aj' = [aj EXCEPT ![n] = n]
            /\ life' = IF Mode = "current"
                       THEN [life EXCEPT !.jWG = @ + 1] ELSE life
       ELSE UNCHANGED <<pa, aj, life>>
    /\ bd' = [bd EXCEPT !.k = IF bd.rm THEN bd.k ELSE bd.k + 1,
                        !.rm = FALSE]
    /\ pc' = [pc EXCEPT !["bnd"] = "b_fence"]
    /\ UNCHANGED <<ar, wmu, st, jb, tq, gh>>

-----------------------------------------------------------------------------
(* Job steps, run by a job goroutine, a retry goroutine or the runner.    *)

\* In English: "Where an actor goes when its job ends: a job goroutine
\*   leaves today's wait group and exits, a retry goroutine exits, the
\*   runner's goroutine takes its next task."
\* Literally: "a pair of the new pa and life for actor a."
EndJob(a) ==
    /\ pa' = [pa EXCEPT ![a] = IF a = Wk THEN "w_next" ELSE "exit"]
    /\ life' = IF a \in Ids /\ Mode = "current"
               THEN [life EXCEPT !.jWG = @ - 1] ELSE life

\* In English: "Decide, and close decided under ratificationMu [G2]."
\* Literally: "pa of a is j_decide; decided of aj[a] true; pa j_apply."
JDecide(a) ==
    /\ pa[a] = "j_decide"
    /\ jb' = [jb EXCEPT !.decided[aj[a]] = TRUE]
    /\ pa' = [pa EXCEPT ![a] = "j_apply"]
    /\ UNCHANGED <<pc, aj, ar, wmu, st, bd, life, tq, gh>>

\* In English: "Under ratificationMu: stop if another actor is applying
\*   this job, it is no longer the published job, or the ledger is closed;
\*   else mark it applying [G3]."
\* Literally: "pa of a is j_apply; the skip condition ends the job; else
\*   applying of i is true and pa j_lockw."
JApply(a) ==
    /\ pa[a] = "j_apply"
    /\ LET i == aj[a] IN
       IF jb.applying[i] \/ jb.ratJob # i \/ life.closed
       THEN EndJob(a) /\ UNCHANGED jb
       ELSE /\ jb' = [jb EXCEPT !.applying[i] = TRUE]
            /\ pa' = [pa EXCEPT ![a] = "j_lockw"]
            /\ UNCHANGED life
    /\ UNCHANGED <<pc, aj, ar, wmu, st, bd, tq, gh>>

\* In English: "Take rewardPrecomputeWriteMu."
\* Literally: "pa of a is j_lockw and wmu is 0; wmu is a; pa j_active."
JLockW(a) ==
    /\ pa[a] = "j_lockw" /\ wmu = 0
    /\ wmu' = a
    /\ pa' = [pa EXCEPT ![a] = "j_active"]
    /\ UNCHANGED <<pc, aj, ar, st, jb, bd, life, tq, gh>>

\* In English: "Skip while a rollback is active; else the write
\*   transaction reads whether the record is this job's (the mutation
\*   skips that check)."
\* Literally: "pa of a is j_active; active non-zero -> wmu 0, j_done;
\*   else ar[a] is ratRec = aj[a] (TRUE under NoRecordCheck), j_commit."
JActive(a) ==
    /\ pa[a] = "j_active"
    /\ IF life.active # 0
       THEN /\ wmu' = 0 /\ pa' = [pa EXCEPT ![a] = "j_done"]
            /\ UNCHANGED ar
       ELSE /\ ar' = [ar EXCEPT ![a] = "NoRecordCheck" \in Mut
                                       \/ st.ratRec = aj[a]]
            /\ pa' = [pa EXCEPT ![a] = "j_commit"] /\ UNCHANGED wmu
    /\ UNCHANGED <<pc, aj, st, jb, bd, life, tq, gh>>

\* In English: "Commit: if the read found the record, write the decision
\*   and delete the record, and settle on commit; release the lock."
\* Literally: "pa of a is j_commit; when ar[a], applied of i grows (double
\*   flagged if already applied), ratRec is 0, settled of i true, late
\*   flagged after Close; wmu 0; pa j_done."
JCommit(a) ==
    /\ pa[a] = "j_commit"
    /\ LET i == aj[a] IN
       IF ar[a]
       THEN /\ st' = [st EXCEPT !.applied[i] = @ + 1, !.ratRec = 0]
            /\ jb' = [jb EXCEPT !.settled[i] = TRUE]
            /\ gh' = [gh EXCEPT !.double = @ \/ st.applied[i] > 0,
                                !.late = @ \/ life.dbClosed]
       ELSE UNCHANGED <<st, jb, gh>>
    /\ wmu' = 0
    /\ pa' = [pa EXCEPT ![a] = "j_done"]
    /\ UNCHANGED <<pc, aj, ar, bd, life, tq>>

\* In English: "Under ratificationMu clear applying, and end the job."
\* Literally: "pa of a is j_done; applying of aj[a] false; EndJob(a)."
JDone(a) ==
    /\ pa[a] = "j_done"
    /\ jb' = [jb EXCEPT !.applying[aj[a]] = FALSE]
    /\ EndJob(a)
    /\ UNCHANGED <<pc, aj, ar, wmu, st, bd, tq, gh>>

\* In English: "The runner's goroutine takes the next task, or exits once
\*   its context is cancelled."
\* Literally: "pa of Wk is w_next; ctxDone -> exit; else a non-empty tq
\*   gives its head: aj is its job, pa j_decide for run, j_apply for retry."
WNext ==
    /\ pa[Wk] = "w_next"
    /\ IF life.ctxDone
       THEN /\ pa' = [pa EXCEPT ![Wk] = "exit"]
            /\ UNCHANGED <<aj, tq>>
       ELSE /\ tq # <<>>
            /\ aj' = [aj EXCEPT ![Wk] = Head(tq).i]
            /\ pa' = [pa EXCEPT ![Wk] = IF Head(tq).k = "run"
                                        THEN "j_decide" ELSE "j_apply"]
            /\ tq' = Tail(tq)
    /\ UNCHANGED <<pc, ar, wmu, st, jb, bd, life, gh>>

-----------------------------------------------------------------------------
(* Rollbacks.                                                              *)

\* In English: "The rollover's progress points at which a rollback's
\*   truncation may commit: before the boundary's transaction (the fence
\*   point, or after the loop ended), and, when a rollback may land during
\*   a rollover, between the boundary's commit and the end of its commit
\*   callback. The gather lock is held only while gathering, so nothing
\*   keeps the truncation out of those windows (F-B1); it does not
\*   overlap the transaction itself in this model."
\* Literally: "the pc values of bnd that allow a truncation."
TruncAt == IF RolloverRB THEN {"b_fence", "b_done", "b_cb1", "b_cb2"}
           ELSE {"b_fence", "b_done"}

\* In English: "The latest boundary whose transaction committed: the one
\*   committing now while its callback is pending, else the one before
\*   the next."
\* Literally: "k at b_cb1 or b_cb2, else k - 1."
Latest == IF pc["bnd"] \in {"b_cb1", "b_cb2"} THEN bd.k ELSE bd.k - 1

\* In English: "A rollback starts, unless closed; without RolloverRB only
\*   between boundaries."
\* Literally: "pc of p is r_start and (RolloverRB or bnd is at b_fence or
\*   b_done); closed -> r_done, else r_bump."
RStart(p) ==
    /\ pc[p] = "r_start"
    /\ RolloverRB \/ pc["bnd"] \in {"b_fence", "b_done"}
    /\ pc' = [pc EXCEPT ![p] = IF life.closed THEN "r_done" ELSE "r_bump"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, life, tq, gh>>

\* In English: "Under rewardPrecomputeWriteMu mark a rollback active."
\* Literally: "pc of p is r_bump and wmu 0; active grows; r_trunc."
RBump(p) ==
    /\ pc[p] = "r_bump" /\ wmu = 0
    /\ life' = [life EXCEPT !.active = @ + 1]
    /\ pc' = [pc EXCEPT ![p] = "r_trunc"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, tq, gh>>

\* In English: "The truncation commits at a point of TruncAt. Either it
\*   stays inside the epoch (nothing here changes), or, once, it removes
\*   the latest committed boundary L: the record returns to what L
\*   replaced, L's write of the previous decision and any write of L's own
\*   decision are undone, L's record is gone, and the block goroutine
\*   redoes L. Its commit callback [G5] clears and settles the published
\*   job only if it is L's job, and the job it captured is the one
\*   published when the truncation transaction was built, which with a
\*   rollover in progress can precede the publish: then (stale) the
\*   dropped job stays published. If L's commit callback has not run yet,
\*   it still runs afterwards and publishes and starts L's job."
\* Literally: "pc of p is r_trunc and bnd at a TruncAt point; either pc
\*   r_end with the state unchanged, or, when the drop is allowed, with
\*   L = Latest and c = idOf[L] (bnd not at b_done): ratRec, applied, dropped reverted,
\*   dropUsed true; ratJob = c is cleared and c settled unless stale (only
\*   under RolloverRB); at b_cb1 or b_cb2 k stays and rm is set so the
\*   callback does not advance it, else k = L; pc r_end."
RTrunc(p) ==
    /\ pc[p] = "r_trunc" /\ pc["bnd"] \in TruncAt
    /\ pc' = [pc EXCEPT ![p] = "r_end"]
    /\ \/ UNCHANGED <<st, jb, bd, life>>
       \/ /\ DropRollback /\ ~life.dropUsed /\ Latest >= 1
          /\ pc["bnd"] # "b_done"
          /\ LET L == Latest
                 c == bd.idOf[L]
                 inCb == pc["bnd"] \in {"b_cb1", "b_cb2"} IN
             /\ st' = [st EXCEPT
                        !.ratRec = bd.prevRec[L],
                        !.dropped[c] = TRUE,
                        !.applied = [i \in Ids |->
                            IF i = c THEN 0
                            ELSE IF bd.app[L] /\ i = bd.prevJob[L]
                            THEN @[i] - 1 ELSE @[i]]]
             /\ \E stale \in (IF RolloverRB THEN BOOLEAN ELSE {FALSE}) :
                  jb' = IF jb.ratJob = c /\ ~stale
                        THEN [jb EXCEPT !.ratJob = 0, !.settled[c] = TRUE]
                        ELSE jb
             /\ bd' = IF inCb THEN [bd EXCEPT !.rm = TRUE]
                      ELSE [bd EXCEPT !.k = L]
          /\ life' = [life EXCEPT !.dropUsed = TRUE]
    /\ UNCHANGED <<pa, aj, ar, wmu, tq, gh>>

\* In English: "End the bracket, then retry a decided published job [G6]:
\*   today with a new untracked goroutine, in the target as a task on the
\*   runner (refused after Close)."
\* Literally: "pc of p is r_end; active shrinks; with j = ratJob decided:
\*   current -> actor p starts at j_apply on j; target -> a retry task is
\*   appended if open; pc r_done."
REnd(p) ==
    /\ pc[p] = "r_end"
    /\ life' = [life EXCEPT !.active = @ - 1]
    /\ LET j == jb.ratJob IN
       IF j # 0 /\ jb.decided[j]
       THEN IF Mode = "current"
            THEN /\ pa' = [pa EXCEPT ![p] = "j_apply"]
                 /\ aj' = [aj EXCEPT ![p] = j]
                 /\ UNCHANGED tq
            ELSE /\ tq' = IF life.closed THEN tq
                          ELSE Append(tq, [k |-> "retry", i |-> j])
                 /\ UNCHANGED <<pa, aj>>
       ELSE UNCHANGED <<pa, aj, tq>>
    /\ pc' = [pc EXCEPT ![p] = "r_done"]
    /\ UNCHANGED <<ar, wmu, st, jb, bd, gh>>

-----------------------------------------------------------------------------
(* Close [G7].                                                             *)

\* In English: "Close marks the ledger closed."
\* Literally: "pc of cl is c_start; closed; c_wait."
CStart ==
    /\ pc["cl"] = "c_start"
    /\ life' = [life EXCEPT !.closed = TRUE]
    /\ pc' = [pc EXCEPT !["cl"] = "c_wait"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, tq, gh>>

\* In English: "Close joins block processing, unless its deadline expires,
\*   and the subscribers that run rollbacks."
\* Literally: "pc of cl is c_wait; bnd done or DrainTimeout; every
\*   rollback done; pc c_join."
CWait ==
    /\ pc["cl"] = "c_wait"
    /\ pc["bnd"] = "b_done" \/ DrainTimeout
    /\ \A p \in RB : pc[p] = "r_done"
    /\ pc' = [pc EXCEPT !["cl"] = "c_join"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, life, tq, gh>>

\* In English: "Close joins the jobs: today ratificationWG.Wait, without
\*   ratificationMu; in the target it cancels the runner's context and
\*   waits for its goroutine. Then storage may close."
\* Literally: "pc of cl is c_join; current: jWG 0, dbClosed, c_done;
\*   target: ctxDone, c_join2."
CJoin ==
    /\ pc["cl"] = "c_join"
    /\ IF Mode = "current"
       THEN /\ life.jWG = 0
            /\ life' = [life EXCEPT !.dbClosed = TRUE]
            /\ pc' = [pc EXCEPT !["cl"] = "c_done"]
       ELSE /\ life' = [life EXCEPT !.ctxDone = TRUE]
            /\ pc' = [pc EXCEPT !["cl"] = "c_join2"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, tq, gh>>

\* In English: "The runner's Close waits for its goroutine to exit."
\* Literally: "pc of cl is c_join2 and Wk has exited; dbClosed; c_done."
CJoin2 ==
    /\ pc["cl"] = "c_join2" /\ pa[Wk] = "exit"
    /\ life' = [life EXCEPT !.dbClosed = TRUE]
    /\ pc' = [pc EXCEPT !["cl"] = "c_done"]
    /\ UNCHANGED <<pa, aj, ar, wmu, st, jb, bd, tq, gh>>

-----------------------------------------------------------------------------

\* In English: "Every goroutine has finished."
\* Literally: "bnd and cl done, every rollback done, every actor idle or
\*   exited."
Terminated ==
    /\ pc["bnd"] = "b_done" /\ pc["cl"] = "c_done"
    /\ \A p \in RB : pc[p] = "r_done"
    /\ \A a \in Actors : pa[a] \in {"idle", "exit"}

\* In English: "One actor's job step."
\* Literally: "the disjunction of the job actions of a."
JobStep(a) == JDecide(a) \/ JApply(a) \/ JLockW(a) \/ JActive(a)
              \/ JCommit(a) \/ JDone(a)

Next ==
    \/ BFence \/ BOpen \/ BWait \/ BRead \/ BCommit \/ BCb1 \/ BCb2
    \/ \E a \in Actors : JobStep(a)
    \/ WNext
    \/ \E p \in RB : RStart(p) \/ RBump(p) \/ RTrunc(p)
                     \/ REnd(p)
    \/ CStart \/ CWait \/ CJoin \/ CJoin2
    \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* In English: "Every goroutine keeps taking steps while it can."
\* Literally: "weak fairness of each goroutine's actions."
FairSpec ==
    /\ Spec
    /\ WF_vars(BFence \/ BOpen \/ BWait \/ BRead \/ BCommit \/ BCb1 \/ BCb2)
    /\ \A a \in Actors : WF_vars(JobStep(a))
    /\ WF_vars(WNext)
    /\ \A p \in RB : WF_vars(RStart(p) \/ RBump(p) \/ RTrunc(p)
                             \/ REnd(p))
    /\ WF_vars(CStart \/ CWait \/ CJoin \/ CJoin2)

\* In English: "Rollback goroutines are interchangeable."
\* Literally: "the permutations of RB."
Perms == Permutations(RB)

-----------------------------------------------------------------------------
(* Properties.                                                             *)

\* In English: "Shapes of the main variables."
\* Literally: "wmu is an actor or 0; ratRec is 0 or an ID; counters are
\*   naturals."
TypeOK ==
    /\ wmu \in Actors \cup {0}
    /\ st.ratRec \in {0} \cup Ids
    /\ life.jWG \in Nat /\ life.active \in Nat

\* In English: "Each boundary's decision is written at most once."
\* Literally: "the double flag is false."
RatifyOnce == ~gh.double

\* In English: "Every saved record is still pending, was written, or was
\*   removed with its boundary."
\* Literally: "for every saved ID i, ratRec is i, applied of i is
\*   positive, or i is dropped."
NoLostRecord ==
    \A i \in st.saved :
        st.ratRec = i \/ st.applied[i] > 0 \/ st.dropped[i]

\* In English: "A settled job's decision is durable, or its boundary is
\*   gone, or a rollback removed the boundary that wrote it and its record
\*   is pending again with no published job (what WaitEpochBoundaryJob
\*   promises, with the rollback case it does not see)."
\* Literally: "settled of i implies applied of i positive, or dropped, or
\*   ratRec is i and ratJob is 0."
SettledDurable ==
    \A i \in Ids :
        jb.settled[i] =>
            \/ st.applied[i] > 0 \/ st.dropped[i]
            \/ (st.ratRec = i /\ jb.ratJob = 0)

\* In English: "No boundary fails because the pending record has no
\*   published job."
\* Literally: "the bndErr flag is false."
NoOrphanRecord == ~gh.bndErr

\* In English: "A dropped boundary's decision is never written: the job
\*   whose fence (published job, record ID) moved does not write."
\* Literally: "dropped of i implies applied of i is 0."
NoApplyDropped == \A i \in Ids : st.dropped[i] => st.applied[i] = 0

\* In English: "No job write commits after Close returned."
\* Literally: "the late flag is false."
NoWriteAfterClose == ~gh.late

\* In English: "Once Close returned, no job goroutine runs."
\* Literally: "cl at c_done implies every actor idle or exited."
CloseJoins ==
    pc["cl"] = "c_done" => \A a \in Actors : pa[a] \in {"idle", "exit"}

\* In English: "Once Close returned, no job goroutine started by a commit
\*   callback runs (retry goroutines left out)."
\* Literally: "cl at c_done implies every ID actor idle or exited."
CloseJoinsJobs ==
    pc["cl"] = "c_done" => \A i \in Ids : pa[i] \in {"idle", "exit"}

\* In English: "Liveness: everything ends."
\* Literally: "eventually always Terminated."
Terminates == <>[]Terminated
=============================================================================
