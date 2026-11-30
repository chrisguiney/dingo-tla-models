---------------------------- MODULE HdrEra ----------------------------
(***************************************************************************)
(* Hard-fork trigger evaluation of Dingo's LedgerState: transitionInfo,    *)
(* its two background evaluations and Close. One spec checks the code at   *)
(* 9c3aae104 (Mode = "current") and the refactor plan's era.Book           *)
(* (Mode = "target": era.Book owns both goroutines and joins them).        *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/state.go):                                *)
(*  [E1] 11458-11509 queueProtocolVersionBumpEvaluation: snapshot under    *)
(*       the caller's ls.Lock, one evaluation in flight (protocolVersion   *)
(*       EvalInFlight CAS, a rerun flag for requests that arrive meanwhile)*)
(*       registered in protocolVersionEvalWG under protocolVersionEvalMu   *)
(*       unless Close has set protocolVersionEvalClosed. The goroutine     *)
(*       reads chain and database with no lock, then takes ls.Lock, clears *)
(*       in-flight, commits transitionInfo only if hfiEvalGeneration, era  *)
(*       and epoch are unchanged and the state is not already Known        *)
(*       (11507), publishes, and requeues once when the rerun flag was set.*)
(*  [E2] 11672-11830 evaluateHardForkInitiationStability: once per epoch   *)
(*       (hfiEvalDoneEpoch), one in flight (hfiStabilityEvalInFlight),     *)
(*       `go func` in NO wait group: WaitEpochBoundaryJob(publishCtx), a   *)
(*       database scan, then ls.Lock, generation check, set Known, publish.*)
(*  [E3] call sites, all under ls.Lock: 8928 and 10110 (rollover and      *)
(*       chunk tip update), mid_epoch_era.go 245, rollback 5244-5246       *)
(*       (transitionInfo := Unknown, hfiEvalDoneEpoch := 0, generation + 1,*)
(*       requeue both), plus applyRolloverTransitionInfo (6209).           *)
(*  [E4] Close 3619 (publishCancel), 3839-3841 (set the closed flag, wait  *)
(*       the evaluation group; the stability goroutine is not waited), the *)
(*       database is closed by the caller afterwards.                      *)
(* Abstracted: the shape, the voting-deadline arithmetic (an evaluation    *)
(* detects its trigger or not, nondeterministically), the era and pparams  *)
(* fields. ls is one exclusive lock; a site or a commit holds it for one   *)
(* step.                                                                   *)
(*                                                                         *)
(* Mut: StaleCommit (no generation check), CloseHoldsLs (Close waits for   *)
(* the evaluations holding ls), JoinBeforeCancel (the join runs before     *)
(* publishCtx is cancelled), NoRerun (a request during a flight is lost).  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Mode, Mut, MaxSites, MaxEpoch, CloseOn, JobNever

Has(m) == m \in Mut
NONE == "none"

VARIABLES trans, gen, epoch, doneEp, sites,
          pvIn, pvRerun, pvc, pvSn, pvDet,
          hfIn, hpc, hSn, hRes,
          closing, evalClosed, pubCancel, dbOpen, jobPending, cpc, lsh,
          stale, pubs, dbAfter, rerunLost

vars == <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
          hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
          jobPending, cpc, lsh, stale, pubs, dbAfter, rerunLost>>

\* A call site: new values of the fields it wrote, then both queue calls.
Site(g, e, tr, dn) ==
  /\ lsh = NONE /\ ~closing /\ sites < MaxSites
  /\ sites' = sites + 1
  /\ gen' = g /\ epoch' = e /\ trans' = tr
  /\ LET pvSpawn == tr # "known" /\ ~pvIn /\ ~evalClosed
         pvRer == tr # "known" /\ pvIn
         hfSpawn == tr # "known" /\ dn # e /\ ~hfIn
     IN /\ pvc' = IF pvSpawn THEN "Read" ELSE pvc
        /\ pvSn' = IF pvSpawn THEN <<g, e>> ELSE pvSn
        /\ pvIn' = IF pvSpawn THEN TRUE ELSE pvIn
        /\ pvRerun' = IF pvRer /\ ~Has("NoRerun") THEN TRUE ELSE pvRerun
        /\ rerunLost' = (rerunLost \/ (pvRer /\ Has("NoRerun")))
        /\ hpc' = IF hfSpawn THEN "Wait" ELSE hpc
        /\ hSn' = IF hfSpawn THEN g ELSE hSn
        /\ hfIn' = IF hfSpawn THEN TRUE ELSE hfIn
        /\ doneEp' = IF hfSpawn THEN e ELSE dn
  /\ UNCHANGED <<pvDet, hRes, closing, evalClosed, pubCancel, dbOpen, jobPending,
                 cpc, lsh, stale, pubs, dbAfter>>

ApplySite == Site(gen, epoch, trans, doneEp)
RolloverSite == epoch < MaxEpoch /\ Site(gen, epoch + 1, "unknown", doneEp)
RollbackSite == Site(gen + 1, epoch, "unknown", 0)

\* ---- protocol-version evaluation goroutine ----
PvRead ==
  /\ pvc = "Read"
  /\ pvDet' \in BOOLEAN
  /\ dbAfter' = (dbAfter \/ ~dbOpen)
  /\ pvc' = "Commit"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvSn, hfIn, hpc,
                 hSn, hRes, closing, evalClosed, pubCancel, dbOpen, jobPending,
                 cpc, lsh, stale, pubs, rerunLost>>

PvCommit ==
  /\ pvc = "Commit" /\ lsh = NONE
  /\ LET ok == pvDet /\ (Has("StaleCommit") \/ pvSn[1] = gen) /\ pvSn[2] = epoch
                  /\ trans # "known"
         tr2 == IF ok THEN "known" ELSE trans
         respawn == pvRerun /\ tr2 # "known" /\ ~evalClosed
     IN /\ trans' = tr2
        /\ pubs' = IF ok THEN pubs + 1 ELSE pubs
        /\ stale' = (stale \/ (ok /\ pvSn[1] # gen))
        /\ pvRerun' = FALSE
        /\ pvIn' = respawn
        /\ pvc' = IF respawn THEN "Read" ELSE "Idle"
        /\ pvSn' = IF respawn THEN <<gen, epoch>> ELSE pvSn
  /\ UNCHANGED <<gen, epoch, doneEp, sites, hfIn, hpc, hSn, hRes, pvDet, closing,
                 evalClosed, pubCancel, dbOpen, jobPending, cpc, lsh, dbAfter,
                 rerunLost>>

\* ---- stability evaluation goroutine ----
HWait ==
  /\ hpc = "Wait"
  /\ \/ /\ ~jobPending
        /\ hpc' = "Read" /\ hfIn' = hfIn
     \/ /\ jobPending /\ pubCancel        \* WaitEpochBoundaryJob returns an error
        /\ hpc' = "Idle" /\ hfIn' = FALSE
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hSn, hRes, closing, evalClosed, pubCancel, dbOpen, jobPending,
                 cpc, lsh, stale, pubs, dbAfter, rerunLost>>

HRead ==
  /\ hpc = "Read"
  /\ dbAfter' = (dbAfter \/ ~dbOpen)
  /\ \/ /\ hRes' = TRUE /\ hpc' = "Commit" /\ hfIn' = hfIn
     \/ /\ hRes' = FALSE /\ hpc' = "Idle" /\ hfIn' = FALSE
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hSn, closing, evalClosed, pubCancel, dbOpen, jobPending, cpc,
                 lsh, stale, pubs, rerunLost>>

HCommit ==
  /\ hpc = "Commit" /\ lsh = NONE
  /\ LET ok == (Has("StaleCommit") \/ hSn = gen) /\ trans # "known"
     IN /\ trans' = IF ok THEN "known" ELSE trans
        /\ pubs' = IF ok THEN pubs + 1 ELSE pubs
        /\ stale' = (stale \/ (ok /\ hSn # gen))
  /\ hpc' = "Idle" /\ hfIn' = FALSE
  /\ UNCHANGED <<gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet, hSn,
                 hRes, closing, evalClosed, pubCancel, dbOpen, jobPending, cpc,
                 lsh, dbAfter, rerunLost>>

JobSettle ==
  /\ jobPending /\ ~JobNever
  /\ jobPending' = FALSE
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen, cpc,
                 lsh, stale, pubs, dbAfter, rerunLost>>

\* ---- Close ----
\* Idle, [TakeLs], Cancel, Join, [JoinHfi], Db, Done
CloseGo ==
  /\ CloseOn /\ cpc = "Idle"
  /\ closing' = TRUE
  /\ cpc' = IF Has("CloseHoldsLs") THEN "TakeLs" ELSE IF Has("JoinBeforeCancel") THEN "Join" ELSE "Cancel"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, evalClosed, pubCancel, dbOpen, jobPending,
                 lsh, stale, pubs, dbAfter, rerunLost>>

CloseTakeLs ==
  /\ cpc = "TakeLs" /\ lsh = NONE
  /\ lsh' = "C" /\ cpc' = "Cancel"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
                 jobPending, stale, pubs, dbAfter, rerunLost>>

CloseCancel ==
  /\ cpc = "Cancel"
  /\ pubCancel' = TRUE
  /\ cpc' = IF Has("JoinBeforeCancel") THEN "Db" ELSE "Join"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, dbOpen, jobPending,
                 lsh, stale, pubs, dbAfter, rerunLost>>

\* set the closed flag, wait for the protocol-version evaluation
CloseJoin ==
  /\ cpc = "Join"
  /\ evalClosed' = TRUE
  /\ pvc = "Idle"
  /\ cpc' = IF Mode = "target" THEN "JoinHfi" ELSE IF Has("JoinBeforeCancel") THEN "Cancel" ELSE "Db"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, pubCancel, dbOpen, jobPending,
                 lsh, stale, pubs, dbAfter, rerunLost>>

CloseJoinHfi ==
  /\ cpc = "JoinHfi" /\ hpc = "Idle"
  /\ cpc' = IF Has("JoinBeforeCancel") THEN "Cancel" ELSE "Db"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
                 jobPending, lsh, stale, pubs, dbAfter, rerunLost>>

CloseDb ==
  /\ cpc = "Db"
  /\ dbOpen' = FALSE /\ lsh' = NONE
  /\ cpc' = "Done"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, jobPending,
                 stale, pubs, dbAfter, rerunLost>>

Quiet == pvc = "Idle" /\ hpc = "Idle" /\ (~CloseOn \/ cpc = "Done")
Terminated == Quiet /\ (sites = MaxSites \/ closing) /\ UNCHANGED vars

Init ==
  /\ trans = "unknown" /\ gen = 0 /\ epoch = 1 /\ doneEp = 0 /\ sites = 0
  /\ pvIn = FALSE /\ pvRerun = FALSE /\ pvc = "Idle" /\ pvSn = <<0, 0>> /\ pvDet = FALSE
  /\ hfIn = FALSE /\ hpc = "Idle" /\ hSn = 0 /\ hRes = FALSE
  /\ closing = FALSE /\ evalClosed = FALSE /\ pubCancel = FALSE /\ dbOpen = TRUE
  /\ jobPending = TRUE /\ cpc = "Idle" /\ lsh = NONE
  /\ stale = FALSE /\ pubs = 0 /\ dbAfter = FALSE /\ rerunLost = FALSE

Next ==
  \/ ApplySite \/ RolloverSite \/ RollbackSite
  \/ PvRead \/ PvCommit \/ HWait \/ HRead \/ HCommit \/ JobSettle
  \/ CloseGo \/ CloseTakeLs \/ CloseCancel \/ CloseJoin \/ CloseJoinHfi \/ CloseDb
  \/ Terminated

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(PvRead) /\ WF_vars(PvCommit) /\ WF_vars(HWait)
            /\ WF_vars(HRead) /\ WF_vars(HCommit) /\ WF_vars(JobSettle)

\* In English: every evaluation that starts finishes.
EvalsFinish == /\ [](pvc # "Idle" => <>(pvc = "Idle"))
               /\ [](hpc # "Idle" => <>(hpc = "Idle"))

TypeOK == /\ trans \in {"unknown", "known"} /\ gen \in Nat /\ epoch \in 1..MaxEpoch

\* In English: a result computed before a rollback is never committed after it.
NoStaleCommit == ~stale

\* In English: after Close returns, no evaluation reads the database.
NoDbAfterClose == ~dbAfter

\* In English: a request that arrives while an evaluation runs is not lost.
RerunHonoured == ~rerunLost

\* In English: when Close has finished, no evaluation goroutine is still live.
CloseJoined == cpc = "Done" => (pvc = "Idle" /\ (Mode = "current" \/ hpc = "Idle"))
=============================================================================
