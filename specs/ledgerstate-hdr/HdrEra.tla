---------------------------- MODULE HdrEra ----------------------------
(***************************************************************************)
(* Hard-fork trigger evaluation of Dingo's LedgerState: transitionInfo,    *)
(* its two background evaluations and Close. One spec checks the code at   *)
(* 9c3aae104 (Mode = "current") and the refactor plan's era.Book           *)
(* (Mode = "target": era.Book owns both goroutines and joins them).        *)
(* Mode = "pull" is the P5 design's era.VersionScan and era.InitiationScan *)
(* (DESIGN-header.md 4.3, 7.2, 7.3; not in Dingo yet): a request fills a   *)
(* one-slot pending request under the scan's leaf lock, a standing loop    *)
(* in the ledger's errgroup takes it with Next(ctx), evaluates with no lock*)
(* held and returns a finding; the publisher commits it under ls with the  *)
(* generation guard, and for the version scan calls Settle in the same    *)
(* hold. Shutdown: cancel publishCtx, cancel the group ctx, g.Wait() with *)
(* no ls held, close the database.                                         *)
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
(* Re-checked at fb10c7e19 (ledger/state.go): the same shape, lines moved: *)
(*  [E1] 11324-11390 queueProtocolVersionBumpEvaluation and                *)
(*       runProtocolVersionBumpEvaluation (commit 11373-11379, rerun 11380);*)
(*  [E2] 11540-11710 evaluateHardForkInitiationStability (`go func` 11624, *)
(*       still in no wait group; it waits WaitEpochBoundaryJob on          *)
(*       closeCtx() = publishCtx, ratification_deferred.go 306-342);       *)
(*  [E3] call sites 3093 (start-up), 5115-5116 (rollback; reset of the     *)
(*       done epoch and the generation bump 5113-5114), 8764 (rollover),   *)
(*       9966-9967 (chunk), mid_epoch_era.go 248;                          *)
(*  [E4] Close 3402: publishCancel 3450, protocolVersionEvalClosed and the *)
(*       evaluation wait 3667-3670; the stability goroutine is still not   *)
(*       joined (HdrEraCurrentHfiAfterCloseBug still fails).               *)
(* Abstracted: the shape, the voting-deadline arithmetic (an evaluation    *)
(* detects its trigger or not, nondeterministically), the era and pparams  *)
(* fields. ls is one exclusive lock; a site or a commit holds it for one   *)
(* step.                                                                   *)
(*                                                                         *)
(* Mut: StaleCommit (no generation check), CloseHoldsLs (Close waits for   *)
(* the evaluations holding ls), JoinBeforeCancel (the join runs before     *)
(* publishCtx is cancelled), NoRerun (a request during a flight is lost),  *)
(* NoWake (pull: Next waits only for a request, not for ctx.Done).         *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Mode, Mut, MaxSites, MaxEpoch, CloseOn, JobNever

Has(m) == m \in Mut
NONE == "none"

\* In English: the scans are standing loops that pull requests.
\* Literally: Pull is true exactly when Mode is the string "pull".
Pull == Mode = "pull"

VARIABLES trans, gen, epoch, doneEp, sites,
          pvIn, pvRerun, pvc, pvSn, pvDet,
          hfIn, hpc, hSn, hRes,
          closing, evalClosed, pubCancel, dbOpen, jobPending, cpc, lsh,
          stale, pubs, dbAfter, rerunLost,
          pvPend, hPend, gCancel, pvOwed

\* pvPend, hPend: the scans' one-slot pending request (<<generation, epoch>>
\* or NONE); gCancel: the errgroup's ctx is cancelled; pvOwed: a ghost, a
\* version request was made that no evaluation has taken a snapshot for yet.
\* The four stay at their initial values outside Pull, so the other modes
\* have the same state graph as before they were added.
vars == <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
          hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
          jobPending, cpc, lsh, stale, pubs, dbAfter, rerunLost,
          pvPend, hPend, gCancel, pvOwed>>

\* In English: today a request spawns the evaluation goroutine directly.
\* Literally: when the transition is not Known, the version evaluation is
\* started if none is in flight and the group is open, else the rerun flag is
\* set (or the request is lost under NoRerun); the stability evaluation is
\* started if none is in flight and this epoch was not done.
Spawn(g, e, tr, dn) ==
  LET pvSpawn == tr # "known" /\ ~pvIn /\ ~evalClosed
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
     /\ UNCHANGED <<pvPend, hPend, pvOwed>>

\* In English: VersionScan.Request and InitiationScan.Request: fill the
\* pending slot, touching nothing but the scan's own state.
\* Literally: a version request replaces the pending slot when no evaluation
\* is flying, else sets rerun (lost under NoRerun); an initiation request
\* replaces the slot when none is flying and the epoch is not done (a
\* rollback passes dn = 0, which clears the done epoch); a request while the
\* initiation scan is flying is dropped, as today.
Request(g, e, tr, dn) ==
  LET req == tr # "known"
      pvRer == req /\ pvIn
      hfReq == req /\ dn # e /\ ~hfIn
  IN /\ pvPend' = IF req /\ ~pvIn THEN <<g, e>> ELSE pvPend
     /\ pvRerun' = IF pvRer /\ ~Has("NoRerun") THEN TRUE ELSE pvRerun
     /\ rerunLost' = (rerunLost \/ (pvRer /\ Has("NoRerun")))
     /\ pvOwed' = (pvOwed \/ req)
     /\ hPend' = IF hfReq THEN <<g, e>> ELSE hPend
     /\ doneEp' = dn
     /\ UNCHANGED <<pvc, pvSn, pvIn, hpc, hSn, hfIn>>

\* A call site: new values of the fields it wrote, then both queue calls.
Site(g, e, tr, dn) ==
  /\ lsh = NONE /\ ~closing /\ sites < MaxSites
  /\ sites' = sites + 1
  /\ gen' = g /\ epoch' = e /\ trans' = tr
  /\ IF Pull THEN Request(g, e, tr, dn) ELSE Spawn(g, e, tr, dn)
  /\ UNCHANGED <<pvDet, hRes, closing, evalClosed, pubCancel, dbOpen, jobPending,
                 cpc, lsh, stale, pubs, dbAfter, gCancel>>

ApplySite == Site(gen, epoch, trans, doneEp)
RolloverSite == epoch < MaxEpoch /\ Site(gen, epoch + 1, "unknown", doneEp)
RollbackSite == Site(gen + 1, epoch, "unknown", 0)

\* ---- protocol-version evaluation ----
\* In English: VersionScan.Next: take the pending request, or return
\* ErrClosed once the group's ctx is cancelled. Go's select picks either when
\* both are ready. Under NoWake, Next never sees the cancellation.
\* Literally: the loop parked in Next either takes a pending request (its
\* snapshot, flying set, nothing owed any more) or, when gCancel holds and
\* NoWake is not set, exits.
PvNext ==
  /\ Pull /\ pvc = "Next"
  /\ \/ /\ pvPend # NONE
        /\ pvc' = "Read" /\ pvSn' = pvPend /\ pvPend' = NONE /\ pvIn' = TRUE
        /\ pvOwed' = FALSE
     \/ /\ gCancel /\ ~Has("NoWake")
        /\ pvc' = "Done"
        /\ UNCHANGED <<pvSn, pvPend, pvIn, pvOwed>>
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvRerun, pvDet, hfIn, hpc, hSn,
                 hRes, closing, evalClosed, pubCancel, dbOpen, jobPending, cpc,
                 lsh, stale, pubs, dbAfter, rerunLost, hPend, gCancel>>

PvRead ==
  /\ pvc = "Read"
  /\ pvDet' \in BOOLEAN
  /\ dbAfter' = (dbAfter \/ ~dbOpen)
  /\ pvc' = "Commit"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvSn, hfIn, hpc,
                 hSn, hRes, closing, evalClosed, pubCancel, dbOpen, jobPending,
                 cpc, lsh, stale, pubs, rerunLost, pvPend, hPend, gCancel, pvOwed>>

\* Under Pull the tail is VersionScan.Settle(next, valid), in the same ls
\* hold as the commit: flying is cleared, and a request that arrived during
\* the flight is made pending with the publisher's fresh snapshot.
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
        /\ pvIn' = (respawn /\ ~Pull)
        /\ pvc' = IF Pull THEN "Next" ELSE IF respawn THEN "Read" ELSE "Idle"
        /\ pvSn' = IF respawn /\ ~Pull THEN <<gen, epoch>> ELSE pvSn
        /\ pvPend' = IF respawn /\ Pull THEN <<gen, epoch>> ELSE pvPend
        /\ pvOwed' = IF Pull /\ tr2 = "known" THEN FALSE ELSE pvOwed
  /\ UNCHANGED <<gen, epoch, doneEp, sites, hfIn, hpc, hSn, hRes, pvDet, closing,
                 evalClosed, pubCancel, dbOpen, jobPending, cpc, lsh, dbAfter,
                 rerunLost, hPend, gCancel>>

\* ---- stability evaluation ----
\* In English: InitiationScan.Next: take the pending request and record its
\* epoch as done, or return ErrClosed once the group's ctx is cancelled.
\* Literally: the loop parked in Next either takes a pending request (its
\* generation, its epoch as the done epoch, flying set) and goes to the job
\* wait, or, when gCancel holds and NoWake is not set, exits.
HNext ==
  /\ Pull /\ hpc = "Next"
  /\ \/ /\ hPend # NONE
        /\ hpc' = "Wait" /\ hSn' = hPend[1] /\ doneEp' = hPend[2]
        /\ hPend' = NONE /\ hfIn' = TRUE
     \/ /\ gCancel /\ ~Has("NoWake")
        /\ hpc' = "Done"
        /\ UNCHANGED <<hSn, doneEp, hPend, hfIn>>
  /\ UNCHANGED <<trans, gen, epoch, sites, pvIn, pvRerun, pvc, pvSn, pvDet, hRes,
                 closing, evalClosed, pubCancel, dbOpen, jobPending, cpc, lsh,
                 stale, pubs, dbAfter, rerunLost, pvPend, gCancel, pvOwed>>

\* Under Pull, Jobs.Wait observes the loop's ctx (the group's), and flying is
\* cleared when Next returns (the deferred landed()), before the commit.
HWait ==
  /\ hpc = "Wait"
  /\ \/ /\ ~jobPending
        /\ hpc' = "Read" /\ hfIn' = hfIn
     \/ /\ jobPending /\ (IF Pull THEN gCancel ELSE pubCancel)
        /\ hpc' = (IF Pull THEN "Next" ELSE "Idle") /\ hfIn' = FALSE
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hSn, hRes, closing, evalClosed, pubCancel, dbOpen, jobPending,
                 cpc, lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend, gCancel,
                 pvOwed>>

HRead ==
  /\ hpc = "Read"
  /\ dbAfter' = (dbAfter \/ ~dbOpen)
  /\ \/ /\ hRes' = TRUE /\ hpc' = "Commit" /\ hfIn' = (hfIn /\ ~Pull)
     \/ /\ hRes' = FALSE /\ hpc' = (IF Pull THEN "Next" ELSE "Idle") /\ hfIn' = FALSE
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hSn, closing, evalClosed, pubCancel, dbOpen, jobPending, cpc,
                 lsh, stale, pubs, rerunLost, pvPend, hPend, gCancel, pvOwed>>

HCommit ==
  /\ hpc = "Commit" /\ lsh = NONE
  /\ LET ok == (Has("StaleCommit") \/ hSn = gen) /\ trans # "known"
     IN /\ trans' = IF ok THEN "known" ELSE trans
        /\ pubs' = IF ok THEN pubs + 1 ELSE pubs
        /\ stale' = (stale \/ (ok /\ hSn # gen))
  /\ hpc' = (IF Pull THEN "Next" ELSE "Idle") /\ hfIn' = FALSE
  /\ UNCHANGED <<gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet, hSn,
                 hRes, closing, evalClosed, pubCancel, dbOpen, jobPending, cpc,
                 lsh, dbAfter, rerunLost, pvPend, hPend, gCancel, pvOwed>>

JobSettle ==
  /\ jobPending /\ ~JobNever
  /\ jobPending' = FALSE
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen, cpc,
                 lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend, gCancel,
                 pvOwed>>

\* ---- Close ----
\* Idle, [TakeLs], Cancel, [GCancel], Join, [JoinHfi], Db, Done
CloseGo ==
  /\ CloseOn /\ cpc = "Idle"
  /\ closing' = TRUE
  /\ cpc' = IF Has("CloseHoldsLs") THEN "TakeLs" ELSE IF Has("JoinBeforeCancel") THEN "Join" ELSE "Cancel"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, evalClosed, pubCancel, dbOpen, jobPending,
                 lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend, gCancel,
                 pvOwed>>

CloseTakeLs ==
  /\ cpc = "TakeLs" /\ lsh = NONE
  /\ lsh' = "C" /\ cpc' = "Cancel"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
                 jobPending, stale, pubs, dbAfter, rerunLost, pvPend, hPend,
                 gCancel, pvOwed>>

CloseCancel ==
  /\ cpc = "Cancel"
  /\ pubCancel' = TRUE
  /\ cpc' = IF Pull THEN "GCancel" ELSE IF Has("JoinBeforeCancel") THEN "Db" ELSE "Join"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, dbOpen, jobPending,
                 lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend, gCancel,
                 pvOwed>>

\* In English: Close cancels the errgroup's ctx after publishCtx.
\* Literally: from GCancel, set gCancel and go to Join.
CloseGCancel ==
  /\ cpc = "GCancel"
  /\ gCancel' = TRUE /\ cpc' = "Join"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
                 jobPending, lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend,
                 pvOwed>>

\* set the closed flag, wait for the protocol-version evaluation
CloseJoin ==
  /\ cpc = "Join" /\ ~Pull
  /\ evalClosed' = TRUE
  /\ pvc = "Idle"
  /\ cpc' = IF Mode = "target" THEN "JoinHfi" ELSE IF Has("JoinBeforeCancel") THEN "Cancel" ELSE "Db"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, pubCancel, dbOpen, jobPending,
                 lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend, gCancel,
                 pvOwed>>

\* In English: g.Wait(): Close returns from the join only once both loops
\* have returned.
\* Literally: from Join under Pull, enabled only when both loops are Done.
CloseWait ==
  /\ cpc = "Join" /\ Pull
  /\ pvc = "Done" /\ hpc = "Done"
  /\ cpc' = "Db"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
                 jobPending, lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend,
                 gCancel, pvOwed>>

CloseJoinHfi ==
  /\ cpc = "JoinHfi" /\ hpc = "Idle"
  /\ cpc' = IF Has("JoinBeforeCancel") THEN "Cancel" ELSE "Db"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, dbOpen,
                 jobPending, lsh, stale, pubs, dbAfter, rerunLost, pvPend, hPend,
                 gCancel, pvOwed>>

CloseDb ==
  /\ cpc = "Db"
  /\ dbOpen' = FALSE /\ lsh' = NONE
  /\ cpc' = "Done"
  /\ UNCHANGED <<trans, gen, epoch, doneEp, sites, pvIn, pvRerun, pvc, pvSn, pvDet,
                 hfIn, hpc, hSn, hRes, closing, evalClosed, pubCancel, jobPending,
                 stale, pubs, dbAfter, rerunLost, pvPend, hPend, gCancel, pvOwed>>

\* In English: a loop is at rest: exited, or parked in Next with nothing to
\* take.
\* Literally: under Pull, pc is Done, or Next with an empty slot; otherwise
\* pc is Idle.
AtRest(pc, pend) == IF Pull THEN pc = "Done" \/ (pc = "Next" /\ pend = NONE)
                    ELSE pc = "Idle"

Quiet == AtRest(pvc, pvPend) /\ AtRest(hpc, hPend) /\ (~CloseOn \/ cpc = "Done")
Terminated == Quiet /\ (sites = MaxSites \/ closing) /\ UNCHANGED vars

Init ==
  /\ trans = "unknown" /\ gen = 0 /\ epoch = 1 /\ doneEp = 0 /\ sites = 0
  /\ pvIn = FALSE /\ pvRerun = FALSE /\ pvSn = <<0, 0>> /\ pvDet = FALSE
  /\ hfIn = FALSE /\ hSn = 0 /\ hRes = FALSE
  /\ pvc = IF Pull THEN "Next" ELSE "Idle"
  /\ hpc = IF Pull THEN "Next" ELSE "Idle"
  /\ closing = FALSE /\ evalClosed = FALSE /\ pubCancel = FALSE /\ dbOpen = TRUE
  /\ jobPending = TRUE /\ cpc = "Idle" /\ lsh = NONE
  /\ stale = FALSE /\ pubs = 0 /\ dbAfter = FALSE /\ rerunLost = FALSE
  /\ pvPend = NONE /\ hPend = NONE /\ gCancel = FALSE /\ pvOwed = FALSE

Next ==
  \/ ApplySite \/ RolloverSite \/ RollbackSite
  \/ PvNext \/ PvRead \/ PvCommit \/ HNext \/ HWait \/ HRead \/ HCommit \/ JobSettle
  \/ CloseGo \/ CloseTakeLs \/ CloseCancel \/ CloseGCancel \/ CloseJoin
  \/ CloseWait \/ CloseJoinHfi \/ CloseDb
  \/ Terminated

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(PvRead) /\ WF_vars(PvCommit) /\ WF_vars(HWait)
            /\ WF_vars(HRead) /\ WF_vars(HCommit) /\ WF_vars(JobSettle)

\* In English: an evaluation is under way (a parked or exited loop is not).
\* Literally: pc is one of the waiting, reading or committing steps.
Busy == {"Wait", "Read", "Commit"}

\* In English: every evaluation that starts finishes.
EvalsFinish == /\ [](pvc \in Busy => <>(pvc \notin Busy))
               /\ [](hpc \in Busy => <>(hpc \notin Busy))

TypeOK == /\ trans \in {"unknown", "known"} /\ gen \in Nat /\ epoch \in 1..MaxEpoch

\* In English: a result computed before a rollback is never committed after it.
NoStaleCommit == ~stale

\* In English: after Close returns, no evaluation reads the database.
NoDbAfterClose == ~dbAfter

\* In English: a request that arrives while an evaluation runs is not lost.
RerunHonoured == ~rerunLost

\* In English: under Pull, the version loop never parks in Next with nothing
\* pending while a request made before the transition became Known has not
\* been taken: Request and Settle between them never drop one.
\* Literally: if Pull, and the loop is in Next with an empty slot, and the
\* transition is not Known, then no request is owed.
RequestServed ==
  (Pull /\ pvc = "Next" /\ pvPend = NONE /\ trans # "known") => ~pvOwed

\* In English: when Close has finished, no evaluation goroutine is still live.
CloseJoined ==
  cpc = "Done" =>
    IF Pull THEN pvc = "Done" /\ hpc = "Done"
    ELSE (pvc = "Idle" /\ (Mode = "current" \/ hpc = "Idle"))
=============================================================================
