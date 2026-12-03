------------------------- MODULE HdrNonceReady -------------------------
(***************************************************************************)
(* The next-epoch nonce-ready gate of Dingo's LedgerState: the slot-tick   *)
(* handler publishes EpochNonceReadyEvent once per epoch, gated by the     *)
(* atomic nextNonceReadyEpoch, and a rollback reopens the gate. Checks the *)
(* code at 9c3aae104 (Mode = "current") and the shapes of a fix.           *)
(*                                                                         *)
(* Re-checked at fb10c7e19: the gate is nonce.Ready (ledger/internal/     *)
(* nonce/ready.go: Announced, Record, Reset, three atomic steps);          *)
(* emitNextEpochNonceReady state.go 4013-4045 (Announced, EpochNonce,      *)
(* Record, then publish), resetNextEpochNonceReady 4061 called at 5122     *)
(* before publishCommittedSnapshotsLocked 5124, the restore callback 5152. *)
(* The order of the three steps is the one modelled.                       *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*  [R1] state.go 4060-4110 handleSlotTicks: one goroutine; loads the      *)
(*       state snapshots, skips the tick unless near tip, then calls       *)
(*       emitNextEpochNonceReady. No lock is held.                         *)
(*  [R2] state.go 4185-4230 emitNextEpochNonceReady: returns unless the    *)
(*       tip is at or past the cutoff; Load of nextNonceReadyEpoch (4207);  *)
(*       EpochNonce read (4210); Store (4213); publish. Load and Store are *)
(*       separate atomic operations.                                       *)
(*  [R3] state.go 5252 rollback, under ls.Lock: resetNextEpochNonceReady   *)
(*       stores 0, 5256 publishSnapshotsLocked publishes the rolled-back   *)
(*       tip; the writer mutex is held, the slot-tick goroutine takes      *)
(*       neither.                                                          *)
(*  [R4] state.go 5282 ConsensusStateRestoredFunc after ls.Unlock:         *)
(*       leader.Election.ConsensusStateRestored (election.go 570) drops    *)
(*       future schedules, bumps scheduleGeneration, and queues a compute  *)
(*       of the ready epoch only if NextEpochNonceReadyEpoch (state.go     *)
(*       14891) says the tip is at or past the cutoff.                     *)
(*  [R5] election.go 662-690 epochNonceReadyLoop: the event carries epoch  *)
(*       numbers and the cutoff only; the consumer queues a schedule       *)
(*       compute that reads the nonce when it runs; a result of an older   *)
(*       generation is dropped.                                            *)
(* Abstracted: the nonce data is a version (pubVer, bumped by the          *)
(* rollback); a deep rollback truncates below the cutoff (tipOK false)     *)
(* and a replay step restores it; one ready epoch.                         *)
(*                                                                         *)
(* Mode: "current" (Load, read, Store); "cas" (Store replaced by           *)
(* CompareAndSwap from the loaded value); "locked" (tick holds a mutex     *)
(* from its snapshot load to the publish; the rollback holds it from the   *)
(* reset to the publish); "keyed" (the gate stores the nonce version it    *)
(* emitted for and the rollback does not reset it).                        *)
(* RestoreOn: the consumer recompute at [R4] exists (it does in the code); *)
(* FALSE is a probe of what the ready event alone guarantees.              *)
(***************************************************************************)
EXTENDS Integers, TLC

CONSTANTS Mode, RestoreOn, MaxTicks

VARIABLES pubVer, tipOK, flagSet, flagVer, mu,
          tpc, tOK, tver, ticks, postTick,
          rpc, replayed,
          req, cpc, cg, cv, gen, sched,
          staleEv, evBelowCutoff

vars == <<pubVer, tipOK, flagSet, flagVer, mu, tpc, tOK, tver, ticks, postTick,
          rpc, replayed, req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

Init ==
  /\ pubVer = 1 /\ tipOK = TRUE /\ flagSet = FALSE /\ flagVer = 0 /\ mu = "free"
  /\ tpc = "idle" /\ tOK = FALSE /\ tver = 0 /\ ticks = 0 /\ postTick = FALSE
  /\ rpc = "r0" /\ replayed = FALSE
  /\ req = FALSE /\ cpc = "idle" /\ cg = 0 /\ cv = 0 /\ gen = 0 /\ sched = 0
  /\ staleEv = FALSE /\ evBelowCutoff = FALSE

Locked == Mode = "locked"
Keyed == Mode = "keyed"

\* --- slot-tick goroutine ---------------------------------------------
TStart ==
  /\ tpc = "idle"
  /\ (ticks < MaxTicks \/ (replayed /\ ~postTick))
  /\ (~Locked \/ mu = "free")
  /\ ticks' = ticks + 1
  /\ postTick' = (postTick \/ replayed)
  /\ mu' = IF Locked THEN "tick" ELSE mu
  /\ tOK' = tipOK                         \* snapshot load, [R1]
  /\ tpc' = "t1"
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, tver, rpc, replayed, req, cpc,
                 cg, cv, gen, sched, staleEv, evBelowCutoff>>

TEnd(m) == /\ tpc' = "idle" /\ mu' = IF Locked THEN "free" ELSE m

\* below the cutoff: the tick returns
TGate ==
  /\ tpc = "t1" /\ ~tOK
  /\ TEnd(mu)
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, tOK, tver, ticks, postTick, rpc,
                 replayed, req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

\* current/cas/locked: Load the gate, then read the nonce;
\* keyed: re-read the tip gate and the nonce together, then compare the gate
\* with the nonce.
TLoad ==
  /\ tpc = "t1" /\ tOK
  /\ IF Keyed
       THEN IF ~tipOK
              THEN /\ TEnd(mu) /\ UNCHANGED tver
              ELSE /\ tver' = pubVer /\ tpc' = "t2" /\ UNCHANGED mu
       ELSE IF flagSet
              THEN /\ TEnd(mu) /\ UNCHANGED tver
              ELSE /\ tpc' = "t2" /\ UNCHANGED <<mu, tver>>
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, tOK, ticks, postTick, rpc,
                 replayed, req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

TRead ==
  /\ tpc = "t2"
  /\ IF Keyed
       THEN IF flagSet /\ flagVer = tver
              THEN TEnd(mu)
              ELSE /\ tpc' = "t3" /\ UNCHANGED mu
       ELSE /\ tver' = pubVer /\ tpc' = "t3" /\ UNCHANGED mu
  /\ IF Keyed THEN UNCHANGED tver ELSE TRUE
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, tOK, ticks, postTick, rpc,
                 replayed, req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

TStore ==
  /\ tpc = "t3"
  /\ IF Mode = "cas"
       THEN IF ~flagSet
              THEN /\ flagSet' = TRUE /\ flagVer' = tver /\ tpc' = "t4"
              ELSE /\ UNCHANGED <<flagSet, flagVer>> /\ tpc' = "idle"
       ELSE /\ flagSet' = TRUE /\ flagVer' = tver /\ tpc' = "t4"
  /\ UNCHANGED <<pubVer, tipOK, mu, tOK, tver, ticks, postTick, rpc, replayed,
                 req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

TPublish ==
  /\ tpc = "t4"
  /\ req' = TRUE
  /\ staleEv' = (staleEv \/ (rpc = "rdone" /\ tver < pubVer))
  /\ evBelowCutoff' = (evBelowCutoff \/ ~tipOK)
  /\ tpc' = "idle" /\ mu' = IF Locked THEN "free" ELSE mu
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, tOK, tver, ticks, postTick, rpc,
                 replayed, cpc, cg, cv, gen, sched>>

\* --- rollback ---------------------------------------------------------
RReset ==
  /\ rpc = "r0" /\ (~Locked \/ mu = "free")
  /\ mu' = IF Locked THEN "rb" ELSE mu
  /\ flagSet' = IF Keyed THEN flagSet ELSE FALSE      \* [R3] 5252
  /\ rpc' = "r1"
  /\ UNCHANGED <<pubVer, tipOK, flagVer, tpc, tOK, tver, ticks, postTick, replayed,
                 req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

RPublish ==
  /\ rpc = "r1"
  /\ pubVer' = pubVer + 1 /\ tipOK' = FALSE            \* [R3] 5256
  /\ mu' = IF Locked THEN "free" ELSE mu
  /\ rpc' = "r2"
  /\ UNCHANGED <<flagSet, flagVer, tpc, tOK, tver, ticks, postTick, replayed, req,
                 cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

RRestore ==
  /\ rpc = "r2"
  /\ IF RestoreOn
       THEN /\ gen' = gen + 1 /\ sched' = 0 /\ req' = (req \/ tipOK)
       ELSE UNCHANGED <<gen, sched, req>>
  /\ rpc' = "rdone"
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, mu, tpc, tOK, tver, ticks, postTick,
                 replayed, cpc, cg, cv, staleEv, evBelowCutoff>>

Replay ==
  /\ rpc = "rdone" /\ ~replayed
  /\ tipOK' = TRUE /\ replayed' = TRUE
  /\ UNCHANGED <<pubVer, flagSet, flagVer, mu, tpc, tOK, tver, ticks, postTick, rpc,
                 req, cpc, cg, cv, gen, sched, staleEv, evBelowCutoff>>

\* --- leader.Election schedule compute ---------------------------------
CTake ==
  /\ cpc = "idle" /\ req
  /\ req' = FALSE /\ cpc' = "c1" /\ cg' = gen /\ cv' = pubVer
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, mu, tpc, tOK, tver, ticks, postTick,
                 rpc, replayed, gen, sched, staleEv, evBelowCutoff>>

CCommit ==
  /\ cpc = "c1"
  /\ sched' = IF cg = gen THEN cv ELSE sched
  /\ cpc' = "idle"
  /\ UNCHANGED <<pubVer, tipOK, flagSet, flagVer, mu, tpc, tOK, tver, ticks, postTick,
                 rpc, replayed, req, cg, cv, gen, staleEv, evBelowCutoff>>

Terminal ==
  /\ tpc = "idle" /\ cpc = "idle" /\ ~req /\ rpc = "rdone" /\ replayed /\ postTick

Next ==
  \/ TStart \/ TGate \/ TLoad \/ TRead \/ TStore \/ TPublish
  \/ RReset \/ RPublish \/ RRestore \/ Replay \/ CTake \/ CCommit
  \/ (Terminal /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ pubVer \in 1..2 /\ tipOK \in BOOLEAN /\ flagSet \in BOOLEAN
  /\ mu \in {"free", "tick", "rb"} /\ sched \in 0..2

\* In English: once the rollback and the replay are done and the tick has run
\* again, the gate records the post-rollback nonce (the ready event for the
\* epoch was emitted for it). Literally: in a terminal state the gate is set
\* and stamped with the current nonce version.
GateFresh == Terminal => (flagSet /\ flagVer = pubVer)

\* In English: after the rollback, the next epoch's schedule is precomputed
\* from the post-rollback nonce. Literally: in a terminal state the schedule
\* version equals the current nonce version.
ScheduleFresh == Terminal => sched = pubVer

\* In English: no ready event is published after the rollback finished on the
\* strength of pre-rollback nonce data. Literally: no tick stamps an event
\* older than pubVer after rpc = rdone.
NoStaleEvent == ~staleEv

\* In English: no ready event is published while the tip is below the cutoff.
NoEventBelowCutoff == ~evBelowCutoff

\* In English: a schedule held after the rollback finished is never from the
\* pre-rollback nonce.
NoStaleSchedule == rpc = "rdone" => sched \in {0, pubVer}
=======================================================================
