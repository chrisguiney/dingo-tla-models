--------------------------- MODULE BoundaryOrder ---------------------------
(***************************************************************************)
(* The order of the epoch rollover's phases inside its one transaction:   *)
(* which phases run, in which order, under which predicates, which ones   *)
(* record a phase metric, and what a failed phase leaves behind.          *)
(*                                                                         *)
(* One behaviour picks one boundary "shape" (the inputs below), runs it    *)
(* through today's control flow (the "current" side, written the way the  *)
(* Go code branches), then through the plan's boundary.Runner (the        *)
(* "target" side: a fixed list of steps, each with a predicate over the   *)
(* inputs and the Round), and compares what both did. So every config of *)
(* this module checks the target against the current code over every     *)
(* shape it enumerates.                                                    *)
(*                                                                         *)
(* Dingo (base 9c3aae104), ledger/chainsync.go                            *)
(* processEpochRolloverForTargetWithOptions 9541-10437:                    *)
(*   [O1] 9556-9561 timePhase = timeRolloverPhase (epoch_rollover_phase_  *)
(*        timing.go 22-31: records the label's duration on success AND    *)
(*        on failure); a validation-only rollover replaces it with a      *)
(*        no-op, so it records no phase metric at all.                    *)
(*   [O2] 9600-9657 initial epoch (SlotLength == 0): nonce, SetEpoch,      *)
(*        return; no label.                                               *)
(*   [O3] 9659-9693 byron_translation when the ended epoch is Byron and   *)
(*        the working era is not.                                         *)
(*   [O4] 9700-9761 sparse jump (target != ledgerEpoch+1): one epoch row, *)
(*        return; no label (NEWEPOCH-Not-New).                             *)
(*   [O5] 9821-9829 ratify_consume (always; writes the previous           *)
(*        boundary's decision only if a record is pending).               *)
(*   [O6] 9831-9846 reward_apply (always; applies only if                  *)
(*        ShouldApplyStakeRewardUpdate, epochengine/reward_calculation.go *)
(*        90-125: the label is recorded either way).                      *)
(*   [O7] 9858-9866 mir (always).                                          *)
(*   [O8] 9882-9913 snapDeferred; validationOnly: no SNAP; Dijkstra: none *)
(*        here; snapDeferred: snap_capture; else snap (its hook may be    *)
(*        nil: label, no read).                                           *)
(*   [O9] 9928-9946 spo_state_resolve when !validationOnly, !snapDeferred,*)
(*        era < Dijkstra; replay starts with replay.spoState (9928).      *)
(*  [O10] 9948-9976 pparam_updates when !classicPParamsApplied.            *)
(*  [O11] 9997-10005 pool_reap, 10012-10020 inactivity_activation.        *)
(*  [O12] 10032-10039 SumNetworkDonationsForEpoch (no label);              *)
(*        10042-10066 governance. governance.ProcessEpoch (governance/    *)
(*        epoch.go 518-533) returns a plan when it may defer, else runs   *)
(*        RATIFY inline inside the governance label; pre-Conway returns   *)
(*        at 193-197.                                                     *)
(*  [O13] 10076-10082 hardForkHere && snapDeferred: discard the SNAP-point*)
(*        capture, snapDeferred = false.                                   *)
(*  [O14] 10084-10130 applyRatification: skipped for validation-only      *)
(*        without replay; ratify label when a plan exists; inline Decide  *)
(*        + Apply if ratifyAtBoundary, hardForkHere or replay, else the   *)
(*        plan is deferred. Before donations unless snapshotAfterEnact-   *)
(*        ment (Dijkstra era, or the enacted major >= Dijkstra).          *)
(*  [O15] 10137-10145 donations; 10146-10172 SetPParams if PParamsChanged *)
(*        (no label).                                                     *)
(*  [O16] 10246-10261 hardfork for transition majors; 10267-10281         *)
(*        hardfork again for an enacted major change: one label, twice.   *)
(*  [O17] 10289-10299 save_pots; 10301-10368 epoch row, recorded as        *)
(*        epoch_record by observeRolloverPhase only after it succeeded.   *)
(*  [O18] 10371-10402 snapshotAfterEnactment: replay -> RATIFY; else      *)
(*        (not validation-only) an unlabeled SNAP read and SPO resolve,   *)
(*        then RATIFY (so ratify follows epoch_record).                   *)
(*  [O19] 10409-10423 snap_persist unless validation-only or still        *)
(*        snapDeferred (then the snapshot event is kept for the job).     *)
(*  [O20] 10424-10435 defer when a plan was deferred or a snapshot event  *)
(*        was kept (deferBoundaryJob, ratification_deferred.go 76-133).   *)
(*                                                                         *)
(* Plan (target): ~/Write path.md "Epoch boundary": phases are methods     *)
(* func(ctx, txn, *Round) error in today's order with today's skip        *)
(* predicates; Round carries what earlier phases produced.                *)
(*                                                                         *)
(* Abstracted: phase bodies are names; phase outputs that steer later      *)
(* phases (a pending record, a reward update, a protocol-major change,    *)
(* the enacted major reaching Dijkstra, changed pparams) are inputs; a    *)
(* phase fails at most once per run (Faults). The pre-rollover steps of   *)
(* the apply loop (era transition preparation, era authorization, the     *)
(* unticked Leios closure) and the commit, publish and job handoff are    *)
(* BoundaryCommit's. No reference implementation covers Dingo's phase     *)
(* labels; the Agda spec's NEWEPOCH/EPOCH comparison is in the README.    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Kinds,     \* subset of {"initial", "jump", "next"}
    Modes,     \* subset of {"prod", "vo", "replay"}
    EraSet,    \* subset of {"pre", "conway", "dijkstra"}
    HookSet,   \* subset of {"none", "base", "deferred"}
    Flags,     \* names of the boolean inputs allowed to vary (others FALSE)
    Faults,    \* step names that may fail, plus "none"
    Mut        \* target mutations, one per *Bug.cfg

ASSUME Mut \subseteq {"Reorder", "RewardPred", "SnapReset", "RatifyPred"}

\* In English: "The boolean inputs a config may vary."
\* Literally: "the set of these nine names."
FlagNames == {"byronT", "rab", "inact", "classic", "thf", "rupd", "pend",
              "hfh", "enDij", "ppc"}

ASSUME Flags \subseteq FlagNames

\* In English: "The values one boolean input takes: both if the config lets
\*   it vary, otherwise only FALSE."
\* Literally: "BOOLEAN if f is in Flags, else the set holding FALSE."
F(f) == IF f \in Flags THEN BOOLEAN ELSE {FALSE}

\* In English: "Shapes that can occur: Byron translation only into a
\*   pre-Conway era and never for the first epoch; the enacted major can
\*   reach Dijkstra only from Conway; the initial epoch and a sparse jump
\*   leave every other input at its default and come only from the apply
\*   loop or start-up."
\* Literally: "byronT implies era pre and kind not initial; enDij implies
\*   era conway; kind other than next implies the defaults."
Valid(x) ==
    /\ x.byronT => (x.era = "pre" /\ x.kind # "initial")
    /\ x.enDij => x.era = "conway"
    /\ x.kind # "next" =>
         /\ x.era = "pre" /\ x.hooks = "none" /\ x.mode = "prod"
         /\ ~x.rab /\ ~x.inact /\ ~x.classic /\ ~x.thf /\ ~x.rupd
         /\ ~x.pend /\ ~x.hfh /\ ~x.ppc

\* In English: "Every boundary shape a config enumerates. kind: first epoch,
\*   sparse jump, or the next epoch. mode: the apply loop (prod), a
\*   validation-only tick (vo: forge tick state.go 15979, fork candidate
\*   fork_candidate.go 718) or a governance boundary replay
\*   (governance_boundary_rebuild.go 298). era: the working era's rules.
\*   hooks: snapshot-manager hooks unwired, wired (node_components.go
\*   309-334), or wired with the deferred-capture hook. rab:
\*   ratifyAtBoundary. inact: DelegatorInactivityEnabled. classic:
\*   classicPParamsApplied. thf: transition hard-fork majors. rupd: a reward
\*   update is due. pend: a ratification record is pending. hfh: the
\*   protocol major changes (hardForkHere). enDij: the enacted major is
\*   Dijkstra or later. ppc: governance changed pparams. fail: the step that
\*   fails, or none."
\* Literally: "the records over these fields whose values are in the
\*   configured sets and that satisfy Valid."
Inputs ==
    {x \in [kind: Kinds, byronT: F("byronT"), mode: Modes, era: EraSet,
            hooks: HookSet, rab: F("rab"), inact: F("inact"),
            classic: F("classic"), thf: F("thf"), rupd: F("rupd"),
            pend: F("pend"), hfh: F("hfh"), enDij: F("enDij"),
            ppc: F("ppc"), fail: Faults] : Valid(x)}

VARIABLES
    in,    \* the boundary shape of this behaviour
    side,  \* "cur" (today's flow runs), "tgt" (the runner runs), "done"
    c,     \* today's run: pc, ran, lab, r (Round), out
    t      \* the runner's run: i (step index), ran, lab, r, out

vars == <<in, side, c, t>>

\* In English: "Is this a validation-only rollover (a tick, a fork
\*   candidate, or a replay)?"
\* Literally: "the mode is vo or replay."
VO == in.mode \in {"vo", "replay"}

\* In English: "Does the boundary leave its mark snapshot to the background
\*   job? Only a production Conway boundary with the deferred-capture hook,
\*   without ratifyAtBoundary and without CIP-0163 inactivity (9882-9888)."
\* Literally: "not VO, hooks deferred, not rab, era conway, not inact."
SnapDeferred0 ==
    ~VO /\ in.hooks = "deferred" /\ ~in.rab /\ in.era = "conway" /\ ~in.inact

\* In English: "Does SNAP move after enactment (Dijkstra era, or a boundary
\*   enacting a Dijkstra major, 10121-10125)?"
\* Literally: "era dijkstra or enDij."
SAE == in.era = "dijkstra" \/ in.enDij

\* In English: "The Round at the start: snapDeferred, whether a
\*   current-boundary SPO state exists (a replay brings its own), whether a
\*   RATIFY plan exists, whether it was deferred, whether a snapshot event
\*   was kept, and snapshotAfterEnactment."
\* Literally: "a record with these fields; spo is TRUE for a replay."
R0(x) == [snapDef |-> (x.mode = "prod" /\ x.hooks = "deferred" /\ ~x.rab
                       /\ x.era = "conway" /\ ~x.inact),
          spo |-> x.mode = "replay", plan |-> FALSE, dplan |-> FALSE,
          sevt |-> FALSE, sae |-> x.era = "dijkstra"]

-----------------------------------------------------------------------------
(* Running one step. Both sides use these, so they differ only in which   *)
(* step runs when, which is what the comparison is about.                 *)

\* In English: "Run step `name` with metric label `label` ("" for none):
\*   append it to what ran; record the label unless the rollover is
\*   validation-only, or the step is epoch_record and failed (its label is
\*   recorded only after success); if it is the failing step, the run
\*   fails. A run that already failed runs nothing."
\* Literally: "if s.out is not run, s; else s with ran appended with name,
\*   lab appended with [l, ok] when label is non-empty and not VO and not
\*   (name is epoch_record and it fails), and out err when name = in.fail."
Run(s, name, label) ==
    IF s.out # "run" THEN s
    ELSE LET failed == name = in.fail
             rec == label # "" /\ ~VO /\ ~(name = "epoch_record" /\ failed)
         IN [s EXCEPT !.ran = Append(@, name),
                      !.lab = IF rec THEN Append(@, [l |-> label,
                                                     ok |-> ~failed])
                              ELSE @,
                      !.out = IF failed THEN "err" ELSE "run"]

\* In English: "Note something a step's body did (a write it made, a branch
\*   it took); it cannot fail on its own."
\* Literally: "if s.out is run, s with name appended to ran, else s."
Mark(s, name) == IF s.out # "run" THEN s ELSE [s EXCEPT !.ran = Append(@, name)]

\* In English: "Mark only when cond holds."
\* Literally: "if cond then Mark(s, name) else s."
Then(s, cond, name) == IF cond THEN Mark(s, name) ELSE s

-----------------------------------------------------------------------------
(* Today's flow, branch for branch as processEpochRolloverFor-            *)
(* TargetWithOptions is written (pc names follow the code's blocks).      *)

\* In English: "Move to block p, or to the end if the run failed."
\* Literally: "s with pc p if out is run, else pc c_end."
Go(s, p) == IF s.out = "run" THEN [s EXCEPT !.pc = p] ELSE [s EXCEPT !.pc = "c_end"]

\* In English: "Return: success unless a step failed."
\* Literally: "s with out ok if it was run, pc c_end."
Fin(s) == [s EXCEPT !.out = IF @ = "run" THEN "ok" ELSE @, !.pc = "c_end"]

\* In English: "applyRatification [O14]: nothing for a validation-only run
\*   without replay or without a plan; otherwise the ratify label, then
\*   either Decide + Apply now (resolving the SPO state first if missing)
\*   or keep the plan for the background job."
\* Literally: "if VO and not replay, or no plan: s; else Run ratify, then
\*   if rab or hfh or replay: (Mark spo_resolve_inline if no spo) and Mark
\*   ratify_decide_apply; else Mark ratify_defer_plan with dplan set."
CurRatify(s) ==
    IF (VO /\ in.mode # "replay") \/ ~s.r.plan THEN s
    ELSE LET s1 == Run(s, "ratify", "ratify")
         IN IF in.rab \/ in.hfh \/ in.mode = "replay"
            THEN Mark(Then(s1, ~s1.r.spo, "spo_resolve_inline"),
                      "ratify_decide_apply")
            ELSE [Mark(s1, "ratify_defer_plan")
                    EXCEPT !.r.dplan = (s1.out = "run")]

\* In English: "governance [O12]: Conway rules return a RATIFY plan when the
\*   SPO state is known or will be resolved later (snapDeferred,
\*   validation-only, Dijkstra); otherwise RATIFY runs inside governance."
\* Literally: "after Run governance: era not pre and (spo or snapDef or VO
\*   or dijkstra) -> plan TRUE; era not pre otherwise -> Mark
\*   ratify_inline_gov; pre -> unchanged."
CurGov(s) ==
    LET s1 == Run(s, "governance", "governance")
        later == s1.r.spo \/ s1.r.snapDef \/ VO \/ in.era = "dijkstra"
    IN IF in.era # "pre" /\ later /\ s1.out = "run"
       THEN [s1 EXCEPT !.r.plan = TRUE]
       ELSE IF in.era # "pre" THEN Mark(s1, "ratify_inline_gov") ELSE s1

\* In English: "One block of today's flow."
\* Literally: "the next value of c, by case on c.pc."
CStep ==
  CASE c.pc = "c_init" ->
         IF in.kind = "initial" THEN Fin(Run(c, "initial_epoch", ""))
         ELSE Go(c, "c_byron")
    [] c.pc = "c_byron" ->
         Go(IF in.byronT THEN Run(c, "byron_translation", "byron_translation")
            ELSE c, "c_jump")
    [] c.pc = "c_jump" ->
         IF in.kind = "jump" THEN Fin(Run(c, "jump_epoch", ""))
         ELSE Go(c, "c_consume")
    [] c.pc = "c_consume" ->
         Go(Then(Run(c, "ratify_consume", "ratify_consume"), in.pend,
                 "ratify_consume_write"), "c_reward")
    [] c.pc = "c_reward" ->
         Go(Then(Run(c, "reward_apply", "reward_apply"), in.rupd,
                 "rupd_applied"), "c_mir")
    [] c.pc = "c_mir" -> Go(Run(c, "mir", "mir"), "c_snap")
    [] c.pc = "c_snap" ->
         Go(IF VO THEN c
            ELSE IF in.era = "dijkstra" THEN c
            ELSE IF c.r.snapDef THEN Run(c, "snap_capture", "snap_capture")
            ELSE Then(Run(c, "snap", "snap"), in.hooks # "none", "snap_read"),
            "c_spo")
    [] c.pc = "c_spo" ->
         Go(IF ~VO /\ ~c.r.snapDef /\ in.era # "dijkstra"
            THEN [Run(c, "spo_state_resolve", "spo_state_resolve")
                    EXCEPT !.r.spo = in.hooks # "none"]
            ELSE c, "c_ppup")
    [] c.pc = "c_ppup" ->
         Go(IF ~in.classic THEN Run(c, "pparam_updates", "pparam_updates")
            ELSE c, "c_reap")
    [] c.pc = "c_reap" -> Go(Run(c, "pool_reap", "pool_reap"), "c_inact")
    [] c.pc = "c_inact" ->
         Go(Run(c, "inactivity_activation", "inactivity_activation"), "c_dsum")
    [] c.pc = "c_dsum" -> Go(Run(c, "donations_sum", ""), "c_gov")
    [] c.pc = "c_gov" -> Go(CurGov(c), "c_hfreset")
    [] c.pc = "c_hfreset" ->
         (LET s1 == IF in.hfh /\ c.r.snapDef
                    THEN [Mark(c, "discard_capture") EXCEPT !.r.snapDef = FALSE]
                    ELSE c
          IN Go([s1 EXCEPT !.r.sae = SAE], "c_rat"))
    [] c.pc = "c_rat" -> Go(IF ~c.r.sae THEN CurRatify(c) ELSE c, "c_don")
    [] c.pc = "c_don" -> Go(Run(c, "donations", "donations"), "c_ppw")
    [] c.pc = "c_ppw" ->
         Go(IF in.ppc THEN Run(c, "pparams_persist", "") ELSE c, "c_hf1")
    [] c.pc = "c_hf1" ->
         Go(IF in.thf THEN Run(c, "hardfork_transition", "hardfork") ELSE c,
            "c_hf2")
    [] c.pc = "c_hf2" ->
         Go(IF in.hfh THEN Run(c, "hardfork_intra", "hardfork") ELSE c,
            "c_pots")
    [] c.pc = "c_pots" -> Go(Run(c, "save_pots", "save_pots"), "c_rec")
    [] c.pc = "c_rec" -> Go(Run(c, "epoch_record", "epoch_record"), "c_post")
    [] c.pc = "c_post" ->
         Go(IF c.r.sae /\ in.mode = "replay" THEN CurRatify(c)
            ELSE IF c.r.sae /\ ~VO
                 THEN CurRatify([Run(Run(c, "snap_dijkstra", ""),
                                     "spo_resolve_dijkstra", "")
                                   EXCEPT !.r.spo = in.hooks # "none"])
            ELSE c, "c_persist")
    [] c.pc = "c_persist" ->
         Go(IF VO THEN c
            ELSE IF c.r.snapDef
                 THEN [Mark(c, "snapshot_event") EXCEPT !.r.sevt = TRUE]
            ELSE Run(c, "snap_persist", "snap_persist"), "c_defer")
    [] c.pc = "c_defer" ->
         Fin(IF c.r.dplan \/ c.r.sevt THEN Run(c, "defer", "defer") ELSE c)

-----------------------------------------------------------------------------
(* The target: boundary.Runner walks one fixed list of steps.             *)

\* In English: "The runner's step list in today's order. Steps are unique;
\*   three of them run RATIFY (before donations, in a replay after the epoch
\*   row, in production after the epoch row), two run HARDFORK, and two
\*   (discard_capture, snapshot_event) only update the Round."
\* Literally: "this sequence of 29 step identifiers."
Canonical ==
    <<"initial_epoch", "byron_translation", "jump_epoch", "ratify_consume",
      "reward_apply", "mir", "snap_capture", "snap", "spo_state_resolve",
      "pparam_updates", "pool_reap", "inactivity_activation",
      "donations_sum", "governance", "discard_capture", "ratify_pre",
      "donations", "pparams_persist", "hardfork_transition",
      "hardfork_intra", "save_pots", "epoch_record", "ratify_replay",
      "snap_dijkstra", "spo_resolve_dijkstra", "ratify_post",
      "snapshot_event", "snap_persist", "defer">>

\* In English: "The list the runner uses: the canonical one, or with snap
\*   and pool_reap swapped under the Reorder mutation."
\* Literally: "Canonical, or Canonical with entries 8 and 11 exchanged."
StepList ==
    IF "Reorder" \in Mut
    THEN [Canonical EXCEPT ![8] = Canonical[11], ![11] = Canonical[8]]
    ELSE Canonical

\* In English: "The name a step leaves in what ran (the three RATIFY steps
\*   all leave ratify)."
\* Literally: "ratify for the ratify_ steps, else the identifier."
Name(id) == IF id \in {"ratify_pre", "ratify_replay", "ratify_post"}
            THEN "ratify" ELSE id

\* In English: "The phase metric label of a step, "" for the untimed ones."
\* Literally: "by case on the identifier."
Label(id) ==
    CASE id \in {"initial_epoch", "jump_epoch", "donations_sum",
                 "pparams_persist", "snap_dijkstra", "spo_resolve_dijkstra",
                 "discard_capture", "snapshot_event"} -> ""
      [] id \in {"ratify_pre", "ratify_replay", "ratify_post"} -> "ratify"
      [] id \in {"hardfork_transition", "hardfork_intra"} -> "hardfork"
      [] OTHER -> id

\* In English: "Steps after which the runner returns (the first epoch and a
\*   sparse jump), and steps that only update the Round."
\* Literally: "two sets of identifiers."
Exit == {"initial_epoch", "jump_epoch"}
RoundOnly == {"discard_capture", "snapshot_event"}

\* In English: "Each step's predicate, flat, over the inputs and the Round."
\* Literally: "by case on id; TRUE for the steps that always run."
Pred(id, s) ==
  CASE id = "initial_epoch" -> in.kind = "initial"
    [] id = "byron_translation" -> in.byronT
    [] id = "jump_epoch" -> in.kind = "jump"
    [] id = "reward_apply" -> IF "RewardPred" \in Mut THEN in.rupd ELSE TRUE
    [] id = "snap_capture" -> ~VO /\ in.era # "dijkstra" /\ s.r.snapDef
    [] id \in {"snap", "spo_state_resolve"} ->
         ~VO /\ in.era # "dijkstra" /\ ~s.r.snapDef
    [] id = "pparam_updates" -> ~in.classic
    [] id = "discard_capture" -> in.hfh /\ s.r.snapDef
    [] id = "ratify_pre" ->
         ~s.r.sae /\ (~VO \/ in.mode = "replay") /\ s.r.plan
    [] id = "pparams_persist" -> in.ppc
    [] id = "hardfork_transition" -> in.thf
    [] id = "hardfork_intra" -> in.hfh
    [] id = "ratify_replay" -> s.r.sae /\ in.mode = "replay" /\ s.r.plan
    [] id \in {"snap_dijkstra", "spo_resolve_dijkstra"} -> s.r.sae /\ ~VO
    [] id = "ratify_post" -> s.r.sae /\ ~VO /\ s.r.plan
    [] id = "snapshot_event" -> ~VO /\ s.r.snapDef
    [] id = "snap_persist" -> ~VO /\ ~s.r.snapDef
    [] id = "defer" -> s.r.dplan \/ s.r.sevt
    [] OTHER -> TRUE

\* In English: "What a RATIFY step's body does: Decide + Apply now when
\*   ratifyAtBoundary, a protocol-major change (dropped by the RatifyPred
\*   mutation) or a replay asks for it, else keep the plan."
\* Literally: "if rab or (hfh and not RatifyPred) or replay: Mark
\*   spo_resolve_inline if no spo, Mark ratify_decide_apply; else Mark
\*   ratify_defer_plan and set dplan."
TgtRatify(s) ==
    IF in.rab \/ (in.hfh /\ "RatifyPred" \notin Mut) \/ in.mode = "replay"
    THEN Mark(Then(s, ~s.r.spo, "spo_resolve_inline"), "ratify_decide_apply")
    ELSE [Mark(s, "ratify_defer_plan") EXCEPT !.r.dplan = TRUE]

\* In English: "The body of a step after it ran without failing: the writes
\*   it notes and the Round fields it sets."
\* Literally: "by case on id."
Effect(id, s) ==
  CASE id = "ratify_consume" -> Then(s, in.pend, "ratify_consume_write")
    [] id = "reward_apply" -> Then(s, in.rupd, "rupd_applied")
    [] id = "snap" -> Then(s, in.hooks # "none", "snap_read")
    [] id \in {"spo_state_resolve", "spo_resolve_dijkstra"} ->
         [s EXCEPT !.r.spo = in.hooks # "none"]
    [] id = "governance" ->
         (LET later == s.r.spo \/ s.r.snapDef \/ VO \/ in.era = "dijkstra"
              s1 == [s EXCEPT !.r.sae = SAE]
          IN IF in.era = "pre" THEN s1
             ELSE IF later THEN [s1 EXCEPT !.r.plan = TRUE]
             ELSE Mark(s1, "ratify_inline_gov"))
    [] id = "discard_capture" ->
         IF "SnapReset" \in Mut THEN s ELSE [s EXCEPT !.r.snapDef = FALSE]
    [] id \in {"ratify_pre", "ratify_replay", "ratify_post"} -> TgtRatify(s)
    [] id = "snapshot_event" -> [s EXCEPT !.r.sevt = TRUE]
    [] OTHER -> s

\* In English: "One runner step: past the end, return success; a step whose
\*   predicate fails is skipped; otherwise run it (a Round-only step just
\*   notes itself), apply its body, return after an exit step, else go on."
\* Literally: "the next value of t."
TStep ==
    IF t.i > Len(StepList) THEN [t EXCEPT !.out = "ok"]
    ELSE LET id == StepList[t.i]
         IN IF ~Pred(id, t) THEN [t EXCEPT !.i = @ + 1]
            ELSE LET s1 == IF id \in RoundOnly THEN Mark(t, Name(id))
                           ELSE Run(t, Name(id), Label(id))
                     s2 == IF s1.out = "run" THEN Effect(id, s1) ELSE s1
                 IN IF s2.out = "run" /\ id \in Exit
                    THEN [s2 EXCEPT !.out = "ok"]
                    ELSE [s2 EXCEPT !.i = @ + 1]

-----------------------------------------------------------------------------

Init ==
    /\ in \in Inputs
    /\ side = "cur"
    /\ c = [pc |-> "c_init", ran |-> <<>>, lab |-> <<>>, r |-> R0(in),
            out |-> "run"]
    /\ t = [i |-> 1, ran |-> <<>>, lab |-> <<>>, r |-> R0(in), out |-> "run"]

\* In English: "Today's flow takes one block; when it has returned, the
\*   runner starts."
\* Literally: "side cur: c steps while out is run, else side becomes tgt."
CurNext ==
    /\ side = "cur"
    /\ IF c.out = "run" THEN c' = CStep /\ UNCHANGED side
       ELSE side' = "tgt" /\ UNCHANGED c
    /\ UNCHANGED <<in, t>>

\* In English: "The runner takes one step; when it has returned, done."
\* Literally: "side tgt: t steps while out is run, else side becomes done."
TgtNext ==
    /\ side = "tgt"
    /\ IF t.out = "run" THEN t' = TStep /\ UNCHANGED side
       ELSE side' = "done" /\ UNCHANGED t
    /\ UNCHANGED <<in, c>>

\* In English: "Both have returned: nothing more happens."
\* Literally: "side done and every variable unchanged."
Done == side = "done" /\ UNCHANGED vars

Next == CurNext \/ TgtNext \/ Done

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(CurNext \/ TgtNext)

-----------------------------------------------------------------------------
(* Observables and properties.                                             *)

\* In English: "Is sequence a a subsequence of b (same order, gaps allowed)?"
\* Literally: "a empty: TRUE; b empty: FALSE; equal heads: recurse on both
\*   tails; else recurse on a and the tail of b."
RECURSIVE SubSeqOf(_, _)
SubSeqOf(a, b) ==
    IF a = <<>> THEN TRUE
    ELSE IF b = <<>> THEN FALSE
    ELSE IF Head(a) = Head(b) THEN SubSeqOf(Tail(a), Tail(b))
    ELSE SubSeqOf(a, Tail(b))

\* In English: "The step names in canonical order, and the names of steps
\*   (as opposed to body notes)."
\* Literally: "Name mapped over Canonical; its range."
CanonicalNames == [i \in 1 .. Len(Canonical) |-> Name(Canonical[i])]
StepNames == {CanonicalNames[i] : i \in 1 .. Len(Canonical)}

\* In English: "The steps (not the body notes) a run performed."
\* Literally: "the elements of s.ran that are step names."
Steps(s) == SelectSeq(s.ran, LAMBDA x : x \in StepNames)

\* In English: "What the apply loop publishes after a successful commit:
\*   the epoch (first, jumped or next), which pparams (enacted by
\*   governance, updated by the Shelley update system, or carried), and
\*   the job handoffs and events that follow. Nothing for a failed run or a
\*   validation-only run."
\* Literally: "none unless out ok and mode prod; else a record derived
\*   from what ran."
Pub(s) ==
    IF s.out # "ok" \/ in.mode # "prod" THEN "none"
    ELSE [epoch |-> in.kind,
          pp |-> IF "pparams_persist" \in {s.ran[i] : i \in DOMAIN s.ran}
                 THEN "enacted"
                 ELSE IF "pparam_updates" \in {s.ran[i] : i \in DOMAIN s.ran}
                 THEN "updated" ELSE "carried",
          job |-> "defer" \in {s.ran[i] : i \in DOMAIN s.ran},
          evt |-> in.kind = "next"]

\* In English: "The target performs exactly today's steps and body notes,
\*   in today's order."
\* Literally: "when done, c.ran = t.ran."
SameRun == side = "done" => c.ran = t.ran

\* In English: "The target records exactly today's phase metrics: the same
\*   labels, in order, with the same success flags."
\* Literally: "when done, c.lab = t.lab."
SameLabels == side = "done" => c.lab = t.lab

\* In English: "The target fails or succeeds as today and publishes the same
\*   values, job handoff and event."
\* Literally: "when done, c.out = t.out and Pub(c) = Pub(t)."
SameOutcome == side = "done" => (c.out = t.out /\ Pub(c) = Pub(t))

\* In English: "Today's flow never runs a step out of the documented order
\*   and never runs one twice (each step at most once per boundary)."
\* Literally: "once c returned, its steps are a subsequence of the
\*   canonical names."
CurrentFollowsList == c.out # "run" => SubSeqOf(Steps(c), CanonicalNames)

\* In English: "The same for the runner."
\* Literally: "once t returned, its steps are a subsequence of the
\*   canonical names."
TargetFollowsList == t.out # "run" => SubSeqOf(Steps(t), CanonicalNames)

\* In English: "A validation-only rollover records no phase metric; a failed
\*   one publishes nothing and hands nothing off."
\* Literally: "VO implies c.lab empty; c.out err implies Pub(c) = none."
QuietRuns == /\ VO => c.lab = <<>>
             /\ c.out = "err" => Pub(c) = "none"

\* In English: "Every behaviour ends with both runs done."
\* Literally: "eventually side = done."
Terminates == <>(side = "done")

TypeOK ==
    /\ in \in Inputs
    /\ side \in {"cur", "tgt", "done"}
    /\ c.out \in {"run", "ok", "err"}
    /\ t.out \in {"run", "ok", "err"}
    /\ t.i \in 1 .. Len(Canonical) + 1
=============================================================================
