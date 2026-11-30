# Epoch boundary (LedgerState refactor, phase 8)

The epoch rollover as Dingo runs it (`Mode = "current"`) and as the
refactor plan's `boundary.Runner` would run it (`Mode = "target"`): an
explicit list of named steps `func(ctx, txn, *Round) error` in one
transaction, published after the commit, with the job handoff kept where
it is today. Two modules:

| Module | What it checks | Dingo (base `9c3aae104`, `ledger/`) |
| --- | --- | --- |
| `BoundaryOrder.tla` | inside the transaction: which steps run, in which order, under which predicates, which phase metrics are recorded, what a failed step leaves; the runner against today's flow over every enumerated boundary shape | `chainsync.go` 9541-10437 `processEpochRolloverForTargetWithOptions`, `epoch_rollover_phase_timing.go`, `governance/epoch.go` 180-552, `epochengine/reward_calculation.go` 52-125 |
| `BoundaryCommit.tla` | around the transaction: fences, commit callbacks, publish, event, the boundary block, peer rollbacks at any point | `state.go` 8548-9164 (rollover in `processBlocksFromSource`), 4654-5259 and 5506-5703 (peer rollback), `ratification_deferred.go` 76-133 |

It composes with the sibling specs and does not repeat them:
`ledgerstate-jobs` `RewardJob` models the boundary's fence bump (`BFence`),
the precompute-or-inline read (`BOpen`/`BRead`, `NotBothKinds`) and the
rollback bracket; `GovJob` models `ratify_consume`'s wait on `decided`
(`BWait`), the record and the job pointer (`BCb1`/`BCb2`), and the drop on
rollback. `ledgerstate-write` models the chunk's tip check, the writer
mutex and the AfterCommit order; `ledgerstate-leaf` the publication fence.
Here the fence bump is one log-free step, `ratify_consume` is one step,
and the boundary block is one atomic chunk with its tip check.

No reference implementation rule covers Dingo's phase labels, publish or
job handoff; those properties are UNSOURCED against cardano-node and stated
from the code and the plan. The phase content is compared with the Agda
spec below (`SPEC-INDEX.md`).

## The code, traced

### Who runs the rollover

| Caller | file:line | Transaction | Phase metrics | Publishes |
| --- | --- | --- | --- | --- |
| apply loop, block past the epoch end (`needsEpochRollover`, set 9604/9675) | `state.go` 8850 | one `SubmitAsyncDBTxn` (8711-8719): worker pool, no writer mutex, no tip check; with a pending unticked Leios closure `submitBlockApplyDBTxn` (tip check under `transactionEventMutex`) | yes | yes (8896-9164) |
| start-up, empty database | `state.go` 12242 | the start-up transaction | none (returns at the initial-epoch exit) | the caller assigns fields directly |
| forge tick, validation-only | `state.go` 15979 | caller's, discarded | none (`timePhase` is a no-op) | no |
| fork candidate, validation-only | `fork_candidate.go` 718 | caller's, discarded | none | no |
| governance boundary replay | `governance_boundary_rebuild.go` 298 | its own, always rolled back (210-228) | none | no |

There is no replay/recovery caller that commits: recovery re-applies blocks
through the apply loop, which crosses the boundary again.

### The transaction (apply loop)

Before it: `fenceRewardPrecompute` (8707), `beginTxValidationTransition`
(8721). Inside it, before the rollover: the unticked closure (8724-8728),
era authorization (8743-8778), era-transition preparation (8826-8840). Then
the rollover, below. On error: `finishValidationTransition`, reject or
complete the read result, return (8878-8893): AfterCommit callbacks never
ran, nothing is published.

### Phases, confirmed (source order)

Label = the `phase` value of `epoch_rollover_phase_duration_seconds` and the
`epoch rollover phase` debug log (recorded on success and on failure;
`epoch_record` only on success). "Label if" is the predicate for the step to
run at all; "body skips if" is a predicate inside a step whose label is still
recorded. VO = validation-only (tick, fork candidate, replay).

| # | Step | Label | chainsync.go | Label if | Body skips if | Reads / writes | Agda (SPEC-INDEX) |
| --- | --- | --- | --- | --- | --- | --- | --- |
| x1 | initial epoch, return | - | 9600-9657 | `currentEpoch.SlotLength == 0` | - | nonce, `SetEpoch` 0 | none |
| 0 | `byron_translation` | yes | 9659-9693 | ended epoch Byron, working era not | - | reserves from translated UTxO | none (Byron) |
| x2 | sparse jump, return | - | 9700-9761 | `target != ledgerEpoch+1` | - | one epoch row + nonce | NEWEPOCH-Not-New (identity on ledger state) |
| 1 | `ratify_consume` | yes | 9821-9829 | always | no pending record | waits `job.decided`, writes the previous boundary's marks, deletes the record | no step: spec holds `fut'` in state |
| 2 | `reward_apply` | yes | 9831-9846 | always | `!ShouldApplyStakeRewardUpdate` | precompute rows or inline calc; credits, pots; AfterCommit compaction (`reward_calculation.go` 1291); halt + `FatalErrorFunc` on unappliable update (52-87) | `applyRUpd` (NEWEPOCH-New) |
| 3 | `mir` | yes | 9858-9866 | always | no MIR rows (Conway+) | MIR credits, pot transfers | none (Shelley) |
| 4a | `snap_capture` | yes | 9896-9904 | `!VO && era<Dijkstra && snapDeferred` | - | retiring pools' stake rows into the snapshot manager's in-memory `deferredCaptures` | SNAP (deferred) |
| 4b | `snap` | yes | 9905-9913 | `!VO && era<Dijkstra && !snapDeferred` | stake hook nil | SNAP-point stake into the manager's `pendingBoundary` (keyed by txn) | SNAP |
| 5 | `spo_state_resolve` | yes | 9932-9946 | `!VO && !snapDeferred && era<Dijkstra` | hook nil (state nil) | peeks the stash: Round SPO state | `mkStakeDistrs (mark ss')` |
| 6 | `pparam_updates` | yes | 9948-9976 | `!classicPParamsApplied` | - | Shelley update proposals; pparams | none (PPUP) |
| 7 | `pool_reap` | yes | 9997-10005 | always | none retiring | pool deposits refunded, pools retired | EPOCH `pState'` (SD-4) |
| 8 | `inactivity_activation` | yes | 10012-10020 | always | already active / off | CIP-0163 marker, expiry stamps | none |
| - | donation sum | - | 10032-10039 | always | - | reads ended-epoch donations (RATIFY seed) | EPOCH `utxoSt.donations` |
| 9 | `governance` | yes | 10042-10066 | always | pre-Conway pparams (`governance/epoch.go` 193-197) | ENACT previous ratified (with a re-check, SD-7), DROP, orphans, dormant-DRep bump, RATIFY seed; returns a plan, or runs RATIFY inline when no SPO state and none deferred (518-533) | EPOCH result |
| - | discard capture | - | 10076-10082 | `hardForkHere && snapDeferred` | - | in-memory; Round `snapDeferred = false` | none |
| 10 | `ratify` | yes | 10084-10120 (called 10126-10130) | `!snapshotAfterEnactment && (!VO \|\| replay) && plan` | - | Decide+Apply if `ratifyAtBoundary \|\| hardForkHere \|\| replay`, else Round `deferredPlan` | EPOCH premise RATIFIES |
| 11 | `donations` | yes | 10137-10145 | always | - | donations into treasury | EPOCH `treasury + donations` |
| - | pparams persist | - | 10146-10172 | `govOut.PParamsChanged` | - | `SetPParams`, V2 cost-model marker | ENACT result installed (`es`) |
| 12a | `hardfork` | yes | 10246-10261 | transition majors non-empty | - | `applyTransitionHardForkRules` | none (SD-5) |
| 12b | `hardfork` | yes | 10267-10281 | old and new major known and different | - | `applyIntraEraHardForkRule` | none (SD-5) |
| 13 | `save_pots` | yes | 10289-10299 | always | - | AdaPots row for the new epoch | none |
| 14 | `epoch_record` | yes, after success only (10365-10368) | 10301-10368 | always | - | `CalculateEpochNonce`, `SetEpoch`, `GetEpochs` | none (nonce outside spec) |
| - | Dijkstra SNAP + SPO resolve, then `ratify` | `ratify` only | 10371-10402 | `snapshotAfterEnactment && !VO` (replay: `ratify` only) | - | post-enactment SNAP read; RATIFY after the epoch row | none (spec is Conway) |
| 15 | `snap_persist` | yes | 10409-10423 | `!VO && !snapDeferred` (after the reset above) | snapshot hook nil | mark row (`CaptureEpochBoundarySnapshot`), deferred reward stake inputs | SNAP result persisted |
| - | snapshot event | - | 10412-10414 | `!VO && snapDeferred` | - | Round snapshot event for the job | none |
| 16 | `defer` | yes | 10424-10435 | `deferredPlan \|\| snapshotEvt` | - | `SavePendingRatification` (ID = `ratificationSeq.Add(1)`), AfterCommit job start | none |

`snapDeferred` = `!VO && deferred-capture hook && stake hook && snapshot hook
&& !ratifyAtBoundary && era == Conway && !DelegatorInactivityEnabled`
(9882-9888). `snapshotAfterEnactment` = era >= Dijkstra or the enacted
major >= Dijkstra (10121-10125).

So the real list has 18 labels, not the plan's 16 (`snap_persist`, `defer`
are missing there); `hardfork` can be recorded twice in one boundary,
`ratify` once but in one of two places (before `donations`, or after
`epoch_record` when SNAP moves after enactment), and 7 steps are untimed.
The runner list in `BoundaryOrder` (`Canonical`) has 29 steps.

### After the commit (apply loop, `state.go`)

1. Inside `Txn.Commit`, on the worker, in registration order: the live-set
   apply, the AVVM UTxO event (`epoch_engine.go` 186), compaction queue,
   snapshot capture metrics, the ratification job's pinned read and start
   (`ratification_deferred.go` 101-131). These run before the commit returns,
   so before the publish.
2. Rollover duration metrics (8869-8877), on failure too.
3. `ls.Lock`; era transitions; `epochCache`, `currentEpoch`, `currentEra`,
   `currentPParams`, `ledgerEpoch`, V2 marker, checkpoint flag, epoch gauge;
   transition info; `publishSnapshotsLocked`; unlock (8896-8930).
   `currentTip` is not touched. Then `finishValidationTransition`.
4. `Scheduler.ChangeInterval` (8932-8948).
5. `EpochTransitionEvent` only if the new epoch is the snapshot epoch + 1
   (not for a jump), after `MarkEpochEmitted` (8950-9002). Its subscribers:
   reward precompute queues the next round when the event carries a nonce
   (`reward_precompute_schedule.go` 93-125); the snapshot manager logs a
   conceptual mark/set/go rotation and prunes old snapshots in its own
   transaction (`snapshot/manager.go` 617-664, `rotation.go` 1121-1145).
6. `HardForkEvent` for a pparam-driven era change, then one per era
   transition not already emitted (9004-9147).
7. `cleanupBlockNoncesBefore` in its own write transaction under `ls.Lock`
   (9149-9164).

### Rollback in or across the boundary

The rollover holds no lock a peer rollback takes: no `transactionEventMutex`
(unless an unticked closure is pending), and not the gather lock, which the
reader holds only while gathering (`state.go` 6942-6975). A peer rollback
(`rollbackChainAndStateDeferredDepthIf` 5506) truncates in its own
transaction (4942) every row stamped after the point
(`database/truncate.go` 126); boundary rows are stamped with the boundary
slot, so a point before it removes the whole boundary, including its
pending ratification record (`discardPendingRatificationAfterSlot`, 4688,
GovJob). It then re-reads the epochs from the database and publishes them
with the new tip (5158-5215). A point at or after the boundary slot keeps
the boundary. Nothing re-emits an epoch event backwards; the reward fences
and record drop are RewardJob's and GovJob's.

Two windows follow (F-B1): a truncation between the rollover's commit and
its publish is overwritten by the publish (stale epoch, era and pparams);
a truncation between the loop's snapshot and the rollover transaction lets
the boundary commit on top of the truncated ledger. In both, the boundary
block's chunk then fails its tip check and the pipeline restarts; what
follows the restart was not traced.

## The model

`BoundaryOrder`: the constants choose which shapes are enumerated (`Kinds`,
`Modes`, `EraSet`, `HookSet`, `Flags`) and which step may fail (`Faults`);
`Mut` holds target mutations. The current side is a program counter per code
block (`c_snap` ... `c_defer`); the target is `Canonical` walked by index
with one flat `Pred` per step and an `Effect` that updates the Round
(`snapDef`, `spo`, `plan`, `dplan`, `sevt`, `sae`). Observables: `ran` (steps
and body notes such as `rupd_applied`, `ratify_defer_plan`), `lab` (labels
with success flags), `Pub` (published epoch kind, pparams source, job
handoff, event).

`BoundaryCommit`: the apply goroutine (`LSnap` ... `LBlock`), `RB` peer
rollbacks (one each, symmetric), `FailAllowed` aborts. Observables: `pub`,
`rows`, `tip`, and `log` (commit, job, publish, epoch_evt, block, trunc,
rb_publish, tagged with the attempt).

| Property | Module | Meaning |
| --- | --- | --- |
| `SameRun`, `SameLabels`, `SameOutcome` | Order | the runner performs today's steps and body notes, records today's labels, fails/succeeds and publishes as today |
| `CurrentFollowsList`, `TargetFollowsList` | Order | each run's steps are a subsequence of `Canonical`: documented order, each step at most once |
| `QuietRuns` | Order | validation-only runs record no metric; a failed run publishes and hands off nothing |
| `PubAfterCommit`, `NoPublishOnAbort` | Commit | the epoch (era, pparams, nonce) is published only after its commit; an aborted attempt never |
| `JobPinned` | Commit | the job pins its read before the boundary block commits |
| `FenceBracket` | Commit | the publication-fence bracket spans transaction and publish |
| `EventOrder` | Commit | commit < publish < epoch event, and commit < job, per attempt |
| `PublishedDurable`, `RowsOnTip` | Commit | when quiet, the published epoch is the newest durable boundary; no boundary row beyond tip epoch + 1 (both fail today: F-B1) |
| `Terminates` | both | liveness |

## Results

TLC `-workers auto`, `-metadir` under heavy-run's TMPDIR; symmetry over `RB`
in the two safety configs of `BoundaryCommit`.

| Config | Shape | Result (distinct states) |
| --- | --- | --- |
| `BoundaryOrderCurrent` | every kind, mode, era, hook set, all 10 flags; no failure (11,523 shapes) | passes `TypeOK CurrentFollowsList QuietRuns` (656,663) |
| `BoundaryOrderTarget` | same shapes, runner vs today | passes `SameRun SameLabels SameOutcome CurrentFollowsList TargetFollowsList QuietRuns` (656,663) |
| `BoundaryOrderTargetFaults` | prod and vo, 6 flags, any one of 25 steps failing (20,020 shapes) | passes `SameRun SameLabels SameOutcome QuietRuns` (844,068) |
| `BoundaryOrderTargetLive` | `FairSpec` | `Terminates` passes (174) |
| `BoundaryOrderTargetReorderBug` | mutation: `snap` after `pool_reap` | **fails** `SameRun` |
| `BoundaryOrderTargetRewardPredBug` | mutation: `reward_apply` skipped when no update is due | **fails** `SameLabels` (label lost) |
| `BoundaryOrderTargetSnapResetBug` | mutation: Round keeps `snapDeferred` after a major change | **fails** `SameRun` (`snapshot_event`+`defer` instead of `snap_persist`) |
| `BoundaryOrderTargetRatifyPredBug` | mutation: inline RATIFY ignores the major change | **fails** `SameRun` |
| `BoundaryCommitCurrent` | K=3, 2 rollbacks, aborts | passes `TypeOK PubAfterCommit NoPublishOnAbort JobPinned FenceBracket EventOrder` (109,344) |
| `BoundaryCommitTarget` | same, runner | passes the same (109,344) |
| `BoundaryCommitCurrentLive`, `TargetLive` | `FairSpec`, K=2, 1 rollback | `Terminates` passes (665; 665) |
| `BoundaryCommitCurrentStalePublishBug`, `TargetStalePublishBug` | F-B1 (a) | **fail** `PublishedDurable` (623; 616): LSnap LFence LCommit LCallback RTruncate RPublish LPublish ... |
| `BoundaryCommitCurrentTruncatedBaseBug`, `TargetTruncatedBaseBug` | F-B1 (b) | **fail** `RowsOnTip`: ... LSnap LFence RTruncate LCommit |
| `BoundaryCommitTargetPublishBeforeCommitBug` | mutation | **fails** `PubAfterCommit` (3) |
| `BoundaryCommitTargetHandoffLateBug` | mutation: job handoff after the boundary block | **fails** `JobPinned` (10) |
| `BoundaryCommitTargetFenceEarlyBug` | mutation: bracket closed before publish | **fails** `FenceBracket` (5) |

## Three-way table

| Behaviour | Code (9c3aae104) | Model | Plan target | Note |
| --- | --- | --- | --- | --- |
| Trigger | apply loop at the first block past the epoch end; start-up initial epoch; three validation-only callers | `Inputs.kind`, `Inputs.mode` | `apply.Loop` calls `Cross` | validation-only callers must keep recording no metric (`QuietRuns`) |
| Transaction | one, worker pool, no writer mutex, no tip check (closure case: chunk path) | `LCommit` | "Write(rollover job)", one transaction | P6 ownership-only: no new serialization, so F-B1 stays |
| Phase list | 18 labels + 7 untimed steps + 2 exits, nested branches (table above) | `CStep` vs `Canonical` | "16 phase methods" in today's order | the runner needs 29 steps; `hardfork` and the RATIFY placement repeat |
| Skip predicates | step-level vs body-level (label kept) | `Pred` vs `Effect`; `RewardPredBug` | "same skip predicates" | hoisting a body predicate into the step changes the phase metric |
| Round | `snapDeferred` mutated after governance; SPO state; plan; deferred plan; snapshot event; `snapshotAfterEnactment` | `R0`, `Effect` | ended epoch, target era, earlier values | `SnapResetBug` |
| Failed phase | label recorded with error (not `epoch_record`); txn aborts; no callback, no publish | `Run`, `LAbort` | aborts, nothing published | identical |
| Reward update | consumed inside `reward_apply` (precompute if complete, else inline) | RewardJob `BOpen`/`BRead` | "take precomputed or compute inline" | unchanged; both kinds reachable |
| Ratification | `ratify_consume` waits for and writes the last boundary's decision; `ratify` decides now or defers; `defer` saves the record | GovJob; `ratify_*` steps | "take ratification result", "start next job" | F-J4 stays (GovJob) |
| Job start | in the commit callback, before the publish (pins the read before any later block) | `LCallback`, `JobPinned` | after publish (diagram) | must stay in the commit hook: `HandoffLateBug` |
| Publish | after commit under `ls.Lock`; epoch, era, pparams, epochCache, ledgerEpoch; tip untouched | `LPublish`, `PubAfterCommit` | `tip.Store.Publish` after commit | `PublishBeforeCommitBug` |
| Event | EpochTransition after publish, only for epoch+1; next reward round from its subscriber; HardFork events after it | `LEvent`, `EventOrder` | "epoch transition event, mark/set/go rotation" | rotation is a log line; the mark row is written by `snap_persist` or the job |
| Rollback across the boundary | truncation by slot removes the boundary and its record; republish from the database | `RTruncate`, `RPublish` | unchanged | F-B1 windows (both modes) |

## Refinement

Order: the target's observables equal today's on every enumerated shape,
with and without a failing step (`SameRun`, `SameLabels`, `SameOutcome`):
equality of the observable sequences, not just a subset. Each mutation the
plan could plausibly introduce breaks it.

Commit: the target's steps are today's under the identity map on `pub`,
`rows`, `tip` and `log`: `tip.Store.Publish` replaces the field assignments
and `publishSnapshotsLocked` at the same position, and the job handoff stays
in the commit hook. Both modes pass the same properties and fail
`PublishedDurable` and `RowsOnTip` the same way (F-B1 is kept).

## Spec comparison (Agda, `SPEC-INDEX.md`)

Order checked against NEWEPOCH (Fig. 79 p.79) and EPOCH (Fig. 78 p.78):
`reward_apply` first matches `applyRUpd`; `snap` after it and before
`pool_reap`/`governance` matches SNAP reading the pre-EPOCH state;
`spo_state_resolve` uses the new mark as RATIFIES does; `donations` after
withdrawals matches `treasury ∸ totWithdrawals + donations`. The sparse jump
matches NEWEPOCH-Not-New on ledger state. The dormant-DRep bump runs after
DROP and orphan removal over the proposals still active, as `null govSt'`
does (read, not tested). CC hot keys: no boundary pruning step; the
committee set filters authorizations by the member's term start at read
time (`committee_set.go` 189), which drops a removed-and-re-added member's
old key as `ccHotKeys ∣ ccCreds` does (read, not tested; not recorded).
New: SD-7 (ratified proposals re-checked at enactment). `ratify_consume`,
`mir`, `pparam_updates`, `inactivity_activation`, `hardfork`, `save_pots`,
`epoch_record`, `snap_persist`, `defer` have no spec step.

## Not modelled

Phase bodies and their database reads; the era-transition preparation and
era authorization inside the transaction; the unticked-closure variant's
chunk path; `Scheduler.ChangeInterval`, the HardFork events and nonce
cleanup as separate steps; the slot clock's own epoch event; what the
pipeline does after the restart that follows F-B1; the snapshot manager's
pruning transaction; start-up's direct field assignment.
