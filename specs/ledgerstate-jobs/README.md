# Ledger jobs and set staging (LedgerState refactor, phase 7)

The background jobs `LedgerState` schedules around the epoch boundary, and
the staging of the in-memory LedgerDB sets, as the code is
(`Mode = "current"`) and as the refactor plan's `rewardjob.Runner`,
`govjob.Runner` and `sets.Stage` would have them (`Mode = "target"`).
Three modules, one per component:

| Module | Component | Dingo files (base `9c3aae104`, `ledger/`) |
| --- | --- | --- |
| `RewardJob.tla` | `rewardjob.Runner`: reward precompute rounds, credit compaction, the boundary's fence, the rollback bracket | `reward_precompute_schedule.go`, `reward_precompute_chunked.go`, `reward_credit_compaction.go`, `reward_stake_input_deferred.go`, `state.go` 4848-4931, 3850-3856, 8707; `epochengine/reward_precompute_chunked.go`, `epochengine/reward_calculation.go` |
| `GovJob.tla` | `govjob.Runner`: the deferred ratification job, its retry and drop | `ratification_deferred.go`, `epochengine/ratification.go`, `state.go` 4872, 3856 |
| `SetStage.tla` | `sets.Stage`: staged batches, apply on commit, readers | `utxo_set.go`, `nonce_set.go` 252-333, the `*_set.go` readers |

It composes with `ledgerstate-write`: the writer mutex there is `tem`
here, `rewardPrecomputeWriteMu` is `wmu` (M-WRITE's `fence`), with the same
ranks (writer 30, fence 60). The block-apply chunk, the rollback paths'
own ordering and the publish are M-WRITE's and are abstracted here to what
the jobs observe: a boundary transaction, a rollback bracket and truncation.
The epoch-boundary phase order is M-BOUNDARY's. No reference
implementation rule covers Dingo's scheduling of these jobs (the Haskell
node pulses RUPD and the DRep distribution inside the ledger state, with no
background writer); the properties are UNSOURCED against cardano-node and
stated from the plan and the code's own comments.

## The code, traced

### Goroutines

| Goroutine | Started by | Joined by | Notes |
| --- | --- | --- | --- |
| reward precompute worker `runRewardPrecompute` | `go` from whoever queues (`reward_precompute_schedule.go` 125, 210; `state.go` 4924): the EpochTransition subscriber, start-up, the rollback bracket's exit, the pre-Babbage retry | `rewardPrecomputeWG`; `Add` under `rewardPrecomputeMu` with a closed check (134-146); `Close` takes the mutex once then waits (3850-3854) | at most one runs (`rewardPrecomputeRunning`); the newest transition replaces the pending one |
| credit compaction | `rewardCreditCompactionWG.Go` (`reward_credit_compaction.go` 59) from the boundary's AfterCommit (`epochengine/reward_calculation.go` 1291), start-up (`state.go` 3239), the rollback exit (4892, 4931) | `rewardCreditCompactionWG` (3855); start under `rewardPrecomputeMu` with a closed check | started from inside a commit callback; retry timer selects on `closeCh` |
| ratification job | `go` from the boundary transaction's AfterCommit (`ratification_deferred.go` 101-131), on the committing worker | `ratificationWG` (3856); `Add` under `ratificationMu` after a closed read, but Close takes no `ratificationMu` | F-J1 |
| ratification retry | `go applyRatificationJob` (431) from the rollback bracket's deferred `retryRatificationApply` | none | F-J2 |

### Fences

| Fence | Bumped | Checked | Semantics found |
| --- | --- | --- | --- |
| `rewardPrecomputeFence` | +1 under `rewardPrecomputeWriteMu` by `fenceRewardPrecompute` before the boundary transaction opens (`state.go` 8707, `mid_epoch_era.go` 194) | loaded at resolve (`epochengine/reward_precompute_chunked.go` 296); compared in every chunk transaction under `rewardPrecomputeWriteMu` (`reward_precompute_chunked.go` 485) | stops a chunked round resolved before the bump; a round resolved after the bump carries the new value and writes while the boundary transaction is open (F-J5); the single-pass write never checks it (F-J5) |
| `rewardInputGeneration` | +1 at the bracket's entry under `rewardPrecomputeWriteMu` and `rewardPrecomputeMu`, +1 at its exit under `rewardPrecomputeMu` (`state.go` 4867, 4875) | loaded at resolve, after the read transaction's first read (F-J3); compared in each chunk (485), single-pass (`reward_calculation.go` 2632-2637), the pre-Babbage retry (170, 199) | with `rewardInputRollbackActive`, any write that passed the guard commits before the truncation (the write holds the lock from guard to commit); invalidates every round whose load preceded the bracket |
| `rewardInputRollbackActive` | +1/-1 with the generation | every background write under `rewardPrecomputeWriteMu`: chunks, single-pass, compaction (`reward_credit_compaction.go` 141), stake inputs (`reward_stake_input_deferred.go` 59), ratification (`ratification_deferred.go` 203) | no background write commits between the bracket's entry and exit (model: `NoWriteWhileRollback` holds) |
| `ratificationSeq` | +1 for each boundary's record (`ratification_deferred.go` 86) | the record (with its ID) is compared in the write transaction (`epochengine/ratification.go` 137); the published job pointer `ratificationJob` is compared under `ratificationMu` before the write lock (188) | identifies the boundary; does not keep the job's write and the next boundary's consume apart (F-J4) |

Who writes under which guard:

| Write | `active` | generation | fence | mark row | credited/record |
| --- | --- | --- | --- | --- | --- |
| precompute chunk | yes | yes | yes | yes | credited |
| single-pass precompute | yes | yes | **no** | yes | already applied |
| stake-input completion | yes | no | no | no | no |
| credit compaction | yes | no | no | no | no |
| ratification apply | yes | no | no | no | record ID, published job |

### Locks

`rewardPrecomputeWriteMu` → `rewardPrecomputeMu` (the bracket, `state.go`
4848-4849); nothing takes them in the other order. Background writes hold
`rewardPrecomputeWriteMu` from guard through commit and open their own
transaction (no writer mutex, no pool). The reconciliation and iterator
rollbacks take it while holding `transactionEventMutex`; the peer rollback
while holding `chainsyncMutex` and the gather lock. `ratificationMu` and
`tachysMu` are leaves (`tachys.go` 54 guards the leader-selector build,
nothing else). Sets: `utxoSetApplyMu` → `utxoSetMu` (forget under the write
side, `utxo_set.go` 660-662; readers copy the map under the read side);
staging takes `utxoSetMu` alone; no site found taking `utxoSetApplyMu`
while holding `utxoSetMu` (not found by grep of every lock site in
`ledger/`). The apply runs in AfterCommit, so under `transactionEventMutex`
for chunks: writer → sets, as the plan orders.

### Set readers during apply

A committed batch stays in `utxoSetBatches` until its AfterCommit applies
it; apply and forget are one critical section under the write side of
`utxoSetApplyMu`; readers hold the read side across copying the map,
checking `IsCommitted` per batch and merging. So a reader sees each
committed batch exactly once, either in the set or merged over it, and
never a batch applied and still merged, or forgotten and not applied.

## The model

| Constant | Module | Meaning |
| --- | --- | --- |
| `Mode`, `Mut` | Reward, Gov | current or target; target mutations, one per `*Bug.cfg` |
| `R`, `Chunks`, `Single` | Reward | rounds (boundary r consumes round r), chunks per round, rounds on the single-pass path |
| `GenRead` | Reward | `"after"`: fences loaded after the read (the code); `"before"`: the fix |
| `BgWriter`, `RecovHoldsWriter` | Reward | background writes take the writer mutex (M-WRITE's target; FALSE is the P6 ownership-only decision); rollbacks hold it across their bracket |
| `RollbackMovesMark`, `Compaction` | Reward | a rollback may change the mark row; model compaction |
| `DropRollback` | Reward | one rollback may also remove the latest committed boundary (uncredit its round; the block goroutine redoes it; before its commit callback it still runs). FALSE: only the earlier assumption, kept as the `Between` controls |
| `K`, `DropRollback`, `DrainTimeout`, `RolloverRB`, `Wk` | Gov | boundaries; one rollback may remove the latest boundary; Close's block-processing join may time out; a rollback may commit between a boundary's commit and the end of its commit callback (FALSE: only between boundaries, the earlier assumption, kept as the `Between` controls); the runner's goroutine |
| `RB` | Reward, Gov | rollback goroutines, one rollback each (symmetric) |
| `Writers`, `Readers`, `Aborts` | Sets | write transactions, readers, a writer may roll back |

Target differences: the runner's goroutines start in `Init` (Start) and
wait for a wake-up; queueing and commit callbacks set a pending slot or
append a task instead of starting a goroutine; Close cancels one context
and waits on one wait group; each write checks, as its pre-condition,
exactly the fence set today's code checks at that write; with `BgWriter`
the job takes the writer mutex before `rewardPrecomputeWriteMu`. The
ratification runner runs job decisions and retries one at a time on its
goroutine (today they run on separate goroutines, guarded by `applying`).
`sets.Stage` keeps the algorithm, so `SetStage.tla` has no mode: its
target is its current behaviour under the identity map, and its
mutations are the moves that would break it.

### Properties

| Property | Module | Meaning |
| --- | --- | --- |
| `FenceHeld` | Reward | no precompute write commits after the fence moved since its round loaded it (the stale-job class) |
| `NoWriteInBoundary` | Reward | no precompute write for a round commits between its boundary's fence bump and commit |
| `NoStaleWrite`, `ConsumeFresh` | Reward | no precompute write from inputs a rollback changed; the boundary uses only a fresh precompute |
| `NoWriteWhileRollback` | Reward | no background write commits while a rollback is active |
| `GuardsMatchToday` | Reward | the target's pre-condition at every write equals today's guard there |
| `NotBothKinds` | Reward | probe: one boundary uses a precompute and another computes inline (expected to fail: both reachable) |
| `RatifyOnce`, `NoLostRecord` | Gov | a decision is written once; every saved record is pending, written, or dropped with its boundary |
| `SettledDurable` | Gov | a settled job's decision is durable, its boundary gone, or its record pending again with no job (the F-J6 state) |
| `NoOrphanRecord` | Gov | no boundary fails on a pending record with no published job |
| `NoApplyDropped` | Gov | a dropped boundary's decision is never written (job whose fence moved never writes) |
| `NoWriteAfterClose`, `CloseJoins`, `CloseJoinsJobs` | Reward, Gov | no job write after Close returned; no job goroutine running after it |
| `NoDoubleCount`, `NoLostBatch`, `AllApplied` | Sets | a reader never merges a batch the set holds; sees every batch committed before it locked; every committed batch is applied and forgotten |
| `LockOrder` | all | a goroutine waits for a lock only while holding earlier ones (writer 30, fence 60, `rewardPrecomputeMu` 62, `utxoSetApplyMu` 70, `utxoSetMu` 72) |
| deadlock check | all | on; `Terminated` stutters |
| `Terminates`, `PendingServed` | Reward, Gov | liveness: everything ends; a queued round is taken |

## Results

TLC, `-workers auto`, symmetry over `RB` (Reward, Gov) and over `Writers`
and `Readers` (Sets) in the safety configs. Constants are in each config.
The larger configs need TLC's `-metadir` off a full tmpfs `/tmp`;
`scripts/run-model.sh` writes `states/` in the spec directory and failed
three of them with disk errors on this host (they pass with `-metadir`).

| Config | Shape | Result (distinct states) |
| --- | --- | --- |
| `RewardJobCurrent` | today; chunked rounds, 2 rollbacks, compaction | passes `TypeOK LockOrder FenceHeld NoWriteWhileRollback NoWriteAfterClose CloseJoins GuardsMatchToday` (15,417,693) |
| `RewardJobCurrentBetween`, `RewardJobTargetBetween` | control: no committed boundary removed (`DropRollback = FALSE`) | pass as the main configs (4,912,017; 7,057,450, the earlier counts) |
| `RewardJobCurrentSingle` | today; round 1 single-pass | passes the same minus `FenceHeld` (21,753,633) |
| `RewardJobTarget` | runner, jobs inside the writer mutex | passes as `RewardJobCurrent` (21,987,233) |
| `RewardJobTargetSingle` | runner, single-pass round 1 | passes as `RewardJobCurrentSingle` (30,929,186) |
| `RewardJobTargetOwnership` | runner, no writer mutex (P6 decision) | passes as `RewardJobCurrentSingle` (30,833,473) |
| `RewardJobFixed` | not the refactor: fences loaded before the read | passes the base set plus `NoStaleWrite ConsumeFresh` (11,276,553) |
| `RewardJobCurrentLive`, `RewardJobTargetLive` | `FairSpec` | `Terminates PendingServed` pass (1,791,970; 2,941,559) |
| `RewardJobCurrentStaleGenBug`, `TargetStaleGenBug` | F-J3 | **fail** `NoStaleWrite` (7,512; 8,213) |
| `RewardJobCurrentStaleUseBug` | F-J3 | **fails** `ConsumeFresh` (24,871) |
| `RewardJobCurrentBoundaryWriteBug`, `TargetBoundaryWriteBug` | F-J5, chunked | **fail** `NoWriteInBoundary` (2,240; 2,995) |
| `RewardJobCurrentSinglePassBug`, `TargetSinglePassBug` | F-J5, single-pass | **fail** `FenceHeld` (1,439; 2,872) |
| `RewardJobCurrentKindsBug`, `TargetKindsBug` | probe | **fail** `NotBothKinds` (19,218; 30,290): precompute and inline both reachable |
| `RewardJobTargetUniformFenceBug` | mutation: uniform fence pre-condition | **fails** `GuardsMatchToday` (1,463) |
| `RewardJobTargetNoFenceCheckBug` | mutation: chunk without fence check | **fails** `FenceHeld` (2,424) |
| `RewardJobTargetFenceOutsideWriterBug` | mutation: fence lock before writer | **fails** `LockOrder` (584) |
| `RewardJobTargetSpawnFromCallbackBug` | mutation: callback starts compaction | **fails** `CloseJoins` (11,812) |
| `GovJobCurrent` | today; 2 rollbacks, drop allowed, a rollback may land during a rollover | passes `TypeOK NoApplyDropped` (1,623,150) |
| `GovJobTarget` | runner; drop; Close deadline may expire; same rollover interleavings | passes the same plus `NoWriteAfterClose CloseJoins` (95,358) |
| `GovJobCurrentBetween`, `GovJobTargetBetween` | control: rollbacks only between boundaries (`RolloverRB = FALSE`) | pass the earlier set with `SettledDurable` (699,138; 44,078) |
| `GovJobCurrentSettledUndoneBug`, `TargetSettledUndoneBug` | F-J6, wider: a rollback overtakes the rollover's commit callback | **fail** `SettledDurable` (2,765; 4,377) |
| `GovJobCurrentLive`, `GovJobTargetLive` | `FairSpec` | `Terminates` passes (150,597; 27,176) |
| `GovJobCurrentDoubleRatifyBug`, `TargetDoubleRatifyBug` | F-J4 | **fail** `RatifyOnce` (499; 458) |
| `GovJobCurrentLostRecordBug`, `TargetLostRecordBug` | F-J4 | **fail** `NoLostRecord` (575; 459) |
| `GovJobCurrentOrphanRecordBug`, `TargetOrphanRecordBug` | F-J6 | **fail** `NoOrphanRecord` (2,904; 3,283) |
| `GovJobCurrentRetryAfterCloseBug` | F-J2 | **fails** `NoWriteAfterClose` (4,605) |
| `GovJobCurrentCallbackAfterCloseBug` | F-J1, Close deadline expired | **fails** `CloseJoinsJobs` (750) |
| `GovJobTargetSpawnFromCallbackBug` | mutation: callback starts the job | **fails** `CloseJoinsJobs` (452) |
| `GovJobTargetNoRecordCheckBug` | mutation: write without the record check | **fails** `NoApplyDropped` (1,768) |
| `SetStageCurrent` | 2 writers (abort allowed), 2 readers; also the target | passes `NoDoubleCount NoLostBatch AllApplied LockOrder` (2,142) |
| `SetStageForgetOutsideApplyBug` | forget after the unlock | **fails** `NoDoubleCount` (784) |
| `SetStageForgetBeforeApplyBug` | forget before the apply | **fails** `NoLostBatch` (559) |
| `SetStageReaderNoApplyMuBug` | reader without the read lock | **fails** `NoDoubleCount` (721) |
| `SetStageReaderInvertsBug` | reader takes utxoSetMu first | **fails** `LockOrder` (57) |

What the results say for P7:

- Keep each write's own guard set as its pre-condition; do not add the
  fence to writes that do not check it today (`UniformFence`).
- `rewardPrecomputeWriteMu` stays inside the writer job when jobs take the
  writer mutex (`FenceOutsideWriter`); with the P6 ownership-only writer
  the target passes as well.
- Commit callbacks and the rollback enqueue on the runner; a callback that
  still starts a goroutine escapes Close (`SpawnFromCallback`, both runners).
- `sets.Stage` keeps forget inside the apply's write lock and readers
  under the read lock, `utxoSetApplyMu` before `utxoSetMu`.

## Three-way table

| Behaviour | Code (9c3aae104) | Model | Plan target | Note |
| --- | --- | --- | --- | --- |
| Fence semantics | per-write guard sets (table above); fence loaded at resolve, after the read | `ChunkGuard`, `SingleGuard`, `GenRead` | "each fence becomes a field of the job that owns it, with a pre-condition on every write that the fence still matches" | a uniform pre-condition is a behaviour change: the single-pass, stake-input, compaction and ratification writes check no fence today (`TargetUniformFenceBug`). P7 must keep each write's own fence set |
| What the fence protects | rounds resolved before the boundary's bump | `FenceHeld` holds, `NoWriteInBoundary` fails | "stops background chunks from writing that round's outputs" | F-J5 |
| Boundary consumption | complete precompute, else inline, read in the boundary transaction | `BOpen`, `NotBothKinds` | unchanged | both reachable in both modes |
| Rollback discard | bracket under the fence lock; truncation deletes uncredited precompute rows; last rollback out requeues start-up precompute and compaction | `RBump`, `RTrunc`, `REnd`; Gov drop | unchanged | identical steps in both modes |
| Goroutine start | from callers and from commit callbacks (compaction, ratification) | `PcRp`, `PcCp`, `BCb2` | runner-owned; callbacks enqueue | `SpawnFromCallback` mutations fail `CloseJoins` |
| Rollback across a boundary | the record goes with the set's journal; the job pointer is cleared and settled by the truncation's callback, only if the job it captured when building the transaction is the removed boundary's | `RTrunc` drop branch, `NoOrphanRecord`, `SettledDurable` | unchanged | a boundary that wrote its predecessor's decision itself leaves that record pending with no job when removed (F-J6), kept by the target |
| Rollback during a rollover | the rollover holds no lock a peer rollback takes and the gather lock is held only while gathering (`state.go` 6942-6975), so a truncation can commit before the boundary's transaction or between its commit and its callback (F-B1) | `TruncAt`, `RolloverRB`, `stale` | unchanged | in the second window the callback then pins, settles the previous job and publishes the removed boundary's job; with a truncation built before the publish the removed job also stays published when the callback clears nothing |
| Ratification retry | untracked goroutine | `REnd` | runner task | the target removes F-J2's late write (a narrowing, see below) |
| Close | three wait groups, one with a mutex fence, one without | `CJoin` | one context, one wait group per runner | the target removes F-J1 |
| Fence lock vs writer | the fence lock is taken with no writer mutex by jobs; inside it by the reconciliation rollback | `JobLocks`, `RecovHoldsWriter` | "rewardPrecomputeWriteMu inside the writer job" | inversion deadlocks (`TargetFenceOutsideWriterBug`, as M-WRITE) |
| Set staging | two locks, apply and forget under the write side | `SetStage` | `sets.Stage` owns both | no change; four mutations fail |

## Refinement

Observables: Reward `db` (precompute progress, credited, consumed) and
the write log flags; Gov `st` (pending record, decisions written, saved,
dropped) and `settled`; Sets `applied`, `inMap` and the reader views.

Reward: every target step is today's step or a stutter on the
observables. Starting a goroutine becomes waking a goroutine that already
exists; both leave `pending`/`running` as today and the worker's next step
is the same `RpLoop`. With `BgWriter` the added writer-mutex acquisitions
only remove interleavings. Guards are the same predicates
(`GuardsMatchToday` holds in every target config, and fails only under the
`UniformFence` mutation). So the target's observable behaviours are a
subset of today's; TLC checks the consequences: each invariant today's
configs pass, the target configs pass with the same constants, and every
defect (F-J3, F-J5) fails the same way in both.

Gov: the boundary, rollback and job steps are identical (also the
rollover interleavings: `TruncAt` is shared by both modes); the target runs
job steps on one goroutine (a subset of today's interleavings) and
enqueues instead of spawning. Two current behaviours disappear, both only
around Close: the retry's write after Close returned (F-J2) and the
callback's job after Close's Wait (F-J1). That is a narrowing on the
shutdown path, not "no behaviour change"; P7 should record it (it cannot
keep an unowned goroutine under the plan's goroutine rule). F-J4 and F-J6
are kept, including F-J6's wider reach below.

A rollback that lands between a boundary's commit and its commit callback
(`RolloverRB`, F-B1) reaches F-J6 without the boundary having to finish
first. The boundary L wrote boundary L-1's decision itself; a truncation
removes L and restores L-1's record, then L's callback runs: it settles
L-1's job (`WaitEpochBoundaryJob` returns with the decision undone) and
publishes L's dropped job, which stays published when the truncation built
its transaction before the publish and so cleared nothing. L's redo finds a
record that does not match the published job and fails with "has no job;
restart" (the model's `NoOrphanRecord`; `SettledDurable` fails first).
Nothing else changes: the job's write still checks the record
(`NoApplyDropped`), so no dropped decision is written, and no new
double write or lost record appears. Today's and the runner's steps are
the same here, so the runner keeps the defect.

Sets: identity.

## Not modelled

A rollback's truncation overlapping the boundary's own transaction (it
commits before it, between the fence bump and the read, or after its
commit, not during; Badger would fail one of the two), a precompute
round queued by the callback of a boundary a truncation then removed (the
model's worker reads the inputs after the truncation; the code's mark-row
and generation guards are what reject it), the rollover's publish and the rollback's republish (the
epoch-state race is `ledgerstate-boundary`'s), a truncation built before
the commit callback's pinned read (the job then carries a read error
instead of a decision; it writes nothing either way, as the model's record
check), a second rollback removing the redone boundary.

The pre-Babbage retry (`deferStakeRewardPrecompute`), the rollback's
restore-on-failure path, failed truncations, compaction errors and its
backoff timer, the stake-input completion write (same guard shape as
compaction), Badger write conflicts (F-J4 and F-J5 consequences), the
ratification decision's failure and its "restart to rewind" path beyond
the boundary error flag, `resumePendingRatification` at start-up, the
mark-snapshot deferral (`deferredBoundarySnapshotHook`), `WaitEpochBoundaryJob`
callers, the commit-anchor reader of the sets (`TryRLock`), the set's own
store and failure latch, `tachysMu` (a leaf around one cache build).
