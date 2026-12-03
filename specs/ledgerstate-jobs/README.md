# Ledger jobs and set staging (LedgerState refactor, phase 7)

The background jobs `LedgerState` schedules around the epoch boundary, and
the staging of the in-memory LedgerDB sets, as the code is
(`Mode = "current"`, Dingo `fb10c7e19`; first modelled at `9c3aae104`) and as
the refactor plan's `rewardjob.Runner`, `govjob.Runner` and `sets.Stage`
would have them (`Mode = "target"`, P7 with the user's decisions F-J1/F-J2).
Three modules, one per component:

| Module | Component | Dingo files (`fb10c7e19`, `ledger/`) |
| --- | --- | --- |
| `RewardJob.tla` | `rewardjob.Runner`: reward precompute rounds, the pre-Babbage retry slot, credit compaction, the boundary's fence, the rollback bracket (and its nested form) | `reward_precompute_schedule.go`, `reward_precompute_chunked.go`, `reward_credit_compaction.go`, `reward_stake_input_deferred.go`, `state.go` 4716-4799, 3678-3684, 4393, 8541; `epoch_engine.go` 81, 204; `epochengine/reward_precompute_chunked.go`, `epochengine/reward_calculation.go` |
| `GovJob.tla` | `govjob.Runner`: the deferred ratification job, its retry and drop | `ratification_deferred.go`, `epochengine/ratification.go`, `state.go` 4740, 4526, 3684 |
| `SetStage.tla` | `sets.Stage`: staged batches, apply on commit, readers, the pool-history share | `utxo_set.go`, `nonce_set.go`, `pool_book.go`, `pool_history_set.go`, the `*_set.go` readers |

It composes with `ledgerstate-write` (`ad15becff`, P6): the writer mutex there
is `tem` here, `rewardPrecomputeWriteMu` is `wmu` (its `fence`), and
`rollbackMutex` is `rbm`, with the same ranks (see "Lock order against P6").
The block-apply chunk, the rollback paths' own ordering and the publish are
that model's and are abstracted here to what the jobs observe: a boundary
transaction, a rollback bracket and truncation. The epoch-boundary phase
order and the job handoff (commit callbacks run on the worker inside
`Txn.Commit`, before the publish) are `ledgerstate-boundary`'s. No reference
implementation rule covers Dingo's scheduling of these jobs (the Haskell node
pulses RUPD and the DRep distribution inside the ledger state, with no
background writer); the properties are UNSOURCED against cardano-node and
stated from the plan and the code's own comments.

## Changes since `9c3aae104`

The job files themselves (`reward_precompute_schedule.go`,
`reward_precompute_chunked.go`, `reward_credit_compaction.go`,
`reward_stake_input_deferred.go`, `ratification_deferred.go`,
`epochengine/ratification.go`, `epochengine/reward_precompute_chunked.go`) are
byte-identical at `fb10c7e19`. What moved is around them:

| # | Change | Where (`fb10c7e19`) | Effect on the model |
| --- | --- | --- | --- |
| J1 | **Rollbacks never overlap.** `rollbackMutex` already existed at `9c3aae104` (`withRollbackBoundary`, peer rollback) and serializes every rollback path; the first jobs model let two rollbacks run their brackets concurrently (`active` up to 2). That is unreachable. What does overlap is a **nested bracket**: `rollbackWithBlocksAndIntentOptions` calls `enforceDurableTipFloor` (5191) after its own commit and before its deferred bracket exit, and that can call `rollbackWithBlocks` (13019) on the same goroutine: `rewardInputRollbackActive` reaches 2 and the generation is even while a rollback is active | `state.go` 1780, 4399, 5383, 12329; 5191, 12987-13019 | `RbSerial` (every rollback holds `rbm`), `Nested` (a second bracket inside the first). `*Overlap` configs keep the old assumption and reproduce the old state counts |
| J2 | **`Close` stores `closed` under `rollbackMutex`** (`markClosed`, `8a7cac626`): a rollback in progress finishes, deferred bracket exit and retry enqueue included, before `closed` becomes true. Closed-while-a-bracket-is-active is unreachable; the restore path's `if ls.closed.Load()` (4766) and the test `TestRollbackFailureDuringCloseDoesNotRestoreRewardPrecompute`, which stores `closed` inside the truncation hook, describe a state the production code cannot reach | `state.go` 4393-4397, 3434; `fork_candidate.go` 43, 98 | `CStart` needs `rbm` free; probes `ClosedWhileActive` (pass with `RbSerial`, fails without) |
| J3 | The jobs' call sites moved: `QueueRewardCreditCompaction` and `DeferStakeRewardPrecompute` go through the engine host | `epoch_engine.go` 81, 204-207 | none (same callbacks) |
| J4 | Header replay's join moved to `intake.Replay` (`Close` waits for it at 3659); the job joins at 3678-3684 are unchanged | `state.go` 3659-3684 | none |
| J5 | Sets: `utxoSetApplies` counts batches begun applying (raised under `utxoSetApplyMu` held exclusively, before the set changes); a pool-history read takes it with the staged batches under the read lock and a per-view `poolHistoryShare` keeps a committed history only while it is unchanged. `batchRollbackTo` factored out | `utxo_set.go` 669; `state.go` 1639-1644; `pool_book.go` 40-120; `pool_history_set.go` 160-193 | `SetStage` gains `cnt`, `kept` and pool-history readers; `NoApplyCount` mutation |
| J6 | P6's writer landed with named ranks | `ledgerstate-write` README | `Rank` copied: `rbm` 12, `tem` 30, `wmu` 60 |
| J7 | `WarmGenesisStake` removed from the reward engine | `epochengine/engine.go`, `reward_calculation.go` | none (changes round inputs, not scheduling) |

## The code, traced

### Goroutines

| Goroutine | Started by | Joined by | Notes |
| --- | --- | --- | --- |
| reward precompute worker `runRewardPrecompute` | `go` from whoever queues (`reward_precompute_schedule.go` 125, 210): the EpochTransition subscriber (`state.go` 3055, handler 93-109), start-up (`state.go` 3081), the rollback bracket's exit (`state.go` 4758, 4776-4791), the retry release (205-212) | `rewardPrecomputeWG`; `Add` under `rewardPrecomputeMu` with a closed check (134-146); `Close` takes the mutex once then waits (`state.go` 3678-3682) | at most one runs (`rewardPrecomputeRunning`); the newest transition replaces the pending one |
| credit compaction | `rewardCreditCompactionWG.Go` (`reward_credit_compaction.go` 59) from the boundary's AfterCommit (`epochengine/reward_calculation.go` 1292, through `epoch_engine.go` 81), start-up (`state.go` 3082), the rollback exit (4760, 4799) | `rewardCreditCompactionWG` (3683); start under `rewardPrecomputeMu` with a closed check | started from inside a commit callback; the retry timer selects on `closeCh` |
| ratification job | `go` from the boundary transaction's AfterCommit (`ratification_deferred.go` 101-131, registered from `chainsync.go` 8898), on the committing worker; its context is cancelled by `closeCtx()` through `context.AfterFunc` | `ratificationWG` (3684); `Add` under `ratificationMu` after a closed read, but `Close` takes no `ratificationMu` | F-J1 |
| ratification retry | `go applyRatificationJob` (431) from the rollback bracket's deferred `retryRatificationApply` (`state.go` 4740) | none; the context is `WithoutCancel` | F-J2 |

### Fences, guards and the bracket

| Fence | Bumped | Checked | Semantics found |
| --- | --- | --- | --- |
| `rewardPrecomputeFence` | +1 under `rewardPrecomputeWriteMu` by `fenceRewardPrecompute` (`reward_precompute_chunked.go` 29-32) before the boundary transaction opens (`state.go` 8541, `mid_epoch_era.go` 197) | loaded at resolve (`epochengine/reward_precompute_chunked.go` 296); compared in every chunk transaction under `rewardPrecomputeWriteMu` (`reward_precompute_chunked.go` 78-90) | stops a chunked round resolved before the bump; a round resolved after the bump carries the new value and writes while the boundary transaction is open (F-J5); the single-pass write never checks it (F-J5) |
| `rewardInputGeneration` | +1 at the bracket's entry under `rewardPrecomputeWriteMu` and `rewardPrecomputeMu`, +1 at its exit under `rewardPrecomputeMu` (`state.go` 4734-4735, 4742-4743) | loaded at resolve, after the read transaction's first read (F-J3); compared in each chunk, single-pass (`reward_calculation.go` 2632-2637), the retry's deferral and release (`reward_precompute_schedule.go` 169-170, 198-199) | invalidates every round whose load preceded the bracket; **even only when no bracket is open or a nested one is** (J1) |
| `rewardInputRollbackActive` | +1/-1 with the generation (nested brackets stack) | every background write under `rewardPrecomputeWriteMu`: chunks, single-pass, compaction (`reward_credit_compaction.go` 141), stake inputs (`reward_stake_input_deferred.go` 59), ratification (`ratification_deferred.go` 203) | no background write commits between the outermost bracket's entry and exit |
| `ratificationSeq` | +1 for each boundary's record (`ratification_deferred.go` 86) | the record (with its ID) is compared in the write transaction (`epochengine/ratification.go` 137); the published job pointer `ratificationJob` is compared under `ratificationMu` before the write lock (188) | identifies the boundary; does not keep the job's write and the next boundary's consume apart (F-J4) |

Who writes under which guard (each write keeps its own set; the plan's
"pre-condition on every write that the fence still matches" is **not** a
uniform fence, `UniformFence` mutation):

| Write | `active` | generation | fence | mark row | credited/record |
| --- | --- | --- | --- | --- | --- |
| precompute chunk | yes | yes | yes | yes | credited |
| single-pass precompute | yes | yes | **no** | yes | already applied |
| stake-input completion | yes | no | no | no | no |
| credit compaction | yes | no | no | no | no |
| ratification apply | yes | no | no | no | record ID, published job |

The bracket (`state.go` 4716-4799): under `rewardPrecomputeWriteMu` then
`rewardPrecomputeMu` it snapshots pending and retry (for a failed
truncation), clears both, and raises active and the generation; after the
truncation (4745-4756) the deferred exit takes `rewardPrecomputeMu`, raises
the generation again, lowers active, and, when it is the last out, either
queues the start-up precompute and compaction (the truncation committed) or
restores the snapshot (it failed; restored retry gets the new generation,
4779); then `retryRatificationApply` runs. The retry deferral and its release
(`reward_precompute_schedule.go` 160-212) check "no rollback active and
generation unchanged" under `rewardPrecomputeMu`, so a retry is never set
or released for an abandoned generation; the release's second check is
unreachable given the first (probe `RetryStale`).

### Commit callbacks

| Callback | Registered by | Runs | Does |
| --- | --- | --- | --- |
| compaction queue | boundary transaction (`epochengine/reward_calculation.go` 1292) | on the worker inside `Commit`, after `finish`, before the publish | `queueRewardCreditCompaction`: coalesce under `rewardPrecomputeMu`, `WG.Go` |
| ratification job start | `deferBoundaryJob` (`ratification_deferred.go` 101) | same | pin a read, publish the job under `ratificationMu`, `WG.Add`, `go` |
| job settle | the job's write transaction (258) and the rollover that wrote the previous decision | same | close `settled` |
| drop and settle | `discardPendingRatificationAfterSlot` (`state.go` 4526, 393-413) in the truncation | same | clear the published job and settle it, if it is the removed boundary's |
| EpochTransition subscriber | the event bus, after the publish | event-bus goroutine | `queueRewardPrecompute` |

### Locks

`rollbackMutex` → [reconciliation and iterator: `transactionEventMutex`] →
`rewardPrecomputeWriteMu` → `rewardPrecomputeMu` (the bracket, `state.go`
4716-4717); nothing takes them in the other order. Background writes hold
`rewardPrecomputeWriteMu` from guard through commit and open their own
transaction (no writer mutex, no pool). The peer rollback takes
`rewardPrecomputeWriteMu` while holding `chainsyncMutex` and the gather lock.
`ratificationMu`, `tachysMu` and `closeMu` are leaves. Sets:
`utxoSetApplyMu` → `utxoSetMu` (forget under the write side; readers copy the
map under the read side); staging takes `utxoSetMu` alone; no site found
taking `utxoSetApplyMu` while holding `utxoSetMu` (not found by grep of every
lock site in `ledger/`, `utxo_set.go` 436-700, `pool_history_set.go` 160).
The apply runs in AfterCommit, so under `transactionEventMutex` for chunks:
writer → sets, as the plan orders.

### Set readers during apply

A committed batch stays in `utxoSetBatches` until its AfterCommit applies it;
apply and forget are one critical section under the write side of
`utxoSetApplyMu` (`utxo_set.go` 659-664), and `utxoSetApplies` is raised first
in that section (669). Readers hold the read side across copying the map,
checking `IsCommitted` per batch and merging, so a reader sees each committed
batch exactly once. The pool-history reader (`stagedPoolHistory`,
`pool_history_set.go` 160-193) holds the read side only while it takes the
count and the staged batches; it then reads the committed history from the
set **outside the lock**, so the same batch can be in both (its events replace
themselves, `pool_book.go` 158) but, because the count is taken first and a
kept read is reused only at the same count, never in neither.

## Reachable job states and the tests that poke them

`Probe` is a state predicate over the model's variables. `*Probe<Name>Bug`
configs fail `ProbeUnreached` (the trace is how the state is reached);
`*Unreach<Name>` configs pass (the state is not reachable). All with one
rollback goroutine, two boundaries, one chunk per round, nested brackets and
the retry slot on (Reward: 13.9M states current, 22.3M target; Gov: 226,455
current, 43,997 target). "Real inputs" are the event stream, the boundary's
commit callbacks, a rollback and Close.

### `rewardjob` (the worker's slots)

| State (production field names) | Reachable? | How (shortest trace) | Config |
| --- | --- | --- | --- |
| `running` and `pending` set | yes, and it is the start-up state | `queueStartupRewardPrecompute` at `Start`; or the boundary's callback while a round runs: `RpLoop`, `RpSnap`, `BAfter`, ... | `Probe RunPendBug` |
| `running`, `pending` and `retry` set | yes | a round runs and defers (`RpDefer`) after the next boundary queued its round | `Probe RunPendRetryBug` |
| `running`, `retry` set, nothing pending | yes | the deferring round before anything newer is queued | `Probe RunNoPendRetryBug` |
| `retry` set, no worker running | yes | the deferring round ends; the retry waits for the tip to reach its cutoff | `Probe RetryIdleBug` |
| `running` and mid-round with nothing pending | yes | `RpLoop` takes the start-up round | `Probe MidRoundBug` |
| `running` with no worker goroutine (and, in the runner, no wake-up signal) | **no** | `running` is set only together with the goroutine's start (today) or its wake-up signal (runner) and cleared by the worker itself | `Unreach RunIdleWorker` |
| `pending` set and `running` false | **no** | `queueRewardPrecomputeLocked` sets both; the worker clears both | `Unreach PendingOnly` |
| compaction busy with no compaction goroutine | **no** | `queueRewardCreditCompaction` sets busy and starts (or, in the runner, signals) the goroutine in one step | `Unreach CompactBusyNoWorker` |
| compaction busy with a second request recorded | yes | two boundaries commit while the first run is going | `Probe CompactAgainBug` |
| `rewardInputRollbackActive` > 0 with the truncation not yet run | yes, only inside a rollback (hold it in the truncation hook) | `RStart`, `RBump` | `Probe ActiveMidTruncBug` |
| `rewardInputRollbackActive` > 0 with no rollback in its bracket | **no** | the count moves only inside the bracket | `Unreach ActiveIdle` |
| generation +2 with no bracket open | yes, only by a completed bracket | a rollback that ran to its exit | `Probe GenAdvancedBug` |
| generation **odd** with no bracket open (`Add(1)` alone) | **no** | entry and exit each add one, under the same lock as the count | `Unreach GenOddIdle` |
| generation **even** while a rollback is active | yes, only by a **nested** bracket | the outer bracket's `enforceDurableTipFloor` runs a second one | `Probe GenEvenActiveBug` |
| `retry` older than the generation, or set while a rollback is active | **no** | set and released only when no rollback is active and the generation is the captured one; the bracket clears it at entry; a restored retry takes the new generation | `Unreach RetryStale` |
| `closed` while a bracket is active | **no** (`RbSerial`); yes without `rollbackMutex` | `markClosed` takes `rollbackMutex` | `Unreach ClosedWhileActive`, `OverlapProbeClosedWhileActiveBug` |

Test-poked states (`TEST-INVENTORY.md`, P7 `rewardjob`), checked against
`state_test.go`, `reward_calculation_test.go`, `reward_precompute_chunked_test.go`
and `reward_precompute_survival_test.go` at `fb10c7e19`:

| Test | Pokes | Verdict | Re-drive |
| --- | --- | --- | --- |
| `TestRollbackRequeuesRewardPrecompute` (11065), `TestCommittedRollbackWithFloorFailureRequeuesRewardPrecompute` (11313) | `running`, `pending`, `retry` | reachable | hold a round in the chunk or before-save hook, queue the next transition, defer a retry, then roll back |
| `TestRollbackTransactionFailureRestoresRewardPrecompute` (11141) | the same, plus a failing truncation | reachable; the failed-truncation restore path is **not modelled** | as above with the truncate hook failing |
| `TestRollbackDoesNotRestartRewardsWithoutRestoredState` (11275) | `running`, `pending` | reachable (the start-up state) | `Start` with a mid-epoch database |
| `TestLedgerStateStartQueuesStartupRewardPrecompute` (11406) | `running` | reachable (the start-up state) | drive `Start` |
| `TestRollbackFailureDuringCloseDoesNotRestoreRewardPrecompute` (11363) | `closed` stored inside the truncation hook, `pending`/`retry` cleared by "Close" while the bracket is open | **unreachable**: Close takes `rollbackMutex`; a runner's Close that runs while a rollback holds it blocks first | drive a real Close racing a rollback; it returns only after the rollback; assert nothing is re-armed |
| `TestRewardPrecomputeRetryRejectsAbandonedGeneration` (10053), `withRewardPrecomputeRunning` | `rewardInputRollbackActive.Add(1)` or `generation.Add(2)` with no rollback, then a retry with an old generation | first half reachable (a rollback blocked in its truncation; a completed bracket); the **second half pokes an unreachable state** (`RetryStale`): the release's own generation check is defence in depth | run a rollback and assert the deferral is dropped; keep the release check as a unit test of the guard |
| `TestRewardPrecompute...Survival*` (`reward_precompute_survival_test.go` 89, 114, 154), `Add(2)` after `fxRollback` | generation +2, no bracket | reachable (completed bracket) | run a second `fxRollback` |
| `reward_precompute_chunked_test.go` 919, `reward_calculation_test.go` 6646 | `rewardInputGeneration.Add(1)` alone | **unreachable** (odd generation with no bracket open) | enter a bracket (`ActiveMidTrunc`, which also raises the count) or complete one (`GenAdvanced`) |

### `govjob` (the published job)

| State | Reachable? | How | Config |
| --- | --- | --- | --- |
| published, undecided | yes | the boundary's callback published it and the job decides | `Probe PubUndecidedBug` |
| published, undecided, no goroutine or task | yes **today** (between the callback's publish and its `go`, and when the callback saw `closed`); **no in the runner** (publish and enqueue are one step) except after Close | `BCb1`, then `BCb2` | `Current Probe PublishedNoWorkBug`, `Target Unreach PublishedNoWork` |
| published, decided, record pending, nothing working on it | yes | the job decided but its write was skipped (rollback active, or the published job moved) and no retry task is left | `Probe DecidedUnwrittenBug` |
| published, decided, record gone | yes | the job wrote; the job stays published until the next boundary | `Probe PubDecidedRecordGoneBug` |
| job settled with no durable decision (F-J6) | yes | a rollback removes the boundary that wrote the previous decision (`RolloverRB`) | `Probe SettledUndoneBug` |
| `applying` with no actor on it | **no** | set and cleared by the same actor | `Unreach ApplyingIdle` |
| tasks queued on the runner | yes in the runner (one, and two when a retry follows a run) | `BCb1`; `REnd` | `Target Probe TaskQueuedBug`, `TwoPendingBug` |
| `closed` while a bracket is active | **no** | as for the reward job | `Unreach ClosedWhileActive` |

Test-poked: `ratificationJob = job` (`ratification_deferred_test.go` 353,
1164; `boundary_era_ledger_version_test.go` 1140), a job with open `decided`
and `settled` channels, or `decided` closed and a decision set, with the record
in the sync state and no goroutine. **Open and unscheduled**: reachable today
only in the callback window, so it is a test fixture, not a state; in the runner
it is unreachable, so re-drive it with a runner whose job is held before its
decision (a decide hook) and a boundary whose commit callback has run.
**Decided, record pending**: reachable (`DecidedUnwritten`) after a skipped
write; re-drive with a rollback bracket open when the job applies (hook the
apply), then close the bracket and keep the retry from running.
**Decided, record gone, still published**: reachable
(`PubDecidedRecordGone`); re-drive by letting the job write. `ratificationApplyHook`
(5 tests) is a seam, not a state: it needs to survive as a runner option.
`ratifyAtBoundary` (8) is configuration (the boundary ratifies inline) and has
no job state.

### `sets`

`utxoSetBatches` pokes (10) stage a batch with no transaction: the real states
are staged-uncommitted (`w_end`), committed-not-applied (`w_lock`) and
applied-not-forgotten (never visible: apply and forget are one critical
section). `utxoSetFailed` (3) is the failure latch, which the model leaves out.

## The model

| Constant | Module | Meaning |
| --- | --- | --- |
| `Mode`, `Mut` | Reward, Gov | current or target; target mutations, one per `*Bug.cfg` |
| `R`, `Chunks`, `Single` | Reward | rounds (boundary r consumes round r), chunks per round, rounds on the single-pass path |
| `GenRead` | Reward | `"after"`: fences loaded after the read (the code); `"before"`: the fix |
| `BgWriter`, `RecovHoldsWriter` | Reward | background writes take the writer mutex (the plan's writer job); rollbacks hold it across their bracket (reconciliation) |
| `RbSerial` | Reward, Gov | every rollback holds `rollbackMutex` and Close stores `closed` under it (the code). FALSE: the model at `9c3aae104` |
| `Nested` | Reward, Gov | a rollback may run a nested bracket inside its own (`enforceDurableTipFloor`) |
| `Retry` | Reward | model the pre-Babbage retry slot (deferral from a round, release between boundaries, cleared by the bracket) |
| `RollbackMovesMark`, `Compaction`, `DropRollback` | Reward | a rollback may change the mark row; model compaction; one rollback may also remove the latest committed boundary |
| `K`, `DropRollback`, `DrainTimeout`, `RolloverRB`, `Wk` | Gov | boundaries; one rollback may remove the latest boundary; Close's block-processing join may time out; a rollback may commit between a boundary's commit and the end of its callback; the runner's goroutine |
| `ConflictAbort` | Gov | a truncation may commit while the boundary's transaction is open; that transaction fails and the boundary is redone (Badger write conflict) |
| `JobTem`, `RbTem`, `QCap` | Gov | the job takes the writer mutex before `rewardPrecomputeWriteMu`; the rollback holds it across its bracket and retry enqueue; 0: enqueue never blocks (flags or slots), n: a bounded channel |
| `RB` | Reward, Gov | rollback goroutines, one rollback each (symmetric) |
| `Probe` | Reward, Gov | `""` or the name of a state predicate (`ProbeUnreached`) |
| `Writers`, `Readers`, `PReaders`, `Aborts` | Sets | write transactions, readers, pool-history readers sharing one kept read, a writer may roll back |

Target differences: the runner's goroutines start in `Init` (Start) and
wait for a wake-up; queueing and commit callbacks set a pending slot or
append a task instead of starting a goroutine; Close cancels one context
and waits on one wait group; each write checks, as its pre-condition,
exactly the fence set today's code checks at that write; with `BgWriter`
the job takes the writer mutex before `rewardPrecomputeWriteMu`. The
ratification runner runs job decisions and retries one at a time on its
goroutine (today they run on separate goroutines, guarded by `applying`).
`sets.Stage` keeps the algorithm, so `SetStage.tla` has no mode: its
target is its current behaviour, and its mutations are the moves that would
break it.

### Properties

| Property | Module | Meaning |
| --- | --- | --- |
| `FenceHeld` | Reward | no precompute write commits after the fence moved since its round loaded it (the stale-job class) |
| `NoWriteInBoundary` | Reward | no precompute write for a round commits between its boundary's fence bump and commit |
| `NoStaleWrite`, `ConsumeFresh` | Reward | no precompute write from inputs a rollback changed; the boundary uses only a fresh precompute |
| `NoWriteWhileRollback` | Reward | no background write commits while a rollback is active |
| `GuardsMatchToday` | Reward | the target's pre-condition at every write equals today's guard there |
| `RetryFresh` | Reward | **new**: a retry is released only when no rollback is active and the generation is the captured one |
| `EnqueueNotRun` | Reward | **new**: in the target no job goroutine is started by a callback or a bracket (they enqueue) |
| `NotBothKinds` | Reward | probe: one boundary uses a precompute and another computes inline (expected to fail: both reachable) |
| `RatifyOnce`, `NoLostRecord` | Gov | a decision is written once; every saved record is pending, written, or dropped with its boundary |
| `SettledDurable` | Gov | a settled job's decision is durable, its boundary gone, or its record pending again with no job (the F-J6 state) |
| `NoOrphanRecord` | Gov | no boundary fails on a pending record with no published job |
| `NoApplyDropped` | Gov | a dropped boundary's decision is never written (job whose fence moved never writes) |
| `NoWriteAfterClose`, `CloseJoins`, `CloseJoinsJobs` | Reward, Gov | no job write after Close returned; no job goroutine running after it |
| `OnlyOwnerRuns` | Gov | **new**: in the target only the runner's goroutine runs job steps (no callback or bracket goroutine) |
| `ProbeUnreached` | Reward, Gov | **new**: the predicate named by `Probe` never holds (a reachability question) |
| `NoDoubleCount`, `NoLostBatch`, `AllApplied` | Sets | a reader never merges a batch the set holds; sees every batch committed before it locked; every committed batch is applied and forgotten |
| `PoolReadComplete` | Sets | **new**: a pool-history read never loses a batch (its staged batches plus the history it read, fresh or kept) |
| `LockOrder` | all | a goroutine waits for a lock only while holding earlier ones (`rbm` 12, writer 30, `rewardPrecomputeWriteMu` 60, `rewardPrecomputeMu` 62, `utxoSetApplyMu` 70, `utxoSetMu` 72) |
| deadlock check | all | on; `Terminated` stutters |
| `Terminates`, `PendingServed` | Reward, Gov | liveness: everything ends; a queued round is taken |

## Lock order against P6

The three modules use the writer model's ranks for the locks they share
(`ledgerstate-write/LedgerWrite.tla` `Rank`: intake 10, `rbm` 12, gather 15,
pin 17, `ins` 18, fetch 20, `tem` 30, worker 35, `ls` 50, fence write side 55,
`fence` = `rewardPrecomputeWriteMu` 60). The job-only locks rank after
`rewardPrecomputeWriteMu`: `rewardPrecomputeMu` 62, `utxoSetApplyMu` 70,
`utxoSetMu` 72; `ratificationMu`, `tachysMu` and `closeMu` are leaves (no wait
while holding another lock). `ins`, gather, pin and `ls` are not taken by any job
goroutine or waited for under `rewardPrecomputeWriteMu`, so no cycle can pass
through them. Checked, not composed: `GovJobTargetWriterJob`, `GovJobTargetOwnership` and `RewardJobTarget` (the
writer job, with `RecovHoldsWriter`/`RbTem` and the
reconciliation holding the writer mutex across its bracket) pass `LockOrder`
and the deadlock check; the mutations `FenceOutsideWriterBug` (fails `LockOrder`) and
`EnqueueBlocksBug` (deadlock) are the two ways a P7 move could add a cycle.
The one new hazard against P6 is not a rank: a **bounded blocking enqueue
from a lock holder** (see "What the Go developer must reproduce", item 4).

## Results

TLC 2.19, 8 workers, through `heavy-run`, `-metadir` off `/tmp`. Symmetry over
`RB` (Reward, Gov) and over `Writers`, `Readers` and `PReaders` (Sets) in the
safety configs. Constants are in each config; the config's second line says
what it checks. "Before" is the pre-change `specs/ledgerstate-jobs` at
`05038ac`, re-run on this host (all 46 configs gave their expected verdict);
"after" is this commit. State counts of Bug configs depend on worker timing.
**118 configs: 49 pass, 69 fail as named.**

| Config | Expected | Before (`05038ac`, re-run) | After (distinct states) | Depth | Time | What it checks |
| --- | --- | --- | --- | --- | --- | --- |
| `GovJobCurrent` | pass | pass (1,623,150) | pass (1,991,667) | 57 | 9s | Today's code: two boundaries, a rollback that may remove the latest one. |
| `GovJobCurrentBetween` | pass | pass (699,138) | pass (606,131) | 55 | 3s | Rollbacks only between boundaries (the earlier assumption), kept as a control. |
| `GovJobCurrentCallbackAfterCloseBug` | Bug | fails CloseJoinsJobs (192) | fails CloseJoinsJobs (315) | 17 | 0s | F-J1: with Close's block-processing deadline expired, the commit callback reads closed before Close sets it and joins ratificationWG after Close waited. Fails CloseJoinsJobs. |
| `GovJobCurrentDoubleRatifyBug` | Bug | fails RatifyOnce (304) | fails RatifyOnce (290) | 19 | 0s | F-J4: the job's write and the next boundary's both find the record and both write the decision. Fails RatifyOnce. |
| `GovJobCurrentLive` | pass | pass (150,597) | pass (145,647) | 48 | 5s | Liveness of today's code. |
| `GovJobCurrentLostRecordBug` | Bug | fails NoLostRecord (365) | fails NoLostRecord (364) | 20 | 0s | F-J4 consequence: the job's delete lands after the next boundary saved its own record, which is lost. Fails NoLostRecord. |
| `GovJobCurrentOrphanRecordBug` | Bug | fails NoOrphanRecord (3,044) | fails NoOrphanRecord (2,330) | 20 | 0s | F-J6: a rollback removes a boundary that wrote the previous decision itself; the previous record is pending again with no published job and the replayed boundary fails. Fails NoOrphanRecord. |
| `GovJobCurrentOverlap` | pass | new | pass (1,623,150) | 55 | 7s | Control, the model at 9c3aae104: rollbacks overlap (no rollbackMutex). Unreachable in the code. |
| `GovJobCurrentOverlapProbeClosedWhileActiveBug` | Bug | new | fails ProbeUnreached (86) | 9 | 0s | Reachability, the earlier model without rollbackMutex: closed while a bracket is active is reachable. Fails ProbeUnreached. |
| `GovJobCurrentProbeDecidedUnwrittenBug` | Bug | new | fails ProbeUnreached (232) | 12 | 0s | Reachability: the published job is decided, its record still pending, no actor or task on it. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobCurrentProbePubDecidedRecordGoneBug` | Bug | new | fails ProbeUnreached (257) | 12 | 0s | Reachability: the published job is decided and its record is gone. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobCurrentProbePubUndecidedBug` | Bug | new | fails ProbeUnreached (59) | 9 | 0s | Reachability: a job is published and not decided. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobCurrentProbePublishedNoWorkBug` | Bug | new | fails ProbeUnreached (75) | 11 | 0s | Reachability: a job is published and undecided with no actor or task on it (open ledger). Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobCurrentProbeSettledUndoneBug` | Bug | new | fails ProbeUnreached (1,232) | 17 | 0s | Reachability: a job is settled although its decision is neither durable nor dropped (F-J6). Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobCurrentRetryAfterCloseBug` | Bug | fails NoWriteAfterClose (2,516) | fails NoWriteAfterClose (2,428) | 23 | 0s | F-J2: the rollback's retry goroutine is in no wait group; its write lands after Close returned. Fails NoWriteAfterClose. |
| `GovJobCurrentSettledUndoneBug` | Bug | fails SettledDurable (2,427) | fails SettledDurable (1,213) | 17 | 0s | F-J6 reached by a rollback that overtakes the rollover's commit callback: a settled job whose decision a rollback undid, with the removed boundary's job still published. |
| `GovJobCurrentUnreachApplyingIdle` | pass | new | pass (226,455) | 49 | 1s | Reachability: a job is marked applying with no actor or task on it. Unreachable: passes. |
| `GovJobCurrentUnreachClosedWhileActive` | pass | new | pass (226,455) | 49 | 1s | Reachability: Close stores closed while a rollback bracket is active. Unreachable since markClosed takes rollbackMutex. |
| `GovJobCurrentUnreachTaskQueued` | pass | new | pass (226,455) | 49 | 1s | Reachability: a task is queued on the runner. Unreachable: passes. |
| `GovJobCurrentUnreachTwoPending` | pass | new | pass (226,455) | 49 | 1s | Reachability: two tasks are queued on the runner. Unreachable: passes. |
| `GovJobTarget` | pass | pass (95,358) | pass (148,129) | 67 | 1s | Target runner: callback and rollback enqueue; one goroutine joined by Close; Close deadline may expire. |
| `GovJobTargetBetween` | pass | pass (44,078) | pass (28,477) | 56 | 0s | Rollbacks only between boundaries (the earlier assumption), kept as a control. |
| `GovJobTargetCallbackAfterClose` | pass | new | pass (1,147) | 33 | 0s | F-J1 in the target: the commit callback enqueues; Close joins the runner even when its block-processing join timed out. |
| `GovJobTargetDoubleRatifyBug` | Bug | fails RatifyOnce (305) | fails RatifyOnce (307) | 20 | 0s | The target keeps F-J4. Fails RatifyOnce. |
| `GovJobTargetEnqueueBlocksBug` | Bug | new | deadlock (6,780) | 24 | 0s | Mutation: the writer job with a bounded channel of one task: a rollback holding the writer mutex blocks on a full channel while the runner waits for it. Deadlock. |
| `GovJobTargetLive` | pass | pass (27,176) | pass (24,337) | 51 | 1s | Liveness of the target. |
| `GovJobTargetLostRecordBug` | Bug | fails NoLostRecord (367) | fails NoLostRecord (371) | 21 | 0s | The target keeps F-J4's lost record. Fails NoLostRecord. |
| `GovJobTargetNoJoinBug` | Bug | new | fails CloseJoins (357) | 12 | 0s | Mutation: Close does not wait for the runner's goroutine. Fails CloseJoins. |
| `GovJobTargetNoRecordCheckBetweenBug` | Bug | new | fails NoApplyDropped (1,013) | 20 | 0s | F-J6, narrower: the write skips the record check and rollbacks land only between boundaries. Still fails NoApplyDropped: the job passes its published-job check, waits for rewardPrecomputeWriteMu, and a whole bracket and truncation fits in between, so the callback clearing the dropped job does not protect the write. |
| `GovJobTargetNoRecordCheckBug` | Bug | fails NoApplyDropped (1,229) | fails NoApplyDropped (903) | 17 | 0s | Mutation: the job writes without checking its record ID. Fails NoApplyDropped. |
| `GovJobTargetOrphanRecordBug` | Bug | fails NoOrphanRecord (3,239) | fails NoOrphanRecord (2,718) | 21 | 0s | F-J6: a rollback removes a boundary that wrote the previous decision itself; the previous record is pending again with no published job and the replayed boundary fails. Fails NoOrphanRecord. |
| `GovJobTargetOverlap` | pass | new | pass (95,358) | 61 | 0s | Control, the model at 9c3aae104: rollbacks overlap (no rollbackMutex). Unreachable in the code. |
| `GovJobTargetOwnership` | pass | new | pass (58,053) | 63 | 0s | P6 as decided: jobs keep their own transactions (no writer mutex); a bounded channel is safe because the runner never waits for a lock a sender holds. |
| `GovJobTargetProbeDecidedUnwrittenBug` | Bug | new | fails ProbeUnreached (299) | 12 | 0s | Reachability: the published job is decided, its record still pending, no actor or task on it. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobTargetProbePubDecidedRecordGoneBug` | Bug | new | fails ProbeUnreached (312) | 12 | 0s | Reachability: the published job is decided and its record is gone. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobTargetProbePubUndecidedBug` | Bug | new | fails ProbeUnreached (66) | 9 | 0s | Reachability: a job is published and not decided. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobTargetProbeSettledUndoneBug` | Bug | new | fails ProbeUnreached (1,751) | 18 | 0s | Reachability: a job is settled although its decision is neither durable nor dropped (F-J6). Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobTargetProbeTaskQueuedBug` | Bug | new | fails ProbeUnreached (80) | 11 | 0s | Reachability: a task is queued on the runner. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobTargetProbeTwoPendingBug` | Bug | new | fails ProbeUnreached (990) | 15 | 0s | Reachability: two tasks are queued on the runner. Reachable: fails ProbeUnreached, the trace is how. |
| `GovJobTargetRetryAfterClose` | pass | new | pass (2,983) | 43 | 0s | F-J2 in the target: the retry is a task on the runner, joined by Close; no write after Close, no goroutine but the runner's. |
| `GovJobTargetSettledUndoneBug` | Bug | fails SettledDurable (3,667) | fails SettledDurable (1,764) | 17 | 0s | F-J6 reached by a rollback that overtakes the rollover's commit callback: a settled job whose decision a rollback undid, with the removed boundary's job still published. |
| `GovJobTargetSpawnFromBracketBug` | Bug | new | fails OnlyOwnerRuns (405) | 13 | 0s | Mutation: the rollback bracket starts the retry goroutine itself. Fails OnlyOwnerRuns. |
| `GovJobTargetSpawnFromCallbackBug` | Bug | fails CloseJoinsJobs (220) | fails CloseJoinsJobs (230) | 14 | 0s | Mutation: the commit callback still starts the job goroutine, outside the runner. Fails CloseJoinsJobs. |
| `GovJobTargetSpawnFromCallbackOwnerBug` | Bug | new | fails OnlyOwnerRuns (81) | 10 | 0s | Mutation: the commit callback starts the job goroutine itself. Fails OnlyOwnerRuns. |
| `GovJobTargetUnreachApplyingIdle` | pass | new | pass (43,997) | 56 | 0s | Reachability: a job is marked applying with no actor or task on it. Unreachable: passes. |
| `GovJobTargetUnreachPublishedNoWork` | pass | new | pass (43,997) | 56 | 0s | Reachability: a job is published and undecided with no actor or task on it (open ledger). Unreachable: passes. |
| `GovJobTargetWriterJob` | pass | new | pass (74,712) | 67 | 0s | The plan's writer job: the job takes the writer mutex then rewardPrecomputeWriteMu; the reconciliation rollback holds the writer mutex across its bracket; enqueue never blocks (flags or slots). |
| `RewardJobCurrent` | pass | pass (15,417,693) | pass (10,999,531) | 72 | 37s | Today's code, chunked rounds, two rollbacks, compaction. |
| `RewardJobCurrentBetween` | pass | pass (4,912,017) | pass (3,512,747) | 68 | 11s | Rollbacks never remove a committed boundary (the earlier assumption), kept as a control. |
| `RewardJobCurrentBoundaryWriteBug` | Bug | fails NoWriteInBoundary (1,095) | fails NoWriteInBoundary (1,040) | 11 | 0s | F-J5: a chunked round resolved after its boundary bumped the fence loads the new fence and writes during the boundary transaction. Fails NoWriteInBoundary. |
| `RewardJobCurrentKindsBug` | Bug | fails NotBothKinds (21,148) | fails NotBothKinds (19,593) | 19 | 0s | Probe: one boundary uses a precompute, another computes inline. Fails NotBothKinds. |
| `RewardJobCurrentLive` | pass | pass (1,791,970) | pass (1,580,340) | 59 | 1m04s | Liveness of today's code. |
| `RewardJobCurrentNested` | pass | new | pass (4,851,263) | 66 | 16s | Today's code: one rollback that may run a nested bracket (enforceDurableTipFloor) inside its own, before it unwinds. |
| `RewardJobCurrentOverlap` | pass | new | pass (15,427,844) | 72 | 1m07s | Control, the model at 9c3aae104: rollbacks overlap (no rollbackMutex) and closed is stored at any time. Unreachable in the code; kept to show the verdicts do not depend on it. |
| `RewardJobCurrentOverlapProbeClosedWhileActiveBug` | Bug | new | fails ProbeUnreached (226) | 8 | 0s | Reachability, the earlier model without rollbackMutex: closed while a bracket is active is reachable. Fails ProbeUnreached. |
| `RewardJobCurrentProbeActiveMidTruncBug` | Bug | new | fails ProbeUnreached (179) | 8 | 0s | Reachability: a rollback is active while its truncation has not run. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeCompactAgainBug` | Bug | new | fails ProbeUnreached (795) | 10 | 0s | Reachability: compaction busy with a second request recorded. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeGenAdvancedBug` | Bug | new | fails ProbeUnreached (593) | 9 | 0s | Reachability: the generation advanced by a completed bracket (at least 2, none active). Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeGenEvenActiveBug` | Bug | new | fails ProbeUnreached (628) | 10 | 0s | Reachability: the generation is even while a rollback is active (a nested bracket). Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeMidRoundBug` | Bug | new | fails ProbeUnreached (17) | 9 | 0s | Reachability: the worker is running with nothing pending, in the middle of a round. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeRetryIdleBug` | Bug | new | fails ProbeUnreached (506) | 9 | 0s | Reachability: a retry is set and no worker is running. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeRunNoPendRetryBug` | Bug | new | fails ProbeUnreached (351) | 9 | 0s | Reachability: running, nothing pending, a retry set. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeRunPendBug` | Bug | new | fails ProbeUnreached () |  | 0s | Reachability: the worker is running and a transition is pending (start-up queues one at Init). Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentProbeRunPendRetryBug` | Bug | new | fails ProbeUnreached (1,306) | 11 | 0s | Reachability: running, a transition pending and a retry set. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobCurrentRetry` | pass | new | pass (13,856,350) | 61 | 49s | Today's code with the pre-Babbage retry slot: a round may defer, the boundary side releases it, the bracket clears it. One rollback, nested bracket allowed. |
| `RewardJobCurrentSingle` | pass | pass (21,753,633) | pass (15,555,002) | 68 | 55s | Today's code with a single-pass round 1 (no fence check, see SinglePassBug). |
| `RewardJobCurrentSinglePassBug` | Bug | fails FenceHeld (1,082) | fails FenceHeld (815) | 11 | 0s | F-J5: a single-pass precompute write has no fence check and commits after its boundary bumped the fence. Fails FenceHeld. |
| `RewardJobCurrentStaleGenBug` | Bug | fails NoStaleWrite (4,656) | fails NoStaleWrite (4,152) | 15 | 0s | F-J3: the generation is loaded after the round's read snapshot; a whole rollback in between goes unseen. Fails NoStaleWrite. |
| `RewardJobCurrentStaleUseBug` | Bug | fails ConsumeFresh (18,896) | fails ConsumeFresh (19,106) | 21 | 0s | F-J3 consequence: the boundary uses that stale precompute. Fails ConsumeFresh. |
| `RewardJobCurrentUnreachActiveIdle` | pass | new | pass (13,856,350) | 61 | 39s | Reachability: a rollback is active with no rollback goroutine in its bracket. Unreachable: passes. |
| `RewardJobCurrentUnreachClosedWhileActive` | pass | new | pass (13,856,350) | 61 | 30s | Reachability: Close stores closed while a rollback bracket is active. Unreachable since markClosed takes rollbackMutex. |
| `RewardJobCurrentUnreachCompactBusyNoWorker` | pass | new | pass (13,856,350) | 61 | 38s | Reachability: compaction marked busy with no compaction goroutine. Unreachable: passes. |
| `RewardJobCurrentUnreachGenOddIdle` | pass | new | pass (13,856,350) | 61 | 38s | Reachability: the generation is odd while no rollback is active. Unreachable: passes. |
| `RewardJobCurrentUnreachPendingOnly` | pass | new | pass (13,856,350) | 61 | 38s | Reachability: a transition pending with no worker running. Unreachable: passes. |
| `RewardJobCurrentUnreachRetryStale` | pass | new | pass (13,856,350) | 61 | 38s | Reachability: a retry is set with a generation older than the current one, or while a rollback is active. Unreachable: passes. |
| `RewardJobCurrentUnreachRunIdleWorker` | pass | new | pass (13,856,350) | 61 | 37s | Reachability: running flag set with no worker goroutine and no wake-up signal. Unreachable: passes. |
| `RewardJobFixed` | pass | pass (11,276,553) | pass (7,469,334) | 68 | 26s | Not the refactor: fences loaded before the read snapshot (the F-J3 fix). Passes NoStaleWrite and ConsumeFresh. |
| `RewardJobTarget` | pass | pass (21,987,233) | pass (17,182,485) | 86 | 51s | Target runner, jobs inside the writer mutex (M-WRITE target), reconciliation rollback holds the writer. |
| `RewardJobTargetBetween` | pass | pass (7,057,450) | pass (5,532,839) | 82 | 18s | Rollbacks never remove a committed boundary (the earlier assumption), kept as a control. |
| `RewardJobTargetBoundaryWriteBug` | Bug | fails NoWriteInBoundary (1,517) | fails NoWriteInBoundary (1,190) | 12 | 0s | F-J5: a chunked round resolved after its boundary bumped the fence loads the new fence and writes during the boundary transaction. Fails NoWriteInBoundary. |
| `RewardJobTargetFenceOutsideWriterBug` | Bug | fails LockOrder (272) | fails LockOrder (230) | 8 | 0s | Mutation: the job takes rewardPrecomputeWriteMu before the writer mutex. Fails LockOrder. |
| `RewardJobTargetKindsBug` | Bug | fails NotBothKinds (29,840) | fails NotBothKinds (21,172) | 21 | 0s | Probe: both consumption outcomes reachable in the target. Fails NotBothKinds. |
| `RewardJobTargetLive` | pass | pass (2,941,559) | pass (2,717,888) | 71 | 1m25s | Liveness of the target. |
| `RewardJobTargetNested` | pass | new | pass (7,266,331) | 79 | 18s | Target runner: one rollback that may run a nested bracket inside its own. |
| `RewardJobTargetNoFenceCheckBug` | Bug | fails FenceHeld (2,825) | fails FenceHeld (1,604) | 13 | 0s | Mutation: a chunk write without the fence check. Fails FenceHeld. |
| `RewardJobTargetNoJoinBug` | Bug | new | fails CloseJoins (2,345) | 12 | 0s | Mutation: Close does not wait for the runner's goroutines. Fails CloseJoins. |
| `RewardJobTargetOverlap` | pass | new | pass (21,987,233) | 86 | 1m16s | Control, the model at 9c3aae104: rollbacks overlap (no rollbackMutex) and closed is stored at any time. Unreachable in the code. |
| `RewardJobTargetOwnership` | pass | pass (30,833,473) | pass (22,583,658) | 73 | 1m30s | Target runner under the P6 decision: background writes do not take the writer mutex. |
| `RewardJobTargetProbeActiveMidTruncBug` | Bug | new | fails ProbeUnreached (155) | 8 | 0s | Reachability: a rollback is active while its truncation has not run. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeCompactAgainBug` | Bug | new | fails ProbeUnreached (778) | 10 | 0s | Reachability: compaction busy with a second request recorded. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeGenAdvancedBug` | Bug | new | fails ProbeUnreached (1,140) | 11 | 0s | Reachability: the generation advanced by a completed bracket (at least 2, none active). Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeGenEvenActiveBug` | Bug | new | fails ProbeUnreached (778) | 10 | 0s | Reachability: the generation is even while a rollback is active (a nested bracket). Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeMidRoundBug` | Bug | new | fails ProbeUnreached (17) | 9 | 0s | Reachability: the worker is running with nothing pending, in the middle of a round. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeRetryIdleBug` | Bug | new | fails ProbeUnreached (519) | 9 | 0s | Reachability: a retry is set and no worker is running. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeRunNoPendRetryBug` | Bug | new | fails ProbeUnreached (344) | 9 | 0s | Reachability: running, nothing pending, a retry set. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeRunPendBug` | Bug | new | fails ProbeUnreached () |  | 0s | Reachability: the worker is running and a transition is pending (start-up queues one at Init). Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetProbeRunPendRetryBug` | Bug | new | fails ProbeUnreached (1,466) | 11 | 0s | Reachability: running, a transition pending and a retry set. Reachable: fails ProbeUnreached, the trace is how. |
| `RewardJobTargetRetry` | pass | new | pass (22,342,488) | 71 | 1m19s | Target runner with the retry slot: the runner owns the worker and enqueues the released round. |
| `RewardJobTargetRetryNoGenCheckBug` | Bug | new | fails RetryFresh (2,157) | 12 | 0s | Mutation: the deferral and the release skip the generation and rollback-active checks, so a retry captured before a rollback re-queues work for an abandoned generation. Fails RetryFresh. |
| `RewardJobTargetSingle` | pass | pass (30,929,186) | pass (24,299,299) | 81 | 1m30s | Target with a single-pass round 1. |
| `RewardJobTargetSinglePassBug` | Bug | fails FenceHeld (1,714) | fails FenceHeld (1,494) | 12 | 0s | The target keeps F-J5. Fails FenceHeld. |
| `RewardJobTargetSpawnFromCallbackBug` | Bug | fails CloseJoins (9,064) | fails CloseJoins (4,848) | 13 | 0s | Mutation: the boundary's commit callback starts compaction itself, outside the runner's wait group. Fails CloseJoins. |
| `RewardJobTargetSpawnFromCallbackOwnerBug` | Bug | new | fails EnqueueNotRun (131) | 7 | 0s | Mutation: the boundary's commit callback starts compaction itself. Fails EnqueueNotRun. |
| `RewardJobTargetStaleGenBug` | Bug | fails NoStaleWrite (6,562) | fails NoStaleWrite (4,874) | 17 | 0s | The target keeps F-J3. Fails NoStaleWrite. |
| `RewardJobTargetUniformFenceBug` | Bug | fails GuardsMatchToday (1,164) | fails GuardsMatchToday (1,285) | 12 | 0s | Mutation: the plan's uniform fence pre-condition also fences the single-pass write, which today has none. Fails GuardsMatchToday. |
| `RewardJobTargetUnreachActiveIdle` | pass | new | pass (22,342,488) | 71 | 59s | Reachability: a rollback is active with no rollback goroutine in its bracket. Unreachable: passes. |
| `RewardJobTargetUnreachCompactBusyNoWorker` | pass | new | pass (22,342,488) | 71 | 58s | Reachability: compaction marked busy with no compaction goroutine. Unreachable: passes. |
| `RewardJobTargetUnreachGenOddIdle` | pass | new | pass (22,342,488) | 71 | 59s | Reachability: the generation is odd while no rollback is active. Unreachable: passes. |
| `RewardJobTargetUnreachPendingOnly` | pass | new | pass (22,342,488) | 71 | 59s | Reachability: a transition pending with no worker running. Unreachable: passes. |
| `RewardJobTargetUnreachRetryStale` | pass | new | pass (22,342,488) | 71 | 58s | Reachability: a retry is set with a generation older than the current one, or while a rollback is active. Unreachable: passes. |
| `RewardJobTargetUnreachRunIdleWorker` | pass | new | pass (22,342,488) | 71 | 57s | Reachability: running flag set with no worker goroutine and no wake-up signal. Unreachable: passes. |
| `SetStageCurrent` | pass | pass (2,142) | pass (2,142) | 25 | 0s | Today's code, which sets.Stage keeps unchanged: two writers (one may abort), two readers. |
| `SetStageForgetBeforeApplyBug` | Bug | fails NoLostBatch (168) | fails NoLostBatch (315) | 9 | 0s | Mutation: the batch leaves the map before it is applied. Fails NoLostBatch. |
| `SetStageForgetOutsideApplyBug` | Bug | fails NoDoubleCount (496) | fails NoDoubleCount (953) | 12 | 0s | Mutation: the batch leaves the map after utxoSetApplyMu is released. Fails NoDoubleCount. |
| `SetStagePools` | pass | new | pass (1,559) | 19 | 0s | Pool-history readers share one kept read tagged with the apply count: two writers (one may abort), two pool-history readers. |
| `SetStagePoolsNoApplyCountBug` | Bug | new | fails PoolReadComplete (954) | 16 | 0s | Mutation: the kept read is used whatever the apply count. Fails PoolReadComplete. |
| `SetStageReaderInvertsBug` | Bug | fails LockOrder (21) | fails LockOrder (21) | 5 | 0s | Mutation: a reader takes utxoSetMu before utxoSetApplyMu. Fails LockOrder. |
| `SetStageReaderNoApplyMuBug` | Bug | fails NoDoubleCount (751) | fails NoDoubleCount (702) | 10 | 0s | Mutation: a reader merges without utxoSetApplyMu. Fails NoDoubleCount. |


### Verdict changes

No verdict changed: every one of the 46 earlier configs gives the same pass or the same violated property as before (all re-run, `before` column). What changed is state counts, for three reasons:

- **Reward counts fall about 25-30%** (`RewardJobCurrent` 15.4M to 11.0M, `RewardJobTarget` 22.0M to 17.2M, `Single` 21.8M to 15.6M, `Ownership` 30.8M to 22.6M, `Fixed` 11.3M to 7.5M): rollbacks now hold `rollbackMutex`, so the interleavings of two overlapping brackets are gone (J1). The `*Overlap` controls (`RbSerial = FALSE`) give back 15,427,844 and 21,987,233: `RewardJobTargetOverlap` equals the old target count exactly; `Current` is 10,151 states higher only because of the new `spawn` ghost flag.
- **Gov counts rise for `GovJobCurrent` (1.62M to 1.99M) and `GovJobTarget` (95K to 148K)**: those two configs now also allow a nested bracket (`Nested = TRUE`), which adds more than serializing removes. `GovJobCurrentOverlap` reproduces 1,623,150 exactly. The `Between`, `Live` and Bug configs fall (serialized rollbacks).
- Bug configs fail the same property with a slightly different shortest trace length and count (worker timing).

New findings, none a verdict change: the first model's overlapping rollbacks are unreachable (J1) while nested brackets are not (`GenEvenActive`); closed-while-a-bracket-is-active is unreachable (J2); the retry release's generation check is redundant (`RetryStale`); the record check is the only barrier for a dropped boundary even when rollbacks land only between boundaries (`NoRecordCheckBetweenBug`); a bounded blocking enqueue from a lock holder deadlocks against a writer job (`EnqueueBlocksBug`), while the same job with non-blocking enqueue or with jobs off the writer mutex passes.

One model limit found on the way: with a writer job and a reconciliation rollback holding the writer mutex, the first `GovJobTargetWriterJob` run reported a deadlock. It was an artefact of the rule that a truncation never overlaps the boundary's open transaction (the boundary waits for the job, the job for the writer mutex, the truncation for the boundary). `ConflictAbort` lets the truncation commit and fail the boundary's transaction (Badger's write conflict), the redo stands for the restart; the writer-job and ownership configs use it and pass.


## What the results say for P7

- **F-J1 and F-J2 are gone in the target.** `GovJobCurrentCallbackAfterCloseBug`
  fails `CloseJoinsJobs` and `GovJobCurrentRetryAfterCloseBug` fails
  `NoWriteAfterClose`; their target twins `GovJobTargetCallbackAfterClose` and
  `GovJobTargetRetryAfterClose`, same constants, pass those properties plus
  `CloseJoins`, `OnlyOwnerRuns` and `LockOrder`. The mutations that put each
  back fail: `SpawnFromCallbackBug` (`CloseJoinsJobs`), `SpawnFromCallbackOwnerBug`
  and `SpawnFromBracketBug` (`OnlyOwnerRuns`), `NoJoinBug` (`CloseJoins`).
- F-J6 is kept and the runner must not rely on the rollback callback: with the
  record check removed the write lands for a dropped boundary
  (`NoRecordCheckBug`, `NoApplyDropped`); the check is redundant only when no
  rollback can land in a rollover (`NoRecordCheckBetween` passes).
- Keep each write's own guard set as its pre-condition; do not add the fence
  to writes that do not check it today (`UniformFenceBug`).
- `rewardPrecomputeWriteMu` stays inside the writer job
  (`FenceOutsideWriterBug`); with the P6 ownership-only writer the target
  passes as well (`RewardJobTargetOwnership`, `GovJobTargetOwnership`).
- Commit callbacks and the rollback enqueue on the runner and never start a
  goroutine; the enqueue must not block while the caller holds a lock the
  runner's job takes (`GovJobTargetEnqueueBlocksBug` deadlocks;
  `GovJobTargetWriterJob`, with non-blocking enqueue, passes).
- `sets.Stage` keeps forget inside the apply's write lock and readers under
  the read lock, `utxoSetApplyMu` before `utxoSetMu`; the apply counter is
  raised under the write lock before the set changes (`NoApplyCountBug`).

## What the Go developer must reproduce

Each item is a test that fails for the named reason without the behaviour.

1. **Close joins everything the runner started** (`CloseJoins`,
   `CloseJoinsJobs`, `NoWriteAfterClose`; `NoJoinBug`): start a job (a round
   held in the chunk hook; a decision held; a retry queued by a rollback),
   call Close, assert it returns only after the goroutine exited and that no
   write lands after the database closed. For the commit-callback race (F-J1)
   expire the block-processing join first.
2. **Callbacks and the bracket only enqueue** (`EnqueueNotRun`,
   `OnlyOwnerRuns`; `SpawnFromCallback*Bug`, `SpawnFromBracketBug`): count
   goroutines (or run under a leak check) across a boundary's commit callbacks
   and a rollback's exit; nothing is started, the runner's goroutines were
   started at `Start`; an enqueue after Close is refused.
3. **Each write keeps its own guard set** (`GuardsMatchToday`; `UniformFenceBug`,
   `NoFenceCheckBug`): the single-pass, stake-input, compaction and
   ratification writes check no fence. F-J3 (loads after the read), F-J4,
   F-J5 and F-J6 are pinned as today's behaviour (`StaleGenBug`,
   `StaleUseBug`, `DoubleRatifyBug`, `LostRecordBug`, `BoundaryWriteBug`,
   `SinglePassBug`, `OrphanRecordBug`, `SettledUndoneBug`).
4. **The enqueue never blocks under a lock** (`GovJobTargetEnqueueBlocksBug`):
   with a writer job that takes the writer mutex and a bounded channel of one
   task, a reconciliation rollback that holds the writer mutex and sends its
   retry to a full channel deadlocks against the runner waiting for that mutex.
   Use flags or slots (the reward runner already coalesces: `sig`/`csig`), or
   keep jobs off the writer mutex (the P6 decision, `TargetOwnership`).
5. **Lock order** (`LockOrder`; `FenceOutsideWriterBug`): `rollbackMutex` →
   writer mutex → `rewardPrecomputeWriteMu` → `rewardPrecomputeMu`; the job
   takes the writer mutex first when it is a writer job.
6. **`closed` is stored under `rollbackMutex`** (`ClosedWhileActive` probes):
   the runner's Close must run its `markClosed` equivalent through the same
   mutex; a test that stores `closed` inside a truncation hook describes an
   unreachable state.
7. **Nested brackets** (`GenEvenActive`, `Nested` configs): the count and
   generation stack; a write checks both "no rollback active" and "generation
   unchanged"; an even generation does not mean quiet.
8. **Retry slot** (`RetryFreshBug` family): deferral and release check
   "no rollback active, generation as captured"; the bracket clears the slot.
9. **Sets**: forget inside the apply's write lock (`ForgetOutsideApplyBug`,
   `ForgetBeforeApplyBug`); readers under the read lock
   (`ReaderNoApplyMuBug`); lock order (`ReaderInvertsBug`); the apply counter
   raised under the write lock before the set changes and compared before a
   kept read is reused (`PoolsNoApplyCountBug`).

## Shell, machine, effects: does the pattern fit?

Assessment of `DESIGN-state-pattern.md` section 9 against what the model needs
(a report, not a design):

- **`rewardjob`: yes, a machine is worth it.** It decides: which transition
  replaces which (newest wins), whether a retry is set or released (generation
  and active), what a bracket entry and exit do (snapshot, clear, restore or
  requeue, nested stacking), compaction busy/again, and the per-write guard
  predicates. Effects are wake-ups and "perform this chunk write", the latter
  versioned (the receiver, the writer job, drops it when its guard fails): the
  class section 9 rule 4 allows. Everything slow (the round's read, a chunk)
  stays in the shell.
- **`govjob`: a small machine.** Its state is the record, the published job,
  `decided`, `settled`, `applying` and the drop; the gate (`applying`, current
  job, closed, record ID) is pure. F-J4 (the job's write against the next
  boundary's consume) is an ordering between two writers, not a machine
  decision: it needs the "turns"/serialization the pattern leaves open.
- **`sets.Stage`: a data structure with a protocol, not a machine.** It holds
  a map and a counter, two locks and one commit-ordered critical section
  (apply and forget); nothing branches on state except the readers' merge. Like
  the writer, its contract is lock order and an ordered critical section, which
  the shell cannot release early (`ForgetOutsideApplyBug`); self-checks and the
  model's invariants are the fit.
- The runner shells are the same shape as the writer's: one lock, a machine,
  one goroutine started at `Start`, one cancel-and-join at `Close`.

## Three-way table

| Behaviour | Code (`fb10c7e19`) | Model | Plan target | Note |
| --- | --- | --- | --- | --- |
| Fence semantics | per-write guard sets (table above); fence loaded at resolve, after the read | `ChunkGuard`, `SingleGuard`, `GenRead` | "each fence becomes a field of the job that owns it, with a pre-condition on every write that the fence still matches" | a uniform pre-condition is a behaviour change (`TargetUniformFenceBug`). P7 keeps each write's own fence set |
| What the fence protects | rounds resolved before the boundary's bump | `FenceHeld` holds, `NoWriteInBoundary` fails | "stops background chunks from writing that round's outputs" | F-J5 |
| Boundary consumption | complete precompute, else inline, read in the boundary transaction | `BOpen`, `NotBothKinds` | unchanged | both reachable in both modes |
| Rollback discard | bracket under the fence lock; truncation deletes uncredited precompute rows; last rollback out requeues start-up precompute and compaction | `RBump`, `RTrunc`, `REnd`; Gov drop | unchanged | identical steps in both modes |
| Rollback exclusion | `rollbackMutex` serializes every rollback; Close stores `closed` under it; the only overlap is a nested bracket | `RbSerial`, `Nested`, `CStart` | unchanged | J1, J2; the `Overlap` controls keep the old assumption |
| Goroutine start | from callers and from commit callbacks (compaction, ratification) | `PcRp`, `PcCp`, `BCb2` | runner-owned; callbacks enqueue | `EnqueueNotRun`, `OnlyOwnerRuns` |
| Rollback across a boundary | the record goes with the set's journal; the job pointer is cleared and settled by the truncation's callback, only if the job it captured when building the transaction is the removed boundary's | `RTrunc` drop branch, `NoOrphanRecord`, `SettledDurable` | unchanged | a boundary that wrote its predecessor's decision itself leaves that record pending with no job when removed (F-J6), kept by the target |
| Rollback during a rollover | the rollover holds no lock a peer rollback takes and the gather lock is held only while gathering, so a truncation can commit before the boundary's transaction or between its commit and its callback (F-B1) | `TruncAt`, `RolloverRB`, `stale` | unchanged | in the second window the callback then pins, settles the previous job and publishes the removed boundary's job |
| Ratification retry | untracked goroutine | `REnd` | runner task | removes F-J2's late write (a narrowing, see below) |
| Close | three wait groups, one with a mutex fence, one without | `CJoin` | one context, one wait group per runner | removes F-J1 |
| Fence lock vs writer | the fence lock is taken with no writer mutex by jobs; inside it by the reconciliation rollback | `JobLocks`, `RecovHoldsWriter`, `RbTem` | "rewardPrecomputeWriteMu inside the writer job" | inversion deadlocks (`TargetFenceOutsideWriterBug`, as `ledgerstate-write`) |
| Enqueue on the owner | n/a (goroutine per job) | `QCap`, `CanEnq` | callbacks and bracket enqueue | a bounded blocking send from a lock holder deadlocks against a writer job |
| Set staging | two locks, apply and forget under the write side; an apply counter for kept pool reads | `SetStage`, `PHist` | `sets.Stage` owns both | four mutations plus `NoApplyCount` fail |

## Refinement

Observables: Reward `db` (precompute progress, credited, consumed) and the
write log flags; Gov `st` (pending record, decisions written, saved, dropped)
and `settled`; Sets `applied`, `inMap` and the reader views.

Reward: every target step is today's step or a stutter on the observables.
Starting a goroutine becomes waking a goroutine that already exists; both
leave `pending`/`running` as today and the worker's next step is the same
`RpLoop`. With `BgWriter` the added writer-mutex acquisitions only remove
interleavings. Guards are the same predicates (`GuardsMatchToday`). So the
target's observable behaviours are a subset of today's; TLC checks the
consequences: each invariant today's configs pass, the target configs pass
with the same constants, and every defect (F-J3, F-J5) fails the same way in
both.

Gov: the boundary, rollback and job steps are identical (also the rollover
interleavings: `TruncAt` is shared by both modes); the target runs job steps
on one goroutine (a subset of today's interleavings) and enqueues instead of
spawning. Two current behaviours disappear, both only around Close: the
retry's write after Close returned (F-J2) and the callback's job after
Close's Wait (F-J1). That is a narrowing on the shutdown path, not "no
behaviour change"; P7 should record it. F-J4 and F-J6 are kept, including
F-J6's wider reach: a rollback that lands between a boundary's commit and its
callback (`RolloverRB`, F-B1) makes the callback settle the previous job
(`WaitEpochBoundaryJob` returns with the decision undone) and publish the
dropped boundary's job, which stays published when the truncation built its
transaction before the publish; the redo then fails with "has no job; restart"
(`NoOrphanRecord`; `SettledDurable` fails first). The job's write still checks
the record (`NoApplyDropped`), so no dropped decision is written.

Sets: identity.

## Coverage, function by function

"Modelled" names what would fail; "contract" means a caller must hold it and
nothing checks it; "gap" is not modelled.

| Function (`fb10c7e19`) | Status | Where |
| --- | --- | --- |
| `queueRewardPrecompute`, `queueRewardPrecomputeLocked`, `runRewardPrecompute` | modelled | `QRp`, `RpLoop`: `PendingServed`, `Terminates`, `CloseJoins` |
| `ResolveStakeRewardPrecomputeRound` (load order of generation and fence) | modelled | `GenRead`: F-J3 `StaleGenBug`, `StaleUseBug`; `RewardJobFixed` |
| `stakeRewardPrecomputeChunkStep` (chunk guard) | modelled | `ChunkGuard`: `FenceHeld`, `NoStaleWrite`, `NoWriteInBoundary` (fails: F-J5), `GuardsMatchToday` |
| `precomputeStakeRewardsSinglePass`, `StakeRewardPrecomputeSnapshotGuardOK` | modelled | `SingleGuard` (no fence): `SinglePassBug` |
| `fenceRewardPrecompute` | modelled | `BFence` |
| the rollback bracket (`rollbackWithBlocksAndIntentOptions` 4716-4799), nested form | modelled | `RBump`, `RTrunc`, `RFloor`, `REnd`: `NoWriteWhileRollback`, `ProbeGenEvenActive` |
| bracket restore on a failed truncation, `reloadFailed` | gap | the restored retry takes the new generation (`state.go` 4779) |
| `queueRewardCreditCompaction`, `compactRewardCreditChunk` | modelled | `QCp`, `Cp*`: `CloseJoins`, `NoWriteWhileRollback`; error and backoff: gap |
| `deferStakeRewardPrecompute`, `maybeQueueStakeRewardPrecomputeRetry` | modelled | `RpDefer`, `RtRel`: `RetryFresh`, `RetryNoGenCheckBug` |
| stake-input completion write (`reward_stake_input_deferred.go`) | gap | same guard shape as compaction (active only) |
| `Close` job joins, `markClosed` | modelled | `CStart`, `CWait`, `CJoin`: `CloseJoins`, `NoJoinBug`, `ClosedWhileActive` probes |
| `deferBoundaryJob` callback, `runRatificationJob` | modelled | `BCb1`, `BCb2`, `JDecide`: `CloseJoinsJobs` (fails today: F-J1), `OnlyOwnerRuns` |
| `applyRatificationJob`, `writeRatificationDecisionWithOptions` | modelled | `JApply`..`JDone`: `NoApplyDropped`, `RatifyOnce`, `NoWriteAfterClose` |
| `consumePendingRatificationWithOptions` | modelled | `BOpen`..`BCommit`: `RatifyOnce`, `NoLostRecord` (both fail: F-J4), `NoOrphanRecord` (fails: F-J6) |
| `discardPendingRatificationAfterSlot` | modelled | `RTrunc` drop: `SettledDurable` (fails: F-J6) |
| `retryRatificationApply` | modelled | `REnd`: `NoWriteAfterClose` (fails today: F-J2) |
| `WaitEpochBoundaryJob` | contract | `SettledDurable` states what it promises; its callers are not modelled |
| `resumePendingRatification` (start-up) | gap | |
| `utxoSetBatchForTxn`, `forgetUtxoSetBatch` (OnFinish) | modelled | `WStage`, `WEnd` |
| `applyAndForgetUtxoSet`, `applyUtxoSetLocked` | modelled | `WLock`..`WUnlock`: `AllApplied`, `NoLostBatch`, `LockOrder`; the apply's store and failure latch: gap |
| `utxoSetBatchesSeenBy`, the `*_set.go` readers | modelled | `RLock`..`RCheck`: `NoDoubleCount`, `NoLostBatch`, `LockOrder` |
| `stagedPoolHistory`, `poolHistoryShare` | modelled | `PLock`..`PHist`: `PoolReadComplete` |
| `utxoSetBatchesAtCommitAnchor` (`TryRLock` at the commit anchor), `pinSetReadsResult` | contract | same shape as the readers; not modelled apart |
| `markUtxoSetBatch` (savepoint), `ResumeUtxoSetFrom` | gap | |

## Not modelled

A rollback's truncation overlapping the boundary's own transaction (it commits
before it, between the fence bump and the read, or after its commit, not
during; Badger would fail one of the two), a precompute round queued by the
callback of a boundary a truncation then removed (the model's worker reads the
inputs after the truncation; the code's mark-row and generation guards reject
it), the rollover's publish and the rollback's republish (the epoch-state race
is `ledgerstate-boundary`'s), a truncation built before the commit callback's
pinned read (the job then carries a read error instead of a decision; it writes
nothing either way), a second rollback removing the redone boundary, a second
retry goroutine from a nested bracket's exit (Gov current, `applying` keeps one
writer).

The rollback's restore-on-failure path and failed truncations, compaction
errors and its backoff timer, the stake-input completion write (same guard
shape as compaction), Badger write conflicts (F-J4 and F-J5 consequences), the
ratification decision's failure and its "restart to rewind" path beyond the
boundary error flag, `resumePendingRatification` at start-up, the mark-snapshot
deferral (`deferredBoundarySnapshotHook`), `WaitEpochBoundaryJob` callers, the
commit-anchor reader of the sets (`TryRLock`), the set's own store and failure
latch (`utxoSetFailed`), `tachysMu` (a leaf around one cache build), the
ordered-lane enqueue under the writer mutex (`ledgerstate-write`), `closeMu`.
