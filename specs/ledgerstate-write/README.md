# Ledger write path (LedgerState refactor)

How Dingo's ledger reaches its database: block-apply chunks, the rollback
paths (peer, iterator, reconciliation, replay recovery) and background jobs;
the order of each transaction's post-commit steps and events; the locks each
path takes; and what tip readers see. One spec checks the code as it is
(`Mode = "current"`, Dingo `ad15becff`) and two shapes of the writer phase
(`Mode = "target"`): `Plan = "owner"`, P6 as the user decided it (the writer
owns the mutex, the pool and the post-commit list; other writers keep their
own transactions; the peer's ledger truncation stays outside the writer), and
`Plan = "single"`, the plan's single writer (every background job and that
truncation also go through the writer). A third shape, `Plan = "machine"`,
models P6 as the tip machine of `DESIGN-tip-machine.md`: the same lock
programs, with the two turns (boundary, write) granted in request order and the
post-commit steps run one at a time by the committing goroutine; see "The tip
machine plan" below.

Dingo source: `ad15becff` (the refactor tip; the first version of this model
was made at `9c3aae104`, 2026-11-28). Plan: `~/Write path.md` ("After"),
`~/Code rules.md` ("Locks", "Goroutines"), `~/Migration.md` phase 6. User
decisions: `BRIEF.md`, "P6 writer = ownership only". No reference
implementation rule covers Dingo's own write serialization; the properties are
UNSOURCED against cardano-node and stated from the plan and the code's own
comments. The Agda spec has no rule for it either.

Related models (read, not repeated): `ledgerstate-rollback` (`RollbackLocks`
checks the pin against every rollback lock program, `RollbackRunner` the
steps; its `Adopted` configs are the `blockInsertMutex` shape),
`ledgerstate-jobs` (reward and governance job fences), `ledgerstate-apply`
(the apply loop), `ledgerstate-net` (the block-fetch insert), `ledgerstate-leaf`
(the fence protocol itself).

## Changes since `9c3aae104`

| # | Change | Where (`ad15becff`) | Effect on the model |
| --- | --- | --- | --- |
| W1 | `blockInsertMutex` (`ins`) replaces `chainsyncBlockfetchMutex` in the peer rollback and in both replay-recovery rewinds; every chain insert takes it alone, pump lock and pin released. Introduced by `5f7d6b39a` (2026-12-02), all inserts routed by `58018c07e` | `state.go` 2076-2086, 5504-5508; `replay_recovery.go` 1118-1133, 1290-1305; `fetch_deps.go` 266-310 | lock `ins`, rank 18 (before the writer mutex, after gather); `PeerLockF`; `ExtAdd` needs `ins` free; `InsertExcluded` |
| W2 | The peer rollback and the recoveries advance the rollback generation under `ins` (`gen.Advance`/`Restore`) | `state.go` 5506, 5537; `replay_recovery.go` 1126, 1298 | not modelled (the generation guards the block-fetch batch, `ledgerstate-net`) |
| W3 | `rollbackMutex` (`rbm`) serializes every rollback path. It existed at `9c3aae104` (`withRollbackBoundary`) but the first version of this model left it out | `state.go` 1776-1780, 4402-4410, 5386; `block_event.go` 993-1003 | lock `rbm`, rank 12, taken by `PeerStart`, `RecovStart`, `ApplyHeal` |
| W4 | The generation fence (`tip.Fence`) replaces `txValidationCommitMutex`: `Begin` before every durable transition, `Publish` around the two snapshot stores; both wait for header pins | `internal/tip/fence.go`; `state.go` 2564, 15219 | lock `pin` (read side); `ApplyBegin`, `PeerBegin`, `RecovBegin`, and `Pub2` wait for no pin; `PinSafe` |
| W5 | Intake, fetch and peer code moved packages (P4): `internal/intake`, `internal/blockfetch`, `internal/peer`; the block-fetch pump is `batches.Machine` | `ledger/internal/*` | none: the ledger's locks and the chain insert are as in W1 |
| W6 | The post-commit order is now a list of named steps: `finish` (the `OnFinish` drain) first, then the `AfterCommit` callbacks in registration order | `database/txn.go` 1235-1275, 949-960, 1085-1099 | `Canon`/`Steps` gain `finish` and `markers` |
| W7 | The consumed-UTxO pruner and its locks are gone (`82f0aff46`, already in the first model's base); `tip.Store` fields moved to `consensus`/`tip` atomics (`storeSnapshots`) | `state.go` 2541-2625 | none |

Unchanged since `9c3aae104`, re-read at `ad15becff`: the chunk path
(`submitBlockApplyDBTxn` 760-805, publish after the writer returns 9929-9979),
the peer rollback's ledger half (`rollbackWithBlocksAndIntentOptions` 4533, no
writer mutex), the iterator rollback (5718-5834), reconciliation
(12329-12800), the pool (238-340, 374-430), `Txn.Commit`.

One observation, not modelled: the reconciliation, iterator and
Mithril-boundary rewinds of the primary chain take neither `blockInsertMutex`
nor advance the generation (`state.go` 12616-12660; only 3 `gen.Advance`
sites), while the comment at `state.go` 2076 says it excludes the inserts from
"every rollback of the chain". Whether a range end can charge the peer for
blocks that do not extend a reconciled chain is a `ledgerstate-net` question.

## Re-read at `9963ede29` (before the machine plan)

The programs were re-read against `9963ede29` (the writer worktree's tip is
`b62c1b951`, four commits later, tests and comments only). Line numbers below
are `9963ede29`. Nothing here changes a verdict of an existing config; the
three rows marked "not modelled" are gaps the model had and still has, and the
reconcile row is a new difference that `Mut = {"RecovIns"}` models.

| # | What the code does at `9963ede29` | Where | Model before | Now |
| --- | --- | --- | --- | --- |
| R1 | The write turn's sites are as in the model: chunk `lockTxnEvent` 791, peer 5647 under `blockInsertMutex` 5644 and `rollbackMutex` 5500, iterator 5867, reconcile 12569 and 12723, recovery rewinds 1139 and 1329 | `state.go`, `replay_recovery.go` | same | unchanged |
| R2 | The reconciliation's common-ancestor branch takes `blockInsertMutex` (and advances the generation) between the gather lock and the write turn, and holds it to the end of the function. The `ad15becff` model, and the README text above, say the reconciliation takes no `blockInsertMutex` | `state.go` 12713-12718; the branch that rewinds the ledger tip only (12560-12570) still takes none | `Recov*` takes gather and the write turn, no `ins` | **drift, now the default in the machine plan** (`RecovInsLock`; the `RecovIns` mutation and `MachineRecovIns` are retired, D79); the other plans are unchanged |
| R3 | The epoch rollover holds `rollbackMutex` from admission through publication (`withRollbackBoundary` around `submitBlockApplyDBTxn` and `publishEpochRollover`), and the write turn only inside the chunk transaction | `state.go` 8869-8894 | the rollover is a chunk without a tip check and without the boundary | **not modelled**: priority 3, see "Not reached" |
| R4 | `settleIntentReleasingRewindLocks` (A12) unlocks the write turn and `blockInsertMutex`, settles (which takes both itself), and relocks both, inside the windowed rewind | `rollback_intent.go` 507-522; `replay_recovery.go` 1245 | one rewind; `IntentPending` is only a wait for `ls` and the fence | **not modelled**: the window between the two segment turns is where another holder could be granted the write turn |
| R5 | `markClosed` takes `rollbackMutex`, stores `closed`, releases; a later rollback sees it in its preflight | `state.go` 4508-4512 | `Close` joins the workers only | **not modelled** (seal, priority 3) |

## The code, traced

### Goroutines and locks on the write path

Lock names: intake `chainsyncMutex`, `rbm` `rollbackMutex`, gather
`blockPipelineGatherMutex`, `pin` the fence's shared side, `ins`
`blockInsertMutex`, fetch `chainsyncBlockfetchMutex`, `tem`
`transactionEventMutex` (the writer mutex), `ls` the embedded RWMutex, `gf`
the fence's write side (`Begin`, `Publish`), `fence` `rewardPrecomputeWriteMu`.
Order, outermost first: intake, `rbm`, gather, pin, `ins`, fetch, `tem`, pool
worker, `ls`, `gf`, `fence`.

| Goroutine | What it does on the write path | Locks, in order |
| --- | --- | --- |
| chunk apply (`processBlocksFromSource`, `state.go` 8295) | per chunk: `fence.Begin` (9318), then `submitBlockApplyDBTxn` (760-805): under `tem` check `currentTip` and the last block, `submitDBTxnOperation` (409-430), wait for the worker; after it returns (`tem` released) `ls.Lock`, `currentTip`, `publishCommittedSnapshotsLocked` (9929-9979: `fence.Publish` inside `ls`), `finish` (9990), then `publishTipEvent` | `gf`(brief) -> `tem` -> (worker wait); then `ls` -> `gf` |
| epoch rollover (same goroutine, 8537-8770) | `fence.Begin`, `SubmitAsyncDBTxn` with no mutex unless an unticked Leios closure is pending (then `submitBlockApplyDBTxn`); publish under `ls` | none, or as a chunk |
| `DatabaseWorkerPool` workers (238-340, 5 workers, queue 50) | open the transaction, re-check the durable tip, run the body, `Txn.Commit` (the post-commit steps run inside it) | none of the ledger's |
| peer rollback (`rollbackChainAndStateDeferredDepthIf`, 5379-5600; caller holds `chainsyncMutex`) | `rbm` (5386); `fence.Begin` (destructive transition); gather write side; drain the decode pipeline; `ins` (5504), `gen.Advance`, `tem` (5507): chain truncation whose preflight emits the undo events (and finishes a pending intent: `ls`, `gf`); release `ins` and `tem`; `rollbackWithBlocks` (5565): read `currentTip`, same-tip return, `fence` to bump job fences (4719-4742), `SubmitAsyncDBTxn` (4813), `ls.Lock` (5034), publish, `finish` (5133). No `tem` around the second half | intake -> `rbm` -> `gf`(brief) -> gather -> `ins` -> `tem`; afterwards intake -> `rbm` -> gather -> `fence` -> (worker) -> `ls` -> `gf` |
| chain-iterator rollback (`processChainIteratorRollback`, 5718-5834; the apply goroutine) | `rbm` then `tem` held across: read durable tip, `currentTip`, undo list, truncation (4813), undo events after the commit, publish | `rbm` -> `tem` -> `fence` -> (worker) -> `ls` -> `gf` |
| reconciliation (`reconcilePrimaryChainTipWithLedgerTipLocked`, 12339-12800; start-up, reader, plateau watchdog) | `rbm`, `fence.Begin`, gather write side, `tem` held across: `currentTip`, undo list bounded by it (F-W2), chain rewind (no `ins`), fence bump, truncation, undo, publish | `rbm` -> `gf`(brief) -> gather -> `tem` -> `fence` -> (worker) -> `ls` -> `gf` |
| replay recovery (`tryRecoverFromTxValidationError`, `replay_recovery.go` 230-420; deterministic 823; at-tip 1792; Mithril 2176; header validation `header_validation_recovery.go` 112; the apply goroutine) | `rbm` (366), `fence.Begin`; chain rewind `rollbackPrimaryChainInSecurityParamWindows` (1106) or `...WithinSecurityParam` (1284): `ins`, `gen.Advance`, `tem`, preflight undo (the at-tip path first runs `recoverRollbackIntentLocked`: a ledger rollback of its own: `ls`, `gf`), chain truncation; release; then `rollbackWithBlocks` (the second half of the peer rollback) or, when the chain was not rewound, `rollbackAppliedStateWithUndo` (`block_event.go` 994: `tem` across read, truncation, undo, publish) | `rbm` -> `gf` -> `ins` -> `tem`; then as the peer's second half |
| chain insert (`chainInserter.Insert`, `fetch_deps.go` 266-290; `insertBlocks` `chainsync.go` 6732; block-fetch worker) | `ins` alone, `Chain.AddBlock...` under the chain's own mutex; queued chain updates publish after `ins` is released | `ins` |
| header admission (pin holder) | `chainsyncMutex`, the generation pin (shared side of the fence), then `chainsyncBlockfetchMutex`; never `ins` | intake -> pin -> fetch |
| reward precompute (`reward_precompute_schedule.go` 356-358), ratification (`ratification_deferred.go` 199-206), stake-input completion (`reward_stake_input_deferred.go` 57-62), compaction (`reward_credit_compaction.go` 139-161) | `rewardPrecomputeWriteMu`, then `ledgerDB().Begin(ctx, true)` on their own goroutine: not the pool, not `tem` (compaction takes the mutex but is not modelled apart) | `fence` -> (own write transaction) |
| other direct writers | `chainsync.go` 9066, `fork_candidate.go` 237, `governance_boundary_rebuild.go` 220, `hardfork_rule.go` 73, `heal_mithril_gap_nonce.go` 286, `heal_truncate_gap_nonce.go` 312, `state.go` 11752, `snapshot/rotation.go` 87/1230; `mid_epoch_era.go` 198-203 (`fence.Begin`, pool) | various |
| deferred header markers | blob-only transactions of their own (`database/deferred_header_marker.go`); the delete after a chunk runs inside its `AfterCommit` (`chainsync.go` 1019), so under `tem` | none, or `tem` |

### `Txn.Commit` (`database/txn.go` 1235-1415)

`writeRetreatingTip`; blob commit; `BlobStore.Sync` and the metadata
commit only when the transaction holds a metadata store; the advancing
staged tip and the revert mark (metadata only); `committed = true`; then,
after unlocking, `dispatchOnFinish` (every `OnFinish` callback: the live
set forgets a rolled-back batch, a nonce pin is released) and then
`dispatchAfterCommit` (every `AfterCommit` callback, in registration order;
one registered by a callback runs after the current batch) on the committing
goroutine, before `Commit` returns. So the post-commit list is `finish`
first, then the registered steps. Since `82f0aff46` a
ledger-role database opens no metadata store, so a ledger transaction is
one Badger commit with no `Sync` (Badger runs with `SyncWrites=false`,
`plugin/blob/badger/database.go` 766-775). Read-write transactions take
only the shared side of `commitBarrier` (`txn.go` 252-260), so several can
be open at once; nothing at the database layer serializes ledger writers.

### `AfterCommit` registrations

Under `ledger/`, 12 registrations in 8 files; 4 more in `database/` fire on
chain and rollback transactions.

| # | Site | Callback | Transaction |
| --- | --- | --- | --- |
| 1 | `ledger/chainsync.go` 1019 | delete the deferred header marker (a blob transaction of its own) | chunk, registered during the block step |
| 2 | `ledger/leios_apply.go` 612 | publish an unticked endorser closure's UTxO events, record it | chunk with an endorser block awaiting its certifier |
| 3 | `ledger/leios_apply.go` 625 | publish a certified closure's transaction events | chunk with a certified endorser block |
| 4 | `ledger/leios_apply.go` 2264 | publish the pending closure when its certifier commits | chunk or rollover |
| 5 | `ledger/utxo_set.go` 490 | apply the staged live-set batch (`applyUtxoSet`; under `utxoSetApplyMu`) | every transaction that stages: registered at the first staging call (`state.go` 9945 nonces, `delta.go` 341, `block_event.go` 1058) |
| 6 | `ledger/delta.go` 425 | publish the block's transaction events: `ledger.tx` then `ledger.utxo` for each, on ordered lanes | chunk, once per block, block order |
| 7 | `ledger/block_event.go` 1066 | publish a UTxO event (genesis `chainsync.go` 8583; AVVM removal `epoch_engine.go` 186) | genesis, rollover |
| 8 | `ledger/ratification_deferred.go` 101 | start the deferred ratification job | rollover |
| 9 | `ledger/ratification_deferred.go` 258 | settle the job | ratification write, rollover |
| 10 | `ledger/ratification_deferred.go` 405 | drop and settle a job a rollback outran | rollback truncation |
| 11 | `ledger/epochengine/reward_calculation.go` 1292 | queue reward credit compaction | rollover |
| 12 | `ledger/snapshot/manager.go` 827 | snapshot capture metrics | rollover |
| 13-16 | `database/blob_orphan.go` 71, `retained_bound.go` 103, `rollback_intent.go` 437, `truncate.go` 269 | orphan metrics, retained-bound update, intent release, truncate follow-up | chain and rollback transactions |

Order in a chunk transaction: `finish` (the `OnFinish` drain), then (1) per deferred block, then (2)/(3) where an
endorser block applies, then (5) once (its first staging call precedes every
event registration: the nonce stage at 9945, or the first delta's
`stageUtxoSet` at `delta.go` 341, which also precedes (2)/(3)), then (6) per
block. So the live set is applied before any of the chunk's events are
enqueued, and each transaction's `ledger.utxo` event follows its `ledger.tx`
event. All run on the worker inside `Commit`, while the chunk goroutine
holds `transactionEventMutex`.

### Snapshots and readers

`publishSnapshotsLocked` (`state.go` 2541; 12 production call sites)
runs under `ls.Lock` and calls `fence.Publish` (`internal/tip/fence.go`),
which takes the fence's write side (waiting for every pin) around
`storeSnapshots` (2563-2625): the consensus pointer, then the tip pointer,
one generation; then `notifySnapshotPublished` wakes the publication waiters.
Readers load both pointers and retry until the generations match.

## The model

`LedgerWrite.tla`. Goroutines are processes; locks are explicit owners;
the pool is a FIFO queue and worker processes; the `ledger.tx` lane is a
bounded FIFO with a blocking enqueue (the `event-bus` model's ordered
contract) and one subscriber. A tip is the sequence of block ids it ends;
a block's slot is its height. Blocks arrive on the chain from a separate
process; a rollback truncates the chain and new blocks get fresh ids.

| Constant | Meaning |
| --- | --- |
| `Mode` | `"current"` (`ad15becff`) or `"target"` (P6) |
| `Plan` | target only: `"owner"` (the user's decision: ownership only), `"single"` (the plan's single writer) or `"machine"` (the tip machine: turns in request order, steps on the committing goroutine) |
| `PeerKind` | `"peer"` (chain-sync rollback, under intake and gather) or `"replay"` (a recovery rewind on the apply goroutine: no intake, no gather) |
| `Pin`, `IntentPending` | a header admission holds the generation pin; the rollback's preflight first finishes a pending rollback intent (a ledger rollback of its own under the held locks) |
| `Mut` | mutations, each for a `*Bug.cfg` |
| `PeerRollback`, `AppliedRollback` | which rollback paths may run (once each); the peer goroutine runs the `PeerKind` program |
| `Submitters`, `Workers`, `Readers` | background writers, pool workers, tip readers |
| `ReaderMode` | `"rlock"` (embedded RWMutex) or `"atomic"` (snapshots) |
| `MaxBlocks`, `MaxJobs`, `BatchMax`, `LaneCap` | blocks in all, jobs per submitter, gather size, lane capacity |

Target differences. `Plan = "single"` (the plan): every background job takes
the writer mutex and runs on the pool with its fence lock taken inside the
job; the peer rollback's truncation is a writer job; readers use the atomic
snapshot. `Plan = "owner"` (P6 as decided): the lock programs are the
current code's; the writer's contract is checked on top: the post-commit
list is a named, ordered `Steps` (`finish`, `markers`, `sets`, `txEvents` for
a chunk) that must run completely; a caller holding the mutex runs its job
re-entrantly (`RecovSub`); `rewardPrecomputeWriteMu` is taken after the
writer mutex (`q_fence`), and a background job that keeps its own transaction
never takes the writer mutex. `tip.Store.Publish` is `Pub1`/`Pub2` with its
post-condition checked as `PublishMonotone`; `Pub2` waits for the fence's
write side (no pin).

Locks added since the first version (see "Changes since `9c3aae104`"): `rbm`,
`ins`, `pin`; the fence's write side is the guard `Free("pin")` at the
`*Begin` steps and in `Pub2`, ranked `gf` for `LockOrder`. The header
admission is one goroutine (`hdr`): intake, pin, then fetch (or `ins` under
the `PinTakesIns` mutation). The chain insert is `ExtAdd`, which needs `ins`
free. The replay-recovery rewind is the peer program without intake and
gather, run while the apply goroutine is idle (`ReplayBusy`).

Abstracted: one block per chunk; the epoch rollover, Leios closures,
deferred header markers (only their position in the step list) and the live
set's own store; the fence's "transition open" state (`Settled`, `IfCurrent`:
`ledgerstate-leaf`); the rollback generation (`gen.Advance`: `ledgerstate-net`);
the windowed loop of the recovery rewind (one rewind is modelled); the
pending-intent rollback's own writes (only its wait for `ls` and the fence);
Badger write
conflicts; a full pool queue. The chain iterator's own rollback
(`processChainIteratorRollback`) is the apply goroutine's heal step: under
the mutex, roll the durable ledger back to its common ancestor with the
chain, undo what it removed (read from the durable record), publish.

### Properties

| Property | Meaning |
| --- | --- |
| `SingleWriter` | at most one write transaction is open (the plan's single writer only) |
| `ApplyRecovExclusive` | chunk and applied-state rollback transactions never overlap |
| `RollbackExcluded` | no rollback commits a truncation, rewinds the chain or emits an undo between a chunk's passed tip check and the end of its post-commit steps |
| `PostOrder`, `PostAfterCommit`, `SetsBeforeEvents` | post-commit steps run in the fixed order (`finish`, `markers`, `sets`, `txEvents` for a chunk), only after the commit; the live set holds a block before its Apply event |
| `StepsComplete` | a job's result is delivered only after every step of its list ran |
| `EventsAfterCommit` | every Apply event on the lane names a committed block: no transaction's events are visible before its commit |
| `EventsAlternate` | per block the lane alternates Apply, Undo, starting with Apply |
| `ApplyInCommitOrder` | Apply events are enqueued in chunk commit order |
| `ChunkPublishCommitted` | a chunk publishes only a committed block |
| `PublishedIsDurable` | every publish names the durable tip at that moment |
| `PublishMonotone` | the published block number falls only through a rollback |
| `FieldMatchesSnapshot` | with `ls` free, `currentTip` is the published tip and both snapshots share a generation: an RLock read equals an atomic read |
| `ReadersSeePublished` | a reader returns only a fully published tip |
| `LockOrder` | a goroutine waiting for a lock (or a pool worker, ranked just inside the writer) holds only earlier locks: intake 10, `rbm` 12, gather 15, pin 17, `ins` 18, fetch 20, writer 30, worker 35, `ls` 50, fence write side 55, `rewardPrecomputeWriteMu` 60 |
| `PinSafe` | nobody waits for `ls` or the fence's write side while holding a lock a pin holder waits for (fetch; `ins` under `PinTakesIns`): the pin would never be released |
| `NoSelfWait` | the writer never waits for its own mutex: a holder runs its job re-entrantly |
| `ReentryKeepsLock` | a re-entrant job's return leaves the mutex with its caller until the caller's publish ends |
| `InsertExcluded` | action property: a step that adds a chain block finds `blockInsertMutex` free |
| `NoLockAcrossBlockingPublish` | nobody blocks on a full lane while it, or the submitter waiting on its job, holds a lock (the writer's documented exception) |
| `ConvergedTip`, `ConvergedEvents` | once all has run, the published tip is the durable tip; the subscriber's view equals the durable ledger |
| `TurnHeldThroughSteps`, `NoGrantDuringCommit`, `NoGrantWhileHeld`, `FifoGrant`, `UndoInsideTurn`, `WriteMatchesProgram`, `BoundaryMatchesProgram` | machine plan only: see "The tip machine plan" |
| deadlock check | on; `Terminated` stutters once everything but the readers has ended |
| `JobsComplete`, `CloseJoins`, `HdrAdmits` | liveness: every submitted job completes; Close joins every worker; the header admission completes |

## Results

TLC 2.19, `-workers 8`, through `heavy-run`, symmetry over `Submitters` and
`Workers` in the safety configs, none in the `Live` configs. Distinct states
of a Bug config are those found before the violation, so they vary run to
run; the verdict does not. "Before" is the first version of this model run
again at `21c1260` with its own configs; "after" is the model at this
version. A `*Live` config checks the liveness properties named above, not
the invariants.

| Config | Expected | Before (9c3aae104 model) | After (ad15becff model) | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `Current` | pass | ok (1,337,976) | ok (1,705,428) | 101 | 31s |
| `CurrentConcurrentWritersBug` | Bug | fails SingleWriter (407) | fails SingleWriter (425) | 17 | 1s |
| `CurrentFetchNotInsBug` | Bug | new | fails PinSafe (188) | 8 | 1s |
| `CurrentFetchNotInsDeadlockOnlyBug` | Bug | new | fails deadlock (1,108) | 13 | 1s |
| `CurrentInsertNoLockBug` | Bug | new | fails InsertExcluded (341) | 11 | 1s |
| `CurrentLive` | pass | ok (627,830) | ok (824,426) | 91 | 96s |
| `CurrentPeer` | pass | ok (2,606,040) | ok (3,481,416) | 116 | 40s |
| `CurrentPeerTruncateBug` | Bug | fails RollbackExcluded (1,520) | fails RollbackExcluded (2,044) | 22 | 1s |
| `CurrentPin` | pass | new | ok (13,884,012) | 121 | 229s |
| `CurrentPinTakesInsBug` | Bug | new | fails PinSafe (299) | 8 | 1s |
| `CurrentPinTakesInsDeadlockOnlyBug` | Bug | new | fails deadlock (827) | 12 | 1s |
| `CurrentPublishUnderLockBug` | Bug | fails NoLockAcrossBlockingPublish (2,000) | fails NoLockAcrossBlockingPublish (3,632) | 24 | 1s |
| `CurrentReconcileUndoBug` | Bug | fails ConvergedEvents (8,973) | fails ConvergedEvents (11,404) | 49 | 1s |
| `CurrentReplay` | pass | new | ok (5,514,900) | 115 | 117s |
| `CurrentReplayLive` | pass | new | ok (1,546,210) | 95 | 257s |
| `CurrentSameTipBug` | Bug | fails EventsAlternate (9,276) | fails EventsAlternate (14,161) | 35 | 3s |
| `CurrentStalePublishBug` | Bug | fails PublishedIsDurable (1,305) | fails PublishedIsDurable (1,153) | 32 | 4s |
| `Fixed` | pass | ok (479,528) | ok (962,774) | 116 | 21s |
| `Owner` | pass | new | ok (3,481,416) | 116 | 44s |
| `OwnerEventsBeforeCommitBug` | Bug | new | fails EventsAfterCommit (89) | 17 | 0s |
| `OwnerFenceOutsideWriterBug` | Bug | new | fails LockOrder (53) | 6 | 0s |
| `OwnerFenceOutsideWriterDeadlockOnlyBug` | Bug | new | fails deadlock (10,173) | 31 | 2s |
| `OwnerInsInsideWriterBug` | Bug | new | fails LockOrder (207) | 9 | 1s |
| `OwnerInsertUnderWriterBug` | Bug | new | fails LockOrder (2) | 2 | 0s |
| `OwnerInsertUnderWriterDeadlockOnlyBug` | Bug | new | fails deadlock (506) | 15 | 1s |
| `OwnerLive` | pass | new | ok (1,546,210) | 95 | 228s |
| `OwnerMarkersLastBug` | Bug | new | fails PostOrder (82) | 16 | 1s |
| `OwnerNoReentryBug` | Bug | new | fails NoSelfWait (627) | 25 | 1s |
| `OwnerNoReentryDeadlockOnlyBug` | Bug | new | fails deadlock (1,334) | 32 | 1s |
| `OwnerPeerTruncateBug` | Bug | new | fails RollbackExcluded (2,270) | 21 | 121s |
| `OwnerPin` | pass | new | ok (13,884,012) | 122 | 158s |
| `OwnerPostAfterReleaseBug` | Bug | new | fails ApplyInCommitOrder (821) | 31 | 1s |
| `OwnerPostOrderBug` | Bug | new | fails PostOrder (89) | 17 | 1s |
| `OwnerPublishUnderLockBug` | Bug | new | fails NoLockAcrossBlockingPublish (3,502) | 24 | 1s |
| `OwnerReconcileUndoBug` | Bug | new | fails ConvergedEvents (11,246) | 48 | 2s |
| `OwnerReentryUnlocksBug` | Bug | new | fails ReentryKeepsLock (2,909) | 34 | 1s |
| `OwnerReplay` | pass | new | ok (5,514,900) | 115 | 66s |
| `OwnerSameTipBug` | Bug | new | fails EventsAlternate (12,219) | 33 | 2s |
| `OwnerStalePublishBug` | Bug | new | fails PublishedIsDurable (1,768) | 31 | 1s |
| `OwnerStepSkippedBug` | Bug | new | fails StepsComplete (89) | 17 | 1s |
| `Target` | pass | ok (2,867,802) | ok (4,710,822) | 125 | 45s |
| `TargetBypassBug` | Bug | fails SingleWriter (392) | fails SingleWriter (424) | 16 | 0s |
| `TargetEventsBeforeCommitBug` | Bug | fails PostAfterCommit (61) | fails PostAfterCommit (68) | 14 | 1s |
| `TargetFenceDeadlockBug` | Bug | fails LockOrder (60) | fails LockOrder (56) | 7 | 1s |
| `TargetFenceDeadlockOnlyBug` | Bug | fails deadlock (5,783) | fails deadlock (10,560) | 31 | 1s |
| `TargetInsInsideWriterBug` | Bug | new | fails LockOrder (173) | 9 | 1s |
| `TargetLive` | pass | ok (741,344) | ok (1,168,548) | 100 | 89s |
| `TargetMarkersLastBug` | Bug | new | fails PostOrder (82) | 16 | 0s |
| `TargetNoReentryBug` | Bug | new | fails NoSelfWait (641) | 26 | 1s |
| `TargetPostAfterReleaseBug` | Bug | fails ApplyInCommitOrder (6,909) | fails ApplyInCommitOrder (12,709) | 28 | 1s |
| `TargetPostOrderBug` | Bug | fails SetsBeforeEvents (68) | fails SetsBeforeEvents (89) | 17 | 1s |
| `TargetPublishBeforeCommitBug` | Bug | fails ChunkPublishCommitted (40) | fails ChunkPublishCommitted (47) | 11 | 1s |
| `TargetPublishUnderLockBug` | Bug | fails NoLockAcrossBlockingPublish (1,603) | fails NoLockAcrossBlockingPublish (3,027) | 25 | 1s |
| `TargetReaders` | pass | ok (2,661,492) | ok (4,013,912) | 106 | 46s |
| `TargetReconcileUndoBug` | Bug | fails ConvergedEvents (8,979) | fails ConvergedEvents (9,785) | 47 | 1s |
| `TargetReentryUnlocksBug` | Bug | new | fails ReentryKeepsLock (3,111) | 33 | 1s |
| `TargetSameTipBug` | Bug | fails EventsAlternate (5,491) | fails EventsAlternate (8,031) | 34 | 1s |
| `TargetStalePublishBug` | Bug | fails PublishedIsDurable (1,301) | fails PublishedIsDurable (1,696) | 31 | 1s |
| `TargetStepSkippedBug` | Bug | new | fails StepsComplete (89) | 17 | 1s |

Core = `ApplyRecovExclusive PostOrder PostAfterCommit SetsBeforeEvents
ApplyInCommitOrder ChunkPublishCommitted PublishMonotone
FieldMatchesSnapshot LockOrder ConvergedTip`, plus the deadlock check. Every
pass config also checks `PinSafe NoSelfWait ReentryKeepsLock StepsComplete
EventsAfterCommit`, and the `InsertExcluded` action property; `Target` and
`Fixed` add `SingleWriter`, `Fixed` adds `EventsAlternate`,
`ConvergedEvents`, `PublishedIsDurable`, `RollbackExcluded`.

### What changed between the two columns

- **No verdict changed.** The 24 original configs give the verdicts they
  gave at `9c3aae104`, with the new locks (`rbm`, `ins`, the fence's write
  side, the pin) in every program. The state counts grew (`Current`
  1.34M to 1.71M, `Target` 2.87M to 4.71M) because the programs have more
  steps, not because behaviour was lost.
- **`rollbackMutex` was missing from the first model.** It existed at
  `9c3aae104`; adding it removes the interleavings of two rollbacks with one
  another and none of the F-W1..F-W5 counterexamples (they are chunk against
  rollback).
- **No Bug config stopped failing.** F-W1..F-W5 are all still in the code
  (the chunk path, the peer's ledger half, reconciliation and the lane
  enqueues under the mutex are unchanged by `ad15becff`), so the model and the
  code agree. The defect the code did lose is not in the original configs:
  `CurrentFetchNotInsBug` and `CurrentFetchNotInsDeadlockOnlyBug` model the
  `9c3aae104` recovery (fetch lock where `ad15becff` takes `blockInsertMutex`)
  with a pending rollback intent, and fail `PinSafe` and deadlock: the pin
  holder waits for the fetch lock, the recovery holds it and waits for the
  fence's write side (the F-R1 shape of `ledgerstate-rollback`). Commit
  `5f7d6b39a` removed it; `CurrentPin`/`CurrentReplay` pass.
- **`Owner` and `Current` have the same state space.** `LedgerWriteOwner`
  equals `LedgerWriteCurrentPeer` (3,481,416), `OwnerReplay` equals
  `CurrentReplay` (5,514,900), `OwnerPin` equals `CurrentPin` (13,884,012) and
  `OwnerLive` equals `CurrentReplayLive` (1,546,210) in distinct states: P6 as
  decided adds no behaviour (consistent with "no new serialization, no
  goroutine hop"), and keeps F-W1..F-W5 (`Owner*Bug`).

## P6 (writer phase), as modelled

What the Go developer must reproduce, each held by a config:

1. The writer owns `transactionEventMutex` and the pool; other writers
   (reward precompute, ratification, compaction, the peer's ledger
   truncation) keep their own transactions and never take the writer mutex
   while holding `rewardPrecomputeWriteMu` (`OwnerFenceOutsideWriterBug`:
   `LockOrder`, and a deadlock with reconciliation).
2. A caller that holds the writer mutex runs its job without locking again,
   and the job's return leaves the mutex with the caller
   (`OwnerNoReentryBug`: `NoSelfWait`; `OwnerReentryUnlocksBug`:
   `ReentryKeepsLock`).
3. The post-commit steps are one named list per kind, run in order after the
   commit and before the result is delivered, with `finish` first and the
   marker delete before the live-set apply (`OwnerPostOrderBug`,
   `OwnerMarkersLastBug`: `PostOrder`; `OwnerStepSkippedBug`:
   `StepsComplete`; `OwnerEventsBeforeCommitBug`: `EventsAfterCommit`;
   `OwnerPostAfterReleaseBug`: `ApplyInCommitOrder`).
4. The mutex stays held across the ordered-lane enqueue (a documented
   exception, `OwnerPublishUnderLockBug`), and the chunk's publish still runs
   after the mutex is released (F-W1, `OwnerStalePublishBug`); the peer's
   ledger truncation stays outside the writer (F-W4, `OwnerPeerTruncateBug`).

### Where `blockInsertMutex` sits in the writer's order

Outside and before the writer mutex, never inside it: intake, `rollbackMutex`,
gather, (the pin, for header admission, which never takes `ins`), `ins`, the
fetch mutex (not on the write path since `5f7d6b39a`), the writer mutex, a
pool worker, `ls`, the fence's write side, `rewardPrecomputeWriteMu`.

- It must precede the fence's write side and be taken by no pin holder
  (`LedgerWriteCurrentPinTakesInsBug`: `PinSafe`, deadlock): a pin holder
  waiting for `ins` waits on a rollback that waits for the pin.
- It must precede the writer mutex (`OwnerInsInsideWriterBug`: `LockOrder`):
  the peer rollback and both recovery rewinds hold `ins` and then take the
  writer mutex.
- A writer job must not take it, and the chain insert must not move inside
  the writer while the rollbacks keep the order above
  (`OwnerInsertUnderWriterBug`: `LockOrder`; `...DeadlockOnlyBug`: deadlock,
  the insert holds the writer mutex and waits for `ins`, the peer rollback
  holds `ins` and waits for the writer mutex). `chainInserter`'s comment says
  it is transitional until the writer owns the insert: that move needs the
  rollbacks to take the writer mutex first, or the insert to stay outside it.
- The rollback model's rule agrees: `PinSafe` (nobody waits for `ls` or the
  fence's write side while holding fetch) holds in every `Current*`/`Owner*`
  pass config, with the recovery waiting for the fence's write side under
  `ins` (`IntentPending`).

### Shell, machine, effects: does the writer fit?

Assessment of `DESIGN-state-pattern.md` section 9 against what the model
needs of the writer (not a design):

- The writer's state is a lock holder, a re-entry depth, a cursor into a
  constant list per job kind, and metric timestamps. `NoSelfWait` and
  `ReentryKeepsLock` need only "who holds the mutex"; the depth is a
  counter that `ReentryKeepsLock` checks indirectly. The list is a table
  (`Canon`); `StepsComplete` and `PostOrder` check a cursor against it.
  None of it decides anything a machine would branch on.
- Rule 1 and rule 4 (nothing slow under the lock; effects never need the
  lock) are the opposite of the writer's contract: the commit and its
  post-commit steps, including the ordered-lane enqueue, are effects that
  must run under the mutex in order (`OwnerPublishUnderLockBug` is the
  documented exception; `OwnerPostAfterReleaseBug` is the failure when they
  leave it). A shell that released the lock before `perform` would reintroduce
  that bug.
- So the writer is a lock owner plus an ordered list of steps, with the
  re-entry check as its only logic. The class that does fit it in section 9
  is the open "turns" extension (operations serial across I/O: rollback,
  fork switch), not the machine; P6 as decided does not need it.
- Superseded by `Plan = "machine"` ("The tip machine plan"): the exclusion is
  the turn, not the shell's lock, so the shell may release its lock before it
  performs a step and the writer's ordering still holds as long as the turn is
  kept until the last step is acknowledged (`TurnHeldThroughSteps`;
  `MachineLeaveBeforeStepsBug` is `OwnerPostAfterReleaseBug` restated).

## Coverage of the write path, function by function

"Modelled" names the property that would fail; "contract" means a caller
contract the model assumes and the Go code must keep; "gap" is not checked
here (the other model, when one covers it, is named).

| Function (`ad15becff`) | Class | Where |
| --- | --- | --- |
| `submitBlockApplyDBTxn` (`state.go` 760) | modelled | `ApplyCheck`..`ApplyResult`: `RollbackExcluded`, `ChunkPublishCommitted` |
| `submitDBTxnOperation`, `SubmitAsyncDBOperation` (374-430) | modelled | queue and `Work*`: `JobsComplete`; the pool-disabled synchronous fallback is a gap |
| `DatabaseWorkerPool.Submit`/`worker`/`Shutdown` (238-340, 841) | modelled | `WorkTake`, `CloseShut`, `CloseJoin`: `CloseJoins`; queue-full error and panic recovery: gap |
| `Txn.Commit`, `dispatchOnFinish`, `dispatchAfterCommit` | modelled | `WorkCommit`, `WorkPost`: `PostOrder`, `PostAfterCommit`, `StepsComplete`; registration during the drain: gap |
| chunk publish (`state.go` 9929-9979) | modelled | `ApplyPub1`/`ApplyPub2`: `PublishedIsDurable` fails (F-W1), `PublishMonotone` holds |
| `publishSnapshotsLocked`, `storeSnapshots`, `fence.Publish` | modelled | `Pub1`/`Pub2`: `FieldMatchesSnapshot`, `PinSafe`; `notifySnapshotPublished` waiters: gap |
| snapshot loads (`loadStateSnapshots`) | modelled | `ReadStart`/`ReadEnd`: `ReadersSeePublished` |
| `fence.Begin`/`Hold`/`IfCurrent`/`Settled`, `beginTxValidationTransition` | partly | the write-side wait: `PinSafe`; transition-open state and sessions: gap (`ledgerstate-leaf`) |
| `rollbackChainAndStateDeferredDepthIf` (5379) | modelled | `Peer*`: `LockOrder`, `RollbackExcluded` (fails, F-W4), `EventsAlternate` (fails, F-W3) |
| `rollbackWithBlocksAndIntentOptions` (4533) | partly | read, same-tip return, fence bump, truncation, publish: `Peer*`/`Recov*`; epoch-cache, nonce heal, transition recompute: gap (`ledgerstate-rollback`) |
| `processChainIteratorRollback` (5718) | modelled | `ApplyHeal*`: `EventsAlternate`, `ConvergedEvents` |
| `reconcilePrimaryChainTipWithLedgerTipLocked`, `reconciliationUndoBlocks` | modelled | `Recov*`: `ConvergedEvents` fails (F-W2) |
| `rollbackAppliedStateWithUndo` (`block_event.go` 994) | modelled | `Recov*` second half (re-entry: `NoSelfWait`, `ReentryKeepsLock` in `owner`) |
| `rollbackPrimaryChainInSecurityParamWindows`, `...WithinSecurityParam` | partly | `Peer*` with `PeerKind = "replay"`: one rewind; the window loop and the over-K retries: gap |
| `recoverRollbackIntentLocked`, `validateAndEmitRollbackUndo` | partly | the undo emission and the wait for `ls` and the fence (`IntentPending`); intent persistence and crash recovery: gap (`ledgerstate-rollback`) |
| `withRollbackBoundary`, `markClosed` | modelled | `rbm` in `PeerStart`, `RecovStart`, `ApplyHeal`; close ordering: gap |
| `chainInserter.Insert` / `insertBlocks` | modelled | `ExtAdd`: `InsertExcluded`; the insert's own checks (stamp, extend): `ledgerstate-net` |
| `chainInserter.Discard` / `Current` | contract | take `blockInsertMutex` alone and no pin: `PinTakesIns` configs |
| header admission pin (`withTxValidationSession`, pin in `chainsync.go`) | contract | holds the pin only while waiting for the fetch lock: `PinSafe` |
| `rewardPrecomputeWriteMu` writers (`reward_precompute_schedule.go` 356, `ratification_deferred.go` 199, `reward_stake_input_deferred.go` 57, `reward_credit_compaction.go` 139) | modelled as one writer | `Sub*`: `LockOrder`; their guards and bodies: gap (`ledgerstate-jobs`) |
| epoch rollover (`state.go` 8537-8770) | gap | abstracted as a chunk without the tip check |
| mid-epoch era writer (`mid_epoch_era.go` 198) | gap | a pool job under `fence.Begin` with no writer mutex: not a modelled goroutine |
| other direct writers (`fork_candidate.go` 237, `governance_boundary_rebuild.go` 220, `hardfork_rule.go` 73, heal nonce, `snapshot/rotation.go`) | gap | keep their transactions; no lock of the write path |
| deferred header marker delete (`chainsync.go` 1019) | contract | first `AfterCommit` step; position: `OwnerMarkersLastBug`; row semantics: `ledgerstate-hdr` |
| live-set apply (`utxo_set.go` 490) | modelled | step `sets`: `SetsBeforeEvents`; batch lifetime: `ledgerstate-jobs` `SetStage` |
| `publishTipEvent`, `observeBlockAdoptions` | gap | after the locks are released |
| pool and writer metrics | gap | not modelled; the P6 writer adds wait and hold metrics |

## Three-way table

| Behaviour | Code (`ad15becff`) | Model | Plan target (`Plan = "single"`) | Note (P6 as decided = `Plan = "owner"`) |
| --- | --- | --- | --- | --- |
| Who serializes ledger writes | `transactionEventMutex` for chunks, the applied-state rollbacks and the peer's chain truncation; nothing for the rollover, background jobs or the peer's ledger truncation; the database admits concurrent write transactions (no metadata store, shared `commitBarrier`) | `owner["tem"]`; `open`; `CurrentConcurrentWritersBug` | the writer mutex, taken by every write job | plan says SQLite's single write connection serializes the rest: not true for the ledger since `82f0aff46` |
| Chunk transaction | tip check under the mutex, worker runs body + commit + AfterCommit, mutex released when the result returns (`state.go` 760-805) | `ApplyCheck` .. `ApplyResult`, `WorkCommit`, `WorkPost` | `writer.Write(chunk job)` | same |
| Commit | `writeRetreatingTip`, blob (Badger) commit; `Sync` and metadata commit only with a metadata store (`txn.go` 1235-1415) | one step, `WorkCommit` | unchanged | plan lists blob commit, Sync, metadata commit: the last two do not run for the ledger |
| Post-commit order | AfterCommit registration order: markers, Leios closures, live set, per-block events (`ledger.tx` then `ledger.utxo`) | `Steps`/`Canon`, `PostOrder`, `SetsBeforeEvents` | explicit ordered list on the job | P6: the list is a named table with `finish` first, `markers` (the deferred-header marker delete) second; plan's order (events, set apply, UTxO events, ...) is not the code's: the set apply registers first and UTxO events ride inside each event callback |
| Publication | `ls.Lock`, `currentTip`, `publishSnapshotsLocked` (`fence.Publish` around consensus, then tip pointer) after the writer returns | `Pub1`/`Pub2`, `PublishMonotone` | `tip.Store.Publish`, sole publisher, block number monotone except rollback | the post-condition holds in every config, but publication outside the writer allows a stale publish (F-W1) |
| Readers | `ls.RLock` sites; snapshot loads with generation retry | `ReadStart`/`ReadEnd`, `FieldMatchesSnapshot` | atomic snapshot only | equivalent (P2) |
| Peer rollback | `rbm`, fence `Begin`, gather, `ins` + mutex around chain truncation and undo; then ledger read/truncate/publish without the mutex | `Peer*` (`PeerKind = "peer"`) | rollback runner via the writer | `single` narrows F-W4 (truncation under the writer) and keeps F-W3; P6 as decided keeps the truncation outside the writer (F-W4 stays) |
| Replay-recovery rewind | `rbm`, `Begin`, `ins`, `gen.Advance`, mutex around the preflight undo and chain truncation (a pending intent first runs a ledger rollback: `ls`, fence write side), then as the peer's second half | `Peer*` with `PeerKind = "replay"`, `IntentPending` | rollback runner via the writer | at `9c3aae104` it held the fetch lock instead of `ins` and deadlocked with a pin holder (`CurrentFetchNotInsBug`) |
| Chain insert | `ins` alone, pump lock and pin released (`fetch_deps.go` 266-290) | `ExtAdd`, `InsertExcluded` | not in the plan | `ins` sits before the writer mutex; the insert must stay outside the writer (`OwnerInsertUnderWriterBug`) |
| Applied-state / reconciliation rollback | mutex across read, undo list from `currentTip`, truncation, undo, publish | `Recov*` | via the writer, re-entrant | keeps F-W2 |
| Background writers | own goroutine, `Begin(ctx, true)`, `rewardPrecomputeWriteMu` held across (reward precompute, ratification) | `Sub*` (current and `owner`: `s_open`) | writer jobs on the pool (`single`) | P6 as decided keeps them direct; moving them onto the pool adds a goroutine hop, and the fence lock must then move inside the job (`OwnerFenceOutsideWriterBug`) |
| Lock order | `chainsyncMutex` → `rollbackMutex` → fence `Begin` → `blockPipelineGatherMutex` → pin → `blockInsertMutex` → (`chainsyncBlockfetchMutex`, off the write path) → `transactionEventMutex` → `rewardPrecomputeWriteMu`; `ls` → fence write side | `Rank`, `LockOrder`, `PinSafe` | intake → fetch → writer → sets → tip store → leaves | the plan's order has no place for the apply loop's gather lock, which sits between intake and fetch |
| Events under a lock | ordered enqueues under the mutex (F-W5) | `NoLockAcrossBlockingPublish` | same; rule 4 says no lock across a publish | the plan's rule contradicts its own design: the mutex across the enqueue is what keeps Undo after Apply |
| Waiting for the writer with a lock held | the peer rollback holds `chainsyncMutex`, `rollbackMutex` and the gather lock across its truncation's worker wait; chunks hold the mutex across theirs | `Wants = "db"` ranked inside the writer | rule 4: no lock across a wait for the writer | allowed in the model when the held locks are outside the writer in the order; the literal rule would forbid the writer's own design |


## The tip machine plan

`Plan = "machine"` (under `Mode = "target"`) models P6 as `DESIGN-tip-machine.md`
section 3 describes it, with pins as machine state (decision 8): only `Begin`
and `Pub2` wait for a pin, as in the owner plan. It is the owner plan's lock
programs with four differences, each a Go-visible rule:

1. **Turns are granted in request order.** `rollbackMutex` is the boundary
   turn (`boundary`, the holder recorded for `rbm`) and `transactionEventMutex`
   the write turn (`write`, the holder recorded for `tem`). A process that
   wants a turn first joins `waitq` (`TurnReq`, the `Request` input) and is
   granted it only when its ticket is the oldest of its level and the turn is
   free (`TakeT`). The iterator rollback, like the peer and reconciliation,
   asks for the boundary first and for the write turn only once it holds the
   boundary: a ticket for both at once deadlocks against a holder of the
   boundary that waits for the write turn (found by TLC while building the
   plan; a drift from a literal "enter both" reading).
2. **The post-commit steps are the committing goroutine's, one at a time.**
   The pool worker commits, delivers the result and is free
   (`WorkCommit` -> `w_res`); the chunk goroutine (`a_step`), reconciliation
   (`q_step`) and the peer's ledger half (`p_step`) then run each step of the
   job's list as its own action (`StepEffect`), the acknowledged `Run`/`Done`
   loop. The staged live-set change travels in `ms`, the step cursor in `mi`.
3. **`stage` follows the write turn's transaction**: `entered` at the grant,
   `committing` when the job is submitted, `stepping` when the result returns,
   `stepped` after the last step; `Leave` (`ApplyLeave`, `ReleaseT`) resets it
   to `none`. The peer's ledger half is not turn-bound (F-W4) and leaves
   `stage` alone.
4. **No lock window.** The shell's own lock is not modelled: every machine
   input is one atomic action, and what the code holds across a step is the
   turn.

`boundary` and `write` are definitions over `owner["rbm"]` and `owner["tem"]`,
not separate variables (the dispatch asked for variables): the turns share the
lock map so that `Take`, `Release`, `Holds`, `Wants`, `LockOrder`, `NoSelfWait`
and `ReentryKeepsLock` apply to both plans unchanged. The machine's own
variables are `stage`, `waitq` (called `queue` in the design; `queue` is the
pool's task queue here), `mi` and `ms`.

### New properties, their mutations and their Go runtime checks

| Property | Meaning | Mutation (config) | Go runtime check (R1-R5) |
| --- | --- | --- | --- |
| `TurnHeldThroughSteps` | a process running its steps holds the write turn | `LeaveBeforeSteps` (`MachineLeaveBeforeStepsTurnBug`) | `check.Pre` in `Leave`: the ticket's transaction is `stepped` or has no commit |
| `NoGrantDuringCommit` | the write turn is held while the stage is `committing` or `stepping` | `GrantDuringCommit` (`MachineGrantDuringCommitStageBug`) | `check.Post` at the end of `Commit`: the turn is still held |
| `NoGrantWhileHeld` (action) | a held turn changes hands only by being left | `GrantWhileHeld` (`MachineGrantWhileHeldBug`) | `check.Pre` in `Enter`: the level is free at the grant |
| `FifoGrant` (action) | a turn goes to the oldest ticket of its level | `Barge` (`MachineBargeBug`) | `check.Post` in `Enter`: the granted ticket was the head of its level |
| `UndoInsideTurn` | a rollback with undo events left to emit holds the write turn | `UndoOutsideTurn` (`MachineUndoOutsideTurnBug`) | `check.Held` on the turn view in `validateAndEmitRollbackUndo` and the undo emitters |
| `WriteMatchesProgram` | `write` is held at exactly the program steps where the owner plan holds the writer mutex | `GrantDuringCommit` (`MachineWriteProgramBug`) | `check.Held` on the turn view in the functions that today carry `check.Held(&rollbackMutex)` |
| `BoundaryMatchesProgram` | `boundary` is held at exactly the steps where the owner plan holds `rollbackMutex` | `NoBoundary` (`MachineNoBoundaryBug`) | same, `fork_candidate.go` 103 |
| `StepsComplete` (extended) | the caller has run every step before it leaves or publishes | `StepSkipped` (`MachineStepSkippedBug`) | `check.Post` in `Leave`: cursor equals length |

### Results of the machine plan

TLC 2.19, `-workers 6` (a shared 14-core host with other TLC runs; times are
not comparable with the table above), safety configs with symmetry over
`Workers`. A `Bug` config's states are those found before the violation. Every
pass config checks the core invariants (list under the main table) plus
`TurnHeldThroughSteps NoGrantDuringCommit WriteMatchesProgram
BoundaryMatchesProgram UndoInsideTurn` and the action properties
`InsertExcluded NoGrantWhileHeld FifoGrant`; `Machine`, `MachinePin`,
`MachineReplay` correspond to `Owner`, `OwnerPin` and `OwnerReplay`;
`MachineRecovIns` (retired, see "Review fixes") was `Machine` with the
reconciliation also taking `blockInsertMutex`, which is now the only behaviour.

| Config | Expected | Result | States | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `Machine` | pass | ok | 5,339,534 | 138 | 86s |
| `MachineAppliedOnly` | pass | ok | 38,378 | 104 | 1s |
| `MachineBargeBug` | Bug | fails FifoGrant | 1,838 | 16 | 1s |
| `MachineEventsBeforeCommitBug` | Bug | fails EventsAfterCommit | 53 | 12 | 1s |
| `MachineGrantDuringCommitBug` | Bug | fails RollbackExcluded | 434 | 22 | 0s |
| `MachineGrantDuringCommitStageBug` | Bug | fails NoGrantDuringCommit | 96 | 12 | 1s |
| `MachineGrantWhileHeldBug` | Bug | fails NoGrantWhileHeld | 2,228 | 16 | 1s |
| `MachineLeaveBeforeStepsBug` | Bug | fails RollbackExcluded | 587 | 24 | 1s |
| `MachineLeaveBeforeStepsOrder` | pass | ok | 598 | 67 | 0s |
| `MachineLeaveBeforeStepsTurnBug` | Bug | fails TurnHeldThroughSteps | 88 | 17 | 1s |
| `MachineNoBoundaryBug` | Bug | fails BoundaryMatchesProgram | 51 | 7 | 1s |
| `MachineNoTurnParamBug` | Bug | fails NoSelfWait | 1,088 | 30 | 1s |
| `MachinePeerTruncateBug` | Bug | fails RollbackExcluded | 3,125 | 25 | 1s |
| `MachinePin` | pass | ok | 19,551,646 | 143 | 265s |
| `MachinePublishUnderTurnBug` | Bug | fails NoLockAcrossBlockingPublish | 5,109 | 30 | 0s |
| `MachineReconcileUndoBug` | Bug | fails ConvergedEvents | 14,184 | 51 | 1s |
| `MachineRecovIns` (retired) | pass | ok | 5,018,498 | 138 | 62s |
| `MachineReplay` | pass | ok | 6,568,950 | 133 | 105s |
| `MachineSameTipBug` | Bug | fails EventsAlternate | 23,576 | 43 | 1s |
| `MachineStalePublishBug` | Bug | fails PublishedIsDurable | 2,573 | 35 | 1s |
| `MachineStepSkippedBug` | Bug | fails StepsComplete | 109 | 20 | 0s |
| `MachineStepsUnackedBug` | Bug | fails SetsBeforeEvents | 116 | 21 | 1s |
| `MachineUndoOutsideTurnBug` | Bug | fails UndoInsideTurn | 2,380 | 21 | 1s |
| `MachineWriteProgramBug` | Bug | fails WriteMatchesProgram | 98 | 12 | 1s |

`MachineLive` (`FairSpec`: `JobsComplete CloseJoins HdrAdmits`, no symmetry,
`MaxBlocks = 2`) passes: 1,973,830 distinct states, depth 111, 341 s (`OwnerLive`:
1,546,210). `MachineAppliedOnly` and `MachineLeaveBeforeStepsOrder` are
controls: the first shows `RollbackExcluded` and `EventsAlternate` hold with
reconciliation alone (so the early-leave and undo mutations are what break
them); the second shows `ApplyInCommitOrder` still holds under the early leave.

The 45 `Current*`, `Owner*` and `Target*` Bug configs and the pass configs
`Current`, `CurrentPeer`, `Fixed`, `Owner`, `Target` and `TargetReaders` were
run again after the spec changed: every verdict is as in the main table and the
six pass configs have exactly the distinct states of the main table (1,705,428,
3,481,416, 962,774, 3,481,416, 4,710,822, 4,013,912). The eight heaviest old
configs (`CurrentPin`, `CurrentReplay`, `CurrentReplayLive`, `CurrentLive`,
`OwnerPin`, `OwnerReplay`, `OwnerLive`, `TargetLive`) were not run again: the
machine plan adds only guarded disjuncts and `UNCHANGED` lists for variables that
never change outside it.

### State-space reductions of the Pin run

Measured on an idle host, 14 workers, `bin/tlc -workers 14`, spec at the commit
before this change as the baseline.

| Change (alone) | Config | Distinct before | Distinct after | Time |
| --- | --- | --- | --- | --- |
| none (baseline) | `MachinePin` | 24,850,800 | 24,850,800 | 232 s |
| Action properties off (`PROPERTY` removed) | `MachinePin` | 24,850,800 | 24,850,800 | 227 s |
| `RbClasses` (one rollback depth per class, tried, removed) | `MachinePin` | 24,850,800 | 24,787,896 (-0.25%) | 236 s |
| Smaller history: `pubSet` kept only when a reader exists (tried, removed) | `MachinePin` at MaxBlocks 2 | 4,066,020 | 4,066,020 | 38 s |
| Fresh generation numbers instead of a counter (tried, removed) | `MachinePin` at MaxBlocks 2 | 4,066,020 | 4,058,124 (-0.2%) | 38 s |
| `evHist` never written (upper bound for any history shrink, not kept) | `PinFast` at MaxBlocks 2 | 3,424,018 | 3,153,213 (-7.9%) | 30 s |
| `FuseTurn` (mutation) | `MachinePin` at MaxBlocks 2 | 4,066,020 | 3,858,852 (-5.1%) | 38 s |
| `HdrFuse` (mutation) | `MachinePin` at MaxBlocks 2 | 4,066,020 | 3,609,358 (-11.2%) | 35 s |
| `FuseTurn` + `HdrFuse` | `PinFast` (MaxBlocks 2) | 4,066,020 | 3,424,018 (-15.8%) | 33 s |
| `FuseTurn` + `HdrFuse` | `PinFused` (MaxBlocks 3) | 24,850,800 | 20,966,914 (-15.6%) | 197 s |
| Pin alone (no rollbacks, no intent) | `PinOnly` (MaxBlocks 3) | not run | 22,308 | 2 s |

`MachinePin` is unchanged (still 24,850,800 distinct, 236 s): it is the slow,
unreduced run and the one that shows the pin together with both rollbacks and
the pending intent. `PinFused` and `PinFast` add the two reductions below;
`PinOnly` checks the pin on its own.

- **`FuseTurn`.** A turn request and its grant are one step when the turn is
  free, nobody is queued for its level and the grant step's other guards hold
  (`GrantReady`); the ticket is queued only when the grant has to wait. Reachable
  states lose only the transient "ticket queued, everything free" state. The
  `FifoGrant` property accepts a grant with no ticket exactly then. Teeth:
  `Barge` and `GrantWhileHeld` still fail `FifoGrant` and `NoGrantWhileHeld`
  with it on.
- **`HdrFuse`.** The header admission takes the pin and `chainsyncBlockfetchMutex`
  in one step. Nothing else takes that lock unless `FetchNotIns` or
  `PinTakesIns` is set, so the step never blocks and commutes with every other
  step; the fusion is off under those two mutations. It dropped the `h_inner`
  state, so `RefuseKeepsOut` now also watches the move to `h_end`; before that
  edit the fused `PinIgnoresWritersBug` passed vacuously (the property named
  only `h_inner`), which `PinFusedPinIgnoresWritersBug` caught.
- **Not adopted.** Rollback depth classes (`RbClasses`): the durable tip can move
  between the choice and its use, so a class fixed at the choice does not stay a
  class, and the measured saving was 0.25% at three blocks and none at two.
  `pubSet` and `gen` are read by one invariant and by equality only, and
  shrinking them saved under 0.3%. The action properties cost nothing
  measurable. Independent interleavings: the chain extension, the subscriber and
  the job steps all share a variable with another process (`chain`, `lane`,
  `queue`, `owner`), so none commutes and none was fused. Symmetry has no
  further headroom.

### Smallest constants that keep each Bug config failing

Every machine-plan Bug config (33 existing, plus the new ones below) was re-run
with `MaxBlocks = 3` (as shipped), `2`, `1`, and with `Workers = {w1}`. Each
reports the same violated property as the spec before this change.

| Constant | Smallest value that still fails every Bug config | Bug configs that pin it |
| --- | --- | --- |
| `MaxBlocks` | 2 | `BatchPostOrderBug`, `BatchProbeBug` (two blocks in one chunk), `PeerTruncateBug`, `RolloverNoBoundaryBug`, `RolloverNoBoundaryOnChainBug`, `RolloverNoBoundaryProgramBug`, `RolloverProbeBug`, `RolloverUngatedBug`. The other 25 fail identically at 1. |
| `Workers` | 1 | none: every Bug config fails with `{w1}`. The pass configs keep two so the second worker's interleavings stay checked; `PinFast` exists for iteration. |

New configs: `MachinePinOnly` (pass, 22,308 distinct, 79 deep, 2 s; invariants
as `MachinePin`; properties `InsertExcluded NoGrantWhileHeld FifoGrant
RefuseKeepsOut`), `MachinePinOnlyHdrRefusedProbeBug` (fails `HdrNeverRefused`),
`MachinePinOnlyIgnoresWritersBug` (fails `RefuseKeepsOut`), `MachinePinFast`
(pass, 3,424,018, 110 deep, 33 s), `MachinePinFused` (pass, 20,966,914, 131
deep, 197 s), `MachinePinFusedHdrRefusedProbeBug` (fails `HdrNeverRefused`) and
`MachinePinFusedPinIgnoresWritersBug` (fails `RefuseKeepsOut`).

## Refinement of the owner plan

Is the writer mutex held exactly when `write` is set, and `rbm` exactly when
`boundary` is set? By construction yes (`boundary` and `write` are those
holders). The independent check is `WriteMatchesProgram` and
`BoundaryMatchesProgram`: `write` is set only at the program steps where the
owner plan holds `tem` (and `boundary` where it holds `rbm`), and those steps
hold it. Both pass in all four pass configs. The apply goroutine's `a_pub2` is
shared by a chunk (no turn) and an iterator rollback (both turns), so only the
implication is checked there.

Observable behaviour, measured: with `MaxBlocks = 2`, no submitter, no pin
(`Owner` vs `Machine` constants otherwise as the pass configs), TLC's state dump
projected onto `chain`, `dur`, `cur`, the published tip, `applyLog`, `evHist`,
`setHas` and `lane` gives 504 tuples for each plan and the two sets are equal.
Including the publication generation counter the machine has more tuples
(maximum generation 6 against 5); the cause is isolated in "The extra
publication generation" below: the iterator rollback's stale decision. Distinct states are not equal, and the
count is not the refinement evidence: `Machine` 5,339,534 against `Owner`
3,481,416, `MachineReplay` 6,568,950 against 5,514,900, `MachinePin` 19,551,646
against 13,884,012 (machine configs have the same constants: `Submitters =
{s1}`, `MaxBlocks = 3`). The extra states are the request step before each grant,
the two-step peer start (intake, then the boundary), the heal's two grants and
the steps on the caller instead of the worker. The owner plan's equality with
`Current` (same states) does not carry over, because the machine adds steps.

### What the Go test must reproduce

Each interleaving, with the config that holds it and the assertion that names
the property.

1. Leaving the write turn before the steps (`MachineLeaveBeforeStepsBug`,
   `...TurnBug`): a chunk commits block b and leaves the turn, a reconciliation
   is granted it while the chunk's steps are still to run. Assert that no
   rollback transaction commits or emits an undo between a chunk's tip check and
   its last step (`RollbackExcluded`), and that `Leave` before `stepped` is
   refused (`TurnHeldThroughSteps`).
2. Leaving at submit (`MachineGrantDuringCommitBug`, `...StageBug`,
   `...WriteProgramBug`): the turn is free while the commit is in flight.
   Assert the turn is held from `Commit` start to return.
3. Undo without the turn (`MachineUndoOutsideTurnBug`): the peer preflight reads
   `dur` and emits undo for block b while the chunk that committed b has not
   enqueued its Apply. Assert each undo is emitted by the holder of the write
   turn (`UndoInsideTurn`).
4. An unacknowledged step (`MachineStepsUnackedBug`): the live-set apply is
   queued elsewhere and the events step runs first. Assert that every step has
   returned before the next starts, and the block is in the live set when its
   Apply event is enqueued (`SetsBeforeEvents`).
5. Early event (`MachineEventsBeforeCommitBug`), skipped step
   (`MachineStepSkippedBug`), re-entry (`MachineNoTurnParamBug`: a nested ledger
   half that calls `Enter` again waits for its own turn).
6. Grant discipline (`MachineGrantWhileHeldBug`, `MachineBargeBug`): two waiters
   and a release; assert the turn goes to the oldest ticket and never to a
   second holder.
7. The deadlock found while building the plan: an iterator rollback that holds
   a write ticket before it holds the boundary, with a reconciliation holding the
   boundary and waiting for the write turn. The Go `Enter` for the write level
   must be called only by a holder of the boundary (or by a path that needs only
   the write level), and the machine needs no test that both are requested
   together because the shell has no such call.
8. Kept defects, unchanged: `MachineStalePublishBug`, `MachinePeerTruncateBug`,
   `MachineReconcileUndoBug`, `MachineSameTipBug`, `MachinePublishUnderTurnBug`.

### Not reached, contradictions and gaps

- Reached since (see "The rollover, the seal and the multi-block chunk"): the
  rollover under the boundary, the seal and a multi-block chunk with the
  recorded step order. `SealPermanent` is not modelled (see there).
  `MachineDbFirst` is answered in `TruncateCallbacks.tla` (below), not in
  `LedgerWrite.tla`.
- Contradicts the design's table: `ApplyInCommitOrder` cannot detect the early
  leave (one apply goroutine; `MachineLeaveBeforeStepsOrder` passes), and
  `EventsAlternate` does not catch a reconciliation that skips the turn (its undo
  list is bounded by the unpublished in-memory tip). The named properties are
  `RollbackExcluded`, `TurnHeldThroughSteps` and `UndoInsideTurn`.
- Pins are machine state with `Fold = "pins"` only; the `"rw"` fold was dropped
  by decision, so the question whether `PinSafe` and `HdrAdmits` hold under `rw`
  is not answered here.


## Follow-up work on the machine plan (refuse pin, the extra generation, database callbacks)

Code `9963ede29`, the user's decision 11 (pin variant refuse). All runs
`-workers 7`, no heavy-run on this host.

### Pin variant refuse in `Plan = "machine"`

Before: header admission took the lock `pin` and the writers' `Begin` and
`Publish` waited for it to be free (`Free("pin")`); a request never failed.
Now (`HdrPin`, `HdrRefuse`, `WriterWaiting`, `RefuseKeepsOut`): a pin request
fails when a writer waits at a `Begin` or `Publish` step (`a_begin`,
`p_begin`, `q_begin`, `a_pub2`, `p_pub2`, `q_pub2`); the admission releases
intake and ends at `h_failed` (`HdrAdmits` is `<>(h_failed or done)`).
`DRIFT.md` D57 lists what the state test stands for: a writer at its step is
one the machine has queued or counted in (the model's step is atomic when no
pin is held), and a publish is admitted and stored in one step, so "a publish
in flight" is the same state. With one header admission the refusal is reached
only when a writer arrives at its step before the pin request
(`MachineHdrRefusedProbeBug` fails `HdrNeverRefused`: reachable, so refuse is
not vacuous). The schedule where the pin is taken first and the writer then
waits behind it is unchanged, and `PinSafe` and `LockOrder` hold there.

| Config | Expected | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `MachinePin` | pass | ok: the machine invariants, `PinSafe`, `InsertExcluded NoGrantWhileHeld FifoGrant RefuseKeepsOut` | 24,850,800 (was 19,551,646) | 143 (143) | 367 s |
| `MachineLive` | pass | ok: `JobsComplete CloseJoins HdrAdmits` (`FairSpec`, no symmetry, `MaxBlocks = 2`; `HdrAdmits` now also accepts `h_failed`) | 2,364,300 (was 1,973,830) | 111 (111) | 475 s |
| `MachinePinIgnoresWritersBug` | Bug | fails `RefuseKeepsOut` (the old behaviour, mutation `PinIgnoresWriters`) | 350 at the violation | 8 | 0 s |
| `MachineHdrRefusedProbeBug` | Bug (probe) | fails `HdrNeverRefused` | 400 at the violation | 8 | 0 s |
| `Machine` | pass | ok (unchanged: no pin) | 5,339,534 | 138 | 62 s |

`MachineReplay` (`Pin = TRUE`) passes with 7,865,436 distinct states (was
6,568,950), depth 133, 90 s. The 18 `Machine*Bug` configs that existed before
fail on the same properties as in the table above (re-run once after the spec
change; the new ones are in this section).

The 5.3M more `MachinePin` states are the refused branch: the admission ends
early while the other goroutines run on. `Machine`, which has no pin, has
exactly its earlier distinct states.

### The extra publication generation (the "+100 tuples")

The owner and machine plans project to equal sets (504 tuples, `MaxBlocks = 2`,
no submitter, no pin) over `chain`, `dur`, `cur`, the published tip,
`applyLog`, `evHist`, `setHas` and `lane`. Including the generation counter
(and the generation inside the published snapshot) the owner has 808 tuples and
the machine 968 here (W6b counted 100 more without the snapshot's own
generation; max generation 6 against 5).

Cause: the iterator rollback (`a_idle`, `ApplyHeal`, then `a_hq`, `a_hw`,
`a_heal`). The machine plan splits the decision from the grant. Apply sees
`cur # dur` (or `dur` off the chain), requests the boundary, and waits. A
reconciliation or a peer rollback holding the boundary repairs the tips first
(`RecovPub1`, `PeerPub1`). Apply is then granted both turns, finds nothing to
roll back, and still goes `a_heal`, `a_healU`, `a_heal1` (`Pub1` of `dur`):
one more generation for the same tip. Shortest trace to generation 6 (100
states): chunk publishes of blocks 1 and 2, reconciliation rolls back block 2
and publishes, apply (waiting since before the reconciliation) republishes
`<<1>>` with no undo (generation 4); the peer rollback truncates and publishes;
apply republishes `<<>>` again (generation 6). The owner plan tests and locks in
one step (`Free(rbm)` and `Free(tem)` guard the test), so it never heals a
repaired ledger.

Is it an artefact or a behaviour change? The code decides outside the
boundary: `processChainIteratorRollback` (`ledger/state.go` 5859-5990) compares
the chain tip with the point, then `withRollbackBoundary(rollback)`, and
`rollback` re-reads the durable tip and resolves the target but has no "nothing
to do" exit before `rollbackWithBlocksRetainingIntent`. The machine plan is
the faithful one; the owner (and current) plan is the model artefact (decide
and lock atomically), and the extra publication is not a change the machine
introduces. Whether the real rollback publishes when the ledger already stands
at the resolved target (the same-tip path, F-W3) was not traced in the Go code
(asserted from reading, not run). Evidence by TLC: the mutation `HealRecheck`
makes the machine re-read the tips under both turns and give them back
(`ApplyHealSkip`); with it the machine's 808 projected tuples (generation
included) equal the owner's exactly, and without the generation 504 each.

| Config | Expected | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `MachineStaleHealProbeBug` | Bug (probe) | fails `HealWasNeeded` | 774,295 at the violation | 46 | 6 s |
| `MachineHealRecheck` | pass | ok: the `Machine` invariants and properties | 4,658,896 | 136 | 54 s |

The projection is a script over TLC's `-dump`: owner `MaxBlocks = 2`,
`Submitters = {}`, `Pin = FALSE` against `Plan = "machine"` with the same
constants (owner 145,156 distinct states, machine 247,534, machine with
`HealRecheck` 226,158).

### The database's callbacks (`TruncateCallbacks.tla`): `MachineDbFirst`

The database's callbacks carry no state in `LedgerWrite.tla`, so any order
passes vacuously. `TruncateCallbacks.tla` is a separate, small module (the
effects touch none of `LedgerWrite`'s variables) with the state the real
effects touch, for a rollback truncation: the Leios pin set
(`RollbackLeiosPins`, `truncate.go` 269), the retained bound and its scan
(`retained_bound.go` 94-111, 62-92), an as-of UTxO read (`utxo.go` 1930), the
block-inventory gate (`txn.go` 227-243, 580-598), the live set and a one-slot
lane for `txEvents`. The ledger's steps are `sets`, `txEvents`. `Order = "any"`
registers the five AfterCommit callbacks in any order (sets before events);
`"dbfirst"` runs the database's three first, then the ledger's two (the
reshape: `Commit` returns, then the shell runs the steps).

| Config | Expected | Result | Distinct states | Depth |
| --- | --- | --- | --- | --- |
| `TruncateCbAny` | pass | `TypeOK PinsFollowChain RetainedSound ReadsFlagged` | 108,600 | 16 |
| `TruncateCbDbFirst` | pass | the same | 10,860 | 16 |
| `TruncateCbLive` | pass | `TxnFinishes` (weak fairness) | 108,600 | 16 |
| `TruncateCbDropLeiosBug` | Bug | fails `PinsFollowChain` | 62,253 at the violation | |
| `TruncateCbDropRetainedAfterBug` | Bug | fails `RetainedSound` (a scan read before the commit stores a removed block; only the AfterCommit mark clears it) | 82,870 at the violation | |
| `TruncateCbDropFinishMarkBug` | Bug | fails `ReadsFlagged` | 71,863 at the violation | |
| `TruncateCbEventSeesPinsProbeBug` | Bug (probe) | fails `EventSeesRolledBackPins`: in some registration orders the Undo event is enqueued while a pin above the chain is still held | 19,092 at the violation | |
| `TruncateCbDbFirstEventSeesPins` | pass | `EventSeesRolledBackPins` holds with the database's callbacks first | 10,860 | 16 |
| `TruncateCbGateAcrossPublishProbeBug`, `TruncateCbDbFirstGateProbeBug` | Bug (probes) | fail `GateNotHeldAcrossPublish` in both orders: `blockInventoryMu` is released OnFinish, after every AfterCommit callback, so the gate is held while `txEvents` waits for a full lane (the F-W5 shape) whichever order the callbacks take | 4,727 and 2,351 at the violation | |

Answer: running every database callback before the ledger's steps breaks no
property. The three database properties hold in every registration order and
in `dbfirst`, each with a mutation that breaks it (non-vacuous). Database-first
makes one thing stronger (the Undo event follows the pin rollback) and
shortens none (the inventory gate is still held across the ledger's publish).
Not modelled, so not claimed: a crash between the commit and the callbacks
(the pin walk reconciles it), consumers of the Undo event that read the pins or
the bound, the metadata/blob split, panics in callbacks, the orphan counter
(`blob_orphan.go`, no state anything reads).

### Follow-up work

Done in the next section: the rollover under the boundary, the seal and
`BatchMax = 2` with the recorded step order. The rollback spec's
`RollbackRunnerMachineRollover*` configs are the sibling check for the runner.

## The rollover, the seal and the multi-block chunk

Code `9963ede29`, the line numbers below are that commit's (`ad26505b0` differs
in `ledger/state.go` in comments only, one line earlier; the worktree has since
moved to `3706e478b`, which was not re-read). Three
features of `Plan = "machine"`, switched on in `Mut` (they are not mutations;
the module header says so): `Rollover`, `Seal`, `MultiBlock`. All runs
`-workers 12`, TLC 2.19, symmetry over `Workers` and `Submitters`, no other TLC
running, no heavy-run on this host.

### The rollover (`Rollover`)

`state.go` 8869-8896: `withRollbackBoundary` (takes `rollbackMutex`), then the
gate `opts.gated` (8870-8882: `primaryChainContainsPoint(boundaryPoint)`, else
`errStaleChainIterator`), `submitBlockApplyDBTxn(snapshotTip, boundaryPoint,
rolloverTxn)` (which takes the write turn, runs the tip check and commits a
boundary row), then `publishEpochRollover`, all inside the boundary. Modelled
as the apply goroutine's chunk with no block (`cand = <<>>`):

| Label | Action | Code |
| --- | --- | --- |
| `a_rq` (`ApplyStartRo`) | the rollover starts: copies the tip; once per run, when exactly one block is on the ledger (so the epoch boundary sits between block 1 and block 2) | `state.go` 8780-8866 (the pass after a boundary-crossing batch) |
| `a_rq` -> `a_rg` (`ApplyRoGrant`) | the boundary turn is granted in request order | `withRollbackBoundary`, 8870 |
| `a_rg` (`ApplyRoGate`) | `IsPrefix(snap, chain)`, else stale: leave the boundary, drop the batch | `opts.gated`, 8870-8882 |
| `a_begin` ... `a_pub2` | the chunk path with an empty block list: `Begin`, write turn, tip check, commit, the steps `finish`, `sets`, leave, publish | `submitBlockApplyDBTxn`, `publishEpochRollover` |
| `a_pub2` | the boundary is left with the last publish | end of the closure, 8896 |

The chunk's commit does not look at the chain (`ChunkValid` accepts an empty
block list on a durable base): the rollover's transaction checks the durable
tip, and the chain check is the gate's. `ro` (`none`, `live`, `done`) is a
variable that follows the apply goroutine's label (`RoTrack`, one conjunct of
`Next`), so no other action mentions it; the sealed flag is likewise read off
the closer's step.

| Property | Meaning | Mutation (config) | Go runtime check (R1-R5) |
| --- | --- | --- | --- |
| `RolloverExcludesRollback` | from admission to publication no rollback (peer or reconciliation) is inside its boundary section | `RolloverNoBoundary` (`MachineRolloverNoBoundaryBug`) | `check.Pre` in the boundary grant (the turn is free); `check.Held` on the boundary view in the rollover closure's transaction and in `publishEpochRollover` |
| `RolloverOnChain` | a committed rollover's base is a prefix of the primary chain | `RolloverUngated` (`MachineRolloverUngatedBug`); `RolloverNoBoundary` (`MachineRolloverNoBoundaryOnChainBug`) | `check.Pre` after the rollover's commit: the base point is on the chain (the gate's predicate, debug builds only: it reads the chain) |
| `BoundaryMatchesProgram` (extended) | the boundary is held at exactly the rollover's steps `a_rg` .. `a_pub2` | `RolloverNoBoundary` (`MachineRolloverNoBoundaryProgramBug`) | as `RolloverExcludesRollback` |

`MachineRolloverUngatedBug` is a surprise against my first guess. I expected the
write turn's tip check to make the gate redundant here (so the ungated variant
would pass, as a control). TLC found a trace: a chain-sync truncation reads the
tip before a chunk has published (the kept defect `MachinePeerTruncateBug`, F-W4),
so its ledger half does nothing; the chunk then commits and publishes block 1
(F-W1) on a chain that no longer holds it, which makes `current = durable =
snapshot`; the tip check passes and the ungated rollover commits its boundary on
a base that is not on the chain. With the gate it is stale. So the gate (8870) is
live code protecting against the two kept defects, and it must stay when they are
fixed only if the stale publish is still possible.

### The seal (`Seal`)

`markClosed` (`state.go` 4508-4512) is the first thing `Close` does (3500): it
takes `rollbackMutex`, stores `closed`, releases. The fork switch
(`fork_candidate.go` 98-130) runs `rollbackChainAndStateDeferredIf` with a
preflight that reads `closed` (104) inside the boundary and the write turn,
before any chain truncation, and installs the suffix afterwards.

Modelled: the closer's `c_idle` -> `c_bq` (`CloseSealReq`, ticket for the
boundary) -> `c_held` (`CloseSealGrant`, the flag is stored while the turn is
held; `Sealed` is true from here on) -> `c_sealed` (`CloseSealRel`), then the
existing `CloseShut`. The chain-sync rollback (`PeerKind = "peer"`) gets a step
`p_sealchk` (`PeerSealCheck`) right after the write turn: sealed means release
everything and end, with the chain untouched.

| Property | Meaning | Mutation (config) | Go runtime check (R1-R5) |
| --- | --- | --- | --- |
| `SealExcludesSwitch` | no fork switch is past its preflight (inside its rollback) while the ledger is sealed: it is refused whole or runs whole, and the seal never lands inside it | `SealNoBoundary` (`MachineSealNoBoundaryBug`: the flag is stored without the turn) | `check.Held(boundary)` in `markClosed`'s store; a debug `check.Pre(!closed)` at the first chain truncation of a fork switch (the preflight itself is the check) |
| `BoundaryMatchesProgram` (extended) | the closer holds the boundary exactly at `c_held` | none of its own (`SealNoBoundary` skips `c_held`) | as above |
| `WriteMatchesProgram` (extended) | the peer holds the write turn at `p_sealchk` too | none (a mutation would need a second variant of the peer) | `check.Held` on the turn view in the preflight |

The fork switch is refused in two places in Go, and the model has both. At the
request: `turns.Machine.Request` returns `ErrSealed` for a `Boundary` request of
kind `ForkSwitch` once sealed (`turns/machine.go` 176; `state.go` ~5444 maps it
to `errForkSwitchClosed`). In `PeerRefuseReq` a peer at `p_bq` that has not
queued and sees `Sealed` releases intake and ends; its act is the `Request` with
`"refused": "Sealed"`. In the preflight: a switch queued before the seal and
granted after reaches `p_sealchk` (`fork_candidate.go` ~110). `NoRequestAfterSeal`
(action property) checks the first; the mutation `SealNoRequestRefusal`
(`MachineSealNoRequestRefusalBug`) fails only it, because the preflight still
refuses the switch (D71).

The probe `MachineSealProbeBug` (`SealNeverRefuses`) shows the preflight refusal
path is reachable, so `SealExcludesSwitch` is not vacuous in `MachineSeal`.

What the model does not show, and what the dispatch's wording ("never split into
a rollback with no install") reaches for: the install is outside the boundary.
`installForkCandidate` (`fork_candidate.go` 122) runs after
`rollbackChainAndStateDeferredIf` returned, so the boundary is already free, and
it does not read `closed`. The seal therefore cannot refuse an install, and the
only way `Close` can split a switch is the teardown that follows `markClosed`
(cancelling `ls.lifecycleContext()`, which `blockfetch.Install` receives). I read
that from the code; the model does not have the install or the context. The
code's comment on `markClosed` ("a fork switch is never split by Close into a
rollback with no install") is true of the flag, not of the context. See "Not
reached".

`SealPermanent` (the design's list: sealed never goes back) is not a property
here: in this model sealed is a function of the closer's step, which never goes
back, so the property would hold by construction and have no mutation.

### Close in place of Seal (`Close`, Q24)

The feature `Close` models the proposed single `tip.Shell.Close(ctx)` against
the code at dingo `ecf30968c` (where `Seal` is still the code; see
`specs/ledgerstate-close` for the lifecycle with transitions, publications,
pins, the `closed` store and liveness). `MachineSeal` and its Bug configs stay
as the model of today's code.

Modelled: the closer's `c_idle` -> `c_held` is one input, `CloseInput`
(act `{"input": {"op": "Close", "by": "closer"}}`): it takes no turn; every
queued ticket but a write ticket of the boundary's holder is refused and its
process ends in the same step (its locks released); from here on (`Sealed`)
every top-level request (`TopReq`: the chunk's write, the iterator rollback's
and the rollover's boundary, the peer's and reconciliation's boundary) is
refused at the `Request` (`CloseOut`, act `Request` with `"refused":
"Closed"`). The input runs only on a settled machine (Go grants inside
`Leave`). `CloseDrained` (`c_held` -> `c_sealed`) waits until both turns are
free; then the facade's `closed` is stored (`Stored`), which the fork
switch's preflight reads. `CloseShut` and `CloseJoin` follow as before.

| Property | Meaning | Mutation (config) |
| --- | --- | --- |
| `NoWorkAfterClose` (action) | once the refusal has run, no process but the closer is granted the boundary, and the chunk is not granted the write turn (P10 rule 3.5) | `CloseKeepsQueue` (`MachineCloseKeepsQueueBug`); today's code fails it (`MachineSealNoWorkBug`) |
| `NoRequestAfterClose` (action) | no top-level request joins the queue after the refusal | `CloseNoRequestRefusal` (`MachineCloseNoRequestRefusalBug`) |
| `NoHandleAfterClose` | once the shell's shutdown call returned (`ShellDone`), no turn is held or queued | `CloseNoDrain` (`MachineCloseNoDrainBug`); today's code fails it (`MachineSealHandleBug`) |
| `SealExcludesSwitch` (on `Stored`) | no fork switch is inside its rollback once `closed` is stored | `CloseNoDrain` would break it too; not a separate config |
| `SealNeverRefuses` (now a pass, `MachineClosePreflight`) | the fork switch's preflight never refuses under Close: its `closed` read is dead | none (a probe turned pass) |

The probe `MachineCloseRefuseProbeBug` (`CloseNeverRefuses`) shows a request
is refused after Close in `MachineClose`. `NoRequestAfterSeal` is left out of
the Close configs: `NoRequestAfterClose` covers the fork switch's request.

`ConvergedTip` and `ConvergedEvents` changed (D86): when Close refuses the
apply goroutine's heal, the published tip and the subscriber's view are the
in-memory tip, not the durable one. The first `MachineClose` run without
that exemption failed `ConvergedTip` (283,813 states, depth 56): a chunk
published block 1 after reconciliation had rolled the durable ledger back to
empty (F-W1, kept), the heal that would repair it requested the boundary
after Close and was refused. The apply goroutine ends normally only with
`cur = dur` on the chain (`ApplyDone`), so `HealNeeded` at the end marks
exactly the refused heal.

#### Results (Close)

`-workers 12`, heap 6g, TLC 2.19. A Bug config's count is the states found
before the violation and varies a little between runs with 12 workers.

| Config | Expected | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `MachineClose` | pass | ok | 1,048,081 | 139 | 133s |
| `MachineClosePreflight` (`TypeOK SealNeverRefuses`) | pass | ok | 1,048,081 | 139 | 136s |
| `MachineCloseNoRequestRefusalBug` | Bug | fails `NoRequestAfterClose` | 207 | 7 | 1s |
| `MachineCloseKeepsQueueBug` | Bug | fails `NoWorkAfterClose` | 1,652 | 10 | 1s |
| `MachineCloseNoDrainBug` | Bug | fails `NoHandleAfterClose` | 613 | 9 | 1s |
| `MachineCloseRefuseProbeBug` | probe | fails `CloseNeverRefuses` | 129 | 7 | 1s |
| `MachineSealNoWorkBug` (today) | Bug | fails `NoWorkAfterClose` | 3,141 | 12 | 2s |
| `MachineSealHandleBug` (today) | Bug | fails `NoHandleAfterClose` | 2,004 | 11 | 1s |
| `MachineSealNoBoundaryBug`, `SealNoRequestRefusalBug`, `SealProbeBug` (rerun on this spec) | Bug | fail `SealExcludesSwitch`, `NoRequestAfterSeal`, `SealNeverRefuses` | 2,535; 909; 16,709 | 15; 9; 17 | 1-2s |

#### Corpus (Close)

The Seal traces (`LedgerWriteMachineSeal.sim000-011`, `SealNoBoundaryBug`,
`SealNoRequestRefusalBug`, `SealProbeBug`) were removed from `corpus/tip` and
`corpus/tip-replay`; the Close traces replace them. Generated with spec hash
`458c09b941fa...`:

```sh
scripts/model-traces.py simulate specs/ledgerstate-write/LedgerWriteMachineClose.cfg \
    --num 60 --depth 150 --seed 1 --workers 12 --out corpus/tip/ledgerstate-write
for c in NoRequestRefusalBug KeepsQueueBug NoDrainBug RefuseProbeBug; do
  scripts/model-traces.py counterexample \
      specs/ledgerstate-write/LedgerWriteMachineClose$c.cfg \
      --workers 12 --out corpus/tip/ledgerstate-write
done
rm -rf corpus/tip-replay/ledgerstate-*
scripts/model-traces.py project corpus/tip --out corpus/tip-replay
```

60 simulations, not 12: the closer's input is enabled from the first state,
so most runs close at once. At 12, one trace had Close with a turn held and
none had a queued ticket at Close or a commit; at 60, 16 traces close with
the boundary held, 6 with the write turn held, 3 with a queued ticket (one
refused fork switch, one rollback write ticket kept inside its boundary,
`sim021`, `sim032`), and 6 run a commit (`Committing`, `StepsStarted`,
`StepsDone`). Actions no Close trace covers: `Abandon` (the closer refuses
instead) and the `Seal` input (gone). The other corpus files are unchanged:
`MachineSeal`, `Machine` and `MachineLive` keep their state counts on this
spec, and the re-projection changes no other file.

### Close ordered: producers first (Q24b)

The user's rulings on the first pass (Go re-read at dingo
`ledgerstate-writer` `8c87b0061`): "Close means Close" -- after
`LedgerState.Close` returns the published tip is the durable tip -- and it
is reached by close order, not by narrowing `ConvergedTip`. The `Close`
feature now models that order; the first pass's order is the mutation
`TipFirst`.

| Closer step (pc) | Go (design) | Model |
| --- | --- | --- |
| `CloseStop` (`c_idle` -> `c_stop`) | compute the one deadline; refuse new rollbacks (unsubscribe the chain-sync handlers, stop reconcile and intent) | `Stopping`: `PeerStartM`, `RecovStartM` only end |
| `CloseRollbacks` (`c_stop` -> `c_apply`) | wait for the handlers and fork switches (`UnsubscribeAndWait`, `forkValidations.Wait`) | `peer`, `recov` at `done`; then `ApplyStopping` |
| `ApplyStop` (apply `a_idle` -> `done`) | the apply loop returns on its cancelled context, but only with the in-memory tip equal to the durable one: a stale publish (F-W1) is healed first | guard `cur = dur` (mutation `StopNoHeal` drops it) |
| `CloseProducers` (`c_apply` -> `c_tip`) | join the apply loop (`processBlocksWG`) | `apply` at `done` |
| `CloseInput` (`c_tip` -> `c_held`) | `tip.Shell.Close(ctx)`'s one input | finds nothing held or queued |
| `CloseDrained`, `CloseShut`, `CloseJoin` | wait idle, store `closed`, pool shutdown, join workers | as before |

`ConvergedTip` and `ConvergedEvents` lose the first pass's exemption (D86):
the published tip is the durable tip at the end of every run. The pool
refusal exemption (`closed = "refused"`) does not apply under the ordered
Close (the pool is shut only after the producers were joined), so the
property is unconditional there.

The order inside the producers matters. The first ordered run, with the apply
loop stopped together with the rollback sources, failed `ConvergedTip`
(312,150 states, depth 57): the peer rollback's truncation job and a chunk's
commit raced in the pool, the chunk published `<<1>>` and the apply loop
returned; the peer then published `<<>>` against a durable `<<1>>`, and no
heal was left to run. The rollback sources are joined first and the apply
loop, which heals after them, last (`MachineCloseApplyFirstBug` keeps that
run).

| Property | Meaning | Mutation (config) |
| --- | --- | --- |
| `ConvergedTip` (unnarrowed) | the published tip is the durable tip once everything has run | `TipFirst` (`MachineCloseTipFirstBug`: the heal refused, D86's run), `ApplyFirst` (`MachineCloseApplyFirstBug`), `StopNoHeal` (`MachineCloseStopNoHealBug`) |
| `CloseNeverRefuses` (now in `MachineClose`) | under the ordered Close no producer reaches the shell's refusal: it is a backstop | `TipFirst` (`MachineCloseRefuseProbeBug`) |

The first pass's Bug configs of the refusal (`KeepsQueueBug`, `NoDrainBug`,
`NoRequestRefusalBug`, `RefuseProbeBug`) now carry `TipFirst`: under the
ordered Close the refusal finds nothing, so their mutations show only in
the first pass's order. They no longer list `ConvergedTip`, which
`TipFirst` fails first.

#### Results (Close, Q24b)

`-workers 12`, heap 6g, TLC 2.19, one run at a time. Bug counts vary a
little between runs with 12 workers.

| Config | Expected | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `MachineClose` (all invariants, `ConvergedTip` unnarrowed, `CloseNeverRefuses`; `InsertExcluded NoGrantWhileHeld FifoGrant NoWorkAfterClose NoRequestAfterClose`) | pass | ok | 1,052,773 | 142 | 12s |
| `MachineClosePreflight` (`TypeOK SealNeverRefuses`) | pass | ok | 1,052,773 | 142 | 8s |
| `MachineCloseTipFirstBug` | Bug | fails `ConvergedTip` | 293,112 | 56 | 4s |
| `MachineCloseApplyFirstBug` | Bug | fails `ConvergedTip` | 326,899 | 58 | 3s |
| `MachineCloseStopNoHealBug` | Bug | fails `ConvergedTip` | 316,283 | 58 | 4s |
| `MachineCloseKeepsQueueBug` (`TipFirst`) | Bug | fails `NoWorkAfterClose` | 2,070 | 11 | 1s |
| `MachineCloseNoDrainBug` (`TipFirst`) | Bug | fails `NoHandleAfterClose` | 531 | 9 | 1s |
| `MachineCloseNoRequestRefusalBug` (`TipFirst`) | Bug | fails `NoRequestAfterClose` | 209 | 7 | 1s |
| `MachineCloseRefuseProbeBug` (`TipFirst`) | probe | fails `CloseNeverRefuses` | 137 | 7 | 1s |
| `MachineSeal`, `Machine` (rerun) | pass | ok | 3,143,772; 1,921,531 | 141; 136 | 42s; 28s |

Before and after on identical constants (`MachineSeal`'s): the first pass
(`fea9c67`) `MachineClose` 1,048,081 states, depth 139; this branch with
`TipFirst` and the same invariants less `ConvergedTip` (a scratch config,
not kept) 1,048,081, depth 139, so the first pass's behaviour is unchanged
under the mutation; the ordered `MachineClose` 1,052,773, depth 142 (+0.4%:
the three closer steps and the producers' stops, against the requests the
first pass refused and that no longer happen). `MachineSeal` and `Machine`
are unchanged.

#### Corpus (Close, Q24b)

The Close simulations and counterexamples were re-exported (the closer has
new shell steps `CloseStop`, `CloseRollbacks`, `CloseProducers` and the
apply loop `ApplyStop`; the projection's fields are unchanged and `sealed`
is still true from the `Close` input on):

```sh
scripts/model-traces.py simulate specs/ledgerstate-write/LedgerWriteMachineClose.cfg \
    --num 60 --depth 150 --seed 1 --workers 12 --out corpus/tip/ledgerstate-write
for c in KeepsQueueBug NoDrainBug NoRequestRefusalBug RefuseProbeBug \
         TipFirstBug ApplyFirstBug StopNoHealBug; do
  scripts/model-traces.py counterexample \
      specs/ledgerstate-write/LedgerWriteMachineClose$c.cfg \
      --workers 12 --out corpus/tip/ledgerstate-write
done
scripts/model-traces.py project corpus/tip --out corpus/tip-replay
```

Spec hash (module) `45769926b6d1...`. In the 60 simulations every trace
runs `CloseStop`, `CloseRollbacks`, `CloseProducers`, `Close`; 51 end the
apply loop by `ApplyStop` and 9 by `ApplyDone`; 5 heal. No simulation has a
refused `Request` or a queued ticket at `Close` (the ordered Close refuses
nothing); those inputs are covered only by the `TipFirst` counterexamples.
Actions no Close trace covers: `Abandon`, a refused `Request` outside the
counterexamples, `ApplyRefused`. The three new counterexamples fail
`ConvergedTip`, a property of the facade's order, not of the turn machine:
the Go replay is not expected to diverge on them (their turn states are
legal), so they belong in its `notShown` list. The other corpus files keep
their earlier spec hash; their configs' state counts are unchanged.

#### Does folding Seal into Close shrink the state space?

Measured on identical constants, base `model/ledgerstate` `9afb667` (a copy
of `specs/ledgerstate-write` at that commit) against this branch:

| Config | Base `9afb667` | Branch | Note |
| --- | --- | --- | --- |
| `MachineSeal` | 3,143,772 / depth 141 / 33s | 3,143,772 / 141 / 35s | unchanged: the `Close` feature adds no step to a Seal config |
| `Machine` | 1,921,531 / 136 / 20s | 1,921,531 / 136 / 21s | unchanged: no closer feature |
| `MachineLive` | 4,042,582 / 119 / 758s | 4,042,582 / 119 / 1,284s | unchanged (liveness, one worker; the time difference is machine load, not states) |
| `MachineClose` (`MachineSeal`'s constants, `Close` for `Seal`) | not in base | 1,048,081 / 139 / 133s | 3.0 times fewer states than `MachineSeal` |

Yes, by a factor of three on the same constants. Attribution: under Seal the
closer refuses only the fork switch, so after the seal every chunk, iterator
rollback, rollover and reconciliation still requests, queues and runs, and
each interleaves with the closer's later steps (`CloseShut`, `CloseJoin`) and
the pool's refusal. Under Close the input that replaces the seal also ends
every queued ticket and every later top-level request at its `Request`, so
after it only the turns already held run to their end. The drain step Close
adds (`CloseDrained`) is one step per run and does not offset this; the
depth moves from 141 to 139 (not attributed step by step). The `TipClose` spec shows the same direction (seal 80,873, close
22,856).

The base figures are a rerun of `9afb667` with this branch's runner
(`-workers 12`); the table in "Review fixes" records the same counts.

### The multi-block chunk (`MultiBlock`)

`cand` and the chunk job's `blk` are now block sequences; a one-block chunk is a
sequence of length one, so the other plans' state counts are unchanged
(identical, see the table). With `MultiBlock` a chunk takes `1..BatchMax`
blocks of the gathered batch. Its post-commit list is the recorded order
(`utxo_set.go` 490 and `delta.go` 341, 425; D7): `finish`, `markers`(b1), `sets`
(registered once, at the first staging call), `txEvents`(b1), `markers`(b2),
`txEvents`(b2). `Canon(k)` is now `CanonN(k, n)`; `StepEffect` takes the block
list and the n-th `txEvents` step enqueues block n's Apply event.

The flat order (every marker, then `sets`, then every event, `FlatOrder`) is
**not observably different** in this model. `MachineBatchFlatOrder` holds every
invariant except `PostOrder` (which is the recorded order itself): events,
live-set-before-events, lane order, tips and convergence. The marker delete is
blob-only (`chainsync.go` 1085) and nothing modelled reads it, so where it sits
between `sets` and the events changes nothing the subscriber, the live set or a
reader can see. That is why there is no `MachineFlatOrderBug`:
`MachineBatchPostOrderBug` is the flat order checked against the recorded one
(fails `PostOrder`), which documents that the recorded order is a rule of the
list, not an observable. If a marker's deletion ever gets an effect (a reader of
header markers), this changes. The observable ordering the list does protect,
`sets` before every event, is caught by `MachineBatchEventsSwappedBug`.

| Property | Mutation (config) | Go runtime check |
| --- | --- | --- |
| `PostOrder` (multi-block) | `FlatOrder` (`MachineBatchPostOrderBug`) | `check.Post` after each step: the step equals the recorded list's entry |
| `SetsBeforeEvents` (multi-block) | `PostOrderSwapped` (`MachineBatchEventsSwappedBug`) | `check.Pre` in the events step: the block is in the live set |
| `StepsComplete` (multi-block) | `StepSkipped` (`MachineBatchStepSkippedBug`) | `check.Post` in `Leave`: cursor equals the list's length for the chunk |

The probe `MachineBatchProbeBug` (`BatchNeverTwoBlocks`) shows a two-block chunk
reaches its steps.

### Results

`-workers 12`; a `Bug` config's states are those found before the violation
(parallel BFS, so they differ between runs). Pass configs check the
invariants listed in the config (the machine list plus
`RolloverExcludesRollback RolloverOnChain SealExcludesSwitch`) and the action
properties `InsertExcluded NoGrantWhileHeld FifoGrant`.

| Config | Expected | Result | States | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `MachineRollover` | pass | ok | 9,632,224 | 157 | 93s |
| `MachineSeal` (no submitter) | pass | ok | 3,874,436 | 138 | 38s |
| `MachineBatch` | pass | ok | 7,525,050 | 138 | 91s |
| `MachineBatchFlatOrder` (no `PostOrder`) | pass | ok | 7,602,788 | 138 | 132s |
| `MachineRolloverNoBoundaryBug` | Bug | fails `RolloverExcludesRollback` | 5,062 | 29 | 1s |
| `MachineRolloverNoBoundaryOnChainBug` | Bug | fails `RolloverOnChain` | 48,205 | 49 | 2s |
| `MachineRolloverNoBoundaryProgramBug` | Bug | fails `BoundaryMatchesProgram` | 4,055 | 27 | 2s |
| `MachineRolloverUngatedBug` | Bug | fails `RolloverOnChain` | 1,088,466 | 49 | 14s |
| `MachineRolloverProbeBug` | probe | fails `RolloverNeverPublishes` | 106,184 | 41 | 2s |
| `MachineSealNoBoundaryBug` | Bug | fails `SealExcludesSwitch` | 1,618 | 16 | 1s |
| `MachineSealProbeBug` | probe | fails `SealNeverRefuses` | 7,997 | 17 | 1s |
| `MachineSealNoRequestRefusalBug` | Bug | fails `NoRequestAfterSeal` | 713 | 7 | 1s |
| `MachineBatchPostOrderBug` | Bug | fails `PostOrder` | 2,773 | 21 | 0s |
| `MachineBatchEventsSwappedBug` | Bug | fails `SetsBeforeEvents` | 2,587 | 21 | 1s |
| `MachineBatchStepSkippedBug` | Bug | fails `StepsComplete` | 2,572 | 20 | 1s |
| `MachineBatchProbeBug` | probe | fails `BatchNeverTwoBlocks` | 3,494 | 18 | 0s |

The pass rows were measured before the last edits to the module (comments and
`FairSpec`; `Next` did not change); the Bug and probe rows were run again on the
final file with the same verdicts. `MachineSeal` first ran with the background submitter (23,138,662 states, over
the 20 million budget); the submitter is orthogonal to the seal, so the config
leaves it out. Two mistakes found while building: a deadlock in the first
`MachineSeal` (the sealing steps listed `owner` in their frame while taking the
turn), and the expectation about `RolloverUngated` above.

**The existing configs after the change.** The 63 existing `LedgerWrite*Bug`
configs fail on the same property as before (compared with a copy of the spec at
`dbb1d18`; their state counts differ run to run). The pass configs'
distinct states:

| Config | Distinct states, `dbb1d18` | Distinct states, after | Verdict |
| --- | --- | --- | --- |
| `Machine` | 5,339,534 | 5,339,534 | ok |
| `MachineAppliedOnly` | 38,378 | 38,378 | ok |
| `MachineLeaveBeforeStepsOrder` | 598 | 598 | ok |
| `MachineHealRecheck` | 4,658,896 | 4,658,896 | ok |
| `MachineRecovIns` (retired) | 5,018,498 | 5,018,498 | ok |
| `MachineReplay` | 7,865,436 | 7,865,436 | ok |
| `MachineLive` (`FairSpec`; `JobsComplete CloseJoins HdrAdmits`) | 2,364,300, depth 111 | 2,364,300, depth 111 | ok |
| `MachinePin` | 24,850,800 | not finished | killed at 16.4 million states after 13 minutes (see below) |
| `Current`, `CurrentPeer`, `Fixed`, `Owner`, `Target`, `TargetReaders` | 1,705,428; 3,481,416; 962,774; 3,481,416; 4,710,822; 4,013,912 (the main table) | 1,705,428; 3,481,416; 962,774; 3,481,416; 4,710,822; 4,013,912 | ok |

The counts of `MachineReplay` and `MachinePin` in "Results of the machine plan"
(6,568,950 and 19,551,646) predate the refuse follow-up commit; the `dbb1d18`
column was measured here with a copy of the spec before the edit. `MachinePin`
was not completed after the change: the host was under memory pressure from
other processes (TLC at 7 percent CPU, 160,000 distinct states a minute against
the first run's 24.8 million in 211 s), and I stopped it; its verdict is not
established after this change. The eight heaviest older configs
(`CurrentPin`, `CurrentReplay`, `CurrentReplayLive`, `CurrentLive`, `OwnerPin`,
`OwnerReplay`, `OwnerLive`, `TargetLive`) were not re-run either.

**Liveness.** `FairSpec` now conjoins each fair action with `RoTrack` (the
rollover's state is set only there; without it `MachineLive` threw "identifier
ro is not defined" when TLC evaluated a fairness action). No liveness config
exists for the new features: `Rollover` and `Seal` with the `MachineLive`
constants were started and stopped after more than 15 minutes (the Seal run at
1.5 million distinct states and rising), and the variants without a submitter
fail liveness already on `dbb1d18` (checked with a copy of the spec and
`MachineLive` with `Submitters = {}`: temporal properties violated, a
stuttering state with the apply goroutine at `a_wait`). That pre-existing
failure is not explained here.

### Not reached in this change

- The install of a fork switch and the teardown that follows `markClosed`:
  see the seal. `specs/ledgerstate-net` models it (D63, DC45: `Client.Close`
  refuses a switch's `Install`, leaving the chain at the ancestor), so the
  seal's claim in the comment holds for the flag and fails for the install.
- One rollover per run, at one height; a rollback below the boundary followed by
  a second rollover is not explored. The rollover's block is not consumed, so the
  boundary-crossing block's own chunk follows it unchanged.
- The rollover's real transaction (the epoch-boundary state, rewards, the era
  transition): only its commit and publish are steps. `beginRewardPrecomputeBoundary`
  and `beginTxValidationTransition` (8884-8890) take locks and flags that are not
  modelled.
- The multi-block chunk's blocks are contiguous and all-or-nothing; a chunk that
  the pool splits by transaction size is one chunk here.

## Refinement

Observable variables: `chain`, `dur` (durable ledger), `tsnap` (published
tip), `evHist` (lane history), `applyLog`, `setHas` (live set).

`Plan = "owner"` against `Mode = "current"`: the lock programs are the same
and the writer's contract (named list, re-entry, fence after the mutex) adds
no step that changes an observable variable. TLC shows it by state count: the
owner configs have exactly the distinct states of their current twins
(`Owner`/`CurrentPeer` 3,481,416; `OwnerReplay`/`CurrentReplay` 5,514,900;
`OwnerPin`/`CurrentPin` 13,884,012; `OwnerLive`/`CurrentReplayLive`
1,546,210), and every current defect fails the same way in the owner plan.

`Plan = "single"` differs from the current code only by (a) writer-mutex
acquisitions and releases the current code does not make (`s_lockW`,
`p_lockW2`, the release in `SubResult`/`PeerResult`), which change no
observable variable, and (b) background jobs on a pool worker rather than
their own goroutine, which changes none either (a background job writes no
modelled state). Added lock acquisitions can only remove interleavings, so
its observable behaviours are a subset of the current code's. That argument
is by inspection of the spec; TLC checks its consequences: every observable
invariant the current configs pass, the single-writer configs pass with the
same constants, and every current defect the refactor must keep (F-W1,
F-W2, F-W3, F-W5) fails the same way. The one current behaviour `single`
removes is F-W4's interleaving: putting the peer rollback's truncation
through the writer serializes it against chunks. That is a narrowing, not a
new behaviour, but it is not strictly "no behaviour change"; the user's P6
decision keeps that truncation outside the writer, which is `owner`.


## The shell's wake protocol (`Wake`)

Question: does the reshaped `tip.Shell` (`ledger/internal/tip/shell.go` at
`e6f96e352`: `StartTurn` 164, `apply` 301, `eval` 314, `broadcast` 341, `swap`
346, `pending` 356) lose the wake-up of a parked turn request? Before, the
swap ran in the hold that granted and each waiter had its own channel. Now
`apply` only steps the machine, `eval` broadcasts after the unlock in a hold
of its own, and a parked caller rechecks and takes the current channel in one
hold. The leaf spec (`../ledgerstate-leaf/README.md`, "The shell's wake
protocol") models the writer parked behind pins and the settle channel; this
section is the turn waits.

`Wake` is read from `Mut`, not a constant: `Broadcast` in `Mut` is
`"broadcast"` (plan `machine` only), otherwise `"hold"`, and every earlier
config is `"hold"`, unchanged. In `"hold"` a grant and the waiter that learns
of it are one action (`TakeT`). In `"broadcast"`:

| Piece | Model |
| --- | --- |
| the grant | `TakeT`, unchanged: the apply hold, no channel work. `WkTrack` (conjoined with every action through `Track`) sees which process gained `rbm` or `tem` and puts it in `wk.gr`, owing one swap (`wk.cb`) |
| the swap | `BSwapC`: a step of its own; every process asleep on the channel wakes |
| the waiter | `WRecheck`: one step that, for a process with a ticket, takes the current channel; `WObs`: the call returns, possible only when the process is not asleep on an open channel. A process in `wk.gr` keeps its step, post-commit count and staged change until `WObs` (it has not yet returned from `StartTurn`) |

| Property | Meaning |
| --- | --- |
| `NoLostWake` | a granted process is not asleep on an open channel (or about to take one) unless a swap is still owed |
| `TurnWaitersReturn` | liveness: a granted process eventually returns from its wait; a lost wake leaves it in `wk.gr` forever |

Distinct states, depth, time (`-workers 12`; the hold twins use the same
constants, taken again because the broadcast configs are smaller than the
usual ones):

| Config | Expected | Checks | Broadcast | Hold, same constants |
| --- | --- | --- | --- | --- |
| `LedgerWriteMachineBroadcast` | pass | the invariants and properties of `Machine` plus `NoLostWake`, `MaxBlocks = 2` (3 is past 20M states) | 10,749,014 / 136 / 368 s | 890,294 / 116 / 18 s |
| `LedgerWriteMachineBroadcastLive` | pass | `JobsComplete CloseJoins HdrAdmits TurnWaitersReturn`, one block, no pin, no applied-state rollback (the full `MachineLive` constants passed 118k states in 7 minutes with the queue growing, and were stopped) | 57,823 / 75 / 111 s | 9,626 / 65 / 2 s |
| `LedgerWriteMachineWakeTakeLateBug` | fail | `NoLostWake`: recheck in one hold, take the channel in a later one | 895 / 10 / 1 s (stops at the first violation) | n/a |
| `LedgerWriteMachineWakeBeforeGrantBug` | fail | `NoLostWake`: the swap runs before the grant | 910 / 11 / 2 s | n/a |
| `LedgerWriteMachineWakeDroppedBug` | fail | `NoLostWake`: a grant emits no broadcast | 377 / 9 / 1 s | n/a |
| `LedgerWriteMachineWakeDroppedLiveBug` | fail | `TurnWaitersReturn` (deadlock check off; the property names the stranded waiter) | 1,868 / - / 4 s | n/a |

Only `Machine` and its liveness twin were run with `Broadcast`; the other
machine configs (`MachinePin`, `Replay`, `Rollover`, `Seal`, `Batch`, ...)
vary what happens inside a turn, not how a waiter learns of its grant, and
were not duplicated (the state budget would be 10x each). The shell's
settle channel (`Settled`) is not in this spec.

Finding: the reshaped protocol loses no wake for a turn waiter. `WakeTakeLate`,
`WakeBeforeGrant` and `WakeDropped` each strand a granted process. Go check:
none can be asserted at run time; the regression test parks a `StartTurn`
behind a held turn, ends the holder, and requires the waiter to return, with
the holder's `eval` delayed until after the waiter has rechecked.

## The write turn's parent rule (`ParentRule`)

Question: after the Go change in `ledger/internal/tip/internal/turns/machine.go`
(Dingo `e37b0eb31`), does the rule "a rollback's write request names the
boundary ticket held now" keep every rollback path able to run, and does it
keep every rollback's write turn inside its boundary? Before, `Request` of the
write level for a rollback kind was refused (`ErrNoBoundary`) unless the held
boundary was of the same kind. Recovery holds a `RecoveryRewind` boundary and
rolls the applied state back through `rollbackAppliedStateWithUndo`, whose write
kind is `AppliedRollback`, so the old rule refused it. Now `RequestWithin(parent,
kind)` accepts a rollback write only when `parent` is the boundary ticket held
(identity, not kind), a rollback write with no parent is refused, and `Leave`
of a boundary returns `ErrWriteInside` while a write naming it is held or
queued. The model follows the code (drift entry D69).

How the model carries it (`ParentRule` in `Mut`, machine plan only):

| Piece | Model |
| --- | --- |
| a ticket's identity | the goroutine: it holds at most one boundary at a time, so "the ticket named is the held one" is `boundary = p` (`ParentOK`) |
| a kind | a function of the goroutine, used only by the old rule: `BKind(p)` (boundary), `WKind(p)` (write; `AppliedRollback` for `recov`) |
| the refusal | a request or leave that is refused changes no state, so it is a step that is not enabled: `WriteAdmitted(p)` is a conjunct of `TurnReq` and `TakeT` for the three rollback write requests (`RbWrite`: `a_hw`, `p_lockW`, `q_lock`) |
| the new invariant | `WriteInsideBoundary`: a rollback's write turn, held or waiting (`WriteInside`), implies its goroutine holds the boundary |
| nested recovery | `recov` (boundary `RecoveryRewind`, write `AppliedRollback`) is the path the old rule refused |

Mutations (each in `Mut` beside `ParentRule`):

| Mutation | What the code would do | Config | Fails |
| --- | --- | --- | --- |
| `KindMatch` | the rule before: the held boundary has the write's kind | `ParentKindMatchBug` | `RecovNotRefused` (the recovery stalls at `q_lock` holding the boundary) |
| `KindMatch` | same | `ParentKindMatchLiveBug` | `RecovEnds` (deadlock check off: the stalled recovery is the deadlock) |
| `KindMatch` | same | `ParentKindMatchDeadlockOnlyBug` | deadlock |
| `NoBoundary` | the peer rewind never took its boundary; the rule refuses its write | `ParentNoBoundaryDeadlockOnlyBug` | deadlock (the refusal) |
| `StaleParent` (with `NoBoundary`) | the check asks only whether some boundary is held; a rollback whose own boundary is not the held one gets its write inside another's | `ParentStaleParentBug` | `WriteInsideBoundary` (deadlock check off: a peer that finds no boundary held is refused and stalls, `PeerEnds` names it) |
| `LeaveWithChild` | `Leave` of the boundary does not refuse while a write names it (`EarlyLeave` step) | `ParentLeaveWithChildBug` | `WriteInsideBoundary` |

`RecovNotRefused` is a probe, not a rule: it fails only when a recovery is
stuck at its write request because the check refused it, which shows the pass
configs do not pass vacuously. The pass configs are the existing ones with
`ParentRule` added and `WriteInsideBoundary` in the invariant list:
`Parent` (= `Machine`), `ParentReplay` (= `Replay`), `ParentRollover`,
`ParentSeal`, and `ParentLive` (= `Live`, plus `RecovEnds`). Each has exactly the
distinct states of its twin: the rule only removes behaviours the programs
never take (a rollback requests its write turn inside its own boundary), so
nothing is added or lost. Counts are in "Results" below.

What the Go test must reproduce (the model's finding, for `turns`): (1)
recovery's `AppliedRollback` write inside a `RecoveryRewind` boundary is
accepted when named by that boundary's ticket; (2) a write naming a ticket that
no longer holds the boundary, while another boundary is held, is refused; (3)
`Leave` of a boundary with a write naming it held or queued is refused.

### Results

Constants as the twin configs. Workers: 12. Counts of a Bug config are where TLC
stopped (a multi-worker run stops at a different state each time; the property
is what is fixed).

| Config | Expected | Actual | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `Parent` (invariants of `Machine` plus `WriteInsideBoundary`; `InsertExcluded NoGrantWhileHeld FifoGrant`) | pass | ok | 5,339,534 (`Machine`: same) | 138 | 57 s |
| `ParentReplay` (same set, `PeerKind = replay`, pin, intent) | pass | ok | 7,865,436 (`Replay`: same) | 133 | 88 s |
| `ParentRollover` (plus `RolloverExcludesRollback RolloverOnChain`) | pass | ok | 9,632,224 (`Rollover`: same) | 157 | 109 s |
| `ParentSeal` (plus `RolloverExcludesRollback RolloverOnChain SealExcludesSwitch`) | pass | ok | 3,880,172 (`Seal`: same) | 138 | 40 s |
| `ParentLive` (`FairSpec`: `JobsComplete CloseJoins HdrAdmits RecovEnds`) | pass | ok | 2,364,300 (`Live`: same) | 111 | 479 s |
| `ParentKindMatchBug` | fails | `RecovNotRefused` | 684 | 30 | 1 s |
| `ParentKindMatchLiveBug` | fails | `RecovEnds` (temporal) | 2,480 | n/a | 1 s |
| `ParentKindMatchDeadlockOnlyBug` | fails | deadlock | 4,304 | 71 | 2 s |
| `ParentNoBoundaryDeadlockOnlyBug` | fails | deadlock | 398 | 12 | 1 s |
| `ParentNoBoundaryLiveBug` | fails | `PeerEnds` (temporal) | 14,345 | n/a | 1 s |
| `ParentStaleParentBug` | fails | `WriteInsideBoundary` | 6,252 | 22 | 2 s |
| `ParentLeaveWithChildBug` | fails | `WriteInsideBoundary` | 1,004 | 13 | 1 s |

The rule changes no existing config. Every one of the 91 earlier `Bug` configs
in this directory fails on the same property it failed on before (compared by
the violated property and TLC's exit code); the earlier pass configs pass, and
`Machine`, `Rollover`, `Seal`, `Replay` and `Live` have exactly the distinct
states of their `Parent` twins (the first three re-run with this spec: 5,339,534,
9,632,224, 3,880,172; `Replay` 7,865,436; `Live` 2,364,300).

Trace corpus: `corpus/tip/ledgerstate-write` was re-exported after the spec
changed (new spec hash): 20 simulations per pass config (`--num 20 --depth 60
--seed 1`), one counterexample per `Bug` config, as for the last export, with
`--workers 12`. New: simulations of `Parent`, `ParentReplay`, `ParentRollover`
and `ParentSeal`; counterexamples of `ParentKindMatchBug`,
`ParentKindMatchDeadlockOnlyBug`, `ParentStaleParentBug`,
`ParentNoBoundaryDeadlockOnlyBug` and `ParentLeaveWithChildBug` (no trace for a
liveness config). `KindOf` still names a `recov` write `Reconcile`, and a
`Request` carries no parent: a trace replay builds the parent from the
boundary the same goroutine was granted. `EarlyLeave` is a shell step of
`ParentLeaveWithChildBug`'s trace only; no pass trace contains it. Counterexamples
of other `Bug` configs differ from the last export only where TLC's
multi-worker search stopped at another state.


## Not modelled

The epoch rollover as its own path (it is a chunk-like writer job of the
apply goroutine without the tip check), Leios closures, deferred header
markers' own semantics (only their position in the step list), the live
set's own store and its failure latch, Badger write conflicts and
`ErrConflict`, the pool's queue-full error and panic recovery, a callback
registered during the `AfterCommit` drain, the rollback intent outbox and
crash recovery, the fence's transition-open state and validation sessions,
the rollback generation, the windowed recovery loop, the not-rewound
`rollbackAppliedStateWithUndo` branch of replay recovery (its shape is
`Recov*`), wait and hold metrics,
`PublishBlocking` block events, the tip event and several subscribers.
Whether `ledger.tx` subscribers tolerate a duplicate Undo (F-W3) or wait on
ledger locks (F-W5) was not traced.

## Rows for the root documents

Applied to `DRIFT.md` (D56-D59, then D64 and D65), `COVERAGE.md` and
`CONCURRENCY.md` (DC42, DC43, then DC46 and DC47). The ids D55 and DC41 that the
first machine commit proposed were taken by the leaf fold, so these continue
after them. D64 and DC46 are the rollback README's pending rows (that README
proposed no id; the branch's `ledgerstate-net` rows took D60-D63 and DC44-DC45
first); D65 and DC47 are this change's.

## Trace export: the `act` variable

Every action sets `act` (`TurnAct`, `Sh` in `LedgerWrite.tla`; the group
definitions `Apply`, `Peer`, `Recov`, `Core` carry the assignments). In the
machine plan the turn inputs of the Go coordinator (`Request`, `Leave`,
`Abandon`, `Committing`, `StepsStarted`, `StepsDone`, `Seal`) are read off what
a step did to `owner`, `waitq` and `stage`; a grant is `{"shell": "Granted"}`,
the post-commit steps before the last are `{"perform": "PostCommitStep"}`. The
other plans, and every other step, are `{"shell": action, "by": goroutine}` or
`{"env": ...}`. The spec has no pins, transition count or publication counter,
so `Pin`, `Unpin`, `Begin`, `Finish`, `Publish` and `PublishDone` come from the
`ledgerstate-leaf` traces, and this spec's `gen` is not comparable to the
coordinator's (drift entry D67). `TruncateCallbacks.tla` sets `act` too.
Each config carries `VIEW vw`, which drops `act` from the fingerprint, so the
distinct states are unchanged; a submitter, worker or reader is named in `act` by `ToString`, not as a model value, which would make `VIEW` with `SYMMETRY` merge fewer states.
With `Broadcast` in `Mut` the shell's wake steps are shell steps: `SwapChanged`
(by `"shell"`), `Pending`, `TakeChannel` and `GrantObserved` (by the process).
`wk` stays in the `VIEW`, and every Broadcast config carries `VIEW vw`; no
corpus trace is exported for a Broadcast config.


## Review fixes T1-T13 (branch `model/ledgerstate-review`)

The tip-model review (T1-T13) changed the machine plan; base is now dingo
`ledgerstate-writer` `e3846ec09` (header of `LedgerWrite.tla` has the line map).
The tables above are as of `9c9d678` and stay as history; counts below replace
them for the machine plan. Every difference from Go is in `DRIFT.md` D78-D82.

| Finding | What changed | Evidence |
| --- | --- | --- |
| T1 grant guards and Abandon | `GrantReady` reads no chain or ledger state; peer and reconciliation decide after the grant (`PeerPick`, `RecovPick`); `PeerAbandon`, `RecovAbandon` only under `AbandonLate`; the apply heal write no longer waits for gather | `AbandonLateBug` fails `AbandonOnlyWhileQueued`; `GrantedEmptyProbeBug` fails `NeverGrantedEmpty` |
| T3 peer order, T4 recovery order | peer: kind/turn, gather, drain, intent settle (Intent write turn), ins, write turn, truncation, then fence, begin and submit; reconciliation: boundary, tip compare, gather, ins, write turn, then fence, begin, submit. `p_begin` and `q_begin` follow the fence | `RecovGatherUnderWriteBug` fails `LockOrder` |
| T10 closer reads pcs | `CloseShut` runs any time after the seal in the machine plan; `closed` is `open`, `shut` or `refused`; a submit after shutdown is refused (`ApplyRefused`, `PeerRefused`, `RecovRefused`); `Converged*` exempt after a refusal | `SubmitIgnoresCloseBug` deadlocks |
| T9 Intent users | process `intent` (`IntentUser`): boundary then write turn of kind Intent; the peer settles a prior intent as an Intent write turn | `Intent` passes `IntentHoldsBoundary`; `IntentNoBoundaryBug` fails it |
| T5 kinds | reconciliation boundary and write are both `Reconcile`; the `RecoveryRewind`/`AppliedRollback` pair is mutation `RecovApplied`, used by the `KindMatch` Bug configs | `ParentKindMatch*Bug` fail as before |
| T7 pins and publish | mapping and "awaiting R9" in `COVERAGE.md` and D76; nothing deleted | no config: a `head` config is a gap |
| T6 | `scripts/run-model.sh` checks that a `*Bug.cfg` violates the property on its `\* EXPECT:` line (`Deadlock` for a deadlock; a liveness config names its single `PROPERTY`) | swapping the INVARIANT line of a Bug config reports WRONG |
| T2, T11, T12 | `ParentRule` is in every machine config (the four named counterexamples carry a parent); `model-traces.py project` keeps `stage`; the corpus is regenerated, see `corpus/tip-replay/README.md` | corpus section |
| T13 | headers of `LedgerWrite.tla` and `LedgerLeaf.tla` re-pinned to `e3846ec09` with line maps | |

### Retired configs

`LedgerWriteMachineRecovIns` (reconciliation taking `blockInsertMutex` is now
the only behaviour) and the `LedgerWriteMachineParent`, `...ParentLive`,
`...ParentSeal`, `...ParentReplay`, `...ParentRollover` pass twins (`ParentRule`
is in `Machine`, `Live`, `Seal`, `Replay`, `Rollover`, so the twins are the same
configs). The Bug twins `ParentKindMatch*Bug`, `ParentNoBoundary*Bug`,
`ParentStaleParentBug`, `ParentLeaveWithChildBug` stay: the mutations have no
other config.

### Reductions

Step 9 of the brief. `Submitters = {}` is sound for a config that checks no
property about the submitter (`InsertExcluded`, `LockOrder` and `PinSafe` are
checked by `LedgerWriteMachineSubmitter` and `LedgerWriteMachinePinFast`, which keep
`s1`); `Workers = {w1}` is sound because the second worker only repeats the
first's steps on a different job (a symmetry the `VIEW` and `SYMMETRY` already
exploit in the other configs; the Broadcast configs keep two workers). Counts
(distinct states) before the change at `9c9d678`, after the spec change with
the reductions, and the reduction alone (old spec, same constants, measured
for `Machine` only):

| Config | Before | After | Note |
| --- | --- | --- | --- |
| `Machine` | 5,339,534 | 1,921,531 | old spec with the reduction: 467,932; the new steps (grant before pick, gather and ins as steps, the intent pc) multiply the reduced space 4.1 times |
| `MachineBatch` | 7,525,050 | 2,787,227 | |
| `MachineBatchFlatOrder` | 7,602,788 | 2,813,297 | |
| `MachineHealRecheck` | 4,658,896 | 1,699,393 | |
| `MachineAppliedOnly` | 38,378 | 73,112 | one worker only; the new steps dominate |
| `MachineLeaveBeforeStepsOrder` | 598 | 1,478 | |
| `MachineLive` | 2,364,300 | 4,042,582 | one worker, `ParentRule` already in; the liveness run took 681 s |
| `MachinePin` | 24,850,800 (not finished) | 9,385,239 | now finishes |
| `MachinePinFast` | n/a | 8,523,568 | keeps the submitter |
| `MachinePinFused` | n/a | 7,837,457 | |
| `MachinePinOnly` | n/a | 9,492 | |
| `MachineReplay` | 7,865,436 | 3,260,250 | |
| `MachineRollover` | 9,632,224 | 3,474,125 | |
| `MachineSeal` | 3,874,436 | 3,143,772 | |
| `MachineSubmitter` (new) | n/a | 11,505,416 | one submitter, one worker |
| `MachineIntent` (new) | n/a | 10,832,976 | `IntentUser`, no submitter |
| `MachineBroadcast` | 10,749,014 | 11,260,956 | no submitter; with one it passed 21 million states and was stopped |

Counts of the unchanged plans match the earlier tables: `Current` 1,705,428,
`CurrentLive` 824,426, `CurrentPeer` 3,481,416. The remaining `Current*`,
`Owner*`, `Target*`, `Fixed` and `TruncateCb*` configs were not re-run after the
change: their code paths are gated by `Machine` (the extra `intent` pc is `done`
from the start and `CloseShut` keeps its `WritersDone` guard), and the three
that were run are unchanged to the state. See the end of this section for the
list of configs not run.

### Bug configs after the change

Every `*Bug.cfg` below was run once at 12 workers; "Property" is what the
config's `\* EXPECT:` line names and what TLC reported. Counts are where TLC
stopped.

| Config | Property | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `CurrentConcurrentWritersBug` | SingleWriter | 480 | 19 | 0s |
| `CurrentFetchNotInsBug` | PinSafe | 245 | 9 | 0s |
| `CurrentFetchNotInsDeadlockOnlyBug` | Deadlock | 1,101 | 13 | 1s |
| `CurrentInsertNoLockBug` | InsertExcluded | 418 | 12 | 1s |
| `CurrentPeerTruncateBug` | RollbackExcluded | 2,375 | 21 | 1s |
| `CurrentPinTakesInsBug` | PinSafe | 268 | 9 | 1s |
| `CurrentPinTakesInsDeadlockOnlyBug` | Deadlock | 966 | 12 | 0s |
| `CurrentPublishUnderLockBug` | NoLockAcrossBlockingPublish | 3,472 | 24 | 1s |
| `CurrentReconcileUndoBug` | ConvergedEvents | 9,536 | 47 | 1s |
| `CurrentSameTipBug` | EventsAlternate | 12,141 | 33 | 2s |
| `CurrentStalePublishBug` | PublishedIsDurable | 1,638 | 32 | 1s |
| `MachineAbandonLateBug` | AbandonOnlyWhileQueued | 106,080 | 37 | 2s |
| `MachineBargeBug` | FifoGrant | 882 | 10 | 1s |
| `MachineBatchEventsSwappedBug` | SetsBeforeEvents | 7,856 | 20 | 1s |
| `MachineBatchPostOrderBug` | PostOrder | 8,226 | 20 | 1s |
| `MachineBatchProbeBug` | BatchNeverTwoBlocks | 16,046 | 17 | 2s |
| `MachineBatchStepSkippedBug` | StepsComplete | 8,779 | 20 | 1s |
| `MachineEventsBeforeCommitBug` | EventsAfterCommit | 248 | 14 | 1s |
| `MachineGrantDuringCommitBug` | RollbackExcluded | 3,234 | 23 | 1s |
| `MachineGrantDuringCommitStageBug` | NoGrantDuringCommit | 741 | 12 | 0s |
| `MachineGrantWhileHeldBug` | NoGrantWhileHeld | 14,257 | 17 | 1s |
| `MachineGrantedEmptyProbeBug` | NeverGrantedEmpty | 282 | 8 | 1s |
| `MachineHdrRefusedProbeBug` | HdrNeverRefused | 910 | 9 | 1s |
| `MachineIntentNoBoundaryBug` | IntentHoldsBoundary | 675 | 9 | 1s |
| `MachineLeaveBeforeStepsBug` | RollbackExcluded | 4,158 | 26 | 1s |
| `MachineLeaveBeforeStepsTurnBug` | TurnHeldThroughSteps | 366 | 18 | 1s |
| `MachineNoBoundaryBug` | BoundaryMatchesProgram | 89 | 8 | 1s |
| `MachineNoTurnParamBug` | NoSelfWait | 8,275 | 32 | 1s |
| `MachineParentKindMatchBug` | RecovNotRefused | 5,185 | 28 | 2s |
| `MachineParentKindMatchDeadlockOnlyBug` | Deadlock | 10,410 | 38 | 3s |
| `MachineParentKindMatchLiveBug` | RecovEnds | 15,215 | n/a | 4s |
| `MachineParentLeaveWithChildBug` | WriteInsideBoundary | 3,836 | 13 | 1s |
| `MachineParentNoBoundaryDeadlockOnlyBug` | Deadlock | 2,224 | 15 | 1s |
| `MachineParentNoBoundaryLiveBug` | PeerEnds | 58,903 | n/a | 4s |
| `MachineParentStaleParentBug` | WriteInsideBoundary | 6,040 | 13 | 1s |
| `MachinePeerTruncateBug` | RollbackExcluded | 13,213 | 26 | 2s |
| `MachinePinFusedHdrRefusedProbeBug` | HdrNeverRefused | 902 | 8 | 1s |
| `MachinePinFusedPinIgnoresWritersBug` | RefuseKeepsOut | 934 | 8 | 0s |
| `MachinePinIgnoresWritersBug` | RefuseKeepsOut | 768 | 8 | 0s |
| `MachinePinOnlyHdrRefusedProbeBug` | HdrNeverRefused | 346 | 9 | 1s |
| `MachinePinOnlyIgnoresWritersBug` | RefuseKeepsOut | 354 | 9 | 1s |
| `MachinePublishUnderTurnBug` | NoLockAcrossBlockingPublish | 19,297 | 29 | 1s |
| `MachineReconcileUndoBug` | ConvergedEvents | 63,222 | 55 | 1s |
| `MachineRecovGatherUnderWriteBug` | LockOrder | 49,529 | 27 | 3s |
| `MachineRolloverNoBoundaryBug` | RolloverExcludesRollback | 18,733 | 29 | 1s |
| `MachineRolloverNoBoundaryOnChainBug` | RolloverOnChain | 177,057 | 47 | 3s |
| `MachineRolloverNoBoundaryProgramBug` | BoundaryMatchesProgram | 13,085 | 26 | 2s |
| `MachineRolloverProbeBug` | RolloverNeverPublishes | 381,724 | 41 | 5s |
| `MachineRolloverUngatedBug` | RolloverOnChain | 4,354,097 | 49 | 66s |
| `MachineSameTipBug` | EventsAlternate | 85,117 | 41 | 7s |
| `MachineSealNoBoundaryBug` | SealExcludesSwitch | 2,368 | 14 | 2s |
| `MachineSealNoRequestRefusalBug` | NoRequestAfterSeal | 491 | 7 | 3s |
| `MachineSealProbeBug` | SealNeverRefuses | 12,724 | 15 | 2s |
| `MachineStaleHealProbeBug` | HealWasNeeded | 3,971,123 | 49 | 92s |
| `MachineStalePublishBug` | PublishedIsDurable | 13,624 | 37 | 2s |
| `MachineStepSkippedBug` | StepsComplete | 480 | 21 | 2s |
| `MachineStepsUnackedBug` | SetsBeforeEvents | 524 | 22 | 1s |
| `MachineSubmitIgnoresCloseBug` | Deadlock | 15,693 | 18 | 3s |
| `MachineUndoOutsideTurnBug` | UndoInsideTurn | 8,542 | 22 | 2s |
| `MachineWakeBeforeGrantBug` | NoLostWake | 1,594 | 9 | 2s |
| `MachineWakeDroppedBug` | NoLostWake | 503 | 8 | 1s |
| `MachineWakeDroppedLiveBug` | TurnWaitersReturn | 30,278 | n/a | 66s |
| `MachineWakeTakeLateBug` | NoLostWake | 1,922 | 9 | 2s |
| `MachineWriteProgramBug` | WriteMatchesProgram | 790 | 13 | 1s |
| `OwnerEventsBeforeCommitBug` | EventsAfterCommit | 89 | 17 | 1s |
| `OwnerFenceOutsideWriterBug` | LockOrder | 67 | 7 | 1s |
| `OwnerFenceOutsideWriterDeadlockOnlyBug` | Deadlock | 7,056 | 30 | 1s |
| `OwnerInsInsideWriterBug` | LockOrder | 214 | 10 | 1s |
| `OwnerInsertUnderWriterBug` | LockOrder | 2 | 2 | 0s |
| `OwnerInsertUnderWriterDeadlockOnlyBug` | Deadlock | 399 | 15 | 1s |
| `OwnerMarkersLastBug` | PostOrder | 82 | 16 | 1s |
| `OwnerNoReentryBug` | NoSelfWait | 637 | 26 | 0s |
| `OwnerNoReentryDeadlockOnlyBug` | Deadlock | 1,409 | 33 | 1s |
| `OwnerPeerTruncateBug` | RollbackExcluded | 2,384 | 22 | 1s |
| `OwnerPostAfterReleaseBug` | ApplyInCommitOrder | 817 | 32 | 1s |
| `OwnerPostOrderBug` | PostOrder | 89 | 17 | 1s |
| `OwnerPublishUnderLockBug` | NoLockAcrossBlockingPublish | 3,536 | 24 | 1s |
| `OwnerReconcileUndoBug` | ConvergedEvents | 9,170 | 47 | 1s |
| `OwnerReentryUnlocksBug` | ReentryKeepsLock | 3,154 | 34 | 1s |
| `OwnerSameTipBug` | EventsAlternate | 12,053 | 33 | 1s |
| `OwnerStalePublishBug` | PublishedIsDurable | 1,818 | 31 | 1s |
| `OwnerStepSkippedBug` | StepsComplete | 89 | 17 | 1s |
| `TargetBypassBug` | SingleWriter | 469 | 19 | 1s |
| `TargetEventsBeforeCommitBug` | PostAfterCommit | 68 | 14 | 0s |
| `TargetFenceDeadlockBug` | LockOrder | 59 | 7 | 1s |
| `TargetFenceDeadlockOnlyBug` | Deadlock | 7,423 | 30 | 1s |
| `TargetInsInsideWriterBug` | LockOrder | 231 | 10 | 1s |
| `TargetMarkersLastBug` | PostOrder | 82 | 16 | 1s |
| `TargetNoReentryBug` | NoSelfWait | 609 | 28 | 1s |
| `TargetPostAfterReleaseBug` | ApplyInCommitOrder | 15,597 | 30 | 1s |
| `TargetPostOrderBug` | SetsBeforeEvents | 89 | 17 | 1s |
| `TargetPublishBeforeCommitBug` | ChunkPublishCommitted | 47 | 11 | 1s |
| `TargetPublishUnderLockBug` | NoLockAcrossBlockingPublish | 3,024 | 25 | 1s |
| `TargetReconcileUndoBug` | ConvergedEvents | 9,247 | 47 | 1s |
| `TargetReentryUnlocksBug` | ReentryKeepsLock | 2,892 | 34 | 1s |
| `TargetSameTipBug` | EventsAlternate | 8,053 | 35 | 2s |
| `TargetStalePublishBug` | PublishedIsDurable | 1,820 | 32 | 1s |
| `TargetStepSkippedBug` | StepsComplete | 89 | 17 | 1s |
| `TruncateCbDbFirstGateProbeBug` | GateNotHeldAcrossPublish | 2,200 | 7 | 0s |
| `TruncateCbDropFinishMarkBug` | ReadsFlagged | 72,205 | 12 | 1s |
| `TruncateCbDropLeiosBug` | PinsFollowChain | 62,622 | 11 | 1s |
| `TruncateCbDropRetainedAfterBug` | RetainedSound | 83,653 | 13 | 2s |
| `TruncateCbEventSeesPinsProbeBug` | EventSeesRolledBackPins | 19,148 | 6 | 0s |
| `TruncateCbGateAcrossPublishProbeBug` | GateNotHeldAcrossPublish | 5,021 | 5 | 1s |
