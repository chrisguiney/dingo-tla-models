# Ledger write path (LedgerState refactor)

How Dingo's ledger reaches its database: block-apply chunks, the two
rollback paths and background jobs; the order of each transaction's
post-commit steps and events; and what tip readers see. One spec checks the
code as it is (`Mode = "current"`) and the refactor plan's single writer
(`Mode = "target"`), so the tip-reader phase and the writer phase can be
checked against it.

Dingo source: base `9c3aae104` (worktree `ledgerstate-baseline`). Plan:
`~/Write path.md` ("After"), `~/Code rules.md` ("Locks", "Goroutines").
No reference implementation rule covers Dingo's own write serialization;
the properties are UNSOURCED against cardano-node and stated from the plan
and the code's own comments. The Agda spec has no rule for it either.

## The code, traced

### Goroutines and locks on the write path

| Goroutine | What it does on the write path | Locks held, in order |
| --- | --- | --- |
| chunk apply (`processBlocksFromSource`, `state.go` 8458) | per chunk: copy the tip, `submitBlockApplyDBTxn` (729-767): under `transactionEventMutex` check `currentTip` and that the last block exists, then `submitDBTxnOperation` (376-394) and wait for the worker; after it returns, `ls.Lock`, `currentTip = pendingTip`, `publishSnapshotsLocked`, unlock, `publishTipEvent` (10057-10123) | `transactionEventMutex` → (worker wait); then `ls` RWMutex → `txValidationCommitMutex` (in `publishSnapshotsLocked`) |
| epoch rollover (same goroutine, 8706-8930) | `SubmitAsyncDBTxn` with no mutex unless an unticked Leios closure is pending (then `submitBlockApplyDBTxn`); publish under `ls.Lock` (8929) | none, or as a chunk |
| `DatabaseWorkerPool` workers (175-360; 5 workers, queue 50) | run the operation: open the transaction, re-check the durable tip (`GetTip`), run the body, `Txn.Commit` | none of the ledger's |
| peer-driven rollback (`rollbackChainAndStateDeferredDepthIf`, 5585-5703; called with `chainsyncMutex` held) | `blockPipelineGatherMutex` (write) for the rest of the call; drain the decode pipeline; `chainsyncBlockfetchMutex` → `transactionEventMutex`: chain truncation whose preflight emits the undo events of the committed blocks above the point; release both; then `rollbackWithBlocks` → `rollbackWithBlocksAndIntentOptions` (4692): read `currentTip`, return if it is the point (4715-4733), take `rewardPrecomputeWriteMu` to bump the job fences (4848-4871), `SubmitAsyncDBTxn` the truncation (4942), `ls.Lock`, `currentTip`, publish (5161-5259) | `chainsyncMutex` → `blockPipelineGatherMutex` → `chainsyncBlockfetchMutex` → `transactionEventMutex`; afterwards `chainsyncMutex` → gather → `rewardPrecomputeWriteMu`; → (worker wait); → `ls` |
| applied-state rollback (`rollbackAppliedStateWithUndo`, `block_event.go` 993; `processChainIteratorRollback` 5840; reconciliation 12706, 12842) | `transactionEventMutex` held across: read `currentTip`, build the undo list (`reconciliationUndoBlocks`, `block_event.go` 882, bounded by that tip's slot; the iterator rollback reads the durable tip instead), rewind the chain (reconciliation), fence bump, truncation transaction, undo events (after the commit, 4957), publish | (gather →) `transactionEventMutex` → `rewardPrecomputeWriteMu`; → (worker wait); → `ls` |
| reward precompute (`reward_precompute_schedule.go` 356-358), ratification (`ratification_deferred.go` 199-206) | `rewardPrecomputeWriteMu`, then `ledgerDB().Begin(ctx, true)` on its own goroutine: not the pool, not the mutex | `rewardPrecomputeWriteMu` → (own write transaction) |
| reward credit compaction (`reward_credit_compaction.go` 161) | `Begin(ctx, true)` on its own goroutine | none |
| other direct writers | `chainsync.go` 10606, `fork_candidate.go` 472, `governance_boundary_rebuild.go` 220, `hardfork_rule.go` 73, `heal_*_gap_nonce.go`, `reward_stake_input_deferred.go` 62/98, `snapshot/rotation.go` 87/1230, `state.go` 12042, `mid_epoch_era.go` 200 (pool) | various |
| deferred header markers | blob-only transactions of their own (`database/deferred_header_marker.go` 43-136); the delete after a chunk runs inside its `AfterCommit`, so under `transactionEventMutex` | none, or `transactionEventMutex` |

### `Txn.Commit` (`database/txn.go` 1231-1391)

`writeRetreatingTip`; blob commit; `BlobStore.Sync` and the metadata
commit only when the transaction holds a metadata store; the advancing
staged tip and the revert mark (metadata only); `committed = true`; then,
after unlocking, `dispatchOnFinish` and `dispatchAfterCommit` on the
committing goroutine, before `Commit` returns. Since `82f0aff46` a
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
| 1 | `ledger/chainsync.go` 1085 | delete the deferred header marker (a blob transaction of its own) | chunk, registered during the block step |
| 2 | `ledger/leios_apply.go` 610 | publish an unticked endorser closure's UTxO events, record it | chunk with an endorser block awaiting its certifier |
| 3 | `ledger/leios_apply.go` 623 | publish a certified closure's transaction events | chunk with a certified endorser block |
| 4 | `ledger/leios_apply.go` 2258 | publish the pending closure when its certifier commits | chunk or rollover |
| 5 | `ledger/utxo_set.go` 490 | apply the staged live-set batch (`applyUtxoSet`; under `utxoSetApplyMu`) | every transaction that stages: registered at the first staging call (`state.go` 9945 nonces, `delta.go` 341, `block_event.go` 1058) |
| 6 | `ledger/delta.go` 425 | publish the block's transaction events: `ledger.tx` then `ledger.utxo` for each, on ordered lanes | chunk, once per block, block order |
| 7 | `ledger/block_event.go` 1066 | publish a UTxO event (genesis `chainsync.go` 8583; AVVM removal `epoch_engine.go` 186) | genesis, rollover |
| 8 | `ledger/ratification_deferred.go` 101 | start the deferred ratification job | rollover |
| 9 | `ledger/ratification_deferred.go` 258 | settle the job | ratification write, rollover |
| 10 | `ledger/ratification_deferred.go` 405 | drop and settle a job a rollback outran | rollback truncation |
| 11 | `ledger/epochengine/reward_calculation.go` 1291 | queue reward credit compaction | rollover |
| 12 | `ledger/snapshot/manager.go` 827 | snapshot capture metrics | rollover |
| 13-16 | `database/blob_orphan.go` 71, `retained_bound.go` 103, `rollback_intent.go` 437, `truncate.go` 269 | orphan metrics, retained-bound update, intent release, truncate follow-up | chain and rollback transactions |

Order in a chunk transaction: (1) per deferred block, then (2)/(3) where an
endorser block applies, then (5) once (its first staging call precedes every
event registration: the nonce stage at 9945, or the first delta's
`stageUtxoSet` at `delta.go` 341, which also precedes (2)/(3)), then (6) per
block. So the live set is applied before any of the chunk's events are
enqueued, and each transaction's `ledger.utxo` event follows its `ledger.tx`
event. All run on the worker inside `Commit`, while the chunk goroutine
holds `transactionEventMutex`.

### Snapshots and readers

`publishSnapshotsLocked` (`state.go` 2737-2770; 16 production call sites)
runs under `ls.Lock`, takes `txValidationCommitMutex`, stores the consensus
pointer, then the tip pointer, with one generation, and wakes the
publication waiters. `loadStateSnapshots` (2890-2902) and its siblings (118
call sites) load both pointers and retry until the generations match.
`ls.RLock` is still taken at 74 production sites, `ls.Lock` at 38.

## The model

`LedgerWrite.tla`. Goroutines are processes; locks are explicit owners;
the pool is a FIFO queue and worker processes; the `ledger.tx` lane is a
bounded FIFO with a blocking enqueue (the `event-bus` model's ordered
contract) and one subscriber. A tip is the sequence of block ids it ends;
a block's slot is its height. Blocks arrive on the chain from a separate
process; a rollback truncates the chain and new blocks get fresh ids.

| Constant | Meaning |
| --- | --- |
| `Mode` | `"current"` (9c3aae104) or `"target"` (the plan) |
| `Mut` | mutations of the target, each for a `*Bug.cfg` |
| `PeerRollback`, `AppliedRollback` | which rollback paths may run (once each) |
| `Submitters`, `Workers`, `Readers` | background writers, pool workers, tip readers |
| `ReaderMode` | `"rlock"` (embedded RWMutex) or `"atomic"` (snapshots) |
| `MaxBlocks`, `MaxJobs`, `BatchMax`, `LaneCap` | blocks in all, jobs per submitter, gather size, lane capacity |

Target differences: every background job takes the writer mutex and runs
on the pool with its fence lock taken inside the job; the peer rollback's
truncation is a writer job; readers use the atomic snapshot. Post-commit
steps are the job's list (`Steps`); `tip.Store.Publish` is `Pub1`/`Pub2`
with its post-condition checked as `PublishMonotone`.

Abstracted: one block per chunk; the epoch rollover, Leios closures,
deferred header markers and the live set's own store; Badger write
conflicts; a full pool queue. The chain iterator's own rollback
(`processChainIteratorRollback`) is the apply goroutine's heal step: under
the mutex, roll the durable ledger back to its common ancestor with the
chain, undo what it removed (read from the durable record), publish.

### Properties

| Property | Meaning |
| --- | --- |
| `SingleWriter` | at most one write transaction is open |
| `ApplyRecovExclusive` | chunk and applied-state rollback transactions never overlap |
| `RollbackExcluded` | no rollback commits a truncation, rewinds the chain or emits an undo between a chunk's passed tip check and the end of its post-commit steps |
| `PostOrder`, `PostAfterCommit`, `SetsBeforeEvents` | post-commit steps run in the fixed order, only after the commit; the live set holds a block before its Apply event |
| `EventsAlternate` | per block the lane alternates Apply, Undo, starting with Apply |
| `ApplyInCommitOrder` | Apply events are enqueued in chunk commit order |
| `ChunkPublishCommitted` | a chunk publishes only a committed block |
| `PublishedIsDurable` | every publish names the durable tip at that moment |
| `PublishMonotone` | the published block number falls only through a rollback |
| `FieldMatchesSnapshot` | with `ls` free, `currentTip` is the published tip and both snapshots share a generation: an RLock read equals an atomic read |
| `ReadersSeePublished` | a reader returns only a fully published tip |
| `LockOrder` | a goroutine waiting for a lock (or a pool worker, ranked just inside the writer) holds only earlier locks: intake 10, gather 15, fetch 20, writer 30, worker 35, `ls` 50, fence 60 |
| `NoLockAcrossBlockingPublish` | nobody blocks on a full lane while it, or the submitter waiting on its job, holds a lock |
| `ConvergedTip`, `ConvergedEvents` | once all has run, the published tip is the durable tip; the subscriber's view equals the durable ledger |
| deadlock check | on; `Terminated` stutters once everything but the readers has ended |
| `JobsComplete`, `CloseJoins` | liveness: every submitted job completes; Close joins every worker |

## Results

TLC, `-workers auto`, symmetry over `Submitters` and `Workers` in the safety
configs. Every config's constants are in its file.

| Config | Shape | Result |
| --- | --- | --- |
| `LedgerWriteCurrent.cfg` | current; reconciliation rollback, 2 background writers, RLock reader | passes core + `EventsAlternate`, `RollbackExcluded`, `ReadersSeePublished` (1,337,976 distinct states) |
| `LedgerWriteCurrentPeer.cfg` | current; both rollbacks, 1 background writer | passes core (2,606,040) |
| `LedgerWriteTarget.cfg` | target; both rollbacks | passes core + `SingleWriter`, `RollbackExcluded` (2,867,802) |
| `LedgerWriteTargetReaders.cfg` | target; reconciliation, atomic reader | passes core + `SingleWriter`, `RollbackExcluded`, `EventsAlternate`, `ReadersSeePublished` (2,661,492) |
| `LedgerWriteFixed.cfg` | not the refactor: target with publication inside the writer and the peer's tip read under it | passes every property, `PublishedIsDurable`, `EventsAlternate`, `ConvergedEvents` included (479,528) |
| `LedgerWriteCurrentLive.cfg`, `LedgerWriteTargetLive.cfg` | both rollbacks, 2 blocks, `FairSpec` | `JobsComplete`, `CloseJoins` pass (627,830; 741,344) |
| `LedgerWriteCurrentStalePublishBug.cfg` | current | **fails** `PublishedIsDurable` (1,687): F-W1 |
| `LedgerWriteCurrentReconcileUndoBug.cfg` | current | **fails** `ConvergedEvents` (7,857): F-W2 |
| `LedgerWriteCurrentSameTipBug.cfg` | current | **fails** `EventsAlternate` (10,274): F-W3 |
| `LedgerWriteCurrentPeerTruncateBug.cfg` | current | **fails** `RollbackExcluded` (1,890): F-W4 |
| `LedgerWriteCurrentPublishUnderLockBug.cfg` | current | **fails** `NoLockAcrossBlockingPublish` (2,197): F-W5 |
| `LedgerWriteCurrentConcurrentWritersBug.cfg` | current, probe | **fails** `SingleWriter` (1,089): ledger writers are not serialized today |
| `LedgerWriteTargetStalePublishBug.cfg`, `TargetReconcileUndoBug`, `TargetSameTipBug` | target | **fail** as their current twins (1,725; 9,316; 6,798): the refactor preserves F-W1..F-W3 |
| `LedgerWriteTargetPublishUnderLockBug.cfg` | target | **fails** `NoLockAcrossBlockingPublish` (2,053): the plan keeps F-W5 by design |
| `LedgerWriteTargetPublishBeforeCommitBug.cfg` | mutation | **fails** `ChunkPublishCommitted` (40) |
| `LedgerWriteTargetPostOrderBug.cfg` | mutation: events before the set apply | **fails** `SetsBeforeEvents` (68) |
| `LedgerWriteTargetEventsBeforeCommitBug.cfg` | mutation: post-commit steps before the commit | **fails** `PostAfterCommit` (61) |
| `LedgerWriteTargetPostAfterReleaseBug.cfg` | mutation: the writer returns at the commit, post-commit steps run unlocked | **fails** `ApplyInCommitOrder` (9,809): the next chunk's Apply overtakes this one's |
| `LedgerWriteTargetBypassBug.cfg` | mutation: a background job opens its own transaction | **fails** `SingleWriter` (730) |
| `LedgerWriteTargetFenceDeadlockBug.cfg` | mutation: `rewardPrecomputeWriteMu` taken before the writer | **fails** `LockOrder` (137) |
| `LedgerWriteTargetFenceDeadlockOnlyBug.cfg` | the same, no invariant | **deadlocks** (5,713): the job holds the fence lock and waits for the writer; reconciliation holds the writer and waits for the fence lock |

Core = `ApplyRecovExclusive PostOrder PostAfterCommit SetsBeforeEvents
ApplyInCommitOrder ChunkPublishCommitted PublishMonotone
FieldMatchesSnapshot LockOrder ConvergedTip`, plus the deadlock check.

What the results say for the phases:

- P2 (tip reader): `FieldMatchesSnapshot` holds in every config, so an
  `RLock` read of `currentTip` (with `ls` free, which `RLock` waits for)
  returns exactly what `loadStateSnapshots` returns; switching readers to the
  snapshot changes no value they can see. It removes readers from `ls`, so
  publishers no longer wait for them; nothing in the model relies on that
  wait.
- P6 (writer): the target passes every core property the current code
  passes, adds `SingleWriter` and `RollbackExcluded`, and keeps F-W1..F-W3
  and F-W5 unchanged. Two conditions: background jobs take their fence lock
  (`rewardPrecomputeWriteMu`) inside the writer job, never before it
  (`FenceDeadlock` configs); and the writer must run a job for a caller that
  already holds its mutex (the reconciliation and iterator rollbacks hold it
  across their truncation; today `withTransactionEventMutexHeld` marks the
  context).


## Three-way table

| Behaviour | Code (9c3aae104) | Model | Plan target | Note |
| --- | --- | --- | --- | --- |
| Who serializes ledger writes | `transactionEventMutex` for chunks, the applied-state rollbacks and the peer's chain truncation; nothing for the rollover, background jobs or the peer's ledger truncation; the database admits concurrent write transactions (no metadata store, shared `commitBarrier`) | `owner["tem"]`; `open`; `CurrentConcurrentWritersBug` | the writer mutex, taken by every write job | plan says SQLite's single write connection serializes the rest: not true for the ledger since `82f0aff46` |
| Chunk transaction | tip check under the mutex, worker runs body + commit + AfterCommit, mutex released when the result returns (`state.go` 729-767) | `ApplyCheck` .. `ApplyResult`, `WorkCommit`, `WorkPost` | `writer.Write(chunk job)` | same |
| Commit | `writeRetreatingTip`, blob (Badger) commit; `Sync` and metadata commit only with a metadata store (`txn.go` 1231-1391) | one step, `WorkCommit` | unchanged | plan lists blob commit, Sync, metadata commit: the last two do not run for the ledger |
| Post-commit order | AfterCommit registration order: markers, Leios closures, live set, per-block events (`ledger.tx` then `ledger.utxo`) | `Steps`/`Canon`, `PostOrder`, `SetsBeforeEvents` | explicit ordered list on the job | plan's order (events, set apply, UTxO events, ...) is not the code's: the set apply registers first and UTxO events ride inside each event callback |
| Publication | `ls.Lock`, `currentTip`, `publishSnapshotsLocked` (consensus, then tip pointer) after the writer returns; 16 sites | `Pub1`/`Pub2`, `PublishMonotone` | `tip.Store.Publish`, sole publisher, block number monotone except rollback | the post-condition holds in every config, but publication outside the writer allows a stale publish (F-W1) |
| Readers | 74 `ls.RLock` sites; 118 snapshot loads with generation retry | `ReadStart`/`ReadEnd`, `FieldMatchesSnapshot` | atomic snapshot only | equivalent (P2) |
| Peer rollback | gather lock; fetch + mutex around chain truncation and undo; then ledger read/truncate/publish without the mutex | `Peer*` | rollback runner via the writer | target narrows F-W4 (truncation under the writer) and keeps F-W3 |
| Applied-state / reconciliation rollback | mutex across read, undo list from `currentTip`, truncation, undo, publish | `Recov*` | via the writer, re-entrant | keeps F-W2 |
| Background writers | own goroutine, `Begin(ctx, true)`, `rewardPrecomputeWriteMu` held across (reward precompute, ratification) | `Sub*` (current: `s_open`) | writer jobs on the pool | moving direct writers onto the pool adds a goroutine hop the plan says the writer avoids; the fence lock must move inside the job |
| Lock order | `chainsyncMutex` → `blockPipelineGatherMutex` → `chainsyncBlockfetchMutex` → `transactionEventMutex` → `rewardPrecomputeWriteMu`; `ls` → `txValidationCommitMutex` | `Rank`, `LockOrder` | intake → fetch → writer → sets → tip store → leaves | the plan's order has no place for the apply loop's gather lock, which sits between intake and fetch |
| Events under a lock | ordered enqueues under the mutex (F-W5) | `NoLockAcrossBlockingPublish` | same; rule 4 says no lock across a publish | the plan's rule contradicts its own design: the mutex across the enqueue is what keeps Undo after Apply |
| Waiting for the writer with a lock held | the peer rollback holds `chainsyncMutex` and the gather lock across its truncation's worker wait; chunks hold the mutex across theirs | `Wants = "db"` ranked inside the writer | rule 4: no lock across a wait for the writer | allowed in the model when the held locks are outside the writer in the order; the literal rule would forbid the writer's own design |


## Refinement

Observable variables: `chain`, `dur` (durable ledger), `tsnap` (published
tip), `evHist` (lane history), `applyLog`, `setHas` (live set). The target
differs from the current code only by (a) writer-mutex acquisitions and
releases that the current code does not make (`s_lockW`, `p_lockW2`, the
release in `SubResult`/`PeerResult`), which change no observable variable,
and (b) background jobs running on a pool worker rather than their own
goroutine, which changes no observable variable either (a background job
writes no modelled state). Every other target step is the current step with
the same effect. So each target step is a current step or a stutter on the
observables, under the identity map; added lock acquisitions can only
remove interleavings, so the target's observable behaviours are a subset of
the current code's. That argument is by inspection of the spec; TLC checks
its consequences: every observable invariant the current configs pass, the
target configs pass with the same constants (`CurrentPeer` vs `Target`,
`Current` vs `TargetReaders`, which share the rollback path but not every constant), and every current defect the refactor must
keep (F-W1, F-W2, F-W3, F-W5) fails the same way in the target. The one
current behaviour the target removes is F-W4's interleaving: putting the
peer rollback's truncation through the writer serializes it against chunks.
That is a narrowing, not a new behaviour, but it is not strictly "no
behaviour change"; P6 should record it or keep that truncation outside the
writer mutex.


## Not modelled

The epoch rollover as its own path (it is a chunk-like writer job of the
apply goroutine without the tip check), Leios closures, deferred header
markers, the live set's own store and its failure latch, Badger write
conflicts and `ErrConflict`, the pool's queue-full error, the rollback
intent outbox and crash recovery, `txValidationCommitMutex` sessions,
`PublishBlocking` block events, the tip event and several subscribers.
Whether `ledger.tx` subscribers tolerate a duplicate Undo (F-W3) or wait on
ledger locks (F-W5) was not traced.
