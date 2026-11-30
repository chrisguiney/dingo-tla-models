# Block-apply loop (LedgerState refactor, phase 9)

The goroutines, chunking, lock sequence, restart and shutdown of Dingo's
block-apply loop as it runs today (`Mode = "current"`) and as the plan's
`apply.Loop` would run it (`Mode = "target"`). `ApplyLoop.tla`.

Dingo source: base `9c3aae104` (worktree `ledgerstate-baseline`), all
`ledger/state.go` unless named. Plan: `~/Design.md` (`apply.Loop`),
`~/Write path.md`, `~/Code rules.md` ("Goroutines", "Locks",
"Indentation and method size"), `~/Migration.md` phase 9.

It composes with the sibling specs and does not repeat them:
`ledgerstate-write` models what happens inside a chunk transaction (the
writer mutex, the AfterCommit order, publication, the rollback paths and
F-W1..F-W5); `ledgerstate-boundary` models the rollover's phases and its
commit/publish against peer rollbacks (F-B1); `ledgerstate-leaf` the
publication fence and the ingest gate's lock position. Here a chunk's body
is three steps (checks, per-chunk goroutines stopped, commit with its
events), the rollover is three steps (snapshot, transaction, publish), and
the publication fence and ingest gate are left out (pure moves, M-LEAF).

No reference implementation rule covers Dingo's loop; the properties are
UNSOURCED against cardano-node and stated from the code and the plan.
"Applied in chain order, once per extension" is BBODY/LEDGERS applying each
block once to the state its predecessor produced (Agda spec CHAIN Fig. 80-82
p.80, LEDGERS Fig. 52 p.52).

## The code, traced

### Goroutines

| Goroutine | Started (file:line) | Stops when | Joined by | Target owner |
| --- | --- | --- | --- | --- |
| apply loop (`ledgerProcessBlocks` 7981 → `ledgerProcessBlocksWithAttempt` 8014) | `Start` 3308-3313, `processBlocksWG.Go`, `processCtx` its own child of `Start`'s ctx | `processBlocksCancel` (Close 3700); also halts for good on `errHaltLedgerPipeline` or the stuck threshold (8050-8160), and returns on a nil attempt error | `Close` cancels (3701) and waits `processBlocksWG` through a helper goroutine bounded by `CloseProcessBlocksDrainTimeout` (3703-3718) | `apply.Loop` |
| chain reader, one per attempt (`ledgerReadChain` 6658) | `runLedgerReadChainAttempt` 7806-7821 (`go` at 7814) | attempt ctx cancelled (every blocking point selects on it except the decode drain and the post-blocking-Next `RLock`) | `<-readChainDone` in the same function, after `processFromSource` returns and `cancel()` | `apply.Loop` |
| decode submit, one per batch | `decodeReadChainBatchWithError` 7401, `go` at 7473 (only with `blockPipeline`) | its batch submitted, or `Submit` failed (pipeline stopped); its ctx is `WithoutCancel(ctx)` and cancelled only by the defer | deferred `cancelSubmit(); <-submitExited` (7455-7460) | `apply.Loop` (inside the reader) |
| pipeline error drain (`drainBlockPipelineErrors` 7281) | `Start` 3302 | the pipeline's `Errors` channel closes (`blockPipeline.Stop`) | `Close`'s pipeline-stop goroutine (3666-3680) waits `blockPipelineErrorsDone`; `Close` waits that goroutine bounded by `CloseBlockPipelineDrainTimeout` (3724-3741) | `apply.Loop` |
| pipeline stage workers | `blockPipeline.Start` (gouroboros `pipeline`) | `blockPipeline.Stop` | `Stop` | the pipeline, started and stopped by `apply.Loop` |
| validate-stage workers (`validateReadChainBatch` 7692) | per window, `workers.Start` | `workers.Stop` right after | `Stop` (synchronous) | inside the reader |
| replay header jobs (`startReplayHeaderJobs`, `replay_header_preverify.go` 149) | in the chunk body, on the DB worker goroutine (9527) | `stop()`: cancel + `wg.Wait` | deferred `replayWorkers.stop()` (9531); `wait()` before `beforeCommit` (9971) | per-chunk type, in the writer job |
| UTxO prefetch ahead (`utxo_prefetch_ahead.go` 62) | chunk body, DB worker (9581) | `stop()`: cancel, `<-done` | deferred `aheadPrefetch.stop()` (9584) | per-chunk type |
| signature preverify ahead (`signature_preverify.go` 184) | chunk body, DB worker (9587) | `stop()`: cancel, `<-done` (which waits its workers) | deferred `aheadSignatures.stop()` (9593) | per-chunk type |
| trusted-replay signature preverify (`preverifyTransactionSignatures`, `signature_preverify.go` 48) | apply goroutine before the submit (9505), trusted replay only | all jobs done | `wg.Wait` in the same call | per-chunk type (trusted mode) |
| trusted-batch forwarder | `ProcessTrustedBlockBatches` 8199, `go` at 8206 | ctx done or `batches` closed | **never** (F-A3) | `apply.Loop` (trusted source) |
| `Close`'s helper goroutines | `Close` 3666, 3703 | the wait they bridge | not joined on timeout (by design: bounded Close) | gone: `Close(ctx)` waits one group with the ctx deadline |

The three per-chunk goroutine groups run on the database worker goroutine,
not the apply goroutine, and are joined before the body returns, so before
`Txn.Commit`. The submit goroutine's context does not follow the attempt's:
a reader in the decode drain ignores cancellation and leaves only when its
results arrive or the pipeline stops, which is why `Close` starts the
pipeline stop (3660-3680) before it waits for the apply loop (3701).

### The per-chunk sequence, as found

1. Receive a result or take `cachedNextBatch` (9168-9240). With the live
   loop (`gated`), take the ingest gate token and compare the ingest
   generation (9185-9200).
2. Pick the chunk end: at most `chunkSize` (`batchSize` = 50, 123; 9285), then
   `leiosAnnouncementBatchEnd` (9290) and the ready endorser prefix
   (`prepareBlockApplyPrefixSnapshot` 9319, 574-610) may end it earlier.
3. Snapshot under `ls.RLock` (`captureBlockApplyStateSnapshot` 645-662):
   epoch, era, pparams, prev pparams, tip, nonce, checkpoint flag,
   validation flag, chainsync state, Mithril slot, chain tip slot. (A second
   `ls.RLock` read for the selection, 9255-9262.)
4. Parent block read for envelope checks (9416), replay headers
   prepared (9471), `beginTxValidationTransition` (9479),
   trusted-replay signatures preverified (9483-9508).
5. `submitBlockApplyDBTxn` (9518; 729-767): lock `transactionEventMutex`;
   `ls.RLock` read of `currentTip` == snapshot tip and the candidate block
   (`blockApplyCandidatePoint`) present on the chain, else
   `errStaleChainIterator`; submit to the pool and wait (no ctx case).
6. On the worker: `Txn.Do` checks the ctx once (`database/txn.go`
   1187-1199); `GetTip` == snapshot tip; the body: per-chunk goroutines;
   for each block: epoch-end or mid-epoch-era cut (9602, 9671), flush the
   delta batch before a validated block (9684-9700), offsets, Byron PBFT,
   Mithril-gap skip, `ledgerProcessBlock` (parent hash check), nonce;
   `SetBlockNonces`, staged nonces, delta batch apply, `SetTip`, staged set;
   replay workers waited; `beforeCommit`; defers stop the per-chunk
   goroutines; `Txn.Commit`; AfterCommit callbacks (LedgerWrite order).
7. The worker returns; `transactionEventMutex` released.
8. On error (9981-10046): recovery (rollback runner), else
   `completeReadResult` and return: restart.
9. Only if a block was applied: `chainFragmentDensity` (a DB read),
   `ls.Lock`, `currentTip = pendingTip`, PBFT and nonce, recovery
   resets, validation enable, metrics, trigger and HFI evaluations,
   `publishSnapshotsLocked`, unlock; `publishTipEvent`; adoption metrics;
   precompute retry; Leios announcement notify (10050-10122).
10. `finishValidationTransition` (10124); next chunk, or the rollover when
    the body cut at an epoch end (10126), or signal `result.done` once the
    whole result (including a cached remainder) is used (10161-10173).

No lock is taken per block; per chunk: `ls.RLock` (twice), the ingest token
(per result), `transactionEventMutex`, `ls.RLock` (tip check), the worker
hand-off (one channel send and one receive), `ls.Lock`. The plan's
"same lock sequence per chunk" is this list.

### Chunk boundaries

A chunk ends at the first of: `chunkSize` blocks; the end of the read
result; a Leios announcement-region boundary or an endorser block not yet
ready (only with Leios configured); the first block at or past the
snapshot epoch's end, or any block while the epoch is uninitialised (9602);
the first validated block whose required era differs (mid-epoch era switch,
9656-9679). The epoch and era cuts happen inside the transaction: the
blocks before the cut commit, the cut block becomes `cachedNextBatch`, and
the rollover (or `applyMidEpochEraSwitch`) runs before it. A chunk whose
first block is already past the epoch commits an empty transaction (no
tip, no publish) and goes to the rollover.

### Gather vs rollback

The reader holds `blockPipelineGatherMutex` (read) from its first
non-blocking `iter.Next` of a pass (7021) through decode (released 7166); the peer
rollback holds it (write) for its whole call (5585), the reconciliation
rollback too (12842). On the blocking path (a pass that starts at the chain
tip) the lock is taken only after the blocking `Next` returns a block
(7141), so a rollback can truncate that block in between and the
reader then holds the lock over an abandoned block (F-A2,
`CurrentBlockingNextBug`). The apply step's candidate check under
`transactionEventMutex` rejects such a batch (`CommitOnChain` holds in every
config), so the effect is a restart, not a wrong commit.

### Restart

`processBlocksFromSource` returns an error → `runLedgerReadChainAttempt`
cancels the attempt and joins its reader → `ledgerProcessBlocksWithAttempt`
records progress, backs off, starts a new attempt → the new reader starts
from `currentTip` (6679). Nothing committed by the failed chunk (its
transaction aborted); nothing is reloaded: `currentEpoch`, `currentEra`,
`currentPParams`, `epochCache` and `ledgerEpoch` are whatever the last
publish left. Loop locals (`cachedNextBatch`, `needsEpochRollover`,
`targetEpoch`, trusted-replay caches) are reset. The restart therefore
resumes at the last published tip, which after a normal failure is the
last committed chunk's tip (`ApplyOnce`, `ChainOrder` hold;
`TargetResumeStaleBug` shows the tip checks are what make a stale resume
point harmless).

### The restart after F-B1 (answer to the boundary model)

After F-B1 (a) (a peer truncation below the boundary between the rollover's
commit and its publish) the published epoch is the removed boundary's
(E+1) while the durable ledger and its rows end in epoch E; `currentTip` is
the truncation point. The boundary block's chunk fails its candidate check
(the chain was truncated) or its parent check, and the pipeline restarts.
The restart reloads nothing, so its first chunk snapshots epoch E+1. When
the chain grows again past the truncation point, the first block of epoch
E+1 is inside the snapshot epoch, so no rollover runs: the block, and the
rest of epoch E+1, are applied on a ledger that never crossed the E→E+1
boundary (no reward update, snapshot, pool reap, governance, epoch row).
The next boundary then starts from `ledgerEpoch` E+1, so the missed one is
never run. Epoch-E blocks that are re-applied in between are applied as if
in E+1 (the cut has no lower bound). Only an iterator or reconciliation
rollback, which re-read the epochs from the database, repairs the
in-memory epoch; the restart's fresh iterator does not produce one. After
F-B1 (b) (truncation before the rollover's transaction) the boundary rows
of E+1 commit on a ledger whose tip is inside E, the restart re-applies the
removed epoch-E blocks after that boundary: the boundary was computed from
an incomplete epoch. Both: `CurrentStaleEpochBug` fails `InEpoch`; recorded
as F-A1. The window opens as soon as the boundary block has been gathered,
not at the rollover's snapshot: a truncation that commits while the
boundary block waits in `cachedNextBatch` is enough for (b).

### Modes

`trustedReplay` (config or `blockSourceOptions.trusted`) and
`ValidateLeiosAnnouncement` change which blocks are validated, where a
chunk may end (Leios) and two extra steps on the apply goroutine (trusted
signature preverify, the trusted UTxO prefetch inside the body). They take
no lock, start no goroutine that outlives its call and change no order, so
they are one implementation type each behind the target's interface and
are not modelled separately. `blockSourceOptions` has four users:
`ledgerProcessBlocks` (gated, ingest generation), `ProcessTrustedBlockBatches`
(zero value), `external_ingest.go` 346 (trusted, chunk size, beforeCommit)
and tests.

## The model

Processes: the network (blocks reach the chain), the apply goroutine
(`a_start` … `a_join`), the reader of the current attempt (`r_start` …
`r_wait`), the submit goroutine (`sub`), the pipeline and its error drain
(`pipe`, `ed`), per-chunk goroutines (`pcg`), one peer rollback (`p_*`) and
Close (`c_*`). The result channel is an unbuffered rendezvous plus
`result.done`. Locks: `tem` (`transactionEventMutex`), `gw` (gather write
lock; the reader's read lock is `r.lk`, Go's writer preference included).

| Constant | Meaning |
| --- | --- |
| `Mode` | `"current"` or `"target"` |
| `Mut` | target mutations, one per `*Bug.cfg` |
| `EL`, `MaxH`, `MaxIds` | blocks per epoch, chain length, ids in all |
| `ChunkMax`, `BatchMax` | `batchSize` for chunks and reader passes |
| `Peer`, `Faults` | one peer rollback; transient chunk/rollover failures |
| `CloseOn`, `Timeouts` | Close runs; its waits may give up at their deadlines |

Target differences: `Close` cancels one context, stops the pipeline and
waits one group that covers the apply goroutine, the reader, the submit
goroutine and the error drain (`AllJoined`), bounded by its ctx; today it
waits the apply goroutine and then the pipeline stop. The per-chunk steps,
the reader and the restart are the same steps in both modes: that is the
plan's claim ("same lock sequence per chunk") and the model holds it to it.

| Property | Meaning |
| --- | --- |
| `ChainOrder` | each durable block's parent is the block before it |
| `ApplyOnce` | per block, Apply events minus Undo events is 0 or 1 |
| `CommitOnChain` | a committed block is on the chain at its commit |
| `ChunkInEpoch` | a chunk has at most `ChunkMax` blocks, all of one epoch |
| `InEpoch` | a block commits in the epoch of the newest durable boundary |
| `PerChunkJoined` | per-chunk goroutines are joined at every commit |
| `PubCommitted` | the published tip names only committed blocks |
| `GatheredUnderLock` | blocks gathered under the gather read lock stay on the chain while it is held |
| `GatheredOnChain` | probe: every block in the held batch is on the chain |
| `CloseJoins` | Close returned within its deadlines ⇒ every loop goroutine joined |
| `NoWriteAfterClose` | no commit after Close returned |
| `CatchesUp`, `CloseReturns` | liveness |
| deadlock check | on; `Done` stutters once nothing is left to do |

## Results

TLC 2.19, `-workers auto`, `-metadir` under heavy-run's TMPDIR. Constants
are in each config; default `EL = 2`, `MaxH = 3`, `ChunkMax = BatchMax = 3`.
Core = `TypeOK ChainOrder ApplyOnce CommitOnChain ChunkCut ChunkInEpoch
InEpoch PerChunkJoined PubCommitted GatheredUnderLock GatheredOnChain
CloseJoins NoWriteAfterClose`, plus the deadlock check. The rollback configs
check core minus `ChunkInEpoch`, `InEpoch` (F-A1) and `GatheredOnChain`
(F-A2).

| Config | Shape | Result (distinct states) |
| --- | --- | --- |
| `ApplyLoopCurrent`, `ApplyLoopTarget` | no rollback, 1 fault, Close | pass core (15,224; 14,004) |
| `ApplyLoopCurrentLong`, `ApplyLoopTargetLong` | 5 blocks, 3 epochs, `ChunkMax = 2`, 1 fault, Close | pass core (66,827; 61,664) |
| `ApplyLoopCurrentRollback`, `ApplyLoopTargetRollback` | one peer rollback anywhere, 5 ids, 1 fault | pass (60,640; 60,640) |
| `ApplyLoopCurrentRollbackClose`, `ApplyLoopTargetRollbackClose` | the same plus Close | pass, with `CloseJoins NoWriteAfterClose` (854,406; 780,338) |
| `ApplyLoopCurrentLive`, `ApplyLoopTargetLive` | `FairSpec`, 1 fault | `CatchesUp` passes (1,069; 1,069) |
| `ApplyLoopCurrentCloseLive`, `ApplyLoopTargetCloseLive` | `FairSpec`, Close | `CloseReturns` passes (15,224; 14,004) |
| `ApplyLoopCurrentStaleEpochBug`, `TargetStaleEpochBug` | F-A1 after F-B1 (a), truncation to the epoch's last block | **fail** `InEpoch`: `ARTxn PGather PTem PTrunc PLTrunc PPub ARPub` (stale epoch published) `ACheck AFail AJoin AStart` (restart) ... `ACommit` of the next epoch's first block with no boundary row |
| `ApplyLoopCurrentStaleEpochSpanBug`, `TargetStaleEpochSpanBug` | F-A1, truncation inside the epoch | **fail** `ChunkInEpoch`: after the restart one chunk holds a re-applied epoch-0 block and the epoch-1 block, under the stale epoch |
| `ApplyLoopCurrentBlockingNextBug` | probe, F-A2 | **fails** `GatheredOnChain`: `RBlock PStart PGather PTem PTrunc PLTrunc PPub RLockAfter` |
| `ApplyLoopCurrentCloseTimeoutBug` | probe, Close's waits time out | **fails** `NoWriteAfterClose`: `ACheck CBegin CJoin CJoinPipe CShut ABody ACommit` (kept by design: Close is bounded) |
| `ApplyLoopTargetCutBySizeBug` | mutation: cut by size only | **fails** `ChunkCut` (309) |
| `ApplyLoopTargetResumeStaleBug` | mutation: restart from the previous attempt's start, tip checks dropped | **fails** `ApplyOnce` (988) |
| `ApplyLoopTargetNoSubmitJoinBug` | mutation: submit goroutine not joined, outside the group | **fails** `CloseJoins` (2,882) |
| `ApplyLoopTargetStopAfterWaitBug` | mutation: Close waits before stopping the pipeline | **deadlocks** (445): the error drain waits for `Errors` to close, Close waits for the drain |
| `ApplyLoopTargetPubBeforeCommitBug` | mutation: publish before commit | **fails** `PubCommitted` (125) |

What the results say for phase 9:

- The plan's per-chunk sequence, restart and reader carry over unchanged;
  every property the current code has, the target has, with the same
  state counts where Close is not involved.
- `apply.Loop.Close` must stop the pipeline before (or while) it waits its
  group, and every goroutine the loop starts (including the decode submit
  goroutine, started inside the reader) must be in that group.
- The tip checks under the writer mutex are load-bearing for both the
  restart (a stale resume point) and the blocking-Next gather window; the
  writer job must keep the in-memory and durable checks and the candidate
  check.
- Keep the publish after the writer returns (F-W1 stays; `PubCommitted`).
- F-A1 (and F-B1, F-A2) are preserved; the restart does not reload the
  in-memory epoch in either mode.

## Three-way table

| Behaviour | Code (9c3aae104) | Model | Plan target | Note |
| --- | --- | --- | --- | --- |
| Owner and lifecycle | `Start` 3290-3316 starts pipeline, error drain, apply goroutine; `Close` 3573-3741 cancels and waits with two bounded waits and two helper goroutines | `AStart`, `CBegin`, `CJoin`, `CJoinPipe` | `apply.Loop.Start(ctx)` / `Close(ctx)`: one context, one wait group, ctx deadline | `TargetStopAfterWaitBug`: the pipeline must be stopped before the wait, or the error drain never exits |
| Restart loop | `ledgerProcessBlocksWithAttempt` 8014-8180; attempt = reader + `processBlocksFromSource` | `AFail`, `AJoin`, `AStart` | loop body as a per-chunk type; attempts inside `apply.Loop` | the attempt context and the reader join stay per attempt |
| Reader and gather lock | 6908-7171; read lock lazily before non-blocking `Next`, after a blocking one | `RGather`, `RBlock`, `RLockAfter` | gather lock owned by `apply.Loop` | F-A2: the blocking path leaves a window; the tip check is the backstop |
| Decode | submit goroutine + drain without ctx; deferred join | `RDec`, `SubStep`, `RDrain` | same, owned by the loop | `TargetNoSubmitJoinBug` |
| Error drain | `go drainBlockPipelineErrors`, joined inside Close's stop goroutine | `ed`, `EDExit` | in the loop's group | |
| Chunk cut | size, Leios, epoch end, mid-epoch era (inside the txn) | `ChunkN`, `Rolls`, `Cand` | "chunk of up to 50 blocks, ended early by an epoch or era change" | the plan omits the Leios cuts and the empty chunk at an epoch end; `TargetCutBySizeBug` |
| Per-chunk lock sequence | RLock snapshot → `transactionEventMutex` → tip/candidate check → worker (ctx check, durable tip, body, commit, AfterCommit) → unlock → `ls.Lock` publish → tip event | `ASnap` … `APub` | same sequence; writer owns the mutex; `tip.Store.Publish` | identical in both modes; `TargetPubBeforeCommitBug` |
| Per-chunk goroutines | started and joined inside the body on the DB worker | `pcg`, `ABody` | "per chunk, chunk done", owner `apply.Loop` | they run on the writer's worker goroutine; the per-chunk type must start them inside the writer job, not on the loop goroutine, to keep today's timing |
| Rollover | 8548-9164, no mutex, no tip check | `ARSnap`, `ARTxn`, `ARPub` | `boundary.Runner.Cross` called from the loop | F-B1 and its consequence F-A1 preserved |
| Iterator rollback result | `processChainIteratorRollback` under the mutex, epochs re-read | `AIterRollback` | rollback runner | repairs a stale in-memory epoch |
| Restart resume point | new reader from `currentTip`; nothing reloaded | `RStart` | same | F-A1 |
| Close and in-flight work | in-flight chunk commits (Do checked ctx before), events bounded by `publishCtx`, which Close cancels first | `CShut`, `NoWriteAfterClose` | Close(ctx) | a committed chunk's events can be dropped at Close (by design, block_event.go 465); past the deadlines a commit can follow Close's return (`CurrentCloseTimeoutBug`) |

## Refinement

Observables: `chain`, `dur`, `rows`, `ptip`, `pep`, `cnt`. Every apply,
reader, peer and pipeline step is the same action in both modes (the
actions do not read `Mode`), so the target's behaviours on the observables
are exactly the current ones under the identity map. Only `CJoin` reads
`Mode`; it changes no observable (it orders Close's own waits), and
`AllJoined` is the conjunction of the two waits today's Close makes
(`a_done`, then pipeline stopped and drain gone) plus two joins today's
code already makes inside the apply goroutine (reader, submit). TLC checks
the consequences: each target config passes what its current twin passes
with the same constants (identical state counts where Close does not run;
the target has fewer with Close, because its one wait replaces today's two),
and every kept defect (F-A1) fails the same way in both.

## Spec comparison (Agda, `SPEC-INDEX.md`)

SD-6 settled (no divergence): for a validated block, `ledgerProcessBlock`
validates each transaction and then applies it (`delta.applyWithoutRecordingDonations`)
before the next one (10598-10884), so the view the next transaction is
validated against holds the previous one's effects: UTxO reads go through
`intraBlockUtxos` (outputs created, consumed ones removed, 10860-10883),
the prefetch map (spent inputs dropped, created outputs added), the
transaction's own staged live-set batch (`utxoSetGet`, `utxo_set.go`
1006-1046) and the write transaction; certificates, rewards, DReps and
proposals are read from the write transaction that already holds the
previous transaction's writes. Per-block values (pparams, committee,
treasury) are fixed for the block as LEnv is. Donations are accumulated and
recorded per block, which no LEDGER premise reads. Non-validated blocks run
no transaction rules (SD-8). Read, not tested.

New: SD-8 (blocks before the stability-window cutoff, Mithril-covered
blocks and trusted replay are applied with no LEDGERS/UTXO checks).

## Not modelled

Recovery (`tryRecoverFromTxValidationError`, `tryRecoverFromHeaderValidationError`,
halt and stuck thresholds: M-ROLLBACK); the backoff timers; Leios waits and
cuts; the ingest gate and external ingest (M-LEAF); the mid-epoch era
switch (same cut as the epoch, then `applyMidEpochEraSwitch`); the empty
result the reader sends each time it reaches the tip; the coalescing
waits; the pipeline's own workers; `publishCtx` and dropped events at Close;
the peer rollback's same-tip return and the reconciliation undo list
(F-W2, F-W3: `ledgerstate-write`); more than one peer rollback.
