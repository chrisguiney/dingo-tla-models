# Ledger rollback and recovery (LedgerState refactor)

The rollback and recovery concerns of Dingo's `LedgerState`: every rollback
entry point, the locks each one takes, the rollback intent and its crash
recovery, undo events, live-set restore, nonce heal and publication, and the
four recovery types. It gates the rollback phase (`rollback.Runner` and the
`recovery` types). Two specs:

| Spec | Subject |
| --- | --- |
| `RollbackLocks.tla` | lock programs of every rollback and recovery path against the header admission's generation pin; deadlock freedom |
| `RollbackRunner.tla` | what a rollback restores and announces, step by step, with a crash at any step and start-up recovery; the kept defects |

Dingo source: base `9c3aae104` (worktree `ledgerstate-baseline`). Plan:
`~/Design.md` (`rollback.Runner`, `recovery`), `~/Code rules.md` (Locks,
Goroutines, trace annotations), `~/Migration.md` (phase 10). No reference
implementation rule covers Dingo's rollback locking or its intent outbox; the
properties are UNSOURCED against cardano-node and read from the Go code. The
Agda ledger spec has no rollback rule (rollback is a ChainDB/LedgerDB concern,
`Storage/LedgerDB`, `Storage/ChainDB` in ouroboros-consensus), so no spec
divergence is recorded here.

Reused, not repeated: `specs/ledgerstate-write` owns the chunk/rollback
serialization (F-W1..F-W5) at finer grain; `specs/ledgerstate-jobs` owns the
rollback bracket's generations and job drop (F-J3, F-J6);
`specs/ledgerstate-hdr` owns the nonce stores (F-H2 at its grain);
`specs/ledgerstate-net` owns the header pin and F-N1. This directory re-states
only the steps the rollback runner orders, so the target can be checked
against them in one place.

## The code, traced

### Rollback entry points and their locks

Lock names: intake `chainsyncMutex`, RB `rollbackMutex`
(`withRollbackBoundary`, `state.go` 4561), D destructive transition
(`BeginDestructiveTransitionContext`), gather `blockPipelineGatherMutex`,
audit `continuationAuditMutex`, fetch `chainsyncBlockfetchMutex`, W
`transactionEventMutex`, chain `Chain.batchCommitMutex`, `rwm`
`rewardPrecomputeWriteMu`, `ls` the embedded RWMutex, G
`txValidationCommitMutex` (fence; read side = generation pin).
"LR" = `rollbackWithBlocksAndIntentOptions` (`state.go` 4692-5365): `ls` R
4709, `rwm` → `rewardPrecomputeMu` 4848-4871, G W briefly (begin) 4940,
truncation on the worker 4942, `ls` R 5010, `ls` W 5161 → G W 2738 (publish
5254) → 5259, heal `ls` W → G W (`heal_truncate_gap_nonce.go` 442-449), G W
(finish, deferred), `finishRollbackIntent` 5363 (`FlushOrderedContext`).

| Entry point | Goroutine, trigger | Locks, in order | Truncation | Undo | Publish |
| --- | --- | --- | --- | --- | --- |
| peer rollback `rollbackChainAndStateDeferredDepthIf` (`state.go` 5506) | chain-sync handler: `chainsync.go` 3878, `fork_candidate.go` 321, `local_sibling.go` 245 (all under intake) | intake → RB 5513 → `ls` R 5515 → D 5571 → gather 5585 (to the end) → fetch 5628 → W 5632 → chain (preflight, `chain/chain.go` 2026) ; release chain, W, fetch ; LR 5687 without fetch/W | 4942, outside W (F-W4) | preflight 5643 (`validateAndEmitRollbackUndo`), before the chain truncation, under W | 5254, heal; resync 5296, tip event 5299 |
| chain-iterator rollback `processChainIteratorRollback` (5840) | apply goroutine, 9228 | RB 5945/5956 → W 5847 → `ls` R 5854 → `rollbackWithBlocksRetainingIntent` 5875 (LR under W) | 4942 under W | 5885/5893 after the commit, under W | 5254, heal, tip event; no resync |
| reconciliation `reconcilePrimaryChainTipWithLedgerTipLocked` (12644) | start-up 3262; runtime: `ledgerReadChain` 6731, `reconcileLivePrimaryChainLedgerDivergence` 13148 from `chainsync.go` 3924, 6857 (intake held) and the plateau watchdog `internal/chainsyncrecycler/recycler.go` 653 (no intake) | RB 12637 → D 12638 → `ls` R 12650 ; gather 12706/12842 → W 12714/12850 → `ls` R → LR (retaining) 12738/13007 | under W | 12758/13027 after the commit, bounded by the in-memory tip (F-W2) | 5254 inside LR, `publishLocalLedgerRollback` 12778/13040 after W |
| replay recovery `tryRecoverFromTxValidationError` (`replay_recovery.go` 230) | apply goroutine, batch commit error 9988 | RB 366 → D 370 → audit 1530 → fetch 1118 → W 1120 → [preflight 1219] → chain → release → audit 1584 → LR 396 or `rollbackAppliedStateWithUndo` 403 (takes W itself) | after fetch/W released | preflight 1219, before the chain truncation | LR |
| deterministic replay recovery (823) | apply goroutine, via 238 | RB 917 → D 921 → as above (windowed `rollbackPrimaryChainInSecurityParamWindows` 1106) → LR 935 | same | same | same; resync once per latch 973-985 |
| recovery at tip `recoverAtTipFromTxValidationError` (1792) | apply goroutine, via 241 when `IsAtTip` | RB 1996 → D 2000 → audit → fetch 1278 → W 1280 → `recoverRollbackIntentLocked` 1282 (always) → chain (preflight 1295) → release → audit → LR 2033 | after fetch/W released | preflight, under chain + W | LR; resync 2050 |
| Mithril-boundary rejection (2176) | apply goroutine, via 255 / 1944 | RB 2197 → windowed rewind (fetch → W) ; after RB: intake 2243 briefly | none (chain only) | preflight | resync |
| header-validation recovery `tryRecoverFromHeaderValidationError` (`header_validation_recovery.go` 112) | apply goroutine: `state.go` 8535, 8594, 8684, 9204, 9331, 10007 | RB 216 → D 225 → windowed rewind → LR 246 | after fetch/W released | preflight | LR; resync 268-295 |
| start-up intent recovery `recoverRollbackIntent` (`rollback_intent.go` 463) | main goroutine, `Start` 3219 and `resumePendingRatification` (`ratification_deferred.go` 444) | RB → W 469 (no D, no gather) | via LR 549 | 518/534/546, before the truncation | LR |
| start-up tip revert `repeatInterruptedTipRevert` (574) | `Start` 3222 | RB → W 582-583 | LR 601 (`emitUndo` false) | none | LR |
| `ReleaseRolledBackBlocks` (191) | IndexerDB `Moved` callback goroutine (`internal/node/node_indexer.go` 148-156) | RB → W | none | none | none |
| `rollback` → `rollbackAppliedStateWithUndo` (4557, `block_event.go` 994) | `ResumeUtxoSetFrom` (`utxo_set.go` 822), no production caller | RB → W (unless the context says it is held) | under W | after the commit | LR |

`recoverRollbackIntentLocked` (`rollback_intent.go` 475-552) is also reached
at runtime from `prepareRollbackIntent` (274, inside LR) and from the undo
preflight (`block_event.go` 572-579: an intent pending at another point with
a slot at or below the new one, or a load error). With an intent pending it
runs `ls` R 504, `ChainManager.RewindPrimaryChainToPoint` 541 (`Chain.Rollback`
→ `batchCommitMutex`), undo 546 and LR 549, under whatever its caller holds.

### Intent persistence and crash recovery

The intent (`rollback_intent.go` 116-160) names the rolled-back blocks; the
block store keeps their bodies until it clears. The peer and recovery paths
write it in the undo preflight (`ensureRollbackIntent`) and emit Undo before
the chain truncation; reconciliation writes it at 12915, rewinds the chain
12962, truncates 13007, emits 13027, clears 13033. LR writes the retreating
tip and `TipRevertPending` before the metadata commit (`database/tip.go`
255-287) and clears the mark after it (`database/txn.go` 1379).

| Crash after | Restart (`Start` 3219, `recoverRollbackIntentLocked`) | Undo delivered |
| --- | --- | --- |
| intent written, chain not rewound | rewind chain 541, undo 546, LR 549 | once |
| chain rewound, ledger not truncated | same; rewind a no-op | once (or twice, if emitted before the crash) |
| revert mark written, metadata not committed | same; LR's same-tip check sees the mark and repeats (4720-4724) | once |
| truncation committed, undo not emitted | undo 546; LR same-tip → finish 4733 | once |
| undo emitted, intent not cleared (or the ordered flush failed, 621-633) | undo again | twice (at-least-once, 510-512) |
| intent cleared, bodies not released | release 495 | none needed |
| intent unreadable | discard 477-487 | lost (accepted) |
| no intent, mark present (no undo subscriber) | `repeatInterruptedTipRevert` re-truncates | none needed |

### Set restore, nonce heal, publish

The live set is restored inside the truncation transaction:
`truncateLedgerStateInTxn` 4654 → `stageUtxoSetRollback` (`utxo_set.go` 1145)
→ `stageUtxoSet` registers `applyUtxoSet` as an AfterCommit (490), which runs
on the database worker under `utxoSetApplyMu` (660) before `Commit` returns.
The tip nonce published at 5249/5254 is the truncation's; when that row was
pruned it is empty until `healTruncateGapBlockNonces` republishes (F-H2).
Within the `ls` W section (5161-5259) LR sets the epoch cache, current
epoch/era/pparams, `currentTip`, `untickedClosure`, `transitionInfo`,
`hfiEvalGeneration`, queues the protocol-version evaluation (5245) and the
hard-fork stability evaluation (5246), resets the next-nonce-ready flag
(5252) and publishes; no EventBus publish runs under `ls`.

### The four recovery types

| Type | Code | Triggered | Reads | Rewinds | Locks |
| --- | --- | --- | --- | --- | --- |
| startup reconciliation | `Start` 3219-3262: intent recovery, tip revert, `resumePendingRatification`, `reconcilePrimaryChainTipWithLedgerTip`; also at runtime (table above) | start-up, before the pipeline (3296, 3311) and after subscriptions (3191-3215); runtime from chain sync, the reader and the plateau watchdog | durable tip (`loadTip` 12597), intent, chain tip | chain to the ancestor, ledger rows, set, nonce | RB → W (intent); RB → D → gather → W (reconcile) |
| recovery at tip | `recoverAtTipFromTxValidationError` 1792 | apply goroutine, a failed batch at tip | `ls` R 1855, chain, `findRewindPoint` 2336, epoch clamp 2281, journal floor, immutable clamp 1684 | one K-bounded chain rollback, then LR | RB → D → audit → fetch → W → [intent LR] → chain → … |
| replay recovery | `tryRecoverFromTxValidationError` 230, deterministic 823, Mithril 2176, header validation | apply goroutine, a failed batch / header check | `ls` R 272/830, replay candidate index 2356-2504, durable floor | windowed chain rewind, then LR or the applied-state rollback | RB → D → audit → fetch → W → … |
| continuation audit | `continuation_audit.go` | armed after a local rollback (5715 under intake + RB; `replay_recovery.go` 435), consulted per fetched body (`chainsync.go` 8308 under fetch) | the window pointer, producer membership (database) | nothing (diagnostic: logs a missing producer) | fetch → audit; intake + RB → audit; RB + D → audit (1530, 1584) |

Recovery latches (`deterministicTxRecoveryResync` under `ls` 785; the at-tip,
replay, rewind and Mithril budgets with no lock) are written on the apply
goroutine and reset under `ls` W at 10082-10086. The recovery types start no
goroutine and no timer. The rollback bracket's exit starts two
unjoined goroutines (`go runRewardPrecompute` 4918, `retryRatificationApply`
→ `go applyRatificationJob`, F-J2).

## The models

### `RollbackLocks.tla`

Each goroutine runs a fixed program of lock steps (acquire, release, a brief
fence step that moves `txValidationTransitions`, the pin); Go's RWMutex rule
(a blocked `Lock` stops new `RLock`s) is explicit. Goroutines: header
admission (intake → pin → fetch), the ledger pipeline (one goroutine: chunk,
replay recovery, at-tip recovery or iterator rollback per round), the peer
rollback, the evaluation goroutine (`ls` W → publish), and with `InsOn` the
chain insert of fetched blocks (exclusion lock → chain → audit).

| Constant | Meaning |
| --- | --- |
| `Mode` | `"current"`: `currentTip`/`mithrilLedgerSlot` read under `ls` R; `"target"`: through `tip.Reader` / `nonce.Book`; `"adopted"`: the target with the block-fetch shell's lock a leaf (`Client.mu`, the header takes only it under the pin) and `blockInsertMutex` where recovery and the peer rollback held the fetch mutex (DESIGN-state-pattern.md 11.9 open point 2) |
| `InsOn` | the chain insert runs: under the fetch mutex (current, target) or `blockInsertMutex` (adopted) |
| `IntentPending` | a rollback intent is pending when a recovery rewinds |
| `Eval` | an evaluation goroutine publishes (protocol-version bump or hard-fork stability) |
| `PeerOn`, `PipeKinds`, `PipeRounds` | which paths run |
| `Mut` | `ReadsLs`, `WriterBeforeFetch`, `NoBoundary`; adopted: `InsertUnderPin` (the insert takes `blockInsertMutex` under the pin), `HdrInsertUnderPin` (the header path does), `InsertNoLock`, `PeerNoInsertLock` (the peer rollback keeps no exclusion), `ReconNoInsertLock` (the reconciliation keeps none: the code at `fb10c7e19`, and at `9c3aae104` against the fetch mutex); `PipeKinds` also takes `recon` |

Properties: deadlock check; `TypeOK`, `Exclusive`; `PinSafe` (nobody waits
for `ls` or for the fence's write side while holding fetch); `PinRankSafe`
(the same for every lock a pin holder takes, computed from the programs);
`InsertExcluded` (no insert is inside its chain write while a recovery
rewind or the peer rollback holds the writer); `AllDone` (liveness).

### `RollbackRunner.tla`

The chain, the durable rows, the live set, the in-memory and published tip
(with the tip nonce), the lane history, the intent, a boundary row; a chunk
goroutine (also running the rollover and one replay recovery), peer
rollbacks, a runtime reconciliation, chain selection's one switch, a crash
and start-up (intent recovery, reconcile), Close and the bracket-exit work.
Every rollback kind runs one ordered step list (`PeerSteps`, `ReconSteps`):
`pre` (undo list, intent), `undo`, `chain`, `unlockW`, `read` (same-tip and
ahead-of-durable returns), `trunc` (rows + set), `pub`, `heal`, `clear`,
`unlock`. The target is that list made explicit as `rollback.Runner`'s steps.

Properties: `SetsMatchDur`, `RollbackPubAfterTrunc`, `PublishedNonceValid`,
`BoundaryOnDurable`, `PublishedIsDurable`, `RollbackExcluded`,
`EventsAlternate`, `ConvergedView` (the subscriber's view equals the durable
rows once quiet), `Recovered` (after a crash: rows on the chain, no intent),
`NonceHealed`, `NoWorkAfterClose`, `AllFinish` (liveness).

## Results

TLC 2.19, `-workers auto`, every run through `heavy-run`. No interchangeable
sets: the lock model's goroutines are distinct, and the runner model's two
peer goroutines are distinct rollbacks (state spaces are below 25,000, so no
symmetry reduction is declared).

| Config | Result |
| --- | --- |
| `RollbackLocksCurrent` | passes, no deadlock (4,356 distinct states) |
| `RollbackLocksCurrentEvalCycleBug` | **deadlocks** (568): header holds the pin and waits for fetch; recovery holds fetch + W and waits for `ls` R; the evaluation holds `ls` W and waits for the fence (F-R2) |
| `RollbackLocksCurrentIntentCycleBug` | **deadlocks** (469): recovery holds RB, fetch, W and, finishing a pending intent, waits for the fence (begin, 4940); the header holds the pin and waits for fetch (F-R1) |
| `RollbackLocksCurrentPeerIntentBug` | **deadlocks** (27): the peer rollback's preflight holds the chain barrier and the intent recovery's `Chain.Rollback` takes it again (F-R3) |
| `RollbackLocksCurrentPinSafeBug` | **fails** `PinSafe` (93): `ls` R under fetch today |
| `RollbackLocksTarget` | passes with `PinSafe` and a publishing evaluation (8,224) |
| `RollbackLocksTargetIntentCycleBug`, `TargetPeerIntentBug` | **deadlock** (196; 19): the target keeps F-R1 and F-R3 |
| `RollbackLocksTargetReadsLsBug` | **deadlocks** (599): the target needs the `tip.Reader` / `nonce.Book` reads |
| `RollbackLocksTargetWriterFirst` | passes (496): swapping fetch and W in recovery is harmless, RB serializes every rollback path |
| `RollbackLocksTargetWriterFirstBug` | **deadlocks** (614): the swap without RB |
| `RollbackLocksTargetLive` | `AllDone` passes (1,832) |
| `RollbackLocksCurrentInsert` | passes with `InsertExcluded` (25,484): today's fetch mutex keeps inserts out |
| `RollbackLocksAdopted` | passes with `PinSafe`, `PinRankSafe`, `InsertExcluded`, evaluation and peer (49,880) |
| `RollbackLocksAdoptedIntent` | passes with a pending intent (13,116): F-R1 is gone |
| `RollbackLocksAdoptedLive` | `AllDone` passes (3,576) |
| `RollbackLocksAdoptedPeerIntentBug` | **deadlocks** (7): F-R3 is kept |
| `RollbackLocksAdoptedInsertUnderPinBug` | **deadlocks** (13): the insert holds the pin and waits for `blockInsertMutex`; recovery holds it and W and, finishing a pending intent, waits for the fence (F-R1 moved) |
| `RollbackLocksAdoptedHdrInsertUnderPinBug` | **deadlocks** (15): the same with the header path taking `blockInsertMutex` under the pin |
| `RollbackLocksAdoptedInsertNoLockBug` | **fails** `InsertExcluded` (8) |
| `RollbackLocksAdoptedPeerNoInsertLockBug` | **fails** `InsertExcluded` (7): the peer rollback must take `blockInsertMutex` too |
| `RollbackLocksAdoptedReconNoInsertLockBug` | **fails** `InsertExcluded` (about 270; varies with workers): the primary-chain/ledger reconciliation (`state.go` 12654 at `fb10c7e19`) truncates the chain with no `blockInsertMutex` (DC29) |
| `RollbackLocksCurrentReconNoInsertLockBug` | **fails** `InsertExcluded` (about 265): at `9c3aae104` the reconciliation took no `chainsyncBlockfetchMutex` either, so the window predates the refactor |
| `RollbackLocksAdoptedRecon` | passes with the fix (62,200): the reconciliation takes `blockInsertMutex` after the gather lock and before the writer mutex, as the peer rollback does, held to its end; `PinSafe`, `PinRankSafe`, `InsertExcluded`, the peer rollback and an evaluation |
| `RollbackLocksAdoptedReconIntent` | passes with the fix and a pending intent (17,564); the peer rollback is left out because `AdoptedPeerIntentBug` already deadlocks it |
| `RollbackRunnerCurrent`, `RollbackRunnerTarget` | pass core (2,868 each) |
| `RollbackRunnerCurrentTwo`, `TargetTwo` | pass core (1,661 each) |
| `RollbackRunnerCurrentCrash`, `TargetCrash` | pass `ConvergedView`, `Recovered`, `NonceHealed` with a crash at any step (958 each) |
| `RollbackRunnerCurrentLive`, `TargetLive` | `AllFinish` passes (9,785; 7,423) |
| `RollbackRunnerTargetClose` | passes `NoWorkAfterClose` (21,007) |
| `RollbackRunner{Current,Target}StalePublishBug` | **fail** `PublishedIsDurable` (stale-publish, F-W1) |
| `RollbackRunner{Current,Target}SameTipBug` | **fail** `EventsAlternate` (duplicate-undo, F-W3) |
| `RollbackRunner{Current,Target}ReconcileUndoBug` | **fail** `ConvergedView` (missing-undo, F-W2) |
| `RollbackRunner{Current,Target}PeerTruncateBug` | **fail** `RollbackExcluded` (unlocked-peer-truncate, F-W4) |
| `RollbackRunner{Current,Target}RolloverRaceBug` | **fail** `BoundaryOnDurable` (rollover-race, F-B1) |
| `RollbackRunner{Current,Target}NonceWindowBug` | **fail** `PublishedNonceValid` (empty-nonce-window, F-H2) |
| `RollbackRunnerCurrentRetryAfterCloseBug` | **fails** `NoWorkAfterClose` (F-J1/F-J2 shape; fixed by the jobs-sets runners) |
| `RollbackRunnerTargetNoSetRestoreBug` | **fails** `SetsMatchDur` |
| `RollbackRunnerTargetClearBeforeUndoBug`, `TargetNoIntentBug` | **fail** `ConvergedView`: a crash between loses the undo |
| `RollbackRunnerTargetPubBeforeTruncBug` | **fails** `RollbackPubAfterTrunc` |
| `RollbackRunnerTargetNoHealBug` | **fails** `NonceHealed` |

Core = `TypeOK SetsMatchDur RollbackPubAfterTrunc PublishedNonceValid
BoundaryOnDurable` plus the deadlock check.

### The replay-recovery cycle (open lead)

Reproduced, in two shapes, and the lead's own shape is not the one that
closes:

- pin → fetch → writer → `ls` → pin (the lead) does not close through a
  third goroutine holding the writer: every rollback path that takes the
  writer off the apply goroutine (peer, reconciliation, `ReleaseRolledBackBlocks`)
  holds RB, and so does every recovery rewind; chunks and the iterator
  rollback are the recovery's own goroutine.
- F-R1: the recovery itself closes it when a rollback intent is pending:
  holding fetch and W it runs LR, whose begin (4940) and publish (5254) take
  the fence's write side, which the pinned header holds shared while it waits
  for fetch. The at-tip path always calls the intent recovery (1282).
- F-R2: with no intent, recovery's preflight `ls.RLock` (`block_event.go`
  586) under fetch closes the F-N1 shape with an evaluation goroutine
  (`state.go` 11492→11504, 11803→11807) holding `ls` W and waiting for the
  fence. F-N1's planned fix (the fetch handler's snapshot reads) does not
  cover this read.

### `blockInsertMutex` (DESIGN-state-pattern.md 11.9 open point 2)

With the block-fetch shell's lock a leaf, the header admission holds the
pin only across that leaf, so no pin holder waits for a lock a rollback
holds across the fence's write side, and F-R1 disappears
(`AdoptedIntent`, `AdoptedLive`). `blockInsertMutex` keeps inserts out of
both recovery rewinds and the peer rollback (`Adopted`), and no new cycle
appears. Two conditions:

- No path may take `blockInsertMutex` while it holds the pin. Recovery
  holds `blockInsertMutex` across the fence's write side (the pending
  intent's begin and publish), so a pin holder waiting for it closes F-R1
  again (`AdoptedInsertUnderPinBug`, `AdoptedHdrInsertUnderPinBug`). The
  rank "after the generation pin, before the writer" permits exactly that
  edge; the order the programs need is `blockInsertMutex` before the
  pin's write side, with the pin's read side never held across it.
- The peer rollback (`state.go` 5493 at `8a7cac626`) holds the fetch lock
  across its generation advance, the chain truncation and the restore on
  refusal, so it must take `blockInsertMutex` too
  (`AdoptedPeerNoInsertLockBug`).

## Three-way table

| Behaviour | Code (9c3aae104) | Model | Plan target | Note |
| --- | --- | --- | --- | --- |
| Rollback serialization | RB around every rollback and recovery; peer adds intake, gather, fetch, W; reconciliation gather + W | `rb`, `tem`; `RollbackLocks` programs | `rollback.Runner` owns RB; same order | RB is what makes the fetch/W order between rollback paths safe (`TargetWriterFirst`) |
| Truncation txn | LR 4942 on the worker; peer outside W, others under W | `trunc` | runner via the writer (ownership only) | peer stays outside W (F-W4 kept) |
| Intent | preflight (peer, recovery) or 12915 (reconcile); cleared after the ordered flush | `pre`, `clear`, `BootIntent` | runner step | at-least-once kept |
| Undo | before chain truncation (peer, recovery, start-up), after the commit (reconcile, iterator) | `undo` position per list | runner step list per kind | two orders kept |
| Set restore | AfterCommit of the truncation txn | inside `trunc` | `sets.Stage` via the writer's post-commit list | |
| Nonce heal | second publish after `ls` released | `pub`, `heal` | kept (F-H2) | |
| Publish | LR 5254 under `ls` → G | `pub` | `tip.Store.Publish`, sole publisher | |
| Recovery types | apply goroutine; start-up before the pipeline | `RecoverStart`, `ReconStart`, `Boot*` | four `recovery` types calling the runner at the same points | no goroutines of their own |
| Bracket exit work | unjoined `go` (4918, 431) | `work`, `JobRun` | enqueued on the job runners, joined by Close | jobs-sets narrowing |
| Lock order | intake → RB → gather → audit → [pin] → fetch → W → chain → `rwm` → `ls` → G | `RollbackLocks` | intake → fetch → writer → sets → tip store | the plan's order has no RB, gather, audit or chain barrier; the pin's read side ranks before fetch and its write side after `ls`, so "no fence write under fetch" is the rule (`PinSafe`) |

## Refinement

Observables: `chain`, `dur`, `sets`, `pub`, `ev`, `intent`, `bnd`. The target
runs the current step lists unchanged (the runner makes them an explicit
list); the only target difference is the bracket-exit work, enqueued on a
joined runner instead of started as a goroutine, which changes no observable
(it writes no modelled state) and removes the post-Close interleaving. Under
the identity map every target step is a current step or a stutter; TLC checks
the consequences: identical state counts and verdicts for every paired
config, and each kept defect fails the same invariant in both modes.

## Rollback-phase prerequisites

1. `currentTip` and `mithrilLedgerSlot` read through `tip.Reader` / the
   atomic owner (tip-reader, intake-fetch, header-nonce phases) on the
   recovery preflight and LR's first read, or the target keeps F-R2
   (`TargetReadsLsBug`).
2. A decision on F-R1 and F-R3 (pure refactor keeps both; the target
   configs prove it).
3. The writer can run a job for a caller holding its mutex (iterator rollback,
   reconciliation, intent recovery under the at-tip rewind).
4. Job runners accept the bracket's exit work (jobs-sets).
