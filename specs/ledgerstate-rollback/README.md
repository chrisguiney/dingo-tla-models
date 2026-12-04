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

## The tip machine (`Mode = "machine"`, Dingo `9963ede29`)

Source of the design: `DESIGN-tip-machine.md` decisions 8, 10, 11 (pins are
machine state, the refuse variant; `turns` is M1, `postcommit` is M2) and
section 9. Code read at `9963ede29` (`ledger/`); `rollback_intent.go`,
`replay_recovery.go` and `block_event.go` are identical at the worktree head
`ad26505b0`. `"rw"` is not modelled (dropped by the dispatch).

How the model reads it. The boundary turn is `rb` and the write turn is `tem`,
as in the write spec's encoding (`boundary` and `write` are the holders of
`rbm` and `tem`; `specs/ledgerstate-write/README.md`). They are waits, not
locks: a process first joins `tq` (`Request`) and is granted the turn only at
the head of its queue (`GrantOK`). They sit in the lock map so `Holds`,
`Exclusive` and the order checks apply. The pin is the fence's `rd` set; under
refuse a pin request that meets a queued fence writer fails at once (jumps to
the end of the program) instead of waiting. The fence step is atomic in the
lock model, so "an in-flight publish" collapses into "a queued writer".

### Re-read of the programs at `9963ede29` (drift from the older model)

| Path | Older model (`9c3aae104`, the three `Mode`s) | Code at `9963ede29` | Machine mode |
| --- | --- | --- | --- |
| Peer rollback | preflight inside the chain barrier finishes a pending intent (F-R3: the barrier is taken again) | settle first: `settlePriorRollbackIntent` (`rollback_intent.go` 481; call `state.go` 5620) takes the write turn alone, before `blockInsertMutex` (5644) and the barrier; the preflight only refuses (`block_event.go` 575-586, `errRollbackIntentConflict`) | `MPeer`: settle, then `bim`, `tem`, barrier; the preflight does not recover |
| Windowed rewind | fetch/insert lock, writer, preflight with recovery | settle (`replay_recovery.go` 1116) before `blockInsertMutex` (1123); the loop's conflict branch (1241-1250) calls `settleIntentReleasingRewindLocks` (`rollback_intent.go` 512-522): `tem.Unlock`, `bim.Unlock`, settle, `bim.Lock`, `tem.Lock`; then `continue`, which re-reads the chain tip (1177) and the window point (1194) | `MRecover`, with `WindowConflict`: the same two unlock/relock steps, then a re-plan step |
| At-tip rewind | intent recovery then the barrier | settle (1310) before `bim` (1315); preflight reads | `MAtTip` |
| Reconciliation | gather, writer, `bim` (the code at `fb10c7e19` had none) | gather (12697), `bim` (12713), the write turn (12723); `prepareRollbackIntent` (`rollback_intent.go` 274) still finishes a pending intent under both, held to the end of the function; the chain-behind branch (12561) takes the write turn with no `bim` and truncates no chain | `MRecon` (the common-ancestor branch only) |
| Epoch rollover | no boundary (`RolloverRaceBug`, F-B1) | `withRollbackBoundary` spans the on-chain gate, the commit and `publishEpochRollover` (`state.go` 8869-8894); the gate runs only when `opts.gated`, set by the live chain-iterator loop (7981) | `RoBoundary`, `RoGate` in `RollbackRunner.tla` |
| `ReleaseRolledBackBlocks`, start-up intent recovery | RB then the write turn | unchanged (`rollback_intent.go` 192, 470) | not modelled (as before) |

Consequences, each established by a config below:

1. **F-R3 no longer exists in the code at `9963ede29`.** The preflight returns
   an error instead of finishing the intent inside the chain barrier. The design
   still lists it as a kept defect (`MachinePeerIntentBug`); the config deadlocks
   only under the mutation `PreflightRecovers` (the preflight finishing the
   intent), which is the older code. It stays as a Bug config because a
   machine-form peer path that moved the settle back into the barrier would
   reintroduce it.
2. **F-R1's condition is carried by the reconciliation alone.** Recovery now
   runs its settle outside `blockInsertMutex`; the reconciliation holds
   `blockInsertMutex` across `LedgerRollback` (the fence's write side). A path
   that takes `blockInsertMutex` under a pin deadlocks against it
   (`MachineInsertUnderPinBug`: the insert holds the pin and waits for `bim`,
   the reconciliation holds `bim` and waits for the pins to drain). Refuse does
   not remove this: the writer still waits for the pin.
3. **The rollover under the boundary is not enough on its own.** With a stale
   publish (F-W1) a chunk can publish an in-memory tip the reconciliation just
   rolled back; a rollover that reads it commits a boundary row on a base that
   is not durable. The live loop's on-chain gate (`primaryChainContainsPoint`,
   `state.go` 8870) rejects that base. The ungated rollovers have only the
   boundary (`RollbackRunnerMachineRolloverUngatedBug` fails
   `BoundaryOnDurable`). Whether an ungated path can meet a concurrent rollback
   is asserted from reading, not established: the ungated loops are catch-up.
4. **A settle's chain rewind runs outside `blockInsertMutex`.** The settle
   (before `bim`) rewinds the chain through `Chain.Rollback`; a chain insert is
   excluded only by the chain's own lock, not by `bim`. `InsertExcluded` is
   therefore restated for machine mode as "not inside the rewind window", where
   the window is the write turn held outside a settle step. Not shown to be a
   defect (the chain rejects a block that does not extend its tip); not
   modelled beyond that.

### The settle helper (`settleIntentReleasingRewindLocks`)

The machine form is two inputs with revalidation, the design's split, and the
model shows today's unlock/relock window is safe for what it models:

- `MachineSettleYield` (settle between two segments, one conflict) passes
  `SettleBeforeRewindLocks`, `InsertExcluded`, `PlanFresh`, `PinSafe`,
  `TurnOrder` and `FifoGrant` with an insert goroutine, an evaluation goroutine
  and a peer rollback running. The two-segment form and today's raw
  unlock/relock produce the same lock program, so the model cannot tell them
  apart: the split changes who owns the pair of locks, not what any other
  goroutine can do. The gap is real: an insert can run in it, and the settle's
  own recovery writes the chain.
- The revalidation is mandatory. `MachineSettleNoReplanBug` (resume without the
  chain-tip re-read) fails `PlanFresh`: the settle itself moves the chain, so
  the old plan is stale even with no insert.
- Holding either lock across the settle is wrong: `SettleInside` (both held)
  self-waits (`MachineSettleInsideRewindBug`, deadlock); `SettleHoldsInsert`
  (only `bim` kept) fails `SettleBeforeRewindLocks`.
- The rollback boundary stays held across the gap, which is what keeps peer,
  reconciliation and the other rewinds out; the chunk is on the same goroutine.
- Not modelled, asserted from the design: one `gen.Advance` per rewind. A second
  advance on re-entry would discard an insert stamped in the gap.

### New properties, their mutations, their Go checks

| Property | Meaning | Mutation (config) | Go runtime check for R1-R5 |
| --- | --- | --- | --- |
| `TurnOrder` | nobody asks for the boundary while holding the write turn; a heal requests the boundary, then the write turn, in sequence | `TemThenRb` (`MachineTemThenRbBug`, fails `TurnOrder`); `TurnsTogether` (`MachineTurnsTogetherBug`, deadlock: a ticket for both queues behind a boundary holder that waits for the write turn) | `check.Pre` in `Enter(Boundary)`: the caller holds no write `Turn`; the shell's `Enter` takes one level per call |
| `FifoGrant` (action) | a turn goes to the head of its queue | `Barge` (`MachineBargeBug`) | `check.Post` in `Enter`: the granted ticket headed its level |
| `SettleBeforeRewindLocks` | the settle runs outside `blockInsertMutex` | `SettleHoldsInsert` (`MachineSettleHoldsInsertBug`) | `check.Pre` at the top of the settle: the caller owns neither the insert lock nor a write `Turn` |
| `PlanFresh` | the windowed truncation uses a plan read after the last chain write | `SettleNoReplan` (`MachineSettleNoReplanBug`) | `check.Pre` before `RollbackDeferred` in the segment: the tip point read at the loop top equals `chain.Tip()` |
| `PinSafe` (restated, machine) | no machine step needing the fence's write side while holding a lock taken under a pin (the turns must not be) | `HdrTurnUnderPin` (`MachineHdrTurnUnderPinBug`: a pin holder asks for the write turn, the Q1 option a shape) | `lockscan` / architecture rule: no `Enter` between `Pin` and `Unpin` (asserted; no runtime check exists) |
| `InsertExcluded` (restated) | no chain insert writes inside a rewind window | `InsertNoLock`, `ReconNoInsertLock` (`MachineInsertNoLockBug`, `MachineReconNoInsertLockBug`) | existing: the insert and the rewinds take `blockInsertMutex` |
| `IntentBeforeUndo` (`RollbackRunner`) | the durable intent is on when a rollback with blocks emits its undo | `NoIntent` (`RollbackRunnerMachineNoIntentBug`) | `check.Pre` in `emitRollbackTransactionEvents`: the pending intent row is loaded when blocks are non-empty; P10: `intent.Machine` `EmitUndo` requires `Prepared` |
| `UndoBeforeTruncate` (`RollbackRunner`) | peer and recovery emit the undo before the chain and ledger truncation (the reconciliation emits after its commit, by design) | `TruncBeforeUndo` (`RollbackRunnerMachineTruncBeforeUndoBug`) | `check.Pre` at the truncation in `rollbackChainAndStateDeferredDepthIf` and the recovery rewinds: the undo flag is set |
| `BoundaryOnDurable` (existing) | a committed boundary row sits on durable blocks | `RolloverNoBoundary`, `RolloverUngated` | `check.Pre` in the rollover: the boundary is held and the gated base is on chain |

### Results

TLC 2.19, `-workers 7` (a shared host with another TLC running; times are not
comparable), no symmetry, no state constraints, and the deadlock check on in
every config (a Bug config that deadlocks expects it).
Distinct states, depth, wall time. The Bug rows stop at the first violation,
so their counts vary between runs. Verified by reading the final state of
each deadlock: `PeerIntentBug` the peer waits for the barrier it holds;
`InsertUnderPinBug` the insert holds the pin and waits for `bim`, the
reconciliation holds `bim` and waits at the fence's begin; `SettleInsideRewindBug`
the pipeline waits at the settle's `tem` while holding it; `TurnsTogetherBug`
the peer holds `rb` and waits for `tem` behind the iterator's ticket.

| Config | Expected | Result | Distinct / depth / time |
| --- | --- | --- | --- |
| `RollbackLocksMachine` | pass | `TypeOK Exclusive PinSafe TurnOrder SettleBeforeRewindLocks PlanFresh InsertExcluded`, `FifoGrant` | 172,764 / 98 / 3 s |
| `RollbackLocksMachineIntent` | pass | same, pending intent, no peer | 57,720 / 95 / 2 s |
| `RollbackLocksMachineRecon` | pass | same with the reconciliation | 203,840 / 98 / 3 s |
| `RollbackLocksMachineReconIntent` | pass | reconciliation finishing a pending intent under `bim` and the write turn | 68,372 / 95 / 2 s |
| `RollbackLocksMachineLive` | pass | `AllDone` (FairSpec) | 11,112 / 55 / 2 s |
| `RollbackLocksMachineSettleYield` | pass | the same invariants and `FifoGrant`, one in-loop settle, insert, evaluation and peer running | 32,904 / 115 / 1 s |
| `RollbackLocksMachinePeerIntentBug` | Bug | deadlock (F-R3 under `PreflightRecovers`) | 53 / 30 |
| `RollbackLocksMachineInsertUnderPinBug` | Bug | deadlock (F-R1 condition, via the reconciliation) | 789 / 29 |
| `RollbackLocksMachineSettleInsideRewindBug` | Bug | deadlock (self-wait) | 161 / 32 |
| `RollbackLocksMachineSettleNoReplanBug` | Bug | `PlanFresh` | 273 / 51 |
| `RollbackLocksMachineSettleHoldsInsertBug` | Bug | `SettleBeforeRewindLocks` | 907 / 30 |
| `RollbackLocksMachineTemThenRbBug` | Bug | `TurnOrder` | 36 / 8 |
| `RollbackLocksMachineTurnsTogetherBug` | Bug | deadlock | 162 / 15 |
| `RollbackLocksMachineBargeBug` | Bug | action property `FifoGrant` | 21 / 7 |
| `RollbackLocksMachineHdrTurnUnderPinBug` | Bug | `PinSafe` | 75 / 15 |
| `RollbackLocksMachineInsertNoLockBug` | Bug | `InsertExcluded` | 626 / 15 |
| `RollbackLocksMachineReconNoInsertLockBug` | Bug | `InsertExcluded` | 220 / 11 |
| `RollbackRunnerMachine` | pass | `TypeOK SetsMatchDur RollbackPubAfterTrunc PublishedNonceValid BoundaryOnDurable IntentBeforeUndo UndoBeforeTruncate` | 6,569 / 44 / 1 s |
| `RollbackRunnerMachineCrash` | pass | `ConvergedView Recovered NonceHealed IntentBeforeUndo UndoBeforeTruncate` with a crash | 437 / 26 / 1 s |
| `RollbackRunnerMachineRollover` | pass | `BoundaryOnDurable`: the `RolloverRaceBug` scenario under the boundary | 58 / 16 |
| `RollbackRunnerMachineLive` | pass | `AllFinish` | 6,569 / 44 / 2 s |
| `RollbackRunnerMachineRolloverNoBoundaryBug` | Bug | `BoundaryOnDurable` (F-B1, the older code) | 77 / 15 |
| `RollbackRunnerMachineRolloverUngatedBug` | Bug | `BoundaryOnDurable` (boundary without the gate, via F-W1) | about 6,500 / 22 |
| `RollbackRunnerMachineTruncBeforeUndoBug` | Bug | `UndoBeforeTruncate` | 7 / 4 |
| `RollbackRunnerMachineNoIntentBug` | Bug | `IntentBeforeUndo` | 7 / 4 |

The 51 older configs of this directory were re-run after the change: every
verdict is as before and the distinct-state counts of the checked ones are
unchanged (`Current` 4,356, `Target` 8,224, `Adopted` 49,880, `AdoptedIntent`
13,116, `AdoptedLive` 3,576; `RollbackRunnerCurrent` and `Target` 2,868,
`Two` 1,661, `TargetCrash` 958, `TargetClose` 21,007, `TargetLive` 7,423).
The machine bookkeeping (`tq`, `cg`, `pl`; `okIntent`, `okUndo`) is constant in
the older modes.

Findings that differ from the design:

- F-R3 is not kept at `9963ede29` (consequence 1). Design section 6 says it is.
- The rollover under the boundary does not by itself keep `BoundaryOnDurable`;
  the gate matters (consequence 3). Design section 6 says the boundary is what
  `RolloverRaceBug` lacked.
- `UndoBeforeTruncate` holds for the peer and recovery lists only; the
  reconciliation's undo follows its commit in both lists (the two orders are
  kept, as in the three-way table above), so the design's `intent.Machine`
  `UndoEmitted -> ChainTruncated` chain is the peer/recovery order.

### What the Go test must reproduce

| Interleaving | Assertion |
| --- | --- |
| Windowed rewind whose second step reports an intent conflict; between the settle's two turns an insert or the settle's own rewind moves the chain | after the settle, the next truncation target is computed from a chain tip read after the settle (the `beforeWindowedRewindStep` hook runs again before `RollbackDeferred`); the chain ends at the recovery point (`PlanFresh`) |
| Settle called while the caller holds the write turn or `blockInsertMutex` | the call self-waits (today: `Lock` on a held mutex); under the machine a debug check refuses it (`SettleBeforeRewindLocks`, `SettleInsideRewindBug`) |
| Peer rollback with a pending intent at an older point | the intent is completed before `blockInsertMutex` and the chain barrier are taken; no `recoverRollbackIntentLocked` runs inside `RollbackDeferredWithPreflight` (guard against F-R3; passes today) |
| A header pin held while a chain insert waits for `blockInsertMutex`, a reconciliation finishing a pending intent holding it | no path may take `blockInsertMutex` under a pin; a test that forces both with a 60 s timeout deadlocks if one does (`InsertUnderPinBug`) |
| Iterator rollback and a boundary holder that waits for the write turn | each asks for one turn at a time, boundary first (`TurnsTogetherBug`, `TemThenRbBug`) |
| Stale chunk publish after a reconciliation rolled the ledger back, then an ungated rollover | the boundary row is not committed on a base that is not durable (`RolloverUngatedBug`); with the live gate the rollover is refused |

### Not reached, gaps

- Not modelled: the reconciliation's chain-behind branch; start-up intent
  recovery and `ReleaseRolledBackBlocks` as lock programs; `gen.Advance` and
  `Restore`; the rollover's in-memory publish (a boundary-held step with no
  chain write); `Seal` and the close path (`NoWorkAfterClose` is the older
  config); the database worker wait; the three cases of the preflight's
  refusal (a deeper point than the pending intent proceeds and extends it).
- `PinSafe` has a model check but no runtime check; the Go side is a
  `lockscan` rule.
- `FifoGrant` is a design choice: `sync.Mutex` barges, so today's code does not
  satisfy it and the model of the code as it is (`Barge`) fails it by design.
- The model keeps the older `RollbackLocks{Current,Target,Adopted}*` and
  `RollbackRunner{Current,Target}*` configs, which describe `9c3aae104`; the
  `RollbackRunnerCurrentRolloverRaceBug` and `...TargetRolloverRaceBug` configs
  still fail and are historical for the rollover.

### Rows for the root documents (applied)

Applied to `DRIFT.md` as D64, `COVERAGE.md` and `CONCURRENCY.md` as DC46 by the
ledgerstate-write change that added the rollover and seal. As proposed:

| D | Tip machine in the rollback specs (`RollbackLocks`, `RollbackRunner`, `Mode = "machine"`; code `9963ede29`) | No Cardano reference (UNSOURCED): Dingo's own rollback locking | Differences: turns are queue-then-take waits in the lock map; pins refuse (a queued fence writer fails a pin at once); the fence step is atomic, so an in-flight publish is a queued writer; the settle's two segments are the same lock program as today's unlock/relock; the preflight no longer recovers (F-R3 only under `PreflightRecovers`); the reconciliation's chain-behind branch, `gen` and the rollover's in-memory publish are not modelled; the rollover's gate is modelled as `cur` on the chain | Model only | `RollbackLocksMachine*`, `RollbackRunnerMachine*` |

`COVERAGE.md`: rollback lock programs under the machine (turns, refuse pins, the
settle's re-plan, the rollover under the boundary with and without the gate),
intent before undo and undo before truncation. Modelled: `TurnOrder`,
`FifoGrant`, `SettleBeforeRewindLocks`, `PlanFresh`, `PinSafe` (machine),
`InsertExcluded`, `IntentBeforeUndo`, `UndoBeforeTruncate`, `BoundaryOnDurable`.
Gaps: `gen.Advance` per rewind, `Seal`, the chain-behind reconciliation, the
settle's concurrent insert against the chain barrier.

`CONCURRENCY.md`: hazards for the reshape: a settle that keeps either lock
(self-wait or `bim` held); a windowed loop that resumes without re-reading the
chain tip after a settle; a pin holder that asks for a turn; a path that takes
`blockInsertMutex` under a pin while the reconciliation holds it across the
ledger rollback; two turns requested at once; an ungated rollover.
