# Header, nonce, era and params owners (LedgerState refactor, phase 5)

The four owners phase 5 creates from `LedgerState` fields: `header.Verifier`,
`nonce.Book`, `era.Book`, `params.Book`. Dingo source: base `9c3aae104`
(worktree `ledgerstate-baseline`, `ledger/`). Plan: `~/Design.md` (components),
`~/Code rules.md` ("Locks", "Goroutines"), `~/Migration.md` (phase 5),
`~/Glossary.md` (nonces). The Agda spec has no nonce, header or hard-fork
rule; the ledger-state parts are consensus rules read from the Go code
(`ouroboros-consensus`: `Protocol/Praos.hs`, `HardFork/History/Summary.hs`),
so every rule here is UNSOURCED against the spec.

## Verdict per owner

| Owner | State | Verdict | Why |
| --- | --- | --- | --- |
| `header.Verifier`: verdict cache (`statelessHeaderVerdictCache`, `header_verdict_cache.go`) | one leaf mutex, keyed by header identity and epoch nonce, successes only | pure move (already in `internal/header` after P1) | answers are a function of the key; no lock is held across a call out |
| `header.Verifier`: fork nonce and path caches (`forkHeaderNonceCacheMutex`, `fork_header_nonce.go`, `peer_fork_opcert.go`, `verified_peer_ancestry.go`) | 12 lock sites, all leaf; entries stamped with a verification generation | pure move; `HdrLocks` checks the only new rule: intake releases `peerHeaderHistoryMu` before calling the cache (`removePeerForkNoncePrefix` is under it today, F-N4) | no call out under the lock; `verify()` runs unlocked (1484-1494) |
| `header.Verifier`: admission records (`admissionVerifiedMu`, `chainsync.go` 640-694, `state.go` 7240) | one leaf mutex; `markAdmissionVerified` reads the tip atomically BEFORE locking; `consume` checks the generation AFTER unlocking | pure move | leaf both ways |
| `header.Verifier`: deferred markers (`deferredHeaderValidationMu`, `...BoundMu`, `chainsync.go` 569-1280, `verify_header.go` 3640-3835) | in-memory set + floor, durable rows + floor, two mutexes, one AfterCommit delete | **modelled** (`HdrMarkers`); the move changes no action, the model fixes what the move must keep | the safety argument is an order of durable and in-memory steps (floor before delete, delete after commit, restore after a re-deferral) |
| `nonce.Book` | tip block nonce, epoch cache, `epochNonceHexCache`, `nextNonceReadyEpoch`; four writers (apply, rollover, rollback with its heal, eager advance) plus startup heals | **modelled** (`HdrNonce`) | several concerns write the same state; the rollback publishes an empty nonce and repairs it in a second publication |
| `era.Book`: era list, shape, stability windows, fork summary | immutable config, `cachedShape` atomic | pure move | read-only; only `calculateStabilityWindow` (6455) takes `ls.RLock`, to read the era (see below) |
| `era.Book`: `transitionInfo` + trigger evaluation | two goroutines, one in a wait group, one in none; generation counter; Close | **modelled** (`HdrEra`) | goroutine ownership and the join at Close change |
| `params.Book` | `computePParams`/`forecastPendingPParamUpdate` read rows and write nothing shared; every write of `currentPParams`, `prevEraPParams` is under `ls.Lock` followed by a publish (state.go 5189-5202, 6230, 8908, 11163, 12256) | pure move | functions of (epoch, era, cache, txn); publication stays with `tip.Store` |

## Every writer and reader, with the locks they hold

### Deferred markers (`header.Verifier`)

| Who | Where | Holds | Does |
| --- | --- | --- | --- |
| admission, blockfetch handler | `chainsync.go` 7097-7130 | fetch mutex (released around the row write via `withBlockfetchMutexReleased`) | mark in memory (DH), persist row, bound, undo on stale batch |
| bound | 584-638 | `BoundMu`; DH only for the snapshot and the apply of the eviction | persist floor, evict, delete rows (DH per key to test membership) |
| apply | `state.go` 10530 -> `chainsync.go` 1208 | writer mutex, transaction | take (DH), durable read, verify; `clearPersistentDeferredHeaderValidation` registers the row delete in `AfterCommit` (1086); first in the post-commit order (M-WRITE) |
| discard of a stale batch | `chainsync.go` 8209, 8327 | fetch mutex | clear memory, delete row at once (no transaction) |
| snapshot retention guard | `verify_header.go` 3764 | none while reading the tip and `calculateStabilityWindow` (`ls.RLock`), then DH; prune with DH released | evict beyond the rollback horizon, compute the floor, delete rows |
| startup | `state.go` 3109 -> `chainsync.go` 977 | none | rebuild memory and floor from the rows, bound |
| readers | `header_validation_recovery.go` 89, `leios_apply.go` 114, `state.go` 7580-7675 | DH (leaf) | `deferredHeaderSource` |

DH never wraps a call out. `BoundMu` -> DH only. Block apply takes DH inside its
transaction and never `BoundMu` or `ls`; the comment at `state.go` 2001-2018 and
`chainsync.go` 767-771 says "ls lock -> DH" and "single SQLite write connection":
both are stale (apply holds no `ls` lock in the body, the database is Badger).

### Nonce and epoch cache (`nonce.Book`)

| Writer | Where | Lock | Publication |
| --- | --- | --- | --- |
| chunk apply: tip, tip nonce | `state.go` 10069-10077 | `ls.Lock` after the writer mutex is released (F-W1 window) | `publishSnapshotsLocked` |
| rollover: cache, epoch, era, pparams | 8904-8909 | `ls.Lock` | same |
| rollback: cache from rows, tip nonce from the truncation | 5163-5249 | `ls.Lock`, writer mutex held outside | publish 5256 |
| rollback heal: tip nonce repaired | `heal_truncate_gap_nonce.go` 440-449, called 5274 | second `ls.Lock` | second publish |
| eager advance | `verify_header.go` 3938-3975 | `ls.Lock` | publish |
| mid-epoch era change | `mid_epoch_era.go` 239-242 | `ls.Lock` | publish |
| startup: load, Mithril and truncate heals | `state.go` 12150, 12252, 12626; `heal_mithril_gap_nonce.go` 440 | before any subscriber | publish |
| `nextNonceReadyEpoch` | 4213 (slot-tick handler), 4234 (rollback) | none, atomic Load then Store | event |
| `epochNonceHexCache` | `verify_header.go` 3552 (`epochNonceHex`) | `ls.RLock`, then `ls.Lock` on a miss; cleared under `ls.Lock` by every writer above | none |

Readers take the consensus snapshot (epoch cache, era, transition) and the tip
snapshot (tip, tip nonce) from atomics. `publishSnapshotsLocked` stores the
consensus snapshot first, then the tip. Readers that need both use the
generation-paired load (`loadStateSnapshots`); `advanceEpochCacheToSlot` and
`computeEpochNonceForSlot` (`verify_header.go` 3896, 4103) load them apart.

### Era evaluation (`era.Book`)

`queueProtocolVersionBumpEvaluation` is called under `ls.Lock` at 5245
(rollback), 8928 (rollover), 10110 (chunk), `mid_epoch_era.go` 245;
`evaluateHardForkInitiationStability` at 5246 and 10111. Readers of
`transitionInfo` use the consensus snapshot (6508, 8376, 8408, queries); the
direct reads (11291-11830) are under `ls.Lock`. The protocol-version goroutine
is registered in `protocolVersionEvalWG` under `protocolVersionEvalMu` and
joined by Close (3839-3841). The stability goroutine (11750) is in no group.

## The models

| Module | Subject | Configs |
| --- | --- | --- |
| `HdrLocks` | paths of the owners against `ls`, fence, writer, intake, gather, fetch; deadlock search | `Current`, `Target` (three threads); Bug: `TargetEraBookFirst`, `TargetNbUnderLs`, `CurrentVerifyUnderPin`, `CurrentMithrilBf`, `TargetMithrilBf`, `TargetReachUnderPin`; `TargetVerifyUnderPin` and `TargetReach` pass |
| `HdrMarkers` | deferred markers: admission, bound, apply, AfterCommit delete, crash, rollback | `HdrMarkers`; Bug: `DeleteBeforeCommit`, `DelBeforeFloor`, `ResidualPin`, `NoRestore` |
| `HdrEra` | trigger evaluation goroutines, generation, Close; `Mode = "pull"`: the P5 scans as standing `Next(ctx)` loops | `Current`, `Target`, `TargetPull`, `CurrentLive`, `TargetLive`, `TargetPullLive`; Bug: `CurrentHfiAfterClose`, `CurrentStaleCommit`, `TargetStaleCommit`, `TargetCloseHoldsLs`, `TargetJoinBeforeCancel`, `TargetNoRerun`, `TargetPullNoRerun`, `TargetPullNoWake` |
| `HdrNonce` | tip nonce and epoch cache writers, the two-store publication, the rollback heal | `Current`, `Target`, `TargetAtomic`, `TargetGuarded`; Bug: `CurrentGapWindow`, `CurrentTornRead`, `CurrentEagerStale`, `TargetEagerStale`, `TargetNoHeal`, `TargetRestoreEarly`, `TargetRolloverNoCache` |
| `HdrNonceReady` | the `nextNonceReadyEpoch` gate: slot-tick Load/read/Store against the rollback's reset and publish, and the leader schedule consumer | `Current`, `Locked`, `Keyed`; Bug: `CurrentGate`, `CurrentSchedule`, `CurrentStaleEvent`, `CurrentBelowCutoff`, `CasGate`, `KeyedStaleEvent`, `KeyedBelowCutoff` |

Current-versus-target mapping. `Mode = "current"` is the code; `"target"` is
the plan. The target keeps every action of the current model and changes only
what the ownership changes: the lock a step takes (`HdrLocks`) and who joins a
goroutine (`HdrEra`). Observable event sequences (published `(tip, nonce,
cache tail, transition)` per generation; marker row writes and deletes;
transition publications) are produced by the same actions, so a target
behaviour is a current behaviour except where a configuration says otherwise:
`HdrEraTarget` joins the stability goroutine at Close (the one narrowing, F-H1)
and `HdrNonceTargetAtomic` publishes the repaired nonce with the truncation
(optional narrowing, F-H2; not required for a pure move).

### In English, and Literally

`HdrLocks`: no sequence of the modelled paths deadlocks. *Literally:* TLC finds
no reachable state in which every thread is blocked and some thread has not
finished (`Terminated` stutters only when all are idle).

`NoUnverifiedApply` (`HdrMarkers`): a block admitted with its header check
deferred is never committed without that check, across eviction, retry, crash
and rollback. *Literally:* every committed block that ever had a marker was
verified in the attempt that committed.

`NoLostPin`: a crash does not drop the retention pin of an unapplied deferred
block. Fails in the code (the documented residual, `ResidualPin`).

`NoStaleCommit`, `NoDbAfterClose`, `CloseJoined`, `RerunHonoured`, `EvalsFinish`
(`HdrEra`): a result computed before a rollback is never committed after it;
after Close returns no evaluation reads the database; no evaluation goroutine
outlives Close; a request that arrives during a flight is evaluated; every
started evaluation finishes. `RequestServed` (`Mode = "pull"`): the version
loop never parks in `Next` with an empty slot while a request made before the
transition became Known is still untaken. *Literally:* a ghost `pvOwed` is set
by every request and cleared when `Next` takes a snapshot or the commit makes
the transition Known; it is FALSE whenever the loop is in `Next` with no
pending request and the transition is not Known.

`GateFresh`, `ScheduleFresh`, `NoStaleEvent`, `NoEventBelowCutoff`, `NoStaleSchedule`
(`HdrNonceReady`): once the rollback and the replay are done and a tick has run
again, the gate is stamped with the post-rollback nonce and the next epoch's
schedule is the post-rollback one; no ready event is published after the
rollback on pre-rollback data, or while the tip is below the cutoff; a held
schedule is never from the pre-rollback nonce. `GateFresh`, `ScheduleFresh`,
`NoStaleEvent` and `NoEventBelowCutoff` fail in the code (F-H4); `NoStaleSchedule`
holds, because the consumer reads the nonce when it computes and drops a result
of an older schedule generation. `CasGate` shows that replacing the Store with a
CompareAndSwap does not help (the reset is a no-op when the gate is already 0);
`Locked` (the tick holds a mutex from its snapshot load to the publish, the
rollback from the reset to the publish) and `Keyed` (the gate stores the nonce it
emitted for, no reset, tip gate re-read with the nonce) pass.

`PairedConsistent`, `NonceRepairedBeforeRestore` (`HdrNonce`): a paired reader
sees the cache cover the tip's epoch; the restore event is emitted only after
the published nonce is the tip's. `PublishedNonceMatchesTip`, `UnpairedConsistent`
and `EagerFresh` fail in the code. `HdrNonceTarget` checks `UnpairedConsistent`
with `UnpairedOn = FALSE`: the target has no unpaired reader (every load in
`nonce.Epochs` is paired), so it holds by construction there.

### Constants

`Mode`, `Mut`; `HdrLocks`: `Threads`, `Runs`; `HdrMarkers`: `NB` blocks,
`Limit` (marker cap), `MaxAdm`, `MaxCrash`, `MaxRb`; `HdrEra`: `MaxSites`,
`MaxEpoch`, `CloseOn`, `JobNever` (`Mode` may be `"pull"`); `HdrNonce`: `NT` tips, `EL` tips per epoch,
`MaxEp`, `MaxRb`, `Gap` (a rollback may leave the nonce empty),
`UnpairedOn`, `Atomic`, `EagerGuard`; `HdrNonceReady`: `Mode`, `RestoreOn`,
`MaxTicks`.

## What the models say

1. **Lock order.** The target's new leaf locks (`NB` for the hex cache, `FC`,
   `DH`, `BD`) create no cycle with `ls`, fence, writer, intake, gather and
   fetch. Taking `ls.RLock` and `ls.Lock` in `epochNonceHex` (today, the hot header
   path) is harmless only because verification never runs under the generation
   pin (`CurrentVerifyUnderPinBug` deadlocks, `TargetVerifyUnderPin` does not):
   moving the hex cache into `nonce.Book`'s own leaf lock removes that
   discipline. `calculateStabilityWindow` (6455) must read the published era, not
   `ls.RLock`, once `era.Book` owns it (it is called under the gather lock and
   under intake). `nonce.Epochs.Reach` (the block face's epoch extension)
   keeps a publisher write under the writer, `WR -> DH`, then `LS -> FE`:
   `TargetReach` finds no deadlock against every other path. The same write
   from a thread holding the generation pin deadlocks
   (`TargetReachUnderPin`): the pin holder waits for `LS` while a publisher
   holding `LS` waits for the fence's write lock. So the advance is not freed
   from the publisher; `W -> ls(W)` stays, and `G(R) -> ls(W)` is excluded
   only by the rule that no pinned path calls `Reach`.
   Two inversions the plan can introduce are caught:
   `era.Book` locking its own mutex before `tip.Store`'s write lock, and the
   `nonce.Book` hex cache calling out to `tip.Reader` under its lock.
2. **Goroutines.** The plan lists "protocol version and hard-fork stability
   evaluation" as one joined goroutine; only the first is joined (F-H1). The
   target joins both in `era.Book.Close`, which must run after `publishCtx` is
   cancelled (`TargetJoinBeforeCancelBug`) and must not hold `ls`
   (`TargetCloseHoldsLsBug`).
   The pull shape (`Mode = "pull"`, DESIGN-header 4.3 and 7.2) keeps every
   property: a request fills a one-slot pending request, the loop takes it in
   `Next`, the publisher commits under the generation guard and `Settle`
   promotes a request that arrived during the flight (`TargetPull`,
   `TargetPullLive`). `RequestServed` fails when a request during a flight is
   dropped (`TargetPullNoRerun`). A `Next` that waits only for a request and
   not for `ctx.Done()` (`TargetPullNoWake`) does not let Close return with a
   live loop: `g.Wait()` blocks for ever with both loops parked in `Next`, so
   the failure is a deadlock at the join, not a `CloseJoined` violation (no
   join that waits can return early).
3. **Markers.** The move must keep: floor persisted before any row delete; row
   delete in `AfterCommit` only; re-test and restore after a delete.
4. **Nonce.** The rollback publishes the new tip with an empty nonce and repairs
   it in a second publication after `ls` is released (F-H2); the restore event
   waits for the repair. A pure move keeps both publications, so a reader in
   between sees an empty tip nonce.

5. **Ready gate (F-H4).** The rollback's reset (5252) precedes its publish
   (5256) and neither is serialized with the tick, which holds no lock: a tick
   that runs between them, or that straddles the reset, stores the gate for the
   pre-rollback nonce (or below the cutoff) and publishes an event; the gate then
   suppresses the ready event for the rest of the epoch. The event carries epoch
   numbers only and the consumer reads the nonce when it computes, so no stale
   nonce is used (`NoStaleSchedule` holds); the loss is the next epoch's schedule
   precompute, which the epoch transition and the on-demand compute still do.
   `ConsensusStateRestored` re-queues the ready epoch only when the tip is
   already at the cutoff, which a deep rollback is not.

Not modelled: `ConsensusStateRestoredFunc` consumers, the verdict cache (a
function of its key), the `epochNonceHexCache` value (a pure function of the
nonce), pparams computation, startup heals (single-threaded before subscribers),
Mithril import.

## P5 prerequisites

- P4 gives `mithrilLedgerSlot` (written once at `state.go` 3381 during `Start`)
  and `validationEnabled` (set from config at 2627, flipped true once at 10089)
  atomic owners so `validationStateSnapshot` and `mithrilLedgerSlotSnapshot`
  stop taking `ls.RLock`; P5 moves the Mithril slot to `nonce.Book`
  (`slotCoveredByMithril` is a Verifier input, `heal_mithril_gap_nonce.go` 74 and
  `verify_header.go` 3005-3040 read it).
- `era.Book.StabilityWindow` reads the published era.
- The hex cache moves with `nonce.Book`, keyed by `(epoch, nonce)` as today.
- Marker deletes stay in the transaction's `AfterCommit`, first in the post-commit
  list; the writer (P6) must call the Verifier's method, not reorder it.
- Keep `PrunePoolSnapshotsWithRetentionFloor`'s order (read tip and window, then
  DH, prune with DH released, delete rows).
