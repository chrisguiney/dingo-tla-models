# Ledger leaf clusters (LedgerState refactor, phase 3)

Which phase-3 clusters change a lock, goroutine or ordering when they move
out of `LedgerState`, and the model for the one that does. Dingo source: base
`9c3aae104`. Plan: `~/Design.md`, `~/Code rules.md` ("Locks"), `~/Migration.md`.
The consumed-UTxO pruner no longer exists (`82f0aff46`), so there is no
`prune` cluster.

## Verdict per cluster

| Cluster | Code | Verdict |
| --- | --- | --- |
| `txcheck` fence | `txValidationCommitMutex`, `txValidationTransitions`, settled channel: `state.go` 1580-1587, 2737-2770, 15638-15655, 16194-16199; `chainsync.go` 6390-6531; `verify_header.go` 573-596; `header_admission_settle.go` | **Modelled** (`LedgerLeaf.tla`). The plan gives the mutex to `txcheck.Gate`, but 4 of its 7 lock sites are header pins and publication, and the transition counter is begun by apply, rollover, rollback and the mid-epoch era change. It is a publication fence shared by `tip.Store`, `header.Verifier` and `txcheck`, not txcheck state |
| `ingest` gate | `externalIngest`: `external_ingest.go` 65-160; loop side `state.go` 8462-8470, 9186-9200 | Pure move. One token channel, `pauseMu`, `applyMu`, an atomic generation. The loop takes the token after receiving a read result and releases it after the result; `PauseChainIngest` takes it holding only `pauseMu`; `ApplyTrustedBatch` holds a pause plus `applyMu` and then reaches `transactionEventMutex` through the normal apply path. The token ranks above the writer mutex today and does after; no ordering changes if `apply.Loop` calls `Acquire`/`Release` at the same points |
| `ingest` network hold | `network_hold.go` 25-190; readers `chainsync.go` 416, 1293, 1410 | Pure move, with one rule to keep: `holds.mu` is taken before `chainsyncMutex` (inside `resetNetworkIngestPipeline`), and handlers read `held` as an atomic under `chainsyncMutex`. The hold must stay a lock-free read for `intake.Peers`, and the reset a callback taken at the same position. No goroutine, no new lock |
| `syncstat` | `state.go` 14165-14260, `slot_battle.go`-adjacent `advanceUpstreamTipSlot`, `publishActiveUpstream` | Pure move. Atomics (`syncUpstreamTipSlot`, `syncUpstreamState`) and `GetActiveConnectionFunc`; no ledger lock is taken. Keep the callback out of any lock a new owner adds |
| slot battle | `slot_battle.go` 40-135; `block_event.go` 46; `chainsync.go` 10700-10735 | Pure move. `slotBattleBook.mu` is a leaf (no call under it); the settle callback and the async publish run after it is released. Reads the era from the atomic snapshot |
| forge glue | `state.go` 3980-4010, 14086, 16740-16800 | Pure move. `forgeBlock` runs on the scheduler goroutine; the checker and recorder are atomics. `SetForgedBlockChecker` and `SetSlotBattleRecorder` take `ls.Lock` only to write `config`; keep that write or drop it with the one reader that falls back to `config` |
| acquired pins | `acquired_point_pins.go`; `verify_header.go` 3775-3800; `queries.go` 439-470; `queryview.go` 295, 312 | Pure move. `acquiredPointPins.mu` is a leaf, never held across I/O; the prune callbacks read an atomic epoch cache. The header prune takes it after `deferredHeaderValidationMu` is released; keep that order |

## The model

`LedgerLeaf.tla` is the publication fence. Processes are writers (Begin the
transition, commit, publish under `ls` and the fence, finish, notify), validation
sessions (snapshot, fence R lock, `stillCurrent`, mutate), and header pinners
(try to pin the current generation; on failure wait for the settled channel,
retry). Go's `RWMutex` is modelled with writer preference: a blocked `Lock`
stops new `RLock` calls.

| Constant | Meaning |
| --- | --- |
| `Owner` | `"ledger"` (9c3aae104) or `"gate"` (plan); the protocol is identical, the file records both |
| `Order` | `"LsFirst"` (publisher takes `ls`, then the fence; today) or `"FenceFirst"` |
| `Mut` | mutations, one per `*Bug.cfg`, and the `Await` variant (`TargetAwait`, `TargetAwaitLive`) |
| `BareWriters` | writers that publish with no transition bracket (publish sites that are not between Begin and finish) |

| Property | Meaning |
| --- | --- |
| `SessionCommitsCurrent` | when a session mutates, its snapshot is the published one, the durable state equals what it named, and no transition is open |
| `PinStable` | a held pin keeps its generation and no transition is open |
| `IdleConsistent` | no transition open means published equals durable |
| `NoStrandedWaiter` | a pinner waiting on the settled channel after everything settled has a newer channel than the one it slept on (no lost wakeup) |
| `PinEventuallyHeld` | liveness: every pinner eventually pins |
| deadlock check | on; `Terminated` stutters |

Findings from the model, stated as rules the move must keep:

- `Order = "LsFirst"` is safe only if a pin holder or session takes no `ls`
  lock (`PinnerReadsLs`, `SessionTakesLs` deadlock). The cycle needs a publisher
  outside a transition bracket (`BareWriters`): a bracketed publisher cannot
  hold `ls` while a pin is held, because Begin needs the fence's write lock.
  After the move, `tip.Store.Publish` holds its write lock and takes the gate's
  fence; every gate reader must reach the tip through `tip.Reader` (atomic).
- The fence's W lock in publish is load-bearing only for bare publishers
  (`PublishWithoutFence` with a bare writer fails `SessionCommitsCurrent`).
- `FenceFirst` (gate fence before store lock) also passes, and permits a pinner to read
  the store under its pin. The plan's `tip.Store` write lock is "top of the
  order", which is `LsFirst`; keep it, and keep pinners off store locks.
- Notify after the change: `NotifyEarly` strands a waiter.
- `Repin` waiting through `Generations.AwaitSettled(ctx)` instead of a select on
  a channel taken before the pin attempt (`Mut = {"Await"}`): the method takes
  the channel after the failed attempt, so it must re-read the generation
  (`Now()`) after taking it and return at once if one is current.
  `TargetAwait` and `TargetAwaitLive` pass; without the re-read
  (`TargetAwaitNoRecheck`) a transition that settles between the attempt and
  the channel read strands the waiter (`NoStrandedWaiter`). `ctx` only adds an
  exit and is not modelled.

Abstracted: `leiosSelectionMu`, `transactionEventMutex` (see
`ledgerstate-write`), validation, the header chain add, the epoch tick.
