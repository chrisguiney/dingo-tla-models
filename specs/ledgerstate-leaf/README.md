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
| `Fold` | `"fence"` (the spec above, unchanged: every `Current*` and `Target*` config) or `"refuse"` / `"park"` (the reader machine, below) |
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

## The fold: `tip.Fence` as a reader machine (`Fold = "refuse" | "park"`)

Dingo `9963ede29`, `ledger/internal/tip/fence.go` (`Begin` 75, `Publish` 98,
`Hold` 122, `IfCurrent` 143, `Settled`/`Notify` 159/173) and `generations.go`
(`Pin` 86, `AwaitSettled` 133). The design is `DESIGN-tip-machine.md`
decision 8 (option b) and section 2 (M3): pins are a count in the machine, the
shell's mutex is held for one apply, and a writer that meets pins gets a `Park`
effect; the shell blocks it on a channel after unlocking, and `Wake` admits it.
The machine counts the waiter in before the wake. A queued writer holds back
new pins (writer preference).

How the model reads it. Every machine input is one action; there is no lock.

| Machine input | Action | Rule |
| --- | --- | --- |
| `Begin` | `FBegin`, `FWake` | admitted at once if `pins = 0`, no admitted publish and nobody queued; else queued (`ParkB`) |
| `Publish` | `FPub`, `FPubStore`, `FWake` | same test; admitted sets `pub`; `FPubStore` stores both snapshots, ends the publish, swaps the settle channel |
| `Finish` | `WFinish` (unchanged) | never waits: no pin can be held while a transition is open |
| `Pin(g)` | `FSPin`, `FPReq` | held back by a queued writer or an admitted publish, else `pins+1` only if `g` stands |
| `Unpin` | `FSMut`, `FPHeld`, `FPLater` | `pins-1`; the last pin counts in the queue head |
| held-back pin | refuse: stale or `Wait` for the settle channel at once. park: `Parked`; `FSWake`/`FPWake` re-check the generation |

Sessions (`IfCurrent`) are pins too: pin, mutate, unpin. A pinner reads the
generation (`want`), then asks for it. `Order` must be `"LsFirst"`.

| Property | Meaning |
| --- | --- |
| `PinCount` | the machine's count equals the readers that hold a pin |
| `NoStrandedWaiter` (extended) | a queued writer has a pin or an admitted publish ahead of it; the last unpin counted it in |
| `ParkWakeStale` | park only: a woken parked reader always finds its generation gone |
| `WaiterWoken` | liveness: every parked writer and reader is woken (`FoldFair`: per-process weak fairness) |
| `WriterNotStarved` | liveness: a writer that wants `Begin` or `Publish` is admitted while pinners keep pinning (`PinLoop`) |
| `NoRefusedStanding`, `NoParkedStanding` | probes (the `*ProbeBug` configs): reach a refusal or a park while the generation still stands |

Configs (`-workers 8`; `Sessions = {s1}` keeps the safety runs under 20M
states: two sessions give 15.6M for refuse and 29M for park, 19.3M and 36M with
a bare publisher). Distinct states, depth, wall time on this host:
refuse 1,925,636 / 46 / 9 s; park 2,918,132 / 46 / 11 s; refuse bare 2,253,178
/ 40 / 9 s; park bare 3,410,414 / 40 / 10 s; refuse live 370,710 / 36 / 78 s;
park live 574,659 / 36 / 104 s. The `Current*` and `Target*` configs keep their
verdicts and their distinct-state counts (for example `Current` 3,383,747 /
45, `TargetAwait` 8,954,293 / 47); a Bug config stops at the first violation,
so its count varies between runs.

| Config | Expected | Checks |
| --- | --- | --- |
| `LeafFoldRefuse`, `LeafFoldPark` | pass | `TypeOK FenceExclusive SessionCommitsCurrent PinStable IdleConsistent NoStrandedWaiter PinCount` (park adds `ParkWakeStale`) |
| `LeafFoldRefuseBare`, `LeafFoldParkBare` | pass | the same with a bare publisher |
| `LeafFoldRefuseLive`, `LeafFoldParkLive` | pass | `WaiterWoken`, `WriterNotStarved`, pinners looping |
| `LeafFoldNoRecheckBug`, `LeafFoldNoRecheckPinBug` | fail | park without the re-check on wake: `SessionCommitsCurrent`, `PinStable` |
| `LeafFoldNotifyUnderLockBug` | fail | the wake needs the write side: an unpin with a writer parked waits for every other pin; `WaiterWoken` (deadlock check off, the property covers it) |
| `LeafFoldNoWriterPrefBug` | fail | no writer preference: `WriterNotStarved` |
| `LeafFoldBeginUnderPinBug`, `LeafFoldPublishUnderPinBug` | fail | `PinStable` (the second needs a bare publisher) |
| `LeafFoldEndBeforePublishBug` | fail | `IdleConsistent` |
| `LeafFoldNoAdmitBug`, `LeafFoldWakeHeadOnlyBug` | fail | `NoStrandedWaiter`: the last unpin counts in no one, or only the head |
| `LeafFoldLeakPinBug` | fail | `PinCount` |
| `LeafFoldParkOnPinsBug` | fail | `ParkWakeStale` |
| `LeafFoldPinnerReadsLsBug` | deadlock | the ls rule survives the fold: a parked publisher holds `ls` |
| `LeafFoldRefuseRefusedProbeBug`, `LeafFoldParkParkedProbeBug` | fail (probes) | a refusal or park with a standing generation is reachable |

Findings:

- Both variants keep `SessionCommitsCurrent`, `PinStable`, `IdleConsistent`
  and `NoStrandedWaiter`, and both wake every waiter under fairness, with and
  without a bare publisher.
- A writer that is queued or publishing retires every generation when it is
  admitted (Begin opens a transition, Publish stores a new generation). So a
  pin request held back by a writer can never succeed, in the fence too.
  Refuse fails it at once; the fence and park make it wait for the pins to
  drain and then fail it. `ParkWakeStale` is that fact checked.
- Wake must count in every consecutive queued Begin, not one per wake
  (`LeafFoldWakeHeadOnlyBug`): Begins take nothing exclusive.
- The wake must not need the write side (`LeafFoldNotifyUnderLockBug`); the
  settle swap and the wake of a parked writer run on the unpin that frees it.
- Writer preference is load-bearing for liveness (`LeafFoldNoWriterPrefBug`).
- Runtime checks: `SessionCommitsCurrent`, `PinStable`: in `Machine.Pin`,
  `check.Post(open == 0 && generation == want, ...)`, and in `Begin` and
  `Published`, `check.Pre(pins == 0, ...)` where the writer is counted in.
  `PinCount`: `check.Post(pins >= 0)` in `Unpin`, plus the shell's own count of
  live `Pin` values against `View.Pins` in a debug build. `NoStrandedWaiter`:
  after every apply, `check.Post(!(queued > 0 && pins == 0 && !publishing))`.
  `IdleConsistent`: in `Finish`, `check.Post(open > 0 || published >= committed)`.
  `WaiterWoken`, `WriterNotStarved`: a test (a parked writer returns within a
  timeout once the pins are released; a writer admitted while readers keep
  pinning), and `check.Pre(queued == 0, ...)` where a pin is admitted.
  `ParkWakeStale`: none, it is a statement about a variant not built.
