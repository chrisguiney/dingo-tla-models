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
| `Mut` `Broadcast` | `Wake = "broadcast"`: the shell's channel protocol (below); without it `Wake = "hold"`, today's model |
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

## The shell's wake protocol (`Wake`)

Question: the shell was reshaped at `e6f96e352` (`ledger/internal/tip/shell.go`).
Does its wake protocol lose a wake-up? Before, the channel swap ran in the hold
that granted and each waiter had its own channel; `NoStrandedWaiter` and
`WaiterWoken` were checked against that. Now:

1. `apply` (301): one lock hold steps the machine (grant, park, admit, wake)
   and copies the view. No channel work. Every `F*` action is that hold.
2. `eval` (314), after the unlock, in emitted order: `TurnGranted` and
   `WriterWoken` call `broadcast(&changed)`; `Settle` calls `broadcast(&settled)`.
3. `broadcast` (341): a separate hold swaps the channel (346); the old one is
   closed after the unlock.
4. A parked caller (`pending` 356, `awaitWriter` 367): in one hold it asks the
   machine whether it is admitted; if not it takes the current `changed`
   channel in that hold, unlocks, waits for it to close, and asks again.

`Wake` is not a TLC constant: `Wake == IF Has("Broadcast") THEN "broadcast" ELSE "hold"`,
read from `Mut`, so the 60-odd existing configs stay untouched ("hold" is
today's model, unchanged: same distinct states as before). With `"Broadcast"`
in `Mut`:

| Piece | Model |
| --- | --- |
| the grant | `FBegin`, `FPub`, `FPubStore` and the unpin actions, unchanged: they touch no channel. `WkTrack` (conjoined with every input in `Next`) sees which writers moved from parked to counted in (`Granted`) and which inputs emitted `Settle` (`Settles`) and adds one pending swap each (`wk.cb`, `wk.sb`) |
| the swap | `BSwapC` (`changed`: every writer asleep on the old channel wakes) and `BSwapS` (`settled`: `seq` + 1), each a step of its own, enabled while a swap is owed |
| a parked writer | `WRecheck`: at `ParkB`/`ParkP`, one step that takes the current channel (`wk.st[w] = "open"`); `FWake` (the return) is enabled only when the writer is not asleep on an open channel |
| a channel | not numbered: `"open"` means "the channel the next swap closes", `"closed"` "the one it took was swapped out" |

Properties:

| Property | Meaning |
| --- | --- |
| `NoLostWake` | a writer the machine has counted in (`WokenB`/`WokenP`) is not asleep on an open channel, or about to take one, unless a swap is still owed |
| `WriterRuns` | liveness: a writer that parks is woken AND returns. `WaiterWoken` stops at the machine counting it in; a lost wake leaves the writer at `WokenB` forever, so only `WriterRuns` sees it |
| `NoStrandedWaiter` | now also requires `wk.sb = 0` (no settle swap owed) in its premise: a pinner is not stranded while the swap that wakes it is still to run |

Configs (`Sessions = {s1}`, `Pinners = {p1}` for every Broadcast config: with
two pinners `LeafFoldParkBroadcast` passed 31M distinct states and was still
growing, so the "hold" counts below were taken again at one pinner for a fair
comparison; the original two-pinner counts are in the table above). `-workers 12`:

| Config | Expected | Checks | Distinct states, depth (hold, one pinner) |
| --- | --- | --- | --- |
| `LeafFoldRefuseBroadcast`, `LeafFoldParkBroadcast` | pass | the fold invariants plus `NoLostWake` | 1,208,078 / 53 and 1,685,608 / 53 (hold: 87,661 / 41 and 120,125 / 41) |
| `LeafFoldRefuseBareBroadcast`, `LeafFoldParkBareBroadcast` | pass | the same with a bare publisher | 1,164,835 / 46 and 1,599,817 / 46 (hold: 95,564 / 35 and 130,763 / 35) |
| `LeafFoldRefuseBroadcastLive`, `LeafFoldParkBroadcastLive` | pass | `WaiterWoken WriterNotStarved WriterRuns`, `PinLoop`, per-process fairness plus fairness of the shell's swaps | 75,178 / 34 and 101,272 / 34 (hold: 13,334 / 28 and 17,927 / 28) |
| `LeafFoldParkWakeTakeLateBug` | fail | `NoLostWake`: the waiter rechecks in one hold and takes the channel in a later hold; the grant and its swap fall between (520 states, depth 10) |
| `LeafFoldParkWakeBeforeGrantBug` | fail | `NoLostWake`: the swap and close run before the grant's hold; a recheck between them takes the new channel (719, depth 12) |
| `LeafFoldParkWakeDroppedBug` | fail | `NoLostWake`: a grant emits no broadcast (384, depth 10) |
| `LeafFoldParkWakeDroppedLiveBug` | fail | `WriterRuns` (deadlock check off, the property names it): `WaiterWoken` still holds, the writer is counted in (39,694 states) |
| `LeafFoldParkSettleDroppedBug` | fail | `NoStrandedWaiter`: a `Settle` emits no broadcast, a pinner on the settle channel sleeps forever (629, depth 11) |

Findings:

- The reshaped protocol loses no wake. In every Broadcast pass config a writer
  that parks is woken and returns, and a pinner waiting for the settle channel
  is woken. The recheck and the channel take must be one hold
  (`WakeTakeLate`), the swap must follow the hold that grants
  (`WakeBeforeGrant`), and every grant and settle must broadcast
  (`WakeDropped`, `SettleDropped`).
- The Go comment on `broadcast` is the argument: the input's hold ends before
  the swap's begins, so a waiter that checked before the input holds the old
  channel and is closed by the swap, and a waiter that checks after sees the
  grant and does not wait.
- Runtime checks: `NoLostWake`: a test that parks a `StartTurn`, ends the
  holder, and fails if the waiter does not return; run it with the caller
  delayed between `apply` and `eval` (a hook or a gate on the clock). Nothing
  in the shell can assert it at run time.
- Not modelled: a parked reader's wake under `Fold = "park"` stays a condition
  on the machine (`Shell.StartPin` never waits, so the variant is not built);
  the shell's caller is not held back while its own swap is pending (see
  `DRIFT.md` D68).

## Refinement: are refuse's reader outcomes the fence's?

Question (`DESIGN-tip-machine.md` decision 11): does `Fold = "refuse"` show a
reader anything the fence (`Fold = "fence"`, the code at `9963ede29`) cannot?

How it is checked. `LeafObs.tla` adds a history variable `obs` to
`LedgerLeaf`'s own `Next` (nothing reads it, so behaviours are unchanged): the
ordered log of every observable reader event, `<<"commit", s, snapshotGen, gen,
durable>>` (a session mutates), `<<"stale", s>>` (a session is told stale) and
`<<"grant", p, g>>` (a pinner holds generation `g`). A refused or waiting pin
request is not an event: the fence blocks it, the machine refuses it, and the
reader sees the next grant. `LeafObsFence.cfg` explores the fence with the log
and `leaf-obs.py` writes every log it reaches into `FenceObsSet.tla` (145 logs).
`LeafObsRefuse.cfg` explores refuse with the same constants and checks
`ObsIncluded` (the log is in that set) as an invariant. The logs are
prefix-closed, so this is inclusion of the observable traces, not only of the
final outcomes. The constants are `Writers = {w1, w2}`, `Sessions = {s1}`,
`Pinners = {p1, p2}`, `Rounds = 1`, no symmetry (the log names processes).

| Config | Expected | Checks | Distinct states | Depth |
| --- | --- | --- | --- | --- |
| `LeafObsFence` | pass | the fence's invariants, with the log | 54,180 | 27 |
| `LeafObsRefuse` | pass | `TypeOK SessionCommitsCurrent PinStable IdleConsistent NoStrandedWaiter PinCount ObsIncluded RefusalRetires` | 999,788 | 38 |
| `LeafObsRefuseNoStandsBug` | fail | `ObsIncluded`: the pin grant skips the generation check (mutation `NoStands`), so a reader commits against a generation that is gone, a log the fence cannot show | 172 at the violation | 7 |
| `LeafObsRefuseParkOnPinsBug` | fail | `RefusalRetires`: a request is refused behind a pin with no writer | 245 at the violation | 7 |

Verdict: refuse's reader outcomes are a subset of the fence's, and at these
constants the two sets are equal (145 logs each; the extra check, on a scratch
copy with `Pinners = {p1}` and `Rounds = 2`, gave 51 and 51 logs and the same
inclusion, 857,081 refuse states). Refuse loses no outcome and adds none: the
fence blocks a held-back request until the writer is through, and then the
generation has moved, so the request fails (session) or retries (pinner) in the
fence too. Refuse only fails earlier.

"Every refuse failure is one the fence would also produce after waiting" is the
invariant `RefusalRetires` (`LeafObs.tla`, with `ref`, a history set of the
requests refused because a writer was queued or publishing): while the writer
is still queued or publishing the refused generation may still stand (the fence
would be blocked on its read lock); once the writer is counted in, a transition
is open or the generation has moved on and never stands again. It holds in
`LeafObsRefuse`. It is the same fact as `ParkWakeStale` for the park variant.

What this does not show: timing (refuse returns at once, the fence after the
pins drain), and a pinner's refused request that fails for another reason (the
generation moved between its `Try` and its `Pin` step); that is a retry in
both variants and not an event. The deadlock freedom of refuse is the
`LeafFoldRefuse` result above.

Mutation added to the spec: `NoStands` (`LedgerLeaf.tla`, in `FSPin` and
`FPReq`): the pin grant skips the generation check.

Regenerate `FenceObsSet.tla` after any change to the fence side:
`../../bin/tlc -workers 7 -dump $T/fence.dump -config LeafObsFence.cfg LeafObs.tla`
then `python3 leaf-obs.py $T/fence.dump > FenceObsSet.tla` (spec hash of
`LedgerLeaf.tla` at the commit that adds it). The existing `LeafFold*`,
`LedgerLeafCurrent` configs keep their verdicts and distinct states
(`LeafFoldRefuse` 1,925,636; `LedgerLeafCurrent` 3,383,747).

## Trace export: the `act` variable

Every action sets `act`, the step it took (`Sh`, `WIn`, `PIn` in
`LedgerLeaf.tla`). With `Fold = "refuse"` or `"park"` the steps that are inputs
of the Go coordinator (`ledger/internal/tip/internal/state`, `machine.go`) are
`{"input": {"op": ...}}`: `Begin`, `Publish` (with the next generation),
`PublishDone`, `Finish` (all with `writer`), and `Pin`, `Unpin` (with `by` and
`gen`). A parked request that wakes asks again, so its wake is a `Pin`. The
old fence's steps and the session and pinner steps the coordinator never sees
are `{"shell": name, "by": process}`. `act` is read by no action or property;
each config carries `VIEW vw` (`ovw` for the `LeafObs*` configs), which drops
it from the fingerprint, so the distinct states are unchanged. A process is named in `act` by `ToString` (a string): a model value in `act` made `VIEW` with `SYMMETRY` merge fewer states (`LeafFoldPark` 4,336,451 instead of 2,918,132). The vocabulary
is in the docstring of `scripts/model-traces.py`; drift entry D67.
With `Broadcast` in `Mut` the shell's wake steps are shell steps too:
`SwapChanged` and `SwapSettled` (by `"shell"`), `Pending` and `TakeChannel` (by
the writer). `wk` stays in the `VIEW` (the wake steps read it) and every
Broadcast config carries `VIEW vw`; no corpus trace is exported for a
Broadcast config, so no Broadcast action appears in `corpus/tip`.

## Pin and `EXPECT` lines (review T6, T13)

The header of `LedgerLeaf.tla` now names dingo `ledgerstate-writer` `e3846ec09` and
maps each of F1-F7 to its place there: the fence lives in `tip.Shell`
(`StartPublish`, `StartPin`, `StartTransition`). The `Owner = "gate"` configs
describe that code; the `Owner = "ledger"` configs describe `9c3aae104`, kept as the
history the Bug configs name. Every `*Bug.cfg` carries an `\* EXPECT:` line naming the
property it must violate, which `scripts/run-model.sh` checks.
