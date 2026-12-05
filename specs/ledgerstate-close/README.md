# Tip shell lifecycle: one `Close(ctx)` (Q24)

What Dingo's tip shell (`ledger/internal/tip`) refuses at shutdown, what it
waits for, and when the ledger's `closed` flag is stored. It decides queue
item Q24 of the LedgerState refactor: fold `tip.Shell.Seal` into a single
`tip.Shell.Close(ctx)` (development-guidelines 0.10.0: "No `Seal`, `Stop` or
`Shutdown` beside `Close`"; 0.11.0: "No handle outlives its shell's
`Close`").

Spec: `TipClose.tla`. Dingo source: `ledgerstate-writer` worktree at
**`ecf30968c`** (the Seal shape), plus the kept-open validation transition of
`d3cc63596` as merged at `771d2e7df` (`ledger/state.go` 4872-4877, 5097-5110,
5225). No reference implementation has this shell; every rule here is
UNSOURCED against cardano-node and read from the Go code and the guidelines.

The finer-grained turn machine with chunks, rollbacks, post-commit steps and
the corpus is `specs/ledgerstate-write` (`LedgerWrite.tla`, feature `Close`);
this spec adds what that one does not have: transitions, publications, pins,
the facade's `closed` flag as a separate store, the kept-open transition and
liveness.

## The code, traced (ecf30968c)

| Step | Go | What it does |
| --- | --- | --- |
| Close begins | `ledger/state.go` 3442-3474 | second caller replays the first result; then `markClosed` |
| `markClosed` | `ledger/tip_turns.go` 109-120 | `StartTurn(Background, Boundary, Close)` (waits for the boundary holder, uncancellable), `Seal()`, `closed.Store(true)`, `turn.End()` |
| `Shell.Seal` | `ledger/internal/tip/shell.go` 188-196 | one input: `state.Machine.Seal` → `turns.Machine.Seal` |
| `turns.Machine.Seal` | `turns/machine.go` 262-271 | `ErrNoBoundary` unless Close holds the boundary; sets `sealed` |
| what `sealed` refuses | `turns/machine.go` 176-178 | only a `Boundary` request of kind `ForkSwitch` (`ErrSealed`); every other kind, every write request and every queued ticket still proceeds |
| the rest of Close | `state.go` 3478-3760 | block-fetch seal, publish context cancel, pipeline stop, apply-loop drain, fork loop, waits, jobs, clock, pool |
| handles | `shell.go` 160-280, 400-460 | `Turn` (boundary/write tickets, `StartTurn` abandons on `ctx`), `Commit` (inside the write turn; `Leave` refused while open), `Transition` (`StartTransition`, no error result), `Publication` (`StartPublish`, refused only as a regression), `Pin` (`StartPin`, never waits) |
| the kept transition | `state.go` 4872-4877, 5097-5110 (at `771d2e7df`) | a rollback opens a validation transition; if `reconstructTruncateGapBlockNonces` fails it is never ended ("fenced until restart") and `FatalErrorFunc` runs, which shuts the node down: Close runs with that handle open |

The shell has no `Close` and owns no goroutine. Nothing waits for its
handles at shutdown; `markClosed` returns while a chunk may hold the write
turn and later chunks and rollbacks are still granted.

## The model

Processes: `apply` (chunks), `rb` (one rollback: boundary, validation
transition, write turn inside the boundary, commit, nonce repair, publish,
ends), `fork` (reads `closed`, then a `ForkSwitch` boundary request), `hdr`
(one pin), `val` (one turnless validation transition), `closer`
(`LedgerState.Close`). Each shell input is one step (the shell's leaf mutex is
not modelled, as in `LedgerWrite`).

`Shape = "seal"` is the code above. `Shape = "close"` is the proposal:

1. `CloseRefuse` (one input): every later top-level turn request is refused
   with the closed error, and every queued ticket is refused now, in queue
   order. A write ticket that names a held boundary (`RequestWithin`) is kept:
   its rollback runs whole.
2. `CloseDrainTurns`: wait until no turn is held (in-flight chunks and
   rollbacks finish, their commits included), then refuse new transitions,
   publications and pins, and every parked writer.
3. `CloseReturn`: wait until no transition, publication or pin is open;
   return. No handle is outstanding.
4. `CloseStore`: the facade stores `closed`. No turn is held and none can be
   granted, so no turn holder ever sees `closed` change.
5. `CloseJoin`: the ordered Close of the other components joins every
   producer.

The failed nonce repair ends its transition with a `Poison` step: the
handle is gone and the shell is `fenced` for good (no pin is granted, so
validation stays fenced until restart, as the code intends).

### Handles: which `Close` waits for and which it ends

| Handle | `Close` | Why |
| --- | --- | --- |
| queued turn ticket (boundary or write, top-level) | ends it (refused, closed error) | no work has started; P10 open question 2 |
| write ticket inside a held boundary | waits (it is granted) | the boundary's rollback must run whole |
| held `Turn` (boundary, write) and its `Commit` | waits | a commit and a rollback cannot be abandoned half way |
| parked `Transition` / `Publication` (not yet admitted) | ends it (refused) | nothing stored yet; refusal happens only once no turn is held, so no turn holder is refused |
| admitted `Transition`, `Publication` | waits | a snapshot store in progress |
| `Pin` | waits | short, never waits for anything Close holds |
| the kept validation transition | neither: `Poison` ends it before Close and leaves `fenced` | Close would wait for it forever (`TargetKeepOpenBug`) |

## Properties

| Property | Meaning | Today (seal) | Close shape | Mutation that it catches |
| --- | --- | --- | --- | --- |
| `NoHandleAfterClose` | once the shutdown call returned, no handle is outstanding or handed out (0.11.0) | fails (`SealHandleBug`) | holds | `CloseNoWait` (`TargetNoWaitBug`); `CloseInTurnExempt` (`TargetInTurnExemptBug`) |
| `NoLateGrant` | no non-rollback top-level request made after the refusal is granted (case a) | fails (`SealLateChunkBug`) | holds | `RefuseSwitchOnly` (`TargetSwitchOnlyChunkBug`) |
| `QueuedRefused` | no ticket queued before the refusal is granted after it (case b, P10 Q2) | fails (`SealQueuedBug`) | holds | `CloseKeepsQueue` (`TargetKeepsQueueBug`) |
| `NoWorkAfterClose` | no rollback requested after the refusal starts (case c; P10 rule 3.5) | fails (`SealWorkBug`) | holds | `RefuseSwitchOnly` (`TargetSwitchOnlyRbBug`) |
| `ClosedStable` (action) | `closed` changes only while no process but the closer holds the boundary (the F-J1 guard) | holds (`Seal`) | holds | `ClosedEarly` (`TargetClosedEarlyBug`) |
| `CloseReturns`, `AllReturn` (liveness, `FairSpec`) | Close returns; every goroutine returns, granted or refused | not checked | holds (`TargetLive`) | `KeepOpen` and `CloseInTurn` deadlock (`TargetKeepOpenBug`, `TargetInTurnBug`) |

`NoLateGrant`, `QueuedRefused` and `NoWorkAfterClose` partition the grants
made after the refusal: by when the request was made (before or after) and,
for later ones, by kind (rollback or not). A grant is recorded once, so each
Bug config fails exactly the property it names. The seal Bug configs check
only the property they reproduce: the seal shape breaks several at once.

Probes (Bug configs that show a pass is not vacuous): `TargetFencedProbeBug`
(the `Poison` path is reached), `TargetRefusedProbeBug` (Close refuses a
queued ticket).

### P10's shape against 0.11.0

P10 (`DESIGN-P10-rollback.md` section 4, gap C5) recommended calling
`tip.Shell.Close` inside a Close boundary turn the facade takes. Under
0.11.0 that cannot work: a Close that waits for every turn waits for its
caller's own turn and never returns (`TargetInTurnBug`, deadlock); one that
skips the caller's turn returns with that turn outstanding
(`TargetInTurnExemptBug`). The close shape takes no turn: its refusal is
the first input, and the facade stores `closed` after it returns. The F-J1
guard (closed stored while no turn holder can observe the change) still
holds, because no turn is held then and none can be granted
(`ClosedStable`).

## Results

`-workers 12`, heap 6g, TLC 2.19 (`.tools`), one run at a time. A Bug
config's states are those found before the violation.

| Config | Expected | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `TipCloseSeal` (`TypeOK`, `ClosedStable`) | pass | ok | 80,873 | 29 | 4s |
| `TipCloseTarget` (all invariants, `ClosedStable`) | pass | ok | 22,856 | 29 | 2s |
| `TipCloseTargetLive` (`CloseReturns`, `AllReturn`) | pass | ok | 22,856 | 29 | 7s |
| `TipCloseSealHandleBug` | Bug | fails `NoHandleAfterClose` | 47 | 11 | 2s |
| `TipCloseSealLateChunkBug` | Bug | fails `NoLateGrant` | 54 | 15 | 2s |
| `TipCloseSealQueuedBug` | Bug | fails `QueuedRefused` | 50 | 14 | 3s |
| `TipCloseSealWorkBug` | Bug | fails `NoWorkAfterClose` | 51 | 15 | 2s |
| `TipCloseTargetNoWaitBug` | Bug | fails `NoHandleAfterClose` | 389 | 10 | 2s |
| `TipCloseTargetKeepsQueueBug` | Bug | fails `QueuedRefused` | 136 | 17 | 2s |
| `TipCloseTargetSwitchOnlyChunkBug` | Bug | fails `NoLateGrant` | 57 | 16 | 2s |
| `TipCloseTargetSwitchOnlyRbBug` | Bug | fails `NoWorkAfterClose` | 32 | 15 | 2s |
| `TipCloseTargetClosedEarlyBug` | Bug | fails `ClosedStable` | 32 | 15 | 2s |
| `TipCloseTargetInTurnBug` | Bug | deadlock (closer at `c_turns` holding its own boundary) | 188 | 16 | 2s |
| `TipCloseTargetInTurnExemptBug` | Bug | fails `NoHandleAfterClose` | 5 | 5 | 2s |
| `TipCloseTargetKeepOpenBug` | Bug | deadlock (closer at `c_hand`, `trans = {"rb"}`) | 46 | 15 | 2s |
| `TipCloseTargetFencedProbeBug` | probe | fails `NeverFenced` | 1,459 | 9 | 1s |
| `TipCloseTargetRefusedProbeBug` | probe | fails `NeverQueuedRefused` | 696 | 8 | 2s |

The seal shape has more states than the close shape on the same constants
(80,873 against 22,856): after `markClosed` returns, chunks, rollbacks and
pins keep interleaving with the rest of Close; under Close, every later
request ends at its refusal.

## Not modelled

- The context deadline of `Close(ctx)`: the waits are unbounded, so a wait
  that cannot end is a deadlock here. In Go the deadline ends it and the
  error names the outstanding handles.
- A chunk holding the write turn blocked on a full ordered lane (F-W5): the
  lane drains in `LedgerWrite`; a subscriber that never drains would hold
  Close until its deadline. See `DESIGN-Q24-close.md` (open question 3).
- The publication refused to a chunk that left its write turn after
  `CloseDrainTurns`: modelled (the chunk ends `refused`); its consequence,
  the published tip one chunk behind the durable tip after Close, is not a
  property here.
- `End()` after Close (a no-op or the closed error): not modelled; a Go
  table test.
