# Tip shell lifecycle: one `Close(ctx)` (Q24)

What Dingo's tip shell (`ledger/internal/tip`) refuses at shutdown, what it
waits for, and when the ledger's `closed` flag is stored. It decides queue
item Q24 of the LedgerState refactor: fold `tip.Shell.Seal` into a single
`tip.Shell.Close(ctx)` (development-guidelines 0.10.0: "No `Seal`, `Stop` or
`Shutdown` beside `Close`"; 0.11.0: "No handle outlives its shell's
`Close`").

Spec: `TipClose.tla`. Dingo source: `ledgerstate-writer` worktree at
**`ecf30968c`** (the Seal shape; re-read for Q24b at **`8c87b0061`**, where
the cited lines are unchanged), plus the kept-open validation transition of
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

## Q24b: the ordered Close (the user's rulings)

The rulings on the first pass: Close means Close (after it returns the
published tip is the durable tip), reached by close order; Close may wait,
but write holders must respect its deadline; the machines track holders as
state and need one `Close` input; the fence is machine state. The features
(switches in `Mut`) `Ordered`, `OneInput`, `Deadline`, `Lane` and
`MachineFence` model them; without them the spec is the first pass, and
every first-pass config keeps its verdict and state count.

`LedgerState.Close` as one ordered sequence (`Ordered`):

| # | Closer step (pc) | What it does | Go (design) |
| --- | --- | --- | --- |
| 1 | `CloseStop` (`c_idle` -> `c_stop`) | one deadline armed (`DeadlineFire` may fire from here on); the rollback sources (`rb`, `fork`) start nothing new (`Stopping`) | compute the deadline; refuse new rollbacks; unsubscribe the chain-sync handlers |
| 2 | `CloseRollbacks` (`c_stop` -> `c_apply`) | join `rb` and `fork`: a rollback granted its boundary runs whole and publishes; then the apply loop and the turnless transitions (`val`) start nothing new (`ApplyStopping`) | `UnsubscribeAndWait`, `forkValidations.Wait`, reconcile and intent joined; cancel `processBlocks` |
| 3 | `CloseProducers` (`c_apply` -> `c_ref`) | join `apply` and `val`: a chunk in its write turn commits, runs its steps and publishes (blocked on a stuck lane, it abandons the events once the deadline ends) | `processBlocksWG.Wait`; the joins are plain waits |
| 4 | `CloseRefuse` (`c_ref` -> `c_hand`) | `tip.Close`'s one input (`OneInput`): refuse every new request, queued ticket and parked writer | `state.Machine.Close` |
| 5 | `CloseReturn` (`c_hand` -> `c_store`) | wait until idle (no turn, transition, publication or pin), or until the deadline ends: then an error naming what is outstanding (`closeErr`) | `tip.Shell.Close` waits on the View |
| 6 | `CloseStore` (`c_store` -> `c_join`) | store `closed` | `ls.closed.Store(true)` |
| 7 | `CloseJoin` | the rest of Close (pool, clock, jobs) | as today, after step 6 |

The order inside the producers (rollback sources before the apply loop) is
shown in `LedgerWrite` (`MachineCloseApplyFirstBug`): `TipClose` has no
tips, so the apply loop's heal of a rollback's stale publish is not here.

New properties:

| Property | Meaning | Ordered (pass) | Mutation that it catches |
| --- | --- | --- | --- |
| `NoLostPublish` (action) | a committed chunk's publication is never refused: `TipClose`'s form of `LedgerWrite`'s `ConvergedTip` | holds | the first pass's order (`TipCloseTipFirstLostPublishBug`) |
| `CloseFindsIdle` (action) | `tip.Close`'s refusal finds no turn held or queued and no writer parked, admitted or publishing, so a second input would fire at once | holds | the first pass's order (`TipCloseTipFirstBusyBug`) |
| `RollbackWhole` (action) | a rollback granted its boundary is never refused its transition or publication | holds | `OneInput` in the first pass's order (`TipCloseTipFirstOneInputBug`) |
| `NoPinUnrepaired` | after a failed nonce repair no pin is granted (the published tip is not the repaired one) | holds (both fence forms) | `EndThenFence` (`TipCloseOrderedEndThenFenceBug`) |
| `NoHandleAfterClose` (changed) | once Close returned without an error, no handle is outstanding; with the deadline ended it returns an error naming them (`closeErr`) | holds | as before |
| `CloseReturns` (liveness, `FairSpec`) | Close returns, the lane stuck or not | holds (`TipCloseOrderedLive`, with `AllReturn`) | `IgnoreCtx` (`TipCloseOrderedIgnoreCtxBug`); no deadline at all deadlocks (`TipCloseOrderedNoDeadlineBug`) |

Probe: `TipCloseOrderedAbandonProbeBug` (`NeverAbandons`) shows a holder on
a stuck lane abandons once the deadline ends, so the deadline path is
reached in the pass configs.

One input against two (`OneInput`, the ruling's question "do the machines
need to know about handles?"): with the ordered Close, `TipCloseOrdered`
(one input) and `TipCloseOrderedTwoInput` pass the same invariants and
properties, `CloseFindsIdle` included: at the refusal nothing is held, so
the two-input shape's second input would fire at its first chance (28,645
against 28,695 states, the difference being the extra closer step). In
the first pass's order one input fails `RollbackWhole`, which is why the
first pass had two.

The fence (`MachineFence`): the failed repair calls `Shell.Fence()` (the
machine sets `fenced`) and then `Transition.End()`; `TipCloseOrderedMachineFence`
passes. The order is load-bearing: `End` first opens a window in which a
pin is granted against the un-repaired tip (`EndThenFence`).

### Results (Q24b)

`-workers 12`, heap 6g, TLC 2.19, one run at a time; `Chunks = 2`, every
process on and `Keep = TRUE` unless the config says otherwise.

| Config | Expected | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- | --- |
| `TipCloseOrdered` (`TypeOK NoHandleAfterClose NoLateGrant QueuedRefused NoWorkAfterClose NoPinUnrepaired`; `ClosedStable NoLostPublish RollbackWhole CloseFindsIdle`) | pass | ok | 28,645 | 29 | 1s |
| `TipCloseOrderedLive` (`CloseReturns AllReturn`) | pass | ok | 28,645 | 29 | 2s |
| `TipCloseOrderedTwoInput` (as `TipCloseOrdered`) | pass | ok | 28,695 | 30 | 1s |
| `TipCloseOrderedMachineFence` (as `TipCloseOrdered`) | pass | ok | 30,277 | 30 | 1s |
| `TipCloseOrderedEndThenFenceBug` | Bug | fails `NoPinUnrepaired` | 87 | 16 | 1s |
| `TipCloseOrderedIgnoreCtxBug` (`CHECK_DEADLOCK FALSE`, reason in the cfg) | Bug | fails `CloseReturns` (apply at `a_lane`, closer at `c_apply`) | 1,328 | 10 (trace) | 1s |
| `TipCloseOrderedNoDeadlineBug` | Bug | deadlock (apply at `a_lane`, closer at `c_stop`) | 517 | 11 | 1s |
| `TipCloseOrderedAbandonProbeBug` | probe | fails `NeverAbandons` | 283 | 8 | 1s |
| `TipCloseTipFirstLostPublishBug` | Bug | fails `NoLostPublish` | 1,489 | 9 | 1s |
| `TipCloseTipFirstBusyBug` | Bug | fails `CloseFindsIdle` | 228 | 7 | 1s |
| `TipCloseTipFirstOneInputBug` | Bug | fails `RollbackWhole` | 87 | 10 | 1s |

Before (`fea9c67`) against after on identical constants: every first-pass
config was rerun on this spec with its verdict unchanged; the pass configs
keep their counts (`TipCloseSeal` 80,873 / 29, `TipCloseTarget` and
`TipCloseTargetLive` 22,856 / 29). The new variables (`ctxDone`,
`laneStuck`, `closeErr`, `unrep`) are constant in those configs or follow
from existing ones (`unrep` with `fenced` or the kept transition), so they
add no state. The ordered Close on the same constants plus `Ordered`,
`OneInput`, `Deadline`, `Lane`: 28,645 states (+25% over `TipCloseTarget`:
the deadline's timing and the lane's two initial states, against the
requests the ordered Close no longer refuses).

### Classification of the modelled Go (8c87b0061)

| Function | Status |
| --- | --- |
| `LedgerState.Close` (`state.go` 3442-3770) | modelled as the ordered sequence (a design; today's order is `TipCloseSeal*`): `NoLostPublish`, `CloseFindsIdle`, `CloseReturns`; `ConvergedTip` in `LedgerWrite` |
| `markClosed`, `Shell.Seal`, `turns.Machine.Seal` | modelled (today): the `TipCloseSeal*Bug` configs |
| `withRollbackBoundary`, `startWrite`, `startWriteIn` (`tip_turns.go` 126-175): uncancellable turn waits | modelled: turn waits never observe the deadline; every wait ends by grant (holders release) or refusal |
| `submitBlockApplyDBTxn` (`tip_commit.go` 37-91) and the ordered-lane publish (`block_event.go` 466-479) | modelled as the write holder (`a_w`, `a_lane`); the lane publish observes `publishCtx` today, which Close cancels at its top (`state.go` 3491), not at the deadline |
| `SubmitAsyncDBOperation` wait for the pool (`state.go` 377-395, called from `submitDBTxnOperation` 412-431) | gap: takes no context; not modelled under the deadline (the pool runs until step 7) |
| `Shell.awaitWriter` (`shell.go` 436-450) | modelled as the parked writer; a gap for the deadline: it does not observe its context (it is never blocked on a producer once producers are joined) |
| `beginTxValidationTransition` (`tip_transition.go` 18-27) | modelled (`val`); stopped with the apply loop |
| the failed nonce repair (`state.go` ~5101 at `771d2e7df`) | modelled: `Transition.Fence()` or `Shell.Fence()` then `End` (`NoPinUnrepaired`) |
| `ls.closed` reader at `state.go` 4849 | documented: under the ordered Close a rollback never sees `closed` set (`ClosedStable`); the read stays and returns an error |
| the 21 other `closed` readers | gap (read, not modelled) |

## Not modelled

- The deadline is modelled only under `Deadline`: it is a flag a timer sets
  once Close began, not wall-clock time. Without it the waits are
  unbounded, so a wait that cannot end is a deadlock.
- The events a holder abandons at the deadline (`a_lane`) are not tracked
  here; `LedgerWrite`'s `ConvergedEvents` is the property they break, and
  Close then returns an error.
- The publication refused to a chunk that left its write turn after
  `CloseDrainTurns` in the first pass's order: now `NoLostPublish`.
- `End()` after Close (a no-op or the closed error): not modelled; a Go
  table test.
