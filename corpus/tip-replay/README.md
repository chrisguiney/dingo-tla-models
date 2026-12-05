# Projected tip traces for replay

A slim copy of `corpus/tip`, for a consumer that replays the traces against Go
code and compares a few variables after each coordinator input. The full
traces carry every model variable (about 66 MB for the write spec); these keep
the action and the variables the Go views can answer for.

Regenerate (from the repository root, after `corpus/tip` is current):

    rm -rf corpus/tip-replay/ledgerstate-* && scripts/model-traces.py project corpus/tip --out corpus/tip-replay

Files are `corpus/tip-replay/<spec directory>/<same file name as corpus/tip>`.
Compact JSON, keys sorted. Nothing here is edited by hand.

## File

    {"spec", "config", "specHash", "kind", "violated", "divergeAt", "seed",
     "steps": [{"i": n, "action": {...}, "state": {...}}, ...]}

The header fields are those of the full trace, unchanged: `specHash` is the
hash of the spec the trace came from, `kind` is `simulation` or
`counterexample`, a counterexample names the violated property and `divergeAt`,
the index of its failing step. `action` is the full trace's `action` (the
spec's `act`), unchanged: `{"input": ...}` is a coordinator input, everything
else (`shell`, `perform`, `env`, `init`) is a step the coordinator does not
see. `i` is the step's index; every step of the full trace is kept, so
`divergeAt` still indexes `steps`.

## ledgerstate-leaf (spec LedgerLeaf)

`state` holds `trans`, `gen`, `pins`, `pub`, `queue`, as the full trace does
(see `replay_test.go` in `ledger/internal/tip/internal/state`):

| field | Go View field |
| --- | --- |
| `trans` | `Publish.Open` |
| `gen` | `Publish.Generation` |
| `pins` | `Pins.Pins` |
| `pub` | `Pins.Publishing` (not `"none"`) |
| `queue` | `Pins.WritersWaiting` (its length) |

Inputs: `{"op": Begin|Publish|PublishDone|Finish|Pin|Unpin, "by", "gen"}` as in
the full trace.

## ledgerstate-write (spec LedgerWrite)

`state` is the turns view after the step:

| field | meaning | Go (`turns.View`, `turns/view.go`) |
| --- | --- | --- |
| `b` | `null` when the boundary turn is free, else `[process, kind]` of its holder | `Boundary` (the holder's `Kind`; `None` when free) |
| `w` | the same for the write turn | `Write` |
| `waiting` | `[boundary waiters, write waiters]` | `Waiting` (indexed by `Level`) |
| `sealed` | the coordinator's refusal is in force: Close has stored the seal flag (Seal configs) or applied its `Close` input (Close configs) | `Sealed` (`Closed` after the Q24 change) |
| `settled` | no level is free while a ticket waits for it | none: see below |

Processes are strings (`apply`, `peer`, `recov`, `closer`). A holder's kind is
the `kind` of that process's latest Request at that level; the Go replay
needs only the kind, and uses the process to tie a Leave or a parent to a
ticket it created.

Inputs (`action.input`):

| op | fields | Go call |
| --- | --- | --- |
| `Request` | `by`, `level` (`Boundary`/`Write`), `kind`, `within` on a rollback write, `refused` (`"Sealed"` or `"Closed"`) on a refused request | `Request(kind)` / `RequestWithin(parent, kind)` |
| `Leave` | `by`, `levels` (write first) | `Leave` of each ticket |
| `Abandon` | `by`, `level` | `Abandon` |
| `Committing`, `StepsStarted`, `StepsDone` | `by` | the stage calls of the holder's write ticket |
| `Seal` | `by` | `Seal` (the step is also the grant of the boundary to `closer`) |
| `Close` | `by` | `Close` (Q24: no turn is taken; every queued top-level ticket is refused and its process ends in that step, making no input of its own) |

The Go machine grants a turn inside Request and Leave. The model grants in a
following step (`{"shell": "Granted", "by", "level"}`, not an input), so after a
Request or Leave the model state can still have a free level with a waiting
ticket. Compare the Go View with `state` only on steps where `settled` is
true; there the two agree on who holds what. `Seal` grants in its own step.

Close configs (`LedgerWriteMachineClose*`, Q24) refuse every top-level
`Request` after the `Close` input with `"refused": "Closed"` (the proposed
`turns.ErrClosed`); the Go code at `ecf30968c` has no `Close` input and
refuses only a `ForkSwitch`, so these traces diverge until the Q24 change
lands. The Seal traces they replace were removed from this corpus.

Q24b (the ordered Close): in `LedgerWriteMachineClose.sim*` the `Close` input
comes after the shell steps `CloseStop`, `CloseRollbacks` and
`CloseProducers` (and the apply loop's `ApplyStop`), which are not inputs; at
the input nothing is held or queued, and no `Request` is refused in these
simulations. The refusal inputs appear only in the counterexamples of the
first pass's order (`KeepsQueueBug`, `NoDrainBug`, `NoRequestRefusalBug`,
`RefuseProbeBug`, now with the mutation `TipFirst`). `TipFirstBug`,
`ApplyFirstBug` and `StopNoHealBug` fail `ConvergedTip`, a property of the
facade's close order: their turn states are legal, so a replay is not
expected to diverge on them.

A `Request` the Go machine refuses carries `"refused": "Sealed"`: the peer's
`ForkSwitch` at `Boundary` after `Seal` (`turns.Machine.Request` returns
`ErrSealed`). Replay it expecting that error and no state change; the step's
`state` equals the previous step's turns view, the `waiting` count does not
rise, and the process makes no further input. A switch queued before the seal
is granted and refused by the caller's preflight, which is not a coordinator
input.

A rollback-kind write request (PeerRewind, IteratorRollback, Reconcile,
AppliedRollback, RecoveryRewind, ForkSwitch) carries
`"within": "<process>"`: the requester itself, because the model requires the
requester to hold the boundary it names. Replay it as
`RequestWithin(<ticket the process was granted at Boundary>, kind)`. Traces of
configs without the parent rule (no `ParentRule` in the cfg's `Mut`) model the
earlier code, whose rollback write request named no boundary; their rollback
write Requests carry no `within`, and a coordinator that now requires one
refuses them.

The write spec has no pins, transition count or publication counter, so none
of the leaf's variables appear and its `gen` is not exported.

## Not included

Traces with no coordinator input cannot be replayed (a counterexample could
never diverge), so they are left out: every `Current`, `Owner` and `Target`
plan trace of the write spec, the leaf's `Current` and `Target` counterexamples
and the `LeafObsRefuse` family, and the `TruncateCallbacks` traces (no
coordinator). The script lists them when it runs. Duplicate simulations (same
config and action sequence) would also be skipped; there were none.

A counterexample is one of the shortest traces TLC found at the time; its
length can differ between runs with the same property violated. Several
counterexamples violate a property of the shell steps (post-commit order,
event order, publication) that the turns view cannot show; `violated` names it,
and a replay of only the turns state is not expected to diverge on those.
