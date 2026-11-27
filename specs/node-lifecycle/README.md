# Node lifecycle in Dingo

How Dingo's `Node` starts its components, unwinds a failed startup, and shuts
down, when `Stop` can arrive at any point of `Run`. The connection manager's
own add, replace and remove are in [connmanager-lifecycle](../connmanager-lifecycle/README.md);
this model treats the manager as a component with two listeners.

Dingo source (origin/main `f4e9f6fb8`): `node.go` (`Run`,
`cleanupFailedStartup`, `waitForShutdown`), `node_shutdown.go` (`Stop`,
`shutdown`), `connmanager/connection_manager.go` (`Start`, `Stop`),
`connmanager/listener.go` (`startListeners`, `startListener`),
`internal/node/node.go` (the command layer that runs `Run` in a goroutine and
calls `Stop` on a signal, a remote stop or a `Run` error).

`Run` takes `startupLifecycleMu`, sets `n.ctx` and `n.cancel`, and starts
components in order, pushing each stop onto its `started` stack. A failing
step returns; the deferred `cleanupFailedStartup` cancels `n.ctx`, runs the
stack last-in first-out, then releases the gate. `shutdown` marks
`shutdownRunning`, calls `n.cancel` if set, takes the same gate, stops the
connection manager, then closes the ledger state, the database and the plugin
host. Three components stand for all of them: `db`, `ledger` (its workers use
the database) and `cm` (its accept loops hand connections to handlers that use
both, while `n.ctx` is live). Every other component's `Start` fails before it
launches a goroutine; `ConnectionManager.Start` alone opens listeners one at a
time and returns a bind error with the earlier ones still accepting.

| Constant | Meaning |
| --- | --- |
| `RegisterBeforeStart` | the fix: `Run` pushes the manager's stop before calling `Start`; FALSE is main |
| `RunChecksStop` | the fix: `Run` refuses to start once `Stop` has begun, checked under `shutdownMu` together with setting `n.cancel`, which `shutdown` reads under the same lock; FALSE is main |
| `StopTakesGate` | `shutdown` takes `startupLifecycleMu` (main); FALSE is a mutation |

| Config | Dingo | Result |
| --- | --- | --- |
| `NodeLifecycleDingoBug.cfg` | main | **fails** `RollbackComplete`: the second listener fails to bind, `Run` returns its error with the first still accepting |
| `NodeLifecycleStopHangBug.cfg` | main `Run` entry | **fails** by deadlock: `Stop` reads `n.cancel` before `Run` set it, `Run` starts the node, `Stop` closes it, and `Run` waits forever for a cancel |
| `NodeLifecycleMainGate.cfg` | main, deadlock check off | passes `NoUseAfterClose`, `NoConcurrentTeardown`, `NothingAfterStop`: the gate keeps rollback and shutdown apart, and a `Stop` that finished first has stopped the plugin host, so `Run` cannot start |
| `NodeLifecycleNoGateBug.cfg` | mutation: no gate | **fails** `NoConcurrentTeardown` |
| `NodeLifecycleNoGateUseBug.cfg` | mutation: no gate | **fails** `NoUseAfterClose`: shutdown closes the database under a ledger `Run` is still starting |
| `NodeLifecycleFixed.cfg` | both fixes | passes every invariant, and every run ends |

Invariants: `NoUseAfterClose` (no running ledger worker over a closed
database, no accept loop with a live context over a closed ledger or
database), `NoConcurrentTeardown`, `RollbackComplete` (once `Run` returned its
startup error, nothing it started runs), `NothingAfterStop` (once `Stop`
finished, nothing runs). The deadlock check is the liveness: every run ends
with `Run` returned and `Stop` finished.

Not modelled: the shutdown deadline and the unconfirmed-drain path that leaves
storage open (`storageDrainConfirmed`), the phase-2 concurrent connection
manager stop and event bus close, live Restore/Truncate (`liveLifecycleMu`),
and each component's own goroutines beyond the two above.

The fixes, on Dingo `test/dingo-node-lifecycle`: `Run` registers the
connection manager's stop before `Start`; `Run` sets `n.cancel` under
`shutdownMu` and returns `errNodeStopped` if `Stop` has begun, and `shutdown`
reads `n.cancel` under that lock (the unsynchronised read was also a data
race the race detector reports).
