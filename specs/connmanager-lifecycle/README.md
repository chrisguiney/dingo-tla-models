# Connection manager lifecycle in Dingo

How Dingo's connection manager adds, replaces and removes gOuroboros
connections, and what a protocol callback still running at teardown leaves
behind. The gOuroboros side, one connection end to end, is modelled in the
gOuroboros models repository (`specs/connection/ConnectionLifecycle.tla`);
this model takes its contract as two constants.

Dingo source (origin/main `64ce2e26c`, gOuroboros v0.220.4):
`connmanager/connection_manager.go` (`addConnectionImplWithAdmission`, its
watcher goroutine, `RemoveConnection`), `node.go`
(`handleConnManagerClosedOwner`), `chainsync/chainsync.go` (`AddClient`,
`RemoveClientOwner`), `ouroboros/chainsync.go` (the FindIntersect and
RequestNext server callbacks).

`ConnLifecycle.tla` has two connections sharing one ConnectionId, so the
second added replaces the first. The watcher wakes on the connection's error
or on the close of its owned `ErrorChan`, closes `info.done`, removes the
entry if it still holds that connection, and runs the close cleanup, which
removes the connection's chain-sync client state. A chain-sync server
callback registers that state with `AddClient`.

| Constant | Meaning |
| --- | --- |
| `DoneFirst` | gOuroboros closes `doneChan` before delivering the error (the gOuroboros fix); FALSE for v0.220.4 and `7cd17437` |
| `JoinedClose` | gOuroboros shutdown, `Close` and the `ErrorChan` close wait for running callbacks (`7cd17437`); FALSE for v0.220.4 |
| `WatcherCloses` | the fix: the watcher Closes the connection before removing it |
| `Recheck` | the fix: a callback that registered client state checks `ConnectionDoneChan` and undoes the registration |
| `IdentityCheck` | `RemoveConnection` deletes only its own entry (FALSE is a mutation) |
| `AddMode` | `AddClient` on state another Server owns: `"takeover"` (main: the caller becomes its owner), `"owner"` (the fix), `"replace"` (a mutation: a different owner always gets fresh state) |
| `SocketReuse` | the second connection opens only after the first was added and its `doneChan` closed: the kernel reuses a TCP 4-tuple, or a unix fd number, only once the old socket is closed, and gOuroboros v0.220.4 closes it in shutdown after `doneChan`, without waiting for callbacks |

| Config | Dingo / gOuroboros | Result |
| --- | --- | --- |
| `ConnLifecycleRemoval.cfg` | main / v0.220.4 | passes `CleanedOnce`, `NoCleanedEntry`, `EveryConnCleaned`: the removal bookkeeping, replacement included, is correct |
| `ConnLifecycleNoIdentityBug.cfg` | mutation | **fails** `CleanedOnce` |
| `ConnLifecycleDingoBug.cfg` | main / v0.220.4 | **fails** `NoStaleClientState` |
| `ConnLifecycleUpgradeBug.cfg` | main / gOuroboros fixed | **fails** `NoStaleClientState`: an error wakes the watcher while a callback runs |
| `ConnLifecycleRecheckOnlyBug.cfg` | recheck only / v0.220.4 | **fails**: the error reaches the watcher before `doneChan` closes |
| `ConnLifecycleFixed.cfg` | both fixes / v0.220.4 | passes every invariant and `EveryConnCleaned` |
| `ConnLifecycleFixedUpgrade.cfg` | recheck only / gOuroboros fixed | passes |
| `ConnLifecycleTakeoverDingoBug.cfg` | main / v0.220.4, `SocketReuse` | **fails** `NoForeignState`: the new connection takes over the closed one's state before its cleanup runs |
| `ConnLifecycleTakeoverTeardownBug.cfg` | both teardown fixes, takeover | **fails** `NoLiveStateDropped`: a late callback of the closed connection takes over the new one's state and its recheck removes it |
| `ConnLifecycleReplaceBug.cfg` | mutation `"replace"` | **fails** `NoLiveStateDropped` |
| `ConnLifecycleOwnerMain.cfg` | owner check only / v0.220.4 | passes `NoForeignState`, `NoLiveStateDropped`, `CleanedOnce`, `NoCleanedEntry`, `EveryConnCleaned` |
| `ConnLifecycleFixedOwner.cfg` | teardown fixes and owner check | passes every invariant and `EveryConnCleaned` |
| `ConnLifecycleFixedOwnerAnyOrder.cfg` | as `FixedOwner`, without `SocketReuse` | passes |

`NoStaleClientState`: once a connection's cleanup has run and its callback
has returned, no chain-sync client state belongs to it. Dingo main breaks it
two ways: a callback still running after a replacement evicted its
connection (v0.220.4's `Close` does not wait for callbacks), and a callback
running when an error wakes the watcher (any gOuroboros version, because the
watcher wakes on the error, not on the end of shutdown). The leaked entry
holds a live chain iterator, and `AddClient` hands it to the next
connection with the same ConnectionId.

The fix, on Dingo `fix/connection-teardown-client-state`: the watcher Closes
the connection before `RemoveConnection`, so the cleanup runs after
`doneChan` closed; the chain-sync server callbacks register through
`addChainsyncServerClient`, which checks `ConnectionDoneChan` after
`AddClient` and removes the registration if it is closed. Either the
cleanup runs after the registration and removes it, or the check sees the
shutdown.

Go tests (both fail on main, pass on the fix):
`connmanager/close_after_error_test.go`
`TestCloseCleanupRunsAfterConnectionShutdownBegins`,
`ouroboros/chainsync_teardown_client_test.go`
`TestChainsyncServerFindIntersectAfterShutdownLeavesNoClient`.

`NoForeignState`: the client state belongs to the connection whose
callback created it. `NoLiveStateDropped`: no connection removes or replaces
the state of another connection whose `doneChan` is open. Dingo main breaks
both: `AddClient` makes any caller the owner of the existing state, so a
connection that reuses a ConnectionId is served the closed connection's
cursor and iterator when it registers before that connection's cleanup, and
a callback of the closed connection that runs after the new one registered
takes the new one's state (and, with the recheck, removes it). The teardown
fixes do not close it. The fix, on Dingo
`fix/chainsync-client-owner-takeover`: the callbacks register through
`AddOwnedClient` with their `ConnectionDoneChan`; a caller whose connection
is shutting down is refused, state of an owner that is shutting down is
replaced with fresh state, and state of an open owner is refused. Go tests
(fail on main, pass on the fix): `ouroboros/chainsync_client_owner_test.go`
`TestChainsyncServerNewConnectionGetsFreshClientState`,
`TestChainsyncServerLateCallbackCannotTakeNewConnectionState`.

Same class, not fixed here: `handleConnManagerClosedOwner` also releases
Leios serve waiters, the local-state-query acquired point and the
leios-notify connection; a callback that registers those after the cleanup
leaks them the same way. Not modelled: reconnect and backoff. The peer
governor keeps one dial loop per peer (`Peer.Reconnecting`), and the manager
replaces a same-ConnectionId connection; an inbound and an outbound
connection to one peer coexist by design when their 4-tuples differ.
