# Connection manager lifecycle in Dingo

How Dingo's connection manager adds, replaces and removes gOuroboros
connections, and what a protocol callback still running at teardown leaves
behind. The gOuroboros side, one connection end to end, is modelled in the
gOuroboros models repository (`specs/connection/ConnectionLifecycle.tla`);
this model takes its contract as two constants.

Dingo source (origin/main `bc5956337`, gOuroboros v0.220.4):
`connmanager/connection_manager.go` (`addConnectionImplWithAdmission`, its
watcher goroutine, `RemoveConnection`), `node.go`
(`handleConnManagerClosedOwner`), `chainsync/chainsync.go` (`AddClient`,
`RemoveClientOwner`), `ouroboros/chainsync.go` (the FindIntersect and
RequestNext server callbacks).

`ConnLifecycle.tla` has two connections sharing one ConnectionId, so the
second added replaces the first. A ConnectionId is the pair of `net.Addr`
values. TCP and unix sockets store pointers there (`*net.TCPAddr`,
`*net.UnixAddr`), so a reused TCP port or unix fd number still gives a
distinct map key. A Windows named pipe stores the pipe path, by value, as
both addresses (go-winio v0.6.4 `pipe.go`, `pipeAddress`), so every client
of Dingo's local named-pipe listener has the same ConnectionId. On that
collision `AddConnection`, after the new connection's handshake, evicts the
connection added first: it deletes its entry, Closes it (its `doneChan`
closes at once, `Close` returns when shutdown is done) and runs its close
cleanup, then stores the new one. The model splits that into `Add` and
`Evicted`. The inbound-versus-outbound branch, which closes the new
connection instead, is node-to-node only and not modelled. The watcher wakes on the connection's error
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
| `AddMode` | `AddClient` on state another Server owns: `"takeover"` (main: the caller becomes its owner), `"owner"` (the fix as first written: refuse it while that owner is open), `"wait"` (the fix as reviewed: wait for the owner's `doneChan` or the caller's own), `"waitOther"` (a mutation: wait for the owner's only), `"replace"` (a mutation: a different owner always gets fresh state) |
| `Sequential` | the second connection opens only after the first was added and its `doneChan` closed: a local client reconnecting on the named pipe. FALSE lets two pipe clients run at once |

`Spec` makes every connection close eventually. `EvictionSpec` drops that:
a local client may stay connected for good, and only the eviction ends one
of a colliding pair. `CallbacksReturn` is checked under `EvictionSpec`,
where it has teeth.

| Config | Dingo / gOuroboros | Result |
| --- | --- | --- |
| `ConnLifecycleRemoval.cfg` | main / v0.220.4 | passes `CleanedOnce`, `NoCleanedEntry`, `EveryConnCleaned`: the removal bookkeeping, replacement included, is correct |
| `ConnLifecycleNoIdentityBug.cfg` | mutation | **fails** `CleanedOnce` |
| `ConnLifecycleDingoBug.cfg` | main / v0.220.4 | **fails** `NoStaleClientState` |
| `ConnLifecycleUpgradeBug.cfg` | main / gOuroboros fixed | **fails** `NoStaleClientState`: an error wakes the watcher while a callback runs |
| `ConnLifecycleRecheckOnlyBug.cfg` | recheck only / v0.220.4 | **fails**: the error reaches the watcher before `doneChan` closes |
| `ConnLifecycleFixed.cfg` | both fixes / v0.220.4 | passes every invariant and `EveryConnCleaned` |
| `ConnLifecycleFixedUpgrade.cfg` | recheck only / gOuroboros fixed | passes |
| `ConnLifecycleTakeoverDingoBug.cfg` | main / v0.220.4, `Sequential` | **fails** `NoForeignState`: the new connection takes over the closed one's state before its cleanup runs |
| `ConnLifecycleTakeoverTeardownBug.cfg` | both teardown fixes, takeover | **fails** `NoLiveStateDropped`: a late callback of the closed connection takes over the new one's state and its recheck removes it |
| `ConnLifecycleReplaceBug.cfg` | mutation `"replace"` | **fails** `NoLiveStateDropped` |
| `ConnLifecycleOwnerMain.cfg` | owner check only / v0.220.4 | passes `NoForeignState`, `NoLiveStateDropped`, `CleanedOnce`, `NoCleanedEntry`, `EveryConnCleaned` |
| `ConnLifecycleFixedOwner.cfg` | teardown fixes and owner check | passes every invariant and `EveryConnCleaned` |
| `ConnLifecycleFixedOwnerAnyOrder.cfg` | as `FixedOwner`, without `Sequential` | passes (it does not check `NoKeptConnRefused`) |
| `ConnLifecycleRefuseBug.cfg` | owner check as first written, two pipe clients at once | **fails** `NoKeptConnRefused`: the new connection's callback meets the open owner's state before `AddConnection`, is refused and tears its connection down; `AddConnection` then evicts the owner |
| `ConnLifecycleTakeoverWaitBug.cfg` | main with teardown fixes, two pipe clients at once | **fails** `NoForeignState` |
| `ConnLifecycleWaitOtherBug.cfg` | mutation `"waitOther"`, `EvictionSpec` | **fails** `CallbacksReturn`: the manager evicts the waiting caller and keeps the owner, which never closes |
| `ConnLifecycleFixedWait.cfg` | teardown fixes and the waiting `AddClient`, `EvictionSpec` | passes every invariant, `NoKeptConnRefused` included, and `CallbacksReturn` |
| `ConnLifecycleFixedWaitCleaned.cfg` | as `FixedWait` under `Spec` | passes every invariant, `EveryConnCleaned` and `CallbacksReturn` |
| `ConnLifecycleFixedWaitJoined.cfg` | as `FixedWait` on gOuroboros with joined callbacks and `DoneFirst` | passes: `Close` waits for the blocked callback, which its own `doneChan` releases |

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
`fix/chainsync-client-owner-takeover` (`ebc3c2f3b`): the callbacks pass
their Server and `ConnectionDoneChan` to `AddClient`; a caller whose
connection is shutting down is refused, state of an owner that is shutting
down is replaced with fresh state, and while the owner is open `AddClient`
waits for its `doneChan` or the caller's own and tries again. As first
written it refused the caller instead (`"owner"`). Review found the refusal
fails the callback and so tears down the new connection, although
`AddConnection` keeps that one and evicts the owner (`RefuseBug`). The wait
ends because the eviction closes one of the two (`CallbacksReturn`); waiting
on the owner alone does not (`WaitOtherBug`). Go tests (fail on main, pass
on the fix): `ouroboros/chainsync_client_owner_test.go`
`TestChainsyncServerNewConnectionGetsFreshClientState`,
`TestChainsyncServerLateCallbackCannotTakeNewConnectionState`,
`TestChainsyncServerNewConnectionWaitsForOpenOldConnection`;
`chainsync/chainsync_test.go` `TestAddClientKeepsStateWithItsConnection`,
`TestAddClientWaitsForOtherOwnerConnection`.

Earlier versions of this model gave the collision as TCP 4-tuple or unix fd
reuse after close (`SocketReuse`). That premise was wrong: those
ConnectionIds hold pointers and never collide. The order it described, the
second connection opening once the first is done, is a named-pipe client
reconnecting, now `Sequential`.

Same class, not fixed here: `handleConnManagerClosedOwner` also releases
Leios serve waiters, the local-state-query acquired point and the
leios-notify connection; a callback that registers those after the cleanup
leaks them the same way. Not modelled: reconnect and backoff. The peer
governor keeps one dial loop per peer (`Peer.Reconnecting`), and the manager
replaces a same-ConnectionId connection; an inbound and an outbound
connection to one peer coexist by design when their 4-tuples differ.
