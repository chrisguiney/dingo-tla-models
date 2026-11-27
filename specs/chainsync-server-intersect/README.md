# Chain-sync server intersection in Dingo

Where Dingo's chain-sync server serves from after the client finds an
intersection. The protocol itself is modelled in the gOuroboros models
repository; this one models only Dingo's per-connection server state.

Dingo source (origin/main `bc5956337`, gOuroboros v0.220.4):
`ouroboros/chainsync.go` (`chainsyncServerFindIntersect`,
`chainsyncServerRequestNext`), `chainsync/chainsync.go` (`AddClient`).
Reference: ouroboros-network `5f356486ab3e`
`ouroboros-network/protocols/lib/Ouroboros/Network/Protocol/ChainSync/Type.hs`
144-177; ouroboros-consensus `136122cc666c`
`ouroboros-consensus/src/ouroboros-consensus/Ouroboros/Consensus/MiniProtocol/ChainSync/Server.hs`
109-166 and `.../Storage/ChainDB/API.hs` 1033-1043.

The client has agency in `StIdle` and may send `MsgFindIntersect` there in
any round. The reference server answers with `followerForward`, which moves
the follower to the first point on the chain; the first instruction after a
found intersection is a roll back to it, and when no point is on the chain
the follower does not move. `MsgDone` ends the protocol; gOuroboros restarts
the same `Server` on the connection instead (`server.go` `handleDone`).

Dingo registers the connection's state, a chain iterator and
`NeedsInitialRollback`, with `AddClient`. `AddClient` returns the existing
state when one is registered for the connection, so a second
`MsgFindIntersect`, or the first after `MsgDone`, answers
`MsgIntersectFound(P)` and keeps serving from the old iterator.

`ChainSyncServerIntersect.tla` has one connection, a linear chain that grows
to `MaxTip`, and a client that sends `MsgFindIntersect`, `MsgRequestNext` and
`MsgDone` in any order the protocol allows. Forks and chain rollbacks are not
modelled.

| Constant | Meaning |
| --- | --- |
| `Reintersect` | FALSE: Dingo main, `AddClient` keeps the existing state. TRUE: the fix, a found intersection replaces it with fresh state at the point |
| `IntersectFirst` | the client sends `MsgFindIntersect` only as a session's first message, so a failure must go through `MsgDone` |

| Config | Dingo | Result |
| --- | --- | --- |
| `ChainSyncServerIntersectMainBug.cfg` | main | **fails** `FollowsIntersect`: `MsgIntersectFound(1)` then `MsgRollBackward(0)` |
| `ChainSyncServerIntersectMainAfterDoneBug.cfg` | main, `IntersectFirst` | **fails** `FollowsIntersect` through `MsgDone` |
| `ChainSyncServerIntersectFixed.cfg` | fix | passes, 382 distinct states |
| `ChainSyncServerIntersectFixedAfterDone.cfg` | fix, `IntersectFirst` | passes |

`FollowsIntersect`: after `MsgIntersectFound(P)` the next roll is
`MsgRollBackward(P)` or `MsgRollForward` of the block after `P`.

The fix, on Dingo `fix/chainsync-reintersect` (`90b5869c5`):
`chainsyncServerFindIntersect` registers through `State.IntersectClient`,
which replaces state the connection already has with fresh state at the
intersection and cancels the old iterator. Go tests:
`ouroboros/chainsync_server_intersect_test.go`
`TestChainsyncServerSecondFindIntersectRollsBackToNewPoint` (subtests
`again` and `after MsgDone`, the two Bug configs; both fail on main with no
RollBackward after the new IntersectFound, and pass on the fix), and
`chainsync/chainsync_test.go` `TestIntersectClientRepositionsExistingState`.

On the waiting `AddClient` of `fix/chainsync-client-owner-takeover`
(`connmanager-lifecycle`), `IntersectClient` takes the same Server and
`ConnectionDoneChan` and goes through the same wait: it replaces only state
its own Server owns, or unowned state, and waits for another open owner as
`AddClient` does. The re-intersection does not change ownership, so
`connmanager-lifecycle`'s results hold.

Not modelled: a new session after `MsgDone` that sends `MsgRequestNext`
without `MsgFindIntersect` continues from the old iterator. The reference
ends the protocol on `MsgDone`, so there is no such session to compare.
