# Chain-sync re-intersect watchdog in Dingo

The watchdog on an in-place chain-sync re-intersect: what it bounds while
the client drains the replies it already requested, and whether it closes
a peer that keeps answering.

Dingo source (integration `fbd288d62`; origin/main `f4e9f6fb8` has the same
code): `ouroboros/chainsync.go` (`defaultChainsyncReintersectTimeout`,
`reintersectWithWatchdog`, `chainsyncReintersectPreservesReplies`,
`chainsyncCursorCondemned`, `verifyHeaderAwaitingLedger`, `awaitCatchUpBand`),
`ouroboros/ouroboros.go` (`defaultCatchUpBandWaitTimeout`).
Reference: ouroboros-consensus `ec239d57f618`
`ouroboros-consensus/src/ouroboros-consensus/Ouroboros/Consensus/MiniProtocol/ChainSync/Client.hs`
925-951 (`drainThePipe` collects and discards every in-flight reply),
1536-1546 (a header that no longer intersects drains the pipe, then
`MsgFindIntersect`), 1925-1935 (the Limit on Patience is paused while the
node waits on itself: "our peer is not responsible for this waiting time");
ouroboros-network `5f356486ab3e`
`ouroboros-network/protocols/lib/Ouroboros/Network/Protocol/ChainSync/Codec.hs`
54-73 (time limits per protocol state, on the peer's next message).

## What Dingo does

A resync re-intersects the client in place: it builds intersect points,
then gOuroboros `Reintersect` drains every outstanding `RequestNext` through
the client's callbacks before it sends `MsgFindIntersect`. A deferred header
validation recovery (and the other verification-context reasons) keeps
processing each drained reply in full, so each callback can wait on the
ledger: header capacity, the catch-up band and deferred verification, each
bounded by 60 s. Other reasons discard drained replies at once.

On Dingo main one 5 s `context.WithTimeout` covers building the points, the
whole drain and the `MsgFindIntersect` answer of an outbound connection; its
expiry closes the connection. During catch-up the window is full (75
requests) and a callback averages about 0.2 s, so the drain takes about 15 s.

The reference drains by discarding, and bounds only the time spent waiting
for the peer's next message.

## The model

`ReintersectWatchdog.tla` has one connection and one re-intersect, from the
moment its points are built. The peer owes `W` replies and delivers them in
order, or stops (a peer at its tip). The client runs one callback at a time,
each 1..`C` ticks. The watchdog fires every `T` ticks.

| Constant | Meaning |
| --- | --- |
| `Mode` | `"total"`: Dingo main, one bound on the whole drain; `"silence"`: the fix, re-arm while a callback runs or has returned since arming; `"completions"`: a mutation, re-arm only on a returned callback; `"none"`: a mutation with no watchdog |
| `W`, `C`, `T` | replies owed, most ticks per callback, watchdog period |
| `PeerCanStall` | whether the peer may stop sending |

| Property | Meaning |
| --- | --- |
| `CloseBlamesPeer` | the watchdog closes only after `T` ticks with no callback running |
| `Completes` | a peer that keeps sending reaches `MsgFindIntersect` |
| `SilentPeerClosed` | a peer that stops sending with replies owed is closed |

| Config | `Mode` | Result |
| --- | --- | --- |
| `ReintersectWatchdogDingoBug.cfg` | total | **fails** `CloseBlamesPeer`: closed while callbacks were running, 79 distinct states |
| `ReintersectWatchdogDingoCatchUpBug.cfg` | total | **fails** `Completes`: a peer that keeps sending is closed |
| `ReintersectWatchdogFixed.cfg` | silence | passes `CloseBlamesPeer`, `SilentPeerClosed`, 213 distinct states |
| `ReintersectWatchdogFixedHonest.cfg` | silence | passes `CloseBlamesPeer`, `Completes` with a callback longer than `T`, 128 distinct states |
| `ReintersectWatchdogCompletionsBug.cfg` | completions | **fails** `CloseBlamesPeer`: one callback longer than the period closes the connection |
| `ReintersectWatchdogNoneBug.cfg` | none | **fails** `SilentPeerClosed`: a stopped peer is never closed |

## Result

Defect in Dingo main: the watchdog counts the node's own work as the peer's
silence. Fixed on Dingo `fix/chainsync-reintersect-peer-silence`
(`b431ca676`, cherry-picked to the integration branch as `861a422eb`); the
test `TestChainsyncResyncReintersectOutlastsWatchdogWhileCallbacksRun` binds
`CloseBlamesPeer` and `Completes`, and the existing
`TestChainsyncResyncReintersectWatchdogFallsBackToClose` binds
`SilentPeerClosed`.
