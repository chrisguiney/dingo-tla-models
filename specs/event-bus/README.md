# Event bus in Dingo

Dingo's in-process event bus: what a subscriber receives and in what order,
what happens to a publisher parked on a full subscriber, after
`Unsubscribe`, and when the bus stops. Many other models assume something of
it; the last section says which of those assumptions the bus keeps.

Dingo source (origin/main `f4e9f6fb8`): `event/event.go` (`Publish`,
`channelSubscriber.deliverWait`, `close`, `unsubscribe`,
`SubscribeFuncWithBufferPolicy`, `shutdown`, `asyncWorker`), `event/ordered.go`
(`PublishOrderedContext`, `orderedWorker`), `ledger/state.go` (the ledger's
subscriptions), `ledger/chainsync.go` (`handleConnectionClosedEvent`),
`node.go` (`subscribeRequiredEvent` and the connection-closed translator).
There is no Cardano reference: the bus is Dingo's own plumbing, so every
rule is UNSOURCED and read from the code.

## What Dingo does

`Publish` takes `stopMu` for read, returns at once on a stopped bus, else
snapshots the subscribers in id order and hands the event to each in turn on
the caller's goroutine, holding `stopMu` for read throughout. Each
`SubscribeFunc` subscriber is a buffered channel drained by one dispatch
goroutine. A full buffer makes the publisher wait, holding the subscriber's
`mu` for read, until a slot frees, the subscriber's `closeReq` closes, the
bus's stop channel closes, or (Detach policy only) the delivery timeout
fires; the timeout closes `closeReq` as "stalled" and `Publish` then
unsubscribes the subscriber for good. Block policy has no timeout.

`Unsubscribe` removes the subscriber from the snapshot, closes `closeReq`,
then takes `mu` for write, marks it closed and closes the channel. The
dispatch goroutine still runs what is buffered; `UnsubscribeAndWait` waits
for it to exit. `Stop` and `Close` close the stop channel, then take `stopMu`
for write, wait for the async and ordered workers, close every subscriber
(`Close` discards their buffers and makes dispatch goroutines return), and
wait for every dispatch goroutine. `PublishOrdered` feeds one FIFO per event
type to one worker; `PublishAsync` feeds a shared FIFO to four workers.

## The model

`EventBus.tla` has one event type. Each publisher publishes events `1..N`
through `Path`; each subscriber is a `SubscribeFunc` with a buffer of `B`.
A handler may publish one event of the same type from inside itself, or
unsubscribe itself, on its first event. An outside caller may unsubscribe
`Target`, and another may `Stop` or `Close` the bus. A handler in `LockSubs`
runs only while an outside lock holder (standing for a `chainsyncMutex`
holder) is not holding its lock; the holder takes the lock once and, as a
mutation, may publish into the stream before releasing it. `sync.RWMutex` writer
preference is modelled for both `stopMu` and the subscriber's `mu`. Time is
not: a parked Detach delivery may time out at any point.

| Constant | Meaning |
| --- | --- |
| `Path` | `"sync"`: `Publish`; `"ordered"`: `PublishOrdered`; `"async"`: `PublishAsync` with two workers |
| `BlockSubs` | subscribers with the Block policy; the rest are Detach |
| `HandlerPublishes`, `HandlerUnsubs` | handlers that publish their own type, or unsubscribe themselves |
| `UnsubMode`, `StopMode` | the outside unsubscribe (`"plain"`, `"wait"`) and stop (`"stop"`, `"close"`) |
| `Required` | subscribers whose owner cannot replay a missed event |
| `LockSubs`, `HolderPublishes` | handlers that wait on the holder's lock; whether the holder publishes while holding it (Dingo: no, `ledger/pending_publish.go`) |
| `SignalFirst`, `CloseReqFirst`, `UnsubCloses`, `WaitJoins` | Dingo's ordering; FALSE is a mutation |

| Property | Meaning |
| --- | --- |
| `PrefixDelivery` | a subscriber's channel accepts each publisher's events `1..k`, in order, with no gap |
| `HandledPrefix` | the handler runs a prefix of what its channel accepted |
| `NoAcceptAfterUnsubscribe` | once `Unsubscribe` returns, the channel accepts nothing, even from a `Publish` already in flight |
| `NoHandlerAfterWait` | once `UnsubscribeAndWait` returns, the handler never runs |
| `NothingAcceptedAfterStop`, `StopJoins`, `StopDrains` | once stopped, nothing is accepted; `Stop` returns with every goroutine joined and, for `Stop`, every accepted event run |
| `NoLoss` | a subscriber never closed receives every event |
| `RequiredNeverDetached` | a `Required` subscriber is never detached as stalled |
| deadlock check | every run ends: no publisher, handler, `Unsubscribe` or `Stop` waits forever |

| Config | Dingo | Result |
| --- | --- | --- |
| `EventBusSync.cfg` | main | passes, 6,682 distinct states |
| `EventBusSyncTwoPublishers.cfg` | main, two publishers, plain `Unsubscribe`, `Close` | passes, 1,200,483 distinct states |
| `EventBusOrdered.cfg` | main, `PublishOrdered`, `UnsubscribeAndWait`, `Close` | passes, 41,170 distinct states |
| `EventBusOrderedStop.cfg` | main, `PublishOrdered`, two publishers, `Stop` | passes, 71,361 distinct states |
| `EventBusReentrant.cfg` | main, a handler that publishes, one that unsubscribes itself | passes, 27,984 distinct states |
| `EventBusSelfPublishStop.cfg` | main, a Block handler that publishes its own type, with `Stop` | passes, 11,531 distinct states |
| `EventBusSelfPublishBlockBug.cfg` | the same with no `Stop` | **fails** by deadlock (probe): the handler and every publisher wedge until the bus stops |
| `EventBusAsyncOrderBug.cfg` | main, `PublishAsync` | **fails** `PrefixDelivery` (probe of the documented non-guarantee) |
| `EventBusHandlerAfterUnsubscribeBug.cfg` | main, plain `Unsubscribe` | **fails** `NoHandlerAfterUnsubscribe` (probe): buffered events still run after it returns |
| `EventBusSignalLateBug.cfg` | mutation: stop channel closed after `stopMu` | **fails** by deadlock |
| `EventBusCloseLockFirstBug.cfg` | mutation: `mu` taken before `closeReq` | **fails** by deadlock: a handler unsubscribing itself waits on the publisher parked on it |
| `EventBusUnsubNoCloseBug.cfg` | mutation: unsubscribe does not close | **fails** `NoAcceptAfterUnsubscribe` |
| `EventBusNoJoinBug.cfg` | mutation: `UnsubscribeAndWait` does not wait | **fails** `NoHandlerAfterWait` |
| `EventBusLedgerConnClosedBug.cfg` | main: the ledger's connection-closed stream is Detach | **fails** `RequiredNeverDetached` |
| `EventBusLedgerConnClosedFixed.cfg` | fix: Block, handler waiting on a lock whose holder does not publish | passes, 81 distinct states |
| `EventBusLedgerConnClosedFixedStop.cfg` | the same, with `UnsubscribeAndWait` and `Close` | passes, 3,237 distinct states |
| `EventBusLedgerConnClosedHolderPublishesBug.cfg` | mutation: the lock holder publishes into the stream | **fails** by deadlock: Block waits where Detach would only have lost the stream |

Not modelled: the restart after `Stop`, `PublishBlocking` (no `stopMu` held
across delivery), remote subscribers (none exist; `RegisterSubscriber` has
no caller), channels read by their caller, order across event types.

## Result

The bus keeps its contract: per-publisher FIFO without gaps on `Publish` and
`PublishOrdered`, no acceptance after `Unsubscribe` returns, no handler after
`UnsubscribeAndWait` returns, and `Stop`/`Close` join everything and cannot
be wedged by a parked publisher or a handler that publishes or unsubscribes
itself. Each mutation shows the ordering it depends on. Bound by Dingo
tests `TestHandlerSelfUnsubscribeReleasesParkedPublisher`
(`CloseLockFirstBug`; it times out with that mutation applied to the Go code),
`TestStopReleasesHandlerPublishingIntoItsOwnFullBuffer` (`SelfPublishStop`,
`SelfPublishBlockBug`, `StopDrains`),
`TestPublishInFlightIsNotAcceptedAfterUnsubscribeReturns`
(`NoAcceptAfterUnsubscribe`, `HandlerAfterUnsubscribeBug`) and
`TestDetachedSubscriberReceivesGapFreePrefix` (`PrefixDelivery`).

One consumer defect: the ledger's connection-closed subscription was Detach,
though the close is never replayed and is the only release of the
connection's tracked blockfetch requests (DC13). Fixed on Dingo
`fix/ledger-connclosed-subscription` (`d1e2891d3`);
`TestConnectionClosedSubscriptionRemainsLosslessPastDeliveryTimeout` fails
before (detached at the shortened bound) and passes after. Block is safe only
while no `chainsyncMutex` holder publishes into, or waits on, the chain that
feeds the stream (connection manager close publisher, node translator,
ledger handler): `HolderPublishesBug` shows the deadlock otherwise. Read from
the code, the holders publish through `pendingPublishes` after the unlock,
and their callbacks into the node (`withLiveChainsyncState` takes its lock
with `TryLock`) do not wait on either publisher.

## What other models and consumers assume

| Assumption | Where | Kept by the bus? |
| --- | --- | --- |
| Decisions published after a lock is released reach handlers in decision order | `chainselection` (DC6) | No, and not assumed: each lane is FIFO in enqueue order only, and the node's handlers recheck `GetBestPeer` |
| Close, switch and selected-none queues are lossless and always handled | `chainselection` | Partly: the node's subscriptions are Block; the ledger's chain-switch and await-reply subscriptions are still Detach, and lanes are dropped on bus stop |
| A connection-closed event reaches peer removal | `chainselection`, `connmanager-lifecycle` | Yes for the node's selector (Block); the ledger's was Detach (DC13, fixed); peergov's is Detach |
| A subscription made before a publish receives it | `mempool-relay` | Yes: `Publish` snapshots subscribers at call time |
| A subscriber sees nothing published before it subscribed | none stated | No on the ordered and async paths: the worker snapshots when it delivers, after the publish returned |
| No handler runs after `Unsubscribe` | comments in `ledger/state.go`, `node_lifecycle.go` | Only for `UnsubscribeAndWait`; plain `Unsubscribe` still runs the backlog |
| A `true` from `PublishOrdered`/`PublishAsync` means delivered | `ordered.go` | No: accepted, and dropped if the bus stops first |
| One event type's events are ordered | `selector.go` "every publication goes through this helper" | No when a type is published through more than one path: `ChainsyncResync` (three), `PeerEvicted` (two) |
