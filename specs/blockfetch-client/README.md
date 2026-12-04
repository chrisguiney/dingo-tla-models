# Block-fetch client attribution in Dingo

Which request's blocks and terminal BatchDone Dingo's ledger accepts into
the batch it is fetching, as batches start, finish, race a near-tip shadow
peer, are abandoned, and as connections close. gOuroboros' own block-fetch
client (busy handoff, range checks, in-order answers) is modelled in the
gOuroboros models repository; this model covers only Dingo's orchestration
over it.

Dingo source (origin/main `f4e9f6fb8`): `ledger/chainsync.go`
(`startQueuedBlockfetchLockedWithWaitSignal`,
`waitForBlockfetchRequestLockedWithSignal`, `blockfetchEventCurrent`,
`handleEventBlockfetchBatchDone`, `completeBlockfetchRequestForEventLocked`,
`releaseBlockfetchRequestLocked`, `releaseAllBlockfetchRequestsLocked`,
`blockfetchRequestRangeCleanup`, `handleConnectionClosedEvent`),
`ouroboros/blockfetch.go` (`blockfetchClientRangeDone`),
`ouroboros/blockfetch_forward.go` (per-connection event order).
Reference: ouroboros-network `5f356486ab3e`
`docs/network-spec/miniprotocols.tex` 2180-2208 (answers in request order).
Which local batch an answer belongs to is Dingo's own bookkeeping
(UNSOURCED).

## What Dingo does

A batch has an active (primary) request and, near tip (at most 4 queued
headers), a shadow request for the same range on another peer. The primary
dispatch waits until its connection tracks no request; the shadow dispatch
does not. A block is accepted when its request was not released by ID and
its connection is the active or shadow one. A BatchDone from either
completes the batch; a shadow that finishes first becomes active, and the
losing primary's request stays tracked (not released) until its own
BatchDone or a close. Ending a batch releases the active and shadow
requests by ID; a close forgets every request on the connection.

## The model

`BlockfetchClient.tla`: two connections, each request answers one block
then BatchDone, in order per connection. A close drops unsent blocks but
keeps each request's BatchDone (gOuroboros reports every terminal outcome).
The ledger's handling of a close interleaves freely with the connection's
remaining events.

| Constant | Meaning |
| --- | --- |
| `ShadowSkipsBusy` | `FALSE`: Dingo main; `TRUE`: the fix, no shadow on a connection that still tracks a request |
| `PrimaryWaits` | `TRUE` as in Dingo; `FALSE` is a mutation |
| `ReleaseByID` | `TRUE` as in Dingo; `FALSE` is a mutation that forgets released requests |
| `MaxReq`, `MaxCloses`, `MaxRestarts` | requests sent in total, connections that may close, same-connection fork restarts |

| Property | Meaning |
| --- | --- |
| `EventsAttributed` | every accepted block or BatchDone was requested for the batch it is accepted into |
| `NoAcceptAfterClose` | nothing is accepted from a connection after the ledger handled its close |
| `RequestsDrain` | every tracked request is eventually released (no wedged connection) |
| `NoWedge` | with no batch running and a live connection, a batch eventually starts |

| Config | Result |
| --- | --- |
| `BlockfetchClientDingoBug.cfg` | **fails** `EventsAttributed`, 101 distinct states: shadow wins, the next batch's shadow goes to the losing primary, whose old block is accepted |
| `BlockfetchClientDingoCloseBug.cfg` | **fails** `EventsAttributed` with a close allowed |
| `BlockfetchClientFixed.cfg` | passes all four, `MaxReq = 5`, one close, one fork restart, 385,625 distinct states |
| `BlockfetchClientNoWaitBug.cfg` | **fails** `EventsAttributed` (mutation: primary does not wait) |
| `BlockfetchClientForgetBug.cfg` | **fails** `EventsAttributed` (mutation: cleanup forgets released IDs) |

`ForkRestart(c)` (bounded by `MaxRestarts`, 0 in every config but
`Fixed`) is `restartQueuedBlockfetchAfterForkLocked` on the active
connection: the batch ends without cleanup, so the active and shadow
requests stay tracked with nothing pointing at them. The discard latch it
arms is left to the pipeline model below; here the redispatch's wait on the
connection already keeps the active request's events out.

Not modelled here: the deep catch-up pipelined "next" request and the
discard latch (see the pipeline model below), the header queue and which
blocks apply.

## Result

Defect in Dingo main (DRIFT D17): near tip, after a shadow wins, the next
batch may send its shadow range to the losing primary's connection while
that connection still answers the old request. The old request's block is
accepted and its BatchDone completes the new batch, usually with nothing
applied, which counts a false range-unavailable strike (three drop the
header queue and resync chain-sync), feeds already-applied blocks to the
chain's non-extending rejection count for that peer, and leaves the new
primary's request tracked but unowned. Fixed on Dingo
`fix/blockfetch-shadow-busy-peer` (`2c39f650a`): the shadow skips a connection that still
tracks a request. `TestShadowBlockfetchSkipsPeerWithTrackedRequest` binds
`EventsAttributed` and `RequestsDrain`; `TestShadowBlockfetchCandidates`
binds the shadow choice in `Dispatch`.

Review of `2c39f650a`: a same-connection fork restart
(`restartQueuedBlockfetchAfterForkLocked`) leaves the shadow's request in
the same state, tracked with no batch field pointing at it, because it
restarts without `blockfetchRequestRangeCleanup`. The fix covers it too: the
shadow check reads the tracked set, not the path that filled it.
`BlockfetchClientFixed.cfg` now allows one such restart and still passes.
Review commit `484f63a6a` rewrites test comments and cannot affect the model.

## The deep catch-up pipeline

`BlockfetchPipeline.tla` models what the client model leaves out, with no
shadow and no closes: deep in catch-up the primary dispatch pre-queues the
next range on its own connection (`startQueuedBlockfetchPrefetchLocked`);
a BatchDone promotes that request (topped up on the event subscriber),
refuses it, or cleans up; the discard latch absorbs abandoned requests; a
fork restart on the active connection latches both requests and redispatches
there; request IDs are bound only after the dispatch returns, so a terminal
event can come first. Two goroutines dispatch: the continuation worker,
which clears `blockfetchContinuationPending` before its dispatch waits, and
the chain-sync side (handlers, fork restart, timeout retry), which starts a
batch only with none running and none pending.

Dingo source (origin/main `f4e9f6fb8`): `ledger/chainsync_blockfetch_pipeline.go`
(`startQueuedBlockfetchPrefetchLocked`, `markBlockfetchRequestForDiscardLocked`,
`tryPromoteQueuedBlockfetchLocked`), `ledger/chainsync.go`
(`startQueuedBlockfetchLockedWithWaitSignal`,
`startQueuedBlockfetchFromEventLocked`, `restartQueuedBlockfetchAfterForkLocked`,
`bindBlockfetchRequestIdLocked`, `completeBlockfetchRequestForEventLocked`,
`blockfetchRequestRangeCleanup`, `handleEventBlockfetchBatchDone`,
`blockfetchEventCurrent`).

| Constant | Meaning |
| --- | --- |
| `LatchOnlyTracked` | `FALSE`: Dingo main; `TRUE`: the fix, a prefetch that lands after its batch ended latches only if its request is still tracked |
| `RecheckAfterWait` | `FALSE`: Dingo main; `TRUE`: the fix, a dispatch starts no batch when one started during its wait |
| `DispatchWaits` | `TRUE` as in Dingo; `FALSE` is a mutation |
| `TwoWorkers` | `TRUE`: a second continuation worker can take the lock while the first still dispatches, as Dingo allows; `FALSE` keeps one |
| `UseLatch` | `TRUE` as in Dingo; `FALSE` never arms the discard latch (a probe) |
| `PerConnLatch` | `FALSE` as in Dingo: the latch holds one connection, and a mark on another replaces it; `TRUE` keeps a count per connection |
| `MaxReq`, `MaxRestarts`, `MaxAbandons` | requests sent, fork restarts, timeouts |
| `MaxResyncs` | teardowns with no active request (a second cleanup after the batch ended, as a resync does) allowed; `0` in every config but the `NilRelease` ones |
| `NilRelease` | what that teardown does with the connection's oldest request when its ID is not yet bound: `"drop"` removes it and records nothing (Dingo `f637f29b0`), `"record"` removes it and remembers it by ID, `"keep"` leaves it tracked (the fix); a bound oldest request follows `BoundRelease` |
| `BoundRelease` | with `ResyncBound`: `"drop"` removes a bound oldest request unrecorded (Dingo `9cf17731c`), `"latched"` removes it and remembers its ID as released and latched (the fix) |
| `ResyncBound` | `TRUE` also lets that teardown act on a bound oldest request (a gap kept open); `FALSE` limits it to an unbound one |

| Property | Meaning |
| --- | --- |
| `EventsAttributed` | every accepted block or BatchDone serves the batch it is accepted into; a prefetched request serves one only once promoted, so its range is never taken ahead of the current one |
| `LatchOnlyAbandoned` | the discard latch never drops the running batch's own request |
| `AbandonedLatched` | every abandoned request still tracked on a connection is counted by that connection's latch (the coordinator's OneLiveRequest); not part of the seven, run by the three `LatchTwoConns`/`LatchPerConn`/`LatchSingle` configs |
| `NoBatchOverwrite` | a dispatch never starts a batch while another runs (no second request for the queued range) |
| `ReleasesAttributed` | a terminal event releases its own request's entry, bound or not |
| `UnboundNotDropped` | a teardown with no active request never drops a tracked request whose ID is not yet bound without a record |
| `RequestsDrain`, `BatchEnds`, `WaitEnds` | every tracked request is released, every batch ends, every dispatch wait ends |
| `OneWorkerBusy` | at most one continuation worker is dispatching (a reachability probe, expected to fail with `TwoWorkers`) |

| Config | Result |
| --- | --- |
| `BlockfetchPipelineLatchBug.cfg` | **fails** `LatchOnlyAbandoned`, 243 distinct states: the batch ends while the prefetch dispatch is out, the prefetch's BatchDone is handled before its ID is bound, the worker dispatches the next batch on the same connection, and the late bind arms the latch, which drops that batch's block |
| `BlockfetchPipelineLatchAttributionBug.cfg` | **fails** `EventsAttributed`: the consequence, the swallowed batch's own pre-queued request is taken for it |
| `BlockfetchPipelineOverwriteBug.cfg` | **fails** `NoBatchOverwrite`, 508 distinct states: the worker clears its pending flag and waits on one connection, a handler starts a batch on the other, and the worker then replaces it |
| `BlockfetchPipelineNoWaitBug.cfg` | **fails** `EventsAttributed` (mutation: a dispatch that does not wait) |
| `BlockfetchPipelineFixed.cfg` | passes all seven, two connections, `MaxReq = 5`, one restart, one timeout, 1,382,243 distinct states |
| `BlockfetchPipelineNilReleaseBug.cfg` | **fails** `UnboundNotDropped`, 111 distinct states at depth 12 (safety only, 8 workers): the batch ends while the prefetch dispatch is out, a second teardown with no active request removes the unbound prefetch entry and records nothing |
| `BlockfetchPipelineNilReleaseAttributionBug.cfg` | **fails** `EventsAttributed`, 187 distinct states at depth 13: the consequence, the connection looks free, the next batch starts, and the prefetch's late block is accepted into it |
| `BlockfetchPipelineNilReleaseRecordBug.cfg` | **fails** `EventsAttributed`, 196 distinct states at depth 14: the same teardown that records the release by ID is not enough, the entry still leaves the connection free and the prefetch's block can arrive before its ID is bound |
| `BlockfetchPipelineNilReleaseBoundBug.cfg` | **fails** `ReleasesAttributed`, 2,873 distinct states at depth 12: with `ResyncBound` and `BoundRelease = "drop"`, a bound request removed unrecorded releases the next batch's unbound entry when its own BatchDone arrives |
| `BlockfetchPipelineNilReleaseBoundFixed.cfg` | passes all seven and `UnboundNotDropped` with `ResyncBound = TRUE`, `BoundRelease = "latched"`, `Fixed` bounds with `MaxResyncs = 1` 2,726,487 distinct states, depth 38, 6 min 18 s with 12 workers |
| `BlockfetchPipelineNilReleaseFixed.cfg` | passes all seven and `UnboundNotDropped` (`ResyncBound = FALSE`, `NilRelease = "keep"`, `MaxResyncs = 1`, two connections, `MaxReq = 5`, one restart, one timeout), 2,224,899 distinct states at depth 38, 4 min 57 s with 12 workers |
| `BlockfetchPipelineTwoWorkersReachBug.cfg` | **fails** `OneWorkerBusy`, 1,144 distinct states: a second continuation worker does run while the first still dispatches |
| `BlockfetchPipelineFixedTwoWorkers.cfg` | passes all seven with `TwoWorkers`, two connections, `MaxReq = 4`, one restart, one timeout, 969,681 distinct states: the recheck after the wait also keeps a second worker from replacing the first one's batch, and from leaving the queue with no dispatcher |
| `BlockfetchPipelineFixedNoLatch.cfg` | passes all seven with `UseLatch = FALSE`, `Fixed` bounds, 1,342,651 distinct states |
| `BlockfetchPipelineLatchTwoConnsBug.cfg` | **fails** `AbandonedLatched`, 1,314 distinct states at depth 12 (safety only, 8 workers): a promotion refused on `a` leaves its request tracked and latched, a worker dispatches on `c`, a fork restart on `c` marks the latch, and the mark replaces `a`'s count; `a`'s request is outstanding and counted by nothing |
| `BlockfetchPipelineLatchSingleFixed.cfg` | passes `TypeOK` and the four attribution invariants, Dingo's single latch, two connections, `Fixed` bounds, 1,382,243 distinct states: the replaced latch misattributes nothing, since the uncounted request is still tracked and a batch on its connection waits for it |
| `BlockfetchPipelineLatchPerConnFixed.cfg` | passes `AbandonedLatched` and the four attribution invariants with `PerConnLatch = TRUE`, `Fixed` bounds, 1,342,651 distinct states, 24 s: a count per connection keeps every abandoned request counted |

With `DispatchWaits` the latch is redundant for attribution in this model,
which `BlockfetchPipelineFixedNoLatch.cfg` checks: every request it covers is
also still tracked, so the redispatch waits for it, and a block that arrives
with no batch running is dropped. It is load-bearing only for the near-tip
shadow, which does not wait.

After the D31 fix the cleanup member of the same class is unreachable here:
`blockfetchRequestRangeCleanup` latches "next" without checking that it is
still tracked, so once a spurious latch has shifted attribution by one
request, each cleanup re-arms it for a request already finished. Within the
model nothing but the D31 path creates that shift.

A third defect, reported on the fix for D31 (Dingo `f637f29b0`): DRIFT D66
(CONCURRENCY DC48), below.

Two defects in Dingo main:

- DRIFT D31 (CONCURRENCY DC9): a pre-queued request whose BatchDone the
  ledger handled before `RequestRange` returned its ID still arms the discard latch when its batch
  is gone. The latch then swallows the next request on that connection: its
  blocks are dropped and its BatchDone is taken as the abandoned one's. Deep
  in catch-up that batch's own pre-queued request then completes it out of
  order (blocks that do not fit the tip, a false range-unavailable strike),
  and its cleanup latches that request again, so the shift repeats until
  three strikes drop the header queue and resync chain-sync. Reached after a
  timeout, a normal completion or a fork restart while the prefetch dispatch
  is out. Fixed on Dingo `fix/blockfetch-prefetch-latch` (`b2491694d`);
  `TestBlockfetchPrefetchFinishedBeforeDispatchReturnsKeepsNextBatch` binds
  `LatchOnlyAbandoned`.
- DRIFT D32 (CONCURRENCY DC10): `startQueuedBlockfetchLockedWithWaitSignal`
  does not re-check for a running batch after its drain wait, and the
  continuation worker clears its pending flag before that wait. A chain-sync
  handler can start a batch on another connection meanwhile; the worker then
  replaces it, requesting the same range again and leaving the replaced
  request tracked with nothing pointing at it (and its pre-queued "next" in
  place to be promoted later). Fixed on Dingo
  `fix/blockfetch-dispatch-recheck` (`0ec0692ae`);
  `TestStartQueuedBlockfetchKeepsBatchStartedDuringWait` binds
  `NoBatchOverwrite`.

Neither interacts with the shadow-skip fix (`fix/blockfetch-shadow-busy-peer`):
both branches start from origin/main.

Not modelled: dispatch errors (including a drain wait that times out, after
which the continuation worker tears down the header queue without checking
for a batch started during the wait), rollback generations and the
queue-head check (a refused promotion stands for every refusal), the
near-tip shadow and closes.

DRIFT D66 (CONCURRENCY DC48): after the active batch's cleanup, a second
teardown with no active request (a resync in the continuation-pending window)
falls back to `completeBlockfetchRequestLocked` and removes the connection's
oldest entry, which can be the pre-queued request whose dispatch is still out.
Nothing records it: its bind finds neither a tracked entry nor an unbound
release, and its late events are neither latched nor stale. The connection
also looks free, so the next batch starts at once and takes them
(`NilReleaseBug`, `NilReleaseAttributionBug`). Recording the release by ID is
not enough (`NilReleaseRecordBug`): the request's block can arrive before its
dispatch returns the ID, and the freed connection has by then a new batch.
The model's fix leaves the entry tracked (`NilReleaseFixed`). Fixed on Dingo
`fix/blockfetch-prefetch-latch-7101` (`9cf17731c`):
`TestBlockfetchSecondTeardownLeavesUnboundPrefetchHoldingConnection` binds
`UnboundNotDropped`. The same fallback removed a request whose ID is bound
just as unrecorded, and its BatchDone then released another batch's unbound
entry (`NilReleaseBoundBug`); fixed by releasing it as latched
(`NilReleaseBoundFixed`, Dingo `45f76facf`,
`TestBlockfetchSecondTeardownRecordsBoundAbandonedRequest`).
