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
| `MaxReq`, `MaxCloses` | requests sent in total, connections that may close |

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
| `BlockfetchClientFixed.cfg` | passes all four, `MaxReq = 5`, one close, 137,663 distinct states |
| `BlockfetchClientNoWaitBug.cfg` | **fails** `EventsAttributed` (mutation: primary does not wait) |
| `BlockfetchClientForgetBug.cfg` | **fails** `EventsAttributed` (mutation: cleanup forgets released IDs) |

Not modelled: the deep catch-up pipelined "next" request and the discard
latch (fork restart), a request ID bound after its first event, the header
queue and which blocks apply.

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
shadow check reads the tracked set, not the path that filled it. The model
leaves the fork restart out, so this member is checked on the code only.
Review commit `484f63a6a` rewrites test comments and cannot affect the model.
