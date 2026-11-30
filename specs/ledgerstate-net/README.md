# Ledger network side: header intake and block-fetch scheduling (LedgerState refactor)

The chain-sync header intake and block-fetch scheduling concerns of Dingo's
`LedgerState`: their locks, goroutines and timers, and how fetched blocks
reach the chain. One spec checks the code as it is (`Mode = "current"`) and
the refactor plan's `intake.Peers` and `fetch.Queue` (`Mode = "target"`); it
gates the intake-and-fetch phase.

Dingo source: base `9c3aae104` (worktree `ledgerstate-baseline`). Plan:
`~/Code rules.md` ("Locks", "Goroutines"), `~/Design.md` (components),
`~/Migration.md` (phase 4). No reference implementation rule covers Dingo's
own locking; every rule here is UNSOURCED against cardano-node and read from
the Go code. Which batch a block-fetch answer belongs to (shadow peer,
pipelined "next" request, discard latch, release by ID) is
`specs/blockfetch-client`'s subject; this model keeps one request at a time.
Lock vocabulary follows `specs/ledgerstate-write`: intake (`chainsyncMutex`),
gather (`blockPipelineGatherMutex`), fetch (`chainsyncBlockfetchMutex`),
writer (`transactionEventMutex`), `ls` (the embedded RWMutex).

## The code, traced

### Locks: what each guards, where it is taken

| Lock (model name) | Guards | Taken at (`ledger/`) | Nested inside it |
| --- | --- | --- | --- |
| `chainsyncMutex` (CS) | chain-sync event handling: sessions, opening rollbacks, fresh-cursor state; serializes every header admission | `chainsync.go` 378/383 (`handleEventChainsync`), 1405 (chain switch), 1551 (conn closed), 1619 (await reply), 3397 (replay goroutine), 4668 (`RecoverAfterLocalRollback`), 4833 (admission invalidation), 5766 (horizon flush); `fork_candidate.go` 316; `local_sibling.go` 147; `network_hold.go` 146; `queued_blockfetch_flush.go` 138; `replay_recovery.go` 2243 | BF, G (read), GA, W, `ls` (read, 4674), every intake leaf, FL |
| `chainsyncBlockfetchMutex` (BF) | the 48 block-fetch fields: batch, ready channel, tracked requests, discard latch, pending blocks, watchdog timer, continuation flag, header pipeline owner (`headerPipelineConnId`) | `chainsync.go` 420, 1285 (`handleEventBlockfetch`), 1413, 1553, 1640, 1706, 1806, 3206 (owner claim), 3309, 3445, 3477, 4175, 4604-4641, 4738, 4804, 5302 (mismatch), 5453 (start fetch), 5768, 5844, 6820, 7258 (re-take), 7493, 7879-8026, 8131 (continuation worker), 10902 (watchdog callback), 10989-10999 (drain wait); `chainsync_blockfetch_pipeline.go` 95; `fork_candidate.go` 133-193, 350, 416; `queued_blockfetch_flush.go` 140; `replay_recovery.go` 1118, 1278; `state.go` 3607 (Close), 5628 (peer rollback) | W (`state.go` 5632, `replay_recovery.go` 1120/1280), `ls` (read: 7031 -> 534, 8307 -> 516), RDY, FL, CONT, BH, HM, RH, RC, PH, chain mutex, blob transactions (8213 marker delete) |
| `bufferedHeaderMutex` (BH) | `bufferedHeaderEvents` | `chainsync.go` 1903, 2014, 2246, 3302, 3348, 3430, 3489, 4184, 4835 | PH (2263 -> 3502; 4835-4843): not a leaf, although its comment (`state.go` 1824-1830) says nothing is called under it |
| `peerHeaderHistoryMu` (PH) | `peerHeaderHistory`, its byte count and sequence | `chainsync.go` 2317, 2462, 2483, 2522, 2681 | `forkHeaderNonceCacheMutex` (FN) via `removePeerHeaderHistoryLocked` (2470 -> `fork_header_nonce.go` 856): not a leaf, although `state.go` 2487-2491 says so |
| `headerMismatchMu` (HM) | `headerMismatchCounts` | `chainsync.go` 3033-3062 | nothing (leaf) |
| `resyncCoalesceMutex` (RC) | `resyncCoalesce` | `chainsync.go` 3117, 3160 | nothing (logs only) |
| `rollbackHistoryMu` (RH) | `rollbackHistory`, `rollbackCounts` | `chainsync.go` 3600, 3681, 4147 | nothing (leaf) |
| `chainsyncBlockfetchReadyMutex` (RDY) | nothing BF does not: taken at the three writers of `chainsyncBlockfetchReadyChan` (`chainsync.go` 7355, 11320; pipeline 232), always under BF; the fourth writer (7815) and every reader use BF alone | | nothing |
| `queuedBlockfetchFlushMu` (FL) | the flush timer record | `queued_blockfetch_flush.go` 64, 106, 125, 142 | nothing (timer Stop only) |
| `blockfetchContinuationMu` (CONT) | the closed check and `blockfetchContinuationWG.Add` against Close's Wait | `chainsync.go` 8105; `fork_candidate.go` 276; `state.go` 3751 | nothing |
| `txValidationCommitMutex` (G) | snapshot publication against validation sessions; read side is the header verification generation pin | read: `chainsync.go` 6456 (pin, held across admission), `verify_header.go` 588 (momentary); write: `state.go` 2738 (`publishSnapshotsLocked`, under `ls.Lock`) | |
| `blockPipelineGatherMutex` (GA) | gathered chain-iterator data against a peer rollback | write: `state.go` 5585 (peer rollback, under CS); read: 7021/7141 (chain iterator) | BF, W |

### Every place two are held together

1. CS -> BF: every chain-sync handler that touches fetch state (list above).
2. CS -> G(read) -> BF: a header that does not fit the header tip
   (`chainsync.go` 5069 pin, 5302 clear queue; 6820 in `tryResolveForkPinned`).
   The success path releases G (5180) before starting block-fetch (5453).
3. CS -> GA -> BF -> W: peer rollback (`state.go` 5585-5632).
4. BF -> W without CS: `replay_recovery.go` 1118-1120, 1278-1280.
5. BF -> `ls` (read): the Mithril coverage check on every fetched block
   (`chainsync.go` 7031 -> 542 -> 534 -> 521) and the continuity audit after a
   block extends the chain (8307 -> 516).
6. `ls` (write) -> G (write): `publishSnapshotsLocked` (`state.go` 10069 ->
   2738).
7. CS -> `ls` (read): `RecoverAfterLocalRollback` (4674).
8. BF -> BH, HM, RH, RC, PH: `requestChainsyncResync` called with BF held
   (BatchDone 11780, continuation 8158, `noteBlockfetchRangeUnavailable`
   7627), `takeBufferedPeerHeaders` (3478), `nextBufferedHeaderConnId`
   (11792 -> 3348), `resetChainsyncResyncState` (4184).
9. CS -> BH -> PH; BH -> PH -> FN; PH -> FN (rows above).
10. BF -> RDY, BF -> FL (`stopQueuedBlockfetchFlush`, 7803), BF -> CONT
    (8105), CS -> BF -> FL (flush callback).

### Locks held across a call into another concern

| Held | Across | Where |
| --- | --- | --- |
| CS | block-fetch drain wait (bounded by `blockfetchBusyTimeout`) and the network `RequestRange` (BF released) | 5453 -> 7798 -> 10938, 7845 |
| CS, G (read) | `chain.AddBlockHeader` (chain mutex), header crypto pin, BF section | 5069-5302 |
| BF | `chain.AddBlockWithPointDeferredIf` (chain mutex, blob commit) | 8271 |
| BF | blob transaction deleting deferred-header markers (stale batch) | 8213 -> `database/deferred_header_marker.go` 112 |
| BF | `ls.RLock` (row 5 above) | 7031, 8307 |
| CS, GA, BF | the writer mutex (W) and chain truncation with its undo events | `state.go` 5628-5650 |
| none | EventBus publish: every handler queues on `pendingPublishes` and publishes after unlock (`pending_publish.go` 24) | |
| none | header verification on a fetched block: BF released first (7254, 7262) | |

### Goroutines and timers

| Goroutine or timer | Started by | Stops / joined | Model |
| --- | --- | --- | --- |
| chain-sync subscriber | `SubscribeFuncWithBufferPolicy` (`state.go` 3336) | Close `UnsubscribeAndWait` (3786) | `cs` |
| block-fetch subscriber | `state.go` 3325 | Close (3794) | `bf` |
| resync subscriber (`RecoverAfterLocalRollback`) | ouroboros package (`ouroboros/chainsync.go` 4203) | not the ledger's | `rs` |
| continuation worker | `go` at `chainsync.go` 8115 under CONT, after `blockfetchContinuationPending` | `blockfetchContinuationWG`, Close 3751-3770 (bounded by `CloseBlockfetchDrainTimeout`) | `c1`, `c2` |
| fork-candidate worker | `go` at `fork_candidate.go` 283, same WG | same | not modelled (same gate as continuations) |
| buffered header replay | `go` at `chainsync.go` 3388 under `replayMu` | `replayWG`, Close 3829-3830 | `rp` |
| block-fetch watchdog | `time.AfterFunc` 10897 under BF; stopped at 7350, 10884, 11308, 11668, pipeline 227 | never stopped by Close; callback not joined, no closed check | `wd`, `FireWd` |
| flush timer | `time.AfterFunc` `queued_blockfetch_flush.go` 92, armed from header admission under CS (5433, 5448) | `stopQueuedBlockfetchFlush` at dispatch and in Close (3598); callback not joined, checks closed | `fl`, `FireFl` |
| fork-candidate timer | `time.AfterFunc` `fork_candidate.go` 192 | stopped by `discardForkCandidateLocked` (Close 3607); callback not joined, checks the candidate | not modelled |

### How fetched blocks reach the chain and the apply loop

The block-fetch subscriber queues verified blocks in `pendingBlockfetchEvents`
and, every `blockfetchCommitBatchSize` blocks and at BatchDone, adds them in
arrival order with `chain.AddBlockWithPointDeferredIf` under BF; the chain
accepts a block only if it is the queued header at the head and extends the
tip, and the admission predicate drops a batch whose rollback generation
moved (8237-8330). The apply loop does not take any network lock: its chain
iterator wakes on the chain's own notification and reads blocks under the
gather lock (read), then commits under the writer mutex and publishes under
`ls` and G.

## The model

`LedgerStateNet.tla`: two peers serving one honest chain of `NB` blocks;
each header goes through the owner claim, the G pin and
`chain.AddBlockHeader`; a batch fetches the whole header queue from one peer;
answers arrive per connection in order. Every modelled lock is explicit;
leaf locks taken and released inside one step are recorded in the order graph
(`edges`). The three-way table:

| Code (`9c3aae104`) | Model (`current`) | Target (`intake.Peers`, `fetch.Queue`) |
| --- | --- | --- |
| `handleEventChainsync` under CS (363-470) | `cs`: `CsHeader`, `Claim`, `PinAdd`, `Mismatch`, `HdrRelease`, `HdrFetch` | same; CS is `intake.Peers`' lock |
| owner claim under BF (3203) | `Claim` | `fetch.Queue` keeps `headerPipelineConnId`; intake calls it with its lock held (intake -> fetch) |
| G pin across BF on a mismatch (5069, 5302) | `PinAdd` .. `HdrRelease`, `Mismatch` | kept: G ranks between intake and fetch |
| BH, PH, HM, RH, RC | leaf pairs in `Claim`, `PinAdd`, `Mismatch`, `RsLeaves` | one leaf lock per intake sub-type; PH released before FN (`HistE`) |
| dispatch (7798): BF, RequestRange with BF released, BF again | `DBegin`, `DBind` | `fetch.Queue` request table; same shape |
| watchdog `AfterFunc` running the handler under BF (10897, 11330) | `FireWd` starts `wd`; `WdRun` | the timer callback only signals the fetch worker; `fetch.Queue.Close` stops it |
| flush `AfterFunc`, CS -> BF -> FL (`queued_blockfetch_flush.go`) | `FireFl` starts `fl`; `FlRun` | owned by `intake.Peers` (it needs intake's lock first); callback signals the intake worker |
| continuation `go` under CONT (8095) | `ContStart`, `c1`/`c2`, `ContRun` | the fetch worker, started in `Start`, joined in `Close`; the signal replaces the flag's goroutine |
| replay `go` under `replayMu` (3374) | `BfDone` starts `rp`; `RpStart` | the intake worker; BatchDone signals it |
| BatchDone: flush to chain, follow-up (11600) | `BfDone`, `Fl` | same, in `fetch.Queue` |
| block verify with BF released (6976-7120) | `BfBlock`, `BfVerify`, `BfQueue` | same |
| `ls.RLock` under BF (7031, 8307) | `LsReadable` with `LsRead = TRUE` | reads from the atomic snapshot (`tip.Reader`): `LsRead = FALSE` |
| `requestChainsyncResync` + coalescing (3077-3165) | `RsH`, `RsBus`, `RsPend`; `Expire` | same leaves |
| `pendingPublishes` (publish after unlock) | `Finish`, `Publish`, `Deliver` | same |
| `RecoverAfterLocalRollback` CS -> `ls` -> BF (4656) | `rs`: `RsTake`, `RsRecover` | same (resync subscriber is outside the ledger) |
| peer rollback CS -> GA -> BF -> W (5585-5650), chain clears its queue (`chain/chain.go` 2646) | `CsRollback`, `RbChain`, `RbQueue` | same order (`specs/ledgerstate-write` owns its ledger half) |
| chunk commit under W, publish `ls` -> G (8710, 10069, 2738) | `ap`: `ApStart` .. `ApPublish` | same |
| `Close` (3573-3840) | `CloseCur` | `CloseTgt`: subscribers, intake (stop flush, join worker), fetch (join worker, stop watchdog), apply loop |

| Constant | Meaning |
| --- | --- |
| `Mode` | `"current"` or `"target"` |
| `NB`, `MinBatch` | chain length; headers needed before a batch starts without the flush timer (2 exercises the timer, 1 skips it) |
| `MaxRollbacks`, `MaxTimeouts`, `MaxEmpty`, `MaxExpire` | environment bounds |
| `BusCap` | resync subscriber buffer; 0 stands for a full buffer |
| `CloseOn`, `ApplyOn`, `MaxApply` | run Close; run the apply loop's commit and publish; chunk commits allowed in all (1 in the rollback configs) |
| `LsRead` | network handlers read ledger fields under `ls.RLock` (today) |
| `TrackEdges` | record the lock order graph (needed only by `LockOrder`) |
| `CloseStopsTimer` | target: `fetch.Queue.Close` stops the watchdog |
| `PublishUnderLock`, `VerifyUnderFetch`, `LeafWrapsCall`, `HistoryWrapsVerifier`, `ContGateUnlocked`, `Coalesce = FALSE`, `BusyCheck = FALSE`, `ReplayNewestFirst` | mutations |

| Property | Meaning |
| --- | --- |
| deadlock (TLC) | only a state where every goroutine is at rest may stutter |
| `HeadersInOrder` | per peer, headers handled directly are handled in delivery order, and so are those replayed from the buffer |
| `QueueContiguous` | chain then queued headers are blocks 1, 2, ...: blocks reach the chain in header order |
| `AppliedOnChain` | the apply loop never passes the chain |
| `OneLiveRequest` | one outstanding request at a time, owned by the running batch; cleared by BatchDone or teardown |
| `ResyncCoalesced` | one resync publication per peer per coalescing window |
| `NoPublishUnderLock` | no resync event published with a lock held |
| `LockOrder` | current: the order graph is acyclic; target: every pair goes outward-in by `Rank` and no leaf wraps another lock |
| `NoTimerAfterClose`, `CloseJoins`, `ContJoined` | no timer fires after Close returns; Close joins every ledger-owned goroutine; no continuation runs after Close |
| `ObsRefines` | each step changes the observables (headers sent, last handled index per peer and kind, chain, resync publications) only as `ObsNext` allows; both modes refine it |
| `AllFetched`, `RequestsClear`, `CloseReturns` | liveness |

`ObsRefines` is the refinement argument: the observable variables of either
mode change only by `ObsNext`, the same action, so the target exhibits no
observable step the current code cannot. TLC cannot hide internal state, so
this is stated as both modes refining one observable spec rather than as a
direct mapping from target to current.

Abstractions: one request at a time (shadow and pipelined requests are
`blockfetch-client`'s); a worker that holds nothing finishes straight after
its network call instead of re-taking BF to bind the request ID; the drain
wait before reusing a connection is not modelled (with one request at a time
it never waits); the replay slot, watchdog slot and flush slot run one
callback at a time (a second start while one runs is dropped); the flush
timer fires once rather than re-arming for the idle cutoff; the apply loop's
decode pipeline and the peer rollback's drain of it are not modelled; the
fork-candidate worker and timer are not modelled.

## Results

| Config | Result | Distinct states | Time |
| --- | --- | --- | --- |
| `LedgerStateNetCurrent.cfg` | passes | 1,874,263 | 24s |
| `LedgerStateNetCurrentClose.cfg` | passes | 539,336 | 04s |
| `LedgerStateNetCurrentContGateBug.cfg` | **fails** `ContJoined` | 2,885 | 00s |
| `LedgerStateNetCurrentJoinBug.cfg` | **fails** `CloseJoins` | 1,510 | 00s |
| `LedgerStateNetCurrentLateTimerBug.cfg` | **fails** `NoTimerAfterClose` | 8,345 | 00s |
| `LedgerStateNetCurrentPublishUnderLockBug.cfg` | **fails**: deadlock | 2,213 | 00s |
| `LedgerStateNetCurrentRollback.cfg` | passes | 6,973,903 | 02min 04s |
| `LedgerStateNetCurrentSnapshotCycleBug.cfg` | **fails**: deadlock | 40,960 | 00s |
| `LedgerStateNetLiveCurrent.cfg` | passes | 9,985 | 01s |
| `LedgerStateNetLiveCurrentClose.cfg` | passes | 959,627 | 26s |
| `LedgerStateNetLiveTarget.cfg` | passes | 13,857 | 01s |
| `LedgerStateNetLiveTargetClose.cfg` | passes | 1,813,072 | 48s |
| `LedgerStateNetTarget.cfg` | passes | 12,025,494 | 01min 17s |
| `LedgerStateNetTargetBusyBug.cfg` | **fails** `OneLiveRequest` | 1,051 | 00s |
| `LedgerStateNetTargetClose.cfg` | passes | 4,658,510 | 25s |
| `LedgerStateNetTargetHistoryWrapBug.cfg` | **fails** `LockOrder` | 4 | 00s |
| `LedgerStateNetTargetLeafWrapBug.cfg` | **fails**: deadlock | 1,319 | 00s |
| `LedgerStateNetTargetNoCoalesceBug.cfg` | **fails** `ResyncCoalesced` | 1,334 | 00s |
| `LedgerStateNetTargetReorderBug.cfg` | **fails** `HeadersInOrder` | 3,072 | 00s |
| `LedgerStateNetTargetRollback.cfg` | passes | 68,818,255 | 07min 38s |
| `LedgerStateNetTargetSnapshotCycleBug.cfg` | **fails**: deadlock | 52,283 | 00s |
| `LedgerStateNetTargetTimerBug.cfg` | **fails** `NoTimerAfterClose` | 15,023 | 00s |
| `LedgerStateNetTargetVerifyUnderFetchBug.cfg` | **fails**: deadlock | 56,898 | 00s |

TLC 2.19, `-workers auto` (28), SYMMETRY over `Peers` in every safety
config, two peers, `NB = 2`. Every `*Bug.cfg` fails by the stated violation
or a deadlock; the deadlock states were checked by hand to be the intended
cycle. `CurrentRollback` and `TargetRollback` use `MinBatch = 1` (no flush
timer: that is what keeps them tractable) and `MaxApply = 1`. Run through a
wrapper equal to `scripts/run-model.sh`'s per-config check but with TLC's
`-metadir` on the heavy-run temporary directory: `TargetRollback`'s state
files outgrow the tmpfs that `run-model.sh` writes them to.

## Findings

Recorded in the refactor's `FINDINGS.md`; none is fixed by the refactor.

- **F-N1, a lock cycle in today's code** (`CurrentSnapshotCycleBug`): a
  mismatching header holds `chainsyncMutex` and the generation pin
  (`txValidationCommitMutex` read, 5069) and waits for the fetch mutex
  (5302); the block-fetch subscriber holds the fetch mutex and calls
  `ls.RLock` (Mithril coverage check on every block, 7031 -> 534; audit read
  after an add, 8307 -> 516); the apply loop holds `ls.Lock` and waits for
  `txValidationCommitMutex.Lock` in `publishSnapshotsLocked` (2738), which
  waits for the pin. The code already releases the fetch mutex before the
  verification's read of G (7262) but not before these `ls` reads.
  `CurrentRollback` passes only because it leaves the apply loop out.
- **F-N2** (`CurrentLateTimerBug`): Close never stops the watchdog, whose
  callback has no closed check, so it can retry a range, arm a new timer and
  queue events after Close returns.
- **F-N3** (`CurrentJoinBug`): no `AfterFunc` callback is joined by Close.
- **F-N4**: `bufferedHeaderMutex` and `peerHeaderHistoryMu` are documented as
  leaves but nest PH and FN (no cycle).
- **F-N5**: `chainsyncBlockfetchReadyMutex` adds nothing to the fetch mutex.

Not a finding: blockfetchContinuationMu is not needed for Close's join
today, because every continuation start runs under the fetch mutex and Close
takes that mutex after setting `closed` (`state.go` 3598-3609); with the gate
check moved outside CONT the model still passes ContJoined (1,878,718
states). `CurrentContGateBug` drops both orderings.

Leads, not modelled: replay recovery holds the fetch mutex across the writer
mutex without `chainsyncMutex` (`replay_recovery.go` 1118-1120, 1278-1280),
and the applied-state rollbacks hold the writer mutex across `ls`
(`specs/ledgerstate-write`). With the header pin across the fetch mutex this
closes G -> fetch -> writer -> `ls` -> G if recovery can run while chain-sync
admits headers; `specs/ledgerstate-write` or the rollback model should check
it.

## For the intake-and-fetch phase

What the intake-and-fetch phase must keep, and what it must decide:

1. Keep the order intake -> fetch, and the generation pin held across the
   fetch mutex on a mismatch (5302): the pin ranks between intake and
   fetch, so `txValidationCommitMutex`'s read side cannot sit "after the tip
   store" as the plan's single linear order has it. The full order the
   network side needs, outermost first: intake (CS), gather (GA), `ls`
   (tip store write lock), generation pin (G), fetch (BF), writer (W),
   leaves. `LockOrder` checks it in every target config.
2. The cycle F-N1 goes away only if the two `ls.RLock` reads under the fetch
   mutex (`mithrilLedgerSlotSnapshot`, `validationStateSnapshot`) read the
   atomic snapshot; the target configs assume the tip-reader phase moved
   them (`LsRead = FALSE`). If they stay on `ls.RLock` the target keeps the
   deadlock (`TargetSnapshotCycleBug`). This is the one place the network
   phase depends on the tip-reader phase's reader list.
3. The intake lock is held across the fetch dispatch's drain wait and the
   network `RequestRange`; a pure refactor keeps that, against the
   guideline "no lock across a network call". It needs an allowance entry,
   not a fix in this phase.
4. Fetch calls intake's leaves with its lock held (resync request, buffer
   lookups, rows 8 above): allowed by the order (leaves innermost) but an
   exception to "no component method with a foreign lock held". Keep each
   such intake method a leaf: `TargetLeafWrapBug` shows the deadlock when
   the buffer lock wraps a fetch call.
5. PH must be released before the call into the fork nonce cache (FN)
   (`TargetHistoryWrapBug`); the same for BH before PH.
6. The flush timer belongs to `intake.Peers`, not `fetch.Queue`: its
   handler takes intake's lock first. `headerPipelineConnId` (the pipeline
   owner) is guarded by the fetch mutex today; keep it in `fetch.Queue`.
7. Goroutines: one intake worker (replay, flush) and one fetch worker
   (continuation, watchdog), started in `Start`, joined in `Close`; timer
   callbacks only signal. `fetch.Queue.Close` joins its worker before it
   stops the watchdog, or a teardown retry re-arms it
   (`TargetTimerBug`). This changes timing only: a watchdog firing waits
   behind a continuation's dispatch on the same worker.
8. The peer rollback holds intake, gather and fetch across the writer mutex
   (rule 4 of the plan does not hold for it until the rollback phase).
