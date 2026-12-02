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
`specs/blockfetch-client`'s subject; this model keeps one live request at a
time, plus, in the start-over configs, the torn-down requests a fork restart
leaves in the table (section "Start over a live batch (M-N6)").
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
| `rollbackMutex` (RB) | serializes every rollback path (`specs/ledgerstate-rollback`) | `state.go` 5513 (peer rollback, under CS), 4564 | GA, BF, W, `ls`; the F-C1 publish |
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
| CS, RB | inline `EventBus.Publish` of the LocalLedgerRollback resync (F-C1); its subscriber takes CS | `state.go` 5296-5298 -> 4584, from `rollbackChainAndStateDeferredDepthIf` 5687 (callers: `chainsync.go` 3878, `fork_candidate.go` 321, `local_sibling.go` 245) |
| none | every other EventBus publish of a CS handler: queued on `pendingPublishes`, published after unlock (`pending_publish.go` 24) | |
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
| drain wait before the dispatch, BF released (refactor head `startQueuedBlockfetchLockedWithWaitSignal`, `waitForBlockfetchRequestLockedWithSignal`); same-connection fork restart (`restartQueuedBlockfetchAfterForkLocked`) | `DWait`, `DWake`, `DTimeout`; `HdrRestart` (only with `StartOver > 0`) | same shape in the refactor (F-N6 kept); the fix is `Reserve = "full"` |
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
| `LsStay` | reader functions ("mithril", "audit", "switch", "recover") left on `ls.RLock` in a target |
| `ResyncInline` | the peer rollback publishes LocalLedgerRollback inline under CS and RB (today, and the pure-refactor target) |
| `ReconcileFrom` | where an over-k reconcile starts (F-C1's second route): `"hdr"`, fork resolution on the header path (`MismatchDeep`); `"rb"`, a peer rollback refused as too deep (`CsRollbackDeep`); `{}` in every earlier config |
| `ReconcileInline` | the reconcile publishes LocalLedgerRollback inline under CS and RB (`RcPub`; today); FALSE queues it on `pendingPublishes` |
| `Detach` | a publisher blocked by a subscriber that waits for the publisher's own lock times out and detaches it (the bus's policy); FALSE waits forever |
| `OwnerReadUnderFetch` | the replay reads the pipeline owner under BF (target) |
| `MaxSwitch` | chain-switch events |
| `TrackRace` | record `hist.race` (needed only by `OwnerReadOrdered`; TRUE in `CurrentPipelineRaceBug` and `TargetPipelineRead`) |
| `MaxSend` | a peer's header deliveries are capped at this count (99 in the two-peer configs, never binding; 2 in the 3-peer configs) |
| `StartOver` | same-connection fork restarts allowed (`HdrRestart`); 0 in every config before M-N6, which also leaves the drain wait unmodelled there |
| `Reserve` | `"none"` (today and the pure refactor); `"restart"`: a fork restart defers to a pending continuation (probe); `"full"`: also a dispatch waiting for its drain is a reservation `Busy` counts (the F-N6 fix) |
| `TrackLastAct` | Intake: record `lastActiveConnId` (needed only by `NoResidue`; TRUE in `IntakeCurrentResidueBug`) |
| `Fork` | Intake: `"none"` (a goroutine per finished fork candidate, today); `"pull"`: `fetch.TakeCandidate` and one `fork.Switcher` (M5); `"overwrite"`, `"twotakers"`, `"guardnogen"`: mutations of `"pull"` (see "Fork hand-off as a pull") |
| `CloseStep` | target: `"none"` (the fetch worker just exits); `"locked"`: the `Next(ctx)` step that observes cancellation sets the queue's closed flag under BF; `"unlocked"`: mutation; `"take"`: `"locked"` with the Switcher's loop parked in `TakeCandidate`, woken by the closing step; `"takenowake"`: mutation; `"dog"`, `"dogblock"` and the mutations `"doglocked"`, `"dognojoin"`, `"doginline"`, `"dogearly"`, plus the contrast `"loopblock"`: see "Watchdog goroutine" |
| `Await` | target: `"none"` (no AwaitBatchEnd caller); `"end"`, `"idle"`, `"unlocked"`: the condition-variable wait and where it is woken (see "Fetch queue API"); `"<caller>-<wait>"`: the capacity waits as caller loops (see "Fork concurrency and the capacity waits") |
| `ForkMismatch` | a header that fits by number may still mismatch (a fork header), so the pin can be held on a mismatch while a batch adds blocks |
| `PublishUnderLock`, `VerifyUnderFetch`, `LeafWrapsCall`, `HistoryWrapsVerifier`, `ContGateUnlocked`, `Coalesce = FALSE`, `BusyCheck = FALSE`, `ReplayNewestFirst` | mutations |

| Property | Meaning |
| --- | --- |
| deadlock (TLC) | only a state where every goroutine is at rest may stutter |
| `HeadersInOrder` | per peer, headers handled directly are handled in delivery order, and so are those replayed from the buffer |
| `QueueContiguous` | chain then queued headers are blocks 1, 2, ...: blocks reach the chain in header order |
| `AppliedOnChain` | the apply loop never passes the chain |
| `OneLiveRequest` | one outstanding request at a time, owned by the running batch; cleared by BatchDone or teardown |
| `NoStartOverLive` | a batch begins only when none is live (F-N6) |
| `ResyncCoalesced` | one resync publication per peer per coalescing window |
| `NoPublishUnderLock` | no event queued on `pendingPublishes` is published with a lock held (passed before only because the inline rollback resync was not modelled) |
| `ResyncNotUnderIntake`, `ResyncAttached` | the LocalLedgerRollback resync is not published under CS; the resync subscriber is never detached (F-C1) |
| `OwnerReadOrdered` | every pipeline-owner read is ordered with its writers by BF (F-C2) |
| `LockOrder` | current: the order graph is acyclic; target: every pair goes outward-in by `Rank` and no leaf wraps another lock |
| `NoTimerAfterClose`, `CloseJoins`, `ContJoined` | no timer fires after Close returns, and the watchdog goroutine neither sees a deadline nor runs the handler then; Close joins every ledger-owned goroutine; no continuation runs after Close |
| `ObsRefines` | each step changes the observables (headers sent, last handled index per peer and kind, chain, resync publications) only as `ObsNext` allows; both modes refine it |
| `NoBeginAfterClosed` | no batch begins after the queue's closing step set closed |
| `NoLostWakeup` | an AwaitBatchEnd waiter is never parked, with BF free and no broadcast pending, while the batch is idle, the queue is closed or its cancelled context's callback has run |
| `CandidateNotLost` | Intake (action property): a fetched candidate leaves fetch only by being taken, a reset or its connection closing |
| `OneSwitchAtATime` | Intake and ForkConc: at most one candidate is between `TakeCandidate` and the end of its switch (the serial fork loop: the M5 pull and the one-Switcher options only; the code fails it, `IntakeTargetSlotsSerialBug`, `ForkCandidatesTakeSlotsConcurrentBug`) |
| `SwitchesSerial`, `NoInterleavedRollback` | Intake and ForkConc: what the code guarantees for concurrent switches: at most one switch is between its tip check and the end of its install (CS), and no switch rolls back while another is between its rollback and its install |
| `NoRollbackAfterClosed`, `RollbackInstalls`, `NoInstallAfterClosedCheck`, `NoInstallAfterPumpClose` | ForkConc: 35.21 with concurrent switches (as in Blocks), and 35.21 #4's premise that no switch installs after `Pump.Close` |
| `NoStaleSwitch` | Intake: no switch to a candidate whose tip or generation the ledger moved past since it was requested |
| `CloseWakesTake` | Net: a parked `TakeCandidate` is never left parked, with BF free and no broadcast pending, once the queue is closed |
| `FetchedEventuallyTaken` | Intake liveness: a fetched candidate is taken or discarded |
| `CallerWakes`, `NoSpin` | Net: a capacity-wait caller is woken as today's captured channel wakes it; its batch-end wait never returns at once with no end since its capture (M-FORKCONC) |
| `BaseRefined`, `NotLostToRequest`, `NotLostToReset`, `ParkIntoEmpty` | ForkConc: the take window refines base; a fetched candidate is lost to no request, reset or close; a park queues the candidate behind every waiting one (the FIFO; in a one-slot window, the slot was empty) (M-FORKCONC) |
| `FetchedKept` | Intake (action property, `"slots"`): a fetched candidate leaves the FIFO only by being taken, oldest first |
| `AllFetched`, `RequestsClear`, `CloseReturns`, `AwaitReturns` | liveness |

`ObsRefines` is the refinement argument: the observable variables of either
mode change only by `ObsNext`, the same action, so the target exhibits no
observable step the current code cannot. TLC cannot hide internal state, so
this is stated as both modes refining one observable spec rather than as a
direct mapping from target to current.

Abstractions: one live request at a time (shadow and pipelined requests are
`blockfetch-client`'s); the drain wait and the requests a fork restart leaves
in the table are modelled only when `StartOver > 0` (without them it never
waits); a worker that holds nothing finishes straight after its network
call instead of re-taking BF to bind the request ID; the replay slot, watchdog slot and flush slot run one
callback at a time (a second start while one runs is dropped); the flush
timer fires once rather than re-arming for the idle cutoff; the apply loop's
decode pipeline and the peer rollback's drain of it are not modelled; the
fork-candidate worker and timer are not modelled (Net has only the
Switcher's wait in `TakeCandidate`, with no candidate; the candidate is
Intake's).

## Results

As first committed (ef3c4c0). Every config was re-run after the
intake-core changes; the current numbers are in "Intake state and every
chainsyncMutex site" below (counts grew with RB, the chain-switch process
and the detach step; every verdict is unchanged).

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
- **F-N6 start-over-live-batch: reproduced** (`CurrentStartOverBug`,
  `CurrentStartOverWaitBug`); see "Start over a live batch (M-N6)" below.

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

## Intake state and every chainsyncMutex site (model-intake-core)

Gates intake-core, which moves `chainsyncMutex` (CS), the state it guards
and its handlers out of `LedgerState`. Built from the independent lock
audit (`AUDIT-chainsyncmutex.md`, `tools/lockgraph/`) and re-read at
`9c3aae104`; where the audit was wrong it is said below. Two parts:

- `LedgerStateNet.tla` gained the rollback lock RB in the order, the
  LocalLedgerRollback publish of the peer rollback with the bus's
  detach-on-stall policy (F-C1), the replay goroutine's unordered owner read
  (F-C2), the chain-switch subscriber (S2), and per-function `ls` readers
  (`LsStay`) so the F-N1 fix can be checked against each reader (F-C6).
- `LedgerStateIntake.tla` (new) holds the per-connection state CS guards and
  every goroutine that takes CS, with three connections and symmetry. Each
  CS section is one step (nothing in it waits on anything this module
  models; the waits under CS are `LedgerStateNet`'s); what interleaves is
  who gets CS next, the steps taken before it (hold flag, the resync
  handler's hold check, the close handler's coalesce clear) and the
  block-fetch goroutine, which changes intake state without CS (F-C3). It
  also records the lock pairs every site makes and checks the combined
  graph.

### Coverage: every CS acquisition

13 functions, 14 `Lock` calls (378 and 383 are two branches of one
function), confirmed by grep at base.

| Site | Lock | Goroutine (entry) | Model action |
| --- | --- | --- | --- |
| S1 `handleEventChainsync` | `chainsync.go` 378 (bad payload), 383 | chain-sync subscriber (`state.go` 3192) | header path: Net `CsHeader` .. `HdrDone`; Intake `CsHeader`. Rollback: Net `CsRollback`, CS -> RB -> GA -> BF -> W, `RbChain`, `RbQueue`, `RbPub`; Intake `CsRollback` (deferral, counts, loop break). Closed connection 385-398: Intake `CsClosed`. `SessionReopened` 400-414: `CsReopen`. Hold 416: `CsBody` `held` branch. Failed blockfetch peer 419-437: abstracted (a BF-only fence over the same buffer drop as the closed branch; `blockfetch-client` owns failure marking). Opening rollback 439-444: `CsRollback` first disjunct, `CsHeader` resolve. Bad payload 378: abstracted (logs only) |
| S2 `handleChainSwitchEvent` | 1405 | chain-switch subscriber (3204) | Net `SwStart`, `SwRun` (BF held across the `PrimaryChainTip` read); Intake `SwBody` (live fallback, hand-off, fresh cursor, replay) |
| S3 `handleConnectionClosedEvent` | 1551 | conn-closed subscriber (3208) | Intake `CcTake` (coalesce clear before CS), `CcBody` |
| S4 `handleEventChainsyncAwaitReply` | 1619 | await-reply subscriber (3193) | Intake `DispBody("aw")`; its BF/dispatch shape is Net `HdrFetch` |
| S5 replay closure | 3397 | replay goroutine (3388) | Net `RpStart` (+ owner race); Intake `RpBody` |
| S6 `RecoverAfterLocalRollback` | 4668 | ouroboros resync subscriber (`ouroboros/chainsync.go` 4203) | Net `RsTake`, `RsRecover`; Intake `RsTake` (hold check before CS), `RsBody` (reset, history replay, dispatch) |
| S7 `invalidateChainsyncHeaderAdmission` | 4833 | whichever goroutine flushes the `PeerTipAdmission` wrapper (5185-5207), after its unlock | Intake `CsInvWait`, `CsInv` (modelled on the chain-sync subscriber's own flush; from the hold's flush it runs under NH: pair NH -> CS) |
| S8 `flushQueuedHeadersForHorizonWait` | 5766 | gouroboros chain-sync client goroutine (`AwaitChainsyncHeaderAdmission`) | Intake `DispBody("hz")` |
| S9 `finishForkCandidate` | `fork_candidate.go` 316 | fork-candidate worker (283) | Intake `FkStart`, `FkBody` (rollback, install, drain on the candidate connection). The fork-candidate timer (192) takes BF only: role of Net `FireWd` |
| S10 `rejectRecoveryAtMithrilBoundary` | `replay_recovery.go` 2243 | apply loop, or `ApplyTrustedBatch` under `applyMu` | Intake `ApBody` (pair AP -> CS) |
| S11 `AdoptLocalForgedSibling` | `local_sibling.go` 147 | forge loop | Intake `FgBody` (peer-rollback pairs, chain add CS -> CH, may publish LocalLedgerRollback) |
| S12 `resetNetworkIngestPipeline` | `network_hold.go` 146 | Mithril coordinator (`HoldNetworkIngest`, its release) | Intake `NhFlag` (flag before CS), `NhDiscard`, `NhRelWait`, `NhRelease` |
| S13 `flushQueuedBlockfetchAfterWait` | `queued_blockfetch_flush.go` 138 | flush `AfterFunc` callback | Net `FireFl`, `FlRun`; Intake `DispBody("fl")` |

Summary: 13 of 13 sites have an action; two S1 branches (bad payload,
failed-peer fence) are abstracted for the reasons given. `handleEventBlockfetch`
and the watchdog never take CS (grep).

### Guarded state and the locks it really lives under

| Field (`state.go`) | Real guard | Model | Moves to |
| --- | --- | --- | --- |
| `chainsyncHeaderSessions`, `chainsyncOpeningRollbacks` | CS only | Intake `sess`, `orb` | intake (CS-guarded inner struct) |
| `freshCursorPeers`, `freshCursorStall*` | CS only; keyed by remote address, kept across reconnects by design | `fresh` | intake |
| `unrecoverableRollbacks` | CS only; keyed by point, time window | not modelled (logging and a fatal-report threshold; no state another handler reads) | intake |
| `lastActiveConnId`, `dropRollbackCount` | CS only; log-only | `lastAct` | intake |
| `peerHeaderHistorySequence` | CS only | abstracted (ordering counter) | intake |
| `bufferedHeaderEvents` | BH (fetch reaches it without CS) | `buf` | intake leaf (BH) |
| `peerHeaderHistory*` | PH | `hist` | intake leaf (PH) |
| `headerMismatchCounts` | HM | `mm` | intake leaf (HM) |
| `rollbackHistory`, `rollbackCounts` (per connection and point) | RH | `rbc` | intake leaf (RH) |
| `resyncCoalesce` | RC | `coal` | intake leaf (RC) |
| `queuedBlockfetchFlush` | FL | Net `t.fl` | intake leaf (FL) |
| `chainsyncState` | `ls` (written under CS + `ls.Lock`, read under `ls.RLock`) | `css` | stays with the ledger's published state; intake calls a setter |
| `lastLocalRollbackSeq/Point` | `ls` (written under RB + `ls.Lock`) | Net `"recover"` reader | rollback owner |
| `headerPipelineConnId` | BF, one unordered read (F-C2) | Net `h.owner`, Intake `owner` | fetch.Queue |
| selection, batch, fork candidate, requests | BF | `sel`, `batch`, `fc` | fetch.Queue |
| network hold flag | atomic + `networkHoldState.mu` | `held`, `hph` | ingest.Hold (leaf-clusters) |

### Results

TLC 2.19, `-workers auto`, through `heavy-run` with `-metadir` on its
temporary directory. Net configs keep two peers; Intake configs use three
connections with SYMMETRY. The Intake rows are as re-measured by M-FETCH-API
(cc15d76, `-workers 10`); the Net rows are unchanged by every later
re-run.

Net configs keep two peers, except the 3-peer configs. The full
`Current3.cfg` and `Target3.cfg` (NB 2, one switch, one empty answer) hit a
2 h timeout at 625,032,369 and 677,982,368 distinct states with no
violation, so they stay as documented long runs. `Current3Switch` and
`Target3Switch` (one switch, no empty answer) and `Current3Empty` and
`Target3Empty` (one empty answer, no switch) cover that space in their
place, with `MaxSend = 2`; each finishes in under a minute. Three-connection
coverage of the Intake sites is in the Intake configs.
Intake splits its sites over configs (all-sites-at-once grew past 90
million states): `Current`/`Target` (three chain-sync events, a switch, two
closes, replay, invalidation, block-fetch side), `Sites` (S4, S8, S13, S9),
`Reset` (S10, S11 with the S6 recovery it triggers, S12); `Order` checks
the fixed lock pairs of every site once (a constant). Net rows were run
before `ForkMismatch` was added (FALSE in all of them: no behaviour
change) except `TargetAuditStayBug` and `TargetSwitchStay`. The Net rows
below were re-run after the state-space reductions listed after the table;
every verdict is unchanged.

| Config | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `LedgerStateNetCurrent.cfg` | passes | 931,139 | 108 | 28s |
| `LedgerStateNetCurrentClose.cfg` | passes | 273,590 | 59 | 6s |
| `LedgerStateNetCurrentContGateBug.cfg` | **fails** `ContJoined` | 1,714 | 18 | 2s |
| `LedgerStateNetCurrentJoinBug.cfg` | **fails** `CloseJoins` | 673 | 16 | 1s |
| `LedgerStateNetCurrentLateTimerBug.cfg` | **fails** `NoTimerAfterClose` | 6,767 | 21 | 1s |
| `LedgerStateNetCurrentPipelineRaceBug.cfg` | **fails** `OwnerReadOrdered` | 756 | 23 | 1s |
| `LedgerStateNetCurrentPublishUnderLockBug.cfg` | **fails**: deadlock | 973 | 25 | 1s |
| `LedgerStateNetCurrentResyncDeadlockBug.cfg` | **fails**: deadlock | 78,250 | 42 | 2s |
| `LedgerStateNetCurrentResyncUnderLockBug.cfg` | **fails** `ResyncAttached` | 36,267 | 37 | 2s |
| `LedgerStateNetCurrentRollback.cfg` | passes | 3,160,259 | 136 | 212s |
| `LedgerStateNetCurrentSnapshotCycleBug.cfg` | **fails**: deadlock | 61,854 | 46 | 2s |
| `LedgerStateNetLiveCurrent.cfg` | passes | 7,347 | 47 | 2s |
| `LedgerStateNetLiveCurrentClose.cfg` | passes | 426,599 | 59 | 28s |
| `LedgerStateNetLiveTarget.cfg` | passes | 10,207 | 54 | 3s |
| `LedgerStateNetLiveTargetClose.cfg` | passes | 1,020,504 | 69 | 61s |
| `LedgerStateNetTarget.cfg` | passes | 6,048,731 | 132 | 69s |
| `LedgerStateNetTargetBusyBug.cfg` | **fails** `OneLiveRequest` | 771 | 24 | 1s |
| `LedgerStateNetTargetClose.cfg` | passes | 2,941,689 | 81 | 36s |
| `LedgerStateNetTargetHistoryWrapBug.cfg` | **fails** `LockOrder` | 4 | 4 | 1s |
| `LedgerStateNetTargetLeafWrapBug.cfg` | **fails**: deadlock | 700 | 27 | 0s |
| `LedgerStateNetTargetMithrilStayBug.cfg` | **fails**: deadlock | 79,671 | 47 | 2s |
| `LedgerStateNetTargetNoCoalesceBug.cfg` | **fails** `ResyncCoalesced` | 960 | 23 | 1s |
| `LedgerStateNetTargetPipelineRead.cfg` | passes | 5,104 | 54 | 2s |
| `LedgerStateNetTargetReorderBug.cfg` | **fails** `HeadersInOrder` | 2,805 | 35 | 1s |
| `LedgerStateNetTargetResyncInlineBug.cfg` | **fails** `ResyncAttached` | 5,199 | 42 | 1s |
| `LedgerStateNetTargetRollback.cfg` | passes | 34,399,396 | 152 | 424s |
| `LedgerStateNetTargetSnapshotCycleBug.cfg` | **fails**: deadlock | 77,065 | 47 | 2s |
| `LedgerStateNetTargetSwitchStayOrderBug.cfg` | **fails** `LockOrder` | 28 | 12 | 0s |
| `LedgerStateNetTargetTimerBug.cfg` | **fails** `NoTimerAfterClose` | 16,528 | 24 | 2s |
| `LedgerStateNetTargetVerifyUnderFetchBug.cfg` | **fails**: deadlock | 84,115 | 48 | 2s |
| `LedgerStateIntakeCurrent.cfg` | passes | 9,728,365 | 33 | 38s |
| `LedgerStateIntakeCurrentClosedActionBug.cfg` | **fails** `NoActionAfterClose` | 3,458 | 9 | 00s |
| `LedgerStateIntakeCurrentDeferBug.cfg` | **fails** `SessionExclusive` | 11,049 | 9 | 00s |
| `LedgerStateIntakeCurrentForgetBug.cfg` | **fails** `ClosedClean` | 11,731 | 9 | 00s |
| `LedgerStateIntakeCurrentHoldBug.cfg` | **fails** `HoldDrains` | 2,112,994 | 16 | 07s |
| `LedgerStateIntakeCurrentHoldPreBug.cfg` | **fails** `NoAdmitWhileFlagged` | 4,705,142 | 18 | 15s |
| `LedgerStateIntakeCurrentReset.cfg` | passes | 6,968,512 | 33 | 29s |
| `LedgerStateIntakeCurrentResidueBug.cfg` | **fails** `NoResidue` | 3,561 | 8 | 00s |
| `LedgerStateIntakeTarget.cfg` | passes | 9,728,365 | 33 | 39s |
| `LedgerStateIntakeTargetFixed.cfg` | passes | 18,150,449 | 38 | 01min 11s |
| `LedgerStateIntakeTargetHoldBug.cfg` | **fails** `HoldDrains` | 2,149,466 | 16 | 07s |
| `LedgerStateIntakeTargetReset.cfg` | passes | 6,968,512 | 33 | 29s |
| `LedgerStateIntakeTargetSites.cfg` | passes | 10,179,388 | 30 | 46s |
| `LedgerStateNetTargetResyncQueued.cfg` | passes | 50,545 | 82 | 1s |
| `LedgerStateNetTargetAuditStayBug.cfg` | **fails**: deadlock | 44,947 | 37 | 2s |
| `LedgerStateNetTargetSwitchStay.cfg` | passes | 9,324,468 | 124 | 78s |
| `LedgerStateNetCurrentSwitch.cfg` | passes | 6,147,472 | 115 | 161s |
| `LedgerStateNetTargetSwitch.cfg` | passes | 46,127,789 | 140 | 424s |
| `LedgerStateNetCurrent3Switch.cfg` | passes | 871,264 | 88 | 12s |
| `LedgerStateNetTarget3Switch.cfg` | passes | 1,611,399 | 96 | 17s |
| `LedgerStateNetCurrent3Empty.cfg` | passes | 2,463,615 | 96 | 30s |
| `LedgerStateNetTarget3Empty.cfg` | passes | 3,731,942 | 104 | 33s |
| `LedgerStateIntakeCurrentOrder.cfg` | passes | 12 | 9 | 00s |
| `LedgerStateIntakeTargetOrder.cfg` | passes | 12 | 9 | 00s |
| `LedgerStateIntakeCurrentSites.cfg` | passes | 10,179,388 | 30 | 46s |

F-C1's second route (2026-12-01, `-workers 1` for Bug configs, 8 otherwise).
Adding `ReconcileFrom = {}` and `ReconcileInline = TRUE` to every earlier
config leaves its count unchanged (`CurrentResyncUnderLockBug` 34,528,
`CurrentResyncDeadlockBug` 75,811, `TargetResyncInlineBug` 3,773 at one
worker; `TargetResyncQueued` 50,545; `Current` 931,139; before and after).

| Config | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `LedgerStateNetCurrentReconcileHdrBug.cfg` | **fails** `ResyncAttached` | 573 | 20 | 1s |
| `LedgerStateNetCurrentReconcileHdrDeadlockBug.cfg` | **fails**: deadlock | 715 | 21 | 1s |
| `LedgerStateNetCurrentReconcileRbBug.cfg` | **fails** `ResyncAttached` | 9,625 | 30 | 1s |
| `LedgerStateNetCurrentReconcileQueued.cfg` | passes | 325,815 | 95 | 6s |
| `LedgerStateNetTargetReconcileInlineBug.cfg` | **fails** `ResyncAttached` | 1,807 | 32 | 1s |
| `LedgerStateNetTargetReconcileQueued.cfg` | passes | 53,965 | 82 | 1s |

### Coverage

| Property | Configs |
| --- | --- |
| `LockOrder` with a chain switch | `CurrentSwitch`, `TargetSwitch` (new: two peers, one switch, one empty answer); `TargetSwitchStay` (the stay variant) |
| `LockOrder` without a switch | every other target config; `TargetHistoryWrapBug` and `TargetSwitchStayOrderBug` fail it |
| Three peers, one switch | `Current3Switch`, `Target3Switch` (`MaxSend = 2`, `MaxEmpty = 0`) |
| Three peers, one empty answer and resync | `Current3Empty`, `Target3Empty` (`MaxSend = 2`, `MaxSwitch = 0`) |
| Three peers, both | `Current3`, `Target3`: long runs, 2 h timeout without a violation |

`LockOrder` is not checked in the 3-peer configs (`TrackEdges = FALSE`); the
two-peer configs check it, and a third peer adds no lock.

### State-space reductions

Counts are distinct states of the two-peer configs, before and after all
steps (the per-step gains are measured on the original counts).

| Step | Change | Kind | Measured gain |
| --- | --- | --- | --- |
| R1 | `arg[p]` and `f.gen` reset when no longer read | exact | 1.8-2.7x: `Current` 2.13M to 1.19M, `CurrentRollback` 12.0M to 6.03M, `Target` 11.9M to 6.05M, `TargetRollback` 83.4M to 34.4M, `TargetSwitchStay` 34.2M to 12.9M |
| R3 | `SwStart` and `CsRollback` merged with the CS acquisition | exact | 1.4x on `TargetSwitchStay` (12.9M to 9.32M); none on the rollback configs |
| R2 | `hist.race` behind `TrackRace` | exact | 1.1-1.7x on current-mode configs with replays (`Current` 1.19M to 1.05M, `CurrentRollback` 6.03M to 3.53M); none in target mode |
| R5 | `MaxSend` header-delivery cap | bounding | none on the existing configs (99 never binds; counts identical to the previous step); makes the 3-peer configs finite |
| R4 | `BfBlock` skips `BfVerify` when `ApplyOn = FALSE` | exact | 1.1x on `Current` (1.05M to 0.93M) and `CurrentRollback` (3.53M to 3.16M); none where `ApplyOn = TRUE` |
| R6 | the 3-peer configs split into `*3Switch` and `*3Empty`; two-peer `CurrentSwitch` and `TargetSwitch` added | bounding | the original `Current3` and `Target3` do not finish in 2 h; the four new configs finish in 12-33 s |
| R8 | Intake `lastAct` behind `TrackLastAct` | exact | 1.0-1.05x on the Intake configs that set it FALSE: `IntakeCurrent` and `IntakeTarget` 10,198,358 to 9,728,365, `IntakeCurrentReset` and `IntakeTargetReset` 7,086,060 to 6,968,512, the two `Sites` 10,209,614 to 10,179,388, `IntakeTargetFixed` 18,469,361 to 18,150,449 (measured by M-FETCH-API at cc15d76) |

Overall (R1-R4): `Current` 2.3x, `CurrentClose` 2.5x, `CurrentRollback` 3.8x,
`Target` 2.0x, `TargetRollback` 2.4x, `TargetSwitchStay` 3.7x. Exact steps
merge states that no action or invariant tells apart; bounding steps cover
less than the unreduced configs and cannot make a `*Bug.cfg` pass. Every
`*Bug.cfg` still fails on its named property, and the 8 deadlock states are
the same two cycles (F-C1 and F-N1).

Counts at a violation depend on worker timing (they vary between runs);
every deadlock state was read and is the intended one (F-C1: the rollback
at `pubL` holding CS and RB, the resync handler waiting for CS; F-N1 and
its stay variants: pin holder at `hm`, block-fetch at `b2` holding BF, apply
loop at `a4`).


### Findings (FINDINGS.md rows F-C1..F-C8)

- **F-C1 resync-publish-under-lock: reproduced.** `CurrentResyncUnderLockBug`
  fails `ResyncAttached`: a chain-sync rollback that removed an applied block
  holds CS and RB and publishes LocalLedgerRollback inline; the resync
  subscriber already holds an earlier resync and waits for CS, its buffer is
  full, the delivery times out (5 s) and the bus unsubscribes it for good:
  from then on no resync is acted on (stale connections stay, the hold
  release's re-intersect is lost). Without the timeout the same
  interleaving deadlocks (`CurrentResyncDeadlockBug`). Why the old model
  passed `NoPublishUnderLock`: its peer rollback (`RbChain`, `RbQueue`)
  never published anything, so the only publications were the queued ones.
  Kept by the pure refactor (`TargetResyncInlineBug`); queuing it on
  `pendingPublishes` passes (`TargetResyncQueued`). Needs 1024 resyncs queued
  behind one held CS in the code (`BusCap = 0` stands for that).
- **F-C1, second route: reproduced.** `reconcilePrimaryChainTipWithLedgerTip`
  (`state.go` 12304 at 88c6bfcca) publishes the same LocalLedgerRollback
  inline (12448, 12710) inside `withRollbackBoundary`, reached with CS held
  from a peer rollback refused as deeper than k (`chainsync.go` 3421) and
  from fork resolution deeper than k on the header path
  (`tryResolveForkPinned` 6310, which has released the generation pin and
  BF). With the peer rollback's publish already queued (`ResyncInline =
  FALSE`), `CurrentReconcileHdrBug` (20 states deep) and
  `CurrentReconcileRbBug` still fail `ResyncAttached`, and
  `CurrentReconcileHdrDeadlockBug` deadlocks: queuing only the first route
  does not fix the second. Queuing both passes (`CurrentReconcileQueued`,
  `TargetReconcileQueued`). Drift: whether the chain and the ledger diverged
  is not modelled, so every reconcile publishes, and it changes no chain or
  ledger state; the reconcile ends the handler (a replay's remaining
  buffered headers are not handled); `withDestructiveDatabaseTransition`,
  held across the publish too, is not modelled.
- **F-C2 pipeline-conn-race: reproduced.** `CurrentPipelineRaceBug` fails
  `OwnerReadOrdered`: the replay goroutine reads `headerPipelineConnId`
  (3406) holding only CS while BatchDone, holding BF, clears it (2303). A
  torn read can only skip or allow one replay (the replayed headers are
  re-claimed under BF), so the state stays consistent; it is a data race
  `-race` would report. The target fixes it by ownership: the field is
  fetch.Queue's, read through its lock (`TargetPipelineRead`). This is a
  narrowing in timing only (one more BF acquisition per replay start); the
  user decides whether it counts as a fix.
- **F-C3: confirmed** (not a defect): BH, PH, HM, RH, RC state is reached by
  the block-fetch goroutine without CS; Intake's `BfDone` changes it with no
  CS and every invariant still holds. `check.Held(&chainsyncMutex)` on
  `requestChainsyncResync`, `takeBufferedPeerHeaders`,
  `rejectBufferedHeaderEvents`, `isConnectionLive`, `clearQueuedHeaders`,
  `startQueuedBlockfetchLocked` would fire.
- **F-C4 pin-across-selector: settled benign.** The pinned `admit(true)`
  runs after CS is released (queued by `queuePeerTipAdmission`, 4863) and
  takes `ChainSelector.mutex`; every selector pin (selector.go 1848, 2047,
  2066, 4884; eagerness.go 101/116/420/618) is taken before `cs.mutex`,
  `selector.go` 1460 is dead in node wiring, the callbacks under `cs.mutex`
  take no G, `ls`, BF or CS, and the ChainSwitch is published after the
  selector's unlock. Order G(R) -> SEL one way only (Intake `Known`). The
  only wait under the pin is an ordered-lane enqueue (bounded by the 5 s
  detach of the ledger's chain-switch subscriber): a stall, not a cycle.
- **F-C5 chain-publish-in-preflight: settled; it is F-R3, not a publish.**
  An intent left pending at runtime (preflight failure after
  `ensureRollbackIntent` 637, or `retainIntent`) makes the next peer
  rollback's preflight call `RewindPrimaryChainToPoint` inside
  `RollbackDeferredWithPreflight`, which already holds the chain's
  `batchCommitMutex` (`chain/chain.go` 2026 -> 2410): a self-deadlock with
  CS, RB, GA, BF and W held, before `PublishPendingChainUpdates` is reached.
  That is peer-intent-self-deadlock (F-R3, kept). The publish itself would
  be a bounded stall (block policy, 100k buffer, `handleEventChainUpdate`
  takes none of the ledger locks).
- **F-C6 fetch-ls-readers: settled.** Of the audit's 20 BF -> `ls` sites, 8
  run inside `withBlockfetchMutexReleased` (BF released: tool artefact), 9
  are recovery-only (F-R2, fixed in the rollback phase), and the live ones
  are 4 reader functions: `mithrilLedgerSlotSnapshot`/`mithrilTrustBoundaryPoint`
  and `validationStateSnapshot` (block-fetch subscriber, fork install),
  `PrimaryChainTip` (chain switch), plus the peer-rollback preflight's
  `validateAndEmitRollbackUndoEmitted` (`block_event.go` 585, missed by the
  list) and `recoverRollbackIntentLocked` 504. Only readers whose BF holder
  holds no CS can close F-N1, because every goroutine that holds the pin and
  waits for BF holds CS: `TargetMithrilStayBug` and `TargetAuditStayBug` (a
  fork header holding the pin, `ForkMismatch`)
  deadlock, `TargetSwitchStay` passes. The switch, fork-install and
  preflight readers hold CS, so they are not cycle members, but each still
  breaks the target order (`TargetSwitchStayOrderBug`).
- **F-C7 hold-recovery-window (new): reproduced.** The ouroboros resync
  handler checks the hold (`ouroboros/chainsync.go` 4168) before
  `RecoverAfterLocalRollback` waits for CS; if `HoldNetworkIngest` sets the
  flag and runs its discard in between, recovery replays peer header
  history (not cleared by the discard) into the header queue and starts a
  block-fetch request while network ingest is held. The fork-candidate
  worker has the same gap (no hold check at all). `CurrentHoldBug` fails
  `HoldDrains` through the resync path (forged-sibling rollback publishes
  the resync, a header is admitted, hold, discard, recovery). Effect: a
  network request and queued headers during a Mithril import; fetched
  blocks are dropped by the block-fetch handler's hold check (1293) and the
  release resets the pipeline, so the damage is wasted work and an
  outstanding request. Kept by the target (`TargetHoldBug`); re-checking
  the hold under CS in both passes (`TargetFixed`).
- **F-C8 closed-candidate-worker (new): reproduced.** The fork-candidate
  worker started before its connection closed runs after the close handler
  discarded the candidate: it re-checks only the generation and the chain
  tip (`fork_candidate.go` 289-321), rolls back, installs, then tries to
  drain on the dead connection, fails, drops the queue and requests a resync
  for it (7509-7524), leaving a coalescing window for a closed connection.
  `CurrentClosedActionBug` fails `NoActionAfterClose`. The rollback and
  install themselves are of validated blocks, so the chain stays correct;
  the cost is a dropped tail and a spurious resync. Kept; the fix (drop a
  candidate whose connection is not live, or that is no longer
  `ls.forkCandidate`) passes in `TargetFixed`.
- Probes: `CurrentResidueBug` (state that legitimately survives a close:
  coalescing window reopened after S3's early clear, `lastActiveConnId`,
  rollback counts, fresh-cursor records by address) and
  `CurrentHoldPreBug` (the audit's proposed `check.Pre(!NetworkIngestHeld())`
  at header admission fires on a legal path: any admission between the
  flag (71) and the discard (146), from the replay or the recovery path).

Combined lock graph: no cycle through CS, RB, NH or AP in Intake's pairs
joined with the known pairs of the other ledgerstate models (`LockOrder` in
`IntakeCurrentOrder`). Cross-check: `lockgraph.py out/edges.tsv --merge-rw
--drop-try --exclude exclude-edges.tsv --dump-scc` reports one component of
six locks (`ls`, G, BF, W, `batchCommitMutex`, the local mutex at
`verify_header.go` 338), CS not in it; that component is F-N1/F-R1..R3 and
F-H6.

### Target order: the audit's 61 violating sites

| Pair (sites) | Disposition | Why |
| --- | --- | --- |
| W -> `ls`(R) (24) | preserved (allowance) | block apply reads through `LedgerView` under the writer and the rollback reads under it; the cycle through it needs a BF -> W holder without CS (recovery: F-R1 kept, F-R2 fixed by the rollback phase). Gone only when apply-loop/rollback read through `tip.Reader` |
| BF -> `ls`(R) (16) | fixed by the target for the 4 live reader functions (intake-fetch-c atomic reads, which must include `PrimaryChainTip` under BF and the fork-install caller of `validationStateSnapshot`); `block_event.go` 585 and `rollback_intent.go` 504 fixed by the rollback phase (F-R2); 8 impossible (BF released in `withBlockfetchMutexReleased`); recovery-only ones fixed by the rollback phase | `TargetMithrilStayBug`, `TargetAuditStayBug`, `TargetSwitchStayOrderBug` |
| G(R) -> `ls`(R) (6) | fixed by header-nonce | `calculateStabilityWindow` -> `era.Book.StabilityWindow` reads the published era; `epochNonceHex` moves to a `nonce.Book` leaf (F-H6) |
| G(R) -> `ls`(W) (5) | fixed by header-nonce (F-H6) | `advanceEpochCacheToSlot` under the pin: a two-lock deadlock with `publishSnapshotsLocked` (ls W -> G W); header-nonce's `HdrLocksTargetVerifyUnderPin` |
| W -> `ls`(W) (4) | preserved (allowance) for the rollback (`state.go` 5161 under W, M-ROLLBACK's order); fixed by header-nonce for `advanceEpochCacheToSlot` | |
| BF -> `ls`(W) (4) | impossible for `verify_header.go` 3937/3559 (BF released); fixed by the rollback phase for `heal_truncate_gap_nonce.go` 442 and `state.go` 5161 under recovery | |
| BF -> G(R) (2) | impossible | `selector.go` 1460 is dead in node wiring; `verify_header.go` 586 runs with BF released (7264) |

New target ranks needed beyond the plan: RB between intake and gather;
`networkHoldState.mu` and `applyMu` outside intake (NH, AP -> CS); chain
locks after the writer; selector, peer governor, chain-sync state and
connmanager callbacks after the chain locks (they are taken under CS and
under the pin, never the other way). Allowances: CS -> network
(`RequestRange`), CS/RB -> bus (F-C1), NH -> bus (the hold flush publishes
its resync under `networkHoldState.mu`), W -> `ls`, RB -> `ls`, the chain
barrier re-entry (F-R3).

### Invariants, runtime checks and Go tests (for intake-core)

| Invariant (spec) | Go function @ base | Runtime check (form) | Fires on a legal path today? | Go test to add |
| --- | --- | --- | --- | --- |
| `SessionExclusive` (Intake) | `resolveOpeningChainsyncRollback` `chainsync_opening_rollback.go` 133 (after 149); `deferOpeningChainsyncRollback` 86 (before 104) | structural: sessions + opening rollbacks in intake's CS-guarded inner struct; `check.Post(sess && !orb)`, `check.Pre(!sess)` (two map lookups, cheap) | no | `TestIntakeSessionExclusive` (`requireSessionExclusive` after every step); `TestIntakeOpeningRollbackNotDeferredWhileStreaming` (mirrors `CurrentDeferBug`) |
| `ClosedClean` | `handleConnectionClosedEvent` `chainsync.go` 1534 (before 1600) | `check.Slow(func(){ check.Post(...) })` over sessions, opening rollbacks, selected/shadow/owner/candidate, tracked requests; leaf maps read under their own locks. Exclude `activeBlockfetchConnId` without a batch, coalescing, `lastActiveConnId`, rollback counts, fresh-cursor records (`NoResidue`) | no | `TestIntakeClosedConnectionClean` (`requireClosedClean`), `TestIntakeClosedConnectionResidueKept` (pins `CurrentResidueBug`; mirrors `ForgetBug` as an assertion) |
| `FreshOnce` | `markFreshCursorRequestedLocked` 2152 | `check.Pre(!ls.freshCursorAwaitingHeadersLocked(conn))` (map lookup) | no | `TestChainSwitchFreshCursorOnce` |
| rollback counts saturate / reset | `recordRollback` 3595; `clearRollbackHistory` 3680 | `check.Post(n == 1 || n == 2)`; `check.Post(len(counts) == 0 && len(history) == 0)` | no | `TestRecordRollbackCountsSaturate`, `TestForkSwitchClearsRollbackHistory` |
| CS-only helpers | `forgetChainsyncSession` 192, `detectConnectionSwitch` 1682, `markFreshCursorRequestedLocked`, `resetChainsyncResyncState` 4170, `recoverPeerHeaderHistoryFromPointLocked` 4541 | structural first; else, inside intake, `check.Held(&p.mu) // acquired in HandleEvent, CloseConnection, ...` (sites per helper from `out/entry-sets.tsv`) | no | model-only (lock checks) |
| F-C3 helpers | `requestChainsyncResync` 3077, `takeBufferedPeerHeaders` 3486, `rejectBufferedHeaderEvents` 3497, `isConnectionLive` 483 | none on CS/BF (they take their leaf); `check.Held` on CS **would fire** | yes (fetch calls them without CS) | model-only |
| `OwnerReadOrdered` (Net, F-C2) | replay closure 3406 | structural: `headerPipelineConnId` in fetch.Queue, read through its locked method; `check.Held(&q.mu) // acquired by the fetch caller` in `clearQueuedHeaders` 2295 | n/a today (unordered read) | `TestReplayReadsPipelineOwnerUnderFetch` (`-race`) |
| `ResyncNotUnderIntake`, `ResyncAttached` (Net, F-C1 kept) | `publishLocalLedgerRollback` `state.go` 4580 | none possible ("not held" cannot be asserted); trace region `RegionIntakeResyncPublish` | yes (every peer rollback that moves the ledger tip) | `TestPeerRollbackPublishesResyncInlineKept` (pins that the subscriber receives the event before the rollback returns) |
| `HoldDrains` (Intake, F-C7 kept) | `RecoverAfterLocalRollback` 4656; `finishForkCandidate` `fork_candidate.go` 289 | none while kept (a `check.Pre(!NetworkIngestHeld())` would fire) | yes | `TestRecoverAfterLocalRollbackDuringHoldKept` (pins `CurrentHoldBug`) |
| `NoActionAfterClose` (Intake, F-C8 kept) | `finishForkCandidate` 289 | none while kept | yes | `TestForkCandidateWorkerAfterCloseKept` (pins `CurrentClosedActionBug`) |
| `NoAdmitWhileFlagged` (probe) | `handleEventChainsyncBlockHeaderWithPending` 4975 | **do not add** the audit's `check.Pre(!NetworkIngestHeld())`: it fires on a legal path | yes | `TestHeaderAdmittedBeforeHoldDiscardIsDropped` |
| `LockOrder`, deadlock freedom (both) | | model-only (TLC; `-race`; `check.Held`) | | model-only |

### Trace (BRIEF item 5)

Tasks (one per handler event, started before the CS `Lock` so the wait is
inside; constants in `internal/tracing`, `dingo.ledger.*` scheme, none at
base): `TaskHeaderAdmission` (S1, from the refactor branch),
`TaskChainSwitch` `dingo.ledger.chain_switch` (S2), `TaskConnClosed`
`dingo.ledger.conn_closed` (S3), `TaskAwaitReply` `dingo.ledger.await_reply`
(S4), `TaskHeaderReplay` (S5, refactor branch), `TaskLocalRollbackRecovery`
`dingo.ledger.local_rollback_recovery` (S6), `TaskAdmissionInvalidate`
`dingo.ledger.admission_invalidate` (S7), `TaskHorizonFlush`
`dingo.ledger.horizon_flush` (S8), `TaskForkCandidate`
`dingo.ledger.fork_candidate` (S9), `TaskMithrilReject`
`dingo.ledger.mithril_reject` (S10), `TaskForgedSibling`
`dingo.ledger.forged_sibling` (S11), `TaskNetworkHold`
`dingo.ledger.network_hold` (S12), `TaskQueuedFlush`
`dingo.ledger.queued_flush` (S13).

Regions: `RegionIntakeLockWait` `dingo.ledger.intake.lock_wait` around each
of the 14 CS `Lock` calls (start before, end when it returns);
`RegionFetchLockWait` `dingo.ledger.fetch.lock_wait` around each BF `Lock`
made under CS (420, 1413, 1553, 1640, 4738, 4804, 5302, 5453, 5768, 3206,
`fork_candidate.go` 350, 416, `queued_blockfetch_flush.go` 140);
`RegionIntakePinWait` `dingo.ledger.intake.pin_wait` (pin `RLock` 6456 from
5069/5165); `RegionHoldLockWait` `dingo.ledger.hold.lock_wait`
(`networkHoldState.mu`, the one lock outside CS). Blocking call-outs under
CS: the existing `RegionBlockfetchBatchRequest` (`RequestRange`, 7872-7879),
`RegionFetchDrainWait` `dingo.ledger.fetch.drain_wait` (10938-10999),
`RegionIntakeRollback` `dingo.ledger.intake.rollback` (the peer rollback
calls 3878, `fork_candidate.go` 321, `local_sibling.go` 245),
`RegionIntakeResyncPublish` `dingo.ledger.intake.resync_publish` (F-C1,
`state.go` 4584), `RegionIntakeCallback` `dingo.ledger.intake.callback`
(config callbacks under CS: active connection, peer sync target,
connection liveness, seen-header clear, peer header lookup),
`RegionIntakeFlush` `dingo.ledger.intake.flush` (`pendingPublishes.flush`,
after the unlock; a stall there is back-pressure, not a lock).

### The intake lock in the target: unexported, taken only inside intake

`chainsyncMutex` becomes an unexported field of the intake component: no
exported `Lock`/`Unlock`/`TryLock`, no `sync.Locker` across packages, tests
do not reach in. In the target configs every process that "takes CS" is a
goroutine calling an intake method, never a ledger handler taking the lock:
a named operation where the hold is one fixed body (`HandleEvent` S1,
`SwitchChain` S2, `CloseConnection` S3, `AwaitReply` S4, the intake worker's
replay S5, `RecoverAfterLocalRollback` S6, `InvalidateAdmission` S7,
`FlushForHorizon` S8, `ResetForMithrilBoundary` S10, `ResetForHold(then)`
S12, the intake worker's flush S13), and `Do(func(s *state, pub
*pendingPublishes))` for the two callers outside intake that hold CS across
other components' work (S9 the fork-candidate finish, S11 the forged-sibling
adoption). One closure per hold, so every position is today's. `Do` takes
the lock, runs the closure, unlocks, then flushes `pub` (today's
"flush registered before Lock" order, and the chain drain), so a closure
can never publish a queued event under the lock.

Where encapsulation touches a position or a nesting (none changes one
unless listed as a change):

| Hold | Calls out while held | Calls back into intake? | Consequence for the design |
| --- | --- | --- | --- |
| S1 header, S5, S6, S8, S13 | fetch.Queue methods (owner claim, dispatch with BF released around `RequestRange`) | yes: fetch calls intake's resync request and buffer take (F-C3) | those intake methods must take only their leaf lock and never the intake lock, or a closure inside intake's hold self-deadlocks; fetch's two-closure dispatch keeps BF released around the network call while intake stays held (allowance) |
| S1 rollback, S9, S11 | rollback.Runner (RB, GA, BF, W) and, S9, fetch's install; S11 the chain add | not on the same goroutine; on another one, F-C1: the runner's inline resync publish is consumed by `RecoverAfterLocalRollback`, which needs intake's lock | keep the publish inline in the runner (pure refactor; F-C1 kept). Moving it to `pub` is the fix, a behaviour change. S9: the fetch-owned worker must call `intake.Do` holding no fetch lock (it holds none today) |
| S12 | the hold's `then` callback runs inside intake's hold while the hold mutex is held by the same goroutine | it sets the hold's atomic flag and the ledger's `chainsyncState` | `then` must touch only atomics and the ledger setter, never the hold mutex (non-reentrant); NH -> CS stays the outer order |
| S10 | none beyond the reset | no | named operation called under `applyMu` (AP -> CS) |
| S7 | none beyond the reset; called from a pending flush, possibly under the hold mutex | no | named operation; must not be called from inside `Do` (it takes the lock) |
| S5 replay owner read | reads `headerPipelineConnId` | it is fetch.Queue's field | **position change**: a fetch-locked read inside the intake hold (CS -> BF), closing F-C2; timing only |
| `chainsyncState` writes | ledger's `ls.Lock` | no | the setter stays a ledger method called inside the closure (CS -> `ls`(W) kept) |

No other hold spans a call into a component that must take intake's lock on
the same goroutine (read: the callbacks under CS go to the selector,
connmanager, chain-sync state and peer governor, none of which calls the
ledger's intake).

### What intake-core must do differently from the plan

1. The CS-only fields are 15 (sessions, opening rollbacks, fresh cursor,
   unrecoverable rollbacks, `lastActiveConnId`, drop counts, history
   sequence). Buffers, history, mismatch, rollback and coalesce maps keep
   their leaf locks: fetch reaches them without CS (F-C3), so intake's
   methods for them stay leaves and carry no `check.Held` on intake's lock.
2. `chainsyncState` is `ls`-guarded; intake keeps calling a setter that
   takes the ledger's lock (CS -> `ls`(W) is in the order).
3. RB ranks between intake and gather; the hold mutex and `applyMu` rank
   outside intake. Add both to the package's lock-order diagram.
4. `headerPipelineConnId` must be read only through fetch.Queue (closes
   F-C2 by construction); say so in the phase commit as a timing-only
   change.
5. Keep F-C1 (inline resync publish under CS+RB), F-C7 and F-C8 as they are
   (pure refactor), with the Go tests above pinning them; the queued
   publish and the two re-checks are ready as `TargetResyncQueued` and
   `TargetFixed` if the user takes them.
6. The intake-fetch-c atomic-read change for F-N1 must cover the
   block-fetch subscriber's readers (`mithrilLedgerSlotSnapshot`,
   `mithrilTrustBoundaryPoint`, `validationStateSnapshot`); without them
   the target deadlocks. `PrimaryChainTip` under BF (chain switch) and the
   preflight readers are order violations only; move them too or list
   them as allowances.
7. Do not add `check.Pre(!NetworkIngestHeld())` at header admission, and
   do not assert full cleanup of a closed connection (`NoResidue`).
8. `chainsyncMutex` is unexported; outside callers get named operations or
   `Do` (table above). `check.Held(&p.mu)` lives only inside intake.

## Start over a live batch (M-N6)

Finding start-over-live-batch (F-N6), checked against the refactor head
`283d83ffd` (`ledger/chainsync.go`, `ledger/internal/fetch/queue.go`;
symbols, with that head's lines).

### The code

- `startQueuedBlockfetchLockedWithWaitSignal` (7496) stops the flush timer,
  then waits in `waitForBlockfetchRequestLockedWithSignal` (10629) with the
  fetch lock released (`fetch.Released`) until the connection's request
  table entries drain (or `blockfetchBusyTimeout`, 30 s), and only then
  assigns `Ready.Ch = make(...)` (7530). It is an assignment, not
  `Ready.Reopen`, and nothing re-checks `Busy` after the wait.
- `fetch.Queue.Busy` is `Ready.Ch != nil || Continuing`: false during the
  wait.
- Starters that check `Busy`, all under the intake lock: the header path
  (`handleEventChainsyncBlockHeaderWithPending`), await-reply, the stalled
  queue, the horizon flush, the chain-switch handoff
  (`handoffPipelineOnSwitchLocked`), `ensureBlockfetchDrainingQueuedHeaders` (also
  reached from the fork-candidate worker, which takes the intake lock), the
  flush callback (intake lock, then a continuation), and
  `RecoverAfterLocalRollback` (`Ready.Ch` and `Continuing`).
- Starters that do not check it: the continuation worker
  (`continueBlockfetchLocked` clears `Continuing`, then dispatches; fetch
  lock only), the watchdog (`handleBlockfetchTimeoutLocked`, fetch lock
  only, after its own teardown) and the fork restart
  (`restartQueuedBlockfetchAfterForkLocked`, under the intake lock: it looks
  only at `Ready.Ch`, so a pending continuation does not stop it).
- What leaves a table entry while `Busy` is false: a same-connection fork
  restart closes `Ready` and arms the latch but does not release the entry
  (its own dispatch then waits for it; if that wait times out the entry
  stays); and, not modelled, a shadow that wins a batch leaves the losing
  primary's entry until its own BatchDone (`handleEventBlockfetchBatchDone`).

The reading in the design note holds, and a second, shorter path exists: the
fork restart dispatches over a pending continuation without any wait.

### Model changes (`StartOver > 0` only)

- `HdrRestart`: an admitted header may resolve as a fork from the current
  tip (at most `StartOver` times). A batch on another peer is left alone; one
  on the same peer has its received blocks flushed and is torn down with its
  request moved from `tracked` to `held` and one more discard; then it
  dispatches to the peer with no `Busy` check.
- `DBegin` waits first while the peer has anything in the table (`Drain`):
  `DWait` releases BF, `DWake` takes it again and re-runs the dispatch,
  `DTimeout` (bounded by `MaxTimeouts`) fails it and retries on another peer
  with the stale entry left in the table. `BfDiscard` removes a held entry on
  its BatchDone.
- `DBegin` records `hist.over` when a batch is already on: `NoStartOverLive`.
- `Reserve = "full"` (the fix): `DWait` sets `f.rsv`, `Busy` counts it, and
  the restart defers to a pending continuation or reservation.
  `Reserve = "restart"` only makes the restart defer (probe).
- Every earlier config sets `StartOver = 0`, `Reserve = "none"`: `held`,
  `rsv`, `h.fr` and `hist.over` stay at their initial values and `Drain` is
  false, so their state spaces are unchanged (counts below).

### Results

| Config | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `LedgerStateNetCurrentStartOverBug.cfg` | **fails** `NoStartOverLive` (22-state trace) | 4,099 | 24 | 1s |
| `LedgerStateNetCurrentStartOverWaitBug.cfg` | **fails** `NoStartOverLive` (43-state trace) | 145,243 | 43 | 3s |
| `LedgerStateNetTargetStartOverBug.cfg` | **fails** `NoStartOverLive` (23-state trace) | 5,743 | 24 | 1s |
| `LedgerStateNetTargetReserve.cfg` | passes | 926,074 | 75 | 12s |

Regression (same run, `StartOver = 0` in every earlier config): every Net
config except the long `Current3` and `Target3` was re-run. Every passing
config has exactly the distinct-state count of the table above (for
example `Current` 931,139, `Target` 6,048,731, `CurrentRollback`
3,160,259, `TargetRollback` 34,399,396, `TargetSwitchStay` 9,324,468,
`CurrentSwitch` 6,147,472, `TargetSwitch` 46,127,789, the four 3-peer configs as listed). Every
`*Bug.cfg` fails on its named property; the 8 deadlock states were read
and are the intended cycles (F-C1: `cs` at `pubL` holding CS, `rs` at
`s1`; F-N1 and its variants: `cs` at `hm`, `bf` at `b2`/`bvx` holding BF,
`ap` at `a4`; `TargetLeafWrapBug`: `cs` holding BH at `hx`, `bf` holding
BF). The Intake configs (spec untouched) keep their verdicts, but their
counts are lower than the Intake rows above (`IntakeCurrent` 9,728,365
against 10,198,358, `IntakeCurrentReset` 6,968,512 against 7,086,060):
that predates this change, most likely 0922b40's `TrackLastAct` gating,
whose "none measured" entry in the reductions table is then wrong. (M-FETCH-API re-measured
them at cc15d76: the Intake rows above and R8 are corrected; times there
are at `-workers 10`.)

A probe of the fix in current mode (`TargetReserve` with `Mode =
"current"`, not committed) passes at 727,515 states.

### Traces

`CurrentStartOverBug` (22 states, the shortest):

1. A header from p1 starts a batch on p1 (header path, `Busy` false).
2. A second p1 header is admitted; the handler still holds the intake lock.
3. Block 1 and BatchDone from p1: the block goes on the chain, a header is
   left, so `startQueuedBlockfetchFromEventLocked` sets `Continuing` and
   starts worker c1; `Ready` is closed.
4. The handler resolves its header as a fork from the tip:
   `restartQueuedBlockfetchAfterForkLocked` sees `Ready.Ch == nil`, tears
   nothing down and dispatches to p1, which begins (`Continuing` still set).
5. c1 takes the fetch lock, clears `Continuing` and dispatches to p2, which
   has no table entry: it assigns `Ready.Ch` and `Active` over the live p1
   batch. The p1 batch's ready channel is never closed; its events are
   dropped as not current.

`CurrentStartOverWaitBug` (43 states; the restart defers to `Continuing`, so
only the drain-wait window is left):

1. Batch on p1 for header 1; header 2 queued; block 1 received.
2. Header 2 resolves as a same-connection fork restart: block 1 flushed to
   the chain, the p1 batch torn down with its request left in the table,
   the dispatch waits for p1, the wait times out and the retry begins a
   batch on p2.
3. Header 3 queued; block 2 and BatchDone on p2: continuation c1 scheduled.
4. c1 clears `Continuing`, dispatches to p1 and waits for p1's stale entry
   with the fetch lock released: `Busy` is false.
5. A header handler passes the `Busy` check and begins a batch on p2.
6. p1's old BatchDone arrives, consumes the latch and removes the entry; c1
   wakes and begins on p1 over the live p2 batch.

`TargetStartOverBug` fails the same way as the first trace (23 states): the
refactor's single fetch worker does not close either path.

### What the fix needs

Counting the reservation in `Busy` alone does not fix the first trace: it
has no wait, and the restart never asks `Busy`. `TargetReserve` passes
with both changes, a reservation `Busy` counts and a restart that defers to
it or to a pending continuation; with the restart change alone
(`CurrentStartOverWaitBug`) or with neither (`TargetStartOverBug`) it
fails.

| Invariant | Runtime check | Go test |
| --- | --- | --- |
| `NoStartOverLive` | none while kept (it would fire on the paths above); once fixed, `check.Pre(!live)` in the core's begin, before `Ready` is assigned | `TestStartOverLiveBatchKept` today: drives the first trace (BatchDone schedules the continuation, the same-connection restart dispatches before the worker takes the lock, then the worker runs) and pins the orphaned ready channel; a second case for the wait trace. It flips to asserting the invariant when fixed |

### Coverage

| Property | Configs |
| --- | --- |
| `NoStartOverLive` | fails: `CurrentStartOverBug`, `CurrentStartOverWaitBug`, `TargetStartOverBug`; passes: `TargetReserve` (two restarts, one wait timeout, `NB = 3`, `MinBatch = 1`, with every safety invariant and `LockOrder`) |
| drain wait, restart | only the four configs above (`StartOver > 0`); not with Close, rollbacks, the apply loop or a chain switch |

Not modelled: the shadow-win source of a stale table entry (it needs
`blockfetch-client`'s shadow request), and Close while a dispatch waits
(the code's wait also ends on the ledger context).

## Fetch queue API (M-FETCH-API)

Models the target side of the block-fetch queue design
(`DESIGN-fetch-queue.md` Part II with the amendments of sections 23-27,
and the names settled since: the worker lifecycle is a pull step
`Next(ctx) ([]event.Event, error)` that the caller loops on a goroutine
it owns, and the fork hand-off is `fork.Switcher` with
`Submit(fetch.ForkCandidate)`, `Idle()` and `Next(ctx)`) for P4d and step
0. Every item is behind a constant (`Inbox` in Intake, since removed by
M-FORKPULL; `CloseStep`,
`Await` in Net) that is `"none"` in every earlier config, so those keep
their exact state counts and verdicts. Steps 3-6 (chain-owned
generation, delivery split, owner to intake, delivery stage) and the
move of the post-range reactions out from under the fetch lock are not
modelled here.

### What each item adds

1. **Fork hand-off through `fork.Switcher`: removed.** The push inbox
   (`Inbox`, `Submit`, `Idle`) was replaced by the pull in M-FORKPULL;
   see "Fork hand-off as a pull". Its constants, actions, invariants
   (`SubmitIntoEmpty`, `NoSubmitAfterClosed`) and five configs are gone.
2. **The closing step and `closed`** (section 24 with `Next(ctx)`; Net,
   `CloseStep = "locked"`). What existed: `FwLoop` exits on cancellation,
   `CloseTgt` waits for it, and the watchdog stop after that wait
   (`TargetTimerBug`). What differs: the loop's exit now goes through
   `FwExit`, the `Next` step that observes cancellation, which sets the
   queue's own `f.closed` under BF and wakes AwaitBatchEnd waiters; from
   then on every method returns `ErrClosed`: `HdrFetch` (every intake-side
   `Fetch`) refuses, and `DBegin` records a begin made after it
   (`NoBeginAfterClosed`). `CloseStep = "unlocked"` sets it without BF.
   Whether the step is `Run`'s deferred exit or a pulled `Next` changes
   nothing here: the step that observes cancellation sets closed under
   the lock. The worker's own continuation and watchdog cannot run after
   it, and the drain-wait retake (`DWake`, `DTimeout`) and the fork
   restart only run with `StartOver > 0`, which no `CloseStep` config
   sets.
3. **AwaitBatchEnd as a condition variable** (sections 24-25; Net,
   `Await`). A waiter process `wt` (the chain-sync client goroutine,
   `AwaitChainsyncHeaderCapacity` today) and `cx` (the goroutine
   `context.AfterFunc` runs its callback on). `AwCall` takes BF, returns at
   once if stopped or `BatchIdle`, else remembers the begin generation and
   goes on to `AwWait` (ticket and unlock in one step, as `sync.Cond`
   does); `AwWake` consumes a broadcast; `AwRecheck` takes BF again and
   returns if stopped or `Ended(gen)`, else waits again. `AwCancel`
   cancels the waiter's context once; if a call is in progress its
   callback `CxRun` takes BF and broadcasts. `Wake` is the broadcast. It
   runs at every batch end (`BfDone`) and teardown (`WdRun`, `RsRecover`,
   `HdrRestart`), in the closing step (`FwExit`) and in the callback; with
   `Await = "idle"` also where the batch turns idle without ending
   (`ContRun` clearing `continuing`, `DBegin` with an empty queue ending a
   reservation). `Await = "end"` is the design as written (no wake at
   those two); `Await = "unlocked"` is `"idle"` with a callback that skips
   BF. The begin generation is a parity bit, `f.bg`, flipped by `DBegin`
   only when a waiter is modelled; one waiter sees at most one begin
   between two checks, so parity is enough. Bounds: one waiter making one
   call, one cancellation, and a broadcast is a pending flag (`sig.bc`),
   not a count.

   **Property chosen**: the lost wakeup is a safety invariant,
   `NoLostWakeup`: whenever BF is free and the waiter is parked with no
   broadcast pending, none of its return conditions holds (batch idle,
   queue closed, or context cancelled with the callback already run). A
   liveness form ("a cancelled waiter eventually returns") cannot tell
   the cancel bug apart: the batch ends later and its broadcast releases
   the waiter anyway. At quiescence a parked waiter is also a TLC
   deadlock (`cw` is not a rest state), so the deadlock check covers the
   case where nothing will ever wake it. `AwaitReturns` (every call
   returns) is checked under the spec's usual weak fairness in the small
   `LiveTargetAwait`. A waiter whose batch was replaced by a later one is
   woken when that one ends (the predicate then returns at once); waking
   it at the begin would only send it back to wait, since a batch is
   running.

   **Size**: the first `TargetAwait` (TargetClose's environment plus a
   watchdog firing, an empty answer and a fork header) was stopped after
   68 minutes at 435,519,948 distinct states with the queue still
   growing, against 6.0M for `Target`. The configs now carry the waiter
   only where it is needed: no switch, rollback, empty answer or apply
   loop, two headers per peer (`MaxSend = 2`, the R5 cap), SYMMETRY over
   `Peers` (safety only; the waiter and callback are processes, not peer
   values, so it stays sound); `TargetAwait` adds the fork header (the
   queue clear behind a pending continuation), `TargetAwaitTimeout` a
   watchdog firing instead. `LockOrder` is not checked there: the waiter
   and the callback take BF holding nothing and add no pair
   (`TargetCloseStep` checks it).
4. **Events returned, published after the outermost unlock** (section
   27). Covered by the existing `NoPublishUnderLock`, nothing added. The
   target steps that produce publications are `Mismatch` (the resync
   request, made with CS and the pin held), `BfDone`'s resync branch (BF
   held) and `RbPub` (the peer rollback's LocalLedgerRollback). The first
   two append to `pend[p]`, the goroutine's own list, which `Finish`
   publishes only after releasing every lock the goroutine holds: that is
   "the caller appends the returned events and publishes after its
   outermost unlock", with the resync requester returning its event.
   `RbPub` is F-C1: inline under CS and RB with `ResyncInline = TRUE`
   (`TargetResyncInlineBug`), returned and queued with `FALSE`
   (`TargetResyncQueued` passes). If section 27's "injected dependencies
   follow suit" is applied to the rollback runner too, F-C1 is fixed and
   `TargetResyncQueued` is the config. None of the new steps (`FwExit`,
   `Aw*`, `CxRun`, the Intake hand-off) publishes. Not modelled as
   publishers: the fetch worker's failure paths (a failed continuation
   dispatch requests a resync; the `Next` step would return it) and the
   chain switch's fresh-cursor resync (Intake `SwBody` changes the
   coalescing state, Net's `SwRun` queues no publication).
5. **Batch phases** (section 25). `Phase` names `batch.State`'s phase over
   the model state; `f.cont` is `continuing`:

   | Phase | Model |
   | --- | --- |
   | idle | `~f.on /\ ~f.rsv` |
   | reserved | `f.rsv` (a dispatch waiting for its drain, marked only with `Reserve = "full"`), or `f.on` with a header path at `"db"` (begun, `RequestRange` in flight, request not bound) |
   | requested | `f.on`, bound, no block queued (`f.pb = <<>>`) |
   | streaming | `f.on`, blocks queued |
   | continuing | `f.cont` |

   `Busy` (Begin's guard, today's `Ready.Ch != nil || Continuing`,
   `queue.go:145`) and `BatchIdle` (`Idle()`, today's capacity predicate
   inverted: request bound or `Continuing`, `chainsync.go:1820`) are
   separate operators and differ in the reserved phase: a begun batch is
   `Busy` from the begin on but counts as idle for AwaitBatchEnd until its
   request is bound. With `Reserve = "full"` (step 2, M-N6's fix) the
   drain wait is reserved, `Busy` counts it and `BatchIdle` treats
   reserved as not idle. The worker's dispatch binds at the send
   (existing abstraction), so its batch goes straight to requested.
6. **Two holds around I/O** (section 25). No change: `DBegin`/`DBind`
   already sit at the design's positions.

   | Design (`Fetch`) | Hold | Model |
   | --- | --- | --- |
   | `begin` | 1: lock; stopped; Busy; stop the flush timer; begin; arm the watchdog | `HdrFetch` (takes BF, stopped and Busy checks), `DBegin` (begin, release BF) |
   | `RequestRange` | none of fetch's (the intake caller keeps CS: allowance) | `"db"` |
   | `record` | 2: lock; generation recheck; bind the request ID | `DBind` (takes BF), `HdrDone` (releases) |
   | drain wait before `begin` | its own hold boundary (only with `StartOver > 0`) | `DWait` (release), `DWake`/`DTimeout` (retake) |

   The generation recheck in `record` is not modelled: `DBind` binds
   unconditionally and late answers are attributed by
   `specs/blockfetch-client`. The worker's dispatch finishes after the
   send, without the second hold (existing abstraction).

### Design method -> model action

The accepted APIs: `fetch.Queue` (DESIGN-fetch-queue.md 29.3 and 31) and
the site methods of `intake.Pipeline` (DESIGN-intake.md Part IV). Every
`fetch` method that can give up, fence or drain returns `(Outcome, error)`;
`Outcome.Events()` is published after the caller's outermost unlock (item
4). `Outcome`'s facts and the settle without the intake lock (MF) are not
modelled: the reactions still run where today's code runs them.

| `fetch.Queue` method | Model actions | Covered |
| --- | --- | --- |
| `Next(ctx) (Outcome, error)` | Net `FwLoop` and the job it picks (`ContRun`, `WdRun`); `FwExit`, the closing step (closed under BF, wakes `batchEnded` and `candidateFetched`); `CloseTgt` `t4`/`t4s` | yes |
| `Received(ctx, b) (Outcome, error)` | Net `BfTake`, `BfBlock`, `BfVerify`, `BfQueue` (`BfDiscard`, `BfStale` for a stale block) | yes |
| `RangeDone(ctx, r) (Outcome, error)` | Net `BfTake`, `BfDone`, `BfDiscard`, `BfStale`; Intake `BfDone`; Intake `FkDone` for a candidate's range | yes |
| `Fetch(ctx, c) (Outcome, error)` | Net `HdrFetch` -> `DBegin` (`DWait`/`DWake`/`DTimeout`) -> `DBind` -> `HdrDone`; `FlRun`'s continuation start; Intake batch starts in `CsHeader`, `DispBody`, `RsBody`, `FkBody` | yes |
| `Refetch(ctx, c, fallback) (Outcome, error)` | Net `HdrRestart` (`StartOver > 0`) | yes |
| `Fenced(id)` | none: S1's failed-peer fence is abstracted | **no** |
| `Active()` | Net `RpStart`'s owner read with `OwnerReadUnderFetch` | yes |
| `Select(c)` | Net `Claim` (`ClaimLeafA`/`B` mutation) | yes |
| `Supersede()` | Intake `FgBody` (S11) | Intake only |
| `Switch(s) Handoff` | Net `SwStart`, `SwRun`; Intake `SwBody` | yes |
| `ConnClosed(c) []event.Event` | Intake `CcBody` (also discards a candidate in fetch on that connection) | Intake only |
| `Drop() []event.Event` | Net `Mismatch`'s queue clear; Intake `CsClosed`, `CsInv`, `FkBody`'s failed-drain branch | yes |
| `Install` | Intake `FkBody` (install and drain) | Intake only; no Net lock steps |
| `AwaitBatchEnd(ctx) (bool, error)` | Net `AwCall`, `AwWait`, `AwWake`, `AwRecheck`, `AwCancel`, `CxRun`; `Wake` wherever `Idle()` turns true (`Await = "idle"`) | yes |
| `FetchCandidate(ctx, r) error` | Intake `FkFetch` (`FkStart` today) | yes |
| `TakeCandidate(ctx) (ForkCandidate, error)` | Intake `TkTake`; Net `TkCall`, `TkWait`, `TkWake`, `TkRecheck` (the wait and its wake at close) | yes |
| `Stats()` | none (reads) | **no** |
| the queue's part of a reset (selection, batch, candidate) | Net `RsRecover`; Intake `RsBody`, `ApBody`, `NhDiscard`, `NhRelease`, `CsInv`, `CsRollback`'s loop break (each discards a candidate in fetch) | yes |
| internal continuation, watchdog | Net `ContStart`/`FireWd`, `FwLoop`, `ContRun`/`WdRun` | yes |
| internal candidate timeout (`fork_candidate.go:171`) | Intake `FkDone`'s none branch (a requested candidate; the timer stops at the terminal event) | yes |

| `intake.Pipeline` method (site) | Model actions | Covered |
| --- | --- | --- |
| `Header` (S1 header, reopen, closed; S7 from its flush) | Intake `CsTake`, `CsBody` (`CsHeader`, `CsReopen`, `CsClosed`), `CsInvWait`, `CsInv`; Net `CsHeader`, `Claim`, `PinAdd`, `PinFork`, `Mismatch`, `HdrRelease`, `HdrFetch` | yes |
| `Rollback` (S1 rollback) | Intake `CsRollback`; Net `CsRollback` .. `RbQueue` (BF held by the peer rollback); recovery rewinds are `specs/ledgerstate-rollback`'s | peer path only |
| `SwitchChain` (S2) | Intake `SwStart`, `SwBody`; Net `SwStart`, `SwRun` | yes |
| `CloseConnection` (S3) | Intake `CcTake`, `CcBody` | Intake only |
| `AwaitReply` (S4) | Intake `OnceStart("aw")`, `DispBody("aw")` | Intake only |
| `FlushForHorizon` (S8; `AwaitAdmission` in the latest naming) | Intake `OnceStart("hz")`, `DispBody("hz")` | Intake only |
| `Recover` (S6) | Intake `RsTake`, `RsBody`; Net `RsTake`, `RsRecover` | yes |
| `SwitchFork` (S9) | Intake `FkBody(p)` after `TkTake` (tip check, guard, install) | Intake only |
| `ResetAtBoundary` (S10) | Intake `ApBody` | Intake only |
| `AdoptSibling` (S11) | Intake `FgBody` | Intake only |
| `Hold` (S12 discard) | Intake `NhFlag` (raised by `ingest.Hold` before the wait, MS-b), `NhDiscard` | Intake only |
| `Resume` (S12 release) | Intake `NhRelWait`, `NhRelease` | Intake only |
| `Next` (replay slot S5, flush deadline S13) | Intake `RpBody`, `DispBody("fl")`; Net `IwLoop`, `RpStart`, `FlRun` | yes |
| `Settle` (no intake lock) | Intake `BfDone`'s follow-ups (replay start, resync request), made today under BF without CS (F-C3); MF not modelled | today's positions |

- **MP (single `Pipeline`): no model change.** Every site is one intake
  hold at today's position, and each names its `Pipeline` method above.
  The spec's sites already are one CS step each, so no action, lock pair
  or count changes; Part III's "fronts" and "components" have no
  counterpart in the model.
- **MS-b (`ingest.Hold` raises its own flag): no model change.** The flag
  is raised before the wait for the intake lock, which is `NhFlag`'s
  position (before `NhRelWait`/`TakeCS`), unchanged; `TargetReset` covers
  it.

### Results

TLC 2.19, `-workers 10`, through `heavy-run`, on a scratch copy of the
spec directory.

| Config | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `LedgerStateNetTargetCloseStep.cfg` | passes | 3,916,351 | 82 | 38s |
| `LedgerStateNetTargetCloseStepBug.cfg` | **fails** `NoBeginAfterClosed` | 833 | 14 | 00s |
| `LedgerStateNetTargetAwait.cfg` | passes | 4,742,369 | 77 | 51s |
| `LedgerStateNetTargetAwaitTimeout.cfg` | passes | 5,013,126 | 67 | 50s |
| `LedgerStateNetTargetAwaitEndBug.cfg` | **fails** `NoLostWakeup` | 89,813 | 41 | 01s |
| `LedgerStateNetTargetAwaitCancelBug.cfg` | **fails** `NoLostWakeup` | 336 | 15 | 00s |
| `LedgerStateNetLiveTargetAwait.cfg` | passes | 3,502,726 | 69 | 07min 20s |

Traces (each read):

- `TargetCloseStepBug`: a header path takes BF and passes stopped; Close
  cancels; the worker's closing step sets closed without BF; the header
  path begins a batch.
- `TargetAwaitCancelBug`: a batch is running; the waiter takes BF and
  finds it not idle and its context live; the context is cancelled and
  the callback broadcasts without BF (nobody parked yet); the waiter
  parks.
- `TargetAwaitEndBug` (40-41 states): BatchDone adds block 1 and
  schedules a continuation for header 2; a fork header's resync makes the
  recovery clear the queue (no batch on, so no teardown and no
  broadcast); the waiter finds the batch not idle (continuing) and parks;
  the continuation clears `continuing` and finds nothing to begin. The
  batch is idle, nothing broadcasts, and the waiter stays parked; the
  last state is also quiescent (a deadlock).

### Design gaps the model exposed

1. **AwaitBatchEnd must also be woken where `continuing` clears without
   a batch** (`TargetAwaitEndBug`). Sections 24-25 say the cond is woken
   "where a batch ends and on Run's exit". `Idle()` is "idle phase and no
   continuation pending", so it also turns true when a continuation
   clears and begins nothing (empty queue, closed, failed dispatch).
   Today's code signals capacity there (`continueBlockfetchLocked`,
   `chainsync.go:7824`, `7865`, `7870`), so the design as written drops a
   wakeup the code has. Rule for P4d: broadcast wherever `Idle()` can turn
   true, i.e. in the shell after any core transition that clears the
   batch, `continuing` or a reservation; `Await = "idle"` passes.
2. The push hand-off's two gaps (what ends the handed-off state on a
   discard; F-C8 kept by the hand-off) went with it. Their pull
   counterparts are under "Fork hand-off as a pull".

### Invariants, runtime checks and Go tests

| Invariant (spec) | Runtime check | Go test |
| --- | --- | --- |
| `NoBeginAfterClosed` (Net) | `stopped(ctx)` first in every hold, returning `ErrClosed`; `check.Pre(!st.closed)` in the core's `Begin`; `check.Held(&q.mu)` in the closing step that sets `closed` | `TestNextClosedRefusesFetch` (Fetch after the closing `Next` gets `ErrClosed`, no request made); `TestNextClosingWaitsForHold` (a hook inside the begin hold: the closing step blocks until it ends) |
| `NoLostWakeup` (Net) | core transitions that can make `Idle()` true say so and the shell broadcasts: `check.Post(st.Idle() == wasIdle \|\| woke)` before the shell's unlock; `check.Held(&q.mu)` in the AfterFunc callback before `Broadcast` | `TestAwaitBatchEndWakesOnContinuationIdle` (pins `TargetAwaitEndBug`'s trace: continuation clears with an empty queue, the waiter returns); `TestAwaitBatchEndCancelBetweenCheckAndWait` (a hook after the predicate check cancels the context: the call returns `ctx.Err()`); `TestAwaitBatchEndClosed` (a parked waiter gets `ErrClosed`) |
| `AwaitReturns` (Net, liveness) | model-only (fairness); the tests above bound each call with a deadline | as above |

## Fork hand-off as a pull (M-FORKPULL)

Models design step M5 as accepted (DESIGN-intake.md 29, 34, 47.4 and 48;
DESIGN-fetch-queue.md 29.4, 30 and 31), and the AwaitBatchEnd wake-site
fix of DESIGN-fetch-queue.md section 30. It replaces the push inbox of
M-FETCH-API item 1. New behaviour is behind `Fork` (Intake) and two new
values of `CloseStep` (Net); every earlier config sets `Fork = "none"` or
keeps its `CloseStep`, and keeps its exact counts.

### What the model adds

1. **The candidate is a fetch variable** (Intake, `Fork = "pull"`):
   `cand.ph` is none, requested or fetched, with `fc` its connection.
   `FkFetch` is `FetchCandidate`: accepted only in none. `FkDone` is the
   range's terminal event: complete, the phase is fetched; incomplete,
   failed or timed out, straight back to none. `TkTake(p)` is
   `TakeCandidate` in the Switcher loop `p`: it copies the candidate,
   sets the phase to none (as `fork_candidate.go:226` frees
   `ls.fetch.Fork` today) and goes for CS, where `FkBody(p)` is
   `Pipeline.SwitchFork`. A reset (`CsRollback`'s loop break, `CsInv`,
   `RsBody`, `ApBody`, `NhDiscard`, `NhRelease`, the switch's own reset)
   or `CcBody` for the candidate's connection discards a candidate in
   fetch; a taken one is not in fetch and is not touched.
2. **No early generation reads** (decision R3). Today's two unlocked
   reads before CS (`fork_candidate.go:260`, `279`) are gone. The ledger's
   moves are tracked per candidate as `"ok"`, `"gen"` (the snapshot
   generation moved with the tip point unchanged: an epoch transition, or
   a rollback re-applied to the same point; `GenMove`, once) or `"tip"`
   (the tip moved: an applied peer rollback, `FgBody`, a switch). At
   `FkBody` the tip check under CS and the guard under RB drop a `"tip"`
   candidate; only the guard's generation re-check drops a `"gen"` one.
   `Fork = "guardnogen"` removes that re-check.
3. **One Switcher.** `Takers` is `{fk}`; `Fork = "twotakers"` adds `fk2`.
4. **The take's wait and its close** (Net, `CloseStep = "take"`): the
   Switcher loop `tk` calls `TakeCandidate` (`TkCall`, BF), parks on
   `candidateFetched` (`TkWait`, ticket and unlock in one step), is
   woken (`TkWake`) and re-checks under BF (`TkRecheck`). Net has no
   candidate, so the take only returns `ErrClosed`. The closing step
   (`FwExit`) broadcasts `candidateFetched` with `batchEnded`; Close's
   group joins `tk` after the fetch worker. `"takenowake"` drops that
   broadcast. A parked take with no candidate is a rest state.
5. **AwaitBatchEnd broadcast wherever `Idle()` turns true**:
   `TargetAwaitEndFixed` is `TargetAwaitEndBug`'s environment with
   `Await = "idle"`.

Drift from the design and the code, each deliberate:

| Code or design | Model | Why |
| --- | --- | --- |
| tip check under CS, guard under RB, install: three steps | one CS step `FkBody(p)`; `GenMove` needs no CS, so it can land while the Switcher holds CS | the window between the CS check and the RB guard is where only the guard can see a move, and `GenMove` reaches it |
| the Switcher validates the candidate with no lock held | not modelled | it reads nothing this model tracks |
| the candidate timer | folded into `FkDone`'s none branch, requested phase only | the timer is stopped at the terminal event (`fork_candidate.go:223-225`), so a fetched candidate has no timeout |
| the Switcher's context is the ledger's, and `TakeCandidate` registers `context.AfterFunc` | Net's `tk` stops only on `ErrClosed` | see design gap 3 |
| `cs`'s scratch starts as `"none"` | starts as an empty event record | liveness checking compares the scratch across steps and TLC cannot compare a string with a record; a bijection, so every count is unchanged |

### Results

TLC 2.19, `-workers 6`, through `heavy-run`.

| Config | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `LedgerStateIntakeTargetPull.cfg` | passes | 3,562,461 | 29 | 23s |
| `LedgerStateIntakeTargetPullFixed.cfg` | passes | 212,244 | 27 | 02s |
| `LedgerStateIntakeLiveTargetPull.cfg` | passes `FetchedEventuallyTaken` | 3,030,269 | 28 | 01min 46s |
| `LedgerStateIntakeTargetCandidateOverwriteBug.cfg` | **fails** `CandidateNotLost` | 74 | 8 | 00s |
| `LedgerStateIntakeTargetTwoTakersBug.cfg` | **fails** `OneSwitchAtATime` | 121 | 8 | 00s |
| `LedgerStateIntakeTargetGuardNoGenBug.cfg` | **fails** `NoStaleSwitch` | 282 | 12 | 00s |
| `LedgerStateIntakeTargetPullHoldBug.cfg` | **fails** `HoldDrains` | 325 | 10 | 00s |
| `LedgerStateIntakeTargetPullClosedActionBug.cfg` | **fails** `NoActionAfterClose` | 20,227 | 10 | 00s |
| `LedgerStateNetTargetTake.cfg` | passes | 1,442,519 | 77 | 18s |
| `LedgerStateNetTargetTakeAfterCloseBug.cfg` | **fails** `CloseWakesTake` | 377 | 9 | 00s |
| `LedgerStateNetTargetAwaitEndFixed.cfg` | passes | 246,226 | 70 | 04s |

`IntakeTargetPullFixed` first had one chain-sync event; it was stopped
past 11M distinct states, still growing, and runs without one. Every
earlier config was re-run on this spec: every verdict and every passing
count is unchanged (counts at a violation vary with worker timing).

Traces (each read):

- `IntakeTargetCandidateOverwriteBug`: candidate 1 requested on p1 and
  fetched; the generation moves; `FetchCandidate` is accepted again and
  the fetched candidate is replaced by a requested one.
- `IntakeTargetTwoTakersBug`: candidate 1 fetched and taken by `fk`; the
  phase is none, so candidate 2 is requested, fetched and taken by `fk2`
  while `fk` waits for CS.
- `IntakeTargetGuardNoGenBug`: candidate fetched and taken; `fk` takes CS;
  the generation moves with the tip unchanged (the apply loop, no CS);
  the guard checks only the tip and the switch starts a batch on p1.
- `IntakeTargetPullHoldBug`: the hold's flag is raised; a candidate is
  requested, fetched and taken; the hold's discard runs (it moves neither
  tip nor generation); the switch passes the guard and starts a batch
  while network ingest is held (F-C7).
- `IntakeTargetPullClosedActionBug`: a candidate is taken while its
  connection is live; the connection closes and S3 runs; the switch acts
  for the closed connection (F-C8).
- `NetTargetTakeAfterCloseBug`: the Switcher takes BF and finds nothing
  fetched; Close cancels; the fetch worker reaches its closing step; the
  Switcher parks; the closing step sets closed and does not broadcast.
  The Switcher stays parked and Close stops at its join of it.

### Design gaps

1. **The guard does not reject a taken candidate after an intake-only
   reset.** DESIGN-intake.md 29.1 says a candidate already taken "is
   caught by the generation check and the guard", and DESIGN-fetch-queue.md
   31 asks M5 to show the guard rejects it after a reset. That holds only
   for resets that move the ledger (an applied rollback, the forged
   sibling, a switch). The hold's discard, the Mithril-boundary rejection,
   an admission invalidation, the rollback-loop break and recovery's
   reset move neither tip nor generation (the generation is the ledger
   snapshot's, `headerCryptoVerificationGenerationCurrent`), so the switch
   goes ahead. After the hold's discard that is F-C7
   (`IntakeTargetPullHoldBug`); after the others the switch applies a
   candidate the ledger still matches, as today. The pull does free
   nothing extra on such a reset: the phase was already none at the take.
2. **`CloseJoins` cannot fail on a missed close wake.** Close waits for
   its group, so a Switcher that is never woken is a hang at that join
   (a deadlock at quiescence), not a joined-too-early state. The named
   property is `CloseWakesTake`, the safety form `NoLostWakeup` already
   uses.
3. **The closing broadcast is needed only if the Switcher's context
   outlives Close's cancellation.** If `Switcher.Next` gets the ledger's
   run context, `TakeCandidate`'s `context.AfterFunc` callback already
   wakes a parked take when Close cancels, before the fetch worker's
   closing step. Keep the broadcast (29.7 has it): it is what makes the
   take return `ErrClosed` rather than `ctx.Err()`, and it covers a
   caller that passes a context Close does not cancel.
4. **Fetched candidates have no timeout.** DESIGN-fetch-queue.md 29.4's
   table lists the candidate timeout among the ways to none; the timer is
   stopped at the terminal event, so it applies to a requested candidate
   only. A fetched candidate waits for the Switcher, a reset or its
   connection's close. `FetchedEventuallyTaken` holds because the one
   Switcher always comes back for it.
5. **Dropping the early generation reads leans on the guard's generation
   re-check, and on nothing else.** With them gone and the guard intact,
   `NoStaleSwitch` holds (`IntakeTargetPull`, `IntakeTargetPullFixed`); a
   stale candidate costs one validation. Without the re-check a
   generation-only move is switched to (`IntakeTargetGuardNoGenBug`).
6. **`AwaitBatchEnd`'s wake sites** (DESIGN-fetch-queue.md 30):
   `TargetAwaitEndFixed` passes and `TargetAwaitEndBug` still fails.

### Removed

`Inbox` and its values; the `ib` record (slot, handed-off phase, cancel,
fetch-closed); `FkDone`'s submit phase, `FkSubmit`, `FkRecv`,
`FkCancel`, `FqExit`, `FkExit`; `SubmitIntoEmpty`, `NoSubmitAfterClosed`
and their two history flags; `LedgerStateIntakeTargetInbox`,
`...InboxFixed`, `...InboxSubmitBug`, `...InboxExitBug`,
`...InboxClosedActionBug`. Coverage moved to: `IntakeTargetPull`,
`IntakeTargetPullFixed`, `IntakeTargetCandidateOverwriteBug`,
`NetTargetTakeAfterCloseBug` (the closed queue against the Switcher, in
place of the submit after close), `IntakeTargetPullClosedActionBug`.

### Invariants, runtime checks and Go tests

| Invariant (spec) | Runtime check | Go test |
| --- | --- | --- |
| `CandidateNotLost` (Intake, action property) | `candidate.fetched()`: `check.Pre(c.phase == requested)`; `FetchCandidate`: `check.Pre(c.phase == none)` on the accepting path, after the refusal; `TakeCandidate`: `check.Post(c.phase == none)` | `TestFetchCandidateRefusedWhileOneWaits` (mirrors `IntakeTargetCandidateOverwriteBug` as an assertion) |
| `OneSwitchAtATime` (Intake) | a `switching` flag in `Switcher.Next`: `check.Pre(!s.switching)` (a second concurrent `Next` is a caller bug) | `TestSecondNextIsRefused` |
| `NoStaleSwitch` (Intake) | none: a stale candidate is legal and the guard returns the stale error; the guard's generation re-check stays in the rollback's guard under RB | `TestSwitchForkRejectsGenerationMovedAfterTake` (pins `IntakeTargetGuardNoGenBug`: take, move the generation with the tip unchanged, nothing is switched) |
| `CloseWakesTake` (Net) | `check.Held(&q.mu)` in the closing step before `candidateFetched.Broadcast()` | `TestTakeCandidateReturnsOnClose` (a parked take, a context Close does not cancel: `ErrClosed`) |
| `FetchedEventuallyTaken` (Intake, liveness) | model-only (fairness) | |
| `HoldDrains`, `NoActionAfterClose` under the pull (F-C7, F-C8 kept) | none while kept | `TestSwitchForkAfterHoldDiscardKept`, `TestSwitchForkAfterConnCloseKept` (pin `IntakeTargetPullHoldBug`, `IntakeTargetPullClosedActionBug`) |
| `NoLostWakeup` (Net), idle wake sites | as M-FETCH-API | `TestAwaitBatchEndWakesOnContinuationIdle` (pins `TargetAwaitEndBug`; passes as `TargetAwaitEndFixed`) |

## Fork concurrency and the capacity waits (M-FORKCONC)

Two questions before the fetch rework goes on, under the rule "stay as
close as possible to today's behaviour": what the fork-candidate take
window changes against base, and whether the two capacity waits keep
their wakeups when the capacity channel is replaced by `AwaitBatchEnd`.
Base is `9c3aae104`; the refactor head is `fc9852c09`. Every new
behaviour is behind a new module or a new value of `Await`, so every
earlier config keeps its counts and verdicts.

### Q1: fork candidates, base against the take window

`LedgerStateForkCandidates.tla` models the fork candidate's life alone: the
request rules, the range's terminal event, the hand-off to a validation
goroutine, the switch under the intake lock with its stale guard, and the
environment steps that touch a candidate (a tip move, a generation move,
a reset, the hold, a connection close). Intake has one fork worker, once,
and cannot show two validations at once, which is the question.

| Code | Model |
| --- | --- |
| `startForkCandidateValidation` (`fork_candidate.go:112-205`): same tip no-op, same-connection extension sets the tail, otherwise discard the in-flight candidate and start the new one | `Req(x, t)` on `rq`; tips `a`, `a2` (extends `a`), `b` |
| `handleForkCandidateBlockfetchEventLocked` (225-270): clear `ls.forkCandidate` and spawn the worker in one BF hold | `Done` (base: straight into `wk`) |
| the take design: park, then `TakeCandidate` frees the slot and the loop hands the candidate to a goroutine | `Done` into `fe`, then `Take` (`fe` to `wk`) |
| `finishForkCandidate` (289-385): validate, CS, tip check, guard (tip and generation), install, drain or resync | `Switch(c)`, one step |
| `resetChainsyncResyncState` (`chainsync.go:4192`), the close handler (1558-1561): discard the in-flight candidate only | `Reset`, `HoldDiscard`, `Close(x)` clear `rq`; `fe` too only with `FetchedDiscard` |
| refactor head: `Waiting()` refuses (`fork_candidate.go:101`); the header site turns the error into a resync (`chainsync.go:6908-6915`, as base does for any start error) | `Window = "refuse"`: `rs` gets a `refused` entry |

Constants: `Mode` (`"base"`, `"take"`), `Window` (`"inflight"` option (i),
`"slots"` option (ii), `"refuse"` the refactor head, `"none"` the committed
pull), `Validators` (`"many"`: a goroutine per taken candidate; `"one"`: one
Switcher), `FetchedDiscard`, `Guard`, the two fixes, `MaxReq = 3`, two
connections, every environment step once.

**Why two concurrent validations are enough.** Validations share nothing
but the intake lock and the ledger's tip and generation, which every
switch moves. Any interaction is between one switch and the candidates
pending at that moment: the switch makes each of them stale. Two pending
candidates already give both orders of that race (`BaseOvertakeBug`); a
third adds only more orders of the same pairwise race. The configs allow
three requests in all, so up to three are pending at once.

**Refinement, checked.** `LedgerStateForkCandidatesRefinement.tla` instantiates
the module in base mode with `rq <- rq`, `wk <- wk \cup Range(fe)`,
`fe <- <<>>` (a fetched, untaken candidate is a base goroutine spawned
and not yet at CS) and the flags base never sets hidden.
`BaseRefined == Base!Spec`. Every take step is then a base step on the
mapped state or a stutter: the take is a stutter; `Done` is base's
spawn; `Switch` is the same switch of the same candidate; a request
must follow base's rule, a reset or close must leave what base leaves,
and the resyncs must be base's.

**The converse, argued.** Every base behaviour is a take behaviour in
which each `Done` is followed at once by `Take`: with `Validators =
"many"` the take is enabled whenever a candidate waits, and it lands in
the base state. TLC cannot check this direction as a stuttering
refinement (one base step is two take steps), so it rests on that
construction. With both directions, option (ii) with the window hidden
has exactly base's behaviours: the same candidates switched, in the same
orders, with the same resyncs.

What each option keeps and changes against base (results below):

| Option | Against base | Trace (shortest) |
| --- | --- | --- |
| (ii) `slots`, many, untaken kept across resets and closes | **refines base** (`TakeSlots`); converse by construction | |
| (ii) with one Switcher | refines base, but removes overtaking and concurrent validation (`TakeSlotsOne` holds `NoOvertake`, `OneSwitchAtATime`; base fails both) | `BaseOvertakeBug`: candidate 1 (`a`, c1) spawned; a request for the same tip starts candidate 2 (`ls.forkCandidate` is nil); 2 is fetched and switches first; 1 is then stale |
| (ii) with `FetchedDiscard` | diverges (`TakeSlotsDiscardBug`) | `a` fetched, a reset drops it; base validates and switches it |
| (i) `inflight` | diverges (`TakeInflightBug`); a request discards a fetched candidate (`TakeInflightLostBug` fails `NotLostToRequest`) | `a` (c1) fetched; a request for `b` on c1 discards it and starts `b`; base would validate `a` beside `b`, either may switch. A request for `a2` on c1 sets the tail on the fetched `a` where base fetches `a2` in full; a same-tip request is a no-op where base fetches a duplicate |
| refactor head: `refuse`, one Switcher, untaken dropped on reset and close | diverges (`TakeRefuseBug`; the refusal alone, `TakeRefuseManyBug`) | `a` (c1) fetched; a request on c1 is refused and resynced; base accepts it |
| committed pull: `none`, one Switcher, dropped on reset and close | diverges (`PullBug`) | `a` (c1) requested; a second request is refused and resynced; base would no-op, set the tail, or replace. It also removes replacement (`NoReplace`), tails (`NoTail`), overtaking and concurrent validation: `Pull` holds all four, base fails each (`BaseReplaceBug`, `BaseTailBug`, `BaseOvertakeBug`, `BaseConcurrentBug`); and it adds refusal resyncs (`PullRefusalBug`) |

Safety under option (ii): `NoStaleSwitch` holds (`TakeSlots`), with teeth
(`TakeSlotsGuardNoGenBug`). `CandidateNotLost`, restated for base's shape:
a candidate whose bodies all arrived is validated, and leaves only by its
switch or the stale guard; no request (`NotLostToRequest`) and no reset or
close (`NotLostToReset`) drops it, as none reaches a spawned goroutine in
base. Both hold in `Base` and `TakeSlots`. `ParkIntoEmpty` (the one-slot
`check.Pre` in `Park`) holds in every one-slot window; option (ii) parks
into a FIFO. F-C7 and F-C8 are still shown in base and under (ii)
(`BaseHoldBug`, `BaseClosedActionBug`, `TakeSlotsHoldBug`,
`TakeSlotsClosedActionBug`); the switch's two re-checks fix both, and the
fixed option (ii) still refines the fixed base (`TakeSlotsFixed`).

**Recommendation: option (ii) with a goroutine per taken candidate and
the untaken candidate left alone by resets and closes.** It is the only
option that refines base, and the converse holds by construction. In the
refactor that is: `Candidates.fetched` a FIFO instead of one pointer;
`requestForkCandidateLocked` without the `Waiting()` refusal (the base
rules apply to `Requested` only); the reset and close paths discard
`Requested` only (drop `DropFetched` from `chainsync.go:1525` and from the
reset's `discardFetchedForkCandidateLocked`); `Queue.Close` still drops
the untaken ones (base does not spawn after `closed`); the fork loop
takes and starts each validation on its errgroup. Dropping an untaken
candidate on a reset or a close is a narrowing that also closes F-C7 and
F-C8 inside the window only; it is a behaviour change and fails
`BaseRefined`.

Drift: the Intake model's `FkBody` discards a candidate requested since
the take; the base switch does not (`rollbackChainAndStateDeferredIf` and
`installForkCandidate` never call `discardForkCandidateLocked`), so here
the switch leaves `rq`, which the tip check then drops as stale. Validation
failure, the candidate timer and `RequestRange` errors are folded into
`Done`'s failed branch, the same in every mode.

### Q2: the two capacity waits

Net models both waits as a caller loop on the waiter `wt`, with
`Await = "<caller>-<wait>"` (`IdleWake` on):

- `cap`, `AwaitChainsyncHeaderCapacity` (refactor `chainsync.go:1762`):
  one fetch hold reads `started` (`~BatchIdle`) and captures the
  channel; not started returns; then the wait.
- `hz`, `awaitForecastHorizon` (5340): one fetch hold captures the
  channel; it does not read the batch state, so it also waits while the
  batch is idle.
- The wait: `chan` (today: park until the captured channel is closed, or
  ctx ends), `call` (`AwaitBatchEnd(ctx)`: the batch running at the call),
  `gen` (`AwaitBatchEnd(ctx, seen)`, `seen` the end count read in the
  caller's own hold), `nocheck` (mutation: park for the next broadcast
  without a check). After a wake the caller loops and checks again.
- Every broadcast also counts one batch end, `sig.eg`: `Capacity.Signal`
  is called at exactly the wake sites (`IdleWake`), so "the captured
  channel is closed" is "`sig.eg` moved since the capture".
- The other wake source (the header count dropping; a snapshot being
  published) is not modelled. That is the worst case for the batch-end
  wake, which must then release the waiter by itself; with it silent,
  `firstOf(ctx, waitA, waitB)` returns when the batch-end wait does (the
  loser is cancelled and joined; its cancellation callback only
  broadcasts). A `-nc` value never cancels the caller's context, so a
  caller parked at quiescence is a TLC deadlock rather than something the
  cancellation releases; `hz` parked is a rest state (it also waits for
  publication).

Properties: `CallerWakes` (the caller is woken as today's channel wakes
it: parked in the cond wait with BF free and no broadcast pending, no
batch has ended since its capture, the queue is not closed, and its
context is not cancelled with the callback run); `NoSpin` (the batch-end
wait never returns at once with no end since the capture); the deadlock
check; `AwaitReturns` (liveness).

Findings:

- **No lost wakeup, no stuck waiter with `AwaitBatchEnd(ctx)` in the
  capacity wait** (`TargetAwaitCapCall`, `TargetAwaitCapCallNoCancel`
  pass the deadlock check and `NoLostWakeup`; `LiveTargetAwaitCapCall`
  passes `AwaitReturns`).
- **It delays a wake** (`TargetAwaitCapCallDelayBug` fails
  `CallerWakes`): the caller captures with a batch running; the batch
  ends into a pending continuation (`continuing`, so not idle) before
  the call; `AwaitBatchEnd(ctx)` sees a batch still not idle and parks.
  Today the closed channel sends the loop round at once, and the loop
  admits if `HeaderCount() < pauseAt`; the proposal's other wait fires
  only at `resumeAt + 1 = pauseAt - BlockfetchBatchSize + 1`, so
  admission waits for the next batch end instead. Bounded (the next end
  always broadcasts), but a change.
- **The horizon wait spins** (`TargetAwaitHzCallBug` fails `NoSpin`):
  with the batch idle, `AwaitBatchEnd(ctx)` returns at once, `firstOf`
  returns, the loop runs its checks and calls again, until a snapshot is
  published. Today it parks on the two channels.
- **A real lost wakeup** (`TargetAwaitCapNoCheckBug` fails
  `CallerWakes`; `TargetAwaitCapNoCheckStuckBug` deadlocks): a wait that
  parks for the next broadcast without checking misses the end between
  the caller's capture and the call. The deadlock state: every goroutine
  at rest, the batch idle, `wt` parked in the cond wait.
- **`AwaitBatchEnd(ctx, seen)` with an end count is today's channel**
  (`TargetAwaitCapGen`, `TargetAwaitCapGenNoCancel`,
  `TargetAwaitCapGenClose`, `TargetAwaitHzGen` pass `CallerWakes`, `NoSpin`
  and the deadlock check, as `TargetAwaitCapChan`, `TargetAwaitHzChan`
  do).

**Recommended shape**: the queue keeps `ends uint64`, incremented with
every `batchEnded` broadcast (every site that calls `Capacity.Signal`
today: wherever `Idle()` can turn true, teardown, the closing step). The
caller reads it in the same fetch hold as its own check (for the capacity
wait, one call returning `started` and `seen`; for the horizon wait,
`seen` alone), and calls `AwaitBatchEnd(ctx, seen) error`, which returns
once `ends != seen`, on `ErrClosed`, or on ctx's error. A begin generation
is the wrong counter: "the batch seen at `gen` has ended" is true at once
while idle, which is the horizon spin.

### Results

TLC 2.19, `-workers 8`, through `heavy-run`, on a scratch copy of the spec
directory. Bug traces were read from single-worker reruns (shortest).

| Config | Result | Distinct states | Depth | Time |
| --- | --- | --- | --- | --- |
| `LedgerStateForkCandidatesBaseClosedActionBug.cfg` | **fails** `NoActionAfterClose` | 1,701 | 6 | 00s |
| `LedgerStateForkCandidatesBaseConcurrentBug.cfg` | **fails** `OneSwitchAtATime` | 870 | 6 | 00s |
| `LedgerStateForkCandidatesBaseFixed.cfg` | passes | 1,350,132 | 19 | 02s |
| `LedgerStateForkCandidatesBaseGuardNoGenBug.cfg` | **fails** `NoStaleSwitch` | 1,356 | 6 | 00s |
| `LedgerStateForkCandidatesBaseHoldBug.cfg` | **fails** `HoldDrains` | 5,767 | 7 | 00s |
| `LedgerStateForkCandidatesBaseOvertakeBug.cfg` | **fails** `NoOvertake` | 3,329 | 7 | 00s |
| `LedgerStateForkCandidatesBase.cfg` | passes | 1,900,808 | 19 | 03s |
| `LedgerStateForkCandidatesBaseReplaceBug.cfg` | **fails** `NoReplace` | 42 | 3 | 00s |
| `LedgerStateForkCandidatesBaseTailBug.cfg` | **fails** `NoTail` | 158 | 5 | 00s |
| `LedgerStateForkCandidatesPullBug.cfg` | **fails** `BaseRefined` | 30 | 3 | 00s |
| `LedgerStateForkCandidatesPull.cfg` | passes | 965,184 | 21 | 01s |
| `LedgerStateForkCandidatesPullRefusalBug.cfg` | **fails** `NoRefusal` | 40 | 3 | 00s |
| `LedgerStateForkCandidatesTakeInflightBug.cfg` | **fails** `BaseRefined` | 224 | 5 | 00s |
| `LedgerStateForkCandidatesTakeInflightLostBug.cfg` | **fails** `NotLostToRequest` | 371 | 5 | 00s |
| `LedgerStateForkCandidatesTakeInflight.cfg` | passes | 3,191,516 | 22 | 05s |
| `LedgerStateForkCandidatesTakeRefuseBug.cfg` | **fails** `BaseRefined` | 234 | 5 | 00s |
| `LedgerStateForkCandidatesTakeRefuseManyBug.cfg` | **fails** `BaseRefined` | 230 | 6 | 00s |
| `LedgerStateForkCandidatesTakeRefuse.cfg` | passes | 2,935,284 | 24 | 04s |
| `LedgerStateForkCandidatesTakeSlotsClosedActionBug.cfg` | **fails** `NoActionAfterClose` | 5,040 | 7 | 00s |
| `LedgerStateForkCandidatesTakeSlotsDiscardBug.cfg` | **fails** `BaseRefined` | 261 | 6 | 00s |
| `LedgerStateForkCandidatesTakeSlotsFixed.cfg` | passes | 3,267,836 | 22 | 21s |
| `LedgerStateForkCandidatesTakeSlotsGuardNoGenBug.cfg` | **fails** `NoStaleSwitch` | 5,109 | 7 | 00s |
| `LedgerStateForkCandidatesTakeSlotsHoldBug.cfg` | **fails** `HoldDrains` | 15,551 | 8 | 00s |
| `LedgerStateForkCandidatesTakeSlotsOne.cfg` | passes | 2,276,744 | 22 | 10s |
| `LedgerStateForkCandidatesTakeSlotsOvertakeBug.cfg` | **fails** `NoOvertake` | 44,123 | 9 | 00s |
| `LedgerStateForkCandidatesTakeSlots.cfg` | passes | 4,177,592 | 22 | 24s |
| `LedgerStateNetLiveTargetAwaitCapCall.cfg` | passes | 576,358 | 74 | 33s |
| `LedgerStateNetTargetAwaitCapCallDelayBug.cfg` | **fails** `CallerWakes` | 4,346 | 22 | 00s |
| `LedgerStateNetTargetAwaitCapCallNoCancel.cfg` | passes | 288,184 | 74 | 03s |
| `LedgerStateNetTargetAwaitCapCall.cfg` | passes | 881,398 | 76 | 07s |
| `LedgerStateNetTargetAwaitCapChanNoCancel.cfg` | passes | 221,938 | 71 | 03s |
| `LedgerStateNetTargetAwaitCapChan.cfg` | passes | 693,313 | 73 | 08s |
| `LedgerStateNetTargetAwaitCapGenClose.cfg` | passes | 17,265,480 | 82 | 02min 29s |
| `LedgerStateNetTargetAwaitCapGenNoCancel.cfg` | passes | 272,357 | 71 | 04s |
| `LedgerStateNetTargetAwaitCapGen.cfg` | passes | 831,828 | 73 | 10s |
| `LedgerStateNetTargetAwaitCapNoCheckBug.cfg` | **fails** `CallerWakes` | 1,659 | 19 | 00s |
| `LedgerStateNetTargetAwaitCapNoCheckStuckBug.cfg` | **fails**: deadlock | 36,902 | 36 | 01s |
| `LedgerStateNetTargetAwaitHzCallBug.cfg` | **fails** `NoSpin` | 46 | 8 | 00s |
| `LedgerStateNetTargetAwaitHzChan.cfg` | passes | 842,384 | 73 | 10s |
| `LedgerStateNetTargetAwaitHzGen.cfg` | passes | 1,223,806 | 73 | 09s |

Every earlier config except `Current3` and `Target3` was re-run on this
spec (77, including the `3Switch` and `3Empty` configs): every verdict and
every passing count is unchanged, and each Bug config fails its named
property or deadlock as before. `NetTargetRollback` (34.4M) and
`NetTargetSwitch` (46.1M) were stopped past 20M distinct states with no
violation (the run's cap); the edit to Net adds two constant fields
(`sig.eg`, `hist.spin`) and gates every new step behind `AwCaller`, which
neither config sets.

### Invariants, runtime checks and Go tests

| Invariant (spec) | Runtime check | Go test |
| --- | --- | --- |
| `BaseRefined` (ForkCandidates) | model-only | `TestForkCandidatesValidateConcurrently` (two candidates fetched and taken before either switches; the first to switch wins, the other is dropped as stale) |
| `NotLostToRequest` (ForkCandidates) | `requestForkCandidateLocked`: `check.Post(len(fetched) == before)` (a request touches `Requested` only) | `TestFetchCandidateWhileOneWaitsStartsNew` (mirrors `TakeInflightLostBug` and `TakeRefuseManyBug`: a fetched candidate waits, a new request is accepted, both are validated) |
| `NotLostToReset` (ForkCandidates) | the reset and close paths: `check.Post(len(fetched) == before)` | `TestResetKeepsFetchedCandidate` (mirrors `TakeSlotsDiscardBug`) |
| `NoOvertake`, `OneSwitchAtATime`, `NoReplace`, `NoTail`, `NoRefusal` (ForkCandidates) | none: witnesses that base has these behaviours; the code keeps overtaking, concurrent validation and tails | `TestForkCandidatesOvertake` (`TakeSlotsOvertakeBug`), `TestConcurrentSwitchesBothValidate` (`TakeSlotsConcurrentBug`) |
| `CallerWakes` (Net) | `AwaitBatchEnd(ctx, seen)`: `check.Held(&q.mu)` where `ends` is incremented, before `Broadcast` | `TestAwaitBatchEndSeenAfterInterveningBatch` (mirrors `TargetAwaitCapCallDelayBug`: read `seen`, end a batch and begin another, the call returns at once) |
| `NoSpin` (Net) | none | `TestAwaitBatchEndSeenWaitsWhileIdle` (mirrors `TargetAwaitHzCallBug`: idle batch, current `seen`: blocks until a batch end or ctx) |

## Watchdog goroutine (M-DOG)

Models the block-fetch watchdog as one goroutine owned by `fetch.Queue`
instead of a `time.AfterFunc` callback run through `Workers.Run`
(refactor head 098e92ccc, `chainsync.go` 10183-10196,
`internal/fetch/internal/watchdog`). `Queue.Close` keeps its duties
(closed flag, wake a parked `TakeCandidate`, drop untaken candidates) and
also cancels the goroutine and joins it outside the fetch lock. New
behaviour is behind new values of `CloseStep` (Net); every earlier config
keeps its value and its exact counts.

### What the model adds

1. **The watchdog goroutine `dg`** (`CloseStep` in `DogVals`, each one
   `"take"` plus `dg`). `DgLoop` is its wait: the armed deadline passes
   (the generation it read is current, so it goes on to the handler at
   `"w0"`) or its context is cancelled and it exits; both may be ready
   at once and either is taken. `WdRun("dg")` is the handler in one BF
   hold with the generation check (`t.fresh`). `FireWd` is off in these
   modes: nothing else fires.
2. **A primary `RequestRange` that blocks** (`"dogblock"`, and the
   mutations below that need it). `DBegin` may (once) leave the request
   blocked outside BF (`f.blk`, the dispatcher at `"rq"`) with the
   watchdog already armed, as `armBlockfetchTimeoutLocked` does before the
   request leaves the lock. The handler finds `Batch.Primary.Gen() != 0`
   and does what `handleBlockfetchTimeoutLocked` (10336-10380) does:
   strike, request a recycle of the connection (`f.rcy`) and return,
   without re-arming (an event bus is configured). `Recycle` is the
   connection manager closing the connection: the request is released and
   `RequestRange` returns its error. `RqFail` is the caller retrying on
   another connection, or returning if the queue is closed. A blocked
   primary may fire regardless of `MaxTimeouts` (`FireOK`): a real timer
   always fires, and the bound must not be what starves a blocked call.
3. **The retry is handed to the fetch worker.** Today's unblocked branch
   tears down and retries the range with `startQueuedBlockfetchOnLocked`,
   which releases the lock and calls `RequestRange` on the handler's
   goroutine. One long-lived goroutine cannot do that: if the retry
   blocks, nothing is left to time it out (`TargetDogInlineBug`). In
   `"dog"` the handler tears down and schedules a continuation (the
   continuation flag and signal), which the fetch worker dispatches. Once
   the queue is closed the handler does no teardown or retry, but a
   blocked primary's recycle still runs: it starts nothing, and it is
   what lets a blocked header path or continuation return.
4. **Close cancels and joins `dg`** (`CloseTgt` `"t4d"`, `"t4j"`), after
   the subscribers have stopped and the fetch worker and Switcher have
   been joined, outside BF, then the apply loop; the DB closes after
   Close returns (not modelled). `NoTimerAfterClose` now also records a
   deadline seen or a handler run by `dg` after Close returns.

Mutations: `"doglocked"` takes BF at the cancel and holds it across the
join; `"dognojoin"` cancels without joining; `"doginline"` keeps today's
inline retry; `"dogearly"` cancels `dg` together with the ledger's own
cancellation, before the subscribers drain (where `Queue.Close` is called
today, `state.go` 3392, after `Dog.Stop` at 3387). `"loopblock"` is the
contrast for the pull-loop design (DESIGN-fetch-queue.md 28.5, "Next
selects on the watchdog timer"): `"take"` with blocking, the watchdog
handled by the fetch worker itself.

Drift, each deliberate:

| Code | Model | Why |
| --- | --- | --- |
| the retry excludes the timed-out and shadow connections and falls back once (10441-10560) | the continuation picks any peer; `RqFail` any other peer | which peer is this model's subject only as "another one"; `blockfetch-client` owns selection |
| recycle is an event published after the unlock, acted on by the connection manager | `f.rcy`, then the environment step `Recycle` | publication order is `NoPublishUnderLock`'s subject; the recycle itself is outside the ledger |
| a failed `RequestRange` goes through the caller's failure path (resync, fallback) | `RqFail` retries on another peer or returns | one blocking call per behaviour; the failure paths are not this model's subject |
| `Dog.Stop` under the fetch lock at Close (3387) | `CloseStopsTimer` at `"t4s"`, after the joins | kept as it was; `"dogearly"` shows what the earlier position costs once a goroutine, not a callback, does the recycle |

### Results

TLC 2.19 through `heavy-run`, on a scratch copy of the spec directory;
Bug configs with `-workers 1` (shortest traces, each read).

| Config | Result | Distinct states | Depth | Time | Workers |
| --- | --- | --- | --- | --- | --- |
| `LedgerStateNetTargetDog.cfg` | passes | 13,300,504 | 88 | 04min 01s | 4 |
| `LedgerStateNetTargetDogBlock.cfg` | passes | 5,795,412 | 82 | 01min 38s | 4 |
| `LedgerStateNetLiveTargetDog.cfg` | passes `CloseReturns` | 4,974,118 | 76 | 09min 36s | 4 |
| `LedgerStateNetLiveTargetDogBlock.cfg` | passes `AllFetched`, `RequestsClear` | 620,585 | 71 | 01min 20s | 4 |
| `LedgerStateNetTargetDogLockedBug.cfg` | **fails**: deadlock | 125,821 | 27 | 06s | 1 |
| `LedgerStateNetTargetDogNoJoinBug.cfg` | **fails** `NoTimerAfterClose` | 163,922 | 28 | 08s | 1 |
| `LedgerStateNetTargetDogInlineBug.cfg` | **fails**: deadlock | 24,900 | 29 | 01s | 1 |
| `LedgerStateNetTargetDogEarlyBug.cfg` | **fails**: deadlock | 15,421 | 19 | 01s | 1 |
| `LedgerStateNetTargetLoopBlockBug.cfg` | **fails**: deadlock | 22,804 | 28 | 01s | 1 |

`TargetDogBlock` with the apply loop was stopped past 20M distinct
states, still growing; the apply loop reads nothing the blocking adds.
The first `TargetDogBlock` failed `OneLiveRequest`: the retry after a
recycle began a batch over one a header path had started meanwhile. The
retry is a dispatch entry, so `RqFail` now checks `Busy` as every entry
does (not read in the code's failure path; recorded as drift).

Earlier configs, `-workers 1`, before (HEAD 9f5a3c5) and after this
change: every verdict and count is the same.

| Config | Before | After |
| --- | --- | --- |
| `LedgerStateNetCurrentClose.cfg` | passes, 273,590 / 59 | passes, 273,590 / 59 |
| `LedgerStateNetTargetClose.cfg` | passes, 2,941,689 / 81 | passes, 2,941,689 / 81 |
| `LedgerStateNetTargetCloseStep.cfg` | passes, 3,916,351 / 82 | passes, 3,916,351 / 82 |
| `LedgerStateNetTargetTake.cfg` | passes, 1,442,519 / 77 | passes, 1,442,519 / 77 |
| `LedgerStateNetLiveTargetClose.cfg` | passes, 1,020,504 / 69 | passes, 1,020,504 / 69 |
| `LedgerStateNetTargetCloseStepBug.cfg` | fails `NoBeginAfterClosed`, 942 / 14 | the same |
| `LedgerStateNetTargetTakeAfterCloseBug.cfg` | fails `CloseWakesTake`, 128 / 6 | the same |
| `LedgerStateNetTargetTimerBug.cfg` | fails `NoTimerAfterClose`, 15,782 / 24 | the same |
| `LedgerStateNetCurrentLateTimerBug.cfg` | fails `NoTimerAfterClose`, 5,287 / 20 | the same |
| `LedgerStateNetCurrentJoinBug.cfg` | fails `CloseJoins`, 339 / 13 | the same |

The other earlier configs were not re-run: each new step is gated on a
`CloseStep` value no earlier config sets, or on a primary being blocked,
which only those values allow; the new record fields are constant there.

Traces (each read):

- `TargetDogNoJoinBug`: a header path begins a batch; the watchdog fires
  and `dg` waits for BF; Close runs to the end, cancelling `dg` without
  joining it; `dg` then runs the handler.
- `TargetDogLockedBug`: `dg` has seen the deadline and waits for BF at
  `"w0"`; Close takes BF and waits for `dg` to exit. Neither moves.
- `TargetDogInlineBug`: a batch times out; `dg` retries the range itself
  and that `RequestRange` blocks with the new watchdog armed; `dg` is the
  only goroutine that can see that deadline. Nothing recycles the
  connection.
- `TargetDogEarlyBug`: a header path blocks in `RequestRange` holding the
  intake lock; Close cancels `dg`, which exits; Close then waits for the
  chain-sync subscriber to go idle, which needs the recycle that only
  `dg` would have requested.
- `TargetLoopBlockBug`: a continuation on the fetch worker blocks in
  `RequestRange`; its watchdog fires and signals the fetch worker, the
  one goroutine that cannot take the signal.

### Findings

1. **The watchdog cannot be a case of the fetch loop**
   (`TargetLoopBlockBug`). A continuation dispatches on the loop's own
   goroutine, and only the timeout handler can unblock its
   `RequestRange`. DESIGN-fetch-queue.md 28.5 ("Next selects on ... the
   watchdog timer") has this defect; so does every earlier target config,
   which never let `RequestRange` block.
2. **The handler must not call `RequestRange`** (`TargetDogInlineBug`).
   Today a re-armed watchdog fires on a new `AfterFunc` goroutine, so an
   inline retry that blocks is still timed out. With one goroutine the
   retry has to go to the continuation path.
3. **The watchdog must outlive every goroutine that can block in
   `RequestRange`** (`TargetDogEarlyBug`): the chain-sync and block-fetch
   subscribers, the continuations and the fork loop. `Queue.Close` at
   `state.go` 3392 runs before all of them are joined (3531-3538 and the
   unsubscribes after). Waking `TakeCandidate` must happen before the
   fork loop's join, and cancelling the watchdog after it, so one call
   cannot do both at one position. The refactor branch's `Dog.Stop` at
   3387 already has this cost today: a header path blocked in
   `RequestRange` at Close is never recycled (base never stopped the
   watchdog, F-N2, so it was).
4. **Joining outside the fetch lock is required** (`TargetDogLockedBug`).

### Invariants, runtime checks and Go tests

| Invariant (spec) | Runtime check | Go test |
| --- | --- | --- |
| `NoTimerAfterClose`, `CloseJoins` (Net) | the goroutine's exit is the join point; `check.Post` in Close that the join returned | `TestQueueCloseJoinsWatchdog` (a handler waiting for the lock when Close starts: Close returns only after it, and no handler runs after) |
| deadlock (`TargetDogLockedBug`) | a debug-build assertion that the caller does not hold the fetch lock before the join | the test above, with Close called while another goroutine holds the lock and releases it |
| progress with a blocked `RequestRange` (`TargetDogBlock`, `LiveTargetDogBlock`) | none | `TestWatchdogRecyclesBlockedContinuation` (a `RequestRange` stub that blocks until its connection is recycled, called from a continuation: the recycle is requested and the range completes elsewhere); the same from the header path |

## The blocks/ decomposition (M-BLOCKS)

Models DESIGN-fetch-queue.md section 35: `fetch.Queue` replaced by
`requests.Table`, `batches.Pump` with `batches.Capacity`,
`candidates.Queue` and `arrivals.Buffer`, against base, where one lock
(BF) guards all of it. Base is the refactor at `a596ccd4c`; the target is
the design. Three parts, as the design's model plan (35.11) lays out:

- **Spec A**, new: `LedgerStateBlocks.tla` (`Mode = "base"` or
  `"target"`) and `LedgerStateBlocksRefinement.tla`.
- **Spec B**: `LedgerStateNet.tla`, new `CloseStep` values `"split..."`
  (`SplitVals`, each on top of `"dog"`).
- **Spec C**: `LedgerStateIntakeOwed.tla`, a wrapper over
  `LedgerStateIntake.tla` (which is unchanged).

### Spec A: what the model holds

Goroutines: `in` (intake's calls: a header's `Fetch`, a candidate's
`Request`, a close's `Forget`, a fork's reset and install, all serialised
by the intake lock), `sub` (the block-fetch subscriber), `dg` (the pump's
stall goroutine; in base the slot an inline watchdog retry runs on), `fw`
(the batch loop; in base the continuation goroutine), `ex` (the candidate
queue's expiry goroutine), and when modelled `wt` (one capacity waiter)
and `cl` (Close). Base's watchdog and candidate-timer callbacks are atomic
steps (`WdRun`, `CxRun`, `WdZom`), as `AfterFunc` gives each firing its own
goroutine. Each lock hold is one step; only the install (P across
`Replace` and `Flush`) and the `"mid"` mutation hold P across steps
(`hold`).

| Design (35.5-35.8) | Model action |
| --- | --- |
| `Table.Claim(c, Candidates)`: lapse, release, wake | `InReq` (target) |
| `Table.AwaitIdle`, `Begin`, `Bind`, `End`, `Release`, `Forget` | `DWait`/`QWait`, `Begun`, `Bound`, `Ended`, `Drop`, `PumpFg` |
| `Table.Owner(conn, id)` | `OwnerOf`, used by `SubTake` before any lock |
| `Table.AwaitExpired(o)` | `DgLoop` (Batches, lapse or deadline), `ExLoop` (Candidates) |
| `Pump.reconcile`, `unlock` publishing the `Reading` | `Rec` at the start of every pump hold, `PSet` at its end |
| `Pump.Fetch`: `AwaitIdle`, `begin`, `RequestRange`, `bind`, shadow | `DWait`, `DBegin`, `DSend`, `DBind`, `DSendSh`, `DBindSh` |
| `stalled` with 35.8's table | `React` (via `DgRun`; base `WdRun`) |
| `Received`: `current`, `Deliver` with no pump lock, `arrived` | `SubPump`, `SubDeliver`, `SubArrived` |
| `RangeDone`, `Flush(at)` | `SubPump` with `Done` |
| `candidates.Queue.Request`: claim, `AwaitIdle`, begin, `RequestRange`, bind | `InReq`, `QWait`, `QBegin`, `QSend`, `QBind` |
| `Install`: reset, `Replace`, `Flush` | `InReset`, `InReplace`, `InFlush` |
| `Capacity.Observe`, `Await` | `WtObs`, `WtAwait`, `WtWake` |
| `candidates.Close`, `Seal`, `Pump.Close` | `CloseT` (base `CloseB`) |

Constants: the design as written is one value, each correction another,
and each mutation a third, so every Bug config names what it removes.
`Rank` (`"rank"` corrected, `"idle"` K1 as worded, `"symmetric"`),
`Route` (`"conn"` K2 corrected, `"id"` as settled), `FlushBy`
(`"ticket"`, `"gen"` as written, `"none"`), `ForgetFirst` (`"cand"`,
`"pump"`, `"either"`), `KeepUnbound`, `BeginChecks`, `ReleaseOnClaim`,
`LapseWake`, `Reconcile`, `TicketCheck`, `CandRecycle`, `CapNote`,
`Shadow`, `Stall` (`"none"`, `"block"`, `"mute"`: a connection whose
`RequestRange` blocks, or whose peer never answers), `CandStall` (a
candidate may be requested on that connection). Added for 35.16 (below): `ClaimCtx`, `CandArm` (`"bind"` base,
`"begin"`), `CandRecycle` (`"never"` base, `"unbound"`, `"always"`),
`SealRefuses`, `CandCloseRecycle`.

Drift, each deliberate:

| Code or design | Model | Why |
| --- | --- | --- |
| a request is answered by many blocks and a terminal event | one block and the terminal event, queued at the `RequestRange` | which block a range holds is `blockfetch-client`'s subject |
| the pre-queued request on the primary connection (C7) | not modelled; the shadow is | the claim covers both; one more request per connection adds states, not a new interleaving of claims |
| the header queue, its count and window | `hq`, one range or none | the batch's shape, not the headers', is the subject |
| `Selection` with exclusions and the fence | any open connection | `peer.Selector` is a leaf with one writer; its order is not this model's subject |
| a candidate's suffix rules (no-op, tail, replace) | every request replaces | `LedgerStateForkCandidates` checks the rules |
| the fork loop's `Next` and the per-fork switch | `InReset` takes a parked fork directly | the take's wait and close are Net's subject (`tk`) |
| base's watchdog retry, `startQueuedBlockfetchOnLocked` in the timer's hold | the retry begins on the `dg` slot one step later | one step that both tears down and begins would need a second copy of the begin; the observation (ObsNext) allows either |
| the continuation flag cleared at the loop's wake | cleared at the begin or the give-up | otherwise the batch reads idle between the wake and the begin, in base and target alike |
| the capacity caller's context | ends when a connection closes (`WtCancel`) | with every connection closed nothing else ends a wait |

### Spec B: `CloseStep = "split"` in Net

`"split"` is `"dog"` with the pump's own close (35.7): the closed flag and,
in the same step, `Pump.Seal` (the fetch queue's `closed` under BF; the
continuation gate `ContRun` reads it, since the pump cannot read the
ledger's flag) and `candidates.Close` (the fork loop's `Next` wakes on its
own flag, `sig.kc`, `TkClosed`); the subscribers stop; the intake worker
and the fork loop are joined; `Pump.Close` cancels the batch loop and
joins it, then cancels the stall goroutine and joins it, holding no lock;
then the apply loop. The batch loop no longer exits on the ledger's flag:
it idles after the seal and exits only when cancelled. With blocking, a
header path whose connections all failed may abandon the range (`Abandon`
in `RqFail`); the resync it owes is returned to the caller (queued on its
own pending list as `"O"`) and published after the intake unlock.
Mutations: `"splitseallate"` (seal only in `Pump.Close`),
`"splitdogfirst"` (the stall goroutine cancelled and joined before the
batch loop), `"splitlocked"` (BF held across the batch loop's join),
`"splitunderintake"`, `"splitdropped"`, `"splitdouble"` (the owed resync
published by the pump with CS still held, never published, or both);
probe `"splitstep2"` (the seal one step after the closed flag, where
`Queue.Close` runs today).

Drift: the candidate queue's expiry goroutine is not in Net (it is Spec
A's); the fork loop's take still waits on BF rather than the candidates
lock; the purge with the header clear is one call in the design
(`Headers.Clear`), so `PurgeWithClear` has nothing to interleave and is
not modelled.

### Spec C: what a start owes

`LedgerStateIntakeOwed.tla` counts, for every CS section of
`LedgerStateIntake.tla` that starts a batch, one owed value against the
goroutine holding CS, and adds a `Settle` step after the unlock. A
goroutine with something owed may not take CS again before it settles.
`OwedOnce` and `OwedAfterUnlock` check the contract (35.4 item 1: `Fetch`
and `Refetch` return the `Outcome`; `Pipeline.Settle` goes). MF-b of
DESIGN-intake 48 has no subject once `Settle` is gone.

### Results

TLC 2.19 through `heavy-run`, on a scratch copy of the spec directory.
Passing configs with several workers; Bug configs with one worker
(shortest traces, each read). Spec A:

| Config | Result | Distinct states | Depth | Time | Workers | As expected |
| --- | --- | --- | --- | --- | --- | --- |
| `LedgerStateBlocksBase.cfg` | passes | 3,013,359 | 61 | 25s | w8 | yes |
| `LedgerStateBlocksTarget.cfg` | passes | 84,753 | 48 | 01s | w8 | yes |
| `LedgerStateBlocksTargetTakeover.cfg` | passes | 2,769,707 | 62 | 21s | w8 | yes |
| `LedgerStateBlocksTargetExpiry.cfg` | passes | 1,536,894 | 71 | 12s | w8 | yes |
| `LedgerStateBlocksTargetExpiryMute.cfg` | passes | 581,333 | 58 | 04s | w8 | yes |
| `LedgerStateBlocksTargetCapacity.cfg` | passes | 14,595,720 | 73 | 01min | w8 | yes |
| `LedgerStateBlocksTargetArrivals.cfg` | passes | 7,092,252 | 62 | 42s | w8 | yes |
| `LedgerStateBlocksTargetClose.cfg` | passes | 1,240,826 | 67 | 09s | w8 | yes |
| `LedgerStateBlocksTargetRefinement.cfg` | passes | 643,954 | 63 | 06s | w8 | yes |
| `LedgerStateBlocksLiveTarget.cfg` | passes | 30,376 | 36 | 04s | w4 | yes |
| `LedgerStateBlocksLiveTargetClose.cfg` | passes | 620,064 | 56 | 01min | w4 | yes |
| `LedgerStateBlocksSymmetricClaimBug.cfg` | **fails** `NotLostToBatch` | 87 | 9 | 00s | w1 | yes |
| `LedgerStateBlocksRouteByIdBug.cfg` | **fails** `RouteMatchesBase` | 16 | 6 | 00s | w1 | yes |
| `LedgerStateBlocksBeginOnLapsedBug.cfg` | **fails** `OneLiveRequest` | 60 | 7 | 00s | w1 | yes |
| `LedgerStateBlocksNoReleaseOnClaimBug.cfg` | **fails** `ClaimDoesNotWait` | 17 | 7 | 00s | w1 | yes |
| `LedgerStateBlocksNoLapseWakeBug.cfg` | **fails** liveness | 10,283 | 13 | 03s | w1 | yes |
| `LedgerStateBlocksNoReconcileBug.cfg` | **fails** `NoStepOnLapsedClaim` | 59 | 9 | 00s | w1 | yes |
| `LedgerStateBlocksStaleExpiryBug.cfg` | **fails** `NoStaleExpiry` | 3,361 | 18 | 00s | w1 | yes |
| `LedgerStateBlocksCandidateRecycleBug.cfg` | **fails** `CandidateTimeoutNeverRecycles` | 101 | 9 | 00s | w1 | yes |
| `LedgerStateBlocksCapMidHoldBug.cfg` | **fails** `ReadingWasVisible` | 539 | 11 | 00s | w1 | yes |
| `LedgerStateBlocksCapLateNoteBug.cfg` | **fails** `ReadingNewest` | 5,166 | 16 | 00s | w1 | yes |
| `LedgerStateBlocksInstallSplitBug.cfg` | **fails** `InstallAtomic` | 7,519 | 21 | 00s | w1 | yes |
| `LedgerStateBlocksTargetRefinementSymmetricBug.cfg` | **fails** `BaseRefined` | 87 | 9 | 00s | w1 | yes |
| `LedgerStateBlocksIdleRankBug.cfg` | **fails** `NotLostToBatch` | 585 | 13 | 00s | w1 | yes |
| `LedgerStateBlocksTargetBeginPreBug.cfg` | **fails** `BeginPreHolds` | 1,485 | 15 | 00s | w1 | yes |
| `LedgerStateBlocksTargetGaugeBug.cfg` | **fails** `GaugeRefined` | 17 | 7 | 00s | w1 | yes |
| `LedgerStateBlocksTargetCapReadBug.cfg` | **fails** `ReadMatchesBase` | 31 | 7 | 00s | w1 | yes |
| `LedgerStateBlocksTargetFlushGenBug.cfg` | **fails** `AppliedOnChain` | 11,647 | 23 | 00s | w1 | yes |
| `LedgerStateBlocksTargetForgetPumpFirstBug.cfg` | **fails** `BaseRefined` | 73,193 | 35 | 03s | w1 | yes |
| `LedgerStateBlocksBaseCandOwnBug.cfg` | **fails** `CandOwnEvents` | 633 | 13 | 00s | w1 | yes |
| `LedgerStateBlocksTargetCandOwnBug.cfg` | **fails** `CandOwnEvents` | 3,736 | 18 | 00s | w1 | yes |
| `LedgerStateBlocksBaseCandBlockBug.cfg` | **fails**: deadlock | 11 | 4 | 00s | w1 | yes |
| `LedgerStateBlocksTargetCandBlockBug.cfg` | **fails**: deadlock | 26 | 6 | 00s | w1 | yes |
| `LedgerStateBlocksBaseReleasedBlockBug.cfg` | **fails**: deadlock | 84,808 | 36 | 02s | w1 | yes |
| `LedgerStateBlocksTargetReleasedBlockBug.cfg` | **fails**: deadlock | 235,235 | 31 | 06s | w1 | yes |

Spec B (Net) and Spec C (Intake):

| Config | Result | Distinct states | Depth | Time | Workers | As expected |
| --- | --- | --- | --- | --- | --- | --- |
| `LedgerStateNetTargetSplit.cfg` | passes | 6,401,335 | 86 | 02min | w4 | yes |
| `LedgerStateNetTargetSplitBlock.cfg` | passes | 3,694,031 | 80 | 01min | w4 | yes |
| `LedgerStateNetLiveTargetSplit.cfg` | passes | 6,928,356 | 102 | 13min | w4 | yes |
| `LedgerStateNetTargetSplitSealLateBug.cfg` | **fails** `NoBeginAfterClosed` | 1,829 | 15 | 00s | w1 | yes |
| `LedgerStateNetTargetSplitDogBeforeLoopBug.cfg` | **fails**: deadlock | 77,449 | 25 | 03s | w1 | yes |
| `LedgerStateNetTargetSplitCloseLockedBug.cfg` | **fails**: deadlock | 15,987 | 21 | 01s | w1 | yes |
| `LedgerStateNetTargetSplitSettleUnderIntakeBug.cfg` | **fails** `NoPublishUnderLock` | 2,219 | 16 | 00s | w1 | yes |
| `LedgerStateNetTargetSplitOwedDroppedBug.cfg` | **fails** `SettleOwed` | 2,219 | 16 | 00s | w1 | yes |
| `LedgerStateNetTargetSplitDoubleSettleBug.cfg` | **fails** `SettleOwed` | 6,537 | 19 | 00s | w1 | yes |
| `LedgerStateNetTargetSplitStep2Bug.cfg` | **fails** `NoBeginAfterClosed` | 2,452 | 15 | 00s | w1 | yes |
| `LedgerStateIntakeTargetOwed.cfg` | passes | 303,697 | 28 | 02s | w8 | yes |

Constants: Spec A has two connections, two ranges (`TargetTakeover`, the
two liveness configs and `NoLapseWakeBug`: one), one candidate request
(`TargetTakeover`, `TargetArrivals`: two) and one expiry
(`TargetExpiry*`: two). With a shadow, two ranges and two candidates
`TargetTakeover` passed 13M distinct states in a minute, still growing;
`TargetExpiryMute` with deadlines that always fire on the mute
connection had no bound (each retry is a new ticket). Spec B's
`TargetSplitBlock` and the blocking Bug configs have no apply loop, as
`TargetDogBlock`. `IntakeTargetOwed` leaves the fork worker out (26M
distinct states with it, still growing).

Earlier Net configs that the change could reach (the dog and close
configs: the new steps are gated on `SplitOn`, and the shared ones,
`ContRun`, `FwLoop`, `RqFail`, `Deliver`, `DetachPub`, the take's
recheck and `CloseWakesTake`, reduce to the old ones without it), one
worker, before (HEAD `c6a7b81`) and after:

| Config | Before (HEAD c6a7b81) | After |
| --- | --- | --- |
| `LedgerStateNetTargetDogBlock.cfg` | passes, 5,795,412 / 82 | passes, 5,795,412 / 82 |
| `LedgerStateNetLiveTargetDogBlock.cfg` | passes, 620,585 / 71 | passes, 620,585 / 71 |
| `LedgerStateNetTargetDogLockedBug.cfg` | **fails**: deadlock, 125,821 / 27 | **fails**: deadlock, 125,821 / 27 |
| `LedgerStateNetTargetDogNoJoinBug.cfg` | **fails** `NoTimerAfterClose`, 163,922 / 28 | **fails** `NoTimerAfterClose`, 163,922 / 28 |
| `LedgerStateNetTargetDogInlineBug.cfg` | **fails**: deadlock, 24,900 / 29 | **fails**: deadlock, 24,900 / 29 |
| `LedgerStateNetTargetDogEarlyBug.cfg` | **fails**: deadlock, 15,421 / 19 | **fails**: deadlock, 15,421 / 19 |
| `LedgerStateNetTargetLoopBlockBug.cfg` | **fails**: deadlock, 22,804 / 28 | **fails**: deadlock, 22,804 / 28 |
| `LedgerStateNetTargetCloseStepBug.cfg` | **fails** `NoBeginAfterClosed`, 942 / 14 | **fails** `NoBeginAfterClosed`, 942 / 14 |
| `LedgerStateNetTargetTakeAfterCloseBug.cfg` | **fails** `CloseWakesTake`, 128 / 6 | **fails** `CloseWakesTake`, 128 / 6 |
| `LedgerStateNetTargetTimerBug.cfg` | **fails** `NoTimerAfterClose`, 15,782 / 24 | **fails** `NoTimerAfterClose`, 15,782 / 24 |
| `LedgerStateNetCurrentLateTimerBug.cfg` | **fails** `NoTimerAfterClose`, 5,287 / 20 | **fails** `NoTimerAfterClose`, 5,287 / 20 |
| `LedgerStateNetCurrentJoinBug.cfg` | **fails** `CloseJoins`, 339 / 13 | **fails** `CloseJoins`, 339 / 13 |
| `LedgerStateNetCurrentClose.cfg` | passes, 273,590 / 59 | passes, 273,590 / 59 |
| `LedgerStateNetTargetTake.cfg` | passes, 1,442,519 / 77 | passes, 1,442,519 / 77 |
| `LedgerStateNetLiveTargetClose.cfg` | passes, 1,020,504 / 69 | passes, 1,020,504 / 69 |
| `LedgerStateNetTargetClose.cfg` | passes, 2,941,689 / 81 | passes, 2,941,689 / 81 |
| `LedgerStateNetTargetCloseStep.cfg` | passes, 3,916,351 / 82 | passes, 3,916,351 / 82 |
| `LedgerStateNetLiveTargetDog.cfg` | passes, 4,974,118 / 76 | passes, 4,974,118 / 76 |
| `LedgerStateNetTargetDog.cfg` | passes, 13,300,504 / 88 | passes, 13,300,504 / 88 |

`TargetDog`'s before value is the one M-DOG recorded at this HEAD
(above, four workers); its one-worker rerun was stopped to save an hour.
The other Net configs were not re-run: no step they reach changed, and
the new `sig` fields (`fc`, `oc`, `op`, `kc`) are constant there.
`LedgerStateIntake.tla` and `LedgerStateForkCandidates*.tla` are
unchanged.

### Refinement against base

`BaseRefined` (`LedgerStateBlocksRefinement.tla`) checks the target's
observation against base's observable steps (`ObsNext`): the requests
outstanding per connection and their owner, the connections a batch runs
on, the requested candidate, the forks parked, blocks on the chain, the
queued range, recycles and resyncs requested. `Base` checks that base
takes no other observable step, so `ObsNext` is no wider than base's
behaviour at this level. The mapping hides the takeover window: from the
candidate's claim on, a lapsed batch is not running and its requests are
not outstanding, and a claimed candidate is outstanding (base does both in
the candidate's hold). It is a check against an abstraction of base, not
a mapping of base's full state: base's internal steps (which goroutine is
where) are not compared.

| 35.10 | Shortest trace, in plain words | Config |
| --- | --- | --- |
| 1 takeover window | A batch runs on c1 and binds; a candidate claims c1: its requests are released at once, but the pump still says a batch is in flight until its next step. Hidden by the mapping (a stutter); seen by the gauge | passes `TargetRefinement`; fails `TargetGaugeBug` (7 states deep) |
| 1, 8 capacity read | The same window seen by a capacity caller: the reading says busy while base, reading under BF after the candidate's hold, says idle. The waiter is woken by the pump's next unlock (the lapse wakes the stall goroutine) | fails `TargetCapReadBug` (depth 7); `CallerWakes`, `NoLostWakeup` hold in `TargetCapacity` |
| 2 interleaving on other connections | no observable difference: each hold is one step and the holds touch disjoint state | `TargetRefinement` |
| 3 routing before the lock | no observable difference on a live route (`RouteMatchesBase` holds); a stale route is dropped by either side | `Target`, `TargetTakeover` |
| 4 retry hop | a stutter: base begins the retry one step after its teardown here too | `TargetRefinement`, `TargetExpiry` |
| 7 continuation join after the subscribers | Net, `"split"`: Close returns (`LiveTargetSplit`); the gate is not where 35.10 says (below) | `TargetSplitStep2Bug` |
| 16 close reaches pump, then candidates | with `Pump.Forget` first, `Table.Forget` drops the candidate's claim, and a continuation whose Selection still names the closed connection begins on it while the candidate is still requested there; base never shows both on one connection. Harmless (the `RequestRange` fails), but not a base trace. Candidate first refines | fails `TargetForgetPumpFirstBug` (depth 35); `ForgetFirst = "cand"` passes |
| not in 35.10 | `Deliver` takes no pump lock, so a block of a batch torn down between `Received`'s check and `Deliver` stays in the buffer, and the next batch's `Flush(at)` inserts it: base queues under BF with the check, so it never does | fails `TargetFlushGenBug` (depth 23); `FlushBy = "ticket"` passes |
| not in 35.10 | a block delivered between the install's `Replace` and `Flush` (no pump lock) is inserted with the fork's unless the flush filters by stamp; the rollback before the install moves the generation, so `Flush(at)` does filter it | `TargetArrivals` passes; `InstallSplitBug` fails without the filter |

The other 35.10 items (5, 6, 9 to 15) are below this model's level or
Net's: 5 and 6 are `RetryIsContinuation`, `NoTimerAfterClose` and
`CloseJoins` (passing), 10 to 12 are Spec B and C, 9, 13 to 15 are leaves
and arguments this model does not split.

### Findings

1. **K1 as worded loses a candidate** (`IdleRankBug`, depth 13). "A
   `Batches` claim on a connection a candidate holds is granted only once
   the connection is idle": between the candidate's `Claim` and its
   `Begin` the connection is idle, so a continuation's `AwaitIdle` returns,
   its claim is granted, and the candidate's begin is refused. The rule
   that holds (`Rank = "rank"`): `AwaitIdle` also waits while a
   `Candidates` claim is current, a `Batches` claim is refused (back to the
   wait) while one is, and the candidate queue releases its claim at its
   terminal event, its discard and its expiry. 35.5's `Claim` doc ("A claim
   by Batches requires that no other owner holds c") is the right one, but
   says nothing about when the candidate's claim ends; without that the
   connection is never usable by a batch again.
2. **The `check.Pre` in `Pump.begin` fires** (`TargetBeginPreBug`, depth
   15): a candidate can claim, wait and begin on the connection between a
   continuation's `AwaitIdle` and its `begin`. It must be the refusal in
   the claim (finding 1), not a precondition. 35.12's row for
   `NotLostToBatch` needs that change.
3. **A released `RequestRange` that is still blocked is never recycled**
   (`BaseReleasedBlockBug`, `TargetReleasedBlockBug`: deadlock). A
   teardown (a fork install's reset, a candidate's claim) releases a batch
   request whose dispatch has not returned; its deadline goes with it
   (base: the watchdog's generation is stale), so nothing recycles the
   connection and the dispatching goroutine waits for ever. Base leaks an
   `AfterFunc`-spawned retry goroutine; the target's batch loop is that
   goroutine, so `Pump.Close` waits for it until
   `CloseBlockfetchDrainTimeout`. Fix (`KeepUnbound`): `Table.Release`
   keeps an unbound request's deadline (released, still watched), and its
   expiry recycles the connection; `Bind` or the dispatch's failure ends
   it.
4. **A candidate request on a connection whose `RequestRange` blocks
   hangs intake** (`BaseCandBlockBug`, depth 4; `TargetCandBlockBug`,
   depth 6). Its deadline is armed only at the bind (C8) and its timeout
   never recycles, and `Request` runs with the intake lock held. Base has
   it. This answers 35.14's open question: Close cannot return either,
   since intake never comes back to rest. Not fixed here: arming the
   candidate's deadline at `Begin` and recycling an unbound candidate
   request on expiry is the obvious fix, against "the candidate timeout
   never recycles"; for the user. Passing configs keep candidates off the
   stalled connection (`CandStall = FALSE`).
5. **`Flush(at)` must not insert a torn-down batch's blocks**
   (`TargetFlushGenBug`): stamp by ticket as well as generation, or have
   `arrived` drop the block it delivered when the batch is no longer
   current.
6. **The install relies on the generation, not on adjacency**
   (`InstallSplitBug`): 35.11 describes MB7's bug as "a block delivered
   between `Replace` and `Flush`"; in the design that delivery is always
   possible (no pump lock in `Deliver`), and it is harmless only because
   the rollback before the install moves the generation and the flush
   filters by it.
7. **The candidate takes another request's events** (`BaseCandOwnBug`,
   `TargetCandOwnBug`): a batch request released before its bind, and the
   candidate's own request before its bind, both route to the candidate
   (C5 in base; `Owner`'s oldest-unbound fallback in the target). Kept on
   purpose; listed because K2's correction keeps it.
8. **The seal must be Close's first act** (`TargetSplitStep2Bug`, Net):
   with `Pump.Seal` where `Queue.Close` runs today (35.7 step 2), a
   continuation can begin after `closed.Store(true)` and before the seal;
   today's continuations check `ls.closed` itself (C18). 35.10 item 7's
   "Seal keeps the gate that stops new ones where it is" holds only if the
   seal moves to step 1 (`"split"` does this).
9. **Forget order is not free** (`TargetForgetPumpFirstBug`): 35.8's "both
   orders are safe" is true for safety (every invariant holds), but
   pump-first is not a base trace; candidate-first is.
10. **A lapse with no further event needs the wake**
    (`NoLapseWakeBug`): a batch on a peer that never answers, taken by a
    candidate, stays "in flight" for ever without `LapseWake`; the batch's
    requests and deadline were released by the claim, so nothing else
    reaches the pump.

### Invariants, runtime checks and Go tests

35.12 holds, with these changes from the findings:

| Invariant (spec) | Runtime check | Go test |
| --- | --- | --- |
| `NotLostToBatch` (`IdleRankBug`, `TargetBeginPreBug`) | not a `check.Pre` in `Pump.begin`: `Table.Claim(c, Batches)` refuses while a `Candidates` claim is current, and `check.Post` there that a granted claim found none | `TestBatchWaitsForClaimedCandidate` (a candidate claims, then a continuation's `AwaitIdle` and begin run before the candidate's begin: the candidate begins) |
| deadlock with a released blocked request (`*ReleasedBlockBug`) | `Table.Release`: `check.Post` that an unbound request is still watched | `TestReleasedBlockedRequestRecycled` (a `RequestRange` stub that blocks until recycled; a candidate claims its connection: the deadline still recycles it and `Pump.Close` returns) |
| `AppliedOnChain` (`TargetFlushGenBug`) | `Flush`: `check.Post` that every inserted block carries a ticket of the flushing batch | `TestTornDownBlockNotFlushed` (teardown between `Received`'s check and `Deliver`; the next batch's flush inserts only its own) |
| `NoBeginAfterClosed` with the split (Net) | `Pump.begin`: `check.Pre(!p.sealed \|\| direct)`, with `Seal` the first call in `Close` | `TestSealFirstStopsContinuations` (a continuation scheduled before `Close`: none begins after the closed flag) |
| `SettleOwed`, `NoPublishUnderLock` (Net, Intake) | as 35.12 | as 35.12 |

### The decisions of 2026-12-01 (DESIGN-fetch-queue.md 35.16)

Target configs now model 35.16: `ClaimCtx = TRUE` and `LapseWake =
FALSE` (the claim context replaces the stall goroutine's lapse wake),
`CandArm = "begin"`, `CandRecycle = "unbound"`, `SealRefuses = TRUE`,
`KeepUnbound = TRUE` (already the target value). Base configs take
`"bind"`, `"never"`, `FALSE`; their counts are unchanged.

| 35.16 | Model | Configs |
| --- | --- | --- |
| #1 claim context | `FwLapse`: the batch loop at rest selects on the batch's claim context (done while `Lapsed`) and reconciles in one pump hold. `RequestRange` is not under it | `LiveTarget` passes `LapseSeen`; `NoClaimCtxBug` (renamed from `NoLapseWakeBug`) fails it; `TargetLapseBlockedBug` fails `LapseNotStuck`; `TargetLapseBothWake` passes it |
| #4 `KeepUnbound` | as before (`Drop` keeps an unbound batch request's deadline in `zom`; `DgRun` recycles) | `TargetReleasedBlock`, `LiveTargetReleasedBlock` pass; `*ReleasedBlockBug` still fail |
| #5 narrow candidate recycle | the deadline armed at `QBegin`; `XEff` recycles only an unbound request. `CandidateTimeoutNeverRecycles` is replaced by `CandidateTimeoutSparesBound` (as implemented) and `CandidateTimeoutSparesReturned` (as worded) | `TargetCandBlock`, `LiveTargetCandBlock` pass (with `CandCloseRecycle`); `CandidateRecycleBug` (`"always"`) fails `SparesBound`; `TargetCandReturnedBug` fails `SparesReturned`; `TargetCandCloseBug` deadlocks; `TargetCandBlockBug` (base's arming) still deadlocks |
| #8 `peer.Fence` | not modelled: the fence is not in this model (drift table), and splitting one leaf into two with disjoint state adds no interleaving; its one writer is the pump's stall handler under the pump lock | none |
| #10, #11 refusals | `Gated` refuses a direct start once sealed; `InReplace` refuses (goes home) once sealed. `Reset` and `Forget` still run. `NoBeginAfterClosed`, `NoInstallAfterSealed` | target pass configs hold both; `BaseBeginAfterCloseBug` (F-C9) and `BaseInstallAfterCloseBug` fail them (expected differences); `TargetDirectStartBug`, `TargetInstallAfterSealBug` (`SealRefuses = FALSE`) fail them. Install's refusal and `NoInstallAfterSealed` are superseded by 35.21 (see "Fork switch at shutdown") |
| #10 `Switch` refuses | not in Spec A (no switch); in Net the switch's only begin, the replay, is already gated by `closed`, set in the seal's step with `"split"`, and no property reads the handoff after Close. Net unchanged | none |
| #10 `Close` returns the drain-timeout error | the model has no drain timeout | none |

Net's `NoBeginAfterClosed` already counts every begin on a closed queue
(`f.closed`), direct starts included, and passes in `TargetSplit`:
`HdrFetch` checks the queue's flag. It is unchanged.

#### Results

TLC 2.19 through `heavy-run`. Bug configs one worker, pass configs four
to sixteen (counts do not depend on it).

| Config | Result | Distinct states | Depth |
| --- | --- | --- | --- |
| `LedgerStateBlocksTargetCandBlock.cfg` | passes | 2,443,718 | 70 |
| `LedgerStateBlocksTargetReleasedBlock.cfg` | passes | 2,852,838 | 71 |
| `LedgerStateBlocksTargetLapseBothWake.cfg` | passes | 379,175 | 59 |
| `LedgerStateBlocksLiveTargetCandBlock.cfg` | passes | 1,245,072 | 57 |
| `LedgerStateBlocksLiveTargetReleasedBlock.cfg` | passes | 867,346 | 59 |
| `LedgerStateBlocksNoClaimCtxBug.cfg` | **fails** `LapseSeen` | 4,074 | 13 (lasso) |
| `LedgerStateBlocksTargetLapseBlockedBug.cfg` | **fails** `LapseNotStuck` | 1,308 | 14 |
| `LedgerStateBlocksCandidateRecycleBug.cfg` | **fails** `CandidateTimeoutSparesBound` | 111 | 9 |
| `LedgerStateBlocksTargetCandReturnedBug.cfg` | **fails** `CandidateTimeoutSparesReturned` | 64 | 8 |
| `LedgerStateBlocksTargetCandCloseBug.cfg` | **fails**: deadlock | 311 | 9 |
| `LedgerStateBlocksBaseBeginAfterCloseBug.cfg` | **fails** `NoBeginAfterClosed` | 17 | 5 |
| `LedgerStateBlocksBaseInstallAfterCloseBug.cfg` | **fails** `NoInstallAfterSealed` | 742 | 11 |
| `LedgerStateBlocksTargetDirectStartBug.cfg` | **fails** `NoBeginAfterClosed` | 55 | 7 |
| `LedgerStateBlocksTargetInstallAfterSealBug.cfg` | **fails** `NoInstallAfterSealed` | 5,738 | 15 |

Every earlier Spec A config was re-run, before (HEAD `5a9753c`, the
table above) and after:

| Config | Before | After |
| --- | --- | --- |
| `Base` | passes, 3,013,359 / 61 | passes, 3,013,359 / 61 |
| `Target` | passes, 84,753 / 48 | passes, 64,789 / 48 |
| `TargetTakeover` | passes, 2,769,707 / 62 | passes, 1,406,892 / 61 |
| `TargetExpiry` | passes, 1,536,894 / 71 | passes, 1,672,888 / 71 |
| `TargetExpiryMute` | passes, 581,333 / 58 | passes, 634,994 / 58 |
| `TargetCapacity` | passes, 14,595,720 / 73 | passes, 8,611,333 / 73 |
| `TargetArrivals` | passes, 7,092,252 / 62 | passes, 4,851,577 / 62 |
| `TargetClose` | passes, 1,240,826 / 67 | passes, 1,005,969 / 67 |
| `TargetRefinement` | passes, 643,954 / 63 | passes, 562,309 / 63 |
| `LiveTarget` | passes, 30,376 / 36 | passes, 23,726 / 36 |
| `LiveTargetClose` | passes, 620,064 / 56 | passes, 501,908 / 56 |
| `TargetReleasedBlockBug` | deadlock, 235,235 / 31 | deadlock, 190,944 / 30 |
| `TargetCandBlockBug` | deadlock, 26 / 6 | deadlock, 26 / 6 |
| `BaseReleasedBlockBug`, `BaseCandBlockBug`, `BaseCandOwnBug` | as before | identical counts |
| the other 17 Bug configs | each fails its property | each fails the same property, 17 to 69,696 states |

The drops are the lapse wake leaving: with the old constants the new
spec gives the old counts exactly (`Target` 84,753 / 48, `TargetTakeover`
2,769,707 / 62); swapping only the lapse wake for the claim context gives
56,515 and 1,276,095; arming the candidate deadline at `Begin` with the
unbound recycle and the seal refusals adds the rest (64,789, 1,406,892).
The stall goroutine's `"sa"` states for a lapse are gone; the batch loop
reconciles from `"loop"` without leaving it.

#### Against base and 35.10

| Difference | Seen | 35.10 |
| --- | --- | --- |
| The takeover window closes at the batch loop's next step | `TargetRefinement` (stutter), `TargetGaugeBug` still fails (the window is one step, not zero) | #1 |
| ... except when the batch loop is the dispatcher blocked in the batch's `RequestRange`: the window lasts until that request's deadline recycles the connection (base: closed in the candidate's own hold; 35.10: the stall goroutine's lapse wake) | `TargetLapseBlockedBug` | new |
| A released blocked batch request is recycled at its deadline; base leaks the retry goroutine | `*ReleasedBlockBug`, `TargetReleasedBlock` | new (35.15 #3) |
| A candidate whose `RequestRange` blocks is recycled at its deadline; base hangs intake | `BaseCandBlockBug`, `TargetCandBlock` | new; reverses "the candidate timeout never recycles" |
| A candidate's deadline can pass after its `RequestRange` returned and before its bind; its connection is recycled though the peer answered | `TargetCandReturnedBug` | new |
| A direct start after `Seal` is refused; base begins it | `BaseBeginAfterCloseBug` | reverses "kept on purpose: F-C9" |
| An install after `Seal` is refused; base installs | `BaseInstallAfterCloseBug` | new |

`BaseRefined` does not separate the recycle differences: its `Shrink`
step allows a recycle beside a candidate discard, so the target's
candidate recycle maps to a base step base never takes in that state.

#### Findings

1. **The claim context alone does not bound the window to one step**
   (`TargetLapseBlockedBug`, depth 14): a continuation's retry blocks in
   `RequestRange` on the batch loop, a candidate claims that connection,
   and nothing listens: the loop is not at its select and `RequestRange`
   does not run under the claim context. The batch stays lapsed until the
   request's deadline (`KeepUnbound`) recycles the connection. Keeping
   35.10's lapse wake of the stall goroutine as well closes it in one step
   (`TargetLapseBothWake`). 35.5 still describes that wake
   (`Expired.Lapsed`, `Claim` waking `AwaitExpired`).
2. **"Has not returned" is not "unbound"** (`TargetCandReturnedBug`,
   depth 8): with the deadline armed at `Begin`, it can pass after
   `RequestRange` returned and before the bind takes the candidates lock;
   the expiry sees an unbound request and recycles a peer that answered.
   The check can only be on bound-ness; the rule should say so.
3. **`candidates.Close` loses a blocked candidate's deadline**
   (`TargetCandCloseBug`, depth 9): Close discards the request in flight
   (and its deadline), joins the expiry goroutine, then waits for intake,
   which is blocked in that `RequestRange`: deadlock. Passing fix
   (`CandCloseRecycle`, `TargetCandBlock`, `LiveTargetCandBlock`): Close
   recycles the connection of the unbound request it discards.


### Fork switch after Close (DESIGN-fetch-queue.md 35.20 #3)

A fork switch is now three steps for intake: `InTake` (the worker takes
the fork and validates it), `InReset` (the freshness check and the
rollback, one hold) and Install (`InReplace`, `InFlush`). "Closed" is
`cq.closed`, set by Close's first step in both modes (base's
`ls.closed`). `SwitchRefuse` places the refusal: `"none"` (base),
`"check"` (35.20 #3: in the rollback's hold, before it), `"split"` (the
check a step ahead of the rollback) and `"install"` (mutation). History:
`rbClose` (a rollback once closed), `rbDrop` (a rollback whose Install
then refused). Invariants `NoRollbackAfterClosed` and `RollbackInstalls`;
target pass configs take `"check"` and hold both.

`NoInstallAfterSealed` and Install's refusal after Seal (35.16 #10) are
kept. With the check before the rollback, a switch that passed it before
Close starts can still meet Seal between its rollback and its Install,
which then drops the fork (`TargetSealMidSwitchBug`). The target configs
therefore take the correction `SealAfterSwitch = TRUE`: Close's Seal
waits for a switch past its check to install. `TargetInstallAfterSealBug`
takes `SealAfterSwitch = FALSE` so that Install can still be reached
sealed and the mutation still fails `NoInstallAfterSealed`.

Not modelled: the pipeline `Switch` refusal (no `Switch` in this spec;
Net's switch is covered by its own `closed` gate, as for 35.16 #10), and
the shared Close deadline (35.20 #4: no timeouts here).

| Config | Result | Distinct states | Depth |
| --- | --- | --- | --- |
| `LedgerStateBlocksTargetRefuseAtInstallBug.cfg` | **fails** `RollbackInstalls` | 3,714 | 14 |
| `LedgerStateBlocksTargetSwitchSplitBug.cfg` | **fails** `NoRollbackAfterClosed` | 3,713 | 14 |
| `LedgerStateBlocksTargetSealMidSwitchBug.cfg` | **fails** `RollbackInstalls` | 7,867 | 16 |
| `LedgerStateBlocksBaseRollbackAfterCloseBug.cfg` | **fails** `NoRollbackAfterClosed` (expected difference) | 742 | 11 |

Every config with `ForkOn = TRUE` re-run, before (HEAD `548ffe1`) and
after. Configs with `ForkOn = FALSE` cannot reach the new steps.

| Config | Before | After |
| --- | --- | --- |
| `Base` | passes, 3,013,359 / 61 | passes, 3,211,529 / 62 |
| `TargetArrivals` | passes, 4,851,577 / 62 | passes, 5,336,465 / 64 |
| `TargetRefinement` | passes, 562,309 / 63 | passes, 591,205 / 64 |
| `TargetReleasedBlock` | passes, 2,852,838 / 71 | passes, 2,759,057 / 72 |
| `LiveTargetReleasedBlock` | passes, 867,346 / 59 | passes, 843,380 / 60 |
| `TargetInstallAfterSealBug` | fails `NoInstallAfterSealed`, 5,738 / 15 | the same, 8,208 / 16 |
| `BaseInstallAfterCloseBug` | fails `NoInstallAfterSealed`, 742 / 11 | the same, 1,150 / 12 |
| `InstallSplitBug` | fails `InstallAtomic`, 7,731 / 21 | the same, 9,487 / 22 |
| `TargetReleasedBlockBug` | deadlock, 190,944 / 30 | deadlock, 257,392 / 32 |
| `BaseReleasedBlockBug` | deadlock, 84,808 / 36 | deadlock, 93,920 / 37 |

The take step adds states and one step of depth. `TargetReleasedBlock`
and `LiveTargetReleasedBlock` drop because Seal now waits for a switch in
flight: with `SealAfterSwitch = FALSE` (and without the two new
invariants, which it fails) `TargetReleasedBlock` gives 2,978,416 / 72.

#### Findings

1. **The check must be serialised with Close's store of `closed`**
   (`TargetSwitchSplitBug`, depth 14): the worker's check passes, Close
   sets `closed`, then the rollback runs. Base's preflight runs under
   `rollbackMutex` and `ls.RLock`; Close stores `ls.closed` under
   `closeMu` (`ledger/state.go:3604`), so in base's lock layout the check
   and the store do not exclude each other. 35.20 #3 holds only if the
   check reads `closed` under a lock Close takes to set it.
2. **Seal between a switch's rollback and its Install drops the fork**
   (`TargetSealMidSwitchBug`, depth 16): a switch that passed the check
   before Close rolls back; Close discards the candidates and seals;
   Install refuses (35.16 #10). This is the outcome 35.20 #3 rejects for an
   Install-only refusal. Passing fix: Seal after the in-flight switch
   finishes (`SealAfterSwitch`), or Install does not refuse a switch that
   passed the check. With 35.20 #4's deadline, a Close that stops waiting
   reopens it; not modelled.

### Fork switch at shutdown (DESIGN-fetch-queue.md 35.21)

35.21 replaces the correction above. Close stores `closed` under
`rollbackMutex`, which a switch holds from its check through its
rollback, and Install no longer refuses after Seal.

- `InCheck` now runs for `"check"` as well as `"split"`; both refuse a
  switch whose check sees `closed`. `RollbackHeld` (intake at `"ir"`,
  between the check and the rollback) is the lock: with `"check"`,
  Close's first step waits while it is held. `"split"` is the same check
  without that wait (Close stores `closed` under base's `closeMu`).
- `SealAfterSwitch` is removed. `InstallRefuses` (new, mutation only)
  makes Install refuse once sealed; `SealRefuses` now covers only the
  direct start (35.16 #11).
- `NoInstallAfterSealed` is renamed `NoInstallAfterClosedCheck`: no
  switch whose check ran after Close started reaches Install. An install
  after Seal by a switch checked before Close is allowed. The old name
  would read as forbidding exactly that. History `instSealed` becomes
  `instLate`, set from the scratch flag `arg.ck`, which records `closed`
  at the check where nothing refuses on it (`"none"`, `"install"`).
- `TargetInstallAfterSealBug` is renamed `TargetSwitchUncheckedBug`: the
  target with `SwitchRefuse = "none"` (the check ignores Close). It must
  fail the narrowed invariant. `SealRefuses = FALSE` no longer reaches
  that invariant.

| Config | Result | Distinct states | Depth |
| --- | --- | --- | --- |
| `LedgerStateBlocksTargetSwitchSplitBug.cfg` | **fails** `NoRollbackAfterClosed` | 3,713 | 14 |
| `LedgerStateBlocksTargetSealMidSwitchBug.cfg` (`InstallRefuses = TRUE`) | **fails** `RollbackInstalls` | 10,855 | 17 |
| `LedgerStateBlocksTargetRefuseAtInstallBug.cfg` | **fails** `RollbackInstalls` | 3,714 | 14 |
| `LedgerStateBlocksTargetSwitchUncheckedBug.cfg` | **fails** `NoInstallAfterClosedCheck` | 3,714 | 14 |

Every config with `ForkOn = TRUE` re-run, before (HEAD `9cc52cd`, the
table above) and after:

| Config | Before | After |
| --- | --- | --- |
| `Base` | passes, 3,211,529 / 62 | passes, 3,211,529 / 62 |
| `TargetArrivals` | passes, 5,336,465 / 64 | passes, 5,821,353 / 66 |
| `TargetRefinement` | passes, 591,205 / 64 | passes, 620,101 / 65 |
| `TargetReleasedBlock` | passes, 2,759,057 / 72 | passes, 2,863,983 / 73 |
| `LiveTargetReleasedBlock` | passes, 843,380 / 60 | passes, 887,662 / 61 |
| `TargetSwitchSplitBug` | fails `NoRollbackAfterClosed`, 3,713 / 14 | the same, 3,713 / 14 |
| `TargetSealMidSwitchBug` | fails `RollbackInstalls`, 7,867 / 16 | the same, 10,855 / 17 |
| `TargetRefuseAtInstallBug` | fails `RollbackInstalls`, 3,714 / 14 | the same, 3,714 / 14 |
| `TargetInstallAfterSealBug` -> `TargetSwitchUncheckedBug` | fails `NoInstallAfterSealed`, 8,208 / 16 | fails `NoInstallAfterClosedCheck`, 3,714 / 14 |
| `BaseInstallAfterCloseBug` | fails `NoInstallAfterSealed`, 1,150 / 12 | fails `NoInstallAfterClosedCheck`, 1,150 / 12 |
| `BaseRollbackAfterCloseBug` | fails `NoRollbackAfterClosed`, 742 / 11 | the same, 742 / 11 |
| `InstallSplitBug` | fails `InstallAtomic`, 9,487 / 22 | the same, 11,568 / 23 |
| `TargetReleasedBlockBug` | deadlock, 257,392 / 32 | deadlock, 292,804 / 33 |
| `BaseReleasedBlockBug` | deadlock, 93,920 / 37 | deadlock, 93,920 / 37 |

Base configs are unchanged: base takes `"none"` and has no separate
check step. The target grows from the separate check step (one step of
depth) and from dropping the Seal wait. A switch now installs after
Seal. Close's intake stop (`k3`) still waits for intake to be idle, so
the install finishes before `Pump.Close`. 35.20 #4's shared deadline,
which could stop that wait, is not modelled.

## Concurrent fork switches as the code runs them

The fork-candidate and intake models assumed a serial fork loop
(`OneSwitchAtATime` in the pull configs and in `TakeRefuse` and
`TakeSlotsOne`). The code (dingo ledgerstate-refactor `c86ed268f`) is
option (ii) with a goroutine per taken candidate: `runForkLoop`
(`fork_switch.go:103-129`) takes the oldest fetched candidate and runs
`fork.Switcher.Switch` on an errgroup goroutine; `Park` appends to a FIFO
(`batches/take.go:99-107`); `DiscardCandidate` drops the requested slot
only (`batches/forget.go:143-163`). Validations overlap
(`TestConcurrentSwitchesBothValidate`) and may overtake one another
(`TestForkCandidatesOvertake`). What serialises them is the switch body,
`switchForkCandidate` (`fork_candidate.go:250-334`), which holds CS from
the tip check (259) to the end of the install (282) and the drain, and
within it `rollbackChainAndStateDeferredIf` (`state.go:5354-5365`), which
runs the preflight (tip and generation) and the truncation in one
`rollbackMutex` hold.

### ForkCandidates

- The switch is three steps: `Enter` (validation done, CS taken, the tip
  check), `Rollback` (the preflight and the rollback, one `rollbackMutex`
  hold; the tip moves to the ancestor) and `Install` (the install and
  the drain; the tip moves to the fork's; CS released). `at` records
  where each candidate's switch is and `cs` which switch holds CS. A
  request, a reset, the hold's discard and a close handler run under CS
  in the code, so they wait while a switch holds it; a tip move (any
  chain change, block-fetch adds included) and a generation move do not.
- `OneSwitchAtATime` is kept as the property of the one-Switcher options
  (`Pull`, `TakeRefuse`, `TakeSlotsOne`) and run against the code as a
  Bug config, `TakeSlotsConcurrentBug`. What the code guarantees replaces
  it in every passing config: `SwitchesSerial` (at most one switch is
  between its tip check and the end of its install) and
  `NoInterleavedRollback` (no switch rolls back while another is between
  its rollback and its install). Teeth: `SwitchLock = "none"` (no CS in
  the switch) fails both (`TakeSlotsNoLockBug`,
  `TakeSlotsNoLockRollbackBug`: candidate 1 rolls back; a request on the
  new tip, taken and validated, rolls back before 1 installs). Without CS
  the preflight alone still keeps every switch fresh
  (`TakeSlotsNoLockStale` passes `NoStaleSwitch`): CS buys the ordering
  of rollback and install, not freshness.
- `ParkIntoEmpty` now reads as the FIFO: a park queues the candidate
  behind every one still waiting (in a one-slot window, the slot was
  empty). The old single-slot assumption is `OneFetched`, which the code
  fails (`TakeSlotsOneFetchedBug`); `Window = "oneslot"` (option (ii) with
  one fetched slot, mutation) fails the new reading (`TakeOneSlotParkBug`).
- `NoOvertake`: the code configs (`TakeSlots`, `TakeSlotsFixed`,
  `TakeSlotsShutdown`) model base's overtake and do not check it;
  `TakeSlotsOvertakeBug` is the witness `TestForkCandidatesOvertake`
  pins. It stays in `Pull` and `TakeSlotsOne`, which describe the
  one-Switcher options.
- `NoTail`: DESIGN-fetch-queue.md 35.18 commit 7 keeps base's request
  rules in `candidates.Queue` and plans `TestRequestExtensionBecomesTail`
  among them; the code keeps the tail today (`fork_candidate.go:121-127`).
  So the target keeps tails. `NoTail` was only ever a witness, checked
  as a passing invariant in `Pull` alone, so it does not change;
  `TakeSlotsTailBug` is the new witness that the code has tails.

### 35.21 with concurrent switches

`Env` gains `"shut"`: `LedgerState.Close` stores `closed`, discards the
requested slot and drops the untaken candidates (`state.go:3419-3428`);
after it nothing is parked or taken. `Shutdown` places a switch's refusal
once closed: `"none"` (the code), `"check"` (35.21 #1: the preflight;
Install never refuses, 35.21 #2), `"install"` (mutation).
`PumpCloseWaits` says whether `Pump.Close` waits for CS: `"none"` (the
code: right after the store) or `"cs"`. Close's store is a step of its
own and `Rollback` is one step, so the store never falls inside a
preflight-and-rollback hold, which is what storing it under
`rollbackMutex` gives.

`TakeSlotsShutdown` (35.21, `PumpCloseWaits = "cs"`) passes
`NoRollbackAfterClosed`, `RollbackInstalls`, `NoInstallAfterClosedCheck`
and `NoInstallAfterPumpClose` with two switches in flight: 35.21 #1 and
#2 hold with concurrent switches. Each has teeth: the code today fails
`NoRollbackAfterClosed` and `NoInstallAfterClosedCheck`
(`TakeSlotsShutdownRollbackBug`, `TakeSlotsShutdownUncheckedBug`), and a
refusal at Install fails `RollbackInstalls`
(`TakeSlotsShutdownInstallBug`).

#### Finding: 35.21 #4's premise needs "intake idle" to mean the CS lock

35.21 #4 says a switch may install after Seal, safe only because Close
waits for intake to go idle before `Pump.Close`. In LedgerStateBlocks the
switch runs on the intake goroutine (`in`), so `k3`'s wait for `in` to be
idle covers it. In the code the switch runs on a fork-loop goroutine, and
`Pump.Close` (`state.go:3428`) runs right after the store, long before the
fork loop is joined (3574). `TakeSlotsShutdownPumpBug` (35.21's preflight
check, `Pump.Close` not waiting) fails `NoInstallAfterPumpClose` in 9
states: candidate 1 is requested, fetched, taken, enters, passes its
preflight and rolls back; Close stores `closed` (no rollback hold is
open) and closes the pump; candidate 1 installs. The premise holds
(`TakeSlotsShutdown`) only if Close waits for every switch past its tip
check, that is for the CS lock (or the fork loop's join) rather than for
the chain-sync subscriber to be at rest. That is a constraint on how the
commit that adds the shared Close deadline (35.20 #4) reads "intake
idle", not a contradiction of 35.21 #1-#2.

### Intake

`Fork = "slots"` is the code: a request is always accepted into the
requested slot, the terminal event appends to the fetched FIFO
(`cand.fe`), a reset or close discards the requested slot only, and two
switch goroutines (`fk`, `fk2`; two candidates in all) take and switch.
The pull configs stay as the M5 design they were written for and are
labelled superseded. New configs: `TargetSlots`, `TargetSlotsFixed`
(`SwitchesSerial`, `NoStaleSwitch`, and `FetchedKept`, the FIFO's
`CandidateNotLost`), `LiveTargetSlots` (`FetchedEventuallyTaken`, now
also "the FIFO empties"), and the Bug configs `TargetSlotsSerialBug`
(the serial loop against the code: fails `OneSwitchAtATime`),
`TargetSlotsHoldBug` and `TargetSlotsClosedActionBug` (F-C7 and F-C8
kept by the code). In Intake the switch is one CS step, so
`SwitchesSerial` follows from `TakeCS`; its teeth are in
ForkCandidates. Intake still does not track candidate ids, so it does
not show overtaking.

### Results

TLC 2.19 through `heavy-run`, on a scratch copy of the spec directory:
passing configs with 8 workers, Bug configs with 1 (shortest trace).
Every ForkCandidates and Intake config was re-run before (HEAD
`b398c11`) and after; LedgerStateBlocks and LedgerStateNet do not
instance either module, so the change cannot reach them. Each cell is
the verdict, distinct states and depth (for a failure, the trace
length). Every Intake config that existed before keeps its verdict and
exact count: `cand.fe` is constant outside `"slots"`. ForkCandidates
counts grow from the three-step switch; every verdict is unchanged.
`TakeSlotsNoLockStale` with all five environment steps passes at
32,823,284 states, past the run's 20M cap, so the config keeps only the
tip and generation moves.

| Config | Before (`b398c11`) | After |
| --- | --- | --- |
| `ForkCandidatesBase` | passes, 1,900,808 / 19 | passes, 4,870,380 / 25 |
| `ForkCandidatesBaseClosedActionBug` | fails `NoActionAfterClose`, 768 / 5 | fails `NoActionAfterClose`, 12,651 / 7 |
| `ForkCandidatesBaseConcurrentBug` | fails `OneSwitchAtATime`, 680 / 5 | fails `OneSwitchAtATime`, 684 / 5 |
| `ForkCandidatesBaseFixed` | passes, 1,350,132 / 19 | passes, 2,738,676 / 25 |
| `ForkCandidatesBaseGuardNoGenBug` | fails `NoStaleSwitch`, 752 / 5 | fails `NoStaleSwitch`, 3,140 / 6 |
| `ForkCandidatesBaseHoldBug` | fails `HoldDrains`, 3,290 / 6 | fails `HoldDrains`, 44,189 / 8 |
| `ForkCandidatesBaseOvertakeBug` | fails `NoOvertake`, 2,886 / 6 | fails `NoOvertake`, 39,683 / 8 |
| `ForkCandidatesBaseReplaceBug` | fails `NoReplace`, 14 / 3 | fails `NoReplace`, 14 / 3 |
| `ForkCandidatesBaseTailBug` | fails `NoTail`, 16 / 3 | fails `NoTail`, 16 / 3 |
| `ForkCandidatesPull` | passes, 965,184 / 21 | passes, 1,843,656 / 27 |
| `ForkCandidatesPullBug` | fails `BaseRefined`, 14 / 3 | fails `BaseRefined`, 14 / 3 |
| `ForkCandidatesPullRefusalBug` | fails `NoRefusal`, 14 / 3 | fails `NoRefusal`, 14 / 3 |
| `ForkCandidatesTakeInflight` | passes, 3,191,516 / 22 | passes, 7,423,908 / 28 |
| `ForkCandidatesTakeInflightBug` | fails `BaseRefined`, 134 / 4 | fails `BaseRefined`, 134 / 4 |
| `ForkCandidatesTakeInflightLostBug` | fails `NotLostToRequest`, 134 / 4 | fails `NotLostToRequest`, 134 / 4 |
| `ForkCandidatesTakeOneSlotParkBug` | new | fails `ParkIntoEmpty`, 684 / 5 |
| `ForkCandidatesTakeRefuse` | passes, 2,935,284 / 24 | passes, 5,654,636 / 30 |
| `ForkCandidatesTakeRefuseBug` | fails `BaseRefined`, 134 / 4 | fails `BaseRefined`, 134 / 4 |
| `ForkCandidatesTakeRefuseManyBug` | fails `BaseRefined`, 134 / 4 | fails `BaseRefined`, 134 / 4 |
| `ForkCandidatesTakeSlots` | passes, 4,177,592 / 22 | passes, 8,486,536 / 28 |
| `ForkCandidatesTakeSlotsClosedActionBug` | fails `NoActionAfterClose`, 3,169 / 6 | fails `NoActionAfterClose`, 42,484 / 8 |
| `ForkCandidatesTakeSlotsConcurrentBug` | new | fails `OneSwitchAtATime`, 11,249 / 7 |
| `ForkCandidatesTakeSlotsDiscardBug` | fails `BaseRefined`, 143 / 4 | fails `BaseRefined`, 143 / 4 |
| `ForkCandidatesTakeSlotsFixed` | passes, 3,267,836 / 22 | passes, 5,329,372 / 28 |
| `ForkCandidatesTakeSlotsGuardNoGenBug` | fails `NoStaleSwitch`, 3,153 / 6 | fails `NoStaleSwitch`, 12,107 / 7 |
| `ForkCandidatesTakeSlotsHoldBug` | fails `HoldDrains`, 12,260 / 7 | fails `HoldDrains`, 126,478 / 9 |
| `ForkCandidatesTakeSlotsNoLockBug` | new | fails `SwitchesSerial`, 120,006 / 9 |
| `ForkCandidatesTakeSlotsNoLockRollbackBug` | new | fails `NoInterleavedRollback`, 694,437 / 11 |
| `ForkCandidatesTakeSlotsNoLockStale` | new | passes, 1,652,946 / 24 |
| `ForkCandidatesTakeSlotsOne` | passes, 2,276,744 / 22 | passes, 3,435,640 / 28 |
| `ForkCandidatesTakeSlotsOneFetchedBug` | new | fails `OneFetched`, 684 / 5 |
| `ForkCandidatesTakeSlotsOvertakeBug` | fails `NoOvertake`, 39,012 / 8 | fails `NoOvertake`, 297,580 / 10 |
| `ForkCandidatesTakeSlotsShutdown` | new | passes, 16,520,852 / 30 |
| `ForkCandidatesTakeSlotsShutdownInstallBug` | new | fails `RollbackInstalls`, 48,312 / 8 |
| `ForkCandidatesTakeSlotsShutdownPumpBug` | new | fails `NoInstallAfterPumpClose`, 142,256 / 9 |
| `ForkCandidatesTakeSlotsShutdownRollbackBug` | new | fails `NoRollbackAfterClosed`, 14,342 / 7 |
| `ForkCandidatesTakeSlotsShutdownUncheckedBug` | new | fails `NoInstallAfterClosedCheck`, 48,321 / 8 |
| `ForkCandidatesTakeSlotsTailBug` | new | fails `NoTail`, 16 / 3 |
| `IntakeCurrent` | passes, 9,728,365 / 33 | passes, 9,728,365 / 33 |
| `IntakeCurrentClosedActionBug` | fails `NoActionAfterClose`, 2,739 / 8 | fails `NoActionAfterClose`, 2,739 / 8 |
| `IntakeCurrentDeferBug` | fails `SessionExclusive`, 14,661 / 9 | fails `SessionExclusive`, 14,661 / 9 |
| `IntakeCurrentForgetBug` | fails `ClosedClean`, 14,508 / 9 | fails `ClosedClean`, 14,508 / 9 |
| `IntakeCurrentHoldBug` | fails `HoldDrains`, 2,708,896 / 14 | fails `HoldDrains`, 2,708,896 / 14 |
| `IntakeCurrentHoldPreBug` | fails `NoAdmitWhileFlagged`, 2,444,224 / 13 | fails `NoAdmitWhileFlagged`, 2,444,224 / 13 |
| `IntakeCurrentOrder` | passes, 12 / 9 | passes, 12 / 9 |
| `IntakeCurrentReset` | passes, 6,968,512 / 33 | passes, 6,968,512 / 33 |
| `IntakeCurrentResidueBug` | fails `NoResidue`, 11,144 / 8 | fails `NoResidue`, 11,144 / 8 |
| `IntakeCurrentSites` | passes, 10,179,388 / 30 | passes, 10,179,388 / 30 |
| `IntakeLiveTargetPull` | passes, 3,030,269 / 28 | passes, 3,030,269 / 28 |
| `IntakeLiveTargetSlots` | new | passes, 6,502,535 / 28 |
| `IntakeTarget` | passes, 9,728,365 / 33 | passes, 9,728,365 / 33 |
| `IntakeTargetCandidateOverwriteBug` | fails `CandidateNotLost`, 8 / 4 | fails `CandidateNotLost`, 8 / 4 |
| `IntakeTargetFixed` | passes, 18,150,449 / 38 | passes, 18,150,449 / 38 |
| `IntakeTargetGuardNoGenBug` | fails `NoStaleSwitch`, 33 / 7 | fails `NoStaleSwitch`, 33 / 7 |
| `IntakeTargetHoldBug` | fails `HoldDrains`, 2,708,896 / 14 | fails `HoldDrains`, 2,708,896 / 14 |
| `IntakeTargetOrder` | passes, 12 / 9 | passes, 12 / 9 |
| `IntakeTargetOwed` | passes, 303,697 / 28 | passes, 303,697 / 28 |
| `IntakeTargetPull` | passes, 3,562,461 / 29 | passes, 3,562,461 / 29 |
| `IntakeTargetPullClosedActionBug` | fails `NoActionAfterClose`, 19,515 / 10 | fails `NoActionAfterClose`, 19,515 / 10 |
| `IntakeTargetPullFixed` | passes, 212,244 / 27 | passes, 212,244 / 27 |
| `IntakeTargetPullHoldBug` | fails `HoldDrains`, 240 / 9 | fails `HoldDrains`, 240 / 9 |
| `IntakeTargetReset` | passes, 6,968,512 / 33 | passes, 6,968,512 / 33 |
| `IntakeTargetSites` | passes, 10,179,388 / 30 | passes, 10,179,388 / 30 |
| `IntakeTargetSlots` | new | passes, 7,666,701 / 29 |
| `IntakeTargetSlotsClosedActionBug` | new | fails `NoActionAfterClose`, 33,730 / 10 |
| `IntakeTargetSlotsFixed` | new | passes, 455,476 / 27 |
| `IntakeTargetSlotsHoldBug` | new | fails `HoldDrains`, 417 / 9 |
| `IntakeTargetSlotsSerialBug` | new | fails `OneSwitchAtATime`, 90 / 7 |
| `IntakeTargetTwoTakersBug` | fails `OneSwitchAtATime`, 75 / 7 | fails `OneSwitchAtATime`, 75 / 7 |

## Alternative requests (DESIGN-fetch-queue.md 35.29)

The near-tip "shadow", renamed "alternative": at the primary's bind, one
request for the batch's range on another peer. Modelled in
`LedgerStateBlocks.tla` ([T6]) against Dingo `4fc04b5c3`: dispatch
`chainsync.go` 7187-7315, promotion 10432-10443 (`PromoteShadow`),
`fetch_deps.go` `beginShadowRequest`, `requests/table.go`
`BeginUnderCurrent`, `candidates/request.go` `matches`.

### What the model adds

| Code or design | Model |
| --- | --- |
| which peer takes the alternative | `AltRule`: `"idle"` (35.29: no claim, no outstanding request, own Batches claim; widened by 35.30, below; 35.29's rule is now `"narrow"`), `"base"` (the code: `Claim(Batches)`, else `BeginUnderCurrent` under the candidate's claim, `pm.shu`), `"claim"` (mutation: `Claim(Batches)` only, no idle check) |
| blocks deduplicated by hash (`Blocks.NoteHash`) | each answer carries `h`, its range (only with `Shadow`); `Hold` drops a copy already held. `AltDedupe`: `"batch"` compares with the same batch's tickets, `"buffer"` with every held block (mutation), `"none"` (mutation) |
| alternative's range end first: `PromoteShadow`, batch completes | target `Done`: flush both tickets' blocks, end the alternative, mark the primary `rs` (reserved, deadline off), keep its Batches claim |
| losing primary reserved until its terminal event or close | `SubPump`: a reserved request's terminal event ends it and frees the claim once idle; `PumpFg` drops it |
| the pump abandons both tickets at teardown | `TearT` drops the alternative whatever claim it began under; claims end only once idle (`Free`) |
| candidate `release` only when nothing is outstanding | `DiscT` and the candidate's settle free a C claim only when idle |
| `request.matches`: a candidate with no ID matches any event on its connection | `CandEff` matches a claimed, not begun candidate (`ph = "cl"`); a non-own terminal event of a live C request is settled (ended, claim freed if idle) |

Base mode keeps the earlier shadow (its end only ends it): promoting there
needs base's candidate drain wait, which base mode does not model.
Not modelled: trying a second peer after a failed dispatch (one attempt per
batch); the alternative on the stalled connection; three or more peers.

New invariants: `AltOnlyIdle`, `AltNotDraining`, `AltRoutesToPump`,
`CandNotDelayed`, `CandClaimKept`, `NoOrphanClaim`, `NoDoubleApply`,
`PromotionApplies`, `LateDropped`, `ReservedShape`; liveness
`CandBegins`. `OneLiveRequest` admits a reserved primary and an
alternative under a candidate's claim.

### Results

TLC 2.19 through `heavy-run`; pass configs 12 workers, Bug configs 1.

| Config | Verdict | Distinct | Depth / trace |
| --- | --- | --- | --- |
| `TargetAlt` | passes | 1,295,573 | 65 |
| `TargetAltClose` | passes | 848,079 | 56 |
| `LiveTargetAlt` (`CandBegins`, `LapseSeen`) | passes | 283,941 | 48 |
| `TargetAltBusyBug` (`"claim"`) | **fails** `AltOnlyIdle` | 10,977 | 19 |
| `TargetAltBaseRouteBug` (`"base"`) | **fails** `AltRoutesToPump` | 8,831 | 17 |
| `TargetAltBaseDelayBug` (`"base"`) | **fails** `CandNotDelayed` | 2,378 | 14 |
| `TargetAltBaseOrphanBug` (`"base"`) | **fails** `NoOrphanClaim` | 9,654 | 18 |
| `LiveTargetAltBaseBug` (`"base"`) | **fails** `CandBegins` | 384,200 | 40 |
| `TargetAltDedupeBug` (`"none"`) | **fails** `NoDoubleApply` | 5,778 | 17 |
| `TargetAltDedupeBufferBug` (`"buffer"`) | **fails** `PromotionApplies` | 53,963 | 25 |
| `TargetAltDrainingBug` (`"idle"`, probe; now `"narrow"`) | **fails** `AltNotDraining` | 1,699 | 14 |

`"base"` with every other invariant of `TargetAlt` (less `AltOnlyIdle`,
`AltRoutesToPump`, `CandNotDelayed`, `RouteMatchesBase`, `NoOrphanClaim`)
passes at 2,104,939 states.

Every existing Blocks config keeps its verdict (Bug configs re-run at
`c97a8f0` and after, each on its named property). Pass counts:

| Config | Before (`c97a8f0`) | After |
| --- | --- | --- |
| `Base` | 3,211,529 / 62 | 3,392,139 / 62 |
| `TargetTakeover` | 1,406,892 / 61 | 1,333,630 / 58 |
| `TargetCapacity` | 8,611,333 / 73 | 8,559,948 / 67 |
| `TargetRefinement` | 620,101 / 65 | 649,980 / 65 |
| `TargetArrivals` | 5,821,353 / 66 | 5,824,113 / 66 |
| the other eleven | unchanged | unchanged |

The first four have `Shadow = TRUE` (hashes, dedupe, promotion).
`TargetArrivals` (no shadow) gains 2,760 states from `matches` on a
claimed, not begun candidate: the subscriber holds an event of a released
unbound batch request routed C, and the next candidate on that connection
takes it as its own (the kept-on-purpose `CandOwnEvents` class, now
reachable before the candidate begins, as in the code).

### Findings

1. **`"idle"` is sound** for every invariant above and the existing ones,
   with promotion, the reserved primary meeting the next batch (two
   ranges), Close and a recycle in flight. A candidate that claims always
   begins (`CandBegins`); the alternative never delays it
   (`CandNotDelayed`) and none of its events reach the candidate queue or
   the reverse (`AltRoutesToPump`).
2. **What `"base"` (BeginUnderCurrent) costs**, each with a shortest
   trace: the alternative's events are routed to the candidate queue, so
   it never completes for the batch (17 steps); a later candidate on that
   peer waits in AwaitIdle on it (14); a claimed candidate takes the
   alternative's block and range end as its own and never begins
   (`CandBegins`, 40); the candidate's claim outlives the candidate when
   the batch abandons the alternative, so no batch can claim the peer
   until a candidate or close ends it (18).
3. **Dedupe must be per batch.** Compared with every held block, a late
   block of a torn-down batch (held with no pump lock, never flushable)
   makes the retried batch drop its own copy: the promoted alternative
   completes with nothing applied (25 steps). Comparing within the
   primary's and the alternative's tickets passes.
4. **35.29's 35.10 row is wider than its rule.** "A peer draining a
   released request is not given the alternative" is not implied by "no
   claim and no outstanding request": released requests leave the
   outstanding set, so a peer whose released request is still in flight
   or still answering is idle and takes the alternative (14 steps). The
   model's pump checks currency by request ID, so it shows no harm; the
   table routes an event that arrives before its bind by the oldest
   unbound request, so a released request's early event can be taken as
   the alternative's. Either widen idle to "no claim, no outstanding,
   unbound or released-undrained request", or drop that clause from the
   row.
5. **Not in 35.29.** A candidate claiming the alternative's peer lapses
   the alternative's Batches claim, and `Lapsed` then tears the whole
   batch down, primary included (as before this change). 35.29 does not
   say whether losing the alternative should only drop it.

## Alternative requests: 35.30 follow-ups

DESIGN-fetch-queue.md 35.30 amends 35.29 from the findings above. The
model at `cba7c45` is the "before" column.

### What the model adds

| 35.30 | Model |
| --- | --- |
| #1 idle also excludes a released request still undrained | the table keeps `dr` (released, terminal event not yet handled) and `du` (released or ended before its bind, dispatch not yet returned), only with `TrackDr` (target, `Shadow`, `AltRule` `"idle"` or `"released"`); `Drop` adds, the handled terminal event (`Drained`), `Ended` and `Forget` remove, `Bound` moves a `du` entry ended by another ID to `dr`. `AltOk` skips a peer with either |
| #1, the gap below | `"idle"` also keeps a candidate request ended before its bind, by another request's terminal event (the `CandOwnEvents` class), undrained: in `du` with the ending ID until its bind, then in `dr` until its own terminal event. `"released"` is 35.30 as worded (mutation) |
| #2 dedupe per batch | unchanged: `AltDedupe = "batch"`; `"buffer"`, `"none"` stay mutations |
| #3 losing the alternative drops only it | `Lapsed` is the primary's claim only (`AltLapse = "batch"` keeps base's whole-batch teardown, mutation). `Rec` drops a lapsed alternative (`AltLapsed`): its ticket released, the claim left to the candidate, `pm.al` set; with `"alt"` the blocks it already delivered are re-tagged to the primary, with `"altdrop"` (mutation) they are left unflushable |
| #4 range end matched by ticket | `AltEndBy = "ticket"`; `"conn"` (mutation) takes any live Batches request's range end on the primary's or the alternative's connection as theirs, alternative if on `pm.sh` |
| refinement | `ObsNext` gains the 35.30 #3 difference (a candidate on `pm.sh` drops only the alternative); the mapping hides a lapsed alternative's request and a reserved losing primary |

`AltNotDraining`'s ground truth (`Draining`) counted a dispatch whose
`RequestRange` had returned and whose answers were all consumed, its bind
still pending, as draining; it now counts a `RequestRange` that has not
returned, queued answers, the subscriber holding an event, and `zom`.

New property: `AltLapseKeepsBatch`, reconcile never tears the batch down
for the alternative's lapse alone (`hist.altTear`), and a batch whose
alternative lapsed completes on its primary with its range applied
(`hist.altEmpty`). `TargetAlt` and `TargetAltClose` now also check it and
`AltNotDraining`.

### Results

TLC 2.19 through `heavy-run`; pass configs 12-14 workers, Bug configs 1.

| Config | Before (`cba7c45`) | After |
| --- | --- | --- |
| `TargetAlt` | passes, 1,295,573 / 65 | passes, 810,335 / 65 |
| `TargetAltClose` | passes, 848,079 / 56 | passes, 545,065 / 56 |
| `LiveTargetAlt` (`CandBegins`, `LapseSeen`) | passes, 283,941 / 48 | passes, 195,582 / 48 |
| `TargetRefinementAlt` (new: alternatives begun) | - | passes, 2,315,650 / 70 |
| `TargetAltDrainingBug` (`"narrow"`) | fails `AltNotDraining`, 1,699 / 14 | fails `AltNotDraining`, 1,625 / 14 |
| `TargetAltEndedEarlyBug` (new, `"released"`) | - | fails `AltNotDraining`, 499,433 / 42 |
| `TargetAltLapseBatchBug` (new, `AltLapse = "batch"`) | - | fails `AltLapseKeepsBatch`, 133 / 10 |
| `TargetAltLapseDropBug` (new, `"altdrop"`) | - | fails `AltLapseKeepsBatch`, 10,364 / 19 |
| `TargetAltEndByConnBug` (new, `"conn"` with `"claim"`) | - | fails `LateDropped`, 32,389 / 23 |
| `TargetAltBusyBug` | fails `AltOnlyIdle`, 10,977 / 19 | fails `AltOnlyIdle`, 10,728 / 19 |
| `TargetAltBaseRouteBug` | fails `AltRoutesToPump`, 8,831 / 17 | fails `AltRoutesToPump`, 8,537 / 17 |
| `TargetAltBaseDelayBug` | fails `CandNotDelayed`, 2,378 / 14 | fails `CandNotDelayed`, 2,289 / 14 |
| `TargetAltBaseOrphanBug` | fails `NoOrphanClaim`, 9,654 / 18 | fails `NoOrphanClaim`, 9,315 / 18 |
| `LiveTargetAltBaseBug` | fails `CandBegins`, 384,200 / 40 | fails `CandBegins`, 414,655 / 40 |
| `TargetAltDedupeBug` | fails `NoDoubleApply`, 5,778 / 17 | fails `NoDoubleApply`, 5,509 / 17 |
| `TargetAltDedupeBufferBug` | fails `PromotionApplies`, 53,963 / 25 | fails `PromotionApplies`, 69,084 / 27 |
| `Base` | 3,392,139 / 62 | 3,392,139 / 62 |
| `TargetTakeover` | 1,333,630 / 58 | 1,051,143 / 59 |
| `TargetCapacity` | 8,559,948 / 67 | 5,255,399 / 67 |
| `TargetRefinement` | 649,980 / 65 | 661,833 / 65 |
| `TargetArrivals` (no shadow, spot check) | 5,824,113 / 66 | 5,824,113 / 66 |

`TargetAlt` with `AltEndBy = "conn"` passes at the same 810,335 states:
under `"idle"` a reserved primary's connection is never idle, so it never
becomes the next batch's alternative and matching by connection is
unreachable. With `AltRule = "idle"`, `TargetAltDrainingBug` passes
`AltNotDraining`. `TargetRefinementAlt` without the new `ObsNext` case
fails `BaseRefined` in 9 steps. A probe reaches a batch whose alternative
lapsed processing its primary's range end with a block held (14 steps).
`TargetRefinement` never begins an alternative (its other connection is
the stalled one), so before this change no refinement config checked
promotion or 35.30 #3. The four refinement Bug configs and the non-shadow
configs are unchanged in behaviour (every change is guarded by `Shadow`
or an alternative on the batch).

### Findings

1. **35.30 as decided is sound** in the model with one widening of #1
   (finding 2): dedupe per batch, the alternative's lapse dropping only
   the alternative, and matching the range end by ticket pass every
   invariant above, `CandBegins`, `LapseSeen`, Close, Forget and the
   refinement with alternatives.
2. **35.30 #1 as worded is not enough** (`TargetAltEndedEarlyBug`, 42
   steps). A released alternative's block and range end, arriving before
   the next candidate on that peer binds, match that candidate
   (`CandOwnEvents`, kept on purpose); the candidate ends on them. It was
   never released, so nothing tracks its own answers, still queued, and
   the next batch's alternative is begun there. The table cannot tell
   whose event ended an unbound request until the bind; the model keeps
   such a request undrained until its bind, and then until its own
   terminal event if another ID ended it.
3. **#3 needs the alternative's delivered blocks kept**
   (`TargetAltLapseDropBug`, 19 steps). Dedupe keeps the first copy; if
   the alternative's block came first, the primary's was dropped. Release
   the alternative's ticket with its blocks and the batch ends on its
   primary with nothing applied, a resync owed. The model keeps them as
   the primary's.
4. **#4 is unreachable under `"idle"`**; with the alternative taken where
   `Claim(Batches)` is granted (`"claim"`), the reserved primary's
   connection becomes the next batch's alternative and its late range end
   is taken as the alternative's (`TargetAltEndByConnBug`, 23 steps).


## Block fetch as one state machine (DESIGN-state-pattern.md 9)

`LedgerStateBlockFetch.tla` re-cuts `LedgerStateBlocks.tla` to the adopted
pattern; `LedgerStateBlockFetchRefinement.tla` checks it against base.
`LedgerStateBlocks` and its configs are unchanged and stay the comparison.
No machine exists in code yet (Dingo `ledgerstate-refactor` at
`8a7cac626` still has `requests.Table`, `batches.Pump`, `candidates.Queue`
behind `blockfetch.Client`), so the actions name the design.

### What the model holds

- One coordinator step per input, under the one lock: `rq`
  (`requests.Machine`), `bt` (`batches.Machine`) and `cd`
  (`candidates.Machine`) change together. Children's effects on each other
  are sibling calls inside the step: a candidate's `Claim` lapses the batch
  in the claim's own step, a batch's end/fail/drop ends its tickets, the
  routing (`Owner`) is read inside the step.
- Each coordinator effect is a pending item of the caller that stepped it
  (`fx[p]`), performed as its own later step; an acknowledged effect's
  result is that caller's next input (`todo[p]`). `Perform` picks how the
  shell runs a step's effects: `"rounds"` (8.4 `run`), `"depth"` (each
  result stepped as soon as it returns), `"locked"` (comparison: no other
  caller steps while one performs).
- Callers: intake (`in`: Headers, Fetch, Request, Forget, the replay slot),
  the subscriber (`sub`), the batch loop (`fw`), the timer and deadline
  driver (`tm`: `Expire` with the time as input), the fork loop (`fk`:
  Take, preflight, chain rollback, Reset, Install; holds chainsyncMutex
  from Take until Install's effects are performed), the capacity waiter
  (`wt`, reads the published reading) and Close (`cl`).
- Deadlines are machine state: the primary's (`bt.pdl`), each orphan's
  (`bt.orph`, #7026), the candidate's (`cd.rq.dl`, armed at begin and at
  bind, #7027).
- `act` records each step (`{"input": ...}`, `{"perform": ...}`,
  `{"shell": ...}`, `{"env": ...}`) for trace export; it is write-only and
  every exhaustive config sets `VIEW vw` (all variables but `act`), so state
  counts are those of the model without it.

| Effect | Class | Receiver in the model | Config that removes the class |
| --- | --- | --- | --- |
| `SendRange` | acknowledged: `Bound` / `RequestFailed`; the alternative only at the primary's `Bound` | peer queue `srv`; a closed connection fails it, a blocking stall holds it until recycled | `AltBeforeBindBug`, `RefinementBeforeBindBug` |
| `InsertBlocks` | acknowledged: `Inserted`, one in flight; stamp checked with the write | `ch` (generation, applied hashes, last sequence) | `InsertNoAckBug`, `InsertNoAckOrderBug`; pin: `InsertNoPinBug` |
| `RecycleConn` | idempotent (a set) | `env.rcq` | duplicates are no-ops by construction |
| `Resync` | idempotent, commutative (a count) | `env.rsy` | - |
| `WakeLoop` | idempotent (a flag), notify | `env.wake`; the loop reads the view | `ContNotLost` |
| `PublishCapacity` | versioned by the view's version, `2 * ends + busy` | `cap` | `CapEndsBug` (end count only), `CapNoneBug` |
| `OfferReplay` | versioned by generation, checked again at use | `rp`, taken by intake | `ReplayStaleBug` |
| `ForkReady` | notify-only | `env.frk`; the fork loop reads `cd.fe` | `ForkNotLost` |

Not an effect: the candidate's wait for an idle connection (intake waits on
the view; it is never needed, finding 3) and the chain rollback (chain I/O by
the fork loop, outside the machines; it is why the insert pin and the
replay's use-time check exist).

New or restated properties: `NoRunOnLapsedClaim` (replaces
`NoStepOnLapsedClaim`, now a state invariant), `InsertOrdered`,
`OneInsertInFlight`, `ReadingNewest`, `ReadingSettles`,
`StaleReplayIgnored`, `HeldNotRefetched`, `OneLiveUnboundPerConn`,
`ContNotLost`, `ForkNotLost`, `NoLiveTicketOnDeadConn`,
`NoInstallAfterPumpClose`, `CandNeverWaits` (probe, holds), `SendReturns`
(liveness), `NoStartOverLive` (a batch begins only when none runs; the
Net model's property of the same name), `NoEffectAfterClose` (an action
property: once Close has returned no caller steps, performs an effect or
expires a deadline; only exits, the connection manager and the capacity
waiter move). Carried: the claim, rank, alternative, close and switch
properties of `LedgerStateBlocks`.

Two mutations go with them: `ContSplit` (the batch loop clears a due
continuation in one step and begins it in a later one without checking
for a running batch, the shape of Dingo's continuation worker) and
`CloseWait` (`"timer"`: Close returns without joining the timer and
deadline driver; `"effects"`: a loop exits with effects or results still
pending).

### Results

TLC 2.19 through `heavy-run`; pass configs 12 workers, Bug configs 8.
Two connections (symmetry on safety configs), `MaxCand = 1`,
`MaxExpire = 1`; `MaxRange` 2 unless the row says 1.

| Config | Verdict | Distinct | Depth / trace |
| --- | --- | --- | --- |
| `Target` (alternatives) | passes | 668,647 | 49 |
| `TargetFork` (forks, waiter; range 1) | passes | 976,617 | 46 |
| `TargetClose` (Close, forks; range 1) | passes | 1,125,891 | 53 |
| `TargetStall` (blocking stall, no alternative) | passes | 192,802 | 45 |
| `TargetMute` | passes | 59,369 | 38 |
| `TargetDepth` (`"depth"`, forks; range 1) | passes | 246,655 | 44 |
| `TargetLocked` (`"locked"`, forks; range 1) | passes | 15,948 | 44 |
| `AltDedupeBuffer` (ported `TargetAltDedupeBufferBug`) | passes | 668,554 | 49 |
| `IdleRank` (ported `IdleRankBug`) | passes | 93,930 | 38 |
| `Refinement` (`BaseRefined`, `ObsInv`, `ReadMatchesBase`; forks, range 1) | passes | 238,999 | 44 |
| `LiveTarget` (`CandBegins`, `LapseSeen`, `SendReturns`; range 1) | passes | 136,770 | 34 |
| `LiveTargetClose` (`CloseReturns`, `SendReturns`) | passes | 48,788 | 38 |
| `LiveTargetStall` (`SendReturns`, `CloseReturns`) | passes | 506,972 | 43 |
| `StartOverBug` (`ContSplit`, forks, range 2) | fails `NoStartOverLive` | - | 25 |
| `CloseTimerBug` (`CloseWait = "timer"`) | fails `NoEffectAfterClose` | - | 15 |
| `CloseUndrainedBug` (`CloseWait = "effects"`) | fails `NoEffectAfterClose` | - | 16 |
| `LockedCapEnds`, `LockedCapNone` | pass | 33,247 | 49 |
| `LockedInsertNoAck` | passes | 15,948 | 44 |
| `LockedHeldRefetch` | fails `HeldNotRefetched` | - | 16 |
| `LockedReplayStale` | fails `StaleReplayIgnored` | - | 26 |
| `InsertNoAckBug` | fails `OneInsertInFlight` | - | 19 |
| `InsertNoAckOrderBug` | fails `InsertOrdered` | - | 21 |
| `InsertNoPinBug` | fails `QueueContiguous` | - | 18 |
| `AltBeforeBindBug` | fails `ReservedShape` | - | 7 |
| `RefinementBeforeBindBug` | fails `BaseRefined` | - | 3 |
| `CapEndsBug` | fails `ReadingNewest` | - | 15 |
| `CapNoneBug` | fails `ReadingNewest` | - | 10 |
| `ReplayStaleBug` | fails `StaleReplayIgnored` | - | 22 |
| `HeldRefetchBug` | fails `HeldNotRefetched` | - | 10 |
| `IdleRank`'s twin `SymmetricClaimBug` | fails `NotLostToBatch` | - | 6 |
| `AltBusyBug` | fails `AltOnlyIdle` | - | 15 |
| `AltDrainingBug` | fails `AltNotDraining` | - | 10 |
| `AltEndedEarlyBug` | fails `AltNotDraining` | - | 29 |
| `AltDedupeBug` | fails `NoDoubleApply` | - | 11 |
| `AltLapseBatchBug` | fails `AltLapseKeepsBatch` | - | 9 |
| `AltLapseDropBug` | fails `AltLapseKeepsBatch` | - | 12 |
| `AltEndByConnBug` | fails `LateDropped` | - | 21 |
| `SwitchSplitBug` | fails `NoRollbackAfterClosed` | - | 10 |
| `SwitchNoCheckBug` | fails `NoRollbackAfterClosed` | - | 9 |
| `CloseNoWaitBug` | fails `NoInstallAfterPumpClose` | - | 17 |
| `BeginAfterCloseBug` | fails `NoBeginAfterClosed` | - | 5 |
| `CandRecycleBug` | fails `CandidateTimeoutSparesBound` | - | 5 |
| `CandOwnBug` (probe, kept class) | fails `CandOwnEvents` | - | 14 |
| `LiveReleasedBlockBug` (#7026 reverted) | deadlock | - | 28 |
| `LiveCandBlockBug` (#7027 reverted) | deadlock | - | 3 |
| `LiveCloseTimerFirstBug` | deadlock | - | 15 |

`NoStartOverLive` is checked in every pass config and `NoEffectAfterClose`
in `TargetClose`, `LiveTargetClose` and `LiveTargetStall`; neither changes
a pass config's state count.

Trace lengths count states, initial included. The existing Blocks configs
are untouched; re-run as a check: `Base` 3,392,139 / 62, `Target` 64,789 /
48, `TargetAlt` 810,335 / 65, `TargetRefinementAlt` 2,315,650 / 70,
`IdleRankBug` and `TargetAltLapseDropBug` still fail on their properties.

### Findings

1. **Sound.** Every invariant above holds under `"rounds"` and `"depth"`,
   with alternatives, forks, Close, stalls and Forget, and the cut refines
   base. No effect needs to be performed before another caller's step.
2. **The takeover window is gone.** A candidate's claim lapses the batch
   inside its own step, so `NoRunOnLapsedClaim` holds as a state invariant
   (DESIGN-state-pattern.md 8.5 expected `NoStepOnLapsedClaim` to fail),
   the claim context and both lapse wakes (35.16 #1, 35.17 #1) have nothing
   to do, and `ReadMatchesBase` holds (35.10 differences #1 and #8 do not
   arise).
3. **A claiming candidate never waits.** Its claim releases the batch's
   requests on the connection and discards the previous candidate in the
   same step, so the connection is always idle and the candidate begins at
   once (`CandNeverWaits` holds in every pass config). The `IdleLimit` wait
   is unreachable, and the claim rank stops being load-bearing for
   `NotLostToBatch`: `IdleRank` (K1 as worded) passes. `SymmetricClaimBug`
   still fails (a batch claim taking a begun candidate's connection).
4. **Two ported classes are gone by construction.** Held blocks are batch
   state dropped in the step that tears the batch down, so dedupe against
   every held block (`AltDedupeBuffer`) equals per-batch dedupe, and the
   `FlushBy` question does not arise.
5. **`PublishCapacity` versioned by end count is not enough**
   (`CapEndsBug`, 15 states). A batch's end (end count 1, idle) and the next
   begin (end count 1, busy) carry the same count; performed by two
   callers in the other order the stale "idle" wins. The version must rise
   on every change of the reading (`2 * ends + busy`, or a step counter).
6. **`OfferReplay` must be checked against the chain's generation at use,
   not only on receipt** (`LockedReplayStale` fails even with effects under
   the lock, 26 states): the rollback is chain I/O outside the coordinator,
   so an offer can go stale in the slot.
7. **The insert pin is load-bearing; the insert acknowledgement is, in this
   cut, only an ordering guarantee.** Without the stamp check under the
   pin a batch's insert performed after the fork loop's rollback lands on
   the ancestor (`InsertNoPinBug`, 18). Without the acknowledgement two
   inserts are in flight (19) and the fork's overtakes the older batch's
   (21), but the pin drops the stale one; no chain property fails.
   Same-generation inserts from two callers are ruled out because the fork
   switch holds chainsyncMutex until Install's effects are performed.
   With the acknowledgement, the fork's insert can wait behind an
   in-flight batch insert and be performed by the subscriber after Install
   returned.
8. **`SendRange` acknowledgement for the alternative.** Sent with the
   primary, a promoted alternative leaves the primary reserved before its
   bind (`ReservedShape`, 7) and two connections begin in one step, which
   base never does (`RefinementBeforeBindBug`, 3). No liveness harm: the
   same caller performs both RequestRanges in order (a liveness probe with
   a blocking stall passed and was dropped).
9. **Close must stop the timer driver after the loops are joined**
   (`LiveCloseTimerFirstBug`, 15): a batch loop blocked in RequestRange on
   a stalled connection returns only when an expiry recycles it.
10. **Per-connection send order is emission order, not wire order.** Two
    callers' SendRanges on one connection are performed in either order
    (`CandOwnBug`'s trace: the loop's retry is sent before a released
    alternative's). Harmless for live requests, since a connection never
    has two live unbound requests (`OneLiveUnboundPerConn`), but it feeds
    the kept `CandOwnEvents` class.
11. **`HeldNotRefetched`** holds. In this cut a batch's blocks never wait
    behind another caller's insert (the only insert that can be queued is
    the fork's), so the property's teeth are the pending and applied parts:
    `HeldRefetchBug` re-requests a range already taken for the chain in 10
    states. The candidate path is not covered: candidate ranges are fork
    ranges, disjoint from the batch's in the model.
12. **Rounds against depth-first:** no difference in any verdict. Under
    `"locked"` the ordering mutations `CapEnds`, `CapNone`, `InsertNoAck`
    pass, so those classes matter only across callers; `HeldRefetch` and
    `ReplayStale` fail under `"locked"` too (they are not ordering bugs).

13. **No batch starts over a live batch** (`NoStartOverLive` holds;
    Dingo's start over a live batch, F-N6). Every begin is one coordinator
    step that refuses while a batch runs, and the continuation flag is
    consumed in the step that begins it, so no second starter can see "no
    batch" between a check and a begin. The guard on a running batch is
    not the only thing that holds it: in this cut a continuation is due
    only once its batch has ended, and intake queues a range only when
    none is queued, so a second starter appears only after a fork's Reset
    has cleared the headers. `StartOverBug` reaches it that way (25
    states): an expiry tears the batch down with a retry, the loop clears
    the continuation, the fork switch resets and installs, intake begins
    a new range, and the loop then begins over it. Base: `LedgerStateNet`
    reproduces both of Dingo's paths (`CurrentStartOverBug`,
    `CurrentStartOverWaitBug`); `LedgerStateBlocks` base does not (its
    begin re-checks under BF and it has no same-connection fork restart).
14. **Nothing runs after Close** (`NoEffectAfterClose` holds with Close
    as designed: the loops joined at rest, then the timer driver
    cancelled and joined at rest). Without the timer driver's join a
    `RecycleConn` an expiry emitted is performed after Close returned
    (`CloseTimerBug`, 15); with a loop allowed to exit with effects
    pending, one is performed after Close returned (`CloseUndrainedBug`,
    16).

### Trace export

`scripts/model-traces.py simulate CFG --num N --depth D --seed S --out DIR`
writes N random behaviours of a passing config; `counterexample CFG --out
DIR` writes the error trace of a Bug config with `divergeAt` set to the
failing step. Each file is JSON: `spec`, `config`, `specHash` (sha256 of
the module and the modules it extends from the same directory), `kind`,
`violated`, `divergeAt`, `seed` (simulations) and `steps`, each `{"i",
"action", "state"}` with `action` the step's `act` and `state` every
variable. Stutter steps are dropped. `corpus/blockfetch/` holds 20
simulations of `LedgerStateBlockFetchTarget.cfg` (seed 1, depth 80) and one
counterexample per `LedgerStateBlockFetch*Bug.cfg`. Simulations run with 8
workers, so a seed does not pin the traces.

### Not modelled

Three or more connections; intake-core's decoupled switch (35.23); a
candidate range overlapping a batch range; duplicated idempotent effects
beyond what their receivers make no-ops; `GaugeRefined` (the gauge has no
takeover window to differ on).
