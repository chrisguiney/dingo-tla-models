--------------------------- MODULE LedgerStateNet ---------------------------
(***************************************************************************)
(* The network side of Dingo's LedgerState: chain-sync header intake and   *)
(* block-fetch scheduling, their locks, goroutines and timers, as they are *)
(* today (Mode = "current") and as the refactor's intake.Peers and         *)
(* fetch.Queue would hold them (Mode = "target").                          *)
(*                                                                         *)
(* No Cardano reference: the locking, goroutines and timers are Dingo's    *)
(* own (UNSOURCED for every rule below); the rules are read from the Go    *)
(* code at 9c3aae104. Which local batch a block-fetch answer belongs to    *)
(* (shadow peers, the pipelined "next" request, the discard latch) is      *)
(* modelled in specs/blockfetch-client; this model keeps one live         *)
(* request at a time (and, when StartOver > 0, the torn-down requests a   *)
(* fork restart leaves in the table) and checks the locks around it.      *)
(*                                                                         *)
(* Dingo (9c3aae104), ledger/:                                             *)
(*   [N1] chainsync.go:363 handleEventChainsync: the chain-sync subscriber *)
(*        takes chainsyncMutex (CS) for the whole event; events it queues  *)
(*        are published after the unlock (pending_publish.go:24).          *)
(*   [N2] chainsync.go:3203 claimHeaderPipelineOwnership, under           *)
(*        chainsyncBlockfetchMutex (BF): a header from a connection that   *)
(*        is not the pipeline owner and does not fit the header tip is     *)
(*        buffered (chainsync.go:2238, bufferedHeaderMutex BH).            *)
(*   [N3] chainsync.go:5058-5181: admission pins the header verification   *)
(*        generation, txValidationCommitMutex.RLock (G, chainsync.go:6456) *)
(*        across chain.AddBlockHeader and, on a mismatch, across a BF      *)
(*        section (chainsync.go:5302) and the resync request; the success  *)
(*        path releases G (5180) before it starts block-fetch (5453).      *)
(*        recordPeerHeaderHistory (2313) holds peerHeaderHistoryMu (PH),   *)
(*        and an eviction calls removePeerForkNoncePrefix, which takes     *)
(*        forkHeaderNonceCacheMutex (FN, fork_header_nonce.go:855).        *)
(*   [N4] chainsync.go:5420-5446: below the minimum batch the header path  *)
(*        arms the accumulation timer (queued_blockfetch_flush.go:55,      *)
(*        time.AfterFunc under queuedBlockfetchFlushMu FL).                *)
(*   [N5] chainsync.go:7798 startQueuedBlockfetchLockedWithWaitSignal:     *)
(*        under BF it stops the flush timer, starts the batch, arms the    *)
(*        watchdog (10878, time.AfterFunc), then releases BF for the       *)
(*        network RequestRange and takes it again to bind the request ID.  *)
(*        The chain-sync caller keeps CS across all of it.                 *)
(*   [N6] chainsync.go:1271 handleEventBlockfetch: the block-fetch         *)
(*        subscriber takes BF. A block is verified with BF released        *)
(*        (7254 withBlockfetchMutexReleased, 7266: "verification must      *)
(*        release the mutex before the stable-context check takes the      *)
(*        generation read lock"), then queued. BatchDone (11600) stops the *)
(*        watchdog, adds the queued blocks to the chain in order under BF  *)
(*        (8237, chain.AddBlockWithPointDeferredIf), then: no headers      *)
(*        left -> look up a buffered connection (3344, BH) and start a     *)
(*        replay goroutine (3374); nothing applied -> resync request; else *)
(*        start a continuation goroutine (8095).                           *)
(*   [N7] chainsync.go:8095 startQueuedBlockfetchFromEventLocked: sets     *)
(*        blockfetchContinuationPending, checks closed and adds to         *)
(*        blockfetchContinuationWG under blockfetchContinuationMu (CONT),  *)
(*        then `go` a worker that takes BF, clears the flag and dispatches.*)
(*   [N8] chainsync.go:3374 replayBufferedHeadersAsync: replayMu + closed  *)
(*        check, replayWG.Add, `go` a worker that takes CS and, if no      *)
(*        pipeline owner and no queued headers, replays the buffer.        *)
(*   [N9] chainsync.go:10897 watchdog callback: takes BF, ignores a stale  *)
(*        generation, else tears the request down and retries the range   *)
(*        on another connection (11330). No closed check.                  *)
(*   [N10] queued_blockfetch_flush.go:133 flush callback: CS, then BF,    *)
(*        then FL; starts a continuation if no batch is running.          *)
(*   [N11] chainsync.go:3077 requestChainsyncResync: headerMismatchMu,    *)
(*        rollbackHistoryMu, BH (take buffer), PH (reject), then          *)
(*        resyncCoalesceMutex (3108): one publication per connection per  *)
(*        coalescing window. ouroboros/chainsync.go:4203 handles it with  *)
(*        RecoverAfterLocalRollback (chainsync.go:4656): CS, then BF.     *)
(*   [N12] state.go:5506 rollbackChainAndStateDeferredDepthIf, reached    *)
(*        from the chain-sync rollback handler under CS: BF, generation   *)
(*        bump, transactionEventMutex (W), chain truncation.              *)
(*   [N13] state.go:737 submitBlockApplyDBTxn takes W; state.go:2738      *)
(*        publishSnapshotsLocked takes G for write, outside W (the apply  *)
(*        loop commits first, then publishes, state.go:8710 and 8896).    *)
(*        sync.RWMutex: a pending writer blocks new readers.              *)
(*   [N15] chainsync.go:7053 restartQueuedBlockfetchAfterForkLocked       *)
(*        (refactor head 283d83ffd), from tryResolveForkPinned 6635       *)
(*        under CS: a batch on another connection is left running; one    *)
(*        on the same connection is torn down with its request still in   *)
(*        the table (latch armed, Ready closed, no Release); then it      *)
(*        dispatches with no Busy or Continuing check. The dispatch       *)
(*        (startQueuedBlockfetchLockedWithWaitSignal 7496) first waits,   *)
(*        BF released, until the connection's table entries drain         *)
(*        (waitForBlockfetchRequestLockedWithSignal 10629, bounded by     *)
(*        blockfetchBusyTimeout), and only then assigns Ready (7530,      *)
(*        not Reopen). Modelled only when StartOver > 0.                  *)
(*   [N14] state.go:3573 Close: closed, stop the flush timer, BF          *)
(*        (discard fork candidate), stop the apply loop, close the CONT   *)
(*        gate and wait for continuations, unsubscribe the chain-sync and *)
(*        block-fetch subscribers and wait, wait for replay goroutines.   *)
(*        The watchdog timer is never stopped and no AfterFunc callback   *)
(*        is joined.                                                       *)
(*                                                                         *)
(* Target (plan, Code rules: Locks and Goroutines): CS is intake.Peers'   *)
(* lock and BH, PH, HM, RH, RC leaf locks of its sub-types; BF is         *)
(* fetch.Queue's lock with FL, RDY and CONT its leaves; order intake ->   *)
(* (generation pin G, see the README) -> fetch -> writer -> leaves; a     *)
(* leaf never wraps a call out of its type; goroutines are started by     *)
(* their owner's Start and joined in its Close; fetch.Queue creates and   *)
(* stops its timers. Here each owner runs one long-lived worker: intake's *)
(* replays buffered headers and handles the flush timer, fetch's starts   *)
(* continuations and handles the watchdog; a timer callback only signals *)
(* the worker.                                                             *)
(*                                                                         *)
(* Fetch-queue design (DESIGN-fetch-queue.md sections 24-25), target only: *)
(*   [Q1] fetch.Queue.Next(ctx): the caller loops the worker's pull step  *)
(*        on a goroutine it owns; the step that observes cancellation     *)
(*        sets the queue's own closed flag under the fetch lock and wakes *)
(*        every AwaitBatchEnd waiter; from then on every method returns   *)
(*        ErrClosed: each hold starts with stopped(ctx) (CloseStep).      *)
(*   [Q2] AwaitBatchEnd(ctx): a sync.Cond on the fetch lock replacing the  *)
(*        capacity channel (today AwaitChainsyncHeaderCapacity             *)
(*        chainsync.go:1805, on the gouroboros chain-sync client           *)
(*        goroutine). The waiter checks under the lock whether the batch   *)
(*        it saw has ended (idle, or a later generation began) and waits;  *)
(*        cancellation wakes it through context.AfterFunc (Await).         *)
(*   [Q3] batch.State phases: idle, reserved, requested, streaming, plus   *)
(*        continuing. Begin's guard (Busy, queue.go:145: Ready assigned or *)
(*        Continuing) and the capacity predicate (BatchIdle, today         *)
(*        chainsync.go:1820: request bound or Continuing) stay distinct.   *)
(*   [Q4] fetch.TakeCandidate(ctx) (DESIGN-fetch-queue.md 29.4): the fork *)
(*        Switcher's Next blocks on a second sync.Cond on the fetch lock   *)
(*        until a candidate is fetched; the closing step broadcasts it so *)
(*        a parked take returns ErrClosed and the ledger's group joins the *)
(*        loop. The candidate's phases are LedgerStateIntake's subject;    *)
(*        here no candidate is ever fetched, so the take only parks.       *)
(*   [Q5] The watchdog goroutine (CloseStep in DogVals): fetch.New starts  *)
(*        one goroutine that blocks until the armed deadline of the       *)
(*        current generation passes, its generation changes or its ctx    *)
(*        is cancelled, then runs the timeout handler in one fetch-lock   *)
(*        hold with the generation check (handleBlockfetchTimeoutLocked,  *)
(*        refactor chainsync.go:10327). Close keeps its duties and then   *)
(*        cancels that goroutine and joins it outside the fetch lock.     *)
(*        A primary RequestRange still blocked at the timeout is not      *)
(*        superseded: the handler requests a recycle of its connection,  *)
(*        whose close interrupts the RequestRange (10336-10345).          *)
(*   [Q6] The blocks/ split (DESIGN-fetch-queue.md 35.7, CloseStep in     *)
(*        SplitVals): the fetch worker is batches.Pump's batch loop and   *)
(*        dg its stall goroutine. Close seals the pump (a flag set under  *)
(*        the fetch lock, the gate every continuation checks) and wakes   *)
(*        the fork loop's Next; Pump.Close, last, cancels and joins the   *)
(*        batch loop, then cancels and joins the stall goroutine, with no *)
(*        lock held. A header path whose every connection failed         *)
(*        abandons the range, and the resync it owes travels back in the  *)
(*        Outcome, settled by the caller after its intake unlock.         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Peers,                \* connections, interchangeable (SYMMETRY)
    NB,                   \* blocks on the one honest chain every peer serves
    MinBatch,             \* headers needed to start a batch without the flush
    BusCap,               \* resync subscriber's buffer; 0 stands for a full one
    MaxRollbacks,         \* chain-sync rollbacks the environment may send
    MaxTimeouts,          \* watchdog firings allowed
    MaxEmpty,             \* block-fetch answers that carry no blocks
    MaxExpire,            \* coalescing windows that may expire per peer
    CloseOn,              \* whether Close runs
    Mode,                 \* "current" or "target"
    PublishUnderLock,     \* mutation: publish while still holding a lock
    VerifyUnderFetch,     \* mutation: verify a block with BF held
    LeafWrapsCall,        \* mutation (target): buffering holds BH across BF
    HistoryWrapsVerifier, \* mutation (target): PH held across the FN call
    CloseStopsTimer,      \* target: fetch.Queue.Close stops the watchdog
    ContGateUnlocked,     \* mutation (current): closed checked outside CONT
    Coalesce,             \* TRUE as in Dingo; FALSE is a mutation
    BusyCheck,            \* TRUE as in Dingo; FALSE starts over a live batch
    ReplayNewestFirst,    \* mutation: replay the buffer in reverse
    TrackEdges,           \* record the lock order graph (LockOrder needs it)
    ApplyOn,              \* run the apply loop (the ls and G writer)
    LsRead,               \* network handlers read ledger fields under ls.RLock
    MaxApply,             \* chunk commits the apply loop may make in all
    LsStay,               \* ls-read functions a target fix leaves on ls.RLock
    ResyncInline,         \* the peer rollback publishes its resync inline
    ReconcileFrom,        \* where an over-K reconcile can start: a subset
                          \* of {"hdr" (fork resolution on the header
                          \* path), "rb" (a peer rollback refused as too
                          \* deep)}; {} as in every earlier config
    ReconcileInline,      \* the reconcile publishes its resync inline
    Detach,               \* a publisher stalled on a full buffer detaches
    OwnerReadUnderFetch,  \* the replay reads the pipeline owner under BF
    MaxSwitch,            \* chain-switch events the selector may publish
    ForkMismatch,         \* a header that fits by number may not fit by hash
    TrackRace,            \* record the owner race (OwnerReadOrdered needs it)
    MaxSend,              \* headers each peer may deliver in all (99: no bound)
    StartOver,            \* same-connection fork restarts allowed (0: none)
    Reserve,              \* "none" as today; "restart": a fork restart
                          \* defers to a pending continuation; "full": also
                          \* a dispatch waiting for its drain counts as busy
    CloseStep,            \* "none": the fetch worker just exits (earlier
                          \* configs); "locked": the step that observes
                          \* cancellation sets the queue's closed flag under
                          \* BF [Q1]; "unlocked": mutation; "take": "locked"
                          \* with the fork Switcher's loop parked in
                          \* TakeCandidate, which the closing step wakes
                          \* [Q4]; "takenowake": "take" without that wake
                          \* (mutation); "dog...": "take" with the watchdog
                          \* run by a queue-owned goroutine that Close
                          \* cancels and joins [Q5] (see DogVals); "split...":
                          \* the blocks/ split [Q6] (see SplitVals)
    Await                 \* "none": no AwaitBatchEnd caller; "end": waiters
                          \* are woken at batch end, teardown, the close and
                          \* by a cancellation callback that takes BF (the
                          \* design as written); "idle": also wherever the
                          \* batch turns idle without ending (a continuation
                          \* that clears, a reservation that ends); "unlocked":
                          \* "idle" with a callback that skips BF (mutation);
                          \* "<caller>-<wait>" (M-FORKCONC): "idle" with the
                          \* waiter a caller loop, "cap" (the header-capacity
                          \* wait) or "hz" (the forecast-horizon wait), whose
                          \* batch-end wait is "chan" (today's capacity
                          \* channel), "call" (AwaitBatchEnd(ctx), the batch
                          \* seen at the call), "gen" (AwaitBatchEnd(ctx,
                          \* seen), the end count the caller saw) or
                          \* "nocheck" (mutation: wait for the next
                          \* broadcast without checking)

None == "none"

\* In English: "The model is in the target configuration."
\* Literally: "IsTarget is defined as: Mode equals the string "target"."
IsTarget == Mode = "target"

\* In English: "The goroutines. Both modes have the chain-sync subscriber,
\* the block-fetch subscriber, the resync subscriber, the apply loop and
\* Close. Today continuations (two slots), the replay worker and the two
\* timer callbacks are started on demand; the target has one intake worker
\* and one fetch worker instead."
\* Literally: "Procs is defined as: if IsTarget then the set of strings
\* cs, bf, rs, ap, cl, iw, fw; otherwise cs, bf, rs, ap, cl, c1, c2, rp,
\* wd, fl. ContSlots is the set of c1 and c2."
\* In English: "An AwaitBatchEnd caller is modelled (target only): the
\* waiter wt (the chain-sync client goroutine) and cx, the goroutine
\* context.AfterFunc runs the cancellation callback on."
AwOn == IsTarget /\ Await # "none"
\* In English: "M-FORKCONC: the waiter is one of the two capacity waits,
\* a loop around a batch-end wait (CallerKind), and how that wait is made
\* (WaitKind)."
\* A "-nc" value never cancels the caller's context (the peer stays
\* connected), so a caller parked at quiescence is a TLC deadlock rather
\* than something the cancellation releases.
NoCancelVals == {"cap-chan-nc", "cap-call-nc", "cap-gen-nc", "cap-nocheck-nc"}
CallerVals == {"cap-chan", "cap-call", "cap-gen", "cap-nocheck",
               "hz-chan", "hz-call", "hz-gen"} \cup NoCancelVals
AwCaller == AwOn /\ Await \in CallerVals
CallerKind == IF Await \in {"hz-chan", "hz-call", "hz-gen"} THEN "hz" ELSE "cap"
WaitKind == CASE Await \in {"cap-chan", "hz-chan", "cap-chan-nc"} -> "chan"
              [] Await \in {"cap-call", "hz-call", "cap-call-nc"} -> "call"
              [] Await \in {"cap-gen", "hz-gen", "cap-gen-nc"} -> "gen"
              [] OTHER -> "nocheck"
IdleWake == Await \in {"idle", "unlocked"} \cup CallerVals
\* In English: "The watchdog goroutine modes [Q5], each "take" plus a
\* queue-owned watchdog goroutine dg: "dog" as designed; "dogblock" the
\* same with a primary RequestRange that may block until its connection is
\* recycled; mutations: "doglocked" Close joins dg holding BF;
\* "dognojoin" Close cancels dg without joining it; "doginline" dg retries
\* the range itself (today's handler) instead of handing the retry to the
\* fetch worker, with blocking; "dogearly" Close cancels dg with the
\* ledger's own cancellation, before the subscribers drain, with
\* blocking. "loopblock" is "take" with blocking and no dg: the fetch
\* worker handles the watchdog (the loop owns the timer)."
\* In English: "The blocks/ split [Q6], each "dog" with the pump's own
\* close: "split" as designed, with Seal in the same step as the ledger's
\* closed flag (the gate stays where today's is); "splitblock" the same
\* with blocking. Probe: "splitstep2" seals one step after the closed flag,
\* where Queue.Close runs today (35.7 step 2). Mutations: "splitseallate"
\* seals only in Pump.Close; "splitdogfirst" cancels and joins the stall
\* goroutine before the batch loop, with blocking; "splitlocked" holds BF
\* across the batch loop's join; with blocking, the resync a header
\* path's abandon owes is "splitunderintake" published by the pump while
\* the caller still holds CS, "splitdropped" never published, or
\* "splitdouble" published by the pump and also returned."
SplitVals == {"split", "splitblock", "splitstep2", "splitseallate", "splitdogfirst",
              "splitlocked", "splitunderintake", "splitdropped", "splitdouble"}
SplitOn == IsTarget /\ CloseStep \in SplitVals
\* In English: "Where Close seals the pump: with the closed flag, one step
\* later, or in Pump.Close."
SealAt == CASE CloseStep = "splitstep2" -> "t1"
            [] CloseStep = "splitseallate" -> "t4"
            [] OTHER -> "idle"
DogVals == {"dog", "dogblock", "doglocked", "dognojoin", "doginline", "dogearly"}
           \cup SplitVals
DogOn == IsTarget /\ CloseStep \in DogVals
\* In English: "A primary RequestRange may block (once) until a recycle."
BlockOn == IsTarget /\ CloseStep \in {"dogblock", "doginline", "dogearly", "loopblock",
                                      "splitblock", "splitdogfirst", "splitunderintake",
                                      "splitdropped", "splitdouble"}
\* In English: "The closing step wakes a parked TakeCandidate."
WakeVals == {"take", "loopblock"} \cup DogVals
\* In English: "The fork Switcher's loop tk is modelled (target only)."
TakeOn == IsTarget /\ CloseStep \in {"takenowake"} \cup WakeVals
Procs == IF IsTarget THEN {"cs", "bf", "rs", "ap", "cl", "sw", "iw", "fw"}
                          \cup (IF AwOn THEN {"wt", "cx"} ELSE {})
                          \cup (IF TakeOn THEN {"tk"} ELSE {})
                          \cup (IF DogOn THEN {"dg"} ELSE {})
         ELSE {"cs", "bf", "rs", "ap", "cl", "sw", "c1", "c2", "rp", "wd", "fl"}
ContSlots == {"c1", "c2"}

\* In English: "Locks held for longer than one step, and every lock name
\* that can appear in the order graph."
\* Literally: "ExLocks is the set of five strings (GA is the apply loop's
\* blockPipelineGatherMutex); LockU is that set with G, LS (LedgerState's
\* embedded RWMutex) and the leaf names added; Leaves is LockU without CS,
\* GA, LS, G, BF and W."
ExLocks == {"CS", "RB", "GA", "BF", "BH", "W"}
LockU == ExLocks \cup {"G", "LS", "PH", "HM", "RH", "RC", "FL", "RDY", "CONT", "FN"}
Leaves == LockU \ {"CS", "RB", "GA", "LS", "G", "BF", "W"}

\* In English: "The target's order, outermost first: intake, the rollback
\* lock (rollbackMutex, state.go:5513), the apply loop's gather lock, the
\* snapshot write lock LS, the generation pin G, fetch, writer, then every
\* leaf."
\* Literally: "Rank(l) is 1 for CS, 2 for RB, 3 for GA, 4 for LS, 5 for G,
\* 6 for BF, 7 for W, else 9."
Rank(l) == CASE l = "CS" -> 1 [] l = "RB" -> 2 [] l = "GA" -> 3 [] l = "LS" -> 4
             [] l = "G" -> 5 [] l = "BF" -> 6 [] l = "W" -> 7 [] OTHER -> 9

\* In English: "Where a goroutine rests when it has nothing to do."
\* Literally: "Home(p) is idle for the five fixed goroutines, loop for the
\* two workers and off for an on-demand slot."
Home(p) == CASE p \in {"cs", "bf", "rs", "ap", "cl", "sw", "wt"} -> "idle"
             [] p \in {"iw", "fw", "tk", "dg"} -> "loop"
             [] OTHER -> "off"

\* In English: "The per-goroutine scratch record: the event's peer x, the
\* header number n with its delivery index i and kind k (direct "d" or
\* replayed "r"), the dispatch peer y with its blocks, where a dispatch
\* returns, and the replay queue of <<index, number>> pairs."
\* (A record [a |-> 1, b |-> 2] maps each field name to a value.)
\* Literally: "NoArg is the record with x = None, n = 0, i = 0, k = "d",
\* y = None, blk = <<>>, ret = "" and rq = <<>>."
NoArg == [x |-> None, n |-> 0, i |-> 0, k |-> "d", y |-> None, blk |-> <<>>,
          ret |-> "", rq |-> <<>>]

VARIABLES
    pc,     \* per goroutine: where it is
    arg,    \* per goroutine: its scratch record
    own,    \* per lock in ExLocks: the goroutine holding it, or None
    g,      \* the generation RWMutex: readers r, writer w, pending writers q
    edges,  \* lock pairs <<held, taken>> seen so far
    h,      \* intake: headers sent, last handled, buffers, queue, owner
    f,      \* fetch: batch, tracked requests, responses, pending blocks,
            \* the peer whose primary RequestRange is blocked, a recycle
            \* requested for it
    t,      \* timers: watchdog armed, a fired generation still current,
            \* flush armed, firings used, blocking RequestRanges used
    c,      \* chain (block numbers), blocks applied, rollback generation
    bus,    \* resync events: subscriber buffer, coalescing windows,
            \* publications per peer
    pend,   \* per goroutine: resync events to publish after unlock
    closed, \* LedgerState.closed
    sig,    \* target worker signals
    hist    \* history flags the invariants read

vars == <<pc, arg, own, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

-----------------------------------------------------------------------------
\* Helpers

\* In English: "The locks goroutine p holds right now."
\* Literally: "Held(p) is the set of l in ExLocks with own[l] = p, plus G if
\* p is among G's readers, plus LS if p holds it for write."
Held(p) == {l \in ExLocks : own[l] = p} \cup (IF p \in g.r THEN {"G"} ELSE {})
           \cup (IF g.lw = p THEN {"LS"} ELSE {})

\* In English: "The order pairs created when a goroutine holding the locks
\* H takes each lock in S."
\* Literally: "EH(H, S) is the set of pairs <<a, b>> with a in H and b in S."
EH(H, S) == {<<a, b>> : a \in H, b \in S}

\* In English: "Record new order pairs, when the configuration tracks
\* them; configs that do not check LockOrder leave the graph empty so it
\* does not multiply the states."
\* Literally: "AddE(X) is edges with X added if TrackEdges, else edges."
AddE(X) == IF TrackEdges THEN edges \cup X ELSE edges

\* In English: "Drop the last element; read a sequence backwards."
\* Literally: "Front(s) is the subsequence of s from 1 to Len(s) - 1;
\* Rev(s) maps each i in 1..Len(s) to s[Len(s) - i + 1]."
Front(s) == SubSeq(s, 1, Len(s) - 1)
Rev(s) == [i \in 1..Len(s) |-> s[Len(s) - i + 1]]

\* In English: "The header tip: blocks on the chain plus queued headers."
\* Literally: "Tip is Len(c.chain) plus Len(h.hq)."
Tip == Len(c.chain) + Len(h.hq)

\* In English: "Recording that peer x's header with delivery index i and
\* kind k was handled. A header handled before an earlier one of the same
\* kind is recorded as disorder."
\* Literally: "Handle(hh, hs, x, k, i) is the pair of hh with last[x][k]
\* set to i, and hs with disorder set if i is not above the old last[x][k]."
Handle(hh, hs, x, k, i) ==
    <<[hh EXCEPT !.last[x][k] = i],
      [hs EXCEPT !.disorder = @ \/ i <= hh.last[x][k]]>>

\* In English: "Adding the queued blocks of a batch to the chain, in
\* arrival order: a block goes on only if it is the queue head and extends
\* the chain; a stale batch (its generation moved) adds nothing. Returns the
\* new chain, the new queue and how many blocks went on."
\* (RECURSIVE lets a definition refer to itself; << >> is a tuple.)
\* Literally: "Fl(ch, q, pb, ok) is <<ch, q, 0>> if pb is empty or ok is
\* false; else, with b the head of pb, if q is non-empty, its head is b and
\* b = Len(ch) + 1, the result of Fl on ch with b appended, Tail(q) and
\* Tail(pb), with one more added; otherwise Fl on ch, q and Tail(pb)."
RECURSIVE Fl(_, _, _, _)
Fl(ch, q, pb, ok) ==
    IF pb = <<>> \/ ~ok THEN <<ch, q, 0>>
    ELSE LET b == Head(pb) IN
         IF q # <<>> /\ Head(q) = b /\ b = Len(ch) + 1
         THEN LET r == Fl(Append(ch, b), Tail(q), Tail(pb), ok)
              IN <<r[1], r[2], r[3] + 1>>
         ELSE Fl(ch, q, Tail(pb), ok)

\* In English: "Every pair reachable through the order graph."
\* (UNION S is the union of the sets in S.)
\* Literally: "TC(R) is R if adding <<e1[1], e2[2]>> for every e1 in R and
\* every e2 in R with e2[1] = e1[2] adds nothing; otherwise TC of R with
\* those pairs added."
RECURSIVE TC(_)
TC(R) == LET R2 == R \cup UNION {{<<e1[1], e2[2]>> : e2 \in {e \in R : e[1] = e1[2]}}
                                  : e1 \in R}
         IN IF R2 = R THEN R ELSE TC(R2)

\* In English: "Order pairs that recording a header in a peer's history
\* creates. Today PH is held while an eviction calls into the fork nonce
\* cache (FN); the target releases PH first, so FN is taken under whatever
\* the caller holds."
\* Literally: "HistE(H) is the pairs for H taking PH, plus <<PH, FN>> if
\* the mode is current or HistoryWrapsVerifier holds, else the pairs for H
\* taking FN."
HistE(H) == EH(H, {"PH"})
            \cup (IF ~IsTarget \/ HistoryWrapsVerifier THEN {<<"PH", "FN">>}
                  ELSE EH(H, {"FN"}))

\* In English: "The resync request for peer x made by p
\* (requestChainsyncResync): it drops x's buffered headers, and unless a
\* coalescing window for x is open, opens one and queues a publication."
\* Literally: "Suppressed(bb, x) is Coalesce and bb.win[x]. RsH(hh, x) is
\* hh with buf[x] emptied. RsBus(bb, x) is bb with win[x] set unless
\* suppressed. RsPend(pp, p, bb, x) is pp with x appended to pp[p] unless
\* suppressed. RsLeaves is the leaf locks the request takes."
Suppressed(bb, x) == Coalesce /\ bb.win[x]
RsH(hh, x) == [hh EXCEPT !.buf[x] = <<>>]
RsBus(bb, x) == IF Suppressed(bb, x) THEN bb ELSE [bb EXCEPT !.win[x] = TRUE]
RsPend(pp, p, bb, x) == IF Suppressed(bb, x) THEN pp
                         ELSE [pp EXCEPT ![p] = Append(@, x)]
RsLeaves == {"HM", "RH", "BH", "PH", "RC"}

\* In English: "Tearing the running batch down (watchdog, recovery): the
\* tracked request is released and its late answers will be discarded."
\* Literally: "TearDown(ff) is ff with the batch off, the pending blocks
\* dropped, the generation reset (read only while a batch is on), the
\* batch peer's tracked count lowered by one and its discard count raised
\* by one."
TearDown(ff) == [ff EXCEPT !.on = FALSE, !.pb = <<>>, !.gen = 0,
                           !.tracked[ff.peer] = @ - 1,
                           !.discard[ff.peer] = @ + 1]

\* In English: "The pipeline owner as the claim sees it: while a batch runs
\* or headers are queued, the recorded owner (or the batch peer); else no
\* one."
\* Literally: "Owner is, if f.on or hq is non-empty, h.owner when it is not
\* None and f.peer otherwise; else None."
Owner == IF f.on \/ h.hq # <<>>
         THEN (IF h.owner # None THEN h.owner ELSE f.peer) ELSE None

\* In English: "fetch.Queue.Busy: a batch is in flight or a continuation is
\* pending; with the reservation fix, also a dispatch waiting for its
\* connection to drain (f.rsv is only ever set when Reserve = "full")."
\* Literally: "Busy is f.on or f.cont or f.rsv."
Busy == f.on \/ f.cont \/ f.rsv

\* In English: "batch.State's phase [Q3]. Reserved: a dispatch waiting for
\* its drain (marked only with the reservation fix) or a batch begun by a
\* header path whose request is not bound yet (its RequestRange in flight
\* with BF released, "db"); requested: bound, no block yet; streaming:
\* blocks received. The worker's dispatch binds at the send (abstraction),
\* so it goes straight to requested. Continuing is the flag f.cont."
Phase == CASE f.rsv -> "reserved"
           [] f.on /\ \E p \in Procs : pc[p] = "db" -> "reserved"
           [] f.on /\ f.pb = <<>> -> "requested"
           [] f.on -> "streaming"
           [] OTHER -> "idle"

\* In English: "batch.State.Idle(), AwaitBatchEnd's predicate: idle phase
\* and no continuation pending. Today (and in P4d) a reserved batch counts
\* as idle, which is today's capacity predicate (request bound or
\* Continuing, chainsync.go:1820); with the reservation fix it does not.
\* Distinct from Busy, Begin's guard, which counts a begun batch from the
\* begin on."
BatchIdle == /\ ~f.cont
             /\ \/ Phase = "idle"
                \/ Phase = "reserved" /\ Reserve # "full"

\* In English: "batch.State.Ended(gen): the batch a waiter saw at gen has
\* ended: idle, or a later batch began. f.bg is the begin generation's
\* parity (flipped only when a waiter is modelled); one waiter sees at
\* most one begin between two checks of a broadcast, so parity suffices."
Ended(gen) == BatchIdle \/ f.bg # gen

\* In English: "stopped(ctx) for the waiter: the queue is closed, or
\* the waiter's own context is cancelled."
Stopped == f.closed \/ sig.ctx

\* In English: "batchEnded.Broadcast(): a waiter parked in Wait gets a
\* pending notification; with no waiter parked it does nothing (a later
\* Wait takes a newer ticket)."
\* With a caller loop (M-FORKCONC) every broadcast is also one batch-end
\* signal, sig.eg: today's capacity channel is closed at exactly these
\* sites (Capacity.Signal), so "the channel the caller captured is
\* closed" is "sig.eg moved since the capture". Counted only while the
\* caller is in a call: nothing reads it otherwise.
Wake(ss) == IF AwOn
            THEN [ss EXCEPT !.bc = @ \/ pc["wt"] = "cw",
                            !.eg = IF AwCaller /\ pc["wt"] # "idle"
                                   THEN @ + 1 ELSE @]
            ELSE ss

\* In English: "candidateFetched.Broadcast() from the closing step: a parked
\* TakeCandidate gets a pending notification (not with "takenowake")."
WakeTake(ss) == IF CloseStep \in WakeVals THEN [ss EXCEPT !.kb = @ \/ pc["tk"] = "kw"]
                ELSE ss

\* In English: "A dispatch to y must first wait for y's earlier requests to
\* leave the request table [N15]: one a fork restart tore down but did not
\* release, or (only modelled when StartOver > 0, so earlier configs keep
\* their state space) one still live on y."
\* Literally: "Drain(y) is: y's held count is positive, or StartOver > 0
\* and y's tracked count is positive."
Drain(y) == f.held[y] > 0 \/ (StartOver > 0 /\ f.tracked[y] > 0)

-----------------------------------------------------------------------------
Init ==
    /\ pc = [p \in Procs |-> Home(p)]
    /\ arg = [p \in Procs |-> NoArg]
    /\ own = [l \in ExLocks |-> None]
    /\ g = [r |-> {}, q |-> {}, lw |-> None]
    /\ edges = {}
    /\ h = [cnt |-> [x \in Peers |-> 0], next |-> [x \in Peers |-> 1],
            last |-> [x \in Peers |-> [d |-> 0, r |-> 0]],
            buf |-> [x \in Peers |-> <<>>], owner |-> None, hq |-> <<>>,
            rb |-> 0, sw |-> 0, fr |-> 0]
    /\ f = [on |-> FALSE, peer |-> None, gen |-> 0,
            tracked |-> [x \in Peers |-> 0], discard |-> [x \in Peers |-> 0],
            net |-> [x \in Peers |-> <<>>], pb |-> <<>>, cont |-> FALSE,
            empties |-> 0, held |-> [x \in Peers |-> 0], rsv |-> FALSE,
            closed |-> FALSE, bg |-> 0, blk |-> None, rcy |-> FALSE]
    /\ t = [wd |-> FALSE, fresh |-> FALSE, fl |-> FALSE, fires |-> 0, blk |-> 0]
    /\ c = [chain |-> <<>>, applied |-> 0, gen |-> 0, commits |-> 0]
    /\ bus = [q |-> <<>>, win |-> [x \in Peers |-> FALSE],
              pub |-> [x \in Peers |-> 0], exp |-> [x \in Peers |-> 0],
              lpub |-> 0, att |-> TRUE]
    /\ pend = [p \in Procs |-> <<>>]
    /\ closed = FALSE
    /\ sig = [replay |-> None, flush |-> FALSE, cont |-> FALSE, wd |-> FALSE,
              bc |-> FALSE, ctx |-> FALSE, aw |-> 0, kb |-> FALSE, eg |-> 0,
              dc |-> FALSE, fc |-> FALSE, oc |-> 0, op |-> 0, kc |-> FALSE]
    /\ hist = [late |-> FALSE, pubLocked |-> FALSE, overflow |-> FALSE,
               disorder |-> FALSE, resyncLocked |-> FALSE, detached |-> FALSE,
               race |-> FALSE, over |-> FALSE, beginClosed |-> FALSE,
               spin |-> FALSE]

-----------------------------------------------------------------------------
\* Taking and releasing locks held across steps.

\* In English: "p, at state from, takes the free lock l and moves to to."
\* Literally: "Acquire(p, l, from, to) holds when pc[p] = from and own[l] =
\* None; then own[l] becomes p, the order pairs from p's held locks to l
\* are recorded and pc[p] becomes to."
Acquire(p, l, from, to) ==
    /\ pc[p] = from /\ own[l] = None
    /\ own' = [own EXCEPT ![l] = p]
    /\ edges' = AddE(EH(Held(p), {l}))
    /\ pc' = [pc EXCEPT ![p] = to]
    /\ UNCHANGED <<arg, g, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "p releases the exclusive lock l."
\* Literally: "Release(p, l, from, to): pc[p] = from and own[l] = p; own[l]
\* becomes None and pc[p] becomes to."
Release(p, l, from, to) ==
    /\ pc[p] = from /\ own[l] = p
    /\ own' = [own EXCEPT ![l] = None]
    /\ pc' = [pc EXCEPT ![p] = to]
    /\ UNCHANGED <<arg, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Whether G can be taken for read now: a pending writer
\* blocks new readers (sync.RWMutex)."
\* Literally: "GReadable is: the set of pending writers is empty."
GReadable == g.q = {}

\* In English: "Whether a network handler may read a ledger field now
\* through the reader function s: today every one takes ls.RLock, which
\* waits while the apply loop holds ls for write; reading an atomic
\* snapshot (the target's tip.Reader) never waits. LsStay names the reader
\* functions a target fix leaves on ls.RLock. The functions are
\* "mithril" (mithrilLedgerSlotSnapshot chainsync.go:522 and
\* mithrilTrustBoundaryPoint state.go:13792), "audit"
\* (validationStateSnapshot chainsync.go:516, from every caller of
\* flushPendingBlockfetchBlocksDeferred 8307, the fork-candidate install
\* included), "switch" (PrimaryChainTip state.go:14119 from
\* chainSwitchNeedsFreshCursorLocked 2024) and "recover" (the
\* lastLocalRollback read of RecoverAfterLocalRollback 4674, under CS
\* only)."
\* Literally: "LsOn(s) is LsRead or s in LsStay; LsReadable(s) is: not
\* LsOn(s), or nobody holds LS for write."
LsOn(s) == LsRead \/ s \in LsStay
LsReadable(s) == ~LsOn(s) \/ g.lw = None

\* In English: "Move p on to nxt. Going to finish with nothing to publish,
\* p releases every lock it holds and goes home in the same step: the
\* release is the only thing the separate finish step would do, and no
\* other goroutine can tell the two apart. A goroutine at rest keeps no
\* scratch record: every start writes the fields it reads, so a leftover
\* record would only split states nothing can tell apart."
\* Literally: "Leave(p, nxt): if nxt is "fin" and pend[p] is empty, every
\* lock p holds becomes free, p leaves G's readers, arg[p] becomes NoArg
\* and pc[p] becomes Home(p); otherwise own, g and arg are unchanged and
\* pc[p] becomes nxt."
Leave(p, nxt) ==
    IF nxt = "fin" /\ pend[p] = <<>>
    THEN /\ own' = [l \in ExLocks |-> IF own[l] = p THEN None ELSE own[l]]
         /\ g' = [g EXCEPT !.r = @ \ {p}]
         /\ arg' = [arg EXCEPT ![p] = NoArg]
         /\ pc' = [pc EXCEPT ![p] = Home(p)]
    ELSE /\ UNCHANGED <<own, g, arg>>
         /\ pc' = [pc EXCEPT ![p] = nxt]

\* In English: "Where a header handler goes once it has handled one header:
\* a replay with more buffered headers goes on to the next one, still under
\* CS; anything else finishes."
\* Literally: "AfterHdr(p) is "hn" if p is rp or iw and its replay queue is
\* non-empty, else "fin"."
AfterHdr(p) == IF p \in {"rp", "iw"} /\ arg[p].rq # <<>> THEN "hn" ELSE "fin"

-----------------------------------------------------------------------------
\* The chain-sync subscriber [N1]

\* In English: "Peer x delivers its next header; the subscriber starts on it."
\* MaxSend bounds the headers a peer delivers in all, re-served ones
\* included; it only disables steps, so it adds no behaviour, and it
\* never binds at 99.
\* Literally: "CsHeader(x): cs is idle, x has a header left and has sent
\* fewer than MaxSend; x's sent count goes up, cs records the header (number, index, kind "d") and
\* takes CS, which must be free (receiving the event and locking are one
\* step: nothing else reads what cs received)."
CsHeader(x) ==
    /\ pc["cs"] = "idle" /\ h.next[x] <= NB /\ h.cnt[x] < MaxSend
    /\ own["CS"] = None
    /\ h' = [h EXCEPT !.cnt[x] = @ + 1, !.next[x] = @ + 1]
    /\ arg' = [arg EXCEPT !["cs"] = [NoArg EXCEPT !.x = x, !.n = h.next[x],
                                     !.i = h.cnt[x] + 1]]
    /\ own' = [own EXCEPT !["CS"] = "cs"]
    /\ pc' = [pc EXCEPT !["cs"] = "hc"]
    /\ UNCHANGED <<g, edges, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Peer x rolls back the tip block; the subscriber starts on it
\* and takes CS in the same step, as CsHeader does: holding nothing while
\* it waits, it cannot be part of a lock cycle, and its guards cannot turn
\* false while it waits (only cs itself shortens the chain)."
\* Literally: "CsRollback(x): cs is idle, a rollback is left, the chain is
\* non-empty and CS is free; cs records x and takes CS."
CsRollback(x) ==
    /\ pc["cs"] = "idle" /\ h.rb < MaxRollbacks /\ Len(c.chain) >= 1
    /\ own["CS"] = None
    /\ h' = [h EXCEPT !.rb = @ + 1]
    /\ arg' = [arg EXCEPT !["cs"] = [NoArg EXCEPT !.x = x]]
    /\ own' = [own EXCEPT !["CS"] = "cs"]
    /\ pc' = [pc EXCEPT !["cs"] = "rr"]
    /\ UNCHANGED <<g, edges, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Header admission [N2]: under BF, decide whether the header
\* is buffered (its peer is not the pipeline owner and it does not fit the
\* header tip) or goes on to admission, which makes its peer the owner."
\* Literally: "Claim(p): pc[p] = "hc", BF and BH are free and the
\* LeafWrapsCall mutation is off. If Owner is another peer and n is not
\* Tip + 1, <<i, n>> is appended to x's buffer and p moves on; otherwise x
\* becomes the owner and p goes to "hg"."
Claim(p) ==
    /\ pc[p] = "hc" /\ ~(LeafWrapsCall /\ IsTarget)
    /\ own["BF"] = None /\ own["BH"] = None
    /\ LET x == arg[p].x
           buffer == Owner # None /\ Owner # x /\ arg[p].n # Tip + 1
       IN IF buffer
          THEN /\ h' = [h EXCEPT !.owner = Owner,
                                 !.buf[x] = Append(@, <<arg[p].i, arg[p].n>>)]
               /\ edges' = AddE(EH(Held(p), {"BF", "BH"}))
               /\ Leave(p, AfterHdr(p))
          ELSE /\ h' = [h EXCEPT !.owner = x]
               /\ edges' = AddE(EH(Held(p), {"BF"}))
               /\ pc' = [pc EXCEPT ![p] = "hg"]
               /\ UNCHANGED <<own, g, arg>>
    /\ UNCHANGED <<f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Mutation (target): buffering takes the buffer leaf lock
\* first and calls into fetch.Queue (BF) while holding it."
\* Literally: "ClaimLeafA(p): with LeafWrapsCall in the target, p at "hc"
\* takes BH and moves to "hx". ClaimLeafB(p): at "hx" with BF free, p
\* decides as Claim does, records the pair for BF and releases BH."
ClaimLeafA(p) ==
    /\ LeafWrapsCall /\ IsTarget
    /\ Acquire(p, "BH", "hc", "hx")
ClaimLeafB(p) ==
    /\ pc[p] = "hx" /\ own["BF"] = None
    /\ LET x == arg[p].x
           buffer == Owner # None /\ Owner # x /\ arg[p].n # Tip + 1
       IN /\ h' = IF buffer
                  THEN [h EXCEPT !.owner = Owner,
                                 !.buf[x] = Append(@, <<arg[p].i, arg[p].n>>)]
                  ELSE [h EXCEPT !.owner = x]
          /\ pc' = [pc EXCEPT ![p] = IF buffer THEN AfterHdr(p) ELSE "hg"]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ own' = [own EXCEPT !["BH"] = None]
    /\ UNCHANGED <<arg, g, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Pin the generation (G for read) and call
\* chain.AddBlockHeader [N3]: a header that fits is queued, one at or
\* behind the tip is dropped as a duplicate, one ahead of the tip is a
\* mismatch. The peer's header history is recorded first."
\* Literally: "PinAdd(p): pc[p] = "hg" and G is readable; p joins G's
\* readers and the history pairs are recorded. If n = Tip + 1, n is queued,
\* the header handled, and p goes to "hr" with ret "adm"; if n <= Tip the
\* header is handled and ret is "drop"; else p goes to "hm"."
PinAdd(p) ==
    /\ pc[p] = "hg" /\ GReadable
    /\ g' = [g EXCEPT !.r = @ \cup {p}]
    /\ edges' = AddE(EH(Held(p), {"G"}) \cup HistE(Held(p) \cup {"G"}))
    /\ LET x == arg[p].x
           n == arg[p].n
           hd == Handle(h, hist, x, arg[p].k, arg[p].i)
       IN CASE n = Tip + 1 ->
                 /\ h' = [hd[1] EXCEPT !.hq = Append(@, n)]
                 /\ hist' = hd[2]
                 /\ arg' = [arg EXCEPT ![p].ret = "adm"]
                 /\ pc' = [pc EXCEPT ![p] = "hr"]
            [] n <= Tip ->
                 /\ h' = hd[1]
                 /\ hist' = hd[2]
                 /\ arg' = [arg EXCEPT ![p].ret = "drop"]
                 /\ pc' = [pc EXCEPT ![p] = "hr"]
            [] OTHER ->
                 /\ UNCHANGED <<h, arg, hist>>
                 /\ pc' = [pc EXCEPT ![p] = "hm"]
    /\ UNCHANGED <<own, f, t, c, bus, pend, closed, sig>>

\* In English: "With ForkMismatch, a header whose number fits the header
\* tip can still fail to fit (a peer on a fork: the previous hash differs,
\* chainsync.go:5058-5070), so it takes the mismatch path with the pin held
\* while the queue is intact. The one-chain model cannot produce that
\* otherwise."
\* Literally: "PinFork(p): ForkMismatch, pc[p] = "hg", G readable and n =
\* Tip + 1; p joins G's readers, the pairs are recorded, p goes to "hm"."
PinFork(p) ==
    /\ ForkMismatch /\ pc[p] = "hg" /\ GReadable /\ arg[p].n = Tip + 1
    /\ g' = [g EXCEPT !.r = @ \cup {p}]
    /\ edges' = AddE(EH(Held(p), {"G"}) \cup HistE(Held(p) \cup {"G"}))
    /\ pc' = [pc EXCEPT ![p] = "hm"]
    /\ UNCHANGED <<arg, own, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "A header that does not fit: under BF, with G still pinned,
\* the queue is cleared [chainsync.go:5302], then the resync request for
\* its peer runs on the leaf locks."
\* Literally: "Mismatch(p): pc[p] = "hm", BF and BH free; the queue and
\* owner are cleared, the header handled, the resync for x applied, and p
\* goes to "hr" with ret "drop"."
Mismatch(p) ==
    /\ pc[p] = "hm" /\ own["BF"] = None /\ own["BH"] = None
    /\ LET x == arg[p].x
           hd == Handle(h, hist, x, arg[p].k, arg[p].i)
       IN /\ h' = RsH([hd[1] EXCEPT !.hq = <<>>, !.owner = None], x)
          /\ hist' = hd[2]
          /\ bus' = RsBus(bus, x)
          /\ pend' = RsPend(pend, p, bus, x)
    /\ edges' = AddE(EH(Held(p), {"BF"} \cup RsLeaves))
    /\ arg' = [arg EXCEPT ![p].ret = "drop"]
    /\ pc' = [pc EXCEPT ![p] = "hr"]
    /\ UNCHANGED <<own, g, f, t, c, closed, sig>>

\* In English: "Release the G pin. An admitted header then either starts
\* block-fetch (enough headers queued) or arms the flush timer [N4]; the
\* timer is not armed once closed."
\* Literally: "HdrRelease(p): pc[p] = "hr"; p leaves G's readers. If ret is
\* "adm" and the queue holds at least MinBatch headers, p goes to "hf";
\* if ret is "adm" with fewer, the flush timer is armed unless closed (and
\* the pairs for FL recorded) and p moves on; otherwise p moves on."
HdrRelease(p) ==
    /\ pc[p] = "hr"
    /\ IF arg[p].ret = "adm" /\ Len(h.hq) >= MinBatch
       THEN /\ pc' = [pc EXCEPT ![p] = "hf"]
            /\ g' = [g EXCEPT !.r = @ \ {p}]
            /\ UNCHANGED <<t, edges, own, arg>>
       ELSE /\ IF AfterHdr(p) = "fin" /\ pend[p] = <<>>
               THEN Leave(p, "fin")
               ELSE /\ g' = [g EXCEPT !.r = @ \ {p}]
                    /\ pc' = [pc EXCEPT ![p] = AfterHdr(p)]
                    /\ UNCHANGED <<own, arg>>
            /\ IF arg[p].ret = "adm"
               THEN /\ t' = [t EXCEPT !.fl = ~closed]
                    /\ edges' = AddE(EH(Held(p) \ {"G"}, {"FL"}))
               ELSE UNCHANGED <<t, edges>>
    /\ UNCHANGED <<h, f, c, bus, pend, closed, sig, hist>>

\* In English: "Start block-fetch for the queued headers [chainsync.go:5453]:
\* under BF, unless a batch runs or a continuation is pending."
\* Literally: "HdrFetch(p): pc[p] = "hf" and BF free; the pair for BF is
\* recorded. If BusyCheck holds and a batch is on or a continuation
\* pending, or the queue is closed (stopped, ErrClosed [Q1]), p moves on;
\* else p takes BF and dispatches to its header's peer, returning to
\* "hdn"."
HdrFetch(p) ==
    /\ pc[p] = "hf" /\ own["BF"] = None
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ IF (BusyCheck /\ Busy) \/ f.closed
       THEN /\ pc' = [pc EXCEPT ![p] = AfterHdr(p)]
            /\ UNCHANGED <<own, arg>>
       ELSE /\ own' = [own EXCEPT !["BF"] = p]
            /\ arg' = [arg EXCEPT ![p].y = arg[p].x, ![p].ret = "hdn"]
            /\ pc' = [pc EXCEPT ![p] = "d0"]
    /\ UNCHANGED <<g, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "A fork that extends from the current tip [N15]: the one
\* honest chain cannot tell a fork path from the queue, so an admitted
\* header may instead resolve as one (at most StartOver times). The pin is
\* released first. A batch on another peer is left running. One on this
\* peer is torn down: its received blocks are flushed to the chain, its
\* request stays in the table (held) with the discard latch armed, and the
\* watchdog is stopped. Then it dispatches to this peer with no Busy check
\* -- unless a reservation fix makes it defer to a pending continuation or
\* waiting dispatch, which then fetches the queue."
\* Literally: "HdrRestart(p): StartOver > h.fr, pc[p] = "hr" with ret
\* "adm", BF free, and no batch on for a peer other than x; the restart
\* count goes up and the pair for BF is recorded. If Reserve is not "none"
\* and a continuation or reservation is pending, p moves on as HdrRelease
\* does without arming the flush timer. Otherwise p leaves G's readers and
\* takes BF; a batch on for x is flushed as Fl does and torn down with x's
\* request moved from tracked to held and one more discard, the watchdog
\* disarmed; and p dispatches to x returning to "hdn"."
HdrRestart(p) ==
    /\ StartOver > h.fr /\ pc[p] = "hr" /\ arg[p].ret = "adm"
    /\ own["BF"] = None
    /\ LET x == arg[p].x
           r == Fl(c.chain, h.hq, f.pb, f.gen = c.gen)
       IN /\ ~(f.on /\ f.peer # x)
          /\ edges' = AddE(EH(Held(p) \ {"G"}, {"BF"}))
          /\ IF Reserve # "none" /\ (f.cont \/ f.rsv)
             THEN /\ h' = [h EXCEPT !.fr = @ + 1]
                  /\ IF AfterHdr(p) = "fin" /\ pend[p] = <<>>
                     THEN Leave(p, "fin")
                     ELSE /\ g' = [g EXCEPT !.r = @ \ {p}]
                          /\ pc' = [pc EXCEPT ![p] = AfterHdr(p)]
                          /\ UNCHANGED <<own, arg>>
                  /\ UNCHANGED <<f, t, c, sig>>
             ELSE /\ g' = [g EXCEPT !.r = @ \ {p}]
                  /\ sig' = IF f.on THEN Wake(sig) ELSE sig
                  /\ own' = [own EXCEPT !["BF"] = p]
                  /\ arg' = [arg EXCEPT ![p].y = x, ![p].ret = "hdn"]
                  /\ pc' = [pc EXCEPT ![p] = "d0"]
                  /\ IF f.on
                     THEN /\ r[3] = 0 \/ LsReadable("audit")
                          /\ c' = [c EXCEPT !.chain = r[1]]
                          /\ h' = [h EXCEPT !.fr = @ + 1, !.hq = r[2]]
                          /\ f' = [f EXCEPT !.on = FALSE, !.pb = <<>>,
                                             !.gen = 0,
                                             !.tracked[x] = @ - 1,
                                             !.held[x] = @ + 1,
                                             !.discard[x] = @ + 1]
                          /\ t' = [t EXCEPT !.wd = FALSE, !.fresh = FALSE]
                     ELSE /\ h' = [h EXCEPT !.fr = @ + 1]
                          /\ UNCHANGED <<f, t, c>>
    /\ UNCHANGED <<bus, pend, closed, hist>>

\* In English: "Back from a dispatch started by a header: release BF."
\* Literally: "HdrDone(p): at "hdn" holding BF, p releases BF and moves on
\* (through Leave when it finishes)."
HdrDone(p) ==
    /\ pc[p] = "hdn" /\ own["BF"] = p
    /\ IF AfterHdr(p) = "fin"
       THEN Leave(p, "fin")
       ELSE /\ own' = [own EXCEPT !["BF"] = None]
            /\ pc' = [pc EXCEPT ![p] = AfterHdr(p)]
            /\ UNCHANGED <<g, arg>>
    /\ UNCHANGED <<edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "The next buffered header of a replay."
\* Literally: "HdrNext(p): pc[p] = "hn"; the head <<i, n>> of the replay
\* queue becomes the current header (kind "r") and p goes back to "hc"."
HdrNext(p) ==
    /\ pc[p] = "hn"
    /\ LET e == Head(arg[p].rq)
       IN arg' = [arg EXCEPT ![p].i = e[1], ![p].n = e[2], ![p].k = "r",
                             ![p].rq = Tail(@)]
    /\ pc' = [pc EXCEPT ![p] = "hc"]
    /\ UNCHANGED <<own, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "A chain-sync rollback [N12] holding CS, the gather lock GA
\* (state.go:5585), BF and W: the
\* chain loses its tip block and, under the chain's own mutex, its queued
\* headers (chain/chain.go:2646); the generation moves, so blocks of a batch
\* requested before are discarded. Then, W released, the owner is cleared
\* and the peer re-serves headers from the new tip."
\* Literally: "RbChain(p): pc[p] = "r3"; the chain drops its last block,
\* the queue is emptied, applied is capped at the new length, the
\* generation goes up by one, W is released and p goes to "r4".
\* RbQueue(p): pc[p] = "r4"; the owner is cleared, BF and GA are released,
\* x's next header is the new tip + 1. (Dingo keeps GA until the ledger
\* rollback after it finishes; that part is specs/ledgerstate-write's.)"
RbChain(p) ==
    /\ pc[p] = "r3"
    /\ c' = [c EXCEPT !.chain = Front(c.chain),
                      !.applied = IF c.applied < Len(c.chain) THEN c.applied
                                  ELSE Len(c.chain) - 1,
                      !.gen = c.gen + 1]
    /\ h' = [h EXCEPT !.hq = <<>>]
    /\ own' = [own EXCEPT !["W"] = None]
    /\ arg' = [arg EXCEPT ![p].ret = IF c.applied >= Len(c.chain) THEN "mv"
                                     ELSE ""]
    /\ pc' = [pc EXCEPT ![p] = "r4"]
    /\ UNCHANGED <<g, edges, f, t, bus, pend, closed, sig, hist>>
RbQueue(p) ==
    /\ pc[p] = "r4"
    /\ h' = [h EXCEPT !.owner = None, !.next[arg[p].x] = Len(c.chain) + 1]
    /\ own' = [own EXCEPT !["BF"] = None, !["GA"] = None]
    /\ pc' = [pc EXCEPT ![p] = "r5"]
    /\ UNCHANGED <<arg, g, edges, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "The ledger half of the peer rollback [F-C1]
\* (rollbackWithBlocksAndIntentOptions state.go:5296-5298, reached from
\* rollbackChainAndStateDeferredDepthIf 5687 with CS and RB still held):
\* when the rollback moved the ledger tip (the removed block was applied;
\* a point ahead of the durable tip returns early at 4739), it publishes a
\* LocalLedgerRollback resync. Today that is an inline EventBus.Publish
\* (publishLocalLedgerRollback 4584) with CS and RB held, whose subscriber
\* (RecoverAfterLocalRollback, ouroboros/chainsync.go:4203) takes CS; with
\* ResyncInline = FALSE (a fix, not the refactor) it is queued on
\* pendingPublishes like every other resync."
\* Literally: "RbPub(p): pc[p] = "r5". If ret is "mv": with ResyncInline
\* "L" is put first in pend[p], resyncLocked is recorded and p goes to
\* "pubL"; otherwise "L" is appended to pend[p] and p goes to "fin". If
\* ret is not "mv", p goes to "fin"."
RbPub(p) ==
    /\ pc[p] = "r5"
    /\ IF arg[p].ret = "mv"
       THEN IF ResyncInline
            THEN /\ pend' = [pend EXCEPT ![p] = <<"L">> \o @]
                 /\ hist' = [hist EXCEPT !.resyncLocked = TRUE]
                 /\ pc' = [pc EXCEPT ![p] = "pubL"]
            ELSE /\ pend' = [pend EXCEPT ![p] = Append(@, "L")]
                 /\ pc' = [pc EXCEPT ![p] = "fin"]
                 /\ UNCHANGED hist
       ELSE /\ pc' = [pc EXCEPT ![p] = "fin"]
            /\ UNCHANGED <<pend, hist>>
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, closed, sig>>

\* F-C1's second route. reconcileLivePrimaryChainLedgerDivergence
\* (state.go 12767 at 88c6bfcca; 13235 on main 25cf8b57e) runs
\* reconcilePrimaryChainTipWithLedgerTip under withRollbackBoundary (RB),
\* which publishes LocalLedgerRollback inline (12448, 12710; main 12916,
\* 13178) before RB is released. Two callers hold CS: a peer rollback
\* refused as deeper than k (handleEventChainsyncRollback, chainsync.go
\* 3421; main 3932) and fork resolution deeper than k on the header path
\* (tryResolveForkPinned 6310 from handleEventChainsyncBlockHeaderWithPending
\* 4805; main 6879 from 5346), which has released the generation pin
\* (6285-6289; main 6858) and the fetch lock (fetch.Do around
\* clearQueuedHeaders) first. Whether the ledger and the primary chain
\* diverged is not modelled: every reconcile publishes (drift).

\* In English: "A peer rollback the chain refuses as deeper than k: the
\* subscriber takes CS (as CsRollback does), nothing on the chain changes,
\* and the handler goes on to reconcile."
\* Literally: "CsRollbackDeep(x): "rb" in ReconcileFrom, cs idle, a
\* rollback left, the chain non-empty and CS free; cs records x, takes CS
\* and goes to "vr"."
CsRollbackDeep(x) ==
    /\ "rb" \in ReconcileFrom
    /\ pc["cs"] = "idle" /\ h.rb < MaxRollbacks /\ Len(c.chain) >= 1
    /\ own["CS"] = None
    /\ h' = [h EXCEPT !.rb = @ + 1]
    /\ arg' = [arg EXCEPT !["cs"] = [NoArg EXCEPT !.x = x]]
    /\ own' = [own EXCEPT !["CS"] = "cs"]
    /\ pc' = [pc EXCEPT !["cs"] = "vr"]
    /\ UNCHANGED <<g, edges, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "A header that does not fit, resolved as a fork deeper than
\* k: under BF the queue and owner are cleared, the header is handled, the
\* pin is released, and the handler goes on to reconcile instead of
\* requesting a resync."
\* Literally: "MismatchDeep(p): "hdr" in ReconcileFrom, pc[p] = "hm" and
\* BF free; the queue and owner are cleared, the header handled, p leaves
\* G's readers, the pair for BF is recorded and p goes to "vr"."
MismatchDeep(p) ==
    /\ "hdr" \in ReconcileFrom
    /\ pc[p] = "hm" /\ own["BF"] = None
    /\ LET hd == Handle(h, hist, arg[p].x, arg[p].k, arg[p].i)
       IN /\ h' = [hd[1] EXCEPT !.hq = <<>>, !.owner = None]
          /\ hist' = hd[2]
    /\ g' = [g EXCEPT !.r = @ \ {p}]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ pc' = [pc EXCEPT ![p] = "vr"]
    /\ UNCHANGED <<arg, own, f, t, c, bus, pend, closed, sig>>

\* In English: "With RB taken, the reconcile publishes LocalLedgerRollback:
\* inline with CS and RB held today, or, with ReconcileInline = FALSE (a
\* fix), queued on pendingPublishes and published after the unlock."
\* Literally: "RcPub(p): pc[p] = "vp". With ReconcileInline "L" is put
\* first in pend[p], resyncLocked is recorded and p goes to "pubL";
\* otherwise "L" is appended to pend[p] and p goes to "fin"."
RcPub(p) ==
    /\ pc[p] = "vp"
    /\ IF ReconcileInline
       THEN /\ pend' = [pend EXCEPT ![p] = <<"L">> \o @]
            /\ hist' = [hist EXCEPT !.resyncLocked = TRUE]
            /\ pc' = [pc EXCEPT ![p] = "pubL"]
       ELSE /\ pend' = [pend EXCEPT ![p] = Append(@, "L")]
            /\ pc' = [pc EXCEPT ![p] = "fin"]
            /\ UNCHANGED hist
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, closed, sig>>

-----------------------------------------------------------------------------
\* Dispatch [N5], by any goroutine holding BF; returns to arg[p].ret with
\* BF held.

\* In English: "Begin the batch under BF: stop the flush timer, take the
\* whole queue as the range, track the request, arm the watchdog, release
\* BF and call RequestRange: the peer will answer with the range's blocks
\* then BatchDone, or (a bounded number of times) BatchDone alone."
\* Literally: "DBegin(p): pc[p] = "d0"; the flush timer is stopped and the
\* pairs for FL and RDY recorded. With an empty queue p returns to ret.
\* Otherwise the batch is on for y at the current generation with y's
\* tracked count up, the watchdog armed (no fired generation is current),
\* y's responses get every queued block followed by 0 (BatchDone) or, while
\* empties remain, just 0, BF is released and p goes to "db" if it
\* returns to a header handler, home (with no scratch record) if it holds
\* nothing else and has nothing to publish, else to "fin". Only when y has
\* nothing left to drain (DWait otherwise). The begin records whether a
\* batch was already on: nothing re-checks that after the drain wait
\* [N15], and Ready is assigned, not reopened. Either outcome ends a
\* reservation; with nothing queued the batch stays idle, which wakes the
\* AwaitBatchEnd waiter only with IdleWake. A begin records whether the
\* queue was already closed (NoBeginAfterClosed): the begin runs in
\* the hold that checked stopped(ctx), so only an exit that skips BF can
\* get in between [Q1]."
DBegin(p) ==
    /\ pc[p] = "d0" /\ ~Drain(arg[p].y)
    /\ edges' = AddE(EH(Held(p), {"FL", "RDY"}))
    /\ IF h.hq = <<>>
       THEN /\ t' = [t EXCEPT !.fl = FALSE]
            /\ f' = [f EXCEPT !.rsv = FALSE]
            /\ sig' = IF IdleWake THEN Wake(sig) ELSE sig
            /\ pc' = [pc EXCEPT ![p] = arg[p].ret]
            /\ UNCHANGED <<own, arg, hist>>
       ELSE LET y == arg[p].y
                b == h.hq
                full == [i \in 1..Len(b) + 1 |-> IF i <= Len(b) THEN b[i] ELSE 0]
                f1 == [f EXCEPT !.on = TRUE, !.peer = y, !.gen = c.gen,
                                !.pb = <<>>, !.tracked[y] = @ + 1,
                                !.rsv = FALSE,
                                !.bg = IF AwCaller THEN @ + 1
                                       ELSE IF AwOn THEN 1 - @ ELSE @]
            IN /\ hist' = [hist EXCEPT !.over = @ \/ f.on,
                                       !.beginClosed = @ \/ f.closed
                                                       \/ (SplitOn /\ p = "fw" /\ closed)]
               /\ UNCHANGED sig
               /\ own' = [own EXCEPT !["BF"] = None]
               /\ \/ /\ \/ f' = [f1 EXCEPT !.net[y] = @ \o full]
                        \/ /\ f.empties < MaxEmpty
                           /\ f' = [f1 EXCEPT !.net[y] = Append(@, 0),
                                              !.empties = @ + 1]
                     /\ t' = [t EXCEPT !.fl = FALSE, !.wd = TRUE, !.fresh = FALSE]
                     /\ pc' = [pc EXCEPT ![p] =
                              CASE arg[p].ret = "hdn" -> "db"
                                [] pend[p] = <<>> /\ Held(p) = {"BF"} -> Home(p)
                                [] OTHER -> "fin"]
                     /\ arg' = IF pc'[p] = Home(p) THEN [arg EXCEPT ![p] = NoArg]
                               ELSE arg
                  \* BlockOn: the RequestRange blocks (once) until y's
                  \* connection is recycled; the watchdog is armed first.
                  \/ /\ BlockOn /\ t.blk = 0
                     /\ f' = [f1 EXCEPT !.blk = y]
                     /\ t' = [t EXCEPT !.fl = FALSE, !.wd = TRUE, !.fresh = FALSE,
                                       !.blk = 1]
                     /\ pc' = [pc EXCEPT ![p] = "rq"]
                     /\ UNCHANGED arg
    /\ UNCHANGED <<g, h, c, bus, pend, closed>>

\* In English: "The drain wait [N15]: y still has a request in the table,
\* so the flush timer is stopped and BF released until it drains. Busy
\* stays false meanwhile, unless the reservation fix marks the wait."
\* Literally: "DWait(p): pc[p] = "d0" and Drain(y); the flush timer is
\* stopped and the pair for FL recorded, BF is released, the reservation is
\* set if Reserve is "full", and p goes to "dw"."
DWait(p) ==
    /\ pc[p] = "d0" /\ Drain(arg[p].y)
    /\ edges' = AddE(EH(Held(p), {"FL"}))
    /\ t' = [t EXCEPT !.fl = FALSE]
    /\ own' = [own EXCEPT !["BF"] = None]
    /\ f' = [f EXCEPT !.rsv = (Reserve = "full")]
    /\ pc' = [pc EXCEPT ![p] = "dw"]
    /\ UNCHANGED <<arg, g, h, c, bus, pend, closed, sig, hist>>

\* In English: "The drained connection wakes the waiter, which takes BF
\* again and re-checks from the top of the dispatch (the loop in
\* waitForBlockfetchRequestLockedWithSignal); nothing else is re-checked."
\* Literally: "DWake(p): pc[p] = "dw", y has nothing to drain and BF is
\* free; p takes BF, the pair is recorded and p goes back to "d0"."
DWake(p) ==
    /\ pc[p] = "dw" /\ ~Drain(arg[p].y) /\ own["BF"] = None
    /\ own' = [own EXCEPT !["BF"] = p]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ pc' = [pc EXCEPT ![p] = "d0"]
    /\ UNCHANGED <<arg, g, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "The drain wait times out (blockfetchBusyTimeout, 30 s;
\* bounded with the watchdog's firings): the dispatch fails and every
\* caller retries on another connection (the continuation's
\* selectRetryBlockfetchConn, the restart's active connection, the
\* header path's fallback, the watchdog's next connection). The request
\* that did not drain stays in the table. With no other connection the
\* code drops the queue and resyncs; every config has two peers or more,
\* so that branch is left out."
\* Literally: "DTimeout(p): pc[p] = "dw", BF free, firings remain and some
\* peer r differs from y; p takes BF, one firing is used, and p dispatches
\* to such an r from "d0"."
DTimeout(p) ==
    /\ pc[p] = "dw" /\ own["BF"] = None /\ t.fires < MaxTimeouts
    /\ \E r \in Peers \ {arg[p].y} :
         arg' = [arg EXCEPT ![p].y = r]
    /\ own' = [own EXCEPT !["BF"] = p]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ t' = [t EXCEPT !.fires = @ + 1]
    /\ pc' = [pc EXCEPT ![p] = "d0"]
    /\ UNCHANGED <<g, h, f, c, bus, pend, closed, sig, hist>>

\* In English: "A header handler, still holding CS, takes BF again to bind
\* the request ID and returns. A worker holding nothing else would only
\* take BF to bind and release it again, which cannot close a lock cycle
\* (attribution of late answers is specs/blockfetch-client's subject), so
\* it finishes straight after the send."
\* Literally: "DBind(p): p takes BF at "db" and goes to ret."
DBind(p) == Acquire(p, "BF", "db", arg[p].ret)

-----------------------------------------------------------------------------
\* Starting a continuation [N7], by a goroutine holding BF.

\* In English: "Set the pending flag. Today: under CONT, if not closed,
\* start a worker goroutine in a free slot (with ContGateUnlocked the
\* closed check and the start are separate steps). Target: signal the fetch
\* worker. ff is the fetch state to start from and next where p goes."
\* Literally: "ContStart(p, ff, next): in the target the pending flag and
\* the cont signal are set (on ss: the signals after any broadcast the
\* caller makes) and p goes to next; today with ContGateUnlocked
\* the flag is set unless closed and p goes to "bsp" (or next if closed);
\* otherwise the pair for CONT is recorded, the flag set unless closed,
\* and unless closed a free slot is started at "k0" (overflow is recorded
\* if none is free)."
ContStart(p, ff, ss, next) ==
    IF IsTarget
    THEN /\ f' = [ff EXCEPT !.cont = TRUE]
         /\ sig' = [ss EXCEPT !.cont = TRUE]
         /\ pc' = [pc EXCEPT ![p] = next]
         /\ UNCHANGED hist
    ELSE IF ContGateUnlocked
    THEN /\ f' = [ff EXCEPT !.cont = ~closed]
         /\ pc' = [pc EXCEPT ![p] = IF closed THEN next ELSE "bsp"]
         /\ UNCHANGED <<sig, hist>>
    ELSE /\ f' = [ff EXCEPT !.cont = ~closed]
         /\ UNCHANGED sig
         /\ IF closed
            THEN /\ pc' = [pc EXCEPT ![p] = next]
                 /\ UNCHANGED hist
            ELSE IF \E s \in ContSlots : pc[s] = "off"
            THEN LET s == CHOOSE s \in ContSlots : pc[s] = "off" IN
                 /\ pc' = [pc EXCEPT ![p] = next, ![s] = "k0"]
                 /\ UNCHANGED hist
            ELSE /\ pc' = [pc EXCEPT ![p] = next]
                 /\ hist' = [hist EXCEPT !.overflow = TRUE]

\* In English: "The order pairs ContStart creates for p."
\* Literally: "ContE(p) is the pairs for p taking CONT today without the
\* mutation, else empty."
ContE(p) == IF IsTarget \/ ContGateUnlocked THEN {} ELSE EH(Held(p), {"CONT"})

\* In English: "Mutation step: start the worker after the closed check,
\* outside CONT."
\* Literally: "ContSpawn(p): pc[p] = "bsp"; a free slot is started at
\* "k0" (or overflow recorded) and p finishes."
ContSpawn(p) ==
    /\ pc[p] = "bsp"
    /\ IF \E s \in ContSlots : pc[s] = "off"
       THEN LET s == CHOOSE s \in ContSlots : pc[s] = "off" IN
            /\ pc' = [pc EXCEPT ![p] = "fin", ![s] = "k0"]
            /\ UNCHANGED hist
       ELSE /\ pc' = [pc EXCEPT ![p] = "fin"]
            /\ hist' = [hist EXCEPT !.overflow = TRUE]
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, sig>>

\* In English: "A continuation worker: take BF, clear the pending flag, and
\* unless closed dispatch the queued range to some peer
\* (selectInitialBlockfetchConn). Clearing the flag can make the batch
\* idle, so today's code signals capacity there (chainsync.go:7824,
\* 7865, 7870); with IdleWake the waiter is woken there too."
\* With the split [Q6] the gate is the pump's seal, f.closed: the pump
\* cannot read the ledger's flag.
\* Literally: "ContRun(p): pc[p] = "k0" and BF free; p takes BF and the
\* pending flag is cleared; if closed (sealed, with the split) p
\* finishes, else for some peer y it dispatches to y returning to "fin"."
ContRun(p) ==
    /\ pc[p] = "k0" /\ own["BF"] = None
    /\ own' = [own EXCEPT !["BF"] = p]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ f' = [f EXCEPT !.cont = FALSE]
    /\ sig' = IF IdleWake THEN Wake(sig) ELSE sig
    /\ IF IF SplitOn THEN f.closed ELSE closed
       THEN /\ pc' = [pc EXCEPT ![p] = "fin"]
            /\ UNCHANGED arg
       ELSE \E y \in Peers :
            /\ arg' = [arg EXCEPT ![p].y = y, ![p].ret = "fin"]
            /\ pc' = [pc EXCEPT ![p] = "d0"]
    /\ UNCHANGED <<g, h, t, c, bus, pend, closed, hist>>

-----------------------------------------------------------------------------
\* The block-fetch subscriber [N6]

\* In English: "The next answer from peer x reaches the subscriber, in
\* order per connection."
\* Literally: "BfTake(x): bf is idle and x's responses are non-empty; the
\* head goes to bf's scratch record and bf takes BF, which must be free."
BfTake(x) ==
    /\ pc["bf"] = "idle" /\ f.net[x] # <<>> /\ own["BF"] = None
    /\ f' = [f EXCEPT !.net[x] = Tail(@)]
    /\ arg' = [arg EXCEPT !["bf"] = [NoArg EXCEPT !.x = x, !.n = Head(f.net[x])]]
    /\ own' = [own EXCEPT !["BF"] = "bf"]
    /\ pc' = [pc EXCEPT !["bf"] = "b2"]
    /\ UNCHANGED <<g, edges, h, t, c, bus, pend, closed, sig, hist>>

\* In English: "An answer of a torn-down request is ignored; its BatchDone
\* uses up one discard and, for a request a fork restart left in the
\* table, removes it there (CompleteFor), which ends a drain wait. Answers
\* on one connection arrive in send order, so the oldest torn-down
\* request's BatchDone comes first; the model takes a held one first,
\* which only matters if a watchdog teardown and a fork restart leave
\* requests on the same peer at once."
\* Literally: "BfDiscard: pc[bf] = "b2" and x's discard count is positive;
\* on BatchDone (0) the count goes down, and so does x's held count if
\* positive; bf finishes."
BfDiscard ==
    /\ pc["bf"] = "b2"
    /\ LET x == arg["bf"].x IN
       /\ f.discard[x] > 0
       /\ f' = IF arg["bf"].n = 0
               THEN [f EXCEPT !.discard[x] = @ - 1,
                              !.held[x] = IF @ > 0 THEN @ - 1 ELSE 0]
               ELSE f
    /\ Leave("bf", "fin")
    /\ UNCHANGED <<edges, h, t, c, bus, pend, closed, sig, hist>>

\* In English: "An answer for no running batch is ignored (a BatchDone still
\* releases its tracked request)."
\* Literally: "BfStale: pc[bf] = "b2", no discard for x and the batch is
\* not on for x; a BatchDone with x tracked lowers x's count; bf finishes."
BfStale ==
    /\ pc["bf"] = "b2"
    /\ LET x == arg["bf"].x IN
       /\ f.discard[x] = 0 /\ ~(f.on /\ f.peer = x)
       /\ f' = IF arg["bf"].n = 0 /\ f.tracked[x] > 0
               THEN [f EXCEPT !.tracked[x] = @ - 1] ELSE f
    /\ Leave("bf", "fin")
    /\ UNCHANGED <<edges, h, t, c, bus, pend, closed, sig, hist>>

\* In English: "A block for the running batch: verify it with BF released
\* (or, as a mutation, with BF held)."
\* Literally: "BfBlock: pc[bf] = "b2", no discard for x, the answer is a
\* block, the batch is on for x and a ledger field is readable (the Mithril
\* coverage check, chainsync.go:7031 -> 534, reads under ls.RLock); with
\* VerifyUnderFetch bf goes to "bvx", else releases BF and goes to "bv".
\* Without the apply loop nobody ever waits for G for write, so BfVerify
\* could never wait and records no pair (bf holds nothing there): bf goes
\* straight to "b3"."
BfBlock ==
    /\ pc["bf"] = "b2"
    /\ LET x == arg["bf"].x IN
       /\ f.discard[x] = 0 /\ arg["bf"].n > 0 /\ f.on /\ f.peer = x
    /\ LsReadable("mithril")
    /\ edges' = AddE(IF LsOn("mithril") THEN EH(Held("bf"), {"LS"}) ELSE {})
    /\ IF VerifyUnderFetch
       THEN /\ pc' = [pc EXCEPT !["bf"] = "bvx"]
            /\ UNCHANGED own
       ELSE /\ own' = [own EXCEPT !["BF"] = None]
            /\ pc' = [pc EXCEPT !["bf"] = IF ApplyOn THEN "bv" ELSE "b3"]
    /\ UNCHANGED <<arg, g, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Header verification's stable-context check takes G for read
\* for a moment (verify_header.go:573); a pending writer makes it wait."
\* Literally: "BfVerify: pc[bf] = "bv" and G readable; the pair for G is
\* recorded and bf goes to "b3". BfVerifyHeld: the same at "bvx", going to
\* "bvq"."
BfVerify ==
    /\ pc["bf"] = "bv" /\ GReadable
    /\ edges' = AddE(EH(Held("bf"), {"G"}))
    /\ pc' = [pc EXCEPT !["bf"] = "b3"]
    /\ UNCHANGED <<arg, own, g, h, f, t, c, bus, pend, closed, sig, hist>>
BfVerifyHeld ==
    /\ pc["bf"] = "bvx" /\ GReadable
    /\ edges' = AddE(EH(Held("bf"), {"G"}))
    /\ pc' = [pc EXCEPT !["bf"] = "bvq"]
    /\ UNCHANGED <<arg, own, g, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "After verification, with BF (taken again, or still held in
\* the mutation), a block whose batch is still running is queued for the
\* chain."
\* Literally: "BfQueue: pc[bf] = "b3" and BF free; bf takes BF, appends
\* the block to pb if the batch is on for x with no discard, releases BF
\* and is idle with no scratch record (one step: nothing else happens
\* under BF). BfQueueHeld: at "bvq" the same without taking BF."
BfQueue ==
    /\ pc["bf"] = "b3" /\ own["BF"] = None
    /\ edges' = AddE(EH(Held("bf"), {"BF"}))
    /\ LET x == arg["bf"].x IN
       f' = IF f.on /\ f.peer = x /\ f.discard[x] = 0
            THEN [f EXCEPT !.pb = Append(@, arg["bf"].n)] ELSE f
    /\ arg' = [arg EXCEPT !["bf"] = NoArg]
    /\ pc' = [pc EXCEPT !["bf"] = "idle"]
    /\ UNCHANGED <<own, g, h, t, c, bus, pend, closed, sig, hist>>
BfQueueHeld ==
    /\ pc["bf"] = "bvq"
    /\ LET x == arg["bf"].x IN
       f' = IF f.on /\ f.peer = x THEN [f EXCEPT !.pb = Append(@, arg["bf"].n)]
            ELSE f
    /\ Leave("bf", "fin")
    /\ UNCHANGED <<edges, h, t, c, bus, pend, closed, sig, hist>>

\* In English: "BatchDone for the running batch: release its request, stop
\* the watchdog, add the queued blocks to the chain and end the batch. Then
\* by the queue: empty -> drop the owner and, if some peer has buffered
\* headers (looked up under BH), start a replay; nothing went on the chain
\* -> clear the queue and request a resync; otherwise start a
\* continuation."
\* Literally: "BfDone: pc[bf] = "b2", no discard for x, the answer is 0 and
\* the batch is on for x. With r = Fl(chain, hq, pb, generation current)
\* a block that went on is audited after reading validationEnabled under
\* ls.RLock (chainsync.go:8307 -> 516), so with blocks added a ledger field
\* must be readable; the chain becomes r[1], the watchdog is disarmed, the
\* batch ends with
\* x's request released, and one of the three follow-ups applies (the
\* replay starts the rp slot if it is off, or signals the intake worker).
\* The batch ended, so an AwaitBatchEnd waiter is woken (Wake)."
BfDone ==
    /\ pc["bf"] = "b2"
    /\ LET x == arg["bf"].x
           r == Fl(c.chain, h.hq, f.pb, f.gen = c.gen)
           f1 == [f EXCEPT !.on = FALSE, !.pb = <<>>, !.gen = 0,
                           !.tracked[x] = @ - 1]
           cand == {y \in Peers : h.buf[y] # <<>>}
       IN /\ f.discard[x] = 0 /\ arg["bf"].n = 0 /\ f.on /\ f.peer = x
          /\ r[3] = 0 \/ LsReadable("audit")
          /\ c' = [c EXCEPT !.chain = r[1]]
          /\ t' = [t EXCEPT !.wd = FALSE, !.fresh = FALSE]
          /\ CASE r[2] = <<>> ->
                    /\ own["BH"] = None
                    /\ f' = f1
                    /\ h' = [h EXCEPT !.hq = <<>>, !.owner = None]
                    /\ edges' = AddE(EH(Held("bf"), {"RDY", "BH"}))
                    /\ IF cand = {} \/ closed
                       THEN /\ pc' = [pc EXCEPT !["bf"] = "fin"]
                            /\ sig' = Wake(sig)
                            /\ UNCHANGED arg
                       ELSE IF IsTarget
                       THEN \E y \in cand :
                              /\ sig' = [Wake(sig) EXCEPT !.replay =
                                           IF @ = None THEN y ELSE @]
                              /\ pc' = [pc EXCEPT !["bf"] = "fin"]
                              /\ UNCHANGED arg
                       ELSE \E y \in cand :
                              /\ UNCHANGED sig
                              /\ IF pc["rp"] = "off"
                                 THEN /\ arg' = [arg EXCEPT !["rp"] =
                                                   [NoArg EXCEPT !.x = y]]
                                      /\ pc' = [pc EXCEPT !["bf"] = "fin",
                                                          !["rp"] = "rp0"]
                                 ELSE /\ pc' = [pc EXCEPT !["bf"] = "fin"]
                                      /\ UNCHANGED arg
                    /\ UNCHANGED <<bus, pend, hist>>
               [] r[3] = 0 ->
                    /\ own["BH"] = None
                    /\ f' = f1
                    /\ h' = RsH([h EXCEPT !.hq = <<>>, !.owner = None], x)
                    /\ bus' = RsBus(bus, x)
                    /\ pend' = RsPend(pend, "bf", bus, x)
                    /\ edges' = AddE(EH(Held("bf"), {"RDY"} \cup RsLeaves))
                    /\ pc' = [pc EXCEPT !["bf"] = "fin"]
                    /\ sig' = Wake(sig)
                    /\ UNCHANGED <<arg, hist>>
               [] OTHER ->
                    /\ h' = [h EXCEPT !.hq = r[2]]
                    /\ edges' = AddE(EH(Held("bf"), {"RDY"}) \cup ContE("bf"))
                    /\ ContStart("bf", f1, Wake(sig), "fin")
                    /\ UNCHANGED <<bus, pend, arg>>
    /\ UNCHANGED <<own, g, closed>>

-----------------------------------------------------------------------------
\* Timers

\* In English: "The watchdog may fire: within the firing bound, or at any
\* time for a blocked primary request. A real timer always fires; only a
\* blocked request needs it to, so the bound must not starve that firing."
\* Literally: "FireOK: firings remain, or some primary request is blocked."
FireOK == t.fires < MaxTimeouts \/ f.blk # None

\* In English: "The watchdog fires. Today its AfterFunc goroutine runs the
\* timeout handler (one slot); in the target it only signals the fetch
\* worker. Its generation is current until the timer is next armed or
\* stopped. Firing after Close has returned is recorded."
\* Literally: "FireWd: the watchdog is armed and firings remain (today the
\* wd slot must be off); it is disarmed with its generation current, one
\* firing is used, today wd starts at "w0", in the target sig.wd is set;
\* late is set if Close is done."
FireWd ==
    /\ ~DogOn /\ t.wd /\ FireOK
    /\ IF IsTarget THEN TRUE ELSE pc["wd"] = "off"
    /\ t' = [t EXCEPT !.wd = FALSE, !.fresh = TRUE, !.fires = @ + 1]
    /\ hist' = [hist EXCEPT !.late = @ \/ pc["cl"] = "done"]
    /\ IF IsTarget
       THEN /\ sig' = [sig EXCEPT !.wd = TRUE]
            /\ UNCHANGED pc
       ELSE /\ pc' = [pc EXCEPT !["wd"] = "w0"]
            /\ UNCHANGED sig
    /\ UNCHANGED <<arg, own, g, edges, h, f, c, bus, pend, closed>>

\* In English: "The flush timer fires: today its callback goroutine starts
\* (one slot); in the target the intake worker is signalled."
\* Literally: "FireFl: the flush timer is armed (today the fl slot must be
\* off); it is disarmed; today fl starts at "f0", in the target sig.flush
\* is set; late is set if Close is done."
FireFl ==
    /\ t.fl
    /\ IF IsTarget THEN TRUE ELSE pc["fl"] = "off"
    /\ t' = [t EXCEPT !.fl = FALSE]
    /\ hist' = [hist EXCEPT !.late = @ \/ pc["cl"] = "done"]
    /\ IF IsTarget
       THEN /\ sig' = [sig EXCEPT !.flush = TRUE]
            /\ UNCHANGED pc
       ELSE /\ pc' = [pc EXCEPT !["fl"] = "f0"]
            /\ UNCHANGED sig
    /\ UNCHANGED <<arg, own, g, edges, h, f, c, bus, pend, closed>>

\* In English: "The timeout handler [N9] under BF: a stale generation or no
\* batch does nothing. A primary request still blocked in RequestRange is
\* not superseded: a recycle of its connection is requested and nothing
\* else changes (refactor chainsync.go:10336; the handler re-arms only
\* without an event bus, so it does not here). Otherwise the request is
\* torn down and the range retried on another peer, or, with none, the
\* queue is cleared. The watchdog goroutine [Q5] also refuses once the
\* queue is closed, and hands the retry to the fetch worker as a
\* continuation instead of calling RequestRange itself ("doginline"
\* keeps today's inline retry). A handler step by dg after Close has
\* returned is recorded as late."
\* Literally: "WdRun(p): pc[p] = "w0" and BF free; p takes BF and the fired
\* generation stops being current; late is set if p is dg and Close is
\* done. If it was not current or no batch is on, p finishes; if a primary
\* is blocked, rcy is set and p finishes; with DogOn and the queue closed
\* p finishes; with DogOn (not "doginline") the batch is torn down, the
\* continuation flag and signal set and p finishes. Otherwise the batch
\* is torn down and, if another peer r exists, p dispatches to r
\* returning to "fin"; else the queue and owner are cleared and p
\* finishes."
WdRun(p) ==
    /\ pc[p] = "w0" /\ own["BF"] = None
    /\ own' = [own EXCEPT !["BF"] = p]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ t' = [t EXCEPT !.fresh = FALSE]
    /\ hist' = IF p = "dg" THEN [hist EXCEPT !.late = @ \/ pc["cl"] = "done"]
              ELSE hist
    /\ CASE ~t.fresh \/ ~f.on ->
              /\ pc' = [pc EXCEPT ![p] = "fin"]
              /\ UNCHANGED <<f, h, arg, sig>>
         [] f.blk # None ->
              /\ f' = [f EXCEPT !.rcy = TRUE]
              /\ pc' = [pc EXCEPT ![p] = "fin"]
              /\ UNCHANGED <<h, arg, sig>>
         [] DogOn /\ f.closed ->
              /\ pc' = [pc EXCEPT ![p] = "fin"]
              /\ UNCHANGED <<f, h, arg, sig>>
         [] DogOn /\ CloseStep # "doginline" ->
              /\ f' = [TearDown(f) EXCEPT !.cont = TRUE]
              /\ sig' = [Wake(sig) EXCEPT !.cont = TRUE]
              /\ pc' = [pc EXCEPT ![p] = "fin"]
              /\ UNCHANGED <<h, arg>>
         [] OTHER ->
              /\ f' = TearDown(f)
              /\ sig' = Wake(sig)
              /\ IF \E r \in Peers : r # f.peer
                 THEN \E r \in Peers \ {f.peer} :
                        /\ arg' = [arg EXCEPT ![p].y = r, ![p].ret = "fin"]
                        /\ pc' = [pc EXCEPT ![p] = "d0"]
                        /\ UNCHANGED h
                 ELSE /\ h' = [h EXCEPT !.hq = <<>>, !.owner = None]
                      /\ pc' = [pc EXCEPT ![p] = "fin"]
                      /\ UNCHANGED arg
    /\ UNCHANGED <<g, c, bus, pend, closed>>

\* In English: "The watchdog goroutine [Q5], between handler runs: the
\* armed deadline passes (the generation it read is current, so it goes
\* on to the handler), or its context is cancelled and it returns. Both
\* can be ready at once; either may be taken. A deadline seen after Close
\* has returned is recorded as late."
\* Literally: "DgLoop: DogOn and dg at "loop"; either the watchdog is
\* armed and FireOK, it is disarmed with its generation current, one
\* firing used, late set if Close is done, and dg goes to "w0"; or dg's
\* context is cancelled and dg exits."
DgLoop ==
    /\ DogOn /\ pc["dg"] = "loop"
    /\ \/ /\ t.wd /\ FireOK
          /\ t' = [t EXCEPT !.wd = FALSE, !.fresh = TRUE, !.fires = @ + 1]
          /\ hist' = [hist EXCEPT !.late = @ \/ pc["cl"] = "done"]
          /\ pc' = [pc EXCEPT !["dg"] = "w0"]
       \/ /\ sig.dc
          /\ pc' = [pc EXCEPT !["dg"] = "exit"]
          /\ UNCHANGED <<t, hist>>
    /\ UNCHANGED <<arg, own, g, edges, h, f, c, bus, pend, closed, sig>>

\* In English: "The connection of a blocked primary request is recycled
\* (the connection manager acts on the recycle request): its close
\* interrupts the RequestRange and the close path releases the request."
\* Literally: "Recycle: a recycle is requested for the blocked peer y; the
\* block and request clear and, if the batch is still on for y, it ends
\* and y's tracked count goes down; the waiter is woken."
Recycle ==
    /\ f.rcy /\ f.blk # None
    /\ LET y == f.blk
           live == f.on /\ f.peer = y
       IN f' = [f EXCEPT !.blk = None, !.rcy = FALSE,
                         !.on = IF live THEN FALSE ELSE @,
                         !.pb = IF live THEN <<>> ELSE @,
                         !.gen = IF live THEN 0 ELSE @,
                         !.tracked[y] = IF live THEN @ - 1 ELSE @]
    /\ sig' = Wake(sig)
    /\ UNCHANGED <<pc, arg, own, g, edges, h, t, c, bus, pend, closed, hist>>

\* In English: "RequestRange returns its error once the connection is
\* recycled; the caller takes BF again and retries the range on another
\* connection, unless the queue is closed or another batch began or is
\* scheduled meanwhile (then it returns as a bound dispatch would): the
\* retry is a dispatch entry, and every entry checks Busy."
\* With the split [Q6] a header path (ret "hdn", CS held) may instead find
\* every connection of its Selection failed: it abandons the range (the
\* queue and the owner cleared) and the resync it owes ("O") is returned
\* in the Outcome, queued on p's own pending list and published after the
\* intake unlock (Finish). Its mutations publish it at once with CS still
\* held, drop it, or do both.
\* Literally: "RqFail(p): p at "rq", no primary blocked and BF free; p
\* takes BF; if the queue is closed, or BusyCheck and Busy, p goes to its
\* ret, else for some peer r other than y p dispatches to r from "d0", or
\* with the split a header path abandons: hq and owner cleared, oc raised,
\* "O" queued and/or published as CloseStep says, p goes to its ret."
Abandon(p) ==
    /\ SplitOn /\ arg[p].ret = "hdn"
    /\ h' = [h EXCEPT !.hq = <<>>, !.owner = None]
    /\ LET now == CloseStep \in {"splitunderintake", "splitdouble"}
           ret == CloseStep # "splitdropped" /\ CloseStep # "splitunderintake"
       IN /\ pend' = IF ret THEN [pend EXCEPT ![p] = Append(@, "O")] ELSE pend
          /\ sig' = [sig EXCEPT !.oc = @ + 1, !.op = @ + IF now THEN 1 ELSE 0]
          /\ hist' = [hist EXCEPT !.pubLocked = @ \/ (now /\ own["CS"] = p)]
    /\ pc' = [pc EXCEPT ![p] = arg[p].ret]
    /\ UNCHANGED arg
RqFail(p) ==
    /\ pc[p] = "rq" /\ f.blk = None /\ own["BF"] = None
    /\ own' = [own EXCEPT !["BF"] = p]
    /\ edges' = AddE(EH(Held(p), {"BF"}))
    /\ IF f.closed \/ (BusyCheck /\ Busy)
       THEN /\ pc' = [pc EXCEPT ![p] = arg[p].ret]
            /\ UNCHANGED <<arg, h, pend, sig, hist>>
       ELSE \/ \E r \in Peers \ {arg[p].y} :
                 /\ arg' = [arg EXCEPT ![p].y = r]
                 /\ pc' = [pc EXCEPT ![p] = "d0"]
                 /\ UNCHANGED <<h, pend, sig, hist>>
            \/ Abandon(p)
    /\ UNCHANGED <<g, f, t, c, bus, closed>>

\* In English: "The flush handler [N10], once it holds CS and BF: start a
\* continuation if not closed, no batch runs, none is pending and headers
\* are queued."
\* Literally: "FlRun(p): pc[p] = "f2"; the pair for FL is recorded; if
\* closed, a batch is on or a continuation pending (with BusyCheck), or the
\* queue is empty, p finishes, else ContStart(p, f, "fin")."
FlRun(p) ==
    /\ pc[p] = "f2"
    /\ edges' = AddE(EH(Held(p), {"FL"}) \cup ContE(p))
    /\ IF closed \/ (BusyCheck /\ Busy) \/ h.hq = <<>>
       THEN /\ pc' = [pc EXCEPT ![p] = "fin"]
            /\ UNCHANGED <<f, sig, hist>>
       ELSE ContStart(p, f, sig, "fin")
    /\ UNCHANGED <<arg, own, g, h, t, c, bus, pend, closed>>

-----------------------------------------------------------------------------
\* Replay [N8]: today the rp slot, in the target the intake worker.

\* In English: "Take CS; replay only with no pipeline owner, no queued
\* headers, not closed and something buffered for the chosen peer: take the
\* whole buffer under BH and handle it in order (reversed as a mutation)."
\* The race flag is written only when TrackRace: nothing but
\* OwnerReadOrdered reads it, and a flag nobody checks doubles the states
\* after every replay started while BF is held.
\* Literally: "RpStart(p): pc[p] = "rp0", CS and BH free; p takes CS (and,
\* with TrackRace, the race is recorded if BF is held by another). If
\* closed, an owner is set, headers are queued or x's buffer is empty, p
\* finishes; otherwise x's buffer is emptied, its first entry becomes the
\* current header (kind "r") with the rest queued, and p goes to "hc"."
RpStart(p) ==
    /\ pc[p] = "rp0" /\ own["CS"] = None /\ own["BH"] = None
    /\ OwnerReadUnderFetch => own["BF"] = None
    /\ own' = [own EXCEPT !["CS"] = p]
    /\ hist' = IF TrackRace
               THEN [hist EXCEPT !.race =
                       @ \/ (~closed /\ ~OwnerReadUnderFetch /\ own["BF"] # None)]
               ELSE hist
    /\ LET x == arg[p].x
           b0 == h.buf[x]
           b == IF ReplayNewestFirst THEN Rev(b0) ELSE b0
       IN IF closed \/ h.owner # None \/ h.hq # <<>> \/ b0 = <<>>
          THEN /\ pc' = [pc EXCEPT ![p] = "fin"]
               /\ edges' = AddE(EH(Held(p), {"CS"}))
               /\ UNCHANGED <<h, arg>>
          ELSE /\ h' = [h EXCEPT !.buf[x] = <<>>]
               /\ arg' = [arg EXCEPT ![p].i = Head(b)[1], ![p].n = Head(b)[2],
                                     ![p].k = "r", ![p].rq = Tail(b)]
               /\ edges' = AddE(EH(Held(p), {"CS"}) \cup {<<"CS", "BH">>}
                                 \cup (IF OwnerReadUnderFetch
                                       THEN {<<"CS", "BF">>} ELSE {}))
               /\ pc' = [pc EXCEPT ![p] = "hc"]
    /\ UNCHANGED <<g, f, t, c, bus, pend, closed, sig>>

\* In English: "The target's intake worker: on a replay or flush signal it
\* runs that job; once closed it may exit."
\* Literally: "IwLoop: pc[iw] = "loop"; either a replay peer is signalled
\* (cleared; iw goes to "rp0" with that peer), or the flush signal is set
\* (cleared; iw goes to "f0"), or closed holds and iw exits."
IwLoop ==
    /\ IsTarget /\ pc["iw"] = "loop"
    /\ \/ /\ sig.replay # None
          /\ arg' = [arg EXCEPT !["iw"] = [NoArg EXCEPT !.x = sig.replay]]
          /\ sig' = [sig EXCEPT !.replay = None]
          /\ pc' = [pc EXCEPT !["iw"] = "rp0"]
       \/ /\ sig.flush
          /\ sig' = [sig EXCEPT !.flush = FALSE]
          /\ pc' = [pc EXCEPT !["iw"] = "f0"]
          /\ UNCHANGED arg
       \/ /\ closed
          /\ pc' = [pc EXCEPT !["iw"] = "exit"]
          /\ UNCHANGED <<arg, sig>>
    /\ UNCHANGED <<own, g, edges, h, f, t, c, bus, pend, closed, hist>>

\* In English: "The target's fetch worker: on a continuation or watchdog
\* signal it runs that job; once closed (its context cancelled) it may
\* exit, through the closing step ("x0") when CloseStep is modelled. With
\* the split [Q6] it is the batch loop: it idles after the seal and exits
\* only when Pump.Close cancels it."
\* Literally: "FwLoop: pc[fw] = "loop"; either the cont signal is set
\* (cleared; fw goes to "k0"), or the watchdog signal is set (cleared; fw
\* goes to "w0"), or closed holds and fw exits (or goes to "x0")."
FwLoop ==
    /\ IsTarget /\ pc["fw"] = "loop"
    /\ \/ /\ sig.cont
          /\ sig' = [sig EXCEPT !.cont = FALSE]
          /\ pc' = [pc EXCEPT !["fw"] = "k0"]
       \/ /\ sig.wd
          /\ sig' = [sig EXCEPT !.wd = FALSE]
          /\ pc' = [pc EXCEPT !["fw"] = "w0"]
       \/ /\ IF SplitOn THEN sig.fc ELSE closed
          /\ pc' = [pc EXCEPT !["fw"] = IF CloseStep = "none" \/ SplitOn THEN "exit"
                                        ELSE "x0"]
          /\ UNCHANGED sig
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, hist>>

\* In English: "The Next step that observes cancellation [Q1]: under BF,
\* set the queue's closed flag and wake every AwaitBatchEnd waiter and a
\* parked TakeCandidate [Q4]; it returns ErrClosed and the caller's loop
\* ends. With CloseStep =
\* "unlocked" (mutation) the flag is set without BF, so it can land
\* between another hold's stopped(ctx) check and its begin."
\* Literally: "FwExit: pc[fw] = "x0", BF free unless the mutation; f.closed
\* is set, the waiter woken, and fw exits."
FwExit ==
    /\ pc["fw"] = "x0" /\ (CloseStep = "unlocked" \/ own["BF"] = None)
    /\ f' = [f EXCEPT !.closed = TRUE]
    /\ sig' = WakeTake(Wake(sig))
    /\ pc' = [pc EXCEPT !["fw"] = "exit"]
    /\ UNCHANGED <<arg, own, g, edges, h, t, c, bus, pend, closed, hist>>

-----------------------------------------------------------------------------
\* AwaitBatchEnd [Q2], target only (Await # "none"): one waiter, the
\* chain-sync client goroutine, makes AwCalls calls.

AwCalls == 1

\* In English: "The cond wait is satisfied: for "call" the batch seen at
\* the call has ended; for "gen" the end count moved since the caller's
\* capture; for "nocheck" any broadcast."
AcReady == CASE WaitKind = "call" -> Ended(arg["wt"].n)
             [] WaitKind = "gen" -> sig.eg # arg["wt"].i
             [] OTHER -> TRUE

\* In English: "A call: take BF; if the queue is stopped or the batch is
\* idle, return at once (waited false, or the error); otherwise remember
\* the begin generation and go on to Wait, still holding BF."
\* Literally: "AwCall: wt idle, calls remain, BF free; the call count goes
\* up; if Stopped or BatchIdle wt stays idle, else wt holds BF, records
\* f.bg and goes to "ce"."
AwCall ==
    /\ ~AwCaller
    /\ pc["wt"] = "idle" /\ sig.aw < AwCalls /\ own["BF"] = None
    /\ IF Stopped \/ BatchIdle
       THEN /\ sig' = [sig EXCEPT !.aw = @ + 1]
            /\ UNCHANGED <<own, arg, pc>>
       ELSE /\ sig' = [sig EXCEPT !.aw = @ + 1]
            /\ own' = [own EXCEPT !["BF"] = "wt"]
            /\ arg' = [arg EXCEPT !["wt"].n = f.bg]
            /\ pc' = [pc EXCEPT !["wt"] = "ce"]
    /\ UNCHANGED <<g, edges, h, f, t, c, bus, pend, closed, hist>>

\* In English: "batchEnded.Wait(): takes a ticket and releases BF in one
\* step (sync.Cond adds the waiter to its list before it unlocks), then
\* parks until a broadcast."
\* Literally: "AwWait: wt at "ce" releases BF and goes to "cw"."
AwWait ==
    /\ pc["wt"] = "ce"
    /\ own' = [own EXCEPT !["BF"] = None]
    /\ pc' = [pc EXCEPT !["wt"] = "cw"]
    /\ UNCHANGED <<arg, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "A broadcast releases the parked waiter, which must then
\* take BF again."
\* Literally: "AwWake: wt at "cw" with a pending broadcast; it is consumed
\* and wt goes to "cr"."
AwWake ==
    /\ pc["wt"] = "cw" /\ sig.bc
    /\ sig' = [sig EXCEPT !.bc = FALSE]
    /\ pc' = [pc EXCEPT !["wt"] = "cr"]
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, hist>>

\* In English: "Wait returns holding BF: stopped, or the batch it saw has
\* ended, returns (waited true, or the error); otherwise wait again."
\* Literally: "AwRecheck: wt at "cr" and BF free; if Stopped or
\* Ended(arg[wt].n) wt is idle with no scratch record, else wt holds BF
\* and goes to "ce"."
AwRecheck ==
    /\ pc["wt"] = "cr" /\ own["BF"] = None
    /\ IF Stopped
       THEN /\ pc' = [pc EXCEPT !["wt"] = "idle"]
            /\ arg' = [arg EXCEPT !["wt"] = NoArg]
            /\ UNCHANGED own
       ELSE IF AwCaller /\ AcReady
       THEN /\ pc' = [pc EXCEPT !["wt"] = "lp"]
            /\ arg' = [arg EXCEPT !["wt"].n = 0]
            /\ UNCHANGED own
       ELSE IF ~AwCaller /\ Ended(arg["wt"].n)
       THEN /\ pc' = [pc EXCEPT !["wt"] = "idle"]
            /\ arg' = [arg EXCEPT !["wt"] = NoArg]
            /\ UNCHANGED own
       ELSE /\ own' = [own EXCEPT !["BF"] = "wt"]
            /\ pc' = [pc EXCEPT !["wt"] = "ce"]
            /\ UNCHANGED arg
    /\ UNCHANGED <<g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

-----------------------------------------------------------------------------
\* The two capacity waits as callers (M-FORKCONC; Await = "<caller>-<wait>",
\* refactor fc9852c09). Both are loops on the gouroboros chain-sync client
\* goroutine that wait for "A, or a batch ended":
\*  cap: AwaitChainsyncHeaderCapacity (chainsync.go:1762): one fetch hold
\*       reads started (ActiveDone or Continuing: ~BatchIdle) and captures
\*       Capacity.Ch; not started returns; the header count is read with
\*       the fetch lock released; then WaitForHeaderCountBelowOrSignal
\*       selects on the chain's header change and the captured channel.
\*  hz:  awaitForecastHorizon (chainsync.go:5340): one fetch hold captures
\*       Capacity.Ch (and the published channel before it); the horizon and
\*       ancestry checks and the flush run with the fetch lock released;
\*       then it selects on published and the captured channel. It does
\*       not read the batch state: an idle batch is still waited on.
\* A (the header count dropping, a snapshot being published) is not
\* modelled: it is the worst case for the batch-end wake, which must then
\* release the waiter on its own. With firstOf(ctx, waitA, waitB) the loser
\* is cancelled and joined; with A silent, firstOf returns when the
\* batch-end wait does. The proposal's wait:
\*  "chan"    today: park until the captured channel is closed
\*            (sig.eg moved since the capture) or ctx ends;
\*  "call"    AwaitBatchEnd(ctx): takes BF, returns at once if idle or
\*            stopped, else waits for the end of the batch running now
\*            (f.bg at the call), with the existing cond wait;
\*  "gen"     AwaitBatchEnd(ctx, seen): seen is the end count read in the
\*            caller's own fetch hold; returns when the count moved;
\*  "nocheck" (mutation) waits for the next broadcast without a check.
\* After the wait the caller loops (pc "lp") and checks again.


\* In English: "The caller's fetch hold: if stopped, or (cap only) no batch
\* is running, return; otherwise capture the channel (its end count) and
\* release BF. From idle this is a new call."
\* Literally: "AcCheck: AwCaller, wt idle with calls left or at "lp", BF
\* free; if Stopped or (cap and BatchIdle) wt is idle, else wt goes to
\* "ga" with arg.i the end count."
AcCheck ==
    /\ AwCaller /\ own["BF"] = None
    /\ \/ pc["wt"] = "idle" /\ sig.aw < AwCalls
       \/ pc["wt"] = "lp"
    /\ sig' = IF pc["wt"] = "idle" THEN [sig EXCEPT !.aw = @ + 1] ELSE sig
    /\ IF Stopped \/ (CallerKind = "cap" /\ BatchIdle)
       THEN /\ pc' = [pc EXCEPT !["wt"] = "idle"]
            /\ arg' = [arg EXCEPT !["wt"] = NoArg]
       ELSE /\ pc' = [pc EXCEPT !["wt"] = "ga"]
            /\ arg' = [arg EXCEPT !["wt"].i = sig.eg]
    /\ UNCHANGED <<own, g, edges, h, f, t, c, bus, pend, closed, hist>>

\* In English: "Today: with the fetch lock released (the header count or
\* the horizon read), park in the select on the captured channel."
AcSelect ==
    /\ AwCaller /\ WaitKind = "chan" /\ pc["wt"] = "ga"
    /\ pc' = [pc EXCEPT !["wt"] = "pw"]
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "The select returns: the context ended (the caller returns
\* its error), or the captured channel was closed (the caller loops)."
AcChan ==
    /\ pc["wt"] = "pw"
    /\ \/ /\ sig.ctx
          /\ pc' = [pc EXCEPT !["wt"] = "idle"]
          /\ arg' = [arg EXCEPT !["wt"] = NoArg]
       \/ /\ sig.eg # arg["wt"].i
          /\ pc' = [pc EXCEPT !["wt"] = "lp"]
          /\ UNCHANGED arg
    /\ UNCHANGED <<own, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "The proposal: the caller calls the batch-end wait, which
\* takes BF and checks first (except "nocheck"): stopped returns the error;
\* "call" returns at once when the batch is idle, "gen" when the end count
\* moved; otherwise it remembers the batch running now ("call") and waits.
\* A return at once with no batch end since the capture is a spin of the
\* caller's loop (only hz can do it: cap's capture saw a batch running)."
AcCall ==
    /\ AwCaller /\ WaitKind # "chan" /\ pc["wt"] = "ga" /\ own["BF"] = None
    /\ LET now == CASE WaitKind = "call" -> BatchIdle
                    [] WaitKind = "gen" -> sig.eg # arg["wt"].i
                    [] OTHER -> FALSE
       IN IF Stopped
          THEN /\ pc' = [pc EXCEPT !["wt"] = "idle"]
               /\ arg' = [arg EXCEPT !["wt"] = NoArg]
               /\ UNCHANGED <<own, hist>>
          ELSE IF now
          THEN /\ pc' = [pc EXCEPT !["wt"] = "lp"]
               /\ hist' = [hist EXCEPT !.spin = @ \/ sig.eg = arg["wt"].i]
               /\ UNCHANGED <<own, arg>>
          ELSE /\ own' = [own EXCEPT !["BF"] = "wt"]
               /\ arg' = [arg EXCEPT !["wt"].n = f.bg]
               /\ pc' = [pc EXCEPT !["wt"] = "ce"]
               /\ UNCHANGED hist
    /\ UNCHANGED <<g, edges, h, f, t, c, bus, pend, closed, sig>>

\* In English: "The waiter's context is cancelled (once). If a call is in
\* progress, the AfterFunc it registered starts its callback goroutine."
\* Literally: "AwCancel: AwOn and not yet cancelled; ctx is set and, if wt
\* is not idle, cx starts at "c0"."
AwCancel ==
    /\ AwOn /\ ~sig.ctx /\ Await \notin NoCancelVals
    /\ sig' = [sig EXCEPT !.ctx = TRUE]
    /\ pc' = IF pc["wt"] # "idle" THEN [pc EXCEPT !["cx"] = "c0"] ELSE pc
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, hist>>

\* In English: "The cancellation callback takes BF, broadcasts and
\* releases it (the sync.Cond example in context.AfterFunc's
\* documentation), so the broadcast cannot fall between a waiter's check
\* and its Wait. With Await = "unlocked" (mutation) it broadcasts without
\* BF."
\* Literally: "CxRun: cx at "c0", BF free unless the mutation; the waiter
\* is woken and cx is off."
CxRun ==
    /\ pc["cx"] = "c0" /\ (Await = "unlocked" \/ own["BF"] = None)
    /\ sig' = Wake(sig)
    /\ pc' = [pc EXCEPT !["cx"] = "off"]
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, hist>>

-----------------------------------------------------------------------------
\* TakeCandidate [Q4], target only (TakeOn): the fork Switcher's loop tk,
\* owned and joined by the ledger. Its context is not modelled: it stops
\* only on ErrClosed (see the README on context.AfterFunc).

\* In English: "Switcher.Next calls TakeCandidate: take BF; a closed queue
\* returns ErrClosed and the loop ends; otherwise (no candidate is ever
\* fetched here) wait, still holding BF."
\* In English: "The queue Next waits on is closed: the fetch queue, or with
\* the split [Q6] the candidate queue (candidates.Close), which is not the
\* pump's seal."
TkClosed == IF SplitOn THEN sig.kc ELSE f.closed
TkCall ==
    /\ pc["tk"] = "loop" /\ own["BF"] = None
    /\ IF TkClosed
       THEN /\ pc' = [pc EXCEPT !["tk"] = "exit"] /\ UNCHANGED own
       ELSE /\ own' = [own EXCEPT !["BF"] = "tk"]
            /\ pc' = [pc EXCEPT !["tk"] = "ke"]
    /\ UNCHANGED <<arg, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "candidateFetched.Wait(): ticket and unlock in one step,
\* then park; a broadcast releases it; it retakes BF and returns
\* ErrClosed if the queue closed, else waits again."
TkWait ==
    /\ pc["tk"] = "ke"
    /\ own' = [own EXCEPT !["BF"] = None]
    /\ pc' = [pc EXCEPT !["tk"] = "kw"]
    /\ UNCHANGED <<arg, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>
TkWake ==
    /\ pc["tk"] = "kw" /\ sig.kb
    /\ sig' = [sig EXCEPT !.kb = FALSE]
    /\ pc' = [pc EXCEPT !["tk"] = "kr"]
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, hist>>
TkRecheck ==
    /\ pc["tk"] = "kr" /\ own["BF"] = None
    /\ IF TkClosed
       THEN /\ pc' = [pc EXCEPT !["tk"] = "exit"] /\ UNCHANGED own
       ELSE /\ own' = [own EXCEPT !["BF"] = "tk"]
            /\ pc' = [pc EXCEPT !["tk"] = "ke"]
    /\ UNCHANGED <<arg, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

-----------------------------------------------------------------------------
\* The chain-switch subscriber [S2: handleChainSwitchEvent chainsync.go:1387]

\* In English: "chainselection publishes a switch to peer y (bounded); the
\* ledger's subscriber goroutine starts on it and takes CS (1405) in the
\* same step: it holds nothing while it waits, and only Close's idle
\* check reads where it is, which sees the event as not yet published."
\* Literally: "SwStart(y): sw is idle, switches remain and CS is free; the
\* count goes up, sw records y, takes CS and goes to "sw2"."
SwStart(y) ==
    /\ pc["sw"] = "idle" /\ h.sw < MaxSwitch /\ own["CS"] = None
    /\ h' = [h EXCEPT !.sw = @ + 1]
    /\ arg' = [arg EXCEPT !["sw"] = [NoArg EXCEPT !.x = y]]
    /\ own' = [own EXCEPT !["CS"] = "sw"]
    /\ pc' = [pc EXCEPT !["sw"] = "sw2"]
    /\ UNCHANGED <<g, edges, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "With CS (1405) and BF (1413) held: hand the header pipeline
\* to y (handoffPipelineOnSwitchLocked 1889): a stale owner's queued
\* fragment is dropped when no batch runs and y has buffered headers (1916-
\* 1930), otherwise a stale owner is only released (1940); then
\* chainSwitchNeedsFreshCursorLocked reads PrimaryChainTip under ls.RLock
\* (2024 -> state.go:14119) while BF is still held, BF is released (1492)
\* and, if y's buffer is to be replayed, a replay starts (1530 -> 3374)."
\* Literally: "SwRun: pc[sw] = "sw3" holding BF, BH free and the "switch"
\* reader readable; the pairs for BH (and LS when that reader takes ls)
\* are recorded; with drop the queue and owner are cleared, else a stale
\* owner is cleared; BF is released; if y has buffered headers and the
\* pipeline is then free, a replay of y starts (the rp slot if off, or the
\* intake worker's signal) and sw finishes."
SwRun ==
    /\ pc["sw"] = "sw3" /\ own["BF"] = "sw" /\ own["BH"] = None
    /\ LsReadable("switch")
    /\ LET y == arg["sw"].x
           hb == h.buf[y] # <<>>
           o == h.owner
           drop == o # None /\ o # y /\ ~f.on /\ h.hq # <<>> /\ hb
           h1 == IF drop THEN [h EXCEPT !.hq = <<>>, !.owner = None]
                 ELSE IF o # None /\ o # y THEN [h EXCEPT !.owner = None]
                 ELSE h
           replay == hb /\ h1.hq = <<>> /\ h1.owner = None /\ ~closed
       IN /\ h' = h1
          /\ IF replay /\ IsTarget
             THEN /\ sig' = [sig EXCEPT !.replay = IF @ = None THEN y ELSE @]
                  /\ pc' = [pc EXCEPT !["sw"] = "fin"]
                  /\ UNCHANGED arg
             ELSE IF replay /\ pc["rp"] = "off"
             THEN /\ arg' = [arg EXCEPT !["rp"] = [NoArg EXCEPT !.x = y]]
                  /\ pc' = [pc EXCEPT !["sw"] = "fin", !["rp"] = "rp0"]
                  /\ UNCHANGED sig
             ELSE /\ pc' = [pc EXCEPT !["sw"] = "fin"]
                  /\ UNCHANGED <<arg, sig>>
    /\ edges' = AddE(EH(Held("sw"), {"BH"})
                      \cup (IF LsOn("switch") THEN EH(Held("sw"), {"LS"}) ELSE {}))
    /\ own' = [own EXCEPT !["BF"] = None]
    /\ UNCHANGED <<g, f, t, c, bus, pend, closed, hist>>

\* In English: "The steps only the chain-switch subscriber takes."
\* Literally: "SwStep is SwStart for some peer, taking BF at "sw2", or
\* SwRun."
SwStep ==
    \/ \E y \in Peers : SwStart(y)
    \/ Acquire("sw", "BF", "sw2", "sw3")
    \/ SwRun

-----------------------------------------------------------------------------
\* The resync subscriber [N11], owned by the ouroboros package and not
\* joined by the ledger's Close.

\* In English: "Take the next resync event from the subscriber buffer."
\* Literally: "RsTake: rs is idle and the buffer is non-empty; its head
\* becomes rs's peer and rs waits for CS."
RsTake ==
    /\ pc["rs"] = "idle" /\ bus.q # <<>> /\ bus.att
    /\ arg' = [arg EXCEPT !["rs"] = [NoArg EXCEPT !.x = Head(bus.q)]]
    /\ bus' = [bus EXCEPT !.q = Tail(@)]
    /\ pc' = [pc EXCEPT !["rs"] = "s1"]
    /\ UNCHANGED <<own, g, edges, h, f, t, c, pend, closed, sig, hist>>

\* In English: "RecoverAfterLocalRollback with CS and BF held: clear the
\* queue, tear a running batch down and stop its watchdog; the peer
\* re-intersects at the chain tip."
\* Literally: "RsRecover: pc[rs] = "s3"; the queue and owner are cleared
\* and x's next header is the chain length plus one; a running batch is
\* torn down with the watchdog disarmed; the pair for RDY is recorded and
\* rs finishes."
RsRecover ==
    /\ pc["rs"] = "s3"
    /\ h' = IF arg["rs"].x \in Peers
            THEN [h EXCEPT !.hq = <<>>, !.owner = None,
                           !.next[arg["rs"].x] = Len(c.chain) + 1]
            ELSE [h EXCEPT !.hq = <<>>, !.owner = None]
    /\ IF f.on
       THEN /\ f' = TearDown(f)
            /\ t' = [t EXCEPT !.wd = FALSE, !.fresh = FALSE]
            /\ sig' = Wake(sig)
       ELSE UNCHANGED <<f, t, sig>>
    /\ edges' = AddE(EH(Held("rs"), {"RDY"}))
    /\ pc' = [pc EXCEPT !["rs"] = "fin"]
    /\ UNCHANGED <<arg, own, g, c, bus, pend, closed, hist>>

-----------------------------------------------------------------------------
\* The apply loop [N13]: commit under W, then publish under G for write.

\* In English: "A block on the chain and not yet applied: the chain
\* iterator reads it under the gather lock for read (state.go:7021, held
\* only while reading here), then the chunk takes W."
\* Literally: "ApStart: ApplyOn, not closed, applied below the chain
\* length, GA free and commits below MaxApply; ap takes W at "idle" and
\* goes to "a1"."
ApStart ==
    /\ ApplyOn /\ ~closed /\ c.applied < Len(c.chain) /\ own["GA"] = None
    /\ c.commits < MaxApply
    /\ Acquire("ap", "W", "idle", "a1")

\* In English: "Commit one more block and release W."
\* Literally: "ApCommit: pc[ap] = "a1"; applied and commits go up by one, W is
\* released and ap goes to "a2"."
ApCommit ==
    /\ pc["ap"] = "a1"
    /\ c' = [c EXCEPT !.applied = @ + 1, !.commits = @ + 1]
    /\ own' = [own EXCEPT !["W"] = None]
    /\ pc' = [pc EXCEPT !["ap"] = "a2"]
    /\ UNCHANGED <<arg, g, edges, h, f, t, bus, pend, closed, sig, hist>>

\* In English: "Publish the snapshot [N13]: take ls for write
\* (state.go:10069), then publishSnapshotsLocked asks for G for write
\* (state.go:2738), which blocks new G readers at once and waits for the
\* current ones; then both are released."
\* Literally: "ApLock: at "a2" with no LS writer ap holds LS and goes to
\* "a3". ApWant: at "a3" ap joins G's pending writers (the pair <<LS, G>>
\* is recorded) and goes to "a4". ApPublish: at "a4" with no G readers ap
\* leaves the pending writers, releases LS and is idle."
ApLock ==
    /\ pc["ap"] = "a2" /\ g.lw = None
    /\ g' = [g EXCEPT !.lw = "ap"]
    /\ pc' = [pc EXCEPT !["ap"] = "a3"]
    /\ UNCHANGED <<arg, own, edges, h, f, t, c, bus, pend, closed, sig, hist>>
ApWant ==
    /\ pc["ap"] = "a3"
    /\ g' = [g EXCEPT !.q = @ \cup {"ap"}]
    /\ edges' = AddE({<<"LS", "G">>})
    /\ pc' = [pc EXCEPT !["ap"] = "a4"]
    /\ UNCHANGED <<arg, own, h, f, t, c, bus, pend, closed, sig, hist>>
ApPublish ==
    /\ pc["ap"] = "a4" /\ g.r = {}
    /\ g' = [g EXCEPT !.q = @ \ {"ap"}, !.lw = None]
    /\ pc' = [pc EXCEPT !["ap"] = "idle"]
    /\ UNCHANGED <<arg, own, edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Once closed the apply loop stops when idle."
\* Literally: "ApExit: ap is idle and closed holds; ap exits."
ApExit ==
    /\ pc["ap"] = "idle" /\ closed
    /\ pc' = [pc EXCEPT !["ap"] = "exit"]
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed, sig, hist>>

-----------------------------------------------------------------------------
\* Finishing a handler and publishing after unlock [pending_publish.go]

\* In English: "Finish: as a mutation, publish queued events first with the
\* locks still held; otherwise release every lock held and go home, or on
\* to publish if events are queued."
\* Literally: "Finish(p): pc[p] = "fin". If PublishUnderLock, p holds some
\* lock and has events queued, p goes to "pubL"; otherwise every lock p
\* holds is released and p goes to "pub" if it has events queued, else
\* home. Either way arg[p] becomes NoArg: from "fin" on nothing reads it
\* (publishing reads pend[p] only)."
Finish(p) ==
    /\ pc[p] = "fin"
    /\ IF PublishUnderLock /\ pend[p] # <<>> /\ Held(p) # {}
       THEN /\ pc' = [pc EXCEPT ![p] = "pubL"]
            /\ UNCHANGED <<own, g>>
       ELSE /\ own' = [l \in ExLocks |-> IF own[l] = p THEN None ELSE own[l]]
            /\ g' = [g EXCEPT !.r = @ \ {p}]
            /\ pc' = [pc EXCEPT ![p] = IF pend[p] = <<>> THEN Home(p) ELSE "pub"]
    /\ arg' = [arg EXCEPT ![p] = NoArg]
    /\ UNCHANGED <<edges, h, f, t, c, bus, pend, closed, sig, hist>>

\* In English: "Publish p's next queued resync event to the resync
\* subscriber: into its buffer if there is room, or with BusCap = 0 (a full
\* buffer) only straight to an idle dispatcher."
\* Literally: "Deliver(p, back, locked): p has events queued; with x the
\* first, x's publication count goes up; if BusCap = 0, rs must be idle
\* with an empty buffer and starts on x at "s1", else the buffer must be
\* shorter than BusCap and gets x; p's queue loses x, p goes to back, and
\* pubLocked is set if locked."
Pub(bb, x) == IF x \in Peers THEN [bb EXCEPT !.pub[x] = @ + 1]
              ELSE [bb EXCEPT !.lpub = @ + 1]
CanDeliver == IF BusCap = 0 THEN pc["rs"] = "idle" /\ bus.q = <<>>
              ELSE Len(bus.q) < BusCap
Deliver(p, back, locked) ==
    /\ pend[p] # <<>>
    /\ LET x == Head(pend[p]) IN
       CASE ~bus.att ->
              /\ bus' = Pub(bus, x)
              /\ pc' = [pc EXCEPT ![p] = back]
              /\ UNCHANGED arg
         [] BusCap = 0 ->
              /\ CanDeliver
              /\ bus' = Pub(bus, x)
              /\ arg' = [arg EXCEPT !["rs"] = [NoArg EXCEPT !.x = x]]
              /\ pc' = [pc EXCEPT ![p] = back, !["rs"] = "s1"]
         [] OTHER ->
              /\ CanDeliver
              /\ bus' = [Pub(bus, x) EXCEPT !.q = Append(@, x)]
              /\ pc' = [pc EXCEPT ![p] = back]
              /\ UNCHANGED arg
    /\ pend' = [pend EXCEPT ![p] = Tail(@)]
    /\ hist' = IF locked /\ Head(pend[p]) # "L"
               THEN [hist EXCEPT !.pubLocked = TRUE] ELSE hist
    /\ sig' = IF Head(pend[p]) = "O" THEN [sig EXCEPT !.op = @ + 1] ELSE sig
    /\ UNCHANGED <<own, g, edges, h, f, t, c, closed>>

\* In English: "The bus's detach-on-stall policy (event/event.go:516-538):
\* a publisher parked on a full subscriber buffer gives up after the
\* delivery timeout (RemoteDeliverTimeout, 5 s), the subscriber is
\* unsubscribed for good and the event is lost. The resync subscriber is
\* SubscribeFunc (ouroboros/lifecycle.go:115), so it has this policy; with
\* Detach = FALSE the model's publisher waits forever instead (the earlier
\* abstraction, kept for CurrentPublishUnderLockBug)."
\* Only a wait that cannot end is modelled as timing out: the subscriber is
\* itself waiting for a lock the publisher holds. A subscriber that is slow
\* but progressing is assumed to drain within the timeout (not modelled).
\* Literally: "RsBlockedBy(p): rs waits at "s1" for CS or at "s2" for BF
\* and p holds it. DetachPub(p): Detach, the bus is attached, p is at
\* "pub" or "pubL" with an event queued that cannot be delivered now and rs
\* is blocked by p; the subscriber is detached, the event counted and
\* dropped, detached is recorded and p goes on as Deliver would."
RsBlockedBy(p) == \/ pc["rs"] = "s1" /\ own["CS"] = p
                  \/ pc["rs"] = "s2" /\ own["BF"] = p
DetachPub(p) ==
    /\ Detach /\ bus.att /\ pc[p] \in {"pub", "pubL"} /\ pend[p] # <<>>
    /\ ~CanDeliver /\ RsBlockedBy(p)
    /\ bus' = [Pub(bus, Head(pend[p])) EXCEPT !.att = FALSE]
    /\ pend' = [pend EXCEPT ![p] = Tail(@)]
    /\ hist' = [hist EXCEPT !.detached = TRUE]
    /\ pc' = [pc EXCEPT ![p] = IF pc[p] = "pub" THEN "pub" ELSE "fin"]
    /\ sig' = IF Head(pend[p]) = "O" THEN [sig EXCEPT !.op = @ + 1] ELSE sig
    /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, closed>>

\* In English: "After unlock: publish one event at a time, then go home."
\* Literally: "Publish(p): pc[p] = "pub"; with nothing queued p goes home,
\* else Deliver(p, "pub", FALSE). PublishLocked(p): pc[p] = "pubL" and
\* Deliver(p, "fin", TRUE)."
Publish(p) ==
    /\ pc[p] = "pub"
    /\ IF pend[p] = <<>>
       THEN /\ pc' = [pc EXCEPT ![p] = Home(p)]
            /\ UNCHANGED <<arg, own, g, edges, h, f, t, c, bus, pend, closed,
                           sig, hist>>
       ELSE Deliver(p, "pub", FALSE)
PublishLocked(p) == pc[p] = "pubL" /\ Deliver(p, "fin", TRUE)

-----------------------------------------------------------------------------
\* Close [N14]

\* In English: "Today's Close: closed and stop the flush timer; take and
\* release BF; wait for the apply loop; close the CONT gate and wait for the
\* continuation slots; stop the two subscribers once idle; wait for the
\* replay slot. The watchdog is not stopped and timer callbacks are not
\* joined. The ContGateUnlocked mutation also drops the BF step, which by
\* itself already orders every continuation start (always made under BF)
\* before the wait."
\* Literally: "CloseCur is the disjunction of the steps from "idle" to
\* "done", each guarded by pc[cl] and the condition it waits for."
CloseCur ==
    /\ ~IsTarget
    /\ \/ /\ pc["cl"] = "idle" /\ CloseOn
          /\ closed' = TRUE
          /\ t' = [t EXCEPT !.fl = FALSE]
          /\ pc' = [pc EXCEPT !["cl"] = "k2"]
       \/ /\ pc["cl"] = "k2" /\ (ContGateUnlocked \/ own["BF"] = None)
          /\ pc' = [pc EXCEPT !["cl"] = "k3"]
          /\ UNCHANGED <<t, closed>>
       \/ /\ pc["cl"] = "k3" /\ pc["ap"] = "exit"
          /\ pc' = [pc EXCEPT !["cl"] = "k4"]
          /\ UNCHANGED <<t, closed>>
       \/ /\ pc["cl"] = "k4" /\ \A s \in ContSlots : pc[s] = "off"
          /\ pc' = [pc EXCEPT !["cl"] = "k5"]
          /\ UNCHANGED <<t, closed>>
       \/ /\ pc["cl"] = "k5" /\ pc["cs"] = "idle" /\ pc["bf"] = "idle"
          /\ pc["sw"] = "idle"
          /\ pc' = [pc EXCEPT !["cl"] = "k6", !["cs"] = "stopped",
                              !["bf"] = "stopped", !["sw"] = "stopped"]
          /\ UNCHANGED <<t, closed>>
       \/ /\ pc["cl"] = "k6" /\ pc["rp"] = "off"
          /\ pc' = [pc EXCEPT !["cl"] = "done"]
          /\ UNCHANGED <<t, closed>>
    /\ UNCHANGED <<arg, own, g, edges, h, f, c, bus, pend, sig, hist>>

\* In English: "The target's Close, in reverse start order: closed; stop
\* the subscribers once idle; intake.Close stops the flush timer and joins
\* its worker; fetch.Close joins its worker, then stops the watchdog under
\* its lock; wait for the apply loop."
\* Literally: "CloseTgt is the disjunction of the steps from "idle" to
\* "done", each guarded by pc[cl] and the condition it waits for; the
\* watchdog is disarmed only if CloseStopsTimer holds."
CloseTgt ==
    /\ IsTarget /\ ~SplitOn
    /\ \/ /\ pc["cl"] = "idle" /\ CloseOn
          /\ closed' = TRUE
          /\ pc' = [pc EXCEPT !["cl"] = "t2"]
          /\ sig' = IF CloseStep = "dogearly" THEN [sig EXCEPT !.dc = TRUE] ELSE sig
          /\ UNCHANGED <<t, own>>
       \/ /\ pc["cl"] = "t2" /\ pc["cs"] = "idle" /\ pc["bf"] = "idle"
          /\ pc["sw"] = "idle"
          /\ pc' = [pc EXCEPT !["cl"] = "t3", !["cs"] = "stopped",
                              !["bf"] = "stopped", !["sw"] = "stopped"]
          /\ UNCHANGED <<t, closed, own, sig>>
       \/ /\ pc["cl"] = "t3"
          /\ t' = [t EXCEPT !.fl = FALSE]
          /\ pc' = [pc EXCEPT !["cl"] = "t3w"]
          /\ UNCHANGED <<closed, own, sig>>
       \/ /\ pc["cl"] = "t3w" /\ pc["iw"] = "exit"
          /\ pc' = [pc EXCEPT !["cl"] = "t4"]
          /\ UNCHANGED <<t, closed, own, sig>>
       \/ /\ pc["cl"] = "t4" /\ pc["fw"] = "exit"
          /\ (TakeOn => pc["tk"] = "exit")   \* the group joins the Switcher too
          /\ pc' = [pc EXCEPT !["cl"] = "t4s"]
          /\ UNCHANGED <<t, closed, own, sig>>
       \/ /\ pc["cl"] = "t4s" /\ own["BF"] = None
          /\ t' = IF CloseStopsTimer THEN [t EXCEPT !.wd = FALSE] ELSE t
          /\ pc' = [pc EXCEPT !["cl"] = IF DogOn THEN "t4d" ELSE "t5"]
          /\ UNCHANGED <<closed, own, sig>>
       \* [Q5] cancel the watchdog goroutine, then join it. Only the
       \* "doglocked" mutation holds BF across the join; "dognojoin" skips
       \* it.
       \/ /\ pc["cl"] = "t4d"
          /\ CloseStep = "doglocked" => own["BF"] = None
          /\ sig' = [sig EXCEPT !.dc = TRUE]
          /\ own' = IF CloseStep = "doglocked" THEN [own EXCEPT !["BF"] = "cl"]
                    ELSE own
          /\ pc' = [pc EXCEPT !["cl"] = IF CloseStep = "dognojoin" THEN "t5"
                                        ELSE "t4j"]
          /\ UNCHANGED <<t, closed>>
       \/ /\ pc["cl"] = "t4j" /\ pc["dg"] = "exit"
          /\ own' = IF own["BF"] = "cl" THEN [own EXCEPT !["BF"] = None] ELSE own
          /\ pc' = [pc EXCEPT !["cl"] = "t5"]
          /\ UNCHANGED <<t, closed, sig>>
       \/ /\ pc["cl"] = "t5" /\ pc["ap"] = "exit"
          /\ pc' = [pc EXCEPT !["cl"] = "done"]
          /\ UNCHANGED <<t, closed, own, sig>>
    /\ UNCHANGED <<arg, g, edges, h, f, c, bus, pend, hist>>

\* In English: "Close with the blocks/ split [Q6], against state.go at
\* a596ccd4c (35.7): the closed flag, and in the same step (SealAt) the
\* pump's seal under BF with the fork loop's Next woken by
\* candidates.Close; the subscribers stop; the intake worker stops and is
\* joined; the fork loop is joined; Pump.Close cancels the batch loop and
\* joins it, then cancels the stall goroutine and joins it, holding no
\* lock ("splitlocked" holds BF across the first join; "splitdogfirst"
\* swaps the two); then the apply loop. "splitseallate" still wakes the
\* fork loop at the start (candidates.Close) and seals only in Pump.Close."
\* Literally: "CloseSplit is the disjunction of the steps from "idle" to
\* "done", each guarded by pc[cl] and what it waits for; Seal(ff, ss) is
\* the seal: f.closed set and the take woken."
Seal == /\ f' = [f EXCEPT !.closed = TRUE] /\ sig' = [WakeTake(sig) EXCEPT !.kc = TRUE]
CloseSplit ==
    /\ SplitOn
    /\ \/ /\ pc["cl"] = "idle" /\ CloseOn
          /\ closed' = TRUE
          /\ CASE SealAt = "idle" -> own["BF"] = None /\ Seal
                [] SealAt = "t4" -> /\ own["BF"] = None
                                    /\ sig' = [WakeTake(sig) EXCEPT !.kc = TRUE]
                                    /\ UNCHANGED f
                [] OTHER -> UNCHANGED <<f, sig>>
          /\ pc' = [pc EXCEPT !["cl"] = IF SealAt = "t1" THEN "t1" ELSE "t2"]
          /\ UNCHANGED <<t, own>>
       \/ /\ pc["cl"] = "t1" /\ own["BF"] = None /\ Seal
          /\ pc' = [pc EXCEPT !["cl"] = "t2"]
          /\ UNCHANGED <<t, closed, own>>
       \/ /\ pc["cl"] = "t2" /\ pc["cs"] = "idle" /\ pc["bf"] = "idle"
          /\ pc["sw"] = "idle"
          /\ pc' = [pc EXCEPT !["cl"] = "t3", !["cs"] = "stopped",
                              !["bf"] = "stopped", !["sw"] = "stopped"]
          /\ UNCHANGED <<t, closed, own, f, sig>>
       \/ /\ pc["cl"] = "t3"
          /\ t' = [t EXCEPT !.fl = FALSE]
          /\ pc' = [pc EXCEPT !["cl"] = "t3w"]
          /\ UNCHANGED <<closed, own, f, sig>>
       \/ /\ pc["cl"] = "t3w" /\ pc["iw"] = "exit"
          /\ (TakeOn => pc["tk"] = "exit")
          /\ pc' = [pc EXCEPT !["cl"] = "t4"]
          /\ UNCHANGED <<t, closed, own, f, sig>>
       \/ /\ pc["cl"] = "t4"
          /\ CloseStep = "splitlocked" => own["BF"] = None
          /\ IF SealAt = "t4"
             THEN /\ own["BF"] = None
                  /\ f' = [f EXCEPT !.closed = TRUE]
                  /\ sig' = [sig EXCEPT !.fc = TRUE]
             ELSE /\ sig' = IF CloseStep = "splitdogfirst" THEN [sig EXCEPT !.dc = TRUE]
                            ELSE [sig EXCEPT !.fc = TRUE]
                  /\ UNCHANGED f
          /\ own' = IF CloseStep = "splitlocked" THEN [own EXCEPT !["BF"] = "cl"] ELSE own
          /\ pc' = [pc EXCEPT !["cl"] = IF CloseStep = "splitdogfirst" THEN "t4j" ELSE "t4w"]
          /\ UNCHANGED <<t, closed>>
       \/ /\ pc["cl"] = "t4w" /\ pc["fw"] = "exit"
          /\ own' = IF own["BF"] = "cl" THEN [own EXCEPT !["BF"] = None] ELSE own
          /\ sig' = IF CloseStep = "splitdogfirst" THEN sig ELSE [sig EXCEPT !.dc = TRUE]
          /\ pc' = [pc EXCEPT !["cl"] = IF CloseStep = "splitdogfirst" THEN "t5" ELSE "t4j"]
          /\ UNCHANGED <<t, closed, f>>
       \/ /\ pc["cl"] = "t4j" /\ pc["dg"] = "exit"
          /\ sig' = IF CloseStep = "splitdogfirst" THEN [sig EXCEPT !.fc = TRUE] ELSE sig
          /\ pc' = [pc EXCEPT !["cl"] = IF CloseStep = "splitdogfirst" THEN "t4w" ELSE "t5"]
          /\ UNCHANGED <<t, closed, own, f>>
       \/ /\ pc["cl"] = "t5" /\ pc["ap"] = "exit"
          /\ pc' = [pc EXCEPT !["cl"] = "done"]
          /\ UNCHANGED <<t, closed, own, f, sig>>
    /\ UNCHANGED <<arg, g, edges, h, c, bus, pend, hist>>

-----------------------------------------------------------------------------
\* Environment

\* In English: "A coalescing window for x expires (bounded)."
\* Literally: "Expire(x): x's window is open and expiries remain; it
\* closes and x's expiry count goes up."
Expire(x) ==
    /\ bus.win[x] /\ bus.exp[x] < MaxExpire
    /\ bus' = [bus EXCEPT !.win[x] = FALSE, !.exp[x] = @ + 1]
    /\ UNCHANGED <<pc, arg, own, g, edges, h, f, t, c, pend, closed, sig, hist>>

-----------------------------------------------------------------------------
\* In English: "The steps only the block-fetch subscriber takes."
\* Literally: "BfStep is the disjunction of BfTake for some peer, the
\* answer handlers, verification and queueing."
BfStep ==
    \/ \E x \in Peers : BfTake(x)
    \/ BfDiscard \/ BfBlock \/ BfStale \/ BfDone
    \/ BfVerify \/ BfQueue \/ BfVerifyHeld \/ BfQueueHeld

\* In English: "The steps only the resync subscriber takes."
\* Literally: "RsStep is RsTake, taking CS at "s1", BF at "s2", or
\* RsRecover."
RsStep ==
    \/ RsTake
    \/ Acquire("rs", "CS", "s1", "s2")
    \/ (LsReadable("recover") /\ Acquire("rs", "BF", "s2", "s3"))
    \/ RsRecover

\* In English: "Every step goroutine p can take."
\* Literally: "Step(p) is the disjunction of every shared action
\* instantiated with p (header, rollback, dispatch, continuation, timeout,
\* flush, replay, finish and publish steps) and the steps named for p
\* alone."
Step(p) ==
    \/ Claim(p) \/ ClaimLeafA(p) \/ ClaimLeafB(p)
    \/ PinAdd(p) \/ PinFork(p) \/ Mismatch(p) \/ HdrRelease(p) \/ HdrFetch(p)
    \/ HdrDone(p) \/ HdrNext(p)
    \/ Acquire(p, "RB", "rr", "rg")
    \/ Acquire(p, "GA", "rg", "r1") \/ RbPub(p)
    \/ Acquire(p, "BF", "r1", "r2")
    \/ Acquire(p, "W", "r2", "r3") \/ RbChain(p) \/ RbQueue(p)
    \/ MismatchDeep(p) \/ Acquire(p, "RB", "vr", "vp") \/ RcPub(p)
    \/ DBegin(p) \/ DBind(p) \/ DWait(p) \/ DWake(p) \/ DTimeout(p)
    \/ HdrRestart(p)
    \/ ContSpawn(p) \/ ContRun(p)
    \/ WdRun(p)
    \/ Acquire(p, "CS", "f0", "f1") \/ Acquire(p, "BF", "f1", "f2")
    \/ FlRun(p)
    \/ RpStart(p)
    \/ Finish(p) \/ Publish(p) \/ PublishLocked(p) \/ DetachPub(p)
    \/ (p = "cs" /\ \E x \in Peers : CsHeader(x) \/ CsRollback(x)
                                    \/ CsRollbackDeep(x))
    \/ (p = "bf" /\ BfStep)
    \/ (p = "rs" /\ RsStep)
    \/ (p = "sw" /\ SwStep)
    \/ (p = "ap" /\ (ApStart \/ ApCommit \/ ApLock \/ ApWant \/ ApPublish
                     \/ ApExit))
    \/ (p = "cl" /\ (CloseCur \/ CloseTgt \/ CloseSplit))
    \/ (p = "iw" /\ IwLoop)
    \/ (p = "fw" /\ (FwLoop \/ FwExit))
    \/ (p = "wt" /\ (AwCall \/ AwWait \/ AwWake \/ AwRecheck \/ AcCheck
                     \/ AcSelect \/ AcChan \/ AcCall))
    \/ (p = "cx" /\ CxRun)
    \/ (p = "tk" /\ (TkCall \/ TkWait \/ TkWake \/ TkRecheck))
    \/ (p = "dg" /\ DgLoop)
    \/ RqFail(p)

\* In English: "Nothing left to do: every goroutine is at rest."
\* Literally: "Quiet holds when every pc[p] is one of idle, off, loop,
\* exit, stopped or done."
Quiet == \A p \in Procs : \/ pc[p] \in {"idle", "off", "loop", "exit", "stopped",
                                        "done"}
                         \/ (p = "tk" /\ pc[p] = "kw")   \* no candidate yet
                         \* the horizon wait also waits for a snapshot
                         \* publication, which this model does not make
                         \/ (p = "wt" /\ AwCaller /\ CallerKind = "hz"
                             /\ pc[p] \in {"pw", "cw"})

\* In English: "A step: some goroutine steps, a timer fires, a window
\* expires, or (only when quiet) nothing changes, so that TLC reports every
\* other stuck state as a deadlock."
\* Literally: "Next is: some p in Procs takes Step(p), or FireWd, or
\* FireFl, or AwCancel, or Recycle, or some x has Expire(x), or Quiet
\* holds and vars are unchanged."
Next ==
    \/ \E p \in Procs : Step(p)
    \/ FireWd \/ FireFl \/ AwCancel \/ Recycle
    \/ \E x \in Peers : Expire(x)
    \/ (Quiet /\ UNCHANGED vars)

\* In English: "Weak fairness for each goroutine, each timer and the
\* connection recycle."
\* (WF_v(A): if A stays enabled it eventually happens.)
\* Literally: "Fairness is the conjunction over p in Procs of WF_vars of
\* Step(p), with WF_vars(FireWd), WF_vars(FireFl) and WF_vars(Recycle)."
Fairness == /\ \A p \in Procs : WF_vars(Step(p))
            /\ WF_vars(FireWd) /\ WF_vars(FireFl) /\ WF_vars(Recycle)

\* In English: "The safety and the liveness specifications."
\* Literally: "Spec is Init and always [Next]_vars; LiveSpec is Spec and
\* Fairness."
Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* Properties

\* In English: "A few type checks."
\* Literally: "TypeOK: own maps ExLocks into Procs plus None; G's readers
\* and pending writers are subsets of Procs; every tracked and discard count
\* is a natural number."
TypeOK ==
    /\ own \in [ExLocks -> Procs \cup {None}]
    /\ g.r \subseteq Procs /\ g.q \subseteq Procs
    /\ \A x \in Peers : f.tracked[x] \in Nat /\ f.discard[x] \in Nat
    /\ \A x \in Peers : f.held[x] \in Nat

\* In English: "Headers accepted per peer in order: a peer's headers handled
\* directly are handled in delivery order, and so are those handled from
\* its buffer."
\* Literally: "HeadersInOrder: hist.disorder is FALSE."
HeadersInOrder == ~hist.disorder

\* In English: "The chain, then the queued headers, are blocks 1, 2, 3, ...
\* with no gap: blocks reach the chain in header order."
\* Literally: "QueueContiguous: with s the concatenation of chain and hq, s
\* equals the sequence mapping each i in its domain to i."
QueueContiguous ==
    LET s == c.chain \o h.hq IN s = [i \in 1..Len(s) |-> i]

\* In English: "The apply loop never runs ahead of the chain."
\* Literally: "AppliedOnChain: applied is at most Len(chain)."
AppliedOnChain == c.applied <= Len(c.chain)

\* In English: "At most one request is outstanding for the ledger at a
\* time, and a tracked request belongs to the running batch: a request is
\* cleared on delivery (BatchDone) or teardown (timeout, recovery)."
\* Literally: "OneLiveRequest: at most one x has a positive tracked count,
\* none has more than one, and every x with a positive count is the peer
\* of a batch that is on."
OneLiveRequest ==
    /\ Cardinality({x \in Peers : f.tracked[x] > 0}) <= 1
    /\ \A x \in Peers : f.tracked[x] <= 1
    /\ \A x \in Peers : f.tracked[x] > 0 => f.on /\ f.peer = x

\* In English: "A batch begins only when none is live: no dispatch assigns
\* the ready channel and the request over a running batch, orphaning them
\* [F-N6]."
\* Literally: "NoStartOverLive: hist.over is FALSE."
NoStartOverLive == ~hist.over

\* In English: "Resync requests coalesce: per peer, at most one publication
\* per coalescing window."
\* Literally: "ResyncCoalesced: for every x, x's publication count is at
\* most its expiry count plus one."
ResyncCoalesced == \A x \in Peers : bus.pub[x] <= bus.exp[x] + 1

\* In English: "No continuation slot is ever missing (an abstraction check)."
\* Literally: "NoSlotOverflow: hist.overflow is FALSE."
NoSlotOverflow == ~hist.overflow

\* In English: "No event queued on pendingPublishes is published while a
\* lock is held (the PublishUnderLock mutation breaks this). It held in
\* every earlier config because the model's peer rollback never published
\* at all: the inline LocalLedgerRollback resync (F-C1) was missing, so
\* the only publications were the queued requestChainsyncResync ones."
\* Literally: "NoPublishUnderLock: hist.pubLocked is FALSE."
NoPublishUnderLock == ~hist.pubLocked

\* In English: "The peer rollback's LocalLedgerRollback resync is never
\* published with the intake lock held [F-C1]."
\* Literally: "ResyncNotUnderIntake: hist.resyncLocked is FALSE."
ResyncNotUnderIntake == ~hist.resyncLocked

\* In English: "The resync subscriber is never detached by a stalled
\* publisher: once detached the node stops reacting to every resync."
\* Literally: "ResyncAttached: hist.detached is FALSE."
ResyncAttached == ~hist.detached

\* In English: "Every read of the pipeline owner (headerPipelineConnId) is
\* ordered with its writes [F-C2]: every writer holds BF, so a read made
\* without BF while another goroutine holds it may observe a write in
\* flight (ouroboros.ConnectionId is two interface words: a torn read)."
\* Literally: "OwnerReadOrdered: hist.race is FALSE."
OwnerReadOrdered == ~hist.race

\* In English: "The order graph: today it must be free of cycles; in the
\* target every pair goes outward-to-inward by rank and no leaf lock is
\* held while another lock is taken."
\* Literally: "LockOrder: if IsTarget, every pair <<a, b>> in edges has a
\* not a leaf and Rank(a) < Rank(b); otherwise no pair in TC(edges) has
\* equal elements."
LockOrder ==
    IF IsTarget
    THEN \A e \in edges : e[1] \notin Leaves /\ Rank(e[1]) < Rank(e[2])
    ELSE \A e \in TC(edges) : e[1] # e[2]

\* In English: "No timer fires after Close has returned, and the watchdog
\* goroutine [Q5] neither sees a deadline nor runs the handler then."
\* Literally: "NoTimerAfterClose: hist.late is FALSE."
NoTimerAfterClose == ~hist.late

\* In English: "No batch begins after the queue was closed [Q1], and with
\* the split [Q6] no continuation begins after the ledger's closed flag
\* (C18: continuations are gated from the first line of Close)."
\* Literally: "NoBeginAfterClosed: hist.beginClosed is FALSE."
NoBeginAfterClosed == ~hist.beginClosed

\* In English: "With the split [Q6], each resync a header path's abandon
\* owes is published exactly once: never more than owed, and all of it
\* once no goroutine has anything left to publish."
\* Literally: "SettleOwed: op <= oc, and if every pend[p] is empty and no
\* p is publishing then op = oc."
SettleOwed ==
    /\ sig.op <= sig.oc
    /\ (\A p \in Procs : pend[p] = <<>> /\ pc[p] \notin {"pub", "pubL"})
           => sig.op = sig.oc

\* In English: "No lost wakeup [Q2]: whenever BF is free and the waiter is
\* parked with nothing pending to release it, the reason it would return
\* does not hold: the batch is not idle, the queue is not closed, and its
\* context is not cancelled with the callback already run. (A waiter whose
\* batch was replaced by a later one is woken when that one ends; the
\* predicate then returns at once.)"
\* Literally: "NoLostWakeup: with AwOn, wt at "cw", BF free and no pending
\* broadcast, none of BatchIdle, f.closed, or ctx with cx off holds."
NoLostWakeup ==
    AwOn /\ pc["wt"] = "cw" /\ own["BF"] = None /\ ~sig.bc
        => ~(BatchIdle \/ f.closed \/ (sig.ctx /\ pc["cx"] = "off"))

\* In English: "M-FORKCONC: the caller is woken as today's captured
\* capacity channel wakes it: whenever BF is free and the caller is parked
\* in the cond wait with nothing pending to release it, no batch has ended
\* (no broadcast) since the caller's own capture, the queue is not closed,
\* and its context is not cancelled with the callback already run. The
\* select on the channel ("pw") needs no such check: it is enabled as
\* soon as the channel is closed."
CallerWakes ==
    AwCaller /\ pc["wt"] = "cw" /\ own["BF"] = None /\ ~sig.bc
        => ~(sig.eg # arg["wt"].i \/ f.closed \/ (sig.ctx /\ pc["cx"] = "off"))

\* In English: "M-FORKCONC: the caller's batch-end wait never returns at
\* once with no batch end since the caller's capture; such a return sends
\* the caller's loop round again with nothing changed (a busy loop until
\* the other wake source fires)."
NoSpin == ~hist.spin

\* In English: "The closing step wakes a parked TakeCandidate [Q4]: whenever
\* BF is free and the Switcher is parked with nothing pending to release
\* it, the queue is not closed. Without it the ledger's Close hangs at its
\* join of the Switcher's loop (the close/join property: CloseJoins cannot
\* fail as an invariant, because Close waits for the join)."
CloseWakesTake ==
    TakeOn /\ pc["tk"] = "kw" /\ own["BF"] = None /\ ~sig.kb => ~TkClosed

\* In English: "When Close has returned, every goroutine the ledger owns
\* has exited (the resync subscriber belongs to the ouroboros package, the
\* AwaitBatchEnd waiter to gouroboros and its callback to context)."
\* Literally: "CloseJoins: if pc[cl] is done then every p other than rs,
\* cl, wt and cx is off, exit or stopped."
CloseJoins ==
    pc["cl"] = "done" =>
        \A p \in Procs \ {"rs", "cl", "wt", "cx"} :
            pc[p] \in {"off", "exit", "stopped"}

\* In English: "When Close has returned, no continuation goroutine runs."
\* Literally: "ContJoined: if pc[cl] is done then every continuation slot
\* (today) or the fetch worker (target) is off or exit."
ContJoined ==
    pc["cl"] = "done" =>
        \A p \in (IF IsTarget THEN {"fw"} ELSE ContSlots) :
            pc[p] \in {"off", "exit"}

\* In English: "The observable variables: headers sent per peer, the last
\* handled delivery index per peer and kind, the chain, and resync
\* publications per peer."
\* Literally: "obs is the tuple of h.cnt, h.last, c.chain and bus.pub."
obs == <<h.cnt, h.last, c.chain, bus.pub>>

\* In English: "What an observer may see change in one step, in either
\* mode: a peer sends one more header; a header is handled after every
\* earlier one of its kind and only once sent; the chain grows by the next
\* blocks in order or loses its tip; one more resync is published for a
\* peer. Both configurations refine this."
\* Literally: "ObsNext: for every x, cnt[x] is unchanged or one more; for
\* every x and kind k, last[x][k] is unchanged or larger and at most
\* cnt'[x]; the chain is unchanged, or keeps its first Len(chain) elements
\* with each later element i equal to i, or equals Front(chain); for every
\* x, pub[x] is unchanged or one more."
ObsNext ==
    /\ \A x \in Peers : h'.cnt[x] \in {h.cnt[x], h.cnt[x] + 1}
    /\ \A x \in Peers : \A k \in {"d", "r"} :
         \/ h'.last[x][k] = h.last[x][k]
         \/ h.last[x][k] < h'.last[x][k] /\ h'.last[x][k] <= h'.cnt[x]
    /\ \/ c'.chain = c.chain
       \/ /\ Len(c'.chain) > Len(c.chain)
          /\ SubSeq(c'.chain, 1, Len(c.chain)) = c.chain
          /\ \A i \in Len(c.chain) + 1..Len(c'.chain) : c'.chain[i] = i
       \/ /\ c.chain # <<>> /\ c'.chain = Front(c.chain)
    /\ \A x \in Peers : bus'.pub[x] \in {bus.pub[x], bus.pub[x] + 1}

\* In English: "The observable behaviour refines ObsNext."
\* Literally: "ObsRefines is: always, every step either satisfies ObsNext
\* or leaves obs unchanged."
ObsRefines == [][ObsNext]_obs

\* In English: "Liveness: every block reaches the chain; eventually no
\* request stays tracked; Close returns when it runs."
\* (<>P: eventually P; <>[]P: eventually always P.)
\* Literally: "AllFetched is: eventually Len(chain) = NB. RequestsClear is:
\* eventually always every tracked count is 0. CloseReturns is: if CloseOn
\* then eventually pc[cl] is done."
AllFetched == <>(Len(c.chain) = NB)
RequestsClear == <>[](\A x \in Peers : f.tracked[x] = 0)
CloseReturns == CloseOn => <>(pc["cl"] = "done")

\* In English: "Every AwaitBatchEnd call returns."
\* Literally: "AwaitReturns: with AwOn, always, wt away from idle leads to
\* wt idle."
AwaitReturns == AwOn => [](pc["wt"] # "idle" => <>(pc["wt"] = "idle"))

\* In English: "Peers are interchangeable."
\* Literally: "Sym is the set of permutations of Peers."
Sym == Permutations(Peers)
=============================================================================
