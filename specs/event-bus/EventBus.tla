------------------------------ MODULE EventBus ------------------------------
(***************************************************************************)
(* Dingo's in-process event bus: what a subscriber receives, in what       *)
(* order, after Unsubscribe and after Stop or Close, with backpressure on  *)
(* a full subscriber buffer.                                               *)
(*                                                                         *)
(* No Cardano reference: the bus is Dingo's own plumbing (UNSOURCED for    *)
(* every rule below). The rules are read from the Go code.                 *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                          *)
(*   [D1] event/event.go Publish: takes stopMu for read, returns at once   *)
(*        if the bus is stopped, else snapshots the subscribers in id      *)
(*        order and hands the event to each in turn, holding stopMu for    *)
(*        read across every wait. A delivery error unsubscribes that       *)
(*        subscriber, still under stopMu.                                  *)
(*   [D2] event/event.go channelSubscriber.deliverWait: takes the          *)
(*        subscriber's mu for read; a closed subscriber, or one whose      *)
(*        closeReq is closed, is skipped; else a free slot takes the       *)
(*        event; else the publisher waits for a slot, closeReq, the bus    *)
(*        stop channel or (Detach policy only) the delivery timeout, which *)
(*        requests closure with the "stalled" cause. Deliver reports a     *)
(*        stalled closure as an error, any other closure as success.       *)
(*   [D3] event/event.go channelSubscriber.close: closes closeReq first,   *)
(*        then takes mu for write, marks closed and closes the channel;    *)
(*        Close (terminal) first discards what is buffered.                *)
(*   [D4] event/event.go unsubscribe: removes the subscriber from the map  *)
(*        and snapshot under e.mu, then closes it. UnsubscribeAndWait then *)
(*        waits for the dispatch goroutine's done channel.                 *)
(*   [D5] event/event.go SubscribeFuncWithBufferPolicy dispatch goroutine: *)
(*        receives from the channel until it is closed and drained; once   *)
(*        terminalClosing is set it returns on its next receive; else it   *)
(*        runs the handler.                                                *)
(*   [D6] event/event.go shutdown: closes stopCh, then takes stopMu for    *)
(*        write and marks the bus stopped, waits for the async and ordered *)
(*        workers, removes and closes every subscriber (Close discards     *)
(*        their buffers), then waits for every dispatch goroutine.         *)
(*   [D7] event/ordered.go PublishOrdered and orderedWorker: one FIFO per  *)
(*        event type drained by one worker that calls Publish; event.go    *)
(*        PublishAsync and asyncWorker: one shared FIFO drained by         *)
(*        AsyncWorkerPoolSize workers that call Publish. A worker drops    *)
(*        what it dequeued once stopCh is closed.                          *)
(*   [D9] ledger/state.go: the ledger subscribes to its connection-closed  *)
(*        events with SubscribeFunc, the Detach policy; its handler takes  *)
(*        chainsyncMutex, and a close is the only release of the           *)
(*        blockfetch requests tracked for that connection (chainsync.go    *)
(*        handleConnectionClosedEvent). node.go's translating subscriber   *)
(*        is lossless and says the event "is not replayed".                *)
(*   [D8] sync.RWMutex writer preference: once Lock has been called, a new *)
(*        RLock waits until that writer has had its turn.                  *)
(*   [D10] ledger/pending_publish.go: a chainsyncMutex holder queues its   *)
(*        events and publishes them only after the unlock, and no holder   *)
(*        waits on the connection manager's close publisher or the node's  *)
(*        translator. Modelled as a lock holder that may or may not        *)
(*        publish into the stream whose handler needs the lock.            *)
(*                                                                         *)
(* One event type. Each publisher publishes events 1..N in order through   *)
(* Path. Each subscriber is a SubscribeFunc with a buffer of B. A handler  *)
(* may publish one event of the same type from inside itself, or          *)
(* unsubscribe itself, on its first event. One outside caller may         *)
(* unsubscribe Target, and one may Stop or Close the bus. Not modelled:   *)
(* the restart after Stop, PublishBlocking, remote subscribers (their     *)
(* Deliver is bounded by a timer in its own goroutine), channel           *)
(* subscribers read by their caller (no dispatch goroutine), and more     *)
(* than one event type.                                                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Pubs,             \* publishers, each publishing events 1..N
    NS,               \* subscribers 1..NS, all subscribed before any
                      \* publish; the number is the subscriber id
    N,                \* events per publisher
    B,                \* each subscriber's channel buffer
    QCap,             \* the ordered lane's or the shared queue's capacity
    Path,             \* "sync": Publish; "ordered": PublishOrdered;
                      \* "async": PublishAsync with two workers
    BlockSubs,        \* subscribers with SubscriberBackpressureBlock
    HandlerPublishes, \* subscribers whose handler publishes once (sync)
    HandlerUnsubs,    \* subscribers whose handler unsubscribes itself
    Target,           \* the subscriber the outside caller unsubscribes
    UnsubMode,        \* "none", "plain" (Unsubscribe) or "wait"
                      \* (UnsubscribeAndWait)
    StopMode,         \* "none", "stop" (Stop) or "close" (Close)
    SignalFirst,      \* Dingo [D6]: close stopCh before taking stopMu;
                      \* FALSE is a mutation
    CloseReqFirst,    \* Dingo [D3]: close closeReq before taking mu;
                      \* FALSE is a mutation
    UnsubCloses,      \* Dingo [D4]: unsubscribe closes the subscriber;
                      \* FALSE is a mutation
    WaitJoins,        \* Dingo [D4]: UnsubscribeAndWait waits for done;
                      \* FALSE is a mutation
    Required,         \* subscribers whose owner has no replay for a
                      \* missed event, such as the ledger's
                      \* connection-closed stream [D9]
    LockSubs,         \* subscribers whose handler takes a lock that one
                      \* outside holder may hold [D10]; {} for no holder
    HolderPublishes   \* the holder publishes one event while holding the
                      \* lock; Dingo [D10] is FALSE, TRUE is a mutation

\* In English: "The goroutines that run Publish: each publisher itself on
\* the sync path, else the lane's one worker or the two shared workers;
\* and a goroutine standing for each handler that publishes from inside
\* itself."
\* Literally: "Workers is defined as: if Path is "ordered" then the set
\*   holding the pair <<"lane", "1">>; if Path is "async" then the set
\*   holding <<"w", "1">> and <<"w", "2">>; otherwise the empty set.
\*   Deliverers is defined as: Workers, together with <<"pub", p>> for
\*   every p in Pubs when Path is "sync", together with <<"h", s>> for
\*   every s in HandlerPublishes."
\* (CASE c1 -> e1 [] c2 -> e2 [] OTHER -> e3 is the first branch whose
\* condition holds; {f(x) : x \in S} is the set of f(x) for every x in S.)
Workers ==
    CASE Path = "ordered" -> {<<"lane", "1">>}
      [] Path = "async"   -> {<<"w", "1">>, <<"w", "2">>}
      [] OTHER            -> {}
PubDel(p) == <<"pub", p>>
HDel(s) == <<"h", s>>
LDel == <<"lk", "1">>
Deliverers ==
    Workers
      \cup (IF Path = "sync" THEN {PubDel(p) : p \in Pubs} ELSE {})
      \cup {HDel(s) : s \in HandlerPublishes}
      \cup (IF HolderPublishes /\ LockSubs # {} THEN {LDel} ELSE {})

\* In English: "The subscribers, numbered by subscriber id."
\* Literally: "Subs is defined as the set of numbers from 1 to NS."
Subs == 1..NS

\* In English: "Event i of publisher p, and the one event a handler
\* publishes from inside itself."
\* Literally: "Evt(src, i) is defined as the pair <<src, i>>."
Evt(src, i) == <<src, i>>

VARIABLES
    pubPc,      \* per publisher: "ready", "call", "enq" or "done"
    pubNext,    \* per publisher: the number of its current event
    started,    \* events whose publish call has begun
    queue,      \* the ordered lane or the shared async queue
    dpc,        \* per deliverer: "off", "call", "next", "wait", "unsub",
                \* "close", "poll", "deq" or "exit"
    devt,       \* per deliverer: the event it is publishing
    dtodo,      \* per deliverer: the snapshot subscribers still to visit
    dcur,       \* per deliverer: the subscriber it waits on or unsubscribes
    subscribed, \* subscribers in the bus's map and snapshot
    closeReq,   \* per subscriber: closeReq closed
    cause,      \* per subscriber: "none", "normal" or "stalled"
    closed,     \* per subscriber: closed under mu, channel closed
    buf,        \* per subscriber: its channel's buffered events
    handled,    \* per subscriber: events its handler ran, in order
    acc,        \* per subscriber: every event its channel accepted,
                \* in order
    hpc,        \* per subscriber's dispatch goroutine: "loop", "pub",
                \* "unsub", "ulock" or "done"
    hFirst,     \* per subscriber: its handler has run once
    upc,        \* outside unsubscriber: "idle", "lock", "wait", "done"
    uAcc,       \* acc[Target] when the unsubscribe returned
    uHandled,   \* Len(handled[Target]) when the unsubscribe returned
    spc,        \* stopper: "idle", "lock", "joinW", "subs", "joinS", "done"
    stopCh,     \* the bus stop channel is closed
    stopped,    \* the bus is marked stopped under stopMu
    terminal,   \* terminalClosing: Close has begun
    sAcc,       \* total accepted events when stopMu was taken for write
    lpc         \* lock holder: "idle", "held", "pub" (publishing while
                \* holding) or "done" (released)

\* Literally: "vars is defined as the tuple of all the variables."
vars == <<pubPc, pubNext, started, queue, dpc, devt, dtodo, dcur,
          subscribed, closeReq, cause, closed, buf, handled, acc, hpc,
          hFirst, upc, uAcc, uHandled, spc, stopCh, stopped, terminal,
          sAcc, lpc>>

\* In English: "The publishing side and the subscriber side, for UNCHANGED."
\* Literally: "pubVars is the tuple of the publisher variables; delVars of
\*   the deliverer variables; subVars of the subscriber variables; uVars
\*   of the unsubscriber's; stopVars of the stopper's."
pubVars == <<pubPc, pubNext, started, queue>>
delVars == <<dpc, devt, dtodo, dcur>>
subVars == <<subscribed, closeReq, cause, closed, buf, handled, acc,
             hpc, hFirst>>
uVars == <<upc, uAcc, uHandled>>
stopVars == <<spc, stopCh, stopped, terminal, sAcc>>

\* In English: "The sum of a function's values over a finite set."
\* Literally: "SumOver(f, S) is defined recursively: 0 if S is empty, else
\*   f at some x chosen from S plus SumOver(f, S without x)."
\* (RECURSIVE declares an operator before its definition so that it may
\* call itself; CHOOSE x \in S : TRUE picks one fixed element of S.)
RECURSIVE SumOver(_, _)
SumOver(f, S) ==
    IF S = {} THEN 0
    ELSE LET x == CHOOSE y \in S : TRUE IN f[x] + SumOver(f, S \ {x})

\* In English: "The events subscriber s's channel accepted from publisher
\* p, in the order it accepted them."
\* Literally: "FromPub(s, p) is defined as the subsequence of acc[s] whose
\*   elements have p as first component."
\* (SelectSeq(sq, Test) keeps the elements e of sq for which Test(e)
\* holds, in order.)
FromPub(s, p) ==
    LET IsP(e) == e[1] = p IN SelectSeq(acc[s], IsP)

\* In English: "The deliverers waiting on subscriber s's full buffer; each
\* holds s's mu for read."
\* Literally: "WaitersOn(s) is defined as the set of deliverers d whose
\*   dpc is "wait" and whose dcur is s."
WaitersOn(s) == {d \in Deliverers : dpc[d] = "wait" /\ dcur[d] = s}

\* In English: "Somebody has asked for s's mu for write and is waiting
\* for it: by [D8] a new deliverWait on s then waits behind it."
\* Literally: "ClosePending(s) is defined as: some deliverer is in "close"
\*   on s, or the dispatch goroutine of s is in "ulock", or the outside
\*   unsubscriber is in "lock" with Target s."
ClosePending(s) ==
    \/ \E d \in Deliverers : dpc[d] = "close" /\ dcur[d] = s
    \/ hpc[s] = "ulock"
    \/ upc = "lock" /\ Target = s /\ UnsubCloses

\* In English: "A deliverer holds stopMu for read while it is inside
\* Publish past its stopped check."
\* Literally: "HoldsStopR(d) is defined as: dpc[d] is one of "next",
\*   "wait", "unsub" and "close"."
HoldsStopR(d) == dpc[d] \in {"next", "wait", "unsub", "close"}

\* In English: "The stopper has called Lock on stopMu and not yet got it:
\* by [D8] a new RLock waits."
\* Literally: "WriterPending is defined as: spc is "lock"."
WriterPending == spc = "lock"

\* In English: "The subscriber ids in the bus's map, in id order, as
\* refreshSubscriberSnapshotLocked sorts them."
\* Literally: "Snapshot is defined as the subsequence of the sequence
\*   1, 2, ..., NS of the ids that are in subscribed."
\* ([i \in 1..NS |-> i] is the sequence whose i-th element is i.)
Snapshot ==
    LET In(s) == s \in subscribed IN SelectSeq([i \in 1..NS |-> i], In)

TypeOK ==
    /\ pubPc \in [Pubs -> {"ready", "call", "enq", "done"}]
    /\ pubNext \in [Pubs -> 1..(N + 1)]
    /\ dpc \in [Deliverers -> {"off", "call", "next", "wait", "unsub",
                               "close", "poll", "deq", "exit"}]
    /\ subscribed \subseteq Subs
    /\ cause \in [Subs -> {"none", "normal", "stalled"}]
    /\ closeReq \in [Subs -> BOOLEAN]
    /\ closed \in [Subs -> BOOLEAN]
    /\ \A s \in Subs : Len(buf[s]) <= B
    /\ hpc \in [Subs -> {"loop", "pub", "unsub", "ulock", "done"}]
    /\ upc \in {"idle", "lock", "wait", "done"}
    /\ spc \in {"idle", "lock", "joinW", "subs", "joinS", "done"}
    /\ lpc \in {"idle", "held", "pub", "done"}

\* In English: "Nothing has been published; every subscriber is
\* subscribed with an empty buffer; the workers wait on their queue."
\* Literally: "Init is defined as the conjunction of the starting value of
\*   every variable."
Init ==
    /\ pubPc = [p \in Pubs |-> IF N > 0 THEN "ready" ELSE "done"]
    /\ pubNext = [p \in Pubs |-> 1]
    /\ started = {}
    /\ queue = <<>>
    /\ dpc = [d \in Deliverers |-> IF d \in Workers THEN "poll" ELSE "off"]
    /\ devt = [d \in Deliverers |-> <<>>]
    /\ dtodo = [d \in Deliverers |-> <<>>]
    /\ dcur = [d \in Deliverers |-> CHOOSE s \in Subs : TRUE]
    /\ subscribed = Subs
    /\ closeReq = [s \in Subs |-> FALSE]
    /\ cause = [s \in Subs |-> "none"]
    /\ closed = [s \in Subs |-> FALSE]
    /\ buf = [s \in Subs |-> <<>>]
    /\ handled = [s \in Subs |-> <<>>]
    /\ acc = [s \in Subs |-> <<>>]
    /\ hpc = [s \in Subs |-> "loop"]
    /\ hFirst = [s \in Subs |-> FALSE]
    /\ upc = IF UnsubMode = "none" THEN "done" ELSE "idle"
    /\ uAcc = 0
    /\ uHandled = 0
    /\ spc = IF StopMode = "none" THEN "done" ELSE "idle"
    /\ stopCh = FALSE
    /\ stopped = FALSE
    /\ terminal = FALSE
    /\ sAcc = 0
    /\ lpc = IF LockSubs = {} THEN "done" ELSE "idle"

-----------------------------------------------------------------------------
(* Publishers                                                              *)

\* In English: "Publisher p moves on to its next event, or finishes."
\* Literally: "Advance(p) is defined as: pubNext of p goes up by one, and
\*   pubPc of p becomes "done" if that passes N, else "ready"."
Advance(p) ==
    /\ pubNext' = [pubNext EXCEPT ![p] = @ + 1]
    /\ pubPc' = [pubPc EXCEPT ![p] =
                     IF pubNext[p] + 1 > N THEN "done" ELSE "ready"]

\* In English: "Publisher p calls Publish, PublishOrdered or PublishAsync
\* for its next event. On the sync path its own goroutine runs Publish."
\* Literally: "Begin(p) is defined as: pubPc of p is "ready"; the event
\*   joins started; pubPc of p becomes "call"; on the sync path the
\*   deliverer of p enters "call" with that event."
Begin(p) ==
    /\ pubPc[p] = "ready"
    /\ started' = started \cup {Evt(p, pubNext[p])}
    /\ pubPc' = [pubPc EXCEPT ![p] = "call"]
    /\ IF Path = "sync"
         THEN /\ dpc' = [dpc EXCEPT ![PubDel(p)] = "call"]
              /\ devt' = [devt EXCEPT ![PubDel(p)] = Evt(p, pubNext[p])]
         ELSE UNCHANGED <<dpc, devt>>
    /\ UNCHANGED <<pubNext, queue, dtodo, dcur>>
    /\ UNCHANGED <<subVars, uVars, stopVars>>

\* In English: "PublishOrdered or PublishAsync takes stopMu for read
\* (waiting behind a pending writer), gives up on a stopped bus, else
\* releases it and goes to enqueue [D7]."
\* Literally: "EnqCall(p) is defined as: Path is not "sync", pubPc of p is
\*   "call" and no writer is pending; if stopped then p advances, else
\*   pubPc of p becomes "enq"."
EnqCall(p) ==
    /\ Path # "sync" /\ pubPc[p] = "call" /\ ~WriterPending
    /\ IF stopped
         THEN Advance(p)
         ELSE /\ pubPc' = [pubPc EXCEPT ![p] = "enq"]
              /\ UNCHANGED pubNext
    /\ UNCHANGED <<started, queue, delVars, subVars, uVars, stopVars>>

\* In English: "The publisher puts its event on the queue if there is
\* room, or gives up once the bus stop channel is closed."
\* Literally: "Enqueue(p) is defined as: pubPc of p is "enq", and either
\*   the queue is shorter than QCap and the event is appended, or stopCh
\*   is closed and the queue is unchanged; p advances."
Enqueue(p) ==
    /\ pubPc[p] = "enq"
    /\ \/ /\ Len(queue) < QCap
          /\ queue' = Append(queue, Evt(p, pubNext[p]))
       \/ /\ stopCh
          /\ UNCHANGED queue
    /\ Advance(p)
    /\ UNCHANGED <<started, delVars, subVars, uVars, stopVars>>

-----------------------------------------------------------------------------
(* Workers [D7]                                                            *)

\* In English: "A worker sees the stop channel closed and exits."
\* Literally: "WorkerStop(w) is defined as: dpc of w is "poll" or "deq"
\*   and stopCh is closed; dpc of w becomes "exit"."
WorkerStop(w) ==
    /\ dpc[w] \in {"poll", "deq"} /\ stopCh
    /\ dpc' = [dpc EXCEPT ![w] = "exit"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, subVars, uVars, stopVars>>

\* In English: "A worker takes the head of the queue."
\* Literally: "WorkerTake(w) is defined as: dpc of w is "poll" and the
\*   queue is not empty; its head becomes w's event, the queue loses it,
\*   and dpc of w becomes "deq"."
WorkerTake(w) ==
    /\ dpc[w] = "poll" /\ queue # <<>>
    /\ devt' = [devt EXCEPT ![w] = Head(queue)]
    /\ queue' = Tail(queue)
    /\ dpc' = [dpc EXCEPT ![w] = "deq"]
    /\ UNCHANGED <<pubPc, pubNext, started, dtodo, dcur>>
    /\ UNCHANGED <<subVars, uVars, stopVars>>

\* In English: "The stop channel is still open after the dequeue, so the
\* worker calls Publish."
\* Literally: "WorkerPublish(w) is defined as: dpc of w is "deq" and stopCh
\*   is open; dpc of w becomes "call"."
WorkerPublish(w) ==
    /\ dpc[w] = "deq" /\ ~stopCh
    /\ dpc' = [dpc EXCEPT ![w] = "call"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, subVars, uVars, stopVars>>

-----------------------------------------------------------------------------
(* Publish, run by a deliverer [D1] [D2]                                   *)

\* In English: "Publish has returned: a sync publisher moves on, a worker
\* polls again, a handler's publish hands control back to its handler.
\* This releases stopMu."
\* Literally: "Finish(d) is defined as: a worker's dpc becomes "poll"; a
\*   handler deliverer's becomes "off" and its handler's hpc "loop"; a
\*   publisher's becomes "off" and that publisher advances."
Finish(d) ==
    CASE d \in Workers ->
            /\ dpc' = [dpc EXCEPT ![d] = "poll"]
            /\ UNCHANGED <<pubPc, pubNext, hpc>>
      [] d[1] = "h" ->
            /\ dpc' = [dpc EXCEPT ![d] = "off"]
            /\ hpc' = [hpc EXCEPT ![d[2]] = "loop"]
            /\ UNCHANGED <<pubPc, pubNext>>
      [] d = LDel ->
            /\ dpc' = [dpc EXCEPT ![d] = "off"]
            /\ UNCHANGED <<pubPc, pubNext, hpc>>
      [] OTHER ->
            /\ dpc' = [dpc EXCEPT ![d] = "off"]
            /\ Advance(d[2])
            /\ UNCHANGED hpc

\* In English: "Publish takes stopMu for read, waiting behind a pending
\* writer; on a stopped bus it returns at once, else it snapshots the
\* subscribers in id order."
\* Literally: "Call(d) is defined as: dpc of d is "call" and no writer is
\*   pending; if stopped then d finishes, else d's todo becomes the
\*   snapshot and dpc of d becomes "next"."
Call(d) ==
    /\ dpc[d] = "call" /\ ~WriterPending
    /\ IF stopped
         THEN /\ Finish(d)
              /\ UNCHANGED dtodo
         ELSE /\ dtodo' = [dtodo EXCEPT ![d] = Snapshot]
              /\ dpc' = [dpc EXCEPT ![d] = "next"]
              /\ UNCHANGED <<pubPc, pubNext, hpc>>
    /\ UNCHANGED <<started, queue, devt, dcur>>
    /\ UNCHANGED <<subscribed, closeReq, cause, closed, buf, handled, acc,
                   hFirst, uVars, stopVars>>

\* In English: "Every subscriber in the snapshot has been visited, so
\* Publish returns."
\* Literally: "PublishDone(d) is defined as: dpc of d is "next" and its todo is
\*   empty; d finishes."
PublishDone(d) ==
    /\ dpc[d] = "next" /\ dtodo[d] = <<>>
    /\ Finish(d)
    /\ UNCHANGED <<started, queue, devt, dtodo, dcur>>
    /\ UNCHANGED <<subscribed, closeReq, cause, closed, buf, handled, acc,
                   hFirst, uVars, stopVars>>

\* In English: "deliverWait on the next subscriber s: skip a closed one,
\* or one whose closure was requested (a stalled one is unsubscribed);
\* else take a free slot; else wait. A pending writer on s's mu makes
\* the reader wait first [D8]."
\* Literally: "Deliver(d) is defined as: dpc of d is "next", its todo is
\*   not empty, s is its head and nobody waits for s's mu for write; the
\*   todo loses s; then if s is closed d stays in "next"; else if s's
\*   closure was requested d goes to "unsub" on s when the cause is
\*   "stalled" and stays in "next" otherwise; else if s's buffer has room
\*   the event is appended and s's count goes up; else d waits on s."
Deliver(d) ==
    LET s == Head(dtodo[d]) IN
    /\ dpc[d] = "next" /\ dtodo[d] # <<>> /\ ~ClosePending(s)
    /\ dtodo' = [dtodo EXCEPT ![d] = Tail(@)]
    /\ CASE closed[s] ->
              UNCHANGED <<dpc, dcur, buf, acc>>
         [] closeReq[s] ->
              /\ dpc' = [dpc EXCEPT ![d] =
                           IF cause[s] = "stalled" THEN "unsub" ELSE "next"]
              /\ dcur' = [dcur EXCEPT ![d] = s]
              /\ UNCHANGED <<buf, acc>>
         [] Len(buf[s]) < B ->
              /\ buf' = [buf EXCEPT ![s] = Append(@, devt[d])]
              /\ acc' = [acc EXCEPT ![s] = Append(@, devt[d])]
              /\ UNCHANGED <<dpc, dcur>>
         [] OTHER ->
              /\ dpc' = [dpc EXCEPT ![d] = "wait"]
              /\ dcur' = [dcur EXCEPT ![d] = s]
              /\ UNCHANGED <<buf, acc>>
    /\ UNCHANGED <<pubVars, devt, subscribed, closeReq, cause, closed,
                   handled, hpc, hFirst, uVars, stopVars>>

\* In English: "A slot frees while the publisher waits, and it takes it."
\* Literally: "WaitRoom(d) is defined as: dpc of d is "wait" on s and s's
\*   buffer has room; the event is appended, s's count goes up and dpc of
\*   d becomes "next"."
WaitRoom(d) ==
    LET s == dcur[d] IN
    /\ dpc[d] = "wait" /\ Len(buf[s]) < B
    /\ buf' = [buf EXCEPT ![s] = Append(@, devt[d])]
    /\ acc' = [acc EXCEPT ![s] = Append(@, devt[d])]
    /\ dpc' = [dpc EXCEPT ![d] = "next"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, subscribed, closeReq, cause,
                   closed, handled, hpc, hFirst, uVars, stopVars>>

\* In English: "The waiting publisher is released by s's closeReq (a
\* stalled closure is then unsubscribed) or by the bus stop channel."
\* Literally: "WaitReleased(d) is defined as: dpc of d is "wait" on s, and
\*   s's closeReq or stopCh is closed; dpc of d becomes "unsub" if s's
\*   closeReq is closed with cause "stalled", else "next"."
WaitReleased(d) ==
    LET s == dcur[d] IN
    /\ dpc[d] = "wait" /\ (closeReq[s] \/ stopCh)
    /\ dpc' = [dpc EXCEPT ![d] =
                 IF closeReq[s] /\ cause[s] = "stalled" THEN "unsub"
                 ELSE "next"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, subVars, uVars, stopVars>>

\* In English: "The delivery timeout fires for a Detach subscriber: the
\* publisher requests its closure as stalled and will unsubscribe it."
\* Literally: "WaitTimeout(d) is defined as: dpc of d is "wait" on s and s
\*   is not in BlockSubs; if s has no cause yet it becomes "stalled" and
\*   its closeReq closes; dpc of d becomes "unsub" if s's cause is then
\*   "stalled", else "next"."
WaitTimeout(d) ==
    LET s == dcur[d]
        c == IF cause[s] = "none" THEN "stalled" ELSE cause[s] IN
    /\ dpc[d] = "wait" /\ s \notin BlockSubs
    /\ cause' = [cause EXCEPT ![s] = c]
    /\ closeReq' = [closeReq EXCEPT ![s] = TRUE]
    /\ dpc' = [dpc EXCEPT ![d] = IF c = "stalled" THEN "unsub" ELSE "next"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, subscribed, closed, buf,
                   handled, acc, hpc, hFirst, uVars, stopVars>>

\* In English: "requestClose with the normal cause: closes closeReq unless
\* a cause is already set. Under the mutation CloseReqFirst = FALSE it
\* happens only once the write lock is held."
\* Literally: "RequestClose(s) is defined as: if CloseReqFirst then s's
\*   closeReq is closed and its cause, if "none", becomes "normal"; else
\*   both are unchanged."
RequestClose(s) ==
    IF CloseReqFirst
      THEN /\ closeReq' = [closeReq EXCEPT ![s] = TRUE]
           /\ cause' = [cause EXCEPT ![s] = IF @ = "none" THEN "normal"
                                            ELSE @]
      ELSE UNCHANGED <<closeReq, cause>>

\* In English: "close takes s's mu for write once no publisher holds it for
\* read, marks s closed and closes its channel. (closeReq too, here, under
\* the mutation.)"
\* Literally: "LockClose(s) is defined as: no deliverer waits on s; s
\*   becomes closed and its closeReq closed; its cause, if "none",
\*   becomes "normal"."
LockClose(s) ==
    /\ WaitersOn(s) = {}
    /\ closed' = [closed EXCEPT ![s] = TRUE]
    /\ closeReq' = [closeReq EXCEPT ![s] = TRUE]
    /\ cause' = [cause EXCEPT ![s] = IF @ = "none" THEN "normal" ELSE @]

\* In English: "Publish unsubscribes a subscriber that failed delivery:
\* removed from the map and snapshot, then closure requested."
\* Literally: "PubUnsub(d) is defined as: dpc of d is "unsub" on s; s
\*   leaves subscribed; RequestClose(s); dpc of d becomes "close"."
PubUnsub(d) ==
    LET s == dcur[d] IN
    /\ dpc[d] = "unsub"
    /\ subscribed' = subscribed \ {s}
    /\ RequestClose(s)
    /\ dpc' = [dpc EXCEPT ![d] = "close"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, closed, buf, handled, acc,
                   hpc, hFirst, uVars, stopVars>>

\* In English: "Publish's unsubscribe closes s and goes on to the next
\* subscriber."
\* Literally: "PubClose(d) is defined as: dpc of d is "close" on s;
\*   LockClose(s); dpc of d becomes "next"."
PubClose(d) ==
    LET s == dcur[d] IN
    /\ dpc[d] = "close"
    /\ LockClose(s)
    /\ dpc' = [dpc EXCEPT ![d] = "next"]
    /\ UNCHANGED <<pubVars, devt, dtodo, dcur, subscribed, buf, handled,
                   acc, hpc, hFirst, uVars, stopVars>>

-----------------------------------------------------------------------------
(* Subscriber dispatch goroutines [D5]                                     *)

\* In English: "The dispatch goroutine receives the next buffered event.
\* Once Close has begun it returns; otherwise the handler runs, and on its
\* first event may publish one event of the same type, which runs Publish
\* on this goroutine, or unsubscribe itself."
\* Literally: "Receive(s) is defined as: hpc of s is "loop" and its buffer
\*   is not empty; the buffer loses its head e; if terminal then hpc of s
\*   becomes "done"; else e is appended to handled[s] and, on the first
\*   event, a handler in HandlerPublishes starts its deliverer on event
\*   <<s, 1>> (hpc "pub") and one in HandlerUnsubs goes to "unsub"."
Receive(s) ==
    LET e == Head(buf[s])
        first == ~hFirst[s] IN
    /\ hpc[s] = "loop" /\ buf[s] # <<>>
    /\ (s \in LockSubs /\ ~terminal) => lpc \notin {"held", "pub"}
    /\ buf' = [buf EXCEPT ![s] = Tail(@)]
    /\ IF terminal
         THEN /\ hpc' = [hpc EXCEPT ![s] = "done"]
              /\ UNCHANGED <<handled, hFirst, started, dpc, devt>>
         ELSE /\ handled' = [handled EXCEPT ![s] = Append(@, e)]
              /\ hFirst' = [hFirst EXCEPT ![s] = TRUE]
              /\ IF first /\ s \in HandlerPublishes
                   THEN /\ hpc' = [hpc EXCEPT ![s] = "pub"]
                        /\ dpc' = [dpc EXCEPT ![HDel(s)] = "call"]
                        /\ devt' = [devt EXCEPT ![HDel(s)] = Evt(s, 1)]
                        /\ started' = started \cup {Evt(s, 1)}
                   ELSE /\ hpc' = [hpc EXCEPT ![s] =
                                     IF first /\ s \in HandlerUnsubs
                                       THEN "unsub" ELSE "loop"]
                        /\ UNCHANGED <<dpc, devt, started>>
    /\ UNCHANGED <<pubPc, pubNext, queue, dtodo, dcur, subscribed, closeReq,
                   cause, closed, acc, uVars, stopVars>>

\* In English: "The channel is closed and drained, so the dispatch
\* goroutine returns and closes done."
\* Literally: "HExit(s) is defined as: hpc of s is "loop", s is closed and
\*   its buffer is empty; hpc of s becomes "done"."
HExit(s) ==
    /\ hpc[s] = "loop" /\ closed[s] /\ buf[s] = <<>>
    /\ hpc' = [hpc EXCEPT ![s] = "done"]
    /\ UNCHANGED <<pubVars, delVars, subscribed, closeReq, cause, closed,
                   buf, handled, acc, hFirst, uVars, stopVars>>

\* In English: "A handler unsubscribes itself: removed from the map, then
\* closure requested."
\* Literally: "HUnsub(s) is defined as: hpc of s is "unsub"; s leaves
\*   subscribed; RequestClose(s); hpc of s becomes "ulock"."
HUnsub(s) ==
    /\ hpc[s] = "unsub"
    /\ subscribed' = subscribed \ {s}
    /\ RequestClose(s)
    /\ hpc' = [hpc EXCEPT ![s] = "ulock"]
    /\ UNCHANGED <<pubVars, delVars, closed, buf, handled, acc, hFirst,
                   uVars, stopVars>>

\* In English: "The handler's unsubscribe closes s and the handler returns
\* to the loop, which drains what is still buffered."
\* Literally: "HClose(s) is defined as: hpc of s is "ulock"; LockClose(s);
\*   hpc of s becomes "loop"."
HClose(s) ==
    /\ hpc[s] = "ulock"
    /\ LockClose(s)
    /\ hpc' = [hpc EXCEPT ![s] = "loop"]
    /\ UNCHANGED <<pubVars, delVars, subscribed, buf, handled, acc, hFirst,
                   uVars, stopVars>>

-----------------------------------------------------------------------------
(* The outside unsubscriber [D4]                                           *)

\* In English: "Unsubscribe(Target) removes it from the map and snapshot
\* and requests its closure."
\* Literally: "UStart is defined as: upc is "idle"; Target leaves
\*   subscribed; if UnsubCloses then RequestClose(Target); upc becomes
\*   "lock"."
UStart ==
    /\ upc = "idle"
    /\ subscribed' = subscribed \ {Target}
    /\ IF UnsubCloses THEN RequestClose(Target)
       ELSE UNCHANGED <<closeReq, cause>>
    /\ upc' = "lock"
    /\ UNCHANGED <<pubVars, delVars, closed, buf, handled, acc, hpc,
                   hFirst, uAcc, uHandled, stopVars>>

\* In English: "The unsubscribe returns: what the subscriber has accepted
\* and run so far is recorded."
\* Literally: "UReturn is defined as: upc becomes "done", uAcc becomes
\*   acc[Target] and uHandled the length of handled[Target]."
UReturn ==
    /\ upc' = "done"
    /\ uAcc' = Len(acc[Target])
    /\ uHandled' = Len(handled[Target])

\* In English: "Unsubscribe closes Target (skipped under the mutation),
\* then either returns or, for UnsubscribeAndWait, waits."
\* Literally: "ULock is defined as: upc is "lock"; if UnsubCloses then
\*   LockClose(Target), else closed, closeReq and cause are unchanged;
\*   then if UnsubMode is "wait" and WaitJoins, upc becomes "wait", else
\*   the unsubscribe returns."
ULock ==
    /\ upc = "lock"
    /\ IF UnsubCloses THEN LockClose(Target)
       ELSE UNCHANGED <<closed, closeReq, cause>>
    /\ IF UnsubMode = "wait" /\ WaitJoins
         THEN /\ upc' = "wait"
              /\ UNCHANGED <<uAcc, uHandled>>
         ELSE UReturn
    /\ UNCHANGED <<pubVars, delVars, subscribed, buf, handled, acc, hpc,
                   hFirst, stopVars>>

\* In English: "UnsubscribeAndWait returns once Target's dispatch goroutine
\* has closed done."
\* Literally: "UWait is defined as: upc is "wait" and hpc of Target is
\*   "done"; the unsubscribe returns."
UWait ==
    /\ upc = "wait" /\ hpc[Target] = "done"
    /\ UReturn
    /\ UNCHANGED <<pubVars, delVars, subVars, stopVars>>

-----------------------------------------------------------------------------
(* Stop and Close [D6]                                                     *)

\* In English: "Stop or Close begins: Close sets terminalClosing; the stop
\* channel is closed before stopMu is asked for (after, under the
\* mutation)."
\* Literally: "SBegin is defined as: spc is "idle"; terminal becomes TRUE
\*   for "close"; stopCh becomes SignalFirst; spc becomes "lock"."
SBegin ==
    /\ spc = "idle"
    /\ terminal' = (StopMode = "close")
    /\ stopCh' = SignalFirst
    /\ spc' = "lock"
    /\ UNCHANGED <<pubVars, delVars, subVars, uVars, stopped, sAcc>>

\* In English: "Shutdown gets stopMu for write once no Publish holds it for
\* read, and marks the bus stopped."
\* Literally: "SLock is defined as: spc is "lock" and no deliverer holds
\*   stopMu for read; stopped and stopCh become TRUE, sAcc becomes the
\*   total accepted, spc becomes "joinW"."
SLock ==
    /\ spc = "lock" /\ \A d \in Deliverers : ~HoldsStopR(d)
    /\ stopped' = TRUE
    /\ stopCh' = TRUE
    /\ sAcc' = SumOver([s \in Subs |-> Len(acc[s])], Subs)
    /\ spc' = "joinW"
    /\ UNCHANGED <<pubVars, delVars, subVars, uVars, terminal>>

\* In English: "Shutdown waits for every worker to exit (asyncWg)."
\* Literally: "SJoinWorkers is defined as: spc is "joinW" and every worker
\*   is in "exit"; spc becomes "subs"."
SJoinWorkers ==
    /\ spc = "joinW" /\ \A w \in Workers : dpc[w] = "exit"
    /\ spc' = "subs"
    /\ UNCHANGED <<pubVars, delVars, subVars, uVars, stopCh, stopped,
                   terminal, sAcc>>

\* In English: "Shutdown removes every subscriber and closes each; Close
\* discards what each has buffered."
\* Literally: "SCloseSubs is defined as: spc is "subs" and no deliverer
\*   waits on any subscriber; subscribed becomes empty, every subscriber
\*   is closed with closeReq closed and a cause, and every buffer is
\*   emptied when terminal; spc becomes "joinS"."
SCloseSubs ==
    /\ spc = "subs" /\ \A s \in Subs : WaitersOn(s) = {}
    /\ subscribed' = {}
    /\ closed' = [s \in Subs |-> TRUE]
    /\ closeReq' = [s \in Subs |-> TRUE]
    /\ cause' = [s \in Subs |-> IF cause[s] = "none" THEN "normal"
                                ELSE cause[s]]
    /\ buf' = IF terminal THEN [s \in Subs |-> <<>>] ELSE buf
    /\ spc' = "joinS"
    /\ UNCHANGED <<pubVars, delVars, handled, acc, hpc, hFirst, uVars,
                   stopCh, stopped, terminal, sAcc>>

\* In English: "Shutdown waits for every dispatch goroutine
\* (subscriberWg), then returns."
\* Literally: "SJoinSubs is defined as: spc is "joinS" and every hpc is
\*   "done"; spc becomes "done"."
SJoinSubs ==
    /\ spc = "joinS" /\ \A s \in Subs : hpc[s] = "done"
    /\ spc' = "done"
    /\ UNCHANGED <<pubVars, delVars, subVars, uVars, stopCh, stopped,
                   terminal, sAcc>>

-----------------------------------------------------------------------------

(* Lock holder [D10]                                                       *)

\* In English: "The outside goroutine takes the lock, so a handler in
\* LockSubs cannot run its next event until it is released."
\* Literally: "LTake is defined as: lpc is "idle"; it becomes "held"."
LTake ==
    /\ lpc = "idle"
    /\ lpc' = "held"
    /\ UNCHANGED <<pubVars, delVars, subVars, uVars, stopVars>>

\* In English: "Holding the lock, the holder either releases it or, as the
\* mutation, publishes one event into the stream with Publish first."
\* Literally: "LStep is defined as: lpc is "held"; if HolderPublishes
\*   then the holder's deliverer enters "call" with event <<0, 1>> and lpc
\*   becomes "pub", else lpc becomes "done"."
LStep ==
    /\ lpc = "held"
    /\ IF HolderPublishes
         THEN /\ lpc' = "pub"
              /\ dpc' = [dpc EXCEPT ![LDel] = "call"]
              /\ devt' = [devt EXCEPT ![LDel] = Evt(0, 1)]
              /\ started' = started \cup {Evt(0, 1)}
         ELSE /\ lpc' = "done"
              /\ UNCHANGED <<dpc, devt, started>>
    /\ UNCHANGED <<pubPc, pubNext, queue, dtodo, dcur>>
    /\ UNCHANGED <<subVars, uVars, stopVars>>

\* In English: "The holder's Publish has returned, so it releases the
\* lock."
\* Literally: "LRelease is defined as: lpc is "pub" and the holder's
\*   deliverer is "off"; lpc becomes "done"."
LRelease ==
    /\ lpc = "pub" /\ dpc[LDel] = "off"
    /\ lpc' = "done"
    /\ UNCHANGED <<pubVars, delVars, subVars, uVars, stopVars>>

-----------------------------------------------------------------------------

\* In English: "Everyone has finished or is legitimately parked: every
\* publisher is done, no Publish is running, the queue is empty (or
\* abandoned by a stop: a worker drops what it had not published), every
\* buffer is drained, the unsubscriber and the stopper are finished, and a
\* dispatch goroutine left is waiting on an open, empty channel."
\* Literally: "Quiescent is defined as: every pubPc is "done"; every dpc
\*   is "off" or "exit", or "poll" with stopCh open; the queue is empty
\*   or stopCh is closed; every subscriber has hpc "done", or hpc "loop" with an empty buffer
\*   and not closed; upc and spc are "done"."
Quiescent ==
    /\ \A p \in Pubs : pubPc[p] = "done"
    /\ \A d \in Deliverers :
         dpc[d] \in {"off", "exit"} \/ (dpc[d] = "poll" /\ ~stopCh)
    /\ queue = <<>> \/ stopCh
    /\ \A s \in Subs :
         hpc[s] = "done" \/ (hpc[s] = "loop" /\ buf[s] = <<>> /\ ~closed[s])
    /\ upc = "done"
    /\ spc = "done"
    /\ lpc = "done"

\* In English: "Once quiescent, the system may stay as it is; any other
\* state with no step is a deadlock."
\* Literally: "Terminated is defined as: Quiescent and nothing changes."
Terminated == Quiescent /\ UNCHANGED vars

Next ==
    \/ /\ \/ \E p \in Pubs : Begin(p) \/ EnqCall(p) \/ Enqueue(p)
          \/ \E w \in Workers :
               WorkerStop(w) \/ WorkerTake(w) \/ WorkerPublish(w)
          \/ \E d \in Deliverers :
               \/ Call(d) \/ PublishDone(d) \/ Deliver(d) \/ WaitRoom(d)
               \/ WaitReleased(d) \/ WaitTimeout(d) \/ PubUnsub(d)
               \/ PubClose(d)
          \/ \E s \in Subs : Receive(s) \/ HExit(s) \/ HUnsub(s) \/ HClose(s)
          \/ UStart \/ ULock \/ UWait
          \/ (StopMode # "none" /\ (SBegin \/ SLock \/ SJoinWorkers
                                    \/ SCloseSubs \/ SJoinSubs))
       /\ UNCHANGED lpc
    \/ LTake \/ LStep \/ LRelease
    \/ Terminated

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties                                                              *)

\* In English: "Each subscriber receives each publisher's events in order
\* and without a gap: what it has received from p is p's events 1..k for
\* some k. A stalled detach, an unsubscribe or a stop ends the prefix; it
\* never skips an event and then delivers a later one."
\* Literally: "PrefixDelivery is defined as: for every subscriber s and
\*   publisher p, and every index i of FromPub(s, p), its i-th element is
\*   Evt(p, i)."
PrefixDelivery ==
    \A s \in Subs, p \in Pubs :
        \A i \in 1..Len(FromPub(s, p)) : FromPub(s, p)[i] = Evt(p, i)

\* In English: "The handler runs exactly the events its channel accepted,
\* in that order, up to some point: it skips none and reorders none. Close
\* may cut the run short."
\* Literally: "HandledPrefix is defined as: for every subscriber s, the
\*   length of handled[s] is at most that of acc[s], and handled[s] is
\*   the first that many elements of acc[s]."
\* (SubSeq(sq, m, n) is the elements m..n of sq.)
HandledPrefix ==
    \A s \in Subs :
        /\ Len(handled[s]) <= Len(acc[s])
        /\ handled[s] = SubSeq(acc[s], 1, Len(handled[s]))

\* In English: "Once Unsubscribe has returned, Target's channel accepts no
\* further event, including from a Publish already in flight."
\* Literally: "NoAcceptAfterUnsubscribe is defined as: if UnsubMode is not
\*   "none" and upc is "done" then acc[Target] equals uAcc."
NoAcceptAfterUnsubscribe ==
    (UnsubMode # "none" /\ upc = "done") => Len(acc[Target]) = uAcc

\* In English: "Once UnsubscribeAndWait has returned, Target's handler
\* never runs again."
\* Literally: "NoHandlerAfterWait is defined as: if UnsubMode is "wait"
\*   and upc is "done" then the length of handled[Target] equals
\*   uHandled."
NoHandlerAfterWait ==
    (UnsubMode = "wait" /\ upc = "done") => Len(handled[Target]) = uHandled

\* In English: "The same for plain Unsubscribe. It does not hold: events
\* already buffered still run, so a probe config expects it to fail."
\* Literally: "NoHandlerAfterUnsubscribe is defined as: if UnsubMode is
\*   not "none" and upc is "done" then the length of handled[Target]
\*   equals uHandled."
NoHandlerAfterUnsubscribe ==
    (UnsubMode # "none" /\ upc = "done") => Len(handled[Target]) = uHandled

\* In English: "Once the bus is marked stopped, no subscriber accepts an
\* event."
\* Literally: "NothingAcceptedAfterStop is defined as: if StopMode is not
\*   "none" and spc is past "lock" then the total accepted equals sAcc."
NothingAcceptedAfterStop ==
    (StopMode # "none" /\ spc \in {"joinW", "subs", "joinS", "done"}) =>
        SumOver([s \in Subs |-> Len(acc[s])], Subs) = sAcc

\* In English: "When Stop or Close returns, every worker and dispatch
\* goroutine has exited and no Publish is past its stopped check."
\* Literally: "StopJoins is defined as: if StopMode is not "none" and spc
\*   is "done" then every worker is in "exit", every hpc is "done" and no
\*   deliverer holds stopMu for read."
StopJoins ==
    (StopMode # "none" /\ spc = "done") =>
        /\ \A w \in Workers : dpc[w] = "exit"
        /\ \A s \in Subs : hpc[s] = "done"
        /\ \A d \in Deliverers : ~HoldsStopR(d)

\* In English: "A stop discards nothing it should deliver: when Stop (not
\* Close) returns, every handler has run every event its channel
\* accepted."
\* Literally: "StopDrains is defined as: if StopMode is "stop" and spc is
\*   "done" then for every subscriber the length of handled equals acc."
StopDrains ==
    (StopMode = "stop" /\ spc = "done") =>
        \A s \in Subs : handled[s] = acc[s]

\* In English: "A subscriber that is never closed loses nothing: once
\* every run has ended, it ran every publisher's every event."
\* Literally: "NoLoss is defined as: if Quiescent then every subscriber
\*   that is not closed has handled N events from each publisher."
NoLoss ==
    Quiescent =>
        \A s \in Subs : ~closed[s] =>
            \A p \in Pubs : Len(FromPub(s, p)) = N

\* In English: "A subscriber whose owner cannot replay a missed event is
\* never detached as stalled; only its own unsubscribe or the bus's stop
\* ends its stream."
\* Literally: "RequiredNeverDetached is defined as: for every s in
\*   Required, the cause of s is not "stalled"."
RequiredNeverDetached == \A s \in Required : cause[s] # "stalled"
=============================================================================
