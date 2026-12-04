------------------------- MODULE BlockfetchPipeline -------------------------
(***************************************************************************)
(* Dingo's deep catch-up block-fetch pipeline: a second ("next") range     *)
(* request pre-queued on the active batch's own connection, its promotion  *)
(* to the active batch, the discard latch that absorbs abandoned requests, *)
(* the same-connection fork restart, request IDs bound only after the      *)
(* dispatch returns, and the two goroutines that can start a batch. The    *)
(* sibling BlockfetchClient.tla covers the near-tip shadow request and     *)
(* connection closes; this model leaves both out.                          *)
(*                                                                         *)
(* Reference:                                                              *)
(*   [P1] ouroboros-network 5f356486ab3e docs/network-spec/                *)
(*        miniprotocols.tex 2180-2208: block-fetch answers come back in    *)
(*        request order on one connection.                                 *)
(*   UNSOURCED: which local batch an answer belongs to, the discard latch  *)
(*   and when a batch may start are Dingo's own bookkeeping; no reference  *)
(*   rule was read for them. The model asks that an accepted event was     *)
(*   requested for the batch it is accepted into, that the latch only      *)
(*   absorbs abandoned requests, and that a dispatch never replaces a      *)
(*   running batch.                                                        *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                          *)
(*   [D1] ledger/chainsync.go startQueuedBlockfetchLockedWithWaitSignal:   *)
(*        waits until its connection tracks no request, then installs the  *)
(*        batch (ready channel, active connection, tracked request) and    *)
(*        sends the range with the mutex released; it does not re-check    *)
(*        whether another batch started during the wait. Deep in catch-up  *)
(*        it then pre-queues the next range on the same connection.        *)
(*   [D2] ledger/chainsync_blockfetch_pipeline.go                          *)
(*        startQueuedBlockfetchPrefetchLocked: sends with the mutex        *)
(*        released, binds the ID, and if the batch it followed is gone     *)
(*        arms the discard latch for the request, whether or not its       *)
(*        terminal event was already handled; else installs it as "next". *)
(*   [D3] ledger/chainsync.go bindBlockfetchRequestIdLocked,               *)
(*        completeBlockfetchRequestForEventLocked,                         *)
(*        releaseBlockfetchRequestLocked: a terminal event with no bound   *)
(*        entry releases the oldest unbound one; a request released ahead  *)
(*        of its terminal event is remembered by ID, latched or not.       *)
(*   [D4] ledger/chainsync.go handleEventBlockfetchBatchDone and           *)
(*        tryPromoteQueuedBlockfetchLocked: a released request's BatchDone *)
(*        is dropped; one on the latch's connection decrements it; else   *)
(*        it completes the batch and "next" is promoted (topped up on the  *)
(*        subscriber goroutine), refused (latched), or cleaned up.         *)
(*   [D5] ledger/chainsync.go blockfetchRequestRangeCleanup: releases the  *)
(*        active request by ID and "next" by ID with the latch armed.      *)
(*   [D6] ledger/chainsync.go restartQueuedBlockfetchAfterForkLocked: on   *)
(*        the active connection, latches the active and "next" requests    *)
(*        without releasing them, ends the batch and redispatches there.   *)
(*   [D7] ledger/chainsync.go startQueuedBlockfetchFromEventLocked: the    *)
(*        continuation worker clears blockfetchContinuationPending before  *)
(*        its dispatch waits; callers on the chain-sync side start a batch *)
(*        only with no batch and no continuation pending.                  *)
(*   [D8] ledger/chainsync.go blockfetchEventCurrent: a block is current   *)
(*        when the latch is not on its connection, its ID is not released  *)
(*        and its connection is the active one.                            *)
(*   [D9] ledger/chainsync.go blockfetchRequestRangeCleanup (second run    *)
(*        after the batch ended, active request already nil) and           *)
(*        releaseBlockfetchRequestLocked with a nil done: falls back to    *)
(*        completeBlockfetchRequestLocked, which removes the connection's  *)
(*        oldest entry, recording nothing: an unbound pre-queued request   *)
(*        is neither remembered by ID nor latched, and no longer holds the *)
(*        connection, so its answers are taken by the next batch on it.    *)
(*                                                                         *)
(* Not modelled: the near-tip shadow and closes (BlockfetchClient.tla),    *)
(* dispatch errors, rollback generations (a refused promotion stands for   *)
(* every refusal), and the header queue's contents. Each request answers   *)
(* one block, then BatchDone. TwoWorkers lets a second continuation       *)
(* worker take the lock while the first still waits, as Dingo can.         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Conns,            \* the peer connections
    None,             \* "no connection"
    MaxReq,           \* range requests sent in total (keeps it finite)
    MaxRestarts,      \* same-connection fork restarts allowed
    MaxAbandons,      \* batch timeouts allowed
    LatchOnlyTracked, \* TRUE with the fix: [D2] latches only a request it
                      \* still tracks; FALSE is Dingo
    RecheckAfterWait, \* TRUE with the fix: [D1] starts no batch when one
                      \* started during its wait; FALSE is Dingo
    DispatchWaits,    \* TRUE as in Dingo [D1]; FALSE is a mutation
    TwoWorkers,       \* TRUE: a second continuation worker can start while
                      \* the first waits [D7]; FALSE keeps one
    UseLatch,         \* TRUE as in Dingo; FALSE never arms the discard
                      \* latch (a probe of whether attribution needs it)
    PerConnLatch,     \* TRUE with the fix: the latch counts abandoned
                      \* requests per connection; FALSE is Dingo, whose
                      \* latch holds one connection and replaces it
    MaxResyncs,       \* teardowns with no active request allowed [D9]
    NilRelease,       \* what that teardown does with the oldest request:
                      \* "drop" removes it and records nothing (Dingo),
                      \* "record" removes it and remembers it by ID, "keep"
                      \* leaves a request whose ID is not yet bound tracked
    ResyncBound,      \* TRUE lets that teardown also act when the oldest
                      \* request's ID is bound (a gap kept open: Dingo drops
                      \* it unrecorded); FALSE limits it to an unbound one
    BoundRelease      \* what that teardown does with a bound oldest request:
                      \* "drop" removes it unrecorded (Dingo), "latched"
                      \* removes it and remembers it by ID as latched; read
                      \* only with ResyncBound

\* In English: "The continuation workers: one, or two when TwoWorkers."
\* Literally: "Workers is {"w", "w2"} if TwoWorkers, else {"w"}."
Workers == IF TwoWorkers THEN {"w", "w2"} ELSE {"w"}

\* In English: "The goroutines that dispatch: the continuation workers and
\* the chain-sync side (handlers, fork restart, timeout retry)."
\* Literally: "Procs is defined as Workers with the string "h" added."
Procs == Workers \cup {"h"}

\* Literally: "Reqs is defined as the integers from 1 to MaxReq."
Reqs == 1..MaxReq

\* In English: "The smallest number in a non-empty set."
\* Literally: "Min(S) is defined as the x in S such that x is at most
\*   every y in S."
Min(S) == CHOOSE x \in S : \A y \in S : x <= y

VARIABLES
    evq,          \* per connection, events sent and not yet handled
    bk,           \* the ledger's request bookkeeping (a record, below)
    nreq,         \* requests sent so far
    nb,           \* batches started so far
    batch,        \* the running batch (its ready channel), 0 when none
    active,       \* the active connection, or None
    activeReq,    \* the active batch's request, 0 when none
    next,         \* the pre-queued "next" request, 0 when none
    nextConn,     \* its connection, or None
    reqBatch,     \* per request, the batch it serves (0 until it does)
    pc,           \* per dispatcher: "idle", "wait", "primary", "prefetch"
    pconn,        \* per dispatcher, its connection
    preq,         \* per dispatcher, the request it is sending
    pbatch,       \* per dispatcher, the batch it is sending for
    pending,      \* blockfetchContinuationPending
    wconn,        \* the connection the pending continuation will use
    sub,          \* the event subscriber: "free" or "topup" (sending)
    sreq,         \* the top-up request being sent
    sconn,        \* its connection
    sbatch,       \* the batch it is sent for
    restarts,     \* fork restarts so far
    abandons,     \* timeouts so far
    accepted,     \* history: <<batch, request>> of every accepted event
    latchAteLive, \* history: the latch dropped the running batch's request
    overwrote,    \* history: a dispatch replaced a running batch
    wrongRelease  \* history: an event released another request's entry

\* Literally: "vars is defined as the tuple of all the variables."
vars == <<evq, bk, nreq, nb, batch, active, activeReq, next, nextConn,
          reqBatch, pc, pconn, preq, pbatch, pending, wconn, sub, sreq,
          sconn, sbatch, restarts, abandons, accepted, latchAteLive,
          overwrote, wrongRelease>>

\* In English: "The two events one request produces, in wire order."
\* Literally: "Answer(r) is the sequence: a "blk" record for r, then a
\*   "done" record for r."
Answer(r) == << [kind |-> "blk", req |-> r], [kind |-> "done", req |-> r] >>

\* In English: "The bookkeeping record: trk, the requests each connection
\* tracks (blockfetchRequestsInFlight); bnd, the requests whose ID is
\* bound; rel, the requests each connection released by ID; rlat, those
\* released with the latch armed; unb, for a request removed before its ID
\* was bound, whether its terminal event was "seen"; ln, the latch's count
\* of abandoned requests on each connection (Dingo's latch names one
\* connection, so at most one count is non-zero); rs, the teardowns with no
\* active request so far; lost, a history flag: such a teardown removed a
\* tracked request whose ID was not yet bound and recorded nothing."
\* Literally: "BkType is defined as the set of records with those fields
\*   drawn from those sets."
\* ([f : S, g : T] is the set of all records whose field f is in S and g
\* in T; [S -> T] is the set of all functions from S to T.)
BkType == [trk : [Conns -> SUBSET Reqs], bnd : SUBSET Reqs,
           rel : [Conns -> SUBSET Reqs], rlat : SUBSET Reqs,
           unb : [Reqs -> {"none", "seen", "unseen"}],
           ln : [Conns -> 0..MaxReq], rs : 0..MaxResyncs, lost : BOOLEAN]

\* In English: "Every variable holds a value of the expected kind."
\* Literally: "TypeOK is defined as: each variable is in its set."
TypeOK ==
    /\ evq \in [Conns -> Seq([kind : {"blk", "done"}, req : Reqs])]
    /\ bk \in BkType
    /\ nreq \in 0..MaxReq /\ nb \in 0..MaxReq /\ batch \in 0..MaxReq
    /\ active \in Conns \cup {None}
    /\ activeReq \in 0..MaxReq /\ next \in 0..MaxReq
    /\ nextConn \in Conns \cup {None}
    /\ reqBatch \in [Reqs -> 0..MaxReq]
    /\ pc \in [Procs -> {"idle", "wait", "primary", "prefetch"}]
    /\ pconn \in [Procs -> Conns \cup {None}]
    /\ preq \in [Procs -> 0..MaxReq] /\ pbatch \in [Procs -> 0..MaxReq]
    /\ pending \in BOOLEAN /\ wconn \in Conns \cup {None}
    /\ sub \in {"free", "topup"} /\ sreq \in 0..MaxReq
    /\ sconn \in Conns \cup {None} /\ sbatch \in 0..MaxReq
    /\ restarts \in 0..MaxRestarts /\ abandons \in 0..MaxAbandons
    /\ accepted \subseteq (1..MaxReq) \X Reqs
    /\ latchAteLive \in BOOLEAN /\ overwrote \in BOOLEAN
    /\ wrongRelease \in BOOLEAN

\* In English: "Nothing sent, nothing tracked, every goroutine idle."
\* Literally: "Init is defined as: every queue empty, the bookkeeping
\*   empty with no latch, every counter 0, no batch, no next request, every
\*   dispatcher idle, nothing pending, the subscriber free, no history."
Init ==
    /\ evq = [c \in Conns |-> << >>]
    /\ bk = [trk |-> [c \in Conns |-> {}], bnd |-> {},
             rel |-> [c \in Conns |-> {}], rlat |-> {},
             unb |-> [r \in Reqs |-> "none"], ln |-> [c \in Conns |-> 0],
             rs |-> 0, lost |-> FALSE]
    /\ nreq = 0 /\ nb = 0 /\ batch = 0
    /\ active = None /\ activeReq = 0 /\ next = 0 /\ nextConn = None
    /\ reqBatch = [r \in Reqs |-> 0]
    /\ pc = [p \in Procs |-> "idle"] /\ pconn = [p \in Procs |-> None]
    /\ preq = [p \in Procs |-> 0] /\ pbatch = [p \in Procs |-> 0]
    /\ pending = FALSE /\ wconn = None
    /\ sub = "free" /\ sreq = 0 /\ sconn = None /\ sbatch = 0
    /\ restarts = 0 /\ abandons = 0
    /\ accepted = {}
    /\ latchAteLive = FALSE /\ overwrote = FALSE /\ wrongRelease = FALSE

(***************************************************************************)
(* Bookkeeping operations. Each takes a bookkeeping record and returns the *)
(* updated one, so one step can apply several in Dingo's order.            *)
(***************************************************************************)

\* In English: "Track request r on c (beginBlockfetchRequestLocked)."
\* Literally: "Begin(s, c, r) is s with r added to s.trk[c]."
\* ([s EXCEPT !.f[x] = @ \cup {r}] is s with field f at x replaced; @ is
\* the old value.)
Begin(s, c, r) == [s EXCEPT !.trk[c] = @ \cup {r}]

\* In English: "Bind r's ID after its dispatch returned [D3]: if r is still
\* tracked, record the ID; if a teardown removed it before its terminal
\* event, remember it as released by ID; if its terminal event removed it,
\* nothing is left to do."
\* Literally: "Bind(s, c, r) is defined as: if r is in s.trk[c] then s
\*   with r added to s.bnd; else if s.unb[r] is "unseen" then s with r
\*   added to s.rel[c] and s.unb[r] reset; else s with s.unb[r] reset."
Bind(s, c, r) ==
    IF r \in s.trk[c] THEN [s EXCEPT !.bnd = @ \cup {r}]
    ELSE IF s.unb[r] = "unseen"
    THEN [s EXCEPT !.rel[c] = @ \cup {r}, !.unb[r] = "none"]
    ELSE [s EXCEPT !.unb[r] = "none"]

\* In English: "Arm the latch for one more abandoned request on c
\* (markBlockfetchRequestForDiscardLocked, ledger/chainsync_blockfetch_pipeline.go
\* at 9c3aae104; batches/internal/batch/latch.go MarkDiscard at 410c53ce3):
\* counts up on the same connection. Dingo's latch holds one connection, so
\* a mark on another connection replaces it and forgets the requests it
\* counted; with PerConnLatch each connection keeps its own count. Without
\* UseLatch it does nothing."
\* Literally: "Mark(s, c) is defined as: if UseLatch is FALSE then s; if
\*   PerConnLatch or s.ln[c] is positive then s with ln[c] one larger; else
\*   s with ln[c] set to 1 and every other count set to 0."
Mark(s, c) ==
    IF ~UseLatch THEN s
    ELSE IF PerConnLatch \/ s.ln[c] > 0 THEN [s EXCEPT !.ln[c] = @ + 1]
    ELSE [s EXCEPT !.ln = [x \in Conns |-> IF x = c THEN 1 ELSE 0]]

\* In English: "The latch absorbed one request on c: count down, to zero
\* at the least."
\* Literally: "Unmark(s, c) is defined as: s with ln[c] one smaller, or 0
\* when it was at most 1."
Unmark(s, c) ==
    [s EXCEPT !.ln[c] = IF @ <= 1 THEN 0 ELSE @ - 1]

\* In English: "Release request r on c ahead of its terminal event
\* (releaseBlockfetchRequestLocked) [D3]: nothing if c no longer tracks it;
\* else stop tracking it and remember it by ID (latched or not) if bound,
\* or as an unbound release whose terminal event is unseen."
\* Literally: "Release(s, c, r, l) is defined as: if c is None, r is 0 or
\*   r is not in s.trk[c] then s; else if r is in s.bnd then s with r
\*   removed from trk[c], added to rel[c], and in rlat exactly when l;
\*   else s with r removed from trk[c] and unb[r] set to "unseen"."
Release(s, c, r, l) ==
    IF c = None \/ r = 0 \/ r \notin s.trk[c] THEN s
    ELSE IF r \in s.bnd
    THEN [s EXCEPT !.trk[c] = @ \ {r}, !.rel[c] = @ \cup {r},
                   !.rlat = IF l THEN @ \cup {r} ELSE @ \ {r}]
    ELSE [s EXCEPT !.trk[c] = @ \ {r}, !.unb[r] = "unseen"]

\* In English: "Handle request r's terminal event on c
\* (completeBlockfetchRequestForEventLocked) [D3]. Returns the new record,
\* whether r was released by ID (stale), whether that release was latched,
\* and whether the entry removed was some other request's."
\* Literally: "Complete(s, c, r) is defined as: if r is in s.rel[c] then
\*   <<s without r in rel[c] and rlat, TRUE, r in s.rlat, FALSE>>; else if
\*   r is tracked on c and bound then <<s without r in trk[c], FALSE,
\*   FALSE, FALSE>>; else, with un the unbound requests tracked on c: if un
\*   is empty then <<s, FALSE, FALSE, FALSE>>, else with u its smallest
\*   member, <<s without u in trk[c] and unb[u] "seen", FALSE, FALSE,
\*   u differs from r>>."
Complete(s, c, r) ==
    IF r \in s.rel[c]
    THEN << [s EXCEPT !.rel[c] = @ \ {r}, !.rlat = @ \ {r}],
            TRUE, r \in s.rlat, FALSE >>
    ELSE IF r \in s.trk[c] /\ r \in s.bnd
    THEN << [s EXCEPT !.trk[c] = @ \ {r}], FALSE, FALSE, FALSE >>
    ELSE LET un == {u \in s.trk[c] : u \notin s.bnd} IN
         IF un = {} THEN << s, FALSE, FALSE, FALSE >>
         ELSE LET u == Min(un) IN
              << [s EXCEPT !.trk[c] = @ \ {u}, !.unb[u] = "seen"],
                 FALSE, FALSE, u # r >>

\* In English: "Batch cleanup [D5]: release the active request by ID, and
\* "next" by ID with the latch armed for it."
\* Literally: "Cleanup(s) is defined as: s1 is s with the active request
\*   released unlatched; if next is not 0, s1 with next released latched
\*   and the latch marked on nextConn, else s1."
Cleanup(s) ==
    LET s1 == Release(s, active, activeReq, FALSE) IN
    IF next # 0 THEN Mark(Release(s1, nextConn, next, TRUE), nextConn)
    ELSE s1

\* In English: "A teardown with no active request acts on the connection's
\* oldest tracked request [D9] (releaseBlockfetchRequestLocked with a nil
\* done). A request whose ID is bound is removed without a record, as in
\* "drop" mode and, with BoundRelease "latched", is remembered by ID as
\* latched (every such request is an abandoned one the latch counts, so its
\* BatchDone drains the count). One whose ID is not
\* yet bound is the prefetch whose dispatch is still out: "drop" removes it
\* and records nothing, "record" removes it and remembers it as released,
\* "keep" leaves it tracked for its dispatch to bind and latch."
\* Literally: "ReleaseOldest(s, c) is defined as: with u the smallest
\*   request c tracks, s with the teardown counted and, if u is bound or
\*   NilRelease is "drop", u removed from trk[c] and bnd (lost set when u
\*   was unbound); if NilRelease is "record", u released unlatched; if
\*   "keep", nothing else."
ReleaseOldest(s, c) ==
    LET u == Min(s.trk[c])
        t == [s EXCEPT !.rs = @ + 1]
    IN
    IF u \in s.bnd
    THEN IF BoundRelease = "latched" THEN Release(t, c, u, TRUE)
         ELSE [t EXCEPT !.trk[c] = @ \ {u}, !.bnd = @ \ {u}]
    ELSE IF NilRelease = "drop"
         THEN [t EXCEPT !.trk[c] = @ \ {u}, !.lost = TRUE]
         ELSE IF NilRelease = "record"
              THEN [Release(t, c, u, FALSE) EXCEPT !.rs = @]
              ELSE t

(***************************************************************************)
(* Dispatch                                                                *)
(***************************************************************************)

\* In English: "A chain-sync handler (await-reply flush, chain switch,
\* rollback replay, timeout retry) starts a batch on c: only with no batch
\* and no continuation pending [D7]."
\* Literally: "HandlerStart(c) is defined as: "h" is idle, no batch runs
\*   and none is pending; "h" waits on c."
HandlerStart(c) ==
    /\ pc["h"] = "idle" /\ batch = 0 /\ ~pending
    /\ pc' = [pc EXCEPT !["h"] = "wait"]
    /\ pconn' = [pconn EXCEPT !["h"] = c]
    /\ UNCHANGED <<evq, bk, nreq, nb, batch, active, activeReq, next,
                   nextConn, reqBatch, preq, pbatch, pending, wconn, sub,
                   sreq, sconn, sbatch, restarts, abandons, accepted,
                   latchAteLive, overwrote, wrongRelease>>

\* In English: "Continuation worker p takes the lock, clears the pending
\* flag and starts its dispatch, which first waits [D7]. Each scheduled
\* continuation is its own goroutine, so with TwoWorkers a second one can
\* run while the first still waits."
\* Literally: "WorkerStart(p) is defined as: a continuation is pending and
\*   worker p is idle; pending becomes FALSE and p waits on wconn."
WorkerStart(p) ==
    /\ pending /\ p \in Workers /\ pc[p] = "idle"
    /\ pending' = FALSE
    /\ pc' = [pc EXCEPT ![p] = "wait"]
    /\ pconn' = [pconn EXCEPT ![p] = wconn]
    /\ UNCHANGED <<evq, bk, nreq, nb, batch, active, activeReq, next,
                   nextConn, reqBatch, preq, pbatch, wconn, sub, sreq,
                   sconn, sbatch, restarts, abandons, accepted,
                   latchAteLive, overwrote, wrongRelease>>

\* In English: "The fork-extending header arrives on c (the chain-sync
\* side) [D6]. A batch on c is torn down: the latch is armed for its
\* request and for "next", neither is released, and the redispatch on c
\* waits for both to drain. With no batch it redispatches on c directly.
\* A batch on another connection is left alone (not a step here)."
\* Literally: "ForkRestart(c) is defined as: "h" is idle, restarts remain,
\*   and either no batch runs or c is active; if a batch runs, the latch is
\*   marked on c and, if next is not 0, on nextConn; the batch ends with no
\*   active connection or next; restarts goes up; "h" waits on c."
ForkRestart(c) ==
    /\ pc["h"] = "idle" /\ restarts < MaxRestarts
    /\ batch = 0 \/ active = c
    /\ IF batch # 0
       THEN LET s1 == Mark(bk, c)
            IN /\ bk' = IF next # 0 THEN Mark(s1, nextConn) ELSE s1
               /\ batch' = 0 /\ active' = None /\ activeReq' = 0
               /\ next' = 0 /\ nextConn' = None
       ELSE UNCHANGED <<bk, batch, active, activeReq, next, nextConn>>
    /\ restarts' = restarts + 1
    /\ pc' = [pc EXCEPT !["h"] = "wait"]
    /\ pconn' = [pconn EXCEPT !["h"] = c]
    /\ UNCHANGED <<evq, nreq, nb, reqBatch, preq, pbatch, pending, wconn,
                   sub, sreq, sconn, sbatch, abandons, accepted,
                   latchAteLive, overwrote, wrongRelease>>

\* In English: "Dispatcher p's wait for its connection is over [D1]: it
\* installs a new batch on c, tracks and sends its request, and releases
\* the mutex. Dingo does not look again at whether a batch started in the
\* meantime; the fix gives up instead. With no request numbers left it
\* gives up (a model bound)."
\* Literally: "Dispatch(p) is defined as: p waits on c and, if
\*   DispatchWaits, c tracks nothing; then if RecheckAfterWait and a batch
\*   runs, or nreq is MaxReq, p goes idle; else batch b and request r
\*   start: overwrote records whether a batch was running, c becomes
\*   active with request r tracked and sent, and p sends it."
Dispatch(p) ==
    LET c == pconn[p]
        r == nreq + 1
        b == nb + 1
    IN
    /\ pc[p] = "wait"
    /\ DispatchWaits => bk.trk[c] = {}
    /\ IF (RecheckAfterWait /\ batch # 0) \/ nreq = MaxReq
       THEN /\ pc' = [pc EXCEPT ![p] = "idle"]
            /\ UNCHANGED <<evq, bk, nreq, nb, batch, active, activeReq,
                           reqBatch, preq, pbatch, overwrote>>
       ELSE /\ overwrote' = (overwrote \/ batch # 0)
            /\ nreq' = r /\ nb' = b /\ batch' = b
            /\ active' = c /\ activeReq' = r
            /\ reqBatch' = [reqBatch EXCEPT ![r] = b]
            /\ bk' = Begin(bk, c, r)
            /\ evq' = [evq EXCEPT ![c] = @ \o Answer(r)]
            /\ pc' = [pc EXCEPT ![p] = "primary"]
            /\ preq' = [preq EXCEPT ![p] = r]
            /\ pbatch' = [pbatch EXCEPT ![p] = b]
    /\ UNCHANGED <<next, nextConn, pconn, pending, wconn, sub, sreq, sconn,
                   sbatch, restarts, abandons, accepted, latchAteLive,
                   wrongRelease>>

\* In English: "p's primary request returned its ID [D1, D3]. If its batch
\* is gone, p is done. Otherwise, with no "next" yet, p tracks and sends
\* the next range on the same connection, releasing the mutex again."
\* Literally: "BindPrimary(p) is defined as: p is sending its primary
\*   request; its ID is bound; if the batch changed, or next is set, or no
\*   request numbers remain, p goes idle; else request r2 is tracked and
\*   sent on c and p is sending it as a prefetch."
BindPrimary(p) ==
    LET c == pconn[p]
        s1 == Bind(bk, c, preq[p])
        r2 == nreq + 1
    IN
    /\ pc[p] = "primary"
    /\ IF batch # pbatch[p] \/ next # 0 \/ nreq = MaxReq
       THEN /\ bk' = s1
            /\ pc' = [pc EXCEPT ![p] = "idle"]
            /\ UNCHANGED <<evq, nreq, preq>>
       ELSE /\ bk' = Begin(s1, c, r2)
            /\ nreq' = r2
            /\ evq' = [evq EXCEPT ![c] = @ \o Answer(r2)]
            /\ pc' = [pc EXCEPT ![p] = "prefetch"]
            /\ preq' = [preq EXCEPT ![p] = r2]
    /\ UNCHANGED <<nb, batch, active, activeReq, next, nextConn, reqBatch,
                   pconn, pbatch, pending, wconn, sub, sreq, sconn, sbatch,
                   restarts, abandons, accepted, latchAteLive, overwrote,
                   wrongRelease>>

\* In English: "A prefetch request sent by `who` on c for batch pb
\* returned its ID [D2]: bind it; if the batch is gone, arm the latch for
\* it (Dingo always; the fix only while c still tracks it); otherwise
\* install it as "next"."
\* Literally: "LandPrefetch(c, r, pb) is defined as: s1 is bk with r bound;
\*   if batch is not pb then next is unchanged and bk becomes s1 with the
\*   latch marked on c when LatchOnlyTracked is FALSE or r is in
\*   s1.trk[c], else s1; otherwise bk becomes s1 and r is next on c."
LandPrefetch(c, r, pb) ==
    LET s1 == Bind(bk, c, r) IN
    IF batch # pb
    THEN /\ bk' = IF ~LatchOnlyTracked \/ r \in s1.trk[c]
                  THEN Mark(s1, c) ELSE s1
         /\ UNCHANGED <<next, nextConn>>
    ELSE /\ bk' = s1
         /\ next' = r /\ nextConn' = c

\* In English: "Dispatcher p's prefetch request returned its ID."
\* Literally: "BindPrefetch(p) is defined as: p is sending a prefetch; it
\*   lands; p goes idle."
BindPrefetch(p) ==
    /\ pc[p] = "prefetch"
    /\ LandPrefetch(pconn[p], preq[p], pbatch[p])
    /\ pc' = [pc EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<evq, nreq, nb, batch, active, activeReq, reqBatch, pconn,
                   preq, pbatch, pending, wconn, sub, sreq, sconn, sbatch,
                   restarts, abandons, accepted, latchAteLive, overwrote,
                   wrongRelease>>

\* In English: "The subscriber's top-up after a promotion returned its
\* ID; the subscriber goes back to handling events."
\* Literally: "BindTopup is defined as: the subscriber is sending a
\*   top-up; it lands; the subscriber is free."
BindTopup ==
    /\ sub = "topup"
    /\ LandPrefetch(sconn, sreq, sbatch)
    /\ sub' = "free"
    /\ UNCHANGED <<evq, nreq, nb, batch, active, activeReq, reqBatch, pc,
                   pconn, preq, pbatch, pending, wconn, sreq, sconn, sbatch,
                   restarts, abandons, accepted, latchAteLive, overwrote,
                   wrongRelease>>

(***************************************************************************)
(* Events (the subscriber; blocked while it sends a top-up)               *)
(***************************************************************************)

\* In English: "The subscriber handles a block from c [D8]: accepted into
\* the batch when the latch is not on c, its request was not released by
\* ID, and c is active. A block of the running batch's own request that
\* the latch drops is recorded."
\* Literally: "HandleBlock(c) is defined as: the subscriber is free, c's
\*   head event e is a block; it is removed; if a batch runs, the latch is
\*   not on c, e.req is not in rel[c] and c is active, <<batch, e.req>> is
\*   accepted; latchAteLive records a latch on c dropping the active
\*   request's block."
HandleBlock(c) ==
    /\ sub = "free"
    /\ evq[c] # << >> /\ Head(evq[c]).kind = "blk"
    /\ LET r == Head(evq[c]).req
           latchHere == bk.ln[c] > 0
           current == batch # 0 /\ ~latchHere /\ r \notin bk.rel[c]
                      /\ c = active
       IN
       /\ evq' = [evq EXCEPT ![c] = Tail(@)]
       /\ accepted' = IF current THEN accepted \cup {<<batch, r>>}
                      ELSE accepted
       /\ latchAteLive' = (latchAteLive \/
             (latchHere /\ batch # 0 /\ c = active /\ r = activeReq))
    /\ UNCHANGED <<bk, nreq, nb, batch, active, activeReq, next, nextConn,
                   reqBatch, pc, pconn, preq, pbatch, pending, wconn, sub,
                   sreq, sconn, sbatch, restarts, abandons, overwrote,
                   wrongRelease>>

\* In English: "The batch ends by cleanup [D5] and a continuation is
\* scheduled on some connection (selection decides which), unless one is
\* already pending. s is the bookkeeping to start from."
\* Literally: "EndAndContinue(s) is defined as: bk becomes Cleanup(s);
\*   no batch, active request or next; pending becomes TRUE and, if it was
\*   not already, wconn becomes some connection."
EndAndContinue(s) ==
    /\ bk' = Cleanup(s)
    /\ batch' = 0 /\ activeReq' = 0 /\ next' = 0 /\ nextConn' = None
    /\ pending' = TRUE
    /\ IF pending THEN wconn' = wconn ELSE wconn' \in Conns

\* In English: "The subscriber handles a BatchDone from c [D3, D4]. A
\* request released unlatched is dropped; one released latched, or any on
\* the latch's connection, counts the latch down; one from a non-active
\* connection or with no batch is dropped. Otherwise it completes the
\* batch, which then promotes "next" (when the batch applied a block),
\* refuses it, or cleans up."
\* Literally: "HandleDone(c) is defined as: the subscriber is free and c's
\*   head event is a BatchDone for r; it is removed; Complete gives s1,
\*   stale and latched; wrongRelease records a mismatched release; then
\*   the branches above, in that order."
HandleDone(c) ==
    /\ sub = "free"
    /\ evq[c] # << >> /\ Head(evq[c]).kind = "done"
    /\ LET r == Head(evq[c]).req
           res == Complete(bk, c, r)
           s1 == res[1]
           stale == res[2]
           latched == res[3]
           latchHere == bk.ln[c] > 0
           rest == [evq EXCEPT ![c] = Tail(@)]
       IN
       /\ wrongRelease' = (wrongRelease \/ res[4])
       /\ IF stale /\ ~latched
          THEN /\ bk' = s1 /\ evq' = rest
               /\ UNCHANGED <<nreq, nb, batch, active, activeReq, next,
                              nextConn, reqBatch, pending, wconn, sub, sreq,
                              sconn, sbatch, accepted, latchAteLive>>
          ELSE IF stale \/ latchHere
          THEN /\ bk' = IF latchHere THEN Unmark(s1, c) ELSE s1
               /\ evq' = rest
               /\ latchAteLive' = (latchAteLive \/
                     (~stale /\ latchHere /\ batch # 0 /\ c = active
                      /\ r = activeReq))
               /\ UNCHANGED <<nreq, nb, batch, active, activeReq, next,
                              nextConn, reqBatch, pending, wconn, sub, sreq,
                              sconn, sbatch, accepted>>
          ELSE IF batch = 0 \/ c # active
          THEN /\ bk' = s1 /\ evq' = rest
               /\ UNCHANGED <<nreq, nb, batch, active, activeReq, next,
                              nextConn, reqBatch, pending, wconn, sub, sreq,
                              sconn, sbatch, accepted, latchAteLive>>
          ELSE /\ accepted' = accepted \cup {<<batch, r>>}
               /\ UNCHANGED latchAteLive
               /\ \/ \* promote "next" and, maybe, top it up
                     /\ next # 0
                     /\ LET b == nb + 1
                            r3 == nreq + 1
                        IN
                        /\ nb' = b /\ batch' = b
                        /\ active' = nextConn /\ activeReq' = next
                        /\ reqBatch' = [reqBatch EXCEPT ![next] = b]
                        /\ next' = 0 /\ nextConn' = None
                        /\ \/ /\ nreq < MaxReq
                              /\ bk' = Begin(s1, nextConn, r3)
                              /\ evq' = [rest EXCEPT ![nextConn] =
                                            @ \o Answer(r3)]
                              /\ nreq' = r3
                              /\ sub' = "topup" /\ sreq' = r3
                              /\ sconn' = nextConn /\ sbatch' = b
                           \/ /\ bk' = s1 /\ evq' = rest
                              /\ UNCHANGED <<nreq, sub, sreq, sconn,
                                             sbatch>>
                        /\ UNCHANGED <<pending, wconn>>
                  \/ \* refuse "next": latch it, then clean up
                     /\ next # 0
                     /\ LET s2 == Mark(s1, nextConn) IN
                        /\ bk' = Release(s2, active, activeReq, FALSE)
                        /\ evq' = rest
                        /\ batch' = 0 /\ activeReq' = 0
                        /\ next' = 0 /\ nextConn' = None
                        /\ pending' = TRUE
                        /\ IF pending THEN wconn' = wconn
                           ELSE wconn' \in Conns
                     /\ UNCHANGED <<nreq, nb, active, reqBatch, sub, sreq,
                                    sconn, sbatch>>
                  \/ \* no promotion: clean up and continue
                     /\ EndAndContinue(s1) /\ evq' = rest
                     /\ UNCHANGED <<nreq, nb, active, reqBatch, sub, sreq,
                                    sconn, sbatch>>
    /\ UNCHANGED <<pc, pconn, preq, pbatch, restarts, abandons, overwrote>>

\* In English: "The batch times out and is cleaned up [D5]; the timeout's
\* own retry is a later HandlerStart. Dingo does not clean up while the
\* primary request has not returned its ID."
\* Literally: "Abandon is defined as: a batch runs, timeouts remain, no
\*   dispatcher is still sending that batch's primary request; bk becomes
\*   Cleanup(bk); no batch, active request or next."
Abandon ==
    /\ batch # 0 /\ abandons < MaxAbandons
    /\ ~\E p \in Procs : pc[p] = "primary" /\ pbatch[p] = batch
    /\ bk' = Cleanup(bk)
    /\ batch' = 0 /\ activeReq' = 0 /\ next' = 0 /\ nextConn' = None
    /\ abandons' = abandons + 1
    /\ UNCHANGED <<evq, nreq, nb, active, reqBatch, pc, pconn, preq, pbatch,
                   pending, wconn, sub, sreq, sconn, sbatch, restarts,
                   accepted, latchAteLive, overwrote, wrongRelease>>

\* In English: "A second teardown after the batch ended, while its connection
\* still tracks a request (a resync during the continuation-pending window,
\* or a range-unavailable drop) [D9]: no batch runs, so the active request is
\* nil and the connection's oldest tracked request is released through the
\* fallback; the active connection is then cleared."
\* Literally: "Resync is defined as: no batch runs, the active connection c is
\*   set, resyncs remain, c tracks a request whose ID is unbound (or
\*   ResyncBound); bk becomes
\*   ReleaseOldest(bk, c); the active connection becomes None."
Resync ==
    /\ batch = 0 /\ active # None /\ bk.rs < MaxResyncs
    /\ bk.trk[active] # {}
    /\ ResyncBound \/ Min(bk.trk[active]) \notin bk.bnd
    /\ bk' = ReleaseOldest(bk, active)
    /\ active' = None
    /\ UNCHANGED <<evq, nreq, nb, batch, activeReq, next, nextConn, reqBatch,
                   pc, pconn, preq, pbatch, pending, wconn, sub, sreq, sconn,
                   sbatch, restarts, abandons, accepted, latchAteLive,
                   overwrote, wrongRelease>>

\* In English: "Any one step."
\* Literally: "Next is defined as: some step above happens."
Next ==
    \/ \E c \in Conns : HandlerStart(c) \/ ForkRestart(c)
    \/ \E p \in Workers : WorkerStart(p)
    \/ \E p \in Procs : Dispatch(p) \/ BindPrimary(p) \/ BindPrefetch(p)
    \/ BindTopup
    \/ \E c \in Conns : HandleBlock(c) \/ HandleDone(c)
    \/ Abandon
    \/ Resync

\* In English: "Each goroutine keeps running: the subscriber handles
\* events, every dispatch and bind finishes, the worker starts, and some
\* handler starts a batch while it can."
\* Literally: "Fairness is defined as: weak fairness of each of those
\*   steps."
Fairness ==
    /\ \A c \in Conns : WF_vars(HandleBlock(c)) /\ WF_vars(HandleDone(c))
    /\ \A p \in Procs : WF_vars(Dispatch(p)) /\ WF_vars(BindPrimary(p))
                        /\ WF_vars(BindPrefetch(p))
    /\ WF_vars(BindTopup) /\ WF_vars(\E p \in Workers : WorkerStart(p))
    /\ WF_vars(\E c \in Conns : HandlerStart(c))

\* Literally: "Spec is Init, then always Next or a stutter, under
\*   Fairness."
Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* In English: "Every accepted block or BatchDone came from a request that
\* serves the batch it was accepted into; a prefetched request serves a
\* batch only once promoted."
\* Literally: "EventsAttributed is defined as: for every <<b, r>> in
\*   accepted, reqBatch[r] equals b."
EventsAttributed == \A e \in accepted : reqBatch[e[2]] = e[1]

\* In English: "The discard latch never drops the running batch's own
\* request: it only absorbs abandoned ones."
\* Literally: "LatchOnlyAbandoned is defined as: latchAteLive is FALSE."
LatchOnlyAbandoned == ~latchAteLive

\* In English: "A dispatch never starts a batch while another runs."
\* Literally: "NoBatchOverwrite is defined as: overwrote is FALSE."
NoBatchOverwrite == ~overwrote

\* In English: "A request is in flight when the dispatcher or the
\* subscriber that sent it has not yet bound its ID."
\* Literally: "InFlight(r) is defined as: some dispatcher is sending r as
\*   its primary or prefetch request, or the subscriber is sending r as a
\*   top-up."
InFlight(r) ==
    \/ \E p \in Procs : pc[p] \in {"primary", "prefetch"} /\ preq[p] = r
    \/ sub = "topup" /\ sreq = r

\* In English: "The requests c tracks that belong to no batch: neither the
\* active request, nor "next", nor one still being sent. Each is still
\* outstanding with its peer, so its late answer must be recognised."
\* Literally: "Abandoned(c) is defined as: the requests in bk.trk[c] that
\*   are not activeReq, not next and not in flight."
Abandoned(c) ==
    {r \in bk.trk[c] : r # activeReq /\ r # next /\ ~InFlight(r)}

\* In English: "Every abandoned request still outstanding is counted by the
\* discard latch of its connection: no mark on one connection forgets an
\* abandoned request on another (OneLiveRequest of the coordinator, which
\* asks that every outstanding request has an owner)."
\* Literally: "AbandonedLatched is defined as: for every connection c, the
\*   number of abandoned requests c tracks is at most bk.ln[c]."
AbandonedLatched ==
    \A c \in Conns : Cardinality(Abandoned(c)) <= bk.ln[c]

\* In English: "A terminal event releases its own request's entry."
\* Literally: "ReleasesAttributed is defined as: wrongRelease is FALSE."
ReleasesAttributed == ~wrongRelease

\* In English: "A teardown with no active request never drops a tracked
\* request whose ID is not yet bound without a record: the prefetch's
\* answers stay recognisable, or the request keeps holding its connection."
\* Literally: "UnboundNotDropped is defined as: bk.lost is FALSE."
UnboundNotDropped == ~bk.lost

\* In English: "At most one continuation worker is past WorkerStart. A
\* reachability probe: with TwoWorkers it fails, showing a second worker
\* does run while the first is still dispatching."
\* Literally: "OneWorkerBusy is defined as: the set of workers whose pc is
\*   not "idle" has at most one member."
OneWorkerBusy == Cardinality({p \in Workers : pc[p] # "idle"}) <= 1

\* In English: "Every tracked request is eventually released."
\* Literally: "RequestsDrain is defined as: for every c and r, r in
\*   bk.trk[c] leads to r not in bk.trk[c]."
RequestsDrain ==
    \A c \in Conns, r \in Reqs : (r \in bk.trk[c]) ~> (r \notin bk.trk[c])

\* In English: "Every batch that starts eventually ends."
\* Literally: "BatchEnds is defined as: for every b in 1..MaxReq, batch = b
\*   leads to batch # b."
BatchEnds == \A b \in 1..MaxReq : (batch = b) ~> (batch # b)

\* In English: "No dispatcher waits for ever."
\* Literally: "WaitEnds is defined as: for every p, pc[p] = "wait" leads
\*   to pc[p] # "wait"."
WaitEnds == \A p \in Procs : (pc[p] = "wait") ~> (pc[p] # "wait")
=============================================================================
