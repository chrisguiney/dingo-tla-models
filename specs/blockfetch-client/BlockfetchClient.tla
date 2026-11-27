-------------------------- MODULE BlockfetchClient --------------------------
(***************************************************************************)
(* How Dingo's ledger attributes block-fetch events to the batch it is     *)
(* fetching: which request's blocks and terminal BatchDone it accepts, as  *)
(* batches start, finish, race a shadow peer, time out, and as            *)
(* connections close.                                                      *)
(*                                                                         *)
(* Reference:                                                              *)
(*   [P1] ouroboros-network 5f356486ab3e docs/network-spec/                *)
(*        miniprotocols.tex 2180-2208: block-fetch answers come back in    *)
(*        request order on one connection. gOuroboros keeps this order for *)
(*        pipelined requests (modelled upstream, gouroboros-tla-models     *)
(*        specs/blockfetch BlockFetchQueue).                               *)
(*   UNSOURCED: which local batch a reply belongs to is Dingo's own        *)
(*   bookkeeping; no reference rule was read for it. The model asks that   *)
(*   a block or BatchDone the ledger accepts was requested for the batch   *)
(*   it is accepted into.                                                  *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                          *)
(*   [D1] ledger/chainsync.go startQueuedBlockfetchLockedWithWaitSignal:   *)
(*        the primary dispatch first waits for every request still         *)
(*        tracked on its connection (waitForBlockfetchRequestLocked-       *)
(*        WithSignal), then sends; near tip (at most 4 queued headers) it  *)
(*        sends the same range to one shadow peer from PeersWithBlockFunc, *)
(*        with no such wait.                                               *)
(*   [D2] ledger/chainsync.go blockfetchEventCurrent: a block is current   *)
(*        when its request ID is not released and its connection is the   *)
(*        active or the shadow one.                                        *)
(*   [D3] ledger/chainsync.go handleEventBlockfetchBatchDone and           *)
(*        completeBlockfetchRequestForEventLocked: a released request's    *)
(*        BatchDone is dropped; any other releases its tracked entry and,  *)
(*        from the active or shadow connection, completes the batch. A     *)
(*        shadow that finishes first becomes the active connection; "the  *)
(*        losing primary's request stays reserved until its own terminal   *)
(*        event or connection close releases it".                          *)
(*   [D4] ledger/chainsync.go blockfetchRequestRangeCleanup and            *)
(*        releaseBlockfetchRequestLocked: ending a batch (completion,      *)
(*        timeout, rollback, close) releases the active and shadow         *)
(*        requests by ID so their late events are recognised as stale.     *)
(*   [D5] ledger/chainsync.go handleConnectionClosedEvent and              *)
(*        releaseAllBlockfetchRequestsLocked: a close forgets every        *)
(*        request on the connection, clears it as shadow, and ends the     *)
(*        batch if it was the active one.                                  *)
(*   [D6] ouroboros/blockfetch.go blockfetchClientRangeDone: gOuroboros    *)
(*        reports every request's terminal outcome exactly once, a close   *)
(*        included; ouroboros/blockfetch_forward.go keeps one connection's *)
(*        events in order on their way to the ledger.                      *)
(*                                                                         *)
(*   [D7] ledger/chainsync.go restartQueuedBlockfetchAfterForkLocked: on   *)
(*        the active connection it ends the batch without                  *)
(*        blockfetchRequestRangeCleanup, and the redispatch resets the     *)
(*        shadow fields, so neither request is released.                   *)
(*                                                                         *)
(* Not modelled here (see BlockfetchPipeline.tla): the pipelined "next"    *)
(* request, the discard latch, an ID bound after its first event. Nor the  *)
(* header queue itself (which blocks apply). A batch is one range; each    *)
(* request answers with one block, then BatchDone.                         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Conns,           \* the peer connections
    None,            \* "no connection"
    MaxReq,          \* range requests sent in total (keeps it finite)
    MaxCloses,       \* connections that may close
    ShadowSkipsBusy, \* TRUE with the fix: no shadow on a connection that
                     \* still has a tracked request; FALSE is Dingo [D1]
    PrimaryWaits,    \* TRUE as in Dingo [D1]; FALSE is a mutation
    ReleaseByID,     \* TRUE as in Dingo [D4]; FALSE is a mutation that
                     \* drops a released request without remembering it
    MaxRestarts      \* same-connection fork restarts allowed [D7]

\* In English: "Request numbers that can exist."
\* Literally: "Reqs is defined as the integers from 1 to MaxReq."
Reqs == 1..MaxReq

VARIABLES
    evq,       \* per connection, events sent and not yet handled, in order
    live,      \* per connection, FALSE once the transport closed
    closeSeen, \* per connection, TRUE once the ledger handled the close
    closes,    \* connections closed so far
    nreq,      \* requests sent so far; the next one is nreq + 1
    nb,        \* batches started so far
    batch,     \* the batch being fetched, 0 when none
    reqBatch,  \* per request, the batch it was sent for
    active,    \* the active (primary) connection of the batch, or None
    shadow,    \* the shadow connection of the batch, or None
    activeReq, \* the active connection's request for the batch
    shadowReq, \* the shadow connection's request for the batch
    inflight,  \* per connection, requests the ledger still tracks
    released,  \* per connection, requests released by ID ahead of BatchDone
    accepted,  \* history: <<batch, request>> of every accepted event
    lateAccept, \* history: TRUE once an event was accepted after its close
    restarts   \* same-connection fork restarts so far

\* Literally: "vars is defined as the tuple of all seventeen variables."
vars == <<evq, live, closeSeen, closes, nreq, nb, batch, reqBatch, active,
          shadow, activeReq, shadowReq, inflight, released, accepted,
          lateAccept, restarts>>

\* In English: "The two events one request produces, in wire order."
\* Literally: "Answer(r) is defined as the sequence of two records: kind
\*   "blk" with request r, then kind "done" with request r."
Answer(r) == << [kind |-> "blk", req |-> r], [kind |-> "done", req |-> r] >>

\* In English: "Every variable holds a value of the expected kind."
\* Literally: "TypeOK is defined as: each variable is in its set."
TypeOK ==
    /\ evq \in [Conns -> Seq([kind : {"blk", "done"}, req : Reqs])]
    /\ live \in [Conns -> BOOLEAN]
    /\ closeSeen \in [Conns -> BOOLEAN]
    /\ closes \in 0..MaxCloses
    /\ nreq \in 0..MaxReq
    /\ nb \in 0..MaxReq
    /\ batch \in 0..MaxReq
    /\ reqBatch \in [Reqs -> 0..MaxReq]
    /\ active \in Conns \cup {None}
    /\ shadow \in Conns \cup {None}
    /\ activeReq \in 0..MaxReq
    /\ shadowReq \in 0..MaxReq
    /\ inflight \in [Conns -> SUBSET Reqs]
    /\ released \in [Conns -> SUBSET Reqs]
    /\ accepted \subseteq (1..MaxReq) \X Reqs
    /\ lateAccept \in BOOLEAN
    /\ restarts \in 0..MaxRestarts

\* In English: "No connection has closed or sent anything, and no batch
\* runs."
\* Literally: "Init is defined as: every queue empty, every connection
\*   live and its close unseen, every counter 0, no active or shadow
\*   connection, nothing tracked or released, nothing accepted."
Init ==
    /\ evq = [c \in Conns |-> << >>]
    /\ live = [c \in Conns |-> TRUE]
    /\ closeSeen = [c \in Conns |-> FALSE]
    /\ closes = 0
    /\ nreq = 0
    /\ nb = 0
    /\ batch = 0
    /\ reqBatch = [r \in Reqs |-> 0]
    /\ active = None
    /\ shadow = None
    /\ activeReq = 0
    /\ shadowReq = 0
    /\ inflight = [c \in Conns |-> {}]
    /\ released = [c \in Conns |-> {}]
    /\ accepted = {}
    /\ lateAccept = FALSE
    /\ restarts = 0

\* In English: "The released-by-ID set after releasing request r on c
\* ahead of its BatchDone [D4]: remembered only if c still tracks it, and
\* never under the ReleaseByID mutation."
\* Literally: "ReleasedAfter(rel, c, r) is defined as: if c is a
\*   connection, r is in inflight[c] and ReleaseByID holds, then rel with
\*   r added at c, else rel unchanged."
ReleasedAfter(rel, c, r) ==
    IF c \in Conns /\ r \in inflight[c] /\ ReleaseByID
    THEN [rel EXCEPT ![c] = @ \cup {r}]
    ELSE rel

\* In English: "The tracked set after releasing request r on c."
\* Literally: "InflightAfter(inf, c, r) is defined as: if c is a
\*   connection then inf with r removed at c, else inf."
InflightAfter(inf, c, r) ==
    IF c \in Conns THEN [inf EXCEPT ![c] = @ \ {r}] ELSE inf

\* In English: "The ledger starts the next batch on connection c, sending
\* the range to c and, near tip, the same range to shadow s (or to no
\* shadow when s is None). Dingo waits until c tracks no request [D1]; it
\* does not wait for s, and under the fix s must track none."
\* Literally: "Dispatch(c, s) is defined as: no batch runs, c is live and
\*   its close unseen, PrimaryWaits implies inflight[c] is empty, unless s
\*   is None: s differs from c, s is live and its close unseen, and
\*   ShadowSkipsBusy implies inflight[s] is empty; and there are request
\*   numbers left for one or two requests; then a new batch starts, c's
\*   request is appended to c's queue and tracked, and likewise s's."
\* (LET ... IN names values local to one definition.)
Dispatch(c, s) ==
    LET n == IF s = None THEN 1 ELSE 2
        rc == nreq + 1
        rs == nreq + 2
        b == nb + 1
    IN
    /\ batch = 0
    /\ live[c] /\ ~closeSeen[c]
    /\ PrimaryWaits => inflight[c] = {}
    /\ IF s = None THEN TRUE
       ELSE /\ s # c /\ live[s] /\ ~closeSeen[s]
            /\ ShadowSkipsBusy => inflight[s] = {}
    /\ nreq + n <= MaxReq
    /\ nreq' = nreq + n
    /\ nb' = b
    /\ batch' = b
    /\ active' = c
    /\ activeReq' = rc
    /\ shadow' = s
    /\ shadowReq' = IF s = None THEN 0 ELSE rs
    /\ reqBatch' = [r \in Reqs |->
                       IF r = rc \/ (s # None /\ r = rs) THEN b
                       ELSE reqBatch[r]]
    /\ evq' = [x \in Conns |->
                  IF x = c THEN evq[x] \o Answer(rc)
                  ELSE IF x = s THEN evq[x] \o Answer(rs)
                  ELSE evq[x]]
    /\ inflight' = [x \in Conns |->
                       IF x = c THEN inflight[x] \cup {rc}
                       ELSE IF x = s THEN inflight[x] \cup {rs}
                       ELSE inflight[x]]
    /\ UNCHANGED <<live, closeSeen, closes, released, accepted, lateAccept,
                   restarts>>

\* In English: "Ending the batch [D4]: release the active and the shadow
\* requests by ID, forget the shadow, and keep the active connection for
\* the continuation to pick. a and ar are the active connection and
\* request at that moment; inf and rel are the tracked and released sets
\* to start from."
\* Literally: "EndBatch(a, ar, inf, rel) is defined as: batch becomes 0;
\*   released becomes rel with ar released on a and shadowReq on shadow;
\*   inflight becomes inf with both removed; shadow becomes None; the
\*   requests become 0; active becomes a."
EndBatch(a, ar, inf, rel) ==
    LET rel1 == IF a \in Conns /\ ar \in inf[a] /\ ReleaseByID
                THEN [rel EXCEPT ![a] = @ \cup {ar}] ELSE rel
        inf1 == IF a \in Conns THEN [inf EXCEPT ![a] = @ \ {ar}] ELSE inf
        rel2 == IF shadow \in Conns /\ shadowReq \in inf1[shadow]
                   /\ ReleaseByID
                THEN [rel1 EXCEPT ![shadow] = @ \cup {shadowReq}] ELSE rel1
        inf2 == IF shadow \in Conns
                THEN [inf1 EXCEPT ![shadow] = @ \ {shadowReq}] ELSE inf1
    IN
    /\ batch' = 0
    /\ released' = rel2
    /\ inflight' = inf2
    /\ shadow' = None
    /\ shadowReq' = 0
    /\ activeReq' = 0
    /\ active' = a

\* In English: "The ledger handles a block from connection c [D2]. It is
\* accepted into the batch when one runs, its request was not released,
\* and c is the active or the shadow connection."
\* Literally: "HandleBlock(c) is defined as: c's queue is not empty and
\*   its head e is a block; the head is removed; if batch is not 0, e's
\*   request is not in released[c], and c is active or shadow, then
\*   <<batch, e.req>> is added to accepted and lateAccept records whether
\*   c's close was already seen; nothing else changes."
HandleBlock(c) ==
    /\ evq[c] # << >>
    /\ Head(evq[c]).kind = "blk"
    /\ LET e == Head(evq[c])
           current == batch # 0 /\ e.req \notin released[c]
                      /\ (c = active \/ c = shadow)
       IN
       /\ evq' = [evq EXCEPT ![c] = Tail(@)]
       /\ accepted' = IF current THEN accepted \cup {<<batch, e.req>>}
                      ELSE accepted
       /\ lateAccept' = lateAccept \/ (current /\ closeSeen[c])
    /\ UNCHANGED <<live, closeSeen, closes, nreq, nb, batch, reqBatch,
                   active, shadow, activeReq, shadowReq, inflight, released,
                   restarts>>

\* In English: "The ledger handles a BatchDone from connection c [D3]. A
\* released request's BatchDone is dropped. Any other one stops being
\* tracked and, from the active or the shadow connection of a running
\* batch, completes it. A shadow that finishes first becomes active; the
\* losing primary's request stays tracked, not released."
\* Literally: "HandleDone(c) is defined as: c's queue is not empty and
\*   its head e is a BatchDone; the head is removed; then either e's
\*   request is in released[c], and it is removed from there, or it is
\*   not: it is removed from inflight[c], and if a batch runs and c is
\*   active or shadow, <<batch, e.req>> is accepted and the batch ends with
\*   c (and c's request) as the active connection; otherwise nothing more
\*   changes."
HandleDone(c) ==
    /\ evq[c] # << >>
    /\ Head(evq[c]).kind = "done"
    /\ LET e == Head(evq[c])
           inf == [inflight EXCEPT ![c] = @ \ {e.req}]
           completes == batch # 0 /\ (c = active \/ c = shadow)
           winReq == IF c = active THEN activeReq ELSE shadowReq
       IN
       /\ evq' = [evq EXCEPT ![c] = Tail(@)]
       /\ IF e.req \in released[c]
          THEN /\ released' = [released EXCEPT ![c] = @ \ {e.req}]
               /\ UNCHANGED <<batch, active, shadow, activeReq, shadowReq,
                              inflight, accepted, lateAccept>>
          ELSE IF completes
          THEN /\ accepted' = accepted \cup {<<batch, e.req>>}
               /\ lateAccept' = lateAccept \/ closeSeen[c]
               /\ EndBatch(c, winReq, inf, released)
          ELSE /\ inflight' = inf
               /\ UNCHANGED <<batch, active, shadow, activeReq, shadowReq,
                              released, accepted, lateAccept>>
    /\ UNCHANGED <<live, closeSeen, closes, nreq, nb, reqBatch, restarts>>

\* In English: "The batch is abandoned without a BatchDone: the timeout,
\* a rollback or a stale-batch flush, all ending in cleanup [D4]."
\* Literally: "Abandon is defined as: a batch runs; it ends with the
\*   current active connection and request; the rest is unchanged."
Abandon ==
    /\ batch # 0
    /\ EndBatch(active, activeReq, inflight, released)
    /\ UNCHANGED <<evq, live, closeSeen, closes, nreq, nb, reqBatch,
                   accepted, lateAccept, restarts>>

\* In English: "A fork-extending header arrives on the active connection c
\* [D7]: the batch ends without cleanup. The active request is left
\* tracked, so the redispatch (a later Dispatch, which waits on c) waits
\* for it, and Dingo's discard latch, omitted here, drops its events
\* meanwhile as the batch-less ledger already does. The shadow's request is
\* also left tracked, with nothing pointing at it."
\* Literally: "ForkRestart(c) is defined as: restarts remain, a batch runs
\*   on active c; restarts goes up; no batch, active or shadow connection
\*   or request; nothing tracked or released changes."
ForkRestart(c) ==
    /\ restarts < MaxRestarts /\ batch # 0 /\ active = c
    /\ restarts' = restarts + 1
    /\ batch' = 0 /\ active' = None /\ shadow' = None
    /\ activeReq' = 0 /\ shadowReq' = 0
    /\ UNCHANGED <<evq, live, closeSeen, closes, nreq, nb, reqBatch,
                   inflight, released, accepted, lateAccept>>

\* In English: "Connection c's transport closes. Blocks not yet sent are
\* lost; gOuroboros still reports every request's terminal outcome [D6],
\* so each BatchDone stays queued."
\* Literally: "PeerClose(c) is defined as: c is live and fewer than
\*   MaxCloses connections closed; c is no longer live, closes goes up by
\*   one, and c's queue keeps only its BatchDone events."
\* (SelectSeq(s, Test) keeps the elements of s for which Test is TRUE, in
\* order; LAMBDA e : P is an unnamed one-argument operator.)
PeerClose(c) ==
    /\ live[c] /\ closes < MaxCloses
    /\ live' = [live EXCEPT ![c] = FALSE]
    /\ closes' = closes + 1
    /\ evq' = [evq EXCEPT ![c] = SelectSeq(@, LAMBDA e : e.kind = "done")]
    /\ UNCHANGED <<closeSeen, nreq, nb, batch, reqBatch, active, shadow,
                   activeReq, shadowReq, inflight, released, accepted,
                   lateAccept, restarts>>

\* In English: "The ledger handles c's close [D5], in any order with c's
\* remaining BatchDone events: it forgets every request on c, clears c as
\* shadow, and ends the batch if c was the active connection."
\* Literally: "LedgerClose(c) is defined as: c is closed and its close not
\*   yet seen; the close is seen; inflight[c] and released[c] become empty;
\*   if c is shadow it is cleared; if a batch runs on active c it ends."
LedgerClose(c) ==
    /\ ~live[c] /\ ~closeSeen[c]
    /\ closeSeen' = [closeSeen EXCEPT ![c] = TRUE]
    /\ LET inf == [inflight EXCEPT ![c] = {}]
           rel == [released EXCEPT ![c] = {}]
       IN
       IF batch # 0 /\ active = c
       THEN \* Dingo clears a closing shadow before it ends the batch.
            IF shadow = c
            THEN /\ batch' = 0 /\ released' = rel /\ inflight' = inf
                 /\ shadow' = None /\ shadowReq' = 0 /\ activeReq' = 0
                 /\ active' = c
            ELSE EndBatch(c, activeReq, inf, rel)
       ELSE /\ inflight' = inf
            /\ released' = rel
            /\ shadow' = IF shadow = c THEN None ELSE shadow
            /\ shadowReq' = IF shadow = c THEN 0 ELSE shadowReq
            /\ UNCHANGED <<batch, active, activeReq>>
    /\ UNCHANGED <<evq, live, closes, nreq, nb, reqBatch, accepted,
                   lateAccept, restarts>>

\* In English: "Any one step."
\* Literally: "Next is defined as: some Dispatch, HandleBlock, HandleDone,
\*   Abandon, ForkRestart, PeerClose or LedgerClose step happens."
Next ==
    \/ \E c \in Conns, s \in Conns \cup {None} : Dispatch(c, s)
    \/ \E c \in Conns : HandleBlock(c) \/ HandleDone(c)
    \/ Abandon
    \/ \E c \in Conns : ForkRestart(c)
    \/ \E c \in Conns : PeerClose(c) \/ LedgerClose(c)

\* In English: "The ledger keeps handling each connection's events and
\* closes, and keeps starting batches while it can."
\* Literally: "Fairness is defined as: for every connection, weak fairness
\*   of handling its block, its BatchDone and its close; and weak fairness
\*   of some Dispatch."
Fairness ==
    /\ \A c \in Conns : WF_vars(HandleBlock(c)) /\ WF_vars(HandleDone(c))
                        /\ WF_vars(LedgerClose(c))
    /\ WF_vars(\E c \in Conns, s \in Conns \cup {None} : Dispatch(c, s))

\* Literally: "Spec is defined as: Init, then always Next or a stutter,
\*   under Fairness."
Spec == Init /\ [][Next]_vars /\ Fairness

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* In English: "Every block or BatchDone the ledger accepted into a batch
\* came from a request sent for that batch."
\* Literally: "EventsAttributed is defined as: for every pair <<b, r>> in
\*   accepted, reqBatch[r] equals b."
EventsAttributed == \A p \in accepted : reqBatch[p[2]] = p[1]

\* In English: "Once the ledger handled a connection's close, it never
\* accepts another event from it."
\* Literally: "NoAcceptAfterClose is defined as: lateAccept is FALSE."
NoAcceptAfterClose == ~lateAccept

\* In English: "Every tracked request is eventually no longer tracked: no
\* request wedges the connection's next primary dispatch."
\* Literally: "RequestsDrain is defined as: for every connection c and
\*   request r, always, r in inflight[c] leads to r not in inflight[c]."
RequestsDrain ==
    \A c \in Conns, r \in Reqs : (r \in inflight[c]) ~> (r \notin inflight[c])

\* In English: "With no batch running, requests left and a connection the
\* ledger thinks is live, a batch eventually starts or the connection is
\* closed."
\* Literally: "NoWedge is defined as: (batch is 0, request numbers remain,
\*   and some connection's close is unseen) leads to (batch is not 0, or
\*   nreq is MaxReq, or every connection's close is seen)."
NoWedge ==
    (batch = 0 /\ nreq < MaxReq /\ \E c \in Conns : ~closeSeen[c])
        ~> (batch # 0 \/ nreq = MaxReq \/ \A c \in Conns : closeSeen[c])
=============================================================================
