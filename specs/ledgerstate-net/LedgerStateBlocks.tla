--------------------------- MODULE LedgerStateBlocks ---------------------------
(***************************************************************************)
(* Base: block fetch as the refactor runs it, one lock (BF) over the fetch *)
(* request table, the batch and the fork candidate. It is the comparison   *)
(* LedgerStateBlockFetch refines (LedgerStateBlockFetchRefinement restates *)
(* this module's ObsNext; the Base config checks base takes no other       *)
(* observable step). The split-component target that used to sit beside   *)
(* it is superseded by LedgerStateBlockFetch (README: "The blocks/         *)
(* decomposition").                                                        *)
(*                                                                         *)
(* No Cardano reference: Dingo's own locking (UNSOURCED). Read from the    *)
(* refactor at a596ccd4c (ledger/):                                        *)
(*  [B1] chainsync.go:7154, 10238-10305: a batch start on a connection     *)
(*       with any outstanding request waits (BF released) until it drains, *)
(*       then begins under BF; it discards nothing.                        *)
(*  [B2] chainsync.go:10308-10325: RequestRange with BF released; the     *)
(*       request ID is bound after it returns. An event can come first.    *)
(*  [B3] candidate.go:48-53, fork_candidate.go:199-210: an event goes to   *)
(*       the fork candidate when the connection matches, either ID is     *)
(*       zero or they are equal, and the ID is not a released one.         *)
(*  [B4] fork_candidate.go:125-140: a candidate request on a connection   *)
(*       the batch uses tears the batch down (Teardown, ClearActive) and   *)
(*       begins, in one BF hold. The candidate timer is armed at the bind  *)
(*       and only discards (172-193).                                      *)
(*  [B5] forget.go teardown, requests.go Release: a teardown releases its  *)
(*       entries ahead of their terminal events; a late one is stale.      *)
(*  [B6] the watchdog (refactor 10327): a stale generation does nothing;   *)
(*       a primary whose RequestRange has not returned is recycled; else  *)
(*       tear down and retry the range on another connection, inline.      *)
(*  [B7] chainsync.go:7254: a block is verified with BF released, then    *)
(*       queued under BF; BatchDone flushes the queued blocks under BF.    *)
(*  [B8] fork_candidate.go:357-363: the install drops the pending blocks   *)
(*       and flushes the fork's, in one BF hold, after the rollback.       *)
(*  [B9] the shadow (code at 4fc04b5c3: chainsync.go 7187-7315): at the    *)
(*       primary's bind, one request for the same range on an idle peer   *)
(*       with no claim; its range end only ends it (no promotion).         *)
(*                                                                         *)
(* Abstractions: each BF hold is one step (nothing inside it blocks),     *)
(* except the install, which holds BF across Replace and Flush. One range  *)
(* of headers at a time (hq is 0 or 1); a request is answered by one block *)
(* and its terminal event, which the peer queues at the RequestRange       *)
(* (srv). A stalled connection (stuck) blocks every RequestRange on it    *)
(* until it is recycled (Stall = "block") or leaves every request on it    *)
(* unanswered ("mute"). Intake's calls (a header's Fetch, a candidate's    *)
(* Request, a close's Forget, a fork's reset and install) are one          *)
(* goroutine, "in": the intake lock serialises them. The watchdog and      *)
(* candidate timer callbacks are atomic steps, not goroutines, except the  *)
(* inline retry, which runs on the "dg" slot.                              *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Conns,          \* connections, interchangeable (SYMMETRY)
    Shadow,         \* the bind may begin a shadow request for the batch's
                    \* range on a second connection [B9]
    Stall,          \* one connection may be stalled from the start: "none";
                    \* "block": RequestRange on it blocks until it is
                    \* recycled; "mute": RequestRange returns but the peer
                    \* never answers
    CandStall,      \* a candidate may be requested on the stalled connection
    KeepUnbound,    \* fix: a released batch request whose RequestRange has
                    \* not returned keeps its deadline, and its expiry
                    \* recycles the connection
    CapOn,          \* model one capacity waiter
    CloseOn,        \* the ledger's Close runs
    ForkOn,         \* a fetched fork is installed (reset, Replace, Flush)
    MaxRange,       \* header ranges intake queues, in all
    MaxCand,        \* candidate requests intake makes, in all
    MaxExpire       \* deadlines that may pass (a blocked request's always may)

None == "none"

\* In English: "The goroutines: intake (its calls, serialised by the intake
\* lock), the block-fetch subscriber, the slot an inline watchdog retry
\* runs on, the continuation goroutine, and, when modelled, the capacity
\* waiter and Close."
\* Literally: "Procs is the set of in, sub, dg and fw, with wt if CapOn and
\* cl if CloseOn."
Procs == {"in", "sub", "dg", "fw"}
         \cup (IF CapOn THEN {"wt"} ELSE {}) \cup (IF CloseOn THEN {"cl"} ELSE {})

\* In English: "Where each goroutine rests."
\* Literally: "Home(p) is loop for dg and fw, idle otherwise."
Home(p) == IF p \in {"dg", "fw"} THEN "loop" ELSE "idle"

\* In English: "Scratch: the connection and ticket a call works on, a
\* shadow's, the event in hand, a stamp, the end count a waiter saw, and
\* whether the fork switch in hand reset with Close started."
\* Literally: "NoArg is the record with every field at its empty value."
NoRd == [e |-> 0, i |-> TRUE]
NoArg == [c |-> None, tk |-> 0, c2 |-> None, sk |-> 0, id |-> 0, k |-> "",
          g |-> 0, e |-> 0, ck |-> FALSE, h |-> 0, s |-> ""]

\* In English: "No candidate requested."
\* Literally: "NoQ is the record with no connection, phase or ticket."
NoQ == [c |-> None, ph |-> None, tk |-> 0, bd |-> FALSE, got |-> FALSE]

VARIABLES
    pc,    \* per goroutine: where it is
    arg,   \* per goroutine: scratch
    hold,  \* the goroutine holding BF across steps (the install), or None
    tbl,   \* the fetch request table
    pm,    \* the batch state
    cq,    \* the candidate: requested slot, fetched forks, closed
    ar,    \* held blocks, generation, blocks on the chain
    cap,   \* the capacity reading, a broadcast pending
    srv,   \* per connection: the peer's answers not yet taken
    up,    \* per connection: open
    env,   \* environment counters and Close's cancellation
    hist   \* history flags the invariants read

vars == <<pc, arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "No history flag set."
\* Literally: "NoHist is the record with every history flag FALSE."
NoHist == [lost |-> FALSE, foreign |-> FALSE, stale |-> FALSE, mixed |-> FALSE,
           late |-> FALSE, overflow |-> FALSE, beginSealed |-> FALSE,
           cfor |-> FALSE, instLate |-> FALSE, rbClose |-> FALSE, dup |-> FALSE,
           altDrain |-> FALSE]

\* In English: "The start: nothing requested, claimed, fetched or held;
\* every connection open."
\* Literally: "Init: every goroutine at home with empty scratch, BF free, an
\* empty table and batch, no candidate, an empty buffer, an idle reading,
\* no answers queued, every connection open, the environment counters at
\* zero with stuck one connection (or none), and no flag set."
Init ==
    /\ pc = [p \in Procs |-> Home(p)]
    /\ arg = [p \in Procs |-> NoArg]
    /\ hold = None
    /\ tbl = [cl |-> [x \in Conns |-> "N"], rq |-> {}, rel |-> {}, nx |-> 0, zom |-> {}]
    /\ pm = [on |-> FALSE, c |-> None, tk |-> 0, sh |-> None, shk |-> 0,
             cont |-> FALSE, hq |-> 0, sealed |-> FALSE, ends |-> 0, got |-> FALSE]
    /\ cq = [rq |-> NoQ, fe |-> 0, closed |-> FALSE]
    /\ ar = [held |-> {}, gen |-> 0, n |-> 0, ap |-> {}]
    /\ cap = [now |-> NoRd, bc |-> FALSE]
    /\ srv = [x \in Conns |-> <<>>]
    /\ up = [x \in Conns |-> TRUE]
    /\ env \in {[rng |-> 0, cand |-> 0, due |-> 0, rcq |-> {}, fg |-> {},
                 stuck |-> s, nrc |-> 0, rsy |-> 0, fwc |-> FALSE] :
                s \in IF Stall # "none" THEN Conns ELSE {None}}
    /\ hist = NoHist

-----------------------------------------------------------------------------
\* The request table

\* In English: "The requests outstanding on x; x has none."
\* Literally: "OnConn(t, x) is the set of r in t.rq with r.c = x; Idle(t, x)
\* is that set empty."
OnConn(t, x) == {r \in t.rq : r.c = x}
Idle(t, x) == OnConn(t, x) = {}

\* In English: "Remove the requests R ahead of their terminal events,
\* remembering each bound ID as released (an unbound one is remembered at
\* its Bind). With KeepUnbound a batch request whose dispatch has not
\* returned keeps its deadline in zom: only its expiry can still get the
\* connection recycled if that RequestRange is blocked."
\* Literally: "Drop(t, R) is t with R taken out of rq, [id, o] of each
\* bound r in R added to rel, and with KeepUnbound each unbound B request
\* added to zom with its deadline (an expiry already due still finds it
\* there)."
Drop(t, R) ==
    [t EXCEPT !.rq = @ \ R,
              !.rel = @ \cup {[id |-> r.id, o |-> r.o] : r \in {s \in R : s.bd}},
              !.zom = @ \cup IF ~KeepUnbound THEN {}
                             ELSE {[id |-> r.id, c |-> r.c, dl |-> r.dl] :
                                   r \in {s \in R : s.o = "B" /\ ~s.bd}}]

\* In English: "A new request by o on x, with a deadline or not."
\* Literally: "Begun(t, x, o, d) is t with request nx + 1 added and nx
\* raised."
NewReq(t, x, o, d) == [id |-> t.nx + 1, c |-> x, o |-> o, bd |-> FALSE,
                       dl |-> IF d THEN "on" ELSE "off"]
Begun(t, x, o, d) == [t EXCEPT !.rq = @ \cup {NewReq(t, x, o, d)}, !.nx = @ + 1]

\* In English: "Bind ID id: mark its request bound, arming its deadline if
\* asked; a request released in the meantime is remembered as released."
\* Literally: "Bound(t, id, o, d): if id is in zom it leaves zom for rel;
\* else if some r in rq has r.id = id, it is replaced by r with bd TRUE
\* (and dl "on" if d); otherwise [id, o] is added to rel."
Bound(t, id, o, d) ==
    IF \E z \in t.zom : z.id = id
    THEN [t EXCEPT !.zom = {z \in @ : z.id # id}, !.rel = @ \cup {[id |-> id, o |-> o]}]
    ELSE IF \E r \in t.rq : r.id = id
    THEN LET r == CHOOSE r \in t.rq : r.id = id IN
         [t EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.bd = TRUE,
                                                     !.dl = IF d THEN "on" ELSE @]}]
    ELSE [t EXCEPT !.rel = @ \cup {[id |-> id, o |-> o]}]

\* In English: "End the request with ID id (its terminal event, or its
\* dispatch failed)."
\* Literally: "Ended(t, id) is t with every r and zom entry of that id
\* removed."
Ended(t, id) == [t EXCEPT !.rq = {r \in @ : r.id # id}, !.zom = {z \in @ : z.id # id}]

\* In English: "Base's routing [B3], on a candidate that has begun: the
\* candidate when the connection matches, its ID is unbound or equal, and
\* the ID is not a released one."
\* Literally: "C5(x, id) is "C" under those conditions, else "B"."
C5(x, id) ==
    IF /\ cq.rq # NoQ /\ cq.rq.ph = "bg" /\ cq.rq.c = x
       /\ (~cq.rq.bd \/ cq.rq.tk = id)
       /\ ~\E r \in tbl.rel : r.id = id
    THEN "C" ELSE "B"

-----------------------------------------------------------------------------
\* The batch

\* In English: "The reading a capacity caller acts on: the end count, and
\* whether it need not wait (no batch, none continuing)."
\* Literally: "Snap(m) is [e |-> m.ends, i |-> ~m.on /\ ~m.cont]."
Snap(m) == [e |-> m.ends, i |-> ~m.on /\ ~m.cont]

\* In English: "Count a batch end wherever the batch turns idle (every site
\* that signals capacity)."
\* Literally: "Bump(m) is m with ends raised if pm was not idle and m is."
Bump(m) == IF ~Snap(pm).i /\ Snap(m).i THEN [m EXCEPT !.ends = @ + 1] ELSE m

\* In English: "Free x's claim if o holds it and nothing is outstanding on x
\* (endBlockfetchRequest, the candidate's release: a claim ends once its
\* connection drains)."
\* Literally: "Free(t, x, o) is t with cl[x] = "N" if cl[x] = o and x is
\* idle, else t."
Free(t, x, o) == IF x # None /\ t.cl[x] = o /\ Idle(t, x) THEN [t EXCEPT !.cl[x] = "N"] ELSE t

\* In English: "Tear the batch down: its requests are released, its claims
\* end, its held blocks are dropped; with retry and headers queued, a
\* continuation is scheduled unless sealed."
\* Literally: "TearT(t, m) drops m's two tickets and frees their claims;
\* TearM(m, r) clears the batch and sets cont as said."
TearT(t, m) ==
    LET t1 == Drop(t, {r \in t.rq : r.id \in {m.tk, m.shk} /\ r.id # 0})
    IN [t1 EXCEPT !.cl = [x \in Conns |->
                            IF x \in {m.c, m.sh} /\ t1.cl[x] = "B" /\ Idle(t1, x)
                            THEN "N" ELSE t1.cl[x]]]
TearM(m, retry) == [m EXCEPT !.on = FALSE, !.c = None, !.tk = 0, !.sh = None,
                             !.shk = 0, !.got = FALSE,
                             !.cont = @ \/ (retry /\ m.hq > 0 /\ ~m.sealed)]

\* In English: "The end of a BF hold: the table and the batch take their
\* new values, the reading is noted, and a parked capacity waiter is woken
\* if the end count moved."
\* Literally: "PSet(t, m, h) sets tbl to t, pm to Bump(m), cap to the noted
\* reading and hist to h."
Noted(m1) == [now |-> Snap(m1),
              bc |-> cap.bc \/ (CapOn /\ pc["wt"] = "pk" /\ m1.ends # cap.now.e)]
PSet(t, m, h) ==
    LET m1 == Bump(m) IN
    /\ tbl' = t /\ pm' = m1 /\ cap' = Noted(m1) /\ hist' = h

\* In English: "Whether a batch claim on x may be granted [B1]: x has no
\* outstanding request."
\* Literally: "Grant(t, x) is Idle(t, x)."
Grant(t, x) == Idle(t, x)

\* In English: "Claim x for Batches."
\* Literally: "ClaimB(t, x) is t with cl[x] = "B"."
ClaimB(t, x) == [t EXCEPT !.cl[x] = "B"]

\* In English: "A batch begin by a continuation (fw, or the retry slot dg)
\* is refused once sealed; a direct start by intake is not (F-C9)."
\* Literally: "Gated(p, m) is m.sealed and p # "in"."
Gated(p, m) == m.sealed /\ p # "in"

\* In English: "The blocks a flush at the current generation inserts: the
\* flushing batch's."
\* Literally: "Ins(a, T) is the held blocks at a.gen with a ticket in T."
Ins(a, T) == {b \in a.held : b.g = a.gen /\ b.tk \in T}

-----------------------------------------------------------------------------
\* A batch dispatch, for p in {"in", "fw", "dg"} [B1], [B2]

\* In English: "Move p on (the scratch kept) or home (the scratch cleared)."
\* Literally: "Go(p, l) sets pc[p] to l; GoHome(p) sets pc[p] to Home(p)
\* and arg[p] to NoArg."
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
GoHome(p) == /\ pc' = [pc EXCEPT ![p] = Home(p)] /\ arg' = [arg EXCEPT ![p] = NoArg]

\* In English: "The drain wait with BF released: it returns once x is idle;
\* past the busy limit it fails and the caller gives up on x (a
\* continuation then clears its flag in a BF hold)."
\* Literally: "DWait(p): pc[p] = "fa"; if x is idle p goes to "fb";
\* otherwise it may give up: home, or "fx" for a continuation."
DWait(p) ==
    /\ pc[p] = "fa"
    /\ \/ Grant(tbl, arg[p].c) /\ Go(p, "fb") /\ UNCHANGED arg
       \/ /\ ~Grant(tbl, arg[p].c)
          /\ IF p = "fw" THEN Go(p, "fx") /\ UNCHANGED arg ELSE GoHome(p)
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "The continuation gives up: clear its flag in a BF hold."
\* Literally: "DGive(p): pc[p] = "fx", BF free; cont cleared, home."
DGive(p) ==
    /\ pc[p] = "fx" /\ hold = None
    /\ PSet(tbl, [pm EXCEPT !.cont = FALSE], hist)
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, ar, srv, up, env>>

\* In English: "begin, one BF hold: nothing if a batch runs or a
\* continuation is gated by the seal; back to the wait if x is busy again;
\* otherwise claim and begin with a deadline, and the batch runs on x."
\* Literally: "DBegin(p): pc[p] = "fb", BF free; by cases: home; back to
\* "fa"; or claim, begin and go to "fr"."
DBegin(p) ==
    /\ pc[p] = "fb" /\ hold = None
    /\ LET x == arg[p].c
           lost == cq.rq # NoQ /\ cq.rq.c = x /\ tbl.cl[x] = "C"
           t1 == Begun(ClaimB(tbl, x), x, "B", TRUE)
           id == tbl.nx + 1
       IN CASE pm.on \/ Gated(p, pm) ->
                 /\ PSet(tbl, [pm EXCEPT !.cont = IF p = "in" THEN @ ELSE FALSE], hist)
                 /\ GoHome(p)
            [] ~Grant(tbl, x) ->
                 /\ PSet(tbl, pm, hist)
                 /\ Go(p, "fa") /\ UNCHANGED arg
            [] OTHER ->
                 /\ PSet(t1, [pm EXCEPT !.on = TRUE, !.c = x, !.tk = id,
                                        !.sh = None, !.shk = 0, !.got = FALSE,
                                        !.cont = FALSE],
                         [hist EXCEPT !.lost = @ \/ lost,
                                      !.beginSealed = @ \/ pm.sealed])
                 /\ arg' = [arg EXCEPT ![p].tk = id,
                                       ![p].h = IF Shadow THEN env.rng ELSE 0]
                 /\ Go(p, "fr")
    /\ UNCHANGED <<hold, cq, ar, srv, up, env>>

\* In English: "RequestRange with BF released: on a closed connection it
\* fails; on a stalled one it blocks, or returns with no answer to come;
\* otherwise the peer queues the block and the terminal event."
\* Literally: "DSend(p): pc[p] = "fr"; by cases "ff", "fk", or srv[x]
\* extended and "fc"."
\* (h: the block's hash, the range it answers, kept only with Shadow, when
\* two requests can answer one range; s: the sender, "B" a primary, "A" a
\* shadow, "C" a candidate.)
Answer(id, h, s) == <<[id |-> id, k |-> "b", h |-> h, s |-> s],
                      [id |-> id, k |-> "e", h |-> h, s |-> s]>>
DSend(p) ==
    /\ pc[p] = "fr"
    /\ LET x == arg[p].c IN
       CASE ~up[x] -> Go(p, "ff") /\ UNCHANGED srv
         [] env.stuck = x /\ Stall = "block" -> Go(p, "fk") /\ UNCHANGED srv
         [] env.stuck = x -> Go(p, "fc") /\ UNCHANGED srv
         [] OTHER -> /\ srv' = [srv EXCEPT ![x] = @ \o Answer(arg[p].tk, arg[p].h, "B")]
                     /\ Go(p, "fc")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, up, env, hist>>

\* In English: "A blocked RequestRange returns its error once its
\* connection is closed (recycled)."
\* Literally: "DUnblock(p): pc[p] = "fk" and x is down; p goes to "ff"."
DUnblock(p) ==
    /\ pc[p] = "fk" /\ ~up[arg[p].c] /\ Go(p, "ff")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "The dispatch failed (one BF hold): end the ticket; if it is
\* still the batch's primary, tear the batch down and schedule the retry
\* as a continuation."
\* Literally: "DFail(p): pc[p] = "ff", BF free; the ticket ended, and the
\* batch torn down with retry if it is the primary."
DFail(p) ==
    /\ pc[p] = "ff" /\ hold = None
    /\ LET k == arg[p].tk
           mine == pm.on /\ pm.tk = k
       IN /\ PSet(IF mine THEN TearT(Ended(tbl, k), pm) ELSE Ended(tbl, k),
                  IF mine THEN TearM(pm, TRUE) ELSE pm, hist)
          /\ ar' = IF mine THEN [ar EXCEPT !.held = {}] ELSE ar
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, srv, up, env>>

\* In English: "Whether connection y may take the batch's shadow [B9]: no
\* claim and nothing outstanding."
\* Literally: "AltOk(t, y) is Grant(t, y) and cl[y] = "N"."
AltOk(t, y) == Grant(t, y) /\ t.cl[y] = "N"

\* In English: "Something is still to arrive on y: answers queued, the
\* subscriber holding one of y's events, a released request whose dispatch
\* has not returned, or a RequestRange on y that has not returned."
\* Literally: "Draining(t, y) by that disjunction."
Draining(t, y) ==
    \/ srv[y] # <<>>
    \/ pc["sub"] # "idle" /\ arg["sub"].c = y
    \/ \E z \in t.zom : z.c = y
    \/ \E q \in {"in", "fw", "dg"} :
         \/ pc[q] \in {"fr", "fk", "qd", "qk"} /\ arg[q].c = y
         \/ pc[q] = "fs" /\ arg[q].c2 = y

\* In English: "bind, one BF hold: Bind (or remember the ID released); with
\* Shadow, a running batch begins one shadow request for its range on
\* another open connection that is not stalled and that AltOk allows,
\* under its own Batches claim. Recorded: a shadow issued on a connection
\* still draining."
\* Literally: "DBind(p): pc[p] = "fc", BF free; the ID bound; then either
\* a shadow on y is begun and p goes to "fs", or p goes home."
DBind(p) ==
    /\ pc[p] = "fc" /\ hold = None
    /\ LET x == arg[p].c
           t1 == Bound(tbl, arg[p].tk, "B", FALSE)
           live == pm.on /\ pm.tk = arg[p].tk /\ pm.sh = None
           Ys == {y \in Conns \ {x} : up[y] /\ y # env.stuck /\ AltOk(t1, y)}
       IN IF Shadow /\ live /\ Ys # {}
          THEN \E y \in Ys :
                 LET id == t1.nx + 1 IN
                 /\ PSet(Begun(ClaimB(t1, y), y, "B", TRUE),
                         [pm EXCEPT !.sh = y, !.shk = id],
                         [hist EXCEPT !.altDrain = @ \/ Draining(t1, y)])
                 /\ arg' = [arg EXCEPT ![p].c2 = y, ![p].sk = id]
                 /\ Go(p, "fs")
          ELSE /\ PSet(t1, pm, hist)
               /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, ar, srv, up, env>>

\* In English: "The shadow's RequestRange (never on the stalled one); a
\* closed connection fails it."
\* Literally: "DSendSh(p): pc[p] = "fs"; "fu" if y is down, else srv[y]
\* extended and "ft"."
DSendSh(p) ==
    /\ pc[p] = "fs"
    /\ LET y == arg[p].c2 IN
       IF ~up[y] THEN Go(p, "fu") /\ UNCHANGED srv
       ELSE /\ srv' = [srv EXCEPT ![y] = @ \o Answer(arg[p].sk, arg[p].h, "A")]
            /\ Go(p, "ft")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, up, env, hist>>

\* In English: "The shadow's bind, or its failure (end it and drop the
\* shadow), one BF hold each."
\* Literally: "DBindSh(p): pc[p] = "ft": the shadow ID bound, home.
\* DFailSh(p): pc[p] = "fu": the shadow ticket ended and, if it is the
\* batch's, the shadow cleared and its claim freed, home."
DBindSh(p) ==
    /\ pc[p] = "ft" /\ hold = None
    /\ PSet(Bound(tbl, arg[p].sk, "B", FALSE), pm, hist)
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, ar, srv, up, env>>
DFailSh(p) ==
    /\ pc[p] = "fu" /\ hold = None
    /\ LET y == arg[p].c2
           mine == pm.shk = arg[p].sk /\ pm.sh = y
           t1 == Ended(tbl, arg[p].sk)
       IN PSet(IF mine THEN Free(t1, y, "B") ELSE t1,
               IF mine THEN [pm EXCEPT !.sh = None, !.shk = 0] ELSE pm, hist)
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, ar, srv, up, env>>

\* In English: "Every step of a dispatch."
\* Literally: "Dispatch(p) is the disjunction of the dispatch steps."
Dispatch(p) ==
    \/ DWait(p) \/ DGive(p) \/ DBegin(p) \/ DSend(p) \/ DUnblock(p) \/ DFail(p)
    \/ DBind(p) \/ DSendSh(p) \/ DBindSh(p) \/ DFailSh(p)

-----------------------------------------------------------------------------
\* The continuation goroutine

\* In English: "A pending continuation wakes the goroutine, which picks any
\* connection (the selection may be stale) and dispatches; once cancelled
\* at rest, it exits."
\* Literally: "FwLoop: fw at "loop"; either cont is set and fw goes to
\* "fa" with some x, or fwc is set and fw exits."
FwLoop ==
    /\ pc["fw"] = "loop"
    /\ \/ /\ pm.cont
          /\ \E x \in {y \in Conns : up[y]} : arg' = [arg EXCEPT !["fw"].c = x]
          /\ Go("fw", "fa")
       \/ /\ env.fwc /\ Go("fw", "exit") /\ UNCHANGED arg
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

-----------------------------------------------------------------------------
\* The watchdog callback [B6]

\* In English: "The watchdog's reaction on the batch, one BF hold: a
\* released request whose dispatch has not returned has its connection
\* recycled; an expiry of a ticket that is not the current primary changes
\* nothing; a primary not bound yet (RequestRange has not returned) has its
\* connection recycled; sealed, nothing more; otherwise tear down, and
\* retry inline on the dg slot."
\* Literally: "React(k, t, m, a, h) is the record of the new table, batch,
\* blocks, history, the recycled connection or None, and whether it
\* retries inline."
React(k, t, m, a, h) ==
    LET cur == m.on /\ k = m.tk /\ ~\E z \in t.zom : z.id = k
        pt == {r \in t.rq : r.id = m.tk}
        unbound == pt # {} /\ ~(CHOOSE r \in pt : TRUE).bd
        zc == {z.c : z \in {z \in t.zom : z.id = k}}
    IN CASE zc # {} ->
              [t |-> t, m |-> m, a |-> a, h |-> h, rc |-> CHOOSE c \in zc : TRUE,
               rt |-> FALSE]
         [] ~cur ->
              [t |-> t, m |-> m, a |-> a, h |-> h, rc |-> None, rt |-> FALSE]
         [] unbound ->
              [t |-> t, m |-> m, a |-> a, h |-> h, rc |-> m.c, rt |-> FALSE]
         [] m.sealed ->
              [t |-> t, m |-> m, a |-> a, h |-> h, rc |-> None, rt |-> FALSE]
         [] OTHER ->
              [t |-> TearT(t, m), m |-> TearM(m, FALSE),
               a |-> [a EXCEPT !.held = {}], h |-> h, rc |-> None,
               rt |-> m.hq > 0]

\* In English: "A recycle request (published after the unlock)."
\* Literally: "Rcy(e, x) is e with x added to rcq and nrc raised, or e if
\* x is None."
Rcy(e, x) == IF x = None THEN e ELSE [e EXCEPT !.rcq = @ \cup {x}, !.nrc = @ + 1]

\* In English: "An AfterFunc callback for a due batch request runs the
\* reaction under BF; a retry runs on the dg slot (an overflow if the slot
\* is busy, an abstraction check). Recorded as late after Close."
\* Literally: "WdRun: BF free, some due B request r: set off, React
\* applied; with a retry dg starts at "fb" on another connection."
WdRun ==
    /\ hold = None
    /\ \E r \in tbl.rq :
         /\ r.o = "B" /\ r.dl = "due"
         /\ LET t0 == [tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "off"]}]
                s == React(r.id, t0, pm, ar,
                           [hist EXCEPT !.late = @ \/ (CloseOn /\ pc["cl"] = "done")])
                free == pc["dg"] = "loop"
            IN /\ PSet(s.t, s.m, [s.h EXCEPT !.overflow = @ \/ (s.rt /\ ~free)])
               /\ ar' = s.a
               /\ env' = Rcy(env, s.rc)
               /\ IF s.rt /\ free
                  THEN \E y \in Conns \ {pm.c} :
                         /\ arg' = [arg EXCEPT !["dg"].c = y]
                         /\ Go("dg", "fb")
                  ELSE UNCHANGED <<pc, arg>>
    /\ UNCHANGED <<hold, cq, srv, up>>

\* In English: "With KeepUnbound: the callback for a released request whose
\* dispatch has not returned recycles its connection."
\* Literally: "WdZom: BF free, a due zom entry z: set off, z.c recycled."
WdZom ==
    /\ hold = None
    /\ \E z \in tbl.zom :
         /\ z.dl = "due"
         /\ tbl' = [tbl EXCEPT !.zom = (@ \ {z}) \cup {[z EXCEPT !.dl = "off"]}]
         /\ env' = Rcy(env, z.c)
    /\ UNCHANGED <<pc, arg, hold, pm, cq, ar, cap, srv, up, hist>>

-----------------------------------------------------------------------------
\* The fork candidate [B4]

\* In English: "Discard the requested candidate: its request (if begun) is
\* released and its claim ends once nothing is outstanding under it."
\* Literally: "DiscT(t, q) is t with q's ticket dropped and cl[q.c] freed
\* if it is "C" and q.c is idle; t if q is NoQ."
DiscT(t, q) ==
    IF q = NoQ THEN t
    ELSE Free(Drop(t, {r \in t.rq : r.o = "C" /\ r.id = q.tk /\ q.tk # 0}), q.c, "C")

\* In English: "Request(x), intake lock held, one BF hold [B4]: discard the
\* candidate in flight, tear the batch down if it uses x, and begin."
\* Literally: "InReq(x): in idle, x open, candidate requests remain, the
\* queue is not closed, BF free; the step as said, with in at "qd"."
InReq(x) ==
    /\ pc["in"] = "idle" /\ up[x] /\ env.cand < MaxCand /\ ~cq.closed /\ hold = None
    /\ CandStall \/ x # env.stuck
    /\ env' = [env EXCEPT !.cand = @ + 1]
    /\ LET t1 == DiscT(tbl, cq.rq)
           uses == pm.on /\ x \in {pm.c, pm.sh}
           t2 == IF uses THEN TearT(t1, pm) ELSE t1
           m == IF uses THEN TearM(pm, FALSE) ELSE pm
           id == t2.nx + 1
       IN /\ PSet(Begun([t2 EXCEPT !.cl[x] = "C"], x, "C", FALSE), m, hist)
          /\ ar' = IF uses THEN [ar EXCEPT !.held = {}] ELSE ar
          /\ cq' = [cq EXCEPT !.rq = [c |-> x, ph |-> "bg", tk |-> id,
                                       bd |-> FALSE, got |-> FALSE]]
          /\ arg' = [arg EXCEPT !["in"].c = x, !["in"].tk = id]
          /\ Go("in", "qd")
    /\ UNCHANGED <<hold, srv, up>>

\* In English: "The candidate's dispatch failed: discard the candidate if
\* it is still this one."
\* Literally: "QFail: in at "qg"; the ticket ended, cq.rq discarded if it
\* is this ticket on x; home."
QMine(x) == cq.rq # NoQ /\ cq.rq.c = x
QFail ==
    /\ pc["in"] = "qg"
    /\ LET x == arg["in"].c
           mine == QMine(x) /\ cq.rq.tk = arg["in"].tk
       IN /\ tbl' = IF mine THEN DiscT(Ended(tbl, arg["in"].tk), cq.rq)
                    ELSE Ended(tbl, arg["in"].tk)
          /\ cq' = IF mine THEN [cq EXCEPT !.rq = NoQ] ELSE cq
    /\ GoHome("in")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up, env, hist>>

\* In English: "The candidate's RequestRange (BF released), as the batch's."
\* Literally: "QSend: in at "qd"; "qg" if x is down, "qk" if stalled,
\* else srv[x] extended and "qe"."
QSend ==
    /\ pc["in"] = "qd"
    /\ LET x == arg["in"].c IN
       CASE ~up[x] -> Go("in", "qg") /\ UNCHANGED srv
         [] env.stuck = x /\ Stall = "block" -> Go("in", "qk") /\ UNCHANGED srv
         [] env.stuck = x -> Go("in", "qe") /\ UNCHANGED srv
         [] OTHER -> /\ srv' = [srv EXCEPT ![x] = @ \o Answer(arg["in"].tk, 0, "C")]
                     /\ Go("in", "qe")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, up, env, hist>>
QUnblock ==
    /\ pc["in"] = "qk" /\ ~up[arg["in"].c] /\ Go("in", "qg")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "The candidate's bind (one BF hold): Bind, arming its
\* deadline, or remember the ID released."
\* Literally: "QBind: in at "qe", BF free; the ID bound with its deadline;
\* cq.rq.bd set if it is this ticket; home."
QBind ==
    /\ pc["in"] = "qe" /\ hold = None
    /\ tbl' = Bound(tbl, arg["in"].tk, "C", TRUE)
    /\ cq' = IF cq.rq.tk = arg["in"].tk /\ cq.rq # NoQ
             THEN [cq EXCEPT !.rq.bd = TRUE] ELSE cq
    /\ GoHome("in")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up, env, hist>>

\* In English: "The candidate timer's callback under BF: a current ticket
\* is discarded; it never recycles the connection. Recorded as late after
\* Close."
\* Literally: "CxRun: BF free, a due C request r: set off, the candidate
\* discarded if r is its ticket."
CxRun ==
    /\ hold = None
    /\ \E r \in tbl.rq :
         /\ r.o = "C" /\ r.dl = "due"
         /\ LET t == [tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "off"]}]
                mine == cq.rq # NoQ /\ cq.rq.tk = r.id
            IN /\ tbl' = IF mine THEN DiscT(t, cq.rq) ELSE t
               /\ cq' = IF mine THEN [cq EXCEPT !.rq = NoQ] ELSE cq
               /\ hist' = [hist EXCEPT !.late = @ \/ (CloseOn /\ pc["cl"] = "done")]
    /\ UNCHANGED <<pc, arg, hold, pm, ar, cap, srv, up, env>>

-----------------------------------------------------------------------------
\* The block-fetch subscriber

\* In English: "The next answer on x, routed under BF at the next step."
\* Literally: "SubTake(x): sub idle, srv[x] non-empty; its head taken into
\* arg; sub goes to "sr"."
SubTake(x) ==
    /\ pc["sub"] = "idle" /\ srv[x] # <<>>
    /\ LET e == Head(srv[x]) IN
       /\ srv' = [srv EXCEPT ![x] = Tail(@)]
       /\ arg' = [arg EXCEPT !["sub"] = [NoArg EXCEPT !.c = x, !.id = e.id,
                                              !.k = e.k, !.h = e.h, !.s = e.s]]
       /\ Go("sub", "sr")
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, up, env, hist>>

\* In English: "The candidate's side ([B3], request.matches): a block marks
\* bodies arrived; the terminal event ends its request and its claim, and
\* parks a fork if bodies arrived. Not its own: dropped, but a terminal
\* event of a live candidate request routed here is settled: that request
\* ends, and the claim with it once nothing is outstanding. A block of
\* another request taken as its own is recorded."
\* Literally: "CandEff(t, x, id, k) is the effect on tbl, cq, hist, from
\* table t."
CandEff(t, x, id, k) ==
    LET q == cq.rq
        mine == /\ q # NoQ /\ q.c = x /\ ~\E r \in t.rel : r.id = id
                /\ \/ q.ph = "cl"
                   \/ /\ q.ph = "bg" /\ (~q.bd \/ q.tk = id)
                      /\ \E r \in t.rq : r.id = q.tk
        other == k = "e" /\ \E r \in t.rq : r.id = id /\ r.o = "C"
    IN CASE ~mine /\ other -> /\ tbl' = Free(Ended(t, id), x, "C")
                             /\ UNCHANGED <<cq, hist>>
         [] ~mine -> tbl' = t /\ UNCHANGED <<cq, hist>>
         [] k = "b" -> /\ cq' = [cq EXCEPT !.rq.got = TRUE]
                       /\ hist' = [hist EXCEPT !.cfor = @ \/ id # q.tk]
                       /\ tbl' = t
         [] OTHER -> /\ tbl' = DiscT(Ended(t, q.tk), q)
                     /\ cq' = [cq EXCEPT !.rq = NoQ,
                                         !.fe = @ + IF q.got THEN 1 ELSE 0]
                     /\ hist' = [hist EXCEPT !.cfor = @ \/ id # q.tk]

\* In English: "A batch event is current: the batch runs, the ID is its
\* primary or shadow, and the request is still in the table."
\* Literally: "Cur(t, m, id) by that conjunction."
Cur(t, m, id) == m.on /\ id \in {m.tk, m.shk} /\ id # 0 /\ \E r \in t.rq : r.id = id

\* In English: "The blocks a flush applies: the count, the hashes now on
\* the chain at this generation, and whether one was already there or is
\* inserted twice (the fork's, hash 0, are not tracked)."
\* Literally: "Apply(a, ins) is a with held emptied, n raised and ap
\* extended; Twice(a, ins) is the duplicate check."
Apply(a, ins) == [a EXCEPT !.held = {}, !.n = @ + Cardinality(ins),
                           !.ap = @ \cup {[h |-> b.h, g |-> b.g] : b \in {c \in ins : c.h # 0}}]
Twice(a, ins) ==
    \E b \in ins : b.h # 0 /\ ([h |-> b.h, g |-> b.g] \in a.ap
                              \/ \E c \in ins : c # b /\ c.h = b.h /\ c.g = b.g)

\* In English: "BatchDone on the batch. The shadow's end only ends the
\* shadow [B9]. The primary's ends the batch: the queued blocks are
\* flushed, the claims end, the headers are drained if blocks were applied
\* (else a resync is owed), and a continuation is scheduled if headers
\* remain and the batch is not sealed. The inserted blocks are checked:
\* none from another batch, none from an older generation, none twice."
\* Literally: "Done(t, m, a, id) is the record of the new table, batch,
\* blocks, flags and resyncs."
Done(t, m, a, id) ==
    IF id = m.shk
    THEN [t |-> Free(Ended(t, id), m.sh, "B"),
          m |-> [m EXCEPT !.sh = None, !.shk = 0], a |-> a,
          fo |-> FALSE, sg |-> FALSE, rs |-> 0, du |-> FALSE]
    ELSE LET ins == Ins(a, {m.tk, m.shk})
             applied == ins # {}
             hq == IF applied THEN 0 ELSE m.hq
         IN [t |-> TearT(Ended(t, id), m),
             m |-> [TearM(m, FALSE) EXCEPT !.hq = hq, !.cont = hq > 0 /\ ~m.sealed],
             a |-> Apply(a, ins),
             fo |-> \E b \in ins : b.tk \notin {m.tk, m.shk},
             sg |-> \E b \in ins : b.g # a.gen,
             rs |-> IF applied THEN 0 ELSE 1,
             du |-> Twice(a, ins)]

\* In English: "Hold a block, unless a copy with its hash and generation is
\* already held for the same batch (tickets T)."
\* Literally: "Hold(a, id, g, h, T) is a with [tk, g, h] added to held
\* unless some held block of a ticket in T has the same h and g."
Hold(a, id, g, h, T) ==
    IF h # 0 /\ \E b \in a.held : b.h = h /\ b.g = g /\ b.tk \in T
    THEN a
    ELSE [a EXCEPT !.held = @ \cup {[tk |-> id, g |-> g, h |-> h]}]

\* In English: "Re-arm a request's deadline (Extend)."
\* Literally: "Ext(t, id) is t with id's request at dl "on"."
Ext(t, id) == [t EXCEPT !.rq = {IF r.id = id THEN [r EXCEPT !.dl = "on"] ELSE r : r \in @}]

\* In English: "One BF hold: route by B3; the candidate's event is handled
\* there; a block of the current batch goes on to verification with BF
\* released; BatchDone runs there."
\* Literally: "SubBase: sub at "sr", BF free; by the route."
SubBase ==
    /\ pc["sub"] = "sr" /\ hold = None
    /\ LET a0 == arg["sub"]
           cur == Cur(tbl, pm, a0.id)
           d == Done(tbl, pm, ar, a0.id)
       IN CASE C5(a0.c, a0.id) = "C" ->
                 /\ CandEff(tbl, a0.c, a0.id, a0.k)
                 /\ GoHome("sub")
                 /\ UNCHANGED <<pm, ar, cap, env>>
            [] ~cur ->
                 /\ GoHome("sub") /\ UNCHANGED <<tbl, pm, cq, ar, cap, env, hist>>
            [] a0.k = "b" ->
                 /\ arg' = [arg EXCEPT !["sub"].g = ar.gen]
                 /\ Go("sub", "sd") /\ UNCHANGED <<tbl, pm, cq, ar, cap, env, hist>>
            [] OTHER ->
                 /\ PSet(d.t, d.m, [hist EXCEPT !.foreign = @ \/ d.fo,
                                                !.stale = @ \/ d.sg,
                                                !.dup = @ \/ d.du])
                 /\ ar' = d.a /\ env' = [env EXCEPT !.rsy = @ + d.rs]
                 /\ GoHome("sub") /\ UNCHANGED cq
    /\ UNCHANGED <<hold, srv, up>>

\* In English: "[B7]: verification with BF released, then the block is
\* queued under BF only if its batch is still current."
\* Literally: "SubVerify: sub at "sd": "se". SubQueue: sub at "se", BF
\* free: if current, the block held, got and the deadline re-armed; home."
SubVerify ==
    /\ pc["sub"] = "sd" /\ Go("sub", "se")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>
SubQueue ==
    /\ pc["sub"] = "se" /\ hold = None
    /\ LET cur == Cur(tbl, pm, arg["sub"].id) IN
       /\ PSet(IF cur THEN Ext(tbl, arg["sub"].id) ELSE tbl,
               IF cur THEN [pm EXCEPT !.got = TRUE] ELSE pm, hist)
       /\ ar' = IF cur THEN Hold(ar, arg["sub"].id, arg["sub"].g, arg["sub"].h, {pm.tk, pm.shk})
                ELSE ar
    /\ GoHome("sub")
    /\ UNCHANGED <<hold, cq, srv, up, env>>

-----------------------------------------------------------------------------
\* Intake's other calls

\* In English: "A header range is queued (at most MaxRange in all) and
\* Fetch is called if no batch runs or is pending, on some open
\* connection (the selection)."
\* Literally: "InHdr: in idle, ranges remain, no range queued; hq set; if
\* the batch is idle in goes to "fa" with an open x, else stays home."
InHdr ==
    /\ pc["in"] = "idle" /\ env.rng < MaxRange /\ pm.hq = 0 /\ hold = None
    /\ env' = [env EXCEPT !.rng = @ + 1]
    /\ pm' = [pm EXCEPT !.hq = 1]
    /\ IF ~pm.on /\ ~pm.cont /\ \E x \in Conns : up[x]
       THEN \E x \in {y \in Conns : up[y]} :
              /\ arg' = [arg EXCEPT !["in"].c = x]
              /\ Go("in", "fa")
       ELSE UNCHANGED <<pc, arg>>
    /\ UNCHANGED <<hold, tbl, cq, ar, cap, srv, up, hist>>

\* In English: "A closed connection's handler, intake lock held, one BF
\* hold: the candidate on x discarded, every request and claim on x gone,
\* the batch on x torn down with a retry, a shadow on x dropped."
\* Literally: "PumpFg(x, t, m, a) and CandFg(x, t, q) give the effects;
\* InForget(x) applies both."
PumpFg(x, t, m, a) ==
    LET t0 == [t EXCEPT !.zom = {z \in @ : z.c # x}]
        t1 == [Drop(t0, OnConn(t0, x)) EXCEPT !.cl[x] = "N", !.zom = {z \in @ : z.c # x}]
    IN CASE m.on /\ m.c = x ->
              [t |-> TearT(t1, m), m |-> TearM(m, TRUE), a |-> [a EXCEPT !.held = {}]]
         [] m.on /\ m.sh = x ->
              [t |-> t1, m |-> [m EXCEPT !.sh = None, !.shk = 0], a |-> a]
         [] OTHER -> [t |-> t1, m |-> m, a |-> a]
CandFg(x, t, q) == IF q # NoQ /\ q.c = x THEN DiscT(t, q) ELSE t

\* Literally: "InForget(x): in idle, x awaiting its handler, BF free; x
\* leaves fg; both effects in this step."
InForget(x) ==
    /\ pc["in"] = "idle" /\ x \in env.fg /\ hold = None
    /\ env' = [env EXCEPT !.fg = @ \ {x}]
    /\ LET s == PumpFg(x, CandFg(x, tbl, cq.rq), pm, ar) IN
       /\ PSet(s.t, s.m, hist) /\ ar' = s.a
       /\ cq' = IF QMine(x) THEN [cq EXCEPT !.rq = NoQ] ELSE cq
    /\ UNCHANGED <<pc, arg, hold, srv, up>>

\* In English: "A fetched fork is taken and switched to [B8]: the worker
\* takes it; the rollback to its ancestor bumps the generation and the
\* reset drops the batch and the header queue (one hold); then Install,
\* one hold across two buffer calls: Replace with the fork's blocks, then
\* Flush at the current generation. BF is held across both, so no block is
\* queued between them. Nothing checks Close (35.20 #3, 35.21: the
\* differences the Base*Bug probes show)."
\* Literally: "InTake: in idle, ForkOn, a fork parked: fe lowered, "ia".
\* InReset: "ia", BF free: gen raised, the batch and queue cleared, rbClose
\* records closed, ck records closed, "ib". InReplace: "ib", BF free: held
\* is the fork's block, instLate records ck, BF held, "ic". InFlush: "ic":
\* Ins inserted, mixed recorded, BF released, home."
InTake ==
    /\ ForkOn /\ pc["in"] = "idle" /\ cq.fe > 0
    /\ cq' = [cq EXCEPT !.fe = @ - 1]
    /\ Go("in", "ia")
    /\ UNCHANGED <<arg, hold, tbl, pm, ar, cap, srv, up, env, hist>>
InReset ==
    /\ pc["in"] = "ia" /\ hold = None
    /\ LET t1 == IF pm.on THEN TearT(tbl, pm) ELSE tbl
       IN /\ PSet(t1, [TearM(pm, FALSE) EXCEPT !.hq = 0, !.cont = FALSE],
                  [hist EXCEPT !.rbClose = @ \/ cq.closed])
          /\ ar' = [ar EXCEPT !.held = {}, !.gen = @ + 1]
    /\ arg' = [arg EXCEPT !["in"].ck = cq.closed]
    /\ Go("in", "ib")
    /\ UNCHANGED <<cq, hold, srv, up, env>>
InReplace ==
    /\ pc["in"] = "ib" /\ hold = None
    /\ ar' = [ar EXCEPT !.held = {[tk |-> 0, g |-> ar.gen, h |-> 0]}]
    /\ hold' = "in"
    /\ hist' = [hist EXCEPT !.instLate = @ \/ arg["in"].ck]
    /\ Go("in", "ic")
    /\ UNCHANGED <<arg, tbl, pm, cq, cap, srv, up, env>>
InFlush ==
    /\ pc["in"] = "ic"
    /\ LET ins == Ins(ar, {0}) IN
       /\ ar' = [ar EXCEPT !.held = {}, !.n = @ + Cardinality(ins)]
       /\ hist' = [hist EXCEPT !.mixed = @ \/ \E b \in ins : b.tk # 0]
    /\ hold' = None
    /\ GoHome("in")
    /\ UNCHANGED <<tbl, pm, cq, cap, srv, up, env>>

-----------------------------------------------------------------------------
\* The capacity waiter [35.4 item 3]

\* In English: "The reading a caller gets: the batch state under BF."
\* Literally: "Rd is Snap(pm)."
Rd == Snap(pm)

\* In English: "Observe: need not wait, admitted (done); otherwise keep
\* the end count and wait."
\* Literally: "WtObs: wt idle, BF free; done if Rd.i, else e saved and
\* "cw"."
WtObs ==
    /\ pc["wt"] = "idle" /\ hold = None
    /\ IF Rd.i THEN Go("wt", "done") /\ UNCHANGED arg
       ELSE /\ arg' = [arg EXCEPT !["wt"].e = Rd.e] /\ Go("wt", "cw")
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "Await: the end count moved since the caller saw it: return
\* and observe again; else park. A broadcast re-checks."
\* Literally: "WtAwait: wt at "cw"; "idle" if Rd.e differs from the saved
\* count, else "pk". WtWake: wt at "pk" and bc: bc cleared, "cw"."
WtAwait ==
    /\ pc["wt"] = "cw"
    /\ Go("wt", IF Rd.e # arg["wt"].e THEN "idle" ELSE "pk")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>
WtWake ==
    /\ pc["wt"] = "pk" /\ cap.bc
    /\ cap' = [cap EXCEPT !.bc = FALSE]
    /\ Go("wt", "cw")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, srv, up, env, hist>>

\* In English: "The caller's context ends: its connection closed (the
\* chain-sync client of a closed connection returns)."
\* Literally: "WtCancel: wt at "cw" or "pk" and some connection is down;
\* wt is done."
WtCancel ==
    /\ pc["wt"] \in {"cw", "pk"} /\ \E x \in Conns : ~up[x]
    /\ Go("wt", "done")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

-----------------------------------------------------------------------------
\* Close

\* In English: "In one BF hold the candidate is discarded and the
\* continuation gate closed; intake and the subscriber stop; the
\* continuation goroutine is cancelled. The timer callbacks are never
\* joined."
\* Literally: "CloseB is the disjunction of the steps from "idle" to
\* "done"."
Stop(l) == pc' = [pc EXCEPT !["cl"] = l, !["in"] = "stopped", !["sub"] = "stopped"]
CloseB ==
    \/ /\ pc["cl"] = "idle" /\ hold = None
       /\ cq' = [cq EXCEPT !.rq = NoQ, !.closed = TRUE]
       /\ PSet(DiscT(tbl, cq.rq), [pm EXCEPT !.sealed = TRUE], hist)
       /\ Go("cl", "k3") /\ UNCHANGED env
    \/ /\ pc["cl"] = "k3" /\ pc["in"] = "idle" /\ pc["sub"] = "idle"
       /\ Stop("k5") /\ UNCHANGED <<tbl, pm, cq, cap, env, hist>>
    \/ /\ pc["cl"] = "k5" /\ pc["fw"] = "loop" /\ pc["dg"] = "loop"
       /\ env' = [env EXCEPT !.fwc = TRUE]
       /\ Go("cl", "done") /\ UNCHANGED <<tbl, pm, cq, cap, hist>>
CloseStep == CloseB /\ UNCHANGED <<arg, hold, ar, srv, up>>

-----------------------------------------------------------------------------
\* Environment

\* In English: "The connection manager acts on a recycle request: the
\* connection closes, its pending answers are lost, a blocked RequestRange
\* on it returns, and intake's close handler is owed (Forget). A request
\* for a connection already closed is dropped."
\* Literally: "Recycle(x): x in rcq; rcq loses x; if x is up it goes down,
\* srv[x] empties and fg gains x."
Recycle(x) ==
    /\ x \in env.rcq
    /\ IF up[x]
       THEN /\ up' = [up EXCEPT ![x] = FALSE]
            /\ srv' = [srv EXCEPT ![x] = <<>>]
            /\ env' = [env EXCEPT !.rcq = @ \ {x}, !.fg = @ \cup {x}]
       ELSE /\ env' = [env EXCEPT !.rcq = @ \ {x}]
            /\ UNCHANGED <<up, srv>>
    /\ UNCHANGED <<pc, arg, hold, tbl, pm, cq, ar, cap, hist>>

\* In English: "A deadline passes: within MaxExpire, or at any time for a
\* request whose RequestRange is blocked (a real timer always fires)."
\* (A request on a mute connection gets no such exception: each expiry
\* begins a retry with a new ticket, and the retries would not end.)
\* Literally: "Blocked(r): some goroutine is at "fk" or "qk" with r's
\* ticket. Due(r): r armed and (expiries remain or Blocked(r)); r due."
Blocked(r) == \E p \in {"in", "fw", "dg"} : pc[p] \in {"fk", "qk"} /\ arg[p].tk = r.id
DueZ(z) ==
    /\ z \in tbl.zom /\ z.dl = "on"
    /\ env.due < MaxExpire \/ Blocked(z)
    /\ tbl' = [tbl EXCEPT !.zom = (@ \ {z}) \cup {[z EXCEPT !.dl = "due"]}]
    /\ env' = [env EXCEPT !.due = @ + IF Blocked(z) THEN 0 ELSE 1]
    /\ UNCHANGED <<pc, arg, hold, pm, cq, ar, cap, srv, up, hist>>
Due(r) ==
    /\ r \in tbl.rq /\ r.dl = "on"
    /\ env.due < MaxExpire \/ Blocked(r)
    /\ tbl' = [tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "due"]}]
    /\ env' = [env EXCEPT !.due = @ + IF Blocked(r) THEN 0 ELSE 1]
    /\ UNCHANGED <<pc, arg, hold, pm, cq, ar, cap, srv, up, hist>>

-----------------------------------------------------------------------------
\* In English: "Every step goroutine p can take."
\* Literally: "Step(p) is the disjunction of p's actions."
Step(p) ==
    \/ (p \in {"in", "fw", "dg"} /\ Dispatch(p))
    \/ (p = "in" /\ (InHdr \/ (\E x \in Conns : InReq(x) \/ InForget(x))
                     \/ QFail \/ QSend \/ QUnblock \/ QBind
                     \/ InTake \/ InReset \/ InReplace \/ InFlush))
    \/ (p = "sub" /\ ((\E x \in Conns : SubTake(x)) \/ SubBase \/ SubVerify \/ SubQueue))
    \/ (p = "fw" /\ FwLoop)
    \/ (p = "wt" /\ (WtObs \/ WtAwait \/ WtWake \/ WtCancel))
    \/ (p = "cl" /\ CloseStep)

\* In English: "Every goroutine at rest."
\* Literally: "Quiet: every pc[p] is idle, loop, exit, stopped or done."
Quiet == \A p \in Procs : pc[p] \in {"idle", "loop", "exit", "stopped", "done"}

\* In English: "A step: a goroutine moves, a callback runs, a recycle or a
\* deadline happens, or (only when every goroutine rests) nothing changes,
\* so TLC reports every other stuck state as a deadlock."
\* Literally: "Next is some goroutine's step, a callback, a recycle, a
\* deadline passing, or, only when Quiet, nothing changing."
Next ==
    \/ \E p \in Procs : Step(p)
    \/ WdRun \/ CxRun \/ WdZom
    \/ \E x \in Conns : Recycle(x)
    \/ \E r \in tbl.rq : Due(r)
    \/ \E z \in tbl.zom : DueZ(z)
    \/ (Quiet /\ UNCHANGED vars)

\* In English: "Weak fairness for each goroutine, the callbacks, the
\* connection manager, and a blocked request's deadline."
\* Literally: "Fairness is weak fairness of every Step(p), of WdRun, CxRun
\* and WdZom, of each Recycle(x), and of a blocked request's deadline."
Fairness == /\ \A p \in Procs : WF_vars(Step(p))
            /\ WF_vars(WdRun) /\ WF_vars(CxRun) /\ WF_vars(WdZom)
            /\ \A x \in Conns : WF_vars(Recycle(x))
            /\ WF_vars(\E r \in tbl.rq : Blocked(r) /\ Due(r))
            /\ WF_vars(\E z \in tbl.zom : Blocked(z) /\ DueZ(z))

\* In English: "The safety and the liveness specifications."
\* Literally: "Spec is Init and always [Next]_vars; LiveSpec is Spec and
\* Fairness."
Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* Properties

\* In English: "Bounds and shapes."
\* Literally: "TypeOK: hold is a goroutine or None; every claim is N, B or
\* C; hq is 0 or 1; fe is in 0..MaxCand."
TypeOK ==
    /\ hold \in Procs \cup {None}
    /\ \A x \in Conns : tbl.cl[x] \in {"N", "B", "C"}
    /\ pm.hq \in 0..1 /\ cq.fe \in 0..MaxCand

\* In English: "OneClaimPerConn: no connection has both owners' requests
\* outstanding."
\* Literally: "OneClaimPerConn: for every x, no two requests on x have
\* different owners."
OneClaimPerConn == \A x \in Conns : ~(\E r, s \in OnConn(tbl, x) : r.o # s.o)

\* In English: "OneLiveRequest: every outstanding request belongs to a live
\* owner: a batch request to the running batch (primary or shadow) or a
\* dispatch still in flight with it; a candidate request to the requested
\* candidate or its dispatch in flight."
\* Literally: "InFlight(id): some dispatching goroutine is between its begin
\* and its bind or failure with ticket id."
InFlight(id) == \E p \in {"in", "fw", "dg"} :
                    /\ pc[p] \in {"fr", "fk", "ff", "fc", "fs", "fu", "ft", "qd", "qk", "qe", "qg"}
                    /\ id \in {arg[p].tk, arg[p].sk}
\* Literally: "OneLiveRequest: every r in rq is the running batch's primary
\* or shadow, the requested candidate's, or in flight."
OneLiveRequest ==
    \A r \in tbl.rq :
        \/ r.o = "B" /\ pm.on /\ r.id \in {pm.tk, pm.shk}
        \/ r.o = "C" /\ cq.rq # NoQ /\ cq.rq.tk = r.id
        \/ InFlight(r.id)

\* In English: "CandidatePreemptsBatch: while a candidate is requested on
\* an open connection x, no batch request is outstanding on x."
\* Literally: "CandidatePreemptsBatch: if a candidate is requested on an
\* open x, every request on x is owned by C."
CandidatePreemptsBatch ==
    cq.rq # NoQ /\ up[cq.rq.c] => \A r \in OnConn(tbl, cq.rq.c) : r.o = "C"

\* In English: "NotLostToBatch: a batch never begins over a requested
\* candidate's claim."
\* Literally: "NotLostToBatch: hist.lost is FALSE."
NotLostToBatch == ~hist.lost

\* In English: "CandOwnEvents (a probe; base fails it): the candidate takes
\* only its own request's events. An event of a request released before
\* its bind, on the candidate's connection, before the candidate's own
\* bind, passes B3's check (both IDs are unknown or zero)."
\* Literally: "CandOwnEvents: hist.cfor is FALSE."
CandOwnEvents == ~hist.cfor

\* In English: "ForgetOrder: once intake is at rest, nothing of a closed
\* connection is left: no request, claim, candidate, or batch on it
\* outside a dispatch in flight."
\* Literally: "ForgetOrder: with in at rest, for every closed x whose
\* handler ran: each request on x is in flight, the claim on x is N unless
\* one is, no candidate is on x, and a batch on x is in flight."
ForgetOrder ==
    pc["in"] \in {"idle", "stopped"} =>
        \A x \in Conns : ~up[x] /\ x \notin env.fg =>
            /\ \A r \in OnConn(tbl, x) : InFlight(r.id)
            /\ tbl.cl[x] = "N" \/ \E r \in OnConn(tbl, x) : InFlight(r.id)
            /\ cq.rq.c # x
            /\ (pm.on /\ pm.c = x) => InFlight(pm.tk)

\* In English: "ReadingWasVisible: whenever BF is free the noted reading is
\* the batch state."
\* Literally: "ReadingWasVisible: if no goroutine holds BF then cap.now =
\* Snap(pm)."
ReadingWasVisible == hold = None => cap.now = Snap(pm)

\* In English: "CallerWakes: a parked waiter with no wake pending has seen
\* the current end count. NoLostWakeup: it is not parked while the reading
\* says it need not wait."
\* Literally: "CallerWakes: if wt is parked, no broadcast is pending and BF
\* is free, the reading's end count is the one wt saw. NoLostWakeup: under
\* the same condition, the reading does not say idle."
CallerWakes ==
    CapOn /\ pc["wt"] = "pk" /\ ~cap.bc /\ hold = None => Rd.e = arg["wt"].e
NoLostWakeup == CapOn /\ pc["wt"] = "pk" /\ ~cap.bc /\ hold = None => ~Rd.i

\* In English: "AppliedOnChain: a flush inserts only blocks of the batch
\* or fork that flushes; QueueContiguous: none stamped at an older
\* generation; InstallAtomic: the install flush inserts only the fork's;
\* NoDoubleApply: no block is applied twice."
\* Literally: "AppliedOnChain: hist.foreign is FALSE; QueueContiguous:
\* hist.stale is FALSE; InstallAtomic: hist.mixed is FALSE; NoDoubleApply:
\* hist.dup is FALSE."
AppliedOnChain == ~hist.foreign
QueueContiguous == ~hist.stale
InstallAtomic == ~hist.mixed
NoDoubleApply == ~hist.dup

\* In English: "NoTimerAfterClose: no expiry is acted on after Close
\* returns (base's callbacks are never joined). NoOverflow: the retry slot
\* was free whenever needed (an abstraction check)."
\* Literally: "NoTimerAfterClose: hist.late is FALSE. NoOverflow:
\* hist.overflow is FALSE."
NoTimerAfterClose == ~hist.late
NoOverflow == ~hist.overflow

\* In English: "AltNotDraining (35.29's row, read against base): nothing of
\* an earlier request is still to arrive or in flight on the shadow's
\* connection."
\* Literally: "AltNotDraining: hist.altDrain is FALSE."
AltNotDraining == ~hist.altDrain

\* In English: "Probes of the differences from the target (base fails
\* each): NoBeginAfterClosed, no batch begins once sealed (F-C9, a direct
\* start); NoInstallAfterClosedCheck, no fork switch reset after Close
\* started reaches Install's Replace (35.21 #2); NoRollbackAfterClosed, no
\* fork switch rolls the chain back once Close has started (35.20 #3,
\* 35.21 #1)."
\* Literally: "hist.beginSealed, hist.instLate and hist.rbClose are FALSE."
NoBeginAfterClosed == ~hist.beginSealed
NoInstallAfterClosedCheck == ~hist.instLate
NoRollbackAfterClosed == ~hist.rbClose

\* In English: "Liveness: Close returns; the capacity waiter is admitted;
\* a candidate's blocked RequestRange returns, so intake comes back."
\* Literally: "CloseReturns: if CloseOn, eventually cl is done.
\* WaiterAdmitted: if CapOn, eventually wt is done. CandRequestReturns:
\* always, in at "qk" leads to in not at "qk"."
CloseReturns == CloseOn => <>(pc["cl"] = "done")
CandRequestReturns == [](pc["in"] = "qk" => <>(pc["in"] # "qk"))
WaiterAdmitted == CapOn => <>(pc["wt"] = "done")

\* In English: "Connections are interchangeable."
\* Literally: "Sym is the set of permutations of Conns."
Sym == Permutations(Conns)
=============================================================================
