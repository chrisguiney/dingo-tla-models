--------------------------- MODULE LedgerStateBlocks ---------------------------
(***************************************************************************)
(* The blocks/ decomposition of fetch.Queue (DESIGN-fetch-queue.md 35):   *)
(* requests.Table, batches.Pump with batches.Capacity, candidates.Queue    *)
(* and arrivals.Buffer, against base, where one lock (BF) guards all of    *)
(* it.                                                                     *)
(*                                                                         *)
(* No Cardano reference: Dingo's own locking (UNSOURCED). Base is read     *)
(* from the refactor at a596ccd4c (ledger/), the target from the design:   *)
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
(*                                                                         *)
(* Target (DESIGN-fetch-queue.md 35.5-35.8):                               *)
(*  [T1] requests.Table, a leaf: per connection the current claim; per    *)
(*       request its owner, bound ID and deadline; released IDs. Claim by *)
(*       Candidates lapses a Batches claim and releases its requests in   *)
(*       the same leaf hold and cancels the claim's context (35.16 #1;    *)
(*       35.10 woke the stall goroutine, LapseWake); Begin refuses a       *)
(*       lapsed claim; Owner(conn, id) routes an event before any lock.   *)
(*  [T2] the pump (lock P): Fetch is AwaitIdle with no lock, then begin   *)
(*       (reconcile, Claim, Begin), RequestRange with no lock, then bind;  *)
(*       every hold starts with reconcile and ends by publishing the       *)
(*       capacity Reading; the stall goroutine and the batch loop are the  *)
(*       pump's; the retry is a continuation on the batch loop, which at   *)
(*       rest also waits on the batch's claim context and reconciles on    *)
(*       its cancel. A direct start and Install refuse after Seal (35.16   *)
(*       #10, #11).                                                        *)
(*  [T3] the candidate queue (lock Q, never held with P): Request claims, *)
(*       waits for idle, begins (arming the deadline, 35.16 #5),          *)
(*       dispatches and binds; its expiry goroutine discards, and          *)
(*       recycles the connection while the request is unbound.            *)
(*  [T4] arrivals.Buffer: Deliver holds a block with no pump lock;         *)
(*       Replace and Flush run under the pump lock.                        *)
(*  [T5] Close: candidates.Close joins the expiry goroutine; Seal; the     *)
(*       intake and the subscriber stop; Pump.Close joins the batch loop, *)
(*       then cancels and joins the stall goroutine.                       *)
(*  [T6] the alternative (35.29; code at 4fc04b5c3: chainsync.go           *)
(*       7187-7315 dispatch, 10432-10443 PromoteShadow, fetch_deps.go      *)
(*       beginShadowRequest, requests/table.go BeginUnderCurrent): at the  *)
(*       primary's bind, one request for the same range on another peer   *)
(*       (AltRule says which); blocks deduplicated by hash; its range end *)
(*       arriving first completes the batch, and the losing primary stays  *)
(*       reserved until its own terminal event or the close. Base mode    *)
(*       keeps the earlier shadow (no promotion). 35.30: idle also means   *)
(*       no released request still undrained on the peer; a candidate's    *)
(*       claim on the alternative's peer drops only the alternative, and  *)
(*       the batch continues on its primary; the range end is matched to  *)
(*       primary or alternative by ticket (AltEndBy).                      *)
(*                                                                         *)
(* Abstractions: each lock hold is one step (nothing inside it blocks),   *)
(* except where a mutation splits one or the install holds P across       *)
(* Replace and Flush. One range of headers at a time (hq is 0 or 1); a   *)
(* request is answered by one block and its terminal event, which the     *)
(* peer queues at the RequestRange (srv). A stalled connection (stuck)     *)
(* blocks every RequestRange on it until it is recycled (Stall = "block") *)
(* or leaves every request on it unanswered ("mute"). Intake's calls      *)
(* (a header's Fetch, a candidate's Request, a close's Forget, a fork's   *)
(* reset and install) are one goroutine, "in": the intake lock serialises *)
(* them. Base's watchdog and candidate timer callbacks are atomic steps,  *)
(* not goroutines, except the inline retry, which runs on the "dg" slot.  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Conns,          \* connections, interchangeable (SYMMETRY)
    Mode,           \* "base" (one lock, BF) or "target" (35.5-35.8)
    Rank,           \* target, a Batches claim on a connection a candidate
                    \* holds: "rank" waits until the candidate's claim and
                    \* requests are gone (the correction); "idle" is K1 as
                    \* worded (granted once the connection is idle);
                    \* "symmetric" takes it at once (mutation)
    Route,          \* target: "conn" routes an unbound ID to the oldest
                    \* unbound request on the connection (K2 corrected);
                    \* "id" routes by ID only (K2 as settled)
    BeginChecks,    \* the candidate's begin re-checks its claim (FALSE: mutation)
    ReleaseOnClaim, \* Claim by Candidates releases the batch's requests
    LapseWake,      \* Claim by Candidates wakes the stall goroutine
    ClaimCtx,       \* 35.16 #1: the table cancels a lapsed claim's context;
                    \* the batch loop, at rest, selects on it beside its
                    \* wake channel and reconciles under the pump lock
    Reconcile,      \* every pump hold starts with reconcile
    TicketCheck,    \* the stall reaction ignores an expiry of a non-primary ticket
    CandArm,        \* when the candidate's deadline is armed: "bind" (base,
                    \* C8) or "begin" (35.16 #5)
    CandRecycle,    \* what the candidate's expiry recycles: "never" (base),
                    \* "unbound" (35.16 #5: only a request not bound yet),
                    \* "always" (mutation)
    CandCloseRecycle, \* correction: candidates.Close recycles the connection
                    \* of the unbound request it discards (its deadline goes
                    \* with the discard, and its expiry goroutine is joined
                    \* before intake stops)
    SealRefuses,    \* 35.16 #11: a direct start (Fetch, Refetch) refuses
                    \* after Seal (FALSE: base, F-C9)
    SwitchRefuse,   \* 35.21 #1, where a fork switch refuses once Close has
                    \* started: "none" (base: it rolls back and installs);
                    \* "check" (the preflight check refuses, and Close
                    \* stores closed under rollbackMutex, which the switch
                    \* holds from its check through its rollback); "split"
                    \* (the same check, but Close stores closed without
                    \* rollbackMutex: base's closeMu, mutation); "install"
                    \* (at Install only: mutation)
    InstallRefuses, \* Install refuses once sealed (35.16 #10, reversed by
                    \* 35.21 #2: mutation; FALSE: target and base)
    CapNote,        \* "unlock" (as designed), "mid" (a note inside the
                    \* hold), "late" (the subscriber notes after its unlock)
    FlushBy,        \* what a flush inserts of the held blocks: "ticket" (the
                    \* flushing batch's, at the current generation), "gen"
                    \* (any at the current generation: Flush(at) as
                    \* written), "none" (all: mutation)
    Shadow,         \* the bind may begin an alternative ("shadow") request
                    \* for the batch's range on a second connection
    AltRule,        \* target, which connection the alternative may take
                    \* (DESIGN-fetch-queue.md 35.29, 35.30): "idle" (35.30,
                    \* widened: no claim, no outstanding request, no released
                    \* request still undrained, and no request ended before
                    \* its bind by another request's terminal event whose
                    \* own answers are still to come; its own Batches
                    \* claim); "released" (35.30 as worded, without the
                    \* last clause: mutation); "narrow"
                    \* (35.29 as worded: no claim, no outstanding request;
                    \* mutation); "base" (the code: Claim(Batches), else
                    \* BeginUnderCurrent, which begins it under a
                    \* candidate's claim); "claim" (Claim(Batches) only,
                    \* no idle check: mutation)
    AltDedupe,      \* a block whose hash is already held is dropped: "batch"
                    \* (only against the blocks of its own batch, the
                    \* primary's and the alternative's), "buffer" (against
                    \* any held block, a torn-down batch's included:
                    \* mutation), "none" (mutation)
    AltLapse,       \* target, a candidate claims the alternative's connection
                    \* (35.30 #3): "alt" (only the alternative is dropped;
                    \* the blocks it already delivered stay the batch's);
                    \* "altdrop" (only the alternative is dropped, its
                    \* blocks with it: mutation); "batch" (the whole batch
                    \* is torn down, as base: mutation)
    AltEndBy,       \* target, how the range-end handler tells the primary's
                    \* end from the alternative's (35.30 #4): "ticket";
                    \* "conn" (by connection, a live Batches request on
                    \* either: mutation)
    Stall,          \* one connection may be stalled from the start: "none";
                    \* "block": RequestRange on it blocks until it is
                    \* recycled; "mute": RequestRange returns but the peer
                    \* never answers
    CandStall,      \* a candidate may be requested on the stalled connection
    KeepUnbound,    \* fix: a released batch request whose RequestRange has
                    \* not returned keeps its deadline, and its expiry
                    \* recycles the connection
    ForgetFirst,    \* target, a closed connection's handler: "cand"
                    \* (Queue.Forget, then Pump.Forget), "pump" (the
                    \* reverse) or "either"
    CapOn,          \* model one capacity waiter
    CloseOn,        \* the ledger's Close runs
    ForkOn,         \* a fetched fork is installed (reset, Replace, Flush)
    MaxRange,       \* header ranges intake queues, in all
    MaxCand,        \* candidate requests intake makes, in all
    MaxExpire       \* deadlines that may pass (a blocked request's always may)

None == "none"

\* In English: "The model is the target."
\* Literally: "IsTarget is Mode equal to "target"."
IsTarget == Mode = "target"

\* In English: "The goroutines: intake (its calls, serialised by the intake
\* lock), the block-fetch subscriber, the pump's stall goroutine (base: the
\* slot an inline watchdog retry runs on), the batch loop (base: the
\* continuation goroutine), the candidate queue's expiry goroutine, and,
\* when modelled, the capacity waiter and Close."
\* Literally: "Procs is the set of in, sub, dg, fw and ex, with wt if CapOn
\* and cl if CloseOn."
Procs == {"in", "sub", "dg", "fw", "ex"}
         \cup (IF CapOn THEN {"wt"} ELSE {}) \cup (IF CloseOn THEN {"cl"} ELSE {})

\* In English: "Where each goroutine rests."
\* Literally: "Home(p) is loop for dg, fw and ex, idle otherwise."
Home(p) == IF p \in {"dg", "fw", "ex"} THEN "loop" ELSE "idle"

\* In English: "Scratch: the connection and ticket a call works on, a
\* shadow's, the event in hand and its route, the expiry in hand, a stamp,
\* the end count a waiter saw, a reading the subscriber still owes, and
\* whether the fork switch in hand passed its check with Close started."
\* Literally: "NoArg is the record with every field at its empty value."
NoRd == [e |-> 0, i |-> TRUE]
NoArg == [c |-> None, tk |-> 0, c2 |-> None, sk |-> 0, id |-> 0, k |-> "",
          o |-> "", st |-> FALSE, lap |-> FALSE, z |-> FALSE, g |-> 0, e |-> 0,
          rd |-> NoRd, ck |-> FALSE, h |-> 0, s |-> ""]

\* In English: "No candidate requested."
\* Literally: "NoQ is the record with no connection, phase or ticket."
NoQ == [c |-> None, ph |-> None, tk |-> 0, bd |-> FALSE, got |-> FALSE]

VARIABLES
    pc,    \* per goroutine: where it is
    arg,   \* per goroutine: scratch
    hold,  \* the goroutine holding P (base: BF) across steps, or None
    tbl,   \* requests.Table (base: the fetch request table)
    pm,    \* the pump's batch state
    cq,    \* the candidate queue: requested slot, fetched forks, closed
    ar,    \* arrivals: held blocks, generation, blocks on the chain
    cap,   \* batches.Capacity: the reading, a broadcast pending
    srv,   \* per connection: the peer's answers not yet taken
    up,    \* per connection: open
    env,   \* environment counters and Close's cancellations
    hist   \* history flags the invariants read

vars == <<pc, arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "No history flag set."
\* Literally: "NoHist is the record with every history flag FALSE."
NoHist == [lapsed |-> FALSE, lost |-> FALSE, misroute |-> FALSE,
           foreign |-> FALSE, stale |-> FALSE, mixed |-> FALSE,
           staleExp |-> FALSE, candRcy |-> FALSE, mid |-> FALSE,
           older |-> FALSE, late |-> FALSE, overflow |-> FALSE,
           pre |-> FALSE, lapBegin |-> FALSE, beginSealed |-> FALSE,
           cfor |-> FALSE, candRet |-> FALSE, instLate |-> FALSE,
           rbClose |-> FALSE, rbDrop |-> FALSE, altBusy |-> FALSE,
           altDrain |-> FALSE, altMis |-> FALSE, dup |-> FALSE,
           promEmpty |-> FALSE, lateCur |-> FALSE, freed |-> FALSE,
           altTear |-> FALSE, altEmpty |-> FALSE]

\* In English: "The start: nothing requested, claimed, fetched or held;
\* every connection open."
\* Literally: "Init: every goroutine at home with empty scratch, no lock
\* held, an empty table and batch, no candidate, an empty buffer, an idle
\* reading, no answers queued, every connection open, the environment
\* counters at zero with stuck one connection (or none), and no flag set."
Init ==
    /\ pc = [p \in Procs |-> Home(p)]
    /\ arg = [p \in Procs |-> NoArg]
    /\ hold = None
    /\ tbl = [cl |-> [x \in Conns |-> "N"], rq |-> {}, rel |-> {},
              lap |-> FALSE, nx |-> 0, zom |-> {}, dr |-> {}, du |-> {}]
    /\ pm = [on |-> FALSE, c |-> None, tk |-> 0, sh |-> None, shk |-> 0,
             shu |-> FALSE, cont |-> FALSE, hq |-> 0, sealed |-> FALSE,
             ends |-> 0, got |-> FALSE, al |-> FALSE]
    /\ cq = [rq |-> NoQ, fe |-> 0, closed |-> FALSE]
    /\ ar = [held |-> {}, gen |-> 0, n |-> 0, ap |-> {}]
    /\ cap = [now |-> NoRd, bc |-> FALSE]
    /\ srv = [x \in Conns |-> <<>>]
    /\ up = [x \in Conns |-> TRUE]
    /\ env \in {[rng |-> 0, cand |-> 0, due |-> 0, rcq |-> {}, fg |-> {},
                 stuck |-> s, nrc |-> 0, rsy |-> 0, dgc |-> FALSE,
                 fwc |-> FALSE, exc |-> FALSE] :
                s \in IF Stall # "none" THEN Conns ELSE {None}}
    /\ hist = NoHist

-----------------------------------------------------------------------------
\* The table [T1]

\* In English: "The requests outstanding on x; x has none."
\* Literally: "OnConn(t, x) is the set of r in t.rq with r.c = x; Idle(t, x)
\* is that set empty."
OnConn(t, x) == {r \in t.rq : r.c = x}
Idle(t, x) == OnConn(t, x) = {}

\* In English: "The table tracks released requests until they drain only
\* where the alternative's idle check reads it."
\* Literally: "TrackDr: target, Shadow, AltRule "idle" or "released"."
TrackDr == IsTarget /\ Shadow /\ AltRule \in {"idle", "released"}

\* In English: "Remove the requests R ahead of their terminal events,
\* remembering each bound ID as released (an unbound one is remembered at
\* its Bind). With KeepUnbound a batch request whose dispatch has not
\* returned keeps its deadline in zom: only its expiry can still get the
\* connection recycled if that RequestRange is blocked. With TrackDr each
\* is also undrained until its terminal event is handled (dr) and, if
\* unbound, until its dispatch returns (du), or its connection is
\* forgotten (35.30 #1)."
\* Literally: "Drop(t, R) is t with R taken out of rq, [id, o] of each
\* bound r in R added to rel, and with KeepUnbound each unbound B request
\* added to zom with its deadline (an expiry already delivered to the
\* stall goroutine still finds it there)."
Drop(t, R) ==
    [t EXCEPT !.rq = @ \ R,
              !.rel = @ \cup {[id |-> r.id, o |-> r.o] : r \in {s \in R : s.bd}},
              !.zom = @ \cup IF ~KeepUnbound THEN {}
                             ELSE {[id |-> r.id, c |-> r.c, dl |-> r.dl] :
                                   r \in {s \in R : s.o = "B" /\ ~s.bd}},
              !.dr = @ \cup IF TrackDr THEN {[id |-> r.id, c |-> r.c] : r \in R} ELSE {},
              !.du = @ \cup IF TrackDr THEN {[id |-> r.id, c |-> r.c, by |-> 0] :
                                             r \in {s \in R : ~s.bd}}
                             ELSE {}]

\* In English: "A new request by o on x, with a deadline or not; rs marks a
\* losing primary kept reserved after its alternative was promoted."
\* Literally: "Begun(t, x, o, d) is t with request nx + 1 added and nx
\* raised."
NewReq(t, x, o, d) == [id |-> t.nx + 1, c |-> x, o |-> o, bd |-> FALSE,
                       dl |-> IF d THEN "on" ELSE "off", rs |-> FALSE]
Begun(t, x, o, d) == [t EXCEPT !.rq = @ \cup {NewReq(t, x, o, d)}, !.nx = @ + 1]

\* In English: "Bind ID id: mark its request bound, arming its deadline if
\* asked; a request released in the meantime is remembered as released.
\* Its dispatch has returned, so it leaves du; one that another request's
\* terminal event ended (du's by, the ID that ended it) now shows it was
\* not its own, and stays undrained (dr) until its own."
\* Literally: "Bound0(t, id, o, d): if some r in rq has r.id = id, it is
\* replaced by r with bd TRUE (and dl "on" if d); otherwise [id, o] is
\* added to rel. Bound is Bound0 after id's du entries leave, moved to dr
\* when ended by another ID."
Bound0(t, id, o, d) ==
    IF \E z \in t.zom : z.id = id
    THEN [t EXCEPT !.zom = {z \in @ : z.id # id}, !.rel = @ \cup {[id |-> id, o |-> o]}]
    ELSE IF \E r \in t.rq : r.id = id
    THEN LET r == CHOOSE r \in t.rq : r.id = id IN
         [t EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.bd = TRUE,
                                                     !.dl = IF d THEN "on" ELSE @]}]
    ELSE [t EXCEPT !.rel = @ \cup {[id |-> id, o |-> o]}]
Bound(t, id, o, d) ==
    LET U == {u \in t.du : u.id = id}
    IN Bound0([t EXCEPT !.du = @ \ U,
                        !.dr = @ \cup {[id |-> id, c |-> u.c] :
                                       u \in {v \in U : v.by # 0 /\ v.by # id}}], id, o, d)

\* In English: "End the request with ID id (its terminal event, or its
\* dispatch failed)."
\* Literally: "Ended(t, id) is t with every r of that id taken out of rq."
Ended(t, id) == [t EXCEPT !.rq = {r \in @ : r.id # id}, !.zom = {z \in @ : z.id # id},
                          !.dr = {d \in @ : d.id # id}, !.du = {u \in @ : u.id # id}]

\* In English: "The subscriber has handled event k of id: a terminal event
\* drains a released request; a released request undrained on y."
\* Literally: "Drained(t, id, k) is t with id's dr entry removed if k is
\* "e"; Undrained(t, y): some dr or du entry is on y."
Drained(t, id, k) == IF k = "e" THEN [t EXCEPT !.dr = {d \in @ : d.id # id}] ELSE t
Undrained(t, y) == \E d \in t.dr \cup t.du : d.c = y

\* In English: "Owner(conn, id) [T1]: a bound ID goes to its owner; a
\* released one to its owner, stale; otherwise (unbound or unknown) the
\* owner of the connection's oldest unbound request, else Batches. With
\* Route = "id" (K2 as settled) the fallback is always Batches."
\* (CHOOSE picks one element; each set here has at most one, or one
\* least, so the choice is forced.)
\* Literally: "OwnerOf(x, id) is a record [o, st] by those cases."
OwnerOf(x, id) ==
    LET B == {r \in tbl.rq : r.id = id /\ r.bd}
        R == {r \in tbl.rel : r.id = id}
        U == {r \in tbl.rq : r.c = x /\ ~r.bd}
    IN CASE B # {} -> [o |-> (CHOOSE r \in B : TRUE).o, st |-> FALSE]
         [] R # {} -> [o |-> (CHOOSE r \in R : TRUE).o, st |-> TRUE]
         [] Route = "conn" /\ U # {} ->
              [o |-> (CHOOSE r \in U : \A s \in U : r.id <= s.id).o, st |-> FALSE]
         [] OTHER -> [o |-> "B", st |-> FALSE]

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
\* The pump [T2]

\* In English: "The reading a capacity caller acts on: the end count, and
\* whether it need not wait (no batch, none continuing)."
\* Literally: "Snap(m) is [e |-> m.ends, i |-> ~m.on /\ ~m.cont]."
Snap(m) == [e |-> m.ends, i |-> ~m.on /\ ~m.cont]

\* In English: "Count a batch end wherever the pump turns idle (every site
\* that signals capacity today)."
\* Literally: "Bump(m) is m with ends raised if pm was not idle and m is."
Bump(m) == IF ~Snap(pm).i /\ Snap(m).i THEN [m EXCEPT !.ends = @ + 1] ELSE m

\* In English: "A claim the batch holds has lapsed: a candidate took its
\* primary connection, or (AltLapse = "batch") its alternative's. An
\* alternative begun under a candidate's claim (AltRule = "base", shu)
\* never held a Batches claim to lose. AltLapsed: the alternative's own
\* claim has lapsed."
\* Literally: "AltLapsed(t, m) is m.on, an alternative not begun under
\* another's claim, and its claim not Batches; Lapsed(t, m) is m.on and the
\* claim on m.c not Batches, or AltLapsed with AltLapse = "batch"."
AltLapsed(t, m) == m.on /\ m.sh # None /\ ~m.shu /\ t.cl[m.sh] # "B"
Lapsed(t, m) == m.on /\ (t.cl[m.c] # "B" \/ (AltLapse = "batch" /\ AltLapsed(t, m)))

\* In English: "Free x's claim if o holds it and nothing is outstanding on x
\* (endBlockfetchRequest, candidates' release: a claim ends once its
\* connection drains)."
\* Literally: "Free(t, x, o) is t with cl[x] = "N" if cl[x] = o and x is
\* idle, else t."
Free(t, x, o) == IF x # None /\ t.cl[x] = o /\ Idle(t, x) THEN [t EXCEPT !.cl[x] = "N"] ELSE t

\* In English: "Tear the batch down: its requests are released (the pump
\* abandons both tickets, whoever's claim they began under), its claims
\* end, its held blocks are dropped (Arrivals.Replace(nil)); with retry and
\* headers queued, a continuation is scheduled unless sealed."
\* Literally: "TearT(t, m) drops m's two tickets and frees their claims;
\* TearM(m, r) clears the batch and sets cont as said."
TearT(t, m) ==
    LET t1 == Drop(t, {r \in t.rq : r.id \in {m.tk, m.shk} /\ r.id # 0})
    IN [t1 EXCEPT !.cl = [x \in Conns |->
                            IF x \in {m.c, m.sh} /\ t1.cl[x] = "B" /\ Idle(t1, x)
                            THEN "N" ELSE t1.cl[x]]]
TearM(m, retry) == [m EXCEPT !.on = FALSE, !.c = None, !.tk = 0, !.sh = None,
                             !.shk = 0, !.shu = FALSE, !.got = FALSE, !.al = FALSE,
                             !.cont = @ \/ (retry /\ m.hq > 0 /\ ~m.sealed)]

\* In English: "reconcile [T2], the first act of every pump hold in the
\* target: a lapsed claim tears the batch down and clears the active
\* connection, as the candidate's own hold does in base [B4]. A lapsed
\* alternative alone (35.30 #3) is dropped: its ticket released, the
\* claim left to the candidate, the batch running on its primary; with
\* "alt" the blocks it already delivered are kept as the primary's (one
\* copy of each is held, so the primary's own may have been dropped)."
\* Literally: "Rec(t, m, a) is [t, m, a] torn down if the target
\* reconciles and Lapsed(t, m); with the alternative dropped if
\* AltLapsed(t, m); else unchanged."
Rec(t, m, a) ==
    CASE IsTarget /\ Reconcile /\ Lapsed(t, m) ->
           [t |-> TearT(t, m), m |-> TearM(m, FALSE), a |-> [a EXCEPT !.held = {}]]
      [] IsTarget /\ Reconcile /\ AltLapsed(t, m) ->
           [t |-> Drop(t, {r \in t.rq : r.id = m.shk}),
            m |-> [m EXCEPT !.sh = None, !.shk = 0, !.al = TRUE],
            a |-> IF AltLapse = "alt"
                  THEN [a EXCEPT !.held = {IF b.tk = m.shk THEN [b EXCEPT !.tk = m.tk]
                                           ELSE b : b \in @}]
                  ELSE a]
      [] OTHER -> [t |-> t, m |-> m, a |-> a]

\* In English: "This hold's reconcile tears the batch down although its
\* primary's claim is still Batches: the alternative's lapse alone did it."
\* Literally: "AltTear: target, Reconcile, Lapsed(tbl, pm) and cl[pm.c] is
\* Batches."
AltTear == IsTarget /\ Reconcile /\ Lapsed(tbl, pm) /\ tbl.cl[pm.c] = "B"

\* In English: "The end of a pump hold: the table and the batch take their
\* new values, the Reading is published (as the last act before the
\* unlock), a parked capacity waiter is woken if the end count moved, and
\* a hold that leaves a lapsed batch running is recorded."
\* Literally: "PSet(t, m, h) sets tbl to t, pm to Bump(m), cap to the
\* noted reading and hist to h with lapsed raised as said."
Noted(m1) == [now |-> Snap(m1),
              bc |-> cap.bc \/ (CapOn /\ pc["wt"] = "pk" /\ m1.ends # cap.now.e)]
PSet(t, m, h) ==
    LET m1 == Bump(m) IN
    /\ tbl' = t /\ pm' = m1 /\ cap' = Noted(m1)
    /\ hist' = [h EXCEPT !.lapsed = @ \/ (IsTarget /\ (Lapsed(t, m1) \/ AltLapsed(t, m1))),
                         !.altTear = @ \/ AltTear]

\* In English: "Whether a batch claim on x may be granted [K1]. Base: x
\* has no outstanding request [B1]. Target "rank": no request and no
\* candidate claim; "idle": no request; "symmetric": always."
\* Literally: "Grant(t, x) by those cases."
Grant(t, x) ==
    CASE ~IsTarget -> Idle(t, x)
      [] Rank = "rank" -> Idle(t, x) /\ t.cl[x] # "C"
      [] Rank = "idle" -> Idle(t, x)
      [] OTHER -> TRUE

\* In English: "Claim x for Batches: a candidate's claim on x lapses; with
\* the symmetric mutation its requests go too."
\* Literally: "ClaimB(t, x) is t with cl[x] = "B" and, if symmetric, the
\* candidate requests on x dropped."
ClaimB(t, x) ==
    LET t1 == IF IsTarget /\ Rank = "symmetric"
              THEN Drop(t, {r \in t.rq : r.c = x /\ r.o = "C"}) ELSE t
    IN [t1 EXCEPT !.cl[x] = "B"]

\* In English: "A batch begin by a continuation (fw, or base's retry slot
\* dg) is refused once sealed; a direct start by intake is too with
\* SealRefuses (35.16 #11), not in base (F-C9)."
\* Literally: "Gated(p, m) is m.sealed, and p # "in" or SealRefuses."
Gated(p, m) == m.sealed /\ (p # "in" \/ SealRefuses)

\* In English: "Which blocks a flush at the current generation inserts:
\* the flushing batch's ("ticket"), any at the generation ("gen"), or all
\* ("none")."
\* Literally: "Ins(a, T) is the subset of a.held FlushBy selects, T the
\* flushing tickets."
Ins(a, T) == CASE FlushBy = "ticket" -> {b \in a.held : b.g = a.gen /\ b.tk \in T}
               [] FlushBy = "gen" -> {b \in a.held : b.g = a.gen}
               [] OTHER -> a.held

-----------------------------------------------------------------------------
\* A batch dispatch, for p in {"in", "fw", "dg"} [T2], [B1], [B2]

\* In English: "Move p on (the scratch kept) or home (the scratch cleared)."
\* Literally: "Go(p, l) sets pc[p] to l; GoHome(p) sets pc[p] to Home(p)
\* and arg[p] to NoArg."
Go(p, l) == pc' = [pc EXCEPT ![p] = l]
GoHome(p) == /\ pc' = [pc EXCEPT ![p] = Home(p)] /\ arg' = [arg EXCEPT ![p] = NoArg]

\* In English: "The connection may be claimed now, so AwaitIdle (base: the
\* drain wait) returns."
\* Literally: "Ready(x) is Grant(tbl, x), or the symmetric mutation."
Ready(x) == Grant(tbl, x)

\* In English: "AwaitIdle with no lock: it returns once x is free; past
\* the busy limit it fails and the caller gives up on x (a continuation
\* then clears its flag in a pump hold)."
\* Literally: "DWait(p): pc[p] = "fa"; if Ready(x) p goes to "fb";
\* otherwise it may give up: home, or "fx" for a continuation."
DWait(p) ==
    /\ pc[p] = "fa"
    /\ \/ Ready(arg[p].c) /\ Go(p, "fb") /\ UNCHANGED arg
       \/ /\ ~Ready(arg[p].c)
          /\ IF p = "fw" THEN Go(p, "fx") /\ UNCHANGED arg ELSE GoHome(p)
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "The continuation gives up: clear its flag in a pump hold."
\* Literally: "DGive(p): pc[p] = "fx", P free; cont cleared, home."
DGive(p) ==
    /\ pc[p] = "fx" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar) IN
       /\ PSet(r.t, [r.m EXCEPT !.cont = FALSE], hist)
       /\ ar' = r.a
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, srv, up, env>>

\* In English: "begin, one pump hold: reconcile; nothing if a batch runs or
\* a continuation is gated by the seal; back to the wait if x cannot be
\* claimed (it was taken meanwhile); otherwise Claim and Begin with a
\* deadline, and the batch runs on x. A candidate request outstanding on x
\* at entry is recorded: the design's check.Pre on it."
\* Literally: "DBegin(p): pc[p] = "fb", P free; with r = Rec(...), by
\* cases: home; back to "fa"; or claim, begin and go to "fr"."
DBegin(p) ==
    /\ pc[p] = "fb" /\ hold = None
    /\ LET x == arg[p].c
           r == Rec(tbl, pm, ar)
           h == [hist EXCEPT !.pre = @ \/ (IsTarget /\ \E q \in r.t.rq : q.c = x /\ q.o = "C")]
           lost == cq.rq # NoQ /\ cq.rq.c = x /\ r.t.cl[x] = "C"
           t1 == Begun(ClaimB(r.t, x), x, "B", TRUE)
           id == r.t.nx + 1
       IN /\ ar' = r.a
          /\ CASE r.m.on \/ Gated(p, r.m) ->
                    /\ PSet(r.t, [r.m EXCEPT !.cont = IF p = "in" THEN @ ELSE FALSE], h)
                    /\ GoHome(p)
               [] ~Grant(r.t, x) ->
                    /\ PSet(r.t, r.m, h)
                    /\ Go(p, "fa") /\ UNCHANGED arg
               [] OTHER ->
                    /\ PSet(t1, [r.m EXCEPT !.on = TRUE, !.c = x, !.tk = id,
                                            !.sh = None, !.shk = 0, !.got = FALSE,
                                            !.cont = FALSE],
                            [h EXCEPT !.lost = @ \/ lost,
                                      !.beginSealed = @ \/ r.m.sealed])
                    /\ arg' = [arg EXCEPT ![p].tk = id,
                                           ![p].h = IF Shadow THEN env.rng ELSE 0]
                    /\ Go(p, "fr")
    /\ UNCHANGED <<hold, cq, srv, up, env>>

\* In English: "RequestRange with no lock: on a closed connection it
\* fails; on a stalled one it blocks, or returns with no answer to come;
\* otherwise the peer queues the block and the terminal event."
\* Literally: "DSend(p): pc[p] = "fr"; by cases "ff", "fk", or srv[x]
\* extended and "fc"."
\* (h: the block's hash, the range it answers, kept only with Shadow, when
\* two requests can answer one range; s: the sender, "B" a primary, "A" an
\* alternative, "C" a candidate, which only the invariants read.)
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

\* In English: "The dispatch failed (one pump hold): End the ticket; if it
\* is still the batch's primary, tear the batch down and schedule the
\* retry as a continuation."
\* Literally: "DFail(p): pc[p] = "ff", P free; the ticket ended, and the
\* batch torn down with retry if it is the primary."
DFail(p) ==
    /\ pc[p] = "ff" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar)
           k == arg[p].tk
           mine == r.m.on /\ r.m.tk = k
       IN /\ PSet(IF mine THEN TearT(Ended(r.t, k), r.m) ELSE Ended(r.t, k),
                  IF mine THEN TearM(r.m, TRUE) ELSE r.m, hist)
          /\ ar' = IF mine THEN [r.a EXCEPT !.held = {}] ELSE r.a
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, srv, up, env>>

\* In English: "Whether connection y may take the batch's alternative
\* (35.29, 35.30), on table t. Base mode and "narrow": no claim and
\* nothing outstanding. "idle" and "released": also nothing undrained
\* (TrackDr's dr and du). Taken without waiting: a busy peer is skipped.
\* "claim": wherever Claim(Batches) is granted (no claim or a Batches one, outstanding
\* requests or not); "base", that or, under a candidate's current claim,
\* BeginUnderCurrent."
\* Literally: "AltOk(t, y) by those cases."
AltOk(t, y) ==
    CASE ~IsTarget \/ AltRule = "narrow" -> Grant(t, y) /\ t.cl[y] = "N"
      [] AltRule \in {"idle", "released"} -> Grant(t, y) /\ t.cl[y] = "N" /\ ~Undrained(t, y)
      [] AltRule = "claim" -> t.cl[y] \in {"N", "B"}
      [] OTHER -> TRUE

\* In English: "Something is still to arrive on y: answers queued, the
\* subscriber holding one of y's events, a released request whose dispatch
\* has not returned, or a RequestRange on y that has not returned (one
\* that returned has queued its answers or failed; its bind may still be
\* pending with nothing left to arrive)."
\* Literally: "Draining(t, y) by that disjunction."
Draining(t, y) ==
    \/ srv[y] # <<>>
    \/ pc["sub"] # "idle" /\ arg["sub"].c = y
    \/ \E z \in t.zom : z.c = y
    \/ \E q \in {"in", "fw", "dg"} :
         \/ pc[q] \in {"fr", "fk", "qd", "qk"} /\ arg[q].c = y
         \/ pc[q] = "fs" /\ arg[q].c2 = y

\* In English: "bind, one pump hold: reconcile, then Bind (or remember the
\* ID released); with Shadow, a running batch begins one alternative
\* request for its range on another open connection that is not stalled
\* and that AltOk allows: under its own Batches claim, or (AltRule =
\* "base") under the candidate's claim it found there. Recorded: an
\* alternative issued on a busy connection, or on one still draining."
\* Literally: "DBind(p): pc[p] = "fc", P free; the ID bound; then either
\* an alternative on y is begun and p goes to "fs", or p goes home."
DBind(p) ==
    /\ pc[p] = "fc" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar)
           x == arg[p].c
           t1 == Bound(r.t, arg[p].tk, "B", FALSE)
           live == r.m.on /\ r.m.tk = arg[p].tk /\ r.m.sh = None
           Ys == {y \in Conns \ {x} : up[y] /\ y # env.stuck /\ AltOk(t1, y)}
       IN /\ ar' = r.a
          /\ IF Shadow /\ live /\ Ys # {}
             THEN \E y \in Ys :
                    LET id == t1.nx + 1
                        under == t1.cl[y] = "C"
                        o == IF under THEN "C" ELSE "B"
                    IN
                    /\ PSet(IF under THEN Begun(t1, y, "C", TRUE)
                            ELSE Begun(ClaimB(t1, y), y, "B", TRUE),
                            [r.m EXCEPT !.sh = y, !.shk = id, !.shu = under],
                            [hist EXCEPT !.altBusy = @ \/ t1.cl[y] # "N" \/ ~Idle(t1, y),
                                         !.altDrain = @ \/ Draining(t1, y)])
                    /\ arg' = [arg EXCEPT ![p].c2 = y, ![p].sk = id, ![p].o = o]
                    /\ Go(p, "fs")
             ELSE /\ PSet(t1, r.m, hist)
                  /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, srv, up, env>>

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

\* In English: "The shadow's bind, or its failure (End it and drop the
\* shadow), one pump hold each."
\* Literally: "DBindSh(p): pc[p] = "ft": the shadow ID bound, home.
\* DFailSh(p): pc[p] = "fu": the shadow ticket ended and, if it is the
\* batch's, the shadow cleared and its claim freed, home."
DBindSh(p) ==
    /\ pc[p] = "ft" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar) IN
       /\ PSet(Bound(r.t, arg[p].sk, arg[p].o, FALSE), r.m, hist)
       /\ ar' = r.a
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, srv, up, env>>
DFailSh(p) ==
    /\ pc[p] = "fu" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar)
           y == arg[p].c2
           mine == r.m.shk = arg[p].sk /\ r.m.sh = y
           t1 == Ended(r.t, arg[p].sk)
       IN /\ PSet(IF mine THEN Free(t1, y, "B") ELSE t1,
                  IF mine THEN [r.m EXCEPT !.sh = None, !.shk = 0, !.shu = FALSE]
                  ELSE r.m, hist)
          /\ ar' = r.a
    /\ GoHome(p)
    /\ UNCHANGED <<hold, cq, srv, up, env>>

\* In English: "Every step of a dispatch."
\* Literally: "Dispatch(p) is the disjunction of the dispatch steps."
Dispatch(p) ==
    \/ DWait(p) \/ DGive(p) \/ DBegin(p) \/ DSend(p) \/ DUnblock(p) \/ DFail(p)
    \/ DBind(p) \/ DSendSh(p) \/ DBindSh(p) \/ DFailSh(p)

-----------------------------------------------------------------------------
\* The batch loop [T2] (base: the continuation goroutine)

\* In English: "A pending continuation wakes the loop, which picks any
\* connection (the Selection may be stale) and dispatches; once cancelled
\* by Pump.Close at rest, it exits."
\* Literally: "FwLoop: fw at "loop"; either cont is set and fw goes to
\* "fa" with some x, or fwc is set and fw exits."
FwLoop ==
    /\ pc["fw"] = "loop"
    /\ \/ /\ pm.cont
          /\ \E x \in {y \in Conns : up[y]} : arg' = [arg EXCEPT !["fw"].c = x]
          /\ Go("fw", "fa")
       \/ /\ env.fwc /\ Go("fw", "exit") /\ UNCHANGED arg
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "35.16 #1: at rest, the batch loop also selects on the
\* batch's claim context, which the table cancels when the claim lapses;
\* on cancel it takes the pump lock and reconciles. The context stays
\* done until the batch is torn down, so the case is enabled exactly
\* while the batch runs on a lapsed claim."
\* Literally: "FwLapse: ClaimCtx and Reconcile, target, fw at "loop", P
\* free and Lapsed; one pump hold that only reconciles; fw stays at
\* loop."
FwLapse ==
    /\ ClaimCtx /\ Reconcile /\ IsTarget /\ pc["fw"] = "loop" /\ hold = None
    /\ Lapsed(tbl, pm)
    /\ LET r == Rec(tbl, pm, ar) IN PSet(r.t, r.m, hist) /\ ar' = r.a
    /\ UNCHANGED <<pc, arg, hold, cq, srv, up, env>>

-----------------------------------------------------------------------------
\* The stall goroutine [T2] and base's watchdog callback [B6]

\* In English: "AwaitExpired(Batches): a lapse notification, or a batch
\* request whose deadline passed, delivered once; cancelled, it exits."
\* Literally: "DgLoop: target, dg at "loop"; lap taken, or a due B request
\* set off and taken, going to "sa"; or dgc and dg exits."
DgLoop ==
    /\ IsTarget /\ pc["dg"] = "loop"
    /\ \/ /\ tbl.lap
          /\ tbl' = [tbl EXCEPT !.lap = FALSE]
          /\ arg' = [arg EXCEPT !["dg"].lap = TRUE]
          /\ Go("dg", "sa")
       \/ \E r \in tbl.rq :
            /\ r.o = "B" /\ r.dl = "due"
            /\ tbl' = [tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "off"]}]
            /\ arg' = [arg EXCEPT !["dg"].tk = r.id]
            /\ Go("dg", "sa")
       \/ \E z \in tbl.zom :
            /\ z.dl = "due"
            /\ tbl' = [tbl EXCEPT !.zom = (@ \ {z}) \cup {[z EXCEPT !.dl = "off"]}]
            /\ arg' = [arg EXCEPT !["dg"].tk = z.id]
            /\ Go("dg", "sa")
       \/ /\ env.dgc /\ Go("dg", "exit") /\ UNCHANGED <<tbl, arg>>
    /\ UNCHANGED <<hold, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "The stall reaction (35.8's table) on the batch, one hold:
\* a lapse is reconcile's alone; an expiry of a ticket that is not the
\* current primary changes nothing (TicketCheck); a primary not bound yet
\* (RequestRange has not returned) has its connection recycled; sealed,
\* nothing more; otherwise tear down, and retry: base inline on the dg
\* slot [B6], target as a continuation. An action on the batch for
\* another ticket's expiry is recorded."
\* Literally: "React(k, lap, t, m, a, h) is the record of the new table,
\* batch, blocks, history, the recycled connection or None, and whether
\* base retries inline."
React(k, lap, t, m, a, h) ==
    LET cur == m.on /\ k = m.tk /\ ~\E z \in t.zom : z.id = k
        acts == cur \/ (~TicketCheck /\ m.on)
        pt == {r \in t.rq : r.id = m.tk}
        unbound == pt # {} /\ ~(CHOOSE r \in pt : TRUE).bd
        h1 == [h EXCEPT !.staleExp = @ \/ ~cur]
        zc == {z.c : z \in {z \in t.zom : z.id = k}}
    IN CASE zc # {} ->
              [t |-> t, m |-> m, a |-> a, h |-> h, rc |-> CHOOSE c \in zc : TRUE,
               rt |-> FALSE]
         [] lap \/ ~acts ->
              [t |-> t, m |-> m, a |-> a, h |-> h, rc |-> None, rt |-> FALSE]
         [] unbound ->
              [t |-> t, m |-> m, a |-> a, h |-> h1, rc |-> m.c, rt |-> FALSE]
         [] m.sealed ->
              [t |-> t, m |-> m, a |-> a, h |-> h1, rc |-> None, rt |-> FALSE]
         [] OTHER ->
              [t |-> TearT(t, m), m |-> TearM(m, IsTarget),
               a |-> [a EXCEPT !.held = {}], h |-> h1, rc |-> None,
               rt |-> ~IsTarget /\ m.hq > 0]

\* In English: "A recycle request (published after the unlock)."
\* Literally: "Rcy(e, x) is e with x added to rcq and nrc raised, or e if
\* x is None."
Rcy(e, x) == IF x = None THEN e ELSE [e EXCEPT !.rcq = @ \cup {x}, !.nrc = @ + 1]

\* In English: "The target's stall goroutine runs the reaction."
\* Literally: "DgRun: target, dg at "sa", P free; React applied, home."
DgRun ==
    /\ IsTarget /\ pc["dg"] = "sa" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar)
           s == React(arg["dg"].tk, arg["dg"].lap, r.t, r.m, r.a, hist)
       IN /\ PSet(s.t, s.m, [s.h EXCEPT !.late = @ \/ (CloseOn /\ pc["cl"] = "done")])
          /\ ar' = s.a
          /\ env' = Rcy(env, s.rc)
    /\ GoHome("dg")
    /\ UNCHANGED <<hold, cq, srv, up>>

\* In English: "Base: an AfterFunc callback for a due batch request runs
\* the reaction under BF; a retry runs on the dg slot (an overflow if the
\* slot is busy, an abstraction check). Recorded as late after Close."
\* Literally: "WdRun: base, BF free, some due B request r: set off, React
\* applied; with a retry dg starts at "fb" on another connection."
WdRun ==
    /\ ~IsTarget /\ hold = None
    /\ \E r \in tbl.rq :
         /\ r.o = "B" /\ r.dl = "due"
         /\ LET t0 == [tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "off"]}]
                s == React(r.id, FALSE, t0, pm, ar,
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

\* In English: "Base with KeepUnbound: the callback for a released request
\* whose dispatch has not returned recycles its connection."
\* Literally: "WdZom: base, BF free, a due zom entry z: set off, z.c
\* recycled."
WdZom ==
    /\ ~IsTarget /\ hold = None
    /\ \E z \in tbl.zom :
         /\ z.dl = "due"
         /\ tbl' = [tbl EXCEPT !.zom = (@ \ {z}) \cup {[z EXCEPT !.dl = "off"]}]
         /\ env' = Rcy(env, z.c)
    /\ UNCHANGED <<pc, arg, hold, pm, cq, ar, cap, srv, up, hist>>

-----------------------------------------------------------------------------
\* The candidate queue [T3], base [B4]

\* In English: "Discard the requested candidate: its request (if begun) is
\* released and its claim ends once nothing is outstanding under it (an
\* alternative begun under it keeps it)."
\* Literally: "DiscT(t, q) is t with q's ticket dropped and cl[q.c] freed
\* if it is "C" and q.c is idle; t if q is NoQ."
DiscT(t, q) ==
    IF q = NoQ THEN t
    ELSE Free(Drop(t, {r \in t.rq : r.o = "C" /\ r.id = q.tk /\ q.tk # 0}), q.c, "C")

\* In English: "Request(x), intake lock held. Target, one candidates hold
\* with the table leaf: the request in flight is discarded and replaced;
\* Claim(x, Candidates) lapses a batch claim on x, releasing its requests
\* (ReleaseOnClaim) and waking the stall goroutine (LapseWake); then the
\* wait. Base, one BF hold [B4]: discard, tear the batch down if it uses
\* x, and begin."
\* Literally: "InReq(x): in idle, x open, candidate requests remain and the
\* queue is not closed; the step as said, with in at "qb" (target) or "qd"
\* (base)."
InReq(x) ==
    /\ pc["in"] = "idle" /\ up[x] /\ env.cand < MaxCand /\ ~cq.closed
    /\ CandStall \/ x # env.stuck
    /\ env' = [env EXCEPT !.cand = @ + 1]
    /\ IF IsTarget
       THEN LET t1 == DiscT(tbl, cq.rq)
                lapse == t1.cl[x] = "B"
                t2 == IF lapse /\ ReleaseOnClaim
                      THEN Drop(t1, {r \in t1.rq : r.c = x /\ r.o = "B"}) ELSE t1
            IN /\ tbl' = [t2 EXCEPT !.cl[x] = "C", !.lap = @ \/ (lapse /\ LapseWake)]
               /\ cq' = [cq EXCEPT !.rq = [NoQ EXCEPT !.c = x, !.ph = "cl"]]
               /\ arg' = [arg EXCEPT !["in"].c = x]
               /\ Go("in", "qb")
               /\ UNCHANGED <<pm, ar, cap, hist>>
       ELSE /\ hold = None
            /\ LET t1 == DiscT(tbl, cq.rq)
                   uses == pm.on /\ x \in {pm.c, pm.sh}
                   t2 == IF uses THEN TearT(t1, pm) ELSE t1
                   m == IF uses THEN TearM(pm, FALSE) ELSE pm
                   id == t2.nx + 1
               IN /\ PSet(Begun([t2 EXCEPT !.cl[x] = "C"], x, "C", CandArm = "begin"),
                          m, hist)
                  /\ ar' = IF uses THEN [ar EXCEPT !.held = {}] ELSE ar
                  /\ cq' = [cq EXCEPT !.rq = [c |-> x, ph |-> "bg", tk |-> id,
                                               bd |-> FALSE, got |-> FALSE]]
                  /\ arg' = [arg EXCEPT !["in"].c = x, !["in"].tk = id]
                  /\ Go("in", "qd")
    /\ UNCHANGED <<hold, srv, up>>

\* In English: "The candidate's AwaitIdle (no lock); past the limit it
\* fails and the candidate is discarded."
\* Literally: "QWait: in at "qb"; to "qc" if x is idle, else may go to
\* "qf"."
QWait ==
    /\ pc["in"] = "qb"
    /\ \/ Idle(tbl, arg["in"].c) /\ Go("in", "qc")
       \/ ~Idle(tbl, arg["in"].c) /\ Go("in", "qf")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "The wait failed: discard the candidate if it is still this
\* one (one candidates hold)."
\* Literally: "QFail: in at "qf"; cq.rq discarded if it is the claimed
\* one on x; home."
QMine(x) == cq.rq # NoQ /\ cq.rq.c = x
QFail ==
    /\ pc["in"] \in {"qf", "qg"}
    /\ LET x == arg["in"].c
           mine == QMine(x) /\ (pc["in"] = "qf" \/ cq.rq.tk = arg["in"].tk)
       IN /\ tbl' = IF mine THEN DiscT(Ended(tbl, arg["in"].tk), cq.rq)
                    ELSE Ended(tbl, arg["in"].tk)
          /\ cq' = IF mine THEN [cq EXCEPT !.rq = NoQ] ELSE cq
    /\ GoHome("in")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up, env, hist>>

\* In English: "The candidate's begin (one candidates hold): still the
\* requested one and its claim still current, Begin, with its deadline
\* armed if CandArm = "begin" (35.16 #5);
\* otherwise it gives up, and a claim a batch took is recorded as lost.
\* With BeginChecks FALSE (mutation) it begins regardless."
\* Literally: "QBegin: in at "qc"; ok is the check; if ok or not
\* BeginChecks, a C request begins on x and in goes to "qd"; else cq.rq
\* is discarded and in goes home."
QBegin ==
    /\ pc["in"] = "qc"
    /\ LET x == arg["in"].c
           ok == QMine(x) /\ cq.rq.ph = "cl" /\ tbl.cl[x] = "C"
           id == tbl.nx + 1
       IN IF ok \/ ~BeginChecks
          THEN /\ tbl' = Begun(tbl, x, "C", CandArm = "begin")
               /\ cq' = IF QMine(x) THEN [cq EXCEPT !.rq.ph = "bg", !.rq.tk = id]
                        ELSE cq
               /\ hist' = [hist EXCEPT !.lapBegin = @ \/ ~ok]
               /\ arg' = [arg EXCEPT !["in"].tk = id]
               /\ Go("in", "qd")
          ELSE /\ tbl' = IF QMine(x) THEN DiscT(tbl, cq.rq) ELSE tbl
               /\ cq' = IF QMine(x) THEN [cq EXCEPT !.rq = NoQ] ELSE cq
               /\ hist' = [hist EXCEPT !.lost = @ \/ (QMine(x) /\ tbl.cl[x] = "B"),
                                       !.freed = @ \/ (QMine(x) /\ tbl.cl[x] = "N" /\ up[x])]
               /\ GoHome("in")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up, env>>

\* In English: "The candidate's RequestRange (no lock), as the batch's."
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

\* In English: "The candidate's bind (one candidates hold): Bind, arming
\* its deadline (Extend) if CandArm = "bind", or remember the ID released."
\* Literally: "QBind: in at "qe"; the ID bound (with its deadline if
\* CandArm = "bind"); cq.rq.bd set if it is this ticket; home."
QBind ==
    /\ pc["in"] = "qe" /\ (IsTarget \/ hold = None)
    /\ tbl' = Bound(tbl, arg["in"].tk, "C", CandArm = "bind")
    /\ cq' = IF cq.rq.tk = arg["in"].tk /\ cq.rq # NoQ
             THEN [cq EXCEPT !.rq.bd = TRUE] ELSE cq
    /\ GoHome("in")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up, env, hist>>

\* In English: "The candidate's own deadline passed (expiry goroutine, or
\* base's timer callback under BF): a current ticket is discarded; it
\* recycles the connection never (base), only while the request is
\* unbound (35.16 #5), or always (mutation). A recycle of a bound request,
\* and one whose RequestRange has returned (intake is past "qd"/"qk" for
\* it), are recorded."
\* Literally: "XEff(t, k) is the effect on tbl, cq, env and hist of the
\* expiry of ticket k, from table t."
XEff(t, k) ==
    LET mine == cq.rq # NoQ /\ cq.rq.tk = k
        bound == mine /\ cq.rq.bd
        rc == mine /\ (CandRecycle = "always" \/ (CandRecycle = "unbound" /\ ~bound))
        ret == ~(pc["in"] \in {"qd", "qk"} /\ arg["in"].tk = k)
    IN /\ tbl' = IF mine THEN DiscT(t, cq.rq) ELSE t
       /\ cq' = IF mine THEN [cq EXCEPT !.rq = NoQ] ELSE cq
       /\ env' = Rcy(env, IF rc THEN cq.rq.c ELSE None)
       /\ hist' = [hist EXCEPT !.candRcy = @ \/ (rc /\ bound),
                               !.candRet = @ \/ (rc /\ ret),
                               !.late = @ \/ (CloseOn /\ pc["cl"] = "done")]

\* In English: "AwaitExpired(Candidates), then the reaction in one
\* candidates hold; cancelled, it exits."
\* Literally: "ExLoop: target, ex at "loop"; a due C request set off and
\* taken, or exc and exit. ExRun: ex at "xa": XEff, home."
ExLoop ==
    /\ IsTarget /\ pc["ex"] = "loop"
    /\ \/ \E r \in tbl.rq :
            /\ r.o = "C" /\ r.dl = "due"
            /\ tbl' = [tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "off"]}]
            /\ arg' = [arg EXCEPT !["ex"].tk = r.id]
            /\ Go("ex", "xa")
       \/ /\ env.exc /\ Go("ex", "exit") /\ UNCHANGED <<tbl, arg>>
    /\ UNCHANGED <<hold, pm, cq, ar, cap, srv, up, env, hist>>
ExRun ==
    /\ pc["ex"] = "xa" /\ XEff(tbl, arg["ex"].tk) /\ GoHome("ex")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up>>

\* In English: "Base: the candidate timer's callback under BF."
\* Literally: "CxRun: base, BF free, a due C request r: set off, XEff."
CxRun ==
    /\ ~IsTarget /\ hold = None
    /\ \E r \in tbl.rq :
         /\ r.o = "C" /\ r.dl = "due"
         /\ XEff([tbl EXCEPT !.rq = (@ \ {r}) \cup {[r EXCEPT !.dl = "off"]}], r.id)
    /\ UNCHANGED <<pc, arg, hold, pm, ar, cap, srv, up>>

-----------------------------------------------------------------------------
\* The block-fetch subscriber

\* In English: "The next answer on x. Target: Table.Owner routes it before
\* either lock (a leaf call), and the route is compared with base's rule
\* on the same state. Base: it is routed under BF at the next step."
\* Literally: "SubTake(x): sub idle, srv[x] non-empty; its head taken;
\* target: arg holds the route, misroute recorded if it differs from C5,
\* sub goes to "sq" or "sp"; base: sub goes to "sr"."
SubTake(x) ==
    /\ pc["sub"] = "idle" /\ srv[x] # <<>>
    /\ LET e == Head(srv[x])
           rt == OwnerOf(x, e.id)
       IN /\ srv' = [srv EXCEPT ![x] = Tail(@)]
          /\ IF IsTarget
             THEN /\ arg' = [arg EXCEPT !["sub"] = [NoArg EXCEPT !.c = x, !.id = e.id,
                                         !.k = e.k, !.o = rt.o, !.st = rt.st,
                                         !.h = e.h, !.s = e.s]]
                  /\ hist' = [hist EXCEPT !.misroute = @ \/ (~rt.st /\ rt.o # C5(x, e.id)),
                                          !.altMis = @ \/
                                            (/\ \E r \in tbl.rq : r.id = e.id
                                             /\ \/ e.s = "A" /\ rt.o = "C"
                                                \/ e.s = "C" /\ rt.o = "B")]
                  /\ Go("sub", IF rt.o = "C" THEN "sq" ELSE "sp")
             ELSE /\ arg' = [arg EXCEPT !["sub"] = [NoArg EXCEPT !.c = x, !.id = e.id,
                                                    !.k = e.k, !.h = e.h, !.s = e.s]]
                  /\ Go("sub", "sr")
                  /\ UNCHANGED hist
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, up, env>>

\* In English: "The candidate's side (its own check, B3's, request.matches):
\* a block marks bodies arrived; the terminal event ends its request and
\* its claim, and parks a fork if bodies arrived. A candidate that has
\* claimed and not begun (no ID yet) matches any event on its connection.
\* Not its own: dropped, but a terminal event of a live request routed
\* here (an alternative begun under the claim) is settled: that request
\* ends, and the claim with it once nothing is outstanding. A block of
\* another request taken as its own is recorded (foreign). With "idle", a
\* request ended before its bind stays undrained until it binds, with the
\* ID that ended it (the table cannot tell whose event it was before)."
\* Literally: "CandEff(t, x, id, k, st) is the effect on tbl, cq, hist,
\* from table t."
CandEff(t, x, id, k, st) ==
    LET q == cq.rq
        mine == /\ ~st /\ q # NoQ /\ q.c = x /\ ~\E r \in t.rel : r.id = id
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
         [] OTHER -> /\ tbl' = LET t1 == DiscT(Ended(t, q.tk), q) IN
                              IF TrackDr /\ AltRule = "idle" /\ ~q.bd /\ q.tk # 0
                              THEN [t1 EXCEPT !.du = @ \cup {[id |-> q.tk, c |-> x, by |-> id]}]
                              ELSE t1
                     /\ cq' = [cq EXCEPT !.rq = NoQ,
                                         !.fe = @ + IF q.got THEN 1 ELSE 0]
                     /\ hist' = [hist EXCEPT !.cfor = @ \/ id # q.tk]

\* In English: "A batch event is current: the batch runs, the ID is its
\* primary or shadow, and the request is still in the table."
\* Literally: "Cur(t, m, id) by that conjunction."
Cur(t, m, id) == m.on /\ id \in {m.tk, m.shk} /\ id # 0 /\ \E r \in t.rq : r.id = id

\* In English: "A range end is the batch's: by ticket, as Cur; with
\* AltEndBy = "conn", any live Batches request's end on the primary's or
\* the alternative's connection (a reserved losing primary's included)."
\* Literally: "CurE(t, m, id, c) by those cases."
CurE(t, m, id, c) ==
    IF AltEndBy = "conn"
    THEN m.on /\ c \in {m.c, m.sh} /\ \E r \in t.rq : r.id = id /\ r.o = "B"
    ELSE Cur(t, m, id)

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

\* In English: "RangeDone on the batch. The primary's end ends the batch:
\* Flush (35.5, FlushBy), the claims end, the headers are drained if
\* blocks were applied (else a resync is owed), and a continuation is
\* scheduled if headers remain and the pump is not sealed. An
\* alternative's end that arrives first (35.29) is promoted: the batch
\* completes the same way against it, its request ends, and the losing
\* primary's request stays outstanding, reserved, its claim kept, until
\* its own terminal event or the close (base mode keeps the old shadow:
\* its end only ends it). The inserted blocks are checked: none from
\* another batch, none from an older generation, none twice; a promotion
\* applies the range."
\* Literally: "Done(t, m, a, id, c) is the record of the new table, batch,
\* blocks, flags and resyncs (ae: a batch whose alternative lapsed ends on
\* its primary with nothing applied)."
Reserve(t, k) ==
    [t EXCEPT !.rq = {IF r.id = k THEN [r EXCEPT !.rs = TRUE, !.dl = "off"] ELSE r : r \in @}]
Done(t, m, a, id, c) ==
    IF id = m.shk /\ ~IsTarget
    THEN [t |-> Free(Ended(t, id), m.sh, "B"),
          m |-> [m EXCEPT !.sh = None, !.shk = 0, !.shu = FALSE], a |-> a,
          fo |-> FALSE, sg |-> FALSE, rs |-> 0, du |-> FALSE, pe |-> FALSE,
          ae |-> FALSE]
    ELSE LET ins == Ins(a, {m.tk, m.shk})
             prom == IF AltEndBy = "conn" THEN c = m.sh ELSE id = m.shk
             t1 == IF prom
                   THEN Free(Free(Reserve(Ended(t, id), m.tk), m.sh, "B"), m.c, "B")
                   ELSE TearT(Ended(t, id), m)
             applied == ins # {}
             hq == IF applied THEN 0 ELSE m.hq
         IN [t |-> t1,
             m |-> [TearM(m, FALSE) EXCEPT !.hq = hq, !.cont = hq > 0 /\ ~m.sealed],
             a |-> Apply(a, ins),
             fo |-> \E b \in ins : b.tk \notin {m.tk, m.shk},
             sg |-> \E b \in ins : b.g # a.gen,
             rs |-> IF applied THEN 0 ELSE 1,
             du |-> Twice(a, ins),
             pe |-> prom /\ ~applied,
             ae |-> ~prom /\ m.al /\ ~applied]

\* In English: "Target, the pump side, one hold: reconcile; a block of the
\* current batch goes on to Deliver with the generation as its stamp; a
\* terminal event of it is RangeDone. With CapNote = "mid" RangeDone is
\* split: the batch ends and the reading is noted inside the hold, the
\* continuation is scheduled at the next step. With "late" the reading is
\* noted after the unlock."
\* Literally: "SubPump: target, sub at "sp", P free; by k and Cur."
SubPump ==
    /\ IsTarget /\ pc["sub"] = "sp" /\ hold = None
    /\ LET a0 == arg["sub"]
           r == Rec(tbl, pm, ar)
           cur == /\ ~a0.st
                  /\ IF a0.k = "e" THEN CurE(r.t, r.m, a0.id, a0.c)
                     ELSE Cur(r.t, r.m, a0.id)
           d == Done(r.t, r.m, r.a, a0.id, a0.c)
           late == CapNote = "late"
           rsv == \E q \in r.t.rq : q.id = a0.id /\ q.rs
           h == [hist EXCEPT !.foreign = @ \/ (cur /\ d.fo),
                             !.stale = @ \/ (cur /\ d.sg),
                             !.dup = @ \/ (cur /\ a0.k = "e" /\ d.du),
                             !.promEmpty = @ \/ (cur /\ a0.k = "e" /\ d.pe),
                             !.lateCur = @ \/ (cur /\ rsv),
                             !.altEmpty = @ \/ (cur /\ a0.k = "e" /\ d.ae)]
       IN CASE ~cur ->
                 /\ PSet(Drained(IF rsv /\ a0.k = "e" THEN Free(Ended(r.t, a0.id), a0.c, "B")
                                 ELSE r.t, a0.id, a0.k), r.m, hist)
                 /\ ar' = r.a
                 /\ GoHome("sub") /\ UNCHANGED <<hold, env>>
            [] a0.k = "b" ->
                 /\ PSet(r.t, r.m, h) /\ ar' = r.a
                 /\ arg' = [arg EXCEPT !["sub"].g = r.a.gen,
                                       !["sub"].tk = IF Shadow THEN r.m.tk + r.m.shk - a0.id ELSE 0]
                 /\ Go("sub", "sd") /\ UNCHANGED <<hold, env>>
            [] CapNote = "mid" ->
                 /\ PSet(d.t, [d.m EXCEPT !.cont = FALSE], [h EXCEPT !.mid = TRUE])
                 /\ ar' = d.a /\ hold' = "sub"
                 /\ arg' = [arg EXCEPT !["sub"].lap = d.m.cont]
                 /\ env' = [env EXCEPT !.rsy = @ + d.rs]
                 /\ Go("sub", "sm")
            [] OTHER ->
                 /\ tbl' = d.t /\ pm' = Bump(d.m) /\ ar' = d.a
                 /\ hist' = [h EXCEPT !.lapsed = @ \/ Lapsed(d.t, Bump(d.m)),
                                     !.altTear = @ \/ AltTear]
                 /\ env' = [env EXCEPT !.rsy = @ + d.rs]
                 /\ IF late
                    THEN /\ cap' = cap
                         /\ arg' = [arg EXCEPT !["sub"].rd = Snap(Bump(d.m))]
                         /\ Go("sub", "sl")
                    ELSE /\ cap' = Noted(Bump(d.m))
                         /\ GoHome("sub")
                 /\ UNCHANGED hold
    /\ UNCHANGED <<cq, srv, up>>

\* In English: "Mutations of the note: the rest of a split RangeDone (the
\* continuation scheduled, noted again at the unlock); a late note that
\* may publish a reading older than one already published."
\* Literally: "SubMid: sub at "sm": cont set as saved, P released, noted.
\* SubLate: sub at "sl": cap.now set to the saved reading; older recorded
\* if it is not the current state's."
SubMid ==
    /\ pc["sub"] = "sm"
    /\ PSet(tbl, [pm EXCEPT !.cont = arg["sub"].lap], hist)
    /\ hold' = None
    /\ GoHome("sub")
    /\ UNCHANGED <<cq, ar, srv, up, env>>
SubLate ==
    /\ pc["sub"] = "sl"
    /\ cap' = [cap EXCEPT !.now = arg["sub"].rd,
                          !.bc = @ \/ (CapOn /\ pc["wt"] = "pk" /\ arg["sub"].rd.e # cap.now.e)]
    /\ hist' = [hist EXCEPT !.older = @ \/ arg["sub"].rd # Snap(pm)]
    /\ GoHome("sub")
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, srv, up, env>>

\* In English: "Target: Deliver holds the block in the buffer under the
\* arrivals lock only (no pump lock); then arrived, one pump hold:
\* reconcile, and if still current mark bodies arrived and Extend the
\* deadline. A block delivered for a batch no longer current stays held."
\* Literally: "SubDeliver: target, sub at "sd": the block added to held
\* with its stamp, "se". SubArrived: sub at "se", P free: got and the
\* deadline re-armed if current; home."
\* In English: "Hold a block, unless a copy with its hash is already held:
\* the first copy wins (Blocks.NoteHash). "batch" compares only with the
\* blocks of the same batch (tickets T); "buffer" with every held block."
\* Literally: "Hold(a, id, g, h, T) is a with [tk, g, h] added to held
\* unless some held block of the compared set has the same h and g."
Hold(a, id, g, h, T) ==
    IF /\ AltDedupe # "none" /\ h # 0
       /\ \E b \in a.held : b.h = h /\ b.g = g /\ (AltDedupe = "buffer" \/ b.tk \in T)
    THEN a
    ELSE [a EXCEPT !.held = @ \cup {[tk |-> id, g |-> g, h |-> h]}]

SubDeliver ==
    /\ IsTarget /\ pc["sub"] = "sd"
    /\ ar' = Hold(ar, arg["sub"].id, arg["sub"].g, arg["sub"].h,
                  {arg["sub"].id, arg["sub"].tk})
    /\ Go("sub", "se")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, cap, srv, up, env, hist>>

\* In English: "Re-arm a request's deadline (Extend)."
\* Literally: "Ext(t, id) is t with id's request at dl "on"."
Ext(t, id) == [t EXCEPT !.rq = {IF r.id = id THEN [r EXCEPT !.dl = "on"] ELSE r : r \in @}]

\* Literally: "SubArrived: target, sub at "se", P free; after Rec, if the
\* event is current its deadline is re-armed and got set; home."
SubArrived ==
    /\ IsTarget /\ pc["sub"] = "se" /\ hold = None
    /\ LET r == Rec(tbl, pm, ar)
           cur == Cur(r.t, r.m, arg["sub"].id)
       IN /\ PSet(IF cur THEN Ext(r.t, arg["sub"].id) ELSE r.t,
                  IF cur THEN [r.m EXCEPT !.got = TRUE] ELSE r.m, hist)
          /\ ar' = r.a
    /\ GoHome("sub")
    /\ UNCHANGED <<hold, cq, srv, up, env>>

\* In English: "Target, the candidate side, one candidates hold."
\* Literally: "SubCand: target, sub at "sq": CandEff, home."
SubCand ==
    /\ IsTarget /\ pc["sub"] = "sq"
    /\ CandEff(Drained(tbl, arg["sub"].id, arg["sub"].k),
               arg["sub"].c, arg["sub"].id, arg["sub"].k, arg["sub"].st)
    /\ GoHome("sub")
    /\ UNCHANGED <<hold, pm, ar, cap, srv, up, env>>

\* In English: "Base, one BF hold: route by B3; the candidate's event is
\* handled there; a block of the current batch goes on to verification
\* with BF released; RangeDone runs there."
\* Literally: "SubBase: base, sub at "sr", BF free; by the route."
SubBase ==
    /\ ~IsTarget /\ pc["sub"] = "sr" /\ hold = None
    /\ LET a0 == arg["sub"]
           cur == Cur(tbl, pm, a0.id)
           d == Done(tbl, pm, ar, a0.id, a0.c)
       IN CASE C5(a0.c, a0.id) = "C" ->
                 /\ CandEff(tbl, a0.c, a0.id, a0.k, FALSE)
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

\* In English: "Base [B7]: verification with BF released, then the block is
\* queued under BF only if its batch is still current."
\* Literally: "SubVerify: base, sub at "sd": "se". SubQueue: base, sub at
\* "se", BF free: if current, the block held, got and the deadline
\* re-armed; home."
SubVerify ==
    /\ ~IsTarget /\ pc["sub"] = "sd" /\ Go("sub", "se")
    /\ UNCHANGED <<arg, hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>
SubQueue ==
    /\ ~IsTarget /\ pc["sub"] = "se" /\ hold = None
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
\* connection (the Selection)."
\* Literally: "InHdr: in idle, ranges remain, no range queued; hq set; if
\* the pump is idle in goes to "fa" with an open x, else stays home."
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

\* In English: "A closed connection's handler [35.8], intake lock held.
\* Target: Pump.Forget (reconcile; Table.Forget(x): every request and
\* claim on x; the batch or its shadow on x dropped) and Queue.Forget (the
\* candidate on x discarded), as two holds in either order (ForgetOrder).
\* Base: both in one BF hold."
\* Literally: "PumpFg(x, t, m, a) and CandFg(x, t, q) give the effects;
\* InForget(x) starts it, InForget2 finishes the target's second hold."
PumpFg(x, t, m, a) ==
    LET t0 == [t EXCEPT !.zom = {z \in @ : z.c # x}]
        t1 == [Drop(t0, OnConn(t0, x)) EXCEPT !.cl[x] = "N", !.zom = {z \in @ : z.c # x},
                                              !.dr = {d \in @ : d.c # x},
                                              !.du = {u \in @ : u.c # x}]
    IN CASE m.on /\ m.c = x ->
              [t |-> TearT(t1, m), m |-> TearM(m, TRUE), a |-> [a EXCEPT !.held = {}]]
         [] m.on /\ m.sh = x ->
              [t |-> t1, m |-> [m EXCEPT !.sh = None, !.shk = 0, !.shu = FALSE], a |-> a]
         [] OTHER -> [t |-> t1, m |-> m, a |-> a]
CandFg(x, t, q) == IF q # NoQ /\ q.c = x THEN DiscT(t, q) ELSE t

\* Literally: "InForget(x): in idle, x awaiting its handler, P free; x
\* leaves fg; target: Pump.Forget then "gq", or Queue.Forget then "gp", as
\* ForgetFirst allows; base: both in this step."
InForget(x) ==
    /\ pc["in"] = "idle" /\ x \in env.fg /\ hold = None
    /\ env' = [env EXCEPT !.fg = @ \ {x}]
    /\ arg' = IF IsTarget THEN [arg EXCEPT !["in"].c = x] ELSE arg
    /\ IF IsTarget
       THEN \/ /\ ForgetFirst # "cand"
               /\ LET r == Rec(tbl, pm, ar)
                      s == PumpFg(x, r.t, r.m, r.a)
                  IN PSet(s.t, s.m, hist) /\ ar' = s.a
               /\ Go("in", "gq") /\ UNCHANGED cq
            \/ /\ ForgetFirst # "pump"
               /\ tbl' = CandFg(x, tbl, cq.rq)
               /\ cq' = IF QMine(x) THEN [cq EXCEPT !.rq = NoQ] ELSE cq
               /\ Go("in", "gp") /\ UNCHANGED <<pm, ar, cap, hist>>
       ELSE LET s == PumpFg(x, CandFg(x, tbl, cq.rq), pm, ar) IN
            /\ PSet(s.t, s.m, hist) /\ ar' = s.a
            /\ cq' = IF QMine(x) THEN [cq EXCEPT !.rq = NoQ] ELSE cq
            /\ UNCHANGED pc
    /\ UNCHANGED <<hold, srv, up>>
\* Literally: "InForget2: in at "gp" (Pump.Forget, P free) or "gq"
\* (Queue.Forget); the other half; home."
InForget2 ==
    /\ pc["in"] \in {"gp", "gq"}
    /\ LET x == arg["in"].c IN
       IF pc["in"] = "gp"
       THEN /\ hold = None
            /\ LET r == Rec(tbl, pm, ar)
                   s == PumpFg(x, r.t, r.m, r.a)
               IN PSet(s.t, s.m, hist) /\ ar' = s.a
            /\ UNCHANGED cq
       ELSE /\ tbl' = CandFg(x, tbl, cq.rq)
            /\ cq' = IF QMine(x) THEN [cq EXCEPT !.rq = NoQ] ELSE cq
            /\ UNCHANGED <<pm, ar, cap, hist>>
    /\ GoHome("in")
    /\ UNCHANGED <<hold, srv, up, env>>

\* In English: "A fetched fork is taken and switched to [B8, 35.8]: the
\* worker takes it and validates it; the freshness check; the rollback to
\* its ancestor bumps the generation and Pump.Reset drops the batch and the
\* header queue (one hold); then Install, one hold across two buffer
\* calls: Replace with the fork's blocks, then Flush at the current
\* generation. Base holds BF across both, so no block is queued between
\* them; the target's Deliver takes no pump lock. Close having started
\* (cq.closed, set by Close's first step in both modes) counts as stale
\* at the check with "check" or "split" (35.21 #1); from the check to the
\* end of the rollback the switch holds rollbackMutex. A switch that
\* passed its check installs even once sealed (35.21 #2) unless
\* InstallRefuses. A refused Install leaves the chain rolled back without
\* the fork."
\* Literally: "InTake: in idle, ForkOn, a fork parked: fe lowered, "ia".
\* InCheck ("check" or "split"): "ia": home if closed, else "ir".
\* InReset: "ir" (or "ia" without a check), P free: gen raised, the batch
\* and queue cleared, rbClose records closed, ck records closed where
\* nothing checked it, "ib". InReplace: "ib", P free: home with rbDrop if
\* refused, else held is the fork's block, instLate records ck, P held,
\* "ic". InFlush: "ic": Ins inserted, mixed recorded, P released, home."
Checked == SwitchRefuse \in {"check", "split"}
InTake ==
    /\ ForkOn /\ pc["in"] = "idle" /\ cq.fe > 0
    /\ cq' = [cq EXCEPT !.fe = @ - 1]
    /\ Go("in", "ia")
    /\ UNCHANGED <<arg, hold, tbl, pm, ar, cap, srv, up, env, hist>>
InCheck ==
    /\ Checked /\ pc["in"] = "ia"
    /\ IF cq.closed THEN GoHome("in") ELSE Go("in", "ir") /\ UNCHANGED arg
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>
InReset ==
    /\ pc["in"] = IF Checked THEN "ir" ELSE "ia"
    /\ hold = None
    /\ LET r == Rec(tbl, pm, ar)
           t1 == IF r.m.on THEN TearT(r.t, r.m) ELSE r.t
       IN /\ PSet(t1, [TearM(r.m, FALSE) EXCEPT !.hq = 0, !.cont = FALSE],
                  [hist EXCEPT !.rbClose = @ \/ cq.closed])
          /\ ar' = [r.a EXCEPT !.held = {}, !.gen = @ + 1]
    /\ arg' = IF Checked THEN arg ELSE [arg EXCEPT !["in"].ck = cq.closed]
    /\ Go("in", "ib")
    /\ UNCHANGED <<cq, hold, srv, up, env>>
InReplace ==
    /\ pc["in"] = "ib" /\ hold = None
    /\ IF (InstallRefuses /\ pm.sealed) \/ (SwitchRefuse = "install" /\ cq.closed)
       THEN /\ GoHome("in")
            /\ hist' = [hist EXCEPT !.rbDrop = TRUE]
            /\ UNCHANGED <<ar, hold>>
       ELSE /\ ar' = [ar EXCEPT !.held = {[tk |-> 0, g |-> ar.gen, h |-> 0]}]
            /\ hold' = "in"
            /\ hist' = [hist EXCEPT !.instLate = @ \/ arg["in"].ck]
            /\ Go("in", "ic") /\ UNCHANGED arg
    /\ UNCHANGED <<tbl, pm, cq, cap, srv, up, env>>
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

\* In English: "The reading a caller gets: the published one (target, the
\* capacity leaf) or the batch state under BF (base)."
\* Literally: "Rd is cap.now if IsTarget, else Snap(pm)."
Rd == IF IsTarget THEN cap.now ELSE Snap(pm)

\* In English: "Observe: need not wait, admitted (done); otherwise keep
\* the end count and wait."
\* Literally: "WtObs: wt idle (base: BF free); done if Rd.i, else e saved
\* and "cw"."
WtObs ==
    /\ pc["wt"] = "idle" /\ (IsTarget \/ hold = None)
    /\ IF Rd.i THEN Go("wt", "done") /\ UNCHANGED arg
       ELSE /\ arg' = [arg EXCEPT !["wt"].e = Rd.e] /\ Go("wt", "cw")
    /\ UNCHANGED <<hold, tbl, pm, cq, ar, cap, srv, up, env, hist>>

\* In English: "Await: under the leaf, the end count moved since the
\* caller saw it: return and observe again; else park. A broadcast
\* re-checks."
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
\* Close [T5]

\* In English: "A fork switch holds rollbackMutex from its check through
\* its rollback; with "check", Close stores closed under it (35.21 #1)."
\* Literally: "RollbackHeld: in is at "ir"."
RollbackHeld == pc["in"] = "ir"

\* In English: "Target: candidates.Close (discard the request in flight,
\* drop the untaken forks, closed, stored under rollbackMutex with
\* "check") and the cancel of its expiry goroutine,
\* then its join; Seal (a flag, one pump hold); intake and the subscriber
\* stop once at rest; Pump.Close cancels the batch loop and joins it, then
\* cancels the stall goroutine and joins it. Base: in one BF hold the
\* candidate is discarded and the continuation gate closed; intake and the
\* subscriber stop; the continuation goroutine is joined. Base's timer
\* callbacks are never joined."
\* Literally: "CloseT and CloseB are the disjunctions of the steps from
\* "idle" to "done"."
Stop(l) == pc' = [pc EXCEPT !["cl"] = l, !["in"] = "stopped", !["sub"] = "stopped"]
CloseT ==
    /\ IsTarget
    /\ \/ /\ pc["cl"] = "idle"
          /\ SwitchRefuse = "check" => ~RollbackHeld
          /\ tbl' = DiscT(tbl, cq.rq)
          /\ cq' = [rq |-> NoQ, fe |-> 0, closed |-> TRUE]
          /\ env' = Rcy([env EXCEPT !.exc = TRUE],
                        IF CandCloseRecycle /\ cq.rq # NoQ /\ cq.rq.ph = "bg" /\ ~cq.rq.bd
                        THEN cq.rq.c ELSE None)
          /\ Go("cl", "k1") /\ UNCHANGED <<pm, cap, hist, ar>>
       \/ /\ pc["cl"] = "k1" /\ pc["ex"] = "exit" /\ hold = None
          /\ LET r == Rec(tbl, pm, ar) IN
             /\ PSet(r.t, [r.m EXCEPT !.sealed = TRUE], hist)
             /\ ar' = r.a
          /\ Go("cl", "k3") /\ UNCHANGED <<cq, env>>
       \/ /\ pc["cl"] = "k3" /\ pc["in"] = "idle" /\ pc["sub"] = "idle"
          /\ Stop("k4") /\ UNCHANGED <<tbl, pm, cq, cap, env, hist, ar>>
       \/ /\ pc["cl"] = "k4"
          /\ env' = [env EXCEPT !.fwc = TRUE]
          /\ Go("cl", "k5") /\ UNCHANGED <<tbl, pm, cq, cap, hist, ar>>
       \/ /\ pc["cl"] = "k5" /\ pc["fw"] = "exit"
          /\ env' = [env EXCEPT !.dgc = TRUE]
          /\ Go("cl", "k6") /\ UNCHANGED <<tbl, pm, cq, cap, hist, ar>>
       \/ /\ pc["cl"] = "k6" /\ pc["dg"] = "exit"
          /\ Go("cl", "done") /\ UNCHANGED <<tbl, pm, cq, cap, env, hist, ar>>
    /\ UNCHANGED <<arg, hold, srv, up>>
CloseB ==
    /\ ~IsTarget
    /\ \/ /\ pc["cl"] = "idle" /\ hold = None
          /\ cq' = [cq EXCEPT !.rq = NoQ, !.closed = TRUE]
          /\ PSet(DiscT(tbl, cq.rq), [pm EXCEPT !.sealed = TRUE], hist)
          /\ Go("cl", "k3") /\ UNCHANGED env
       \/ /\ pc["cl"] = "k3" /\ pc["in"] = "idle" /\ pc["sub"] = "idle"
          /\ Stop("k5") /\ UNCHANGED <<tbl, pm, cq, cap, env, hist>>
       \/ /\ pc["cl"] = "k5" /\ pc["fw"] = "loop" /\ pc["dg"] = "loop"
          /\ env' = [env EXCEPT !.fwc = TRUE]
          /\ Go("cl", "done") /\ UNCHANGED <<tbl, pm, cq, cap, hist>>
    /\ UNCHANGED <<arg, hold, ar, srv, up>>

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
                     \/ InForget2 \/ QWait \/ QFail \/ QBegin \/ QSend \/ QUnblock
                     \/ QBind \/ InTake \/ InCheck \/ InReset \/ InReplace
                     \/ InFlush))
    \/ (p = "sub" /\ ((\E x \in Conns : SubTake(x)) \/ SubPump \/ SubMid \/ SubLate
                      \/ SubDeliver \/ SubArrived \/ SubCand \/ SubBase \/ SubVerify
                      \/ SubQueue))
    \/ (p = "fw" /\ (FwLoop \/ FwLapse))
    \/ (p = "dg" /\ (DgLoop \/ DgRun))
    \/ (p = "ex" /\ (ExLoop \/ ExRun))
    \/ (p = "wt" /\ (WtObs \/ WtAwait \/ WtWake \/ WtCancel))
    \/ (p = "cl" /\ (CloseT \/ CloseB))

\* In English: "Every goroutine at rest."
\* Literally: "Quiet: every pc[p] is idle, loop, exit, stopped or done."
Quiet == \A p \in Procs : pc[p] \in {"idle", "loop", "exit", "stopped", "done"}

\* In English: "A step: a goroutine moves, a base callback runs, a recycle
\* or a deadline happens, or (only when every goroutine rests) nothing
\* changes, so TLC reports every other stuck state as a deadlock."
\* Literally: "Next is some goroutine's step, a base callback, a recycle, a
\* deadline passing, or, only when Quiet, nothing changing."
Next ==
    \/ \E p \in Procs : Step(p)
    \/ WdRun \/ CxRun \/ WdZom
    \/ \E x \in Conns : Recycle(x)
    \/ \E r \in tbl.rq : Due(r)
    \/ \E z \in tbl.zom : DueZ(z)
    \/ (Quiet /\ UNCHANGED vars)

\* In English: "Weak fairness for each goroutine, base's callbacks, the
\* connection manager, and a blocked request's deadline."
\* (WF_v(A): if A stays enabled it eventually happens.)
\* Literally: "Fairness is weak fairness of every Step(p), of WdRun, CxRun
\* and WdZom, of each Recycle(x), and of a blocked request's deadline."
Fairness == /\ \A p \in Procs : WF_vars(Step(p))
            /\ WF_vars(WdRun) /\ WF_vars(CxRun) /\ WF_vars(WdZom)
            /\ \A x \in Conns : WF_vars(Recycle(x))
            /\ WF_vars(\E r \in tbl.rq : Blocked(r) /\ Due(r))
            /\ WF_vars(\E z \in tbl.zom : Blocked(z) /\ DueZ(z))

\* In English: "The safety and the liveness specifications."
\* Literally: "Spec is Init and always [Next]_vars."
Spec == Init /\ [][Next]_vars
\* In English: "The safety and the liveness specifications."
\* Literally: "LiveSpec is Spec and Fairness."
LiveSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* Properties (MB1-MB4, MB7)

\* In English: "Bounds and shapes."
\* Literally: "TypeOK: hold is a goroutine or None; every claim is N, B or
\* C; hq is 0 or 1; fe is in 0..MaxCand."
TypeOK ==
    /\ hold \in Procs \cup {None}
    /\ \A x \in Conns : tbl.cl[x] \in {"N", "B", "C"}
    /\ pm.hq \in 0..1 /\ cq.fe \in 0..MaxCand

\* In English: "OneClaimPerConn: every request on a connection belongs to
\* the owner of its current claim (target), and no connection has both
\* owners' requests outstanding (both modes)."
\* Literally: "OneClaimPerConn: for every x, no two requests on x have
\* different owners, and in the target each has owner cl[x]."
OneClaimPerConn ==
    \A x \in Conns :
        /\ ~(\E r, s \in OnConn(tbl, x) : r.o # s.o)
        /\ IsTarget => \A r \in OnConn(tbl, x) : r.o = tbl.cl[x]

\* In English: "LapsedNeverBegins: no request begins under a claim that is
\* not current."
\* Literally: "LapsedNeverBegins: hist.lapBegin is FALSE."
LapsedNeverBegins == ~hist.lapBegin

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
\* or shadow, a reserved losing primary, the requested candidate's, or in
\* flight (or the target does not reconcile)."
OneLiveRequest ==
    \A r \in tbl.rq :
        \/ r.o = "B" /\ pm.on /\ r.id = pm.tk
        \/ pm.on /\ r.id = pm.shk   \* "base": under a candidate's claim
        \/ r.o = "B" /\ r.rs        \* a losing primary, reserved
        \/ r.o = "C" /\ cq.rq # NoQ /\ cq.rq.tk = r.id
        \/ InFlight(r.id)
        \/ IsTarget /\ ~Reconcile   \* a lapsed batch's requests wait for its next step

\* In English: "RouteMatchesBase: each event the target routes as live
\* reaches the side B3 gives it, on the same state (a stale route is
\* dropped by either side, as base drops it at the pump)."
\* Literally: "RouteMatchesBase: hist.misroute is FALSE."
RouteMatchesBase == ~hist.misroute

\* In English: "CandidatePreemptsBatch: while a candidate is requested on
\* an open connection x, no batch request is outstanding on x. (Between
\* Pump.Forget and Queue.Forget a batch may begin on the closed x: its
\* RequestRange fails.)"
\* Literally: "CandidatePreemptsBatch: if a candidate is requested on an
\* open x, every request on x is owned by C."
CandidatePreemptsBatch ==
    cq.rq # NoQ /\ up[cq.rq.c] => \A r \in OnConn(tbl, cq.rq.c) : r.o = "C"

\* In English: "NotLostToBatch: a batch never discards a requested
\* candidate."
\* Literally: "NotLostToBatch: hist.lost is FALSE."
NotLostToBatch == ~hist.lost

\* In English: "ClaimDoesNotWait: a candidate's AwaitIdle, while it is
\* still the requested one, finds nothing of the batch's on its
\* connection. (Once Close has discarded it, a batch may begin there and
\* the wait runs on until the begin's check drops it.)"
\* Literally: "ClaimDoesNotWait: if in is at "qb" and the candidate is still
\* the requested one, no request on its connection is owned by B."
ClaimDoesNotWait ==
    pc["in"] = "qb" /\ QMine(arg["in"].c) =>
        \A r \in OnConn(tbl, arg["in"].c) : r.o # "B"

\* In English: "ReleasedIsStale: an event of a request released after its
\* bind is stale on either side: the route marks it, the pump's current
\* check needs the request in the table, the candidate's own check (B3)
\* refuses a released ID."
\* Literally: "ReleasedIsStale: if sub is at "sp" with an ID in rel, the
\* event is not current."
ReleasedIsStale ==
    (pc["sub"] = "sp" /\ \E r \in tbl.rel : r.id = arg["sub"].id)
        => ~Cur(tbl, pm, arg["sub"].id)

\* In English: "CandOwnEvents (a probe; both modes fail it): the candidate
\* takes only its own request's events. An event of a request released
\* before its bind, on the candidate's connection, before the candidate's
\* own bind, passes B3's check (both IDs are unknown or zero)."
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

\* In English: "NoStepOnLapsedClaim: no pump hold ends with the batch
\* still running on a lapsed claim."
\* Literally: "NoStepOnLapsedClaim: hist.lapsed is FALSE."
NoStepOnLapsedClaim == ~hist.lapsed

\* In English: "LapseSeen: a lapsed batch is eventually torn down."
\* Literally: "LapseSeen: always, Lapsed leads to not Lapsed."
LapseSeen == [](Lapsed(tbl, pm) => <>~Lapsed(tbl, pm))

\* In English: "LapseNotStuck (the window is one scheduling step, 35.16
\* #1): while a batch runs on a lapsed claim, something that will
\* reconcile it is runnable without waiting on a deadline: the batch loop
\* at rest listening on the claim context, a pending or taken lapse wake
\* of the stall goroutine, or a dispatcher not blocked in the batch's
\* RequestRange (its next step is a pump hold)."
\* Literally: "LapseNotStuck: if Lapsed, then ClaimCtx and fw at loop, or
\* lap pending, or dg at sa, or no dispatcher of the batch's primary is at
\* "fk"."
LapseNotStuck ==
    Lapsed(tbl, pm) =>
        \/ ClaimCtx /\ pc["fw"] = "loop"
        \/ tbl.lap \/ pc["dg"] = "sa"
        \/ ~\E p \in {"in", "fw", "dg"} : pc[p] = "fk" /\ arg[p].tk = pm.tk

\* In English: "NoStaleExpiry: an expiry for a ticket that is not the
\* current primary changes nothing."
\* Literally: "NoStaleExpiry: hist.staleExp is FALSE."
NoStaleExpiry == ~hist.staleExp

\* In English: "CandidateTimeoutSparesBound (35.16 #5 as the design
\* implements it): a candidate's timeout never recycles a request already
\* bound. CandidateTimeoutSparesReturned (35.16 #5 as worded): never once
\* its RequestRange has returned."
\* Literally: "CandidateTimeoutSparesBound: hist.candRcy is FALSE;
\* CandidateTimeoutSparesReturned: hist.candRet is FALSE."
CandidateTimeoutSparesBound == ~hist.candRcy
CandidateTimeoutSparesReturned == ~hist.candRet

\* In English: "RetryIsContinuation: the stall goroutine never dispatches."
\* Literally: "RetryIsContinuation: in the target, dg is only ever at loop,
\* sa or exit."
RetryIsContinuation ==
    IsTarget => pc["dg"] \in {"loop", "sa", "exit"}

\* In English: "ReadingWasVisible: no reading is published inside a hold,
\* and whenever the pump lock is free the published reading is the batch
\* state."
\* Literally: "ReadingWasVisible: hist.mid is FALSE, and if no goroutine
\* holds P then cap.now = Snap(pm)."
ReadingWasVisible == ~hist.mid /\ (hold = None => cap.now = Snap(pm))

\* In English: "ReadingNewest: no note publishes a reading older than the
\* state at the last unlock."
\* Literally: "ReadingNewest: hist.older is FALSE."
ReadingNewest == ~hist.older

\* In English: "CallerWakes: a parked waiter with no wake pending has seen
\* the current end count."
\* Literally: "CallerWakes: if wt is parked, no broadcast is pending and P
\* is free, the reading's end count is the one wt saw."
CallerWakes ==
    CapOn /\ pc["wt"] = "pk" /\ ~cap.bc /\ hold = None => Rd.e = arg["wt"].e

\* In English: "NoLostWakeup: a parked waiter with no wake pending is not
\* parked while the reading says it need not wait."
\* Literally: "NoLostWakeup: under the same condition, the reading does not
\* say idle."
NoLostWakeup == CapOn /\ pc["wt"] = "pk" /\ ~cap.bc /\ hold = None => ~Rd.i

\* In English: "AppliedOnChain: a flush inserts only blocks of the batch
\* or fork that flushes; QueueContiguous: none stamped at an older
\* generation; InstallAtomic: the install flush inserts only the fork's."
\* Literally: "AppliedOnChain: hist.foreign is FALSE; QueueContiguous:
\* hist.stale is FALSE; InstallAtomic: hist.mixed is FALSE."
AppliedOnChain == ~hist.foreign
QueueContiguous == ~hist.stale
InstallAtomic == ~hist.mixed

\* In English: "The design's check.Pre in Pump.begin (no candidate request
\* outstanding on the connection after AwaitIdle) never fires."
\* Literally: "BeginPreHolds: hist.pre is FALSE."
BeginPreHolds == ~hist.pre

\* In English: "NoBeginAfterSealed: no continuation begins once sealed;
\* NoTimerAfterClose: no expiry is acted on after Close returns;
\* CloseJoins: once Close returns every owned goroutine has exited;
\* NoOverflow: base's retry slot was free whenever needed."
\* Literally: "NoTimerAfterClose: hist.late is FALSE. CloseJoins: once cl is
\* done every goroutine but cl and wt is at exit or stopped. NoOverflow:
\* hist.overflow is FALSE."
NoTimerAfterClose == ~hist.late

\* In English: "NoBeginAfterClosed: no batch begins once the pump is
\* sealed, continuation or direct start (35.16 #11; base fails it on a
\* direct start, F-C9). NoInstallAfterClosedCheck: no fork switch whose
\* check ran after Close started reaches Install's Replace (35.21 #2;
\* an install after Seal by a switch checked before Close is allowed)."
\* Literally: "NoBeginAfterClosed: hist.beginSealed is FALSE;
\* NoInstallAfterClosedCheck: hist.instLate is FALSE."
NoBeginAfterClosed == ~hist.beginSealed
NoInstallAfterClosedCheck == ~hist.instLate

\* In English: "NoRollbackAfterClosed: no fork switch rolls the chain back
\* once Close has started (35.21 #1; base fails it). RollbackInstalls: no
\* switch rolls back and then drops its fork."
\* Literally: "NoRollbackAfterClosed: hist.rbClose is FALSE;
\* RollbackInstalls: hist.rbDrop is FALSE."
NoRollbackAfterClosed == ~hist.rbClose
RollbackInstalls == ~hist.rbDrop

CloseJoins ==
    CloseOn /\ pc["cl"] = "done" =>
        \A p \in Procs \ {"cl", "wt"} : pc[p] \in {"exit", "stopped"}
NoOverflow == ~hist.overflow

\* In English: "Liveness: Close returns; the capacity waiter is admitted;
\* a candidate's blocked RequestRange returns, so intake comes back."
\* Literally: "CloseReturns: if CloseOn, eventually cl is done.
\* WaiterAdmitted: if CapOn, eventually wt is done. CandRequestReturns:
\* always, in at "qk" leads to in not at "qk"."
CloseReturns == CloseOn => <>(pc["cl"] = "done")
CandRequestReturns == [](pc["in"] = "qk" => <>(pc["in"] # "qk"))
WaiterAdmitted == CapOn => <>(pc["wt"] = "done")

-----------------------------------------------------------------------------
\* Alternative requests (DESIGN-fetch-queue.md 35.29)

\* In English: "AltOnlyIdle: an alternative is issued only on a connection
\* with no claim and no outstanding request."
\* Literally: "AltOnlyIdle: hist.altBusy is FALSE."
AltOnlyIdle == ~hist.altBusy

\* In English: "AltNotDraining (35.29's row: 'a peer ... draining a released
\* request is not given the alternative'): nothing of an earlier request
\* is still to arrive or in flight on the alternative's connection."
\* Literally: "AltNotDraining: hist.altDrain is FALSE."
AltNotDraining == ~hist.altDrain

\* In English: "AltRoutesToPump: an event of a live alternative is never
\* routed to the candidate queue, and an event of a live candidate request
\* never to the pump."
\* Literally: "AltRoutesToPump: hist.altMis is FALSE."
AltRoutesToPump == ~hist.altMis

\* In English: "CandNotDelayed: a candidate that has claimed its connection
\* and waits in AwaitIdle, still the requested one, finds nothing
\* outstanding there (the alternative never delays it)."
\* Literally: "CandNotDelayed: if in is at "qb" and the candidate is still
\* the requested one, its connection is idle."
CandNotDelayed ==
    pc["in"] = "qb" /\ QMine(arg["in"].c) => Idle(tbl, arg["in"].c)

\* In English: "CandClaimKept: a requested candidate's claim on an open
\* connection is never ended under it by anyone but a batch (which
\* NotLostToBatch covers)."
\* Literally: "CandClaimKept: hist.freed is FALSE."
CandClaimKept == ~hist.freed

\* In English: "NoOrphanClaim: a candidate claim is held only by the
\* requested candidate or while something is outstanding under it."
\* Literally: "NoOrphanClaim: for every x with cl[x] = "C", the candidate is
\* requested on x or x is not idle."
NoOrphanClaim == \A x \in Conns : tbl.cl[x] = "C" => QMine(x) \/ ~Idle(tbl, x)

\* In English: "Promotion soundness: no block is applied twice; a promoted
\* alternative completes the batch with the range applied; a reserved
\* primary's events never count as the batch's; a reserved request is a
\* bound batch request on a connection no batch runs on, under a Batches
\* claim."
\* Literally: "NoDoubleApply, PromotionApplies, LateDropped: hist.dup,
\* hist.promEmpty, hist.lateCur are FALSE; ReservedShape as said."
NoDoubleApply == ~hist.dup
PromotionApplies == ~hist.promEmpty
LateDropped == ~hist.lateCur
ReservedShape ==
    \A r \in tbl.rq : r.rs =>
        /\ r.o = "B" /\ r.bd /\ tbl.cl[r.c] = "B"
        /\ ~(pm.on /\ r.id \in {pm.tk, pm.shk})

\* In English: "AltLapseKeepsBatch (35.30 #3): a candidate claiming the
\* alternative's connection never tears the batch down (reconcile tears
\* down only for the primary's claim), and a batch whose alternative was
\* dropped that way completes on its primary with its range applied."
\* Literally: "AltLapseKeepsBatch: hist.altTear and hist.altEmpty are
\* FALSE."
AltLapseKeepsBatch == ~hist.altTear /\ ~hist.altEmpty

\* In English: "CandBegins: a candidate that has claimed its connection
\* eventually begins its request (with nothing closing, recycling or
\* replacing it)."
\* Literally: "CandBegins: always, in at "qb" leads to in at "qd"."
CandBegins == [](pc["in"] = "qb" => <>(pc["in"] = "qd"))

\* In English: "Connections are interchangeable."
\* Literally: "Sym is the set of permutations of Conns."
Sym == Permutations(Conns)
=============================================================================
