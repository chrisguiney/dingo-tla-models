------------------------- MODULE LedgerStateBlockFetch -------------------------
(***************************************************************************)
(* Block fetch as one shell over one coordinator state machine            *)
(* (DESIGN-state-pattern.md 9, adopted 2026-12-01). blockfetch.Client      *)
(* holds one lock over the coordinator, which composes three side-effect   *)
(* free machines:                                                          *)
(*   rq  requests.Machine:   claims, tickets, routing, idle, undrained     *)
(*   bt  batches.Machine:    primary, alternative, reserved and orphaned   *)
(*                           requests, held blocks, the stamp, deadlines,  *)
(*                           the chain inserts queued behind the one in    *)
(*                           flight                                        *)
(*   cd  candidates.Machine: the requested candidate, the fetched FIFO,    *)
(*                           its deadline                                  *)
(* Every input is one atomic step that changes all three at once (the      *)
(* children's effects on each other are sibling calls inside the step).   *)
(* The coordinator's own effects are I/O the shell performs after the      *)
(* unlock: each is a pending item of the caller that stepped it (fx),      *)
(* performed as its own later step, interleaving with every other          *)
(* caller's steps and effects. An acknowledged effect's result is a later  *)
(* input of the same caller (todo). Perform says how the shell runs them:  *)
(* "rounds" (DESIGN-state-pattern.md 8.4 run: every effect of a step, in   *)
(* order, before the results they returned are stepped), "depth" (each     *)
(* result stepped as soon as it returns, its effects first), "locked"      *)
(* (comparison only: no other caller steps while one performs, the pilot's *)
(* under-lock application).                                                *)
(*                                                                         *)
(* Effect classes (DESIGN-state-pattern.md 9 item 4), as modelled:         *)
(*   SendRange      acknowledged: Bound or RequestFailed; the alternative  *)
(*                  is emitted only at the primary's Bound (AltAfterBind); *)
(*                  before the call the shell steps Sending (SendOrder),   *)
(*                  which gives the ticket the connection's next send      *)
(*                  sequence, and calls RequestRange in that sequence      *)
(*   Verify         acknowledged: Verified; a block's header verification, *)
(*                  emitted at its arrival after the dedupe (VerifyGate);  *)
(*                  it may fail (VerifyErr), and the dedupe's note then    *)
(*                  goes with the copy or stays for the batch (NoteScope)  *)
(*   InsertBlocks   acknowledged: Inserted; one in flight (InsertAck); the *)
(*                  chain checks the stamp with the write (InsertPin)      *)
(*   RecycleConn    idempotent (a set of requests)                         *)
(*   Resync         idempotent and commutative (a count only)              *)
(*   WakeLoop       idempotent (a flag); the loop reads the view           *)
(*   PublishCapacity versioned (CapVersion)                                *)
(*   OfferReplay    versioned by generation (ReplayVersion)                *)
(*   ForkReady      notify-only; the fork loop reads the view              *)
(*   SetGauges      versioned by a counter that rises on every change of  *)
(*                  the gauges (Gauges)                                    *)
(*                                                                         *)
(* Code: Dingo ledgerstate-refactor at 8a7cac626 holds the components the  *)
(* machines replace (requests/table.go, batches/pump.go, alternative.go,   *)
(* candidates/queue.go, blockfetch/client.go); none of the machines exist  *)
(* in code yet, so the actions name the design, not lines. The decisions   *)
(* kept from DESIGN-fetch-queue.md: claim rank (35.15 #1), the alternative *)
(* (35.29-35.31), fork switch at shutdown (35.21, 35.24), #7026            *)
(* (KeepUnbound), #7027 (candidate deadline at begin, recycle if unbound,  *)
(* CandCloseRecycle), #7028 (SealRefuses), deadlines in the machines with  *)
(* time as input (35.27, DESIGN-state-pattern.md 8.7 item 3).              *)
(*                                                                         *)
(* Code at c0aae9ab9 (dingo refactor/ledgerstate-q8; the machines exist    *)
(* there under ledger/internal/blockfetch/{requests,batches,candidates,    *)
(* internal/state} and shell.go, shell_ranges.go). Where the model         *)
(* describes that code and not the design, DRIFT.md D72-D75 says so:       *)
(*   EndEarly, AltOrph   a batch request ended before its dispatch         *)
(*                       returns stays undrained (requests/machine.go      *)
(*                       Settle 376, Bind 325); the promoted alternative   *)
(*                       stays an orphan (batches/orphans.go release 54)   *)
(*   TearBy, ShRetry     a teardown by an expiry or a failed send leaves   *)
(*                       the retry to the shell, a later input of the      *)
(*                       same caller (shell_ranges.go Continue 428)        *)
(*   Attribute,          which unbound request takes a terminal event      *)
(*   SendOrder           (requests/machine.go Owner, e83bf489c: the oldest *)
(*                       by begin order, D76); the design records the send *)
(*                       order before each RequestRange (Sending) and      *)
(*                       calls them in that order (D77); DrainsEnd,        *)
(*                       EventToItsRequest                                 *)
(*   SendOrder "machine" the design after the user's decision (option A,   *)
(*                       D91): the turn is requests.Machine state, not the *)
(*                       shell's. Per connection the machine keeps issued  *)
(*                       (rq.sq), next (rq.tn), returned (rq.rt) and the   *)
(*                       line (rq.ln, deleted by Forget); Called(conn, n)  *)
(*                       is the input the sender steps after RequestRange  *)
(*                       returns, or for a send it never made, apart from *)
(*                       and before Sent; the waiting send reads MayCall   *)
(*                       and the shell's one change signal in one hold     *)
(*                       and waits on the signal; a step that changes the  *)
(*                       view swaps the signal under the lock and the old *)
(*                       one is closed after the unlock (effect Fire);     *)
(*                       SendsInRecordedOrder, TurnNotLost, TurnNotEarly,  *)
(*                       TurnWakes. "turn" stays for comparison            *)
(*   InsertGate          a start is refused while an insert is unanswered  *)
(*                       (internal/state/machine.go refusal 158, shell.go  *)
(*                       awaitIdle 675); RefusedBegins, ContBegins         *)
(*                                                                         *)
(* Abstractions as in LedgerStateBlocks: one range of headers at a time;   *)
(* a request is answered by one block and its range end, queued by the     *)
(* peer at the RequestRange, or by the range end alone (NoBlocks) when the *)
(* peer has not observed the range's end header: a range has a start and  *)
(* an end header, and each peer observes the start, or both, when intake  *)
(* queues it (env.seen); a stalled connection blocks ("block") or          *)
(* silences ("mute") every RequestRange on it. Time is not modelled: the   *)
(* timer driver's Expire input passes one armed deadline at any time       *)
(* (within MaxExpire, or always for a blocked RequestRange). A block's    *)
(* hash is its range (h); the fork's blocks have hash 0 and are not        *)
(* tracked.                                                                *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Conns,          \* connections, interchangeable (SYMMETRY)
    Rank,           \* "rank" (35.15 #1); "idle", "symmetric": mutations
    Alternative,    \* the primary's bind may begin an alternative
    AltRule,        \* "idle" (35.31 #1); "released", "narrow", "claim": mutations
    AltDedupe,      \* "batch" (35.30 #2); "buffer", "none": mutations
    AltLapse,       \* "alt" (35.31 #2); "altdrop", "batch": mutations
    AltEndBy,       \* "ticket" (35.30 #4); "conn": mutation
    AltAfterBind,   \* the alternative's SendRange waits for the primary's
                    \* Bound (FALSE: emitted with the primary's, mutation)
    InsertAck,      \* the next InsertBlocks waits for Inserted (FALSE: mutation)
    InsertPin,      \* the chain drops an insert whose stamp is not its
                    \* generation, atomically with the write (FALSE: mutation)
    HeldFetched,    \* blocks taken for an insert count as fetched when the
                    \* batch decides what to request (FALSE: mutation)
    CapVersion,     \* the capacity receiver keeps the newest by: "view" (the
                    \* view's version, 2 * ends + busy), "ends" (end count
                    \* only), "none" (last write wins)
    ReplayVersion,  \* the replay slot drops an offer of an older generation
    Perform,        \* "rounds", "depth" or "locked" (see the header)
    Stall,          \* "none", "block", "mute"
    CandStall,      \* a candidate may be requested on the stalled connection
    KeepUnbound,    \* #7026: a released batch request whose RequestRange has
                    \* not returned keeps its deadline (an orphan)
    CandRecycle,    \* #7027: "unbound"; "never", "always": base and mutation
    CandCloseRecycle, \* 35.17 #3: Seal recycles an unbound candidate's conn
    SealRefuses,    \* #7028: a direct start refuses once sealed
    SwitchRefuse,   \* 35.21 #1: "check" (closed stored under rollbackMutex,
                    \* read by the preflight); "split" (stored without it:
                    \* mutation); "none" (no check: base)
    CloseWaitsCS,   \* 35.24: Close takes and releases chainsyncMutex once
                    \* before the coordinator's Close
    TimerLast,      \* Close cancels the timer driver only after the loops
                    \* are joined (FALSE: all three at once, mutation)
    CloseWait,      \* what Close joins before it returns: "all" (the loops
                    \* and the timer driver, each at rest); "timer" (the
                    \* timer driver is not joined: mutation); "effects" (a
                    \* loop exits with effects or results still pending:
                    \* mutation)
    ContSplit,      \* the batch loop reads a due continuation and begins it
                    \* in two steps, the begin not checking for a live batch
                    \* (FALSE: one step; TRUE: mutation)
    RetryBy,        \* who makes the retry of a batch torn down by an expiry
                    \* or a failed send due: "shell" (the caller that tore it
                    \* down decides in a later input, as Dingo's shell does at
                    \* c0aae9ab9); "tear" (the teardown itself: the design
                    \* before the code, kept for comparison)
    Attribute,      \* which unbound requests of a connection a terminal event
                    \* is attributed to when the dispatches have not returned:
                    \* "sent" (the oldest sent of the live and the released ones,
                    \* by the connection's send sequence: the design that
                    \* needs SendOrder "turn"); "begin" (the oldest of both by
                    \* begin order: Dingo's requests.Machine.Owner at
                    \* e83bf489c); "live" (the oldest live one only: Owner at
                    \* c0aae9ab9)
    SendOrder,      \* how a connection's SendRange calls are ordered: "turn"
                    \* (each is recorded in a coordinator step, Sending, that
                    \* gives it the connection's next send sequence, and the
                    \* shell calls RequestRange in that sequence: the design);
                    \* "free" (recorded, called in any order: mutation);
                    \* "keep" (as "turn", but a call that fails does not
                    \* hand the turn on: mutation);
                    \* "atomic" (the record and the call are one step, so the
                    \* sequence is the call order: as "turn" for what the
                    \* attribution reads, without the steps between the two;
                    \* for configs whose subject is elsewhere and whose state
                    \* space would pass 20 million with them);
                    \* "none" (no record: Dingo at e83bf489c, and with
                    \* Attribute "sent" the sequence assigned at Sent, which
                    \* is too late for an unbound request: mutation);
                    \* "machine" (the turn is requests.Machine state, D91:
                    \* per connection issued, next and returned; the shell
                    \* steps Called(conn, n) after each RequestRange returns,
                    \* or for a send never made; a waiting send reads the
                    \* view and the shell's one change signal in one hold and
                    \* waits on the signal; a step that changes the view
                    \* swaps the signal under the lock and the old one is
                    \* closed after the unlock, waking its waiters; a Close
                    \* cancels the waiters);
                    \* mutations of "machine": "machine-sent" (Called is
                    \* stepped after Sent, so the turn is held to Sent),
                    \* "machine-split" (the view and the signal are read in two
                    \* holds), "machine-never" (a send never made does not
                    \* pass its turn), "machine-free" (a send never waits),
                    \* "machine-quiet" (a step that changes the view does not
                    \* signal), "machine-forget" (Forget does not signal),
                    \* "machine-skip" (Called moves the next number to n + 1
                    \* at once, past an earlier send still in its call),
                    \* "machine-neverearly" (a send never made passes its turn
                    \* before its failure is applied)
    InsertGate,     \* a batch start is refused while the chain has blocks it
                    \* has not answered for, and the caller waits for the
                    \* answer ("refuse": Dingo's ErrInserting at c0aae9ab9);
                    \* "none": no refusal, the design before the code
    InsertLost,     \* the chain never answers an insert (TRUE: mutation; the
                    \* shell's wait for Inserted has no time limit)
    AltPeers,       \* #7071: the alternative is chosen among peers that have
                    \* observed the range's "end" header ("start": mutation)
    VerifyGate,     \* Verified holds a block only while its ticket is current
                    \* ("ticket"); "late": holds it in whatever batch runs,
                    \* the per-batch pending list without the recheck (mutation)
    DedupeAt,       \* the duplicate check runs at the arrival, before the
                    \* verification ("arrived"); "verified": after (mutation)
    NoteScope,      \* what the duplicate check reads: "held" (the copies held
                    \* or in verification: a copy that is not held releases
                    \* its note); "batch" (a hash noted at arrival stays
                    \* noted until the batch ends, whatever becomes of the
                    \* copy: Dingo's per-batch hash map at 9c3aae104)
    VerifyErr,      \* one verification may fail, a local error (the copies
                    \* of one hash carry the same header bytes, so a fault
                    \* of the header itself fails every copy): "off" (none);
                    \* "drop" (the failed copy is dropped, its ticket stays
                    \* in the batch: Dingo at 9c3aae104); "fault" (the
                    \* failed copy's ticket leaves the batch: an alternative
                    \* is dropped, a primary's range end hands the batch to
                    \* a live alternative)
    AltCloseKeeps,  \* Forget of the alternative's connection keeps its held
                    \* copies and those in verification for the primary, as a
                    \* lapse does (FALSE: they are dropped, as before)
    Gauges,         \* the in-flight and selected gauges: "off" (not
                    \* modelled), "version" (the receiver keeps the newest
                    \* version), "none" (last write wins: mutation)
    CapOn,          \* model one capacity waiter
    CloseOn,        \* Close runs
    ForkOn,         \* fetched forks are switched to by the fork loop
    MaxRange,       \* header ranges intake queues, in all
    MaxCand,        \* candidate requests intake makes, in all
    MaxExpire       \* deadlines that may pass (a blocked request's always may)

None == "none"

\* In English: "SendOrder takes the turn from requests.Machine (D91): the
\* design, and its mutations."
\* Literally: "SendOrder is one of the nine machine values."
MachModes == {"machine", "machine-sent", "machine-split", "machine-never",
              "machine-free", "machine-quiet", "machine-forget", "machine-skip",
              "machine-neverearly"}
Mach == SendOrder \in MachModes

\* In English: "The callers: intake, the block-fetch subscriber, the batch
\* loop, the timer driver, and when modelled the fork loop, the capacity
\* waiter (it reads the published capacity only) and Close."
Procs == {"in", "sub", "fw", "tm"} \cup (IF ForkOn THEN {"fk"} ELSE {})
         \cup (IF CapOn THEN {"wt"} ELSE {}) \cup (IF CloseOn THEN {"cl"} ELSE {})
Home(p) == IF p \in {"fw", "tm", "fk"} THEN "loop" ELSE "idle"

NoArg == [c |-> None, ck |-> FALSE, e |-> 0]
NoRd == [e |-> 0, i |-> TRUE]
\* In English: "A caller's wait for its send's turn: idle (to read), "v" (the
\* view read, the signal not: SendOrder "machine-split"), "aw" (awaiting the
\* signal it read, registered under its send's ticket tk), "go" (the turn is
\* its own)."
NoTw == [ph |-> "idle", tk |-> 0, ok |-> FALSE]
NoQ == [c |-> None, ph |-> None, tk |-> 0, bd |-> FALSE, got |-> FALSE, dl |-> "off"]

VARIABLES
    pc,    \* per caller: where it is
    arg,   \* per caller: scratch
    fx,    \* per caller: the effects of its last step not yet performed
    todo,  \* per caller: results of acknowledged effects not yet stepped
    rq,    \* requests.Machine
    bt,    \* batches.Machine
    cd,    \* candidates.Machine
    ch,    \* the chain: generation, blocks applied, last insert performed
    cap,   \* the capacity receiver: the reading, a broadcast pending
    gg,    \* the gauge receiver: the version and gauges it shows
    rp,    \* intake's replay slot (OfferReplay's receiver)
    srv,   \* per connection: the peer's answers not yet taken
    up,    \* per connection: open
    env,   \* environment and shell flags
    hist,  \* history flags the invariants read
    act    \* the step taken, for trace export (write-only: see vw)

vars == <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist, act>>
\* In English: "Everything but act. act is written by every action and read
\* by none, nor by any property, so a VIEW without it merges only states
\* that behave identically."
vw == <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>

NoHist == [lost |-> FALSE, misroute |-> FALSE, cfor |-> FALSE, relCur |-> FALSE,
           beginSealed |-> FALSE, candRcy |-> FALSE, candRet |-> FALSE,
           staleIns |-> FALSE, insOrder |-> FALSE, dup |-> FALSE,
           older |-> FALSE, staleRp |-> FALSE, refetch |-> FALSE,
           instLate |-> FALSE, rbClose |-> FALSE, rbDrop |-> FALSE,
           instClosed |-> FALSE, altBusy |-> FALSE, altDrain |-> FALSE,
           altMis |-> FALSE, promEmpty |-> FALSE, lateCur |-> FALSE,
           freed |-> FALSE, altTear |-> FALSE, altEmpty |-> FALSE,
           over |-> FALSE, altShort |-> FALSE, reVer |-> FALSE,
           foreign |-> FALSE, gOld |-> FALSE, vlost |-> FALSE, lend |-> FALSE,
           lendNR |-> FALSE, wrongReq |-> FALSE, sendOrd |-> FALSE]

Init ==
    /\ pc = [p \in Procs |-> Home(p)]
    /\ arg = [p \in Procs |-> NoArg]
    /\ fx = [p \in Procs |-> <<>>]
    /\ todo = [p \in Procs |-> <<>>]
    /\ rq = [cl |-> [x \in Conns |-> "N"], out |-> {}, rel |-> {}, dr |-> {},
             du |-> {}, nx |-> 0, sq |-> [x \in Conns |-> 0],
             tn |-> [x \in Conns |-> 1], rt |-> [x \in Conns |-> {}],
             ln |-> [x \in Conns |-> TRUE]]
    /\ bt = [on |-> FALSE, c |-> None, tk |-> 0, sh |-> None, shk |-> 0,
             cont |-> FALSE, hq |-> 0, rg |-> 0, sealed |-> FALSE,
             closed |-> FALSE, ends |-> 0, al |-> FALSE, g |-> 0, held |-> {},
             pdl |-> "off", orph |-> {}, ins |-> 0, rdy |-> <<>>, sq |-> 0,
             vf |-> {}, gv |-> 0, nt |-> {}, cp |-> 0, fl |-> 0, pf |-> FALSE, lk |-> 0,
             rt |-> {}]
    /\ cd = [rq |-> NoQ, fe |-> 0, closed |-> FALSE]
    /\ ch = [gen |-> 0, n |-> 0, ap |-> {}, last |-> 0]
    /\ cap = [now |-> NoRd, bc |-> FALSE]
    /\ gg = [v |-> 0, n |-> 0, s |-> None]
    /\ rp = [c |-> None, g |-> 0]
    /\ srv = [x \in Conns |-> <<>>]
    /\ up = [x \in Conns |-> TRUE]
    /\ env \in {[rng |-> 0, cand |-> 0, due |-> 0, rcq |-> {}, fg |-> {},
                 stuck |-> s, nrc |-> 0, rsy |-> 0, wake |-> FALSE,
                 frk |-> FALSE, lclosed |-> FALSE, fwc |-> FALSE,
                 tmc |-> FALSE, fkc |-> FALSE, seen |-> [x \in Conns |-> 0],
                 vfl |-> 0, iss |-> [x \in Conns |-> 0],
                 tw |-> [p \in Procs |-> NoTw], rg |-> {}, cx |-> 0] :
                s \in IF Stall # "none" THEN Conns ELSE {None}}
    /\ hist = NoHist
    /\ act = [init |-> TRUE]

-----------------------------------------------------------------------------
\* Effects and results

NoGd == [n |-> 0, s |-> None]
E0 == [k |-> "", tk |-> 0, c |-> None, h |-> 0, s |-> "", g |-> 0, sq |-> 0,
       bl |-> {}, rd |-> NoRd, gv |-> 0, gd |-> NoGd, ws |-> {}]
ESend(tk, c, h, s) == [E0 EXCEPT !.k = "SendRange", !.tk = tk, !.c = c, !.h = h, !.s = s]
EIns(sq, g, bl) == [E0 EXCEPT !.k = "InsertBlocks", !.sq = sq, !.g = g, !.bl = bl]
ERcy(c) == [E0 EXCEPT !.k = "RecycleConn", !.c = c]
EResync(c) == [E0 EXCEPT !.k = "Resync", !.c = c]
EWake == [E0 EXCEPT !.k = "WakeLoop"]
EFire(ws) == [E0 EXCEPT !.k = "Fire", !.ws = ws]
EPub(rd) == [E0 EXCEPT !.k = "PublishCapacity", !.rd = rd]
ERep(c, g) == [E0 EXCEPT !.k = "OfferReplay", !.c = c, !.g = g]
EFork == [E0 EXCEPT !.k = "ForkReady"]
EVer(tk, c, h, g) == [E0 EXCEPT !.k = "Verify", !.tk = tk, !.c = c, !.h = h, !.g = g]
ESetG(v, gd) == [E0 EXCEPT !.k = "SetGauges", !.gv = v, !.gd = gd]

R0 == [k |-> "", tk |-> 0, s |-> "", sq |-> 0, h |-> 0, g |-> 0, er |-> FALSE,
        c |-> None, nv |-> FALSE]

\* In English: "Every pending effect anywhere."
PendFx == UNION {{fx[p][i] : i \in 1..Len(fx[p])} : p \in Procs}
PendFxOf(k) == \E p \in Procs : \E i \in 1..Len(fx[p]) : fx[p][i].k = k
PendRes(k, tk) == \E p \in Procs : \E i \in 1..Len(todo[p]) :
                      todo[p][i].k = k /\ todo[p][i].tk = tk

\* In English: "Ticket id's dispatch has not settled: its SendRange is
\* pending, or its result has not been stepped."
InFlight(id) ==
    \/ \E p \in Procs : \E i \in 1..Len(fx[p]) : fx[p][i].k = "SendRange" /\ fx[p][i].tk = id
    \/ PendRes("Bound", id) \/ PendRes("RequestFailed", id)

\* In English: "The ranges fetched at this generation: blocks taken for the
\* chain and not inserted yet (queued behind the insert in flight, or in a
\* pending InsertBlocks), or on the chain."
PendH == {b.h : b \in UNION ({e.bl : e \in {f \in PendFx : f.k = "InsertBlocks"}}
                             \cup {r.bl : r \in {bt.rdy[i] : i \in 1..Len(bt.rdy)}})}
Fetched == PendH \cup {a.h : a \in {b \in ch.ap : b.g = ch.gen}}

\* In English: "Inserts emitted and not yet acknowledged."
InsFlight ==
    Cardinality({pi \in UNION {{p} \X (1..Len(fx[p])) : p \in Procs} :
                   fx[pi[1]][pi[2]].k = "InsertBlocks"})
    + Cardinality({pi \in UNION {{p} \X (1..Len(todo[p])) : p \in Procs} :
                     todo[pi[1]][pi[2]].k = "Inserted"})

-----------------------------------------------------------------------------
\* requests.Machine

OnConn(t, x) == {r \in t.out : r.c = x}
Idle(t, x) == OnConn(t, x) = {}

\* In English: "The machine tracks released and early-ended requests until
\* they drain. Dingo's always does (link.unbound, link.ended, link.byID); the
\* model leaves it off only under the alternative's mutation rules, which do
\* not read it (35.31 #1), so that the attribution of an event reads them."
TrackDr == AltRule \in {"idle", "released"}

\* In English: "The send sequence of ticket id's request (0: not recorded, or
\* no such request)."
SnOf(t, id) == IF \E r \in t.out : r.id = id THEN (CHOOSE r \in t.out : r.id = id).sn ELSE 0

\* In English: "Record ticket id as the n-th request sent on its connection x
\* (Sending): its request, live or released and unbound, carries n."
Recorded(t, id, x, n) ==
    [t EXCEPT !.out = {IF r.id = id THEN [r EXCEPT !.sn = n] ELSE r : r \in @},
              !.du = {IF u.id = id /\ u.by = 0 THEN [u EXCEPT !.sn = n] ELSE u : u \in @},
              !.sq[x] = n]

\* In English: "MayCall(t, x, n): the send numbered n on connection x may call
\* RequestRange: its line is gone (Forget deleted it, the call will fail), or
\* every send before it has returned or been passed. The view the waiting
\* send reads (SendOrder "machine", D91)."
\* Literally: "x's line is not present, or the connection's next number is n."
MayCall(t, x, n) == ~t.ln[x] \/ t.tn[x] = n

\* In English: "Called(t, x, n): the send numbered n on x has returned (or was
\* never made): the connection's next number moves past every consecutive
\* number that has returned. A number that returns ahead of an earlier one
\* (a send never made, cancelled while an earlier one is in its call) waits
\* in the returned set. A gone line ignores it."
\* Literally: "add n to the returned set; the next number becomes the least
\* m not below the old next such that m is not returned and every number from
\* the old next to m - 1 is; the returned set keeps the numbers above m."
Called(t, x, n) ==
    IF ~t.ln[x] THEN t
    ELSE IF SendOrder = "machine-skip"
    THEN [t EXCEPT !.tn[x] = IF n >= @ THEN n + 1 ELSE @]
    ELSE LET r == t.rt[x] \cup {n}
             m == CHOOSE m \in t.tn[x]..(t.tn[x] + Cardinality(r)) :
                      m \notin r /\ \A k \in t.tn[x]..(m - 1) : k \in r
         IN [t EXCEPT !.tn[x] = m, !.rt[x] = {k \in r : k > m}]

\* In English: "Release R ahead of their terminal events (Drop): a bound
\* one's ID is remembered as released; with TrackDr each stays undrained
\* until its terminal event is handled and, if unbound, until its dispatch
\* returns."
Drop(t, R) ==
    [t EXCEPT !.out = @ \ R,
              !.rel = @ \cup {[id |-> r.id, o |-> r.o] : r \in {s \in R : s.bd}},
              !.dr = @ \cup IF TrackDr THEN {[id |-> r.id, c |-> r.c] : r \in R} ELSE {},
              !.du = @ \cup IF TrackDr THEN {[id |-> r.id, c |-> r.c, by |-> 0, sn |-> r.sn] :
                                             r \in {s \in R : ~s.bd}}
                             ELSE {}]

NewReq(t, x, o) == [id |-> t.nx + 1, c |-> x, o |-> o, bd |-> FALSE, rs |-> FALSE, sn |-> 0]
Begun(t, x, o) == [t EXCEPT !.out = @ \cup {NewReq(t, x, o)}, !.nx = @ + 1]

\* In English: "Bind id (its RequestRange returned): mark it bound, or
\* remember it released; it leaves du, moving to dr if another request's
\* terminal event ended it (35.31 #1)."
Bound0(t, id, o) ==
    IF \E r \in t.out : r.id = id
    THEN [t EXCEPT !.out = {IF r.id = id THEN [r EXCEPT !.bd = TRUE] ELSE r : r \in @}]
    ELSE [t EXCEPT !.rel = @ \cup {[id |-> id, o |-> o]}]
BoundT(t, id, o) ==
    LET U == {u \in t.du : u.id = id}
    IN Bound0([t EXCEPT !.du = @ \ U,
                        !.dr = @ \cup {[id |-> id, c |-> u.c] :
                                       u \in {v \in U : v.by # 0 /\ v.by # id}}], id, o)

Ended(t, id) == [t EXCEPT !.out = {r \in @ : r.id # id}, !.dr = {d \in @ : d.id # id},
                          !.du = {u \in @ : u.id # id}]

\* In English: "A batch request ended by its terminal event: it leaves the
\* connection's requests, but one whose dispatch has not returned stays
\* undrained until it does (Settle, requests/machine.go:376: the request
\* moves to the connection's ended set, which Bind removes)."
\* Literally: "Ended, then (where the machine tracks draining) a du entry
\* for the request if it was unbound, marked as ended by its own event."
EndEarly(t, id) ==
    LET U == {r \in t.out : r.id = id /\ ~r.bd}
    IN [Ended(t, id) EXCEPT
          !.du = @ \cup IF TrackDr /\ AltRule = "idle"
                        THEN {[id |-> r.id, c |-> r.c, by |-> id, sn |-> r.sn] : r \in U} ELSE {}]

Drained(t, id, k) == IF k = "e" THEN [t EXCEPT !.dr = {d \in @ : d.id # id}] ELSE t

\* In English: "A terminal event of id on x that the owner rule gave to a
\* live unbound request of x (the oldest) is that request's end: it clears
\* nothing of id's own entry. Only with Attribute "live": an event of a
\* request that is neither live nor remembered as released-bound, while a
\* live unbound request is on x, is taken by that request."
\* Literally: "id names no request in out or rel, and some request of out
\* on x is unbound."
Stolen(t, x, id) ==
    /\ ~\E r \in t.out : r.id = id
    /\ ~\E r \in t.rel : r.id = id
    /\ \E r \in t.out : r.c = x /\ ~r.bd

\* In English: "The entry of the event's own request drains, unless the owner
\* rule gave the event to another request (Stolen)."
DrainedBy(t, x, id, k) ==
    IF Attribute = "live" /\ Stolen(t, x, id) THEN t ELSE Drained(t, id, k)
Undrained(t, y) == \E d \in t.dr \cup t.du : d.c = y
Free(t, x, o) == IF x # None /\ t.cl[x] = o /\ Idle(t, x) THEN [t EXCEPT !.cl[x] = "N"] ELSE t

\* In English: "Owner(conn, id), inside the step: a bound ID goes to its
\* owner; a released one is stale; otherwise the oldest of the connection's
\* requests whose dispatch has not returned, else Batches. k is the request
\* the event is given to (0: none). The request's own ID is unknown to the
\* machine while it is unbound, so the choice reads only what Go has: the
\* live unbound requests (requests.Machine link.reqs with no ID) and the
\* released ones whose dispatch has not returned (link.unbound, here the du
\* entries not ended by an event), ordered by Attribute: "begin" by the
\* ticket's sequence (here the request's id as a ticket), "sent" by the
\* connection's send sequence, those not yet recorded being absent (the peer
\* cannot have answered them), "live" the live ones only by begin order. A
\* released one that wins is stale; its terminal event moves it to the ended
\* set (Settle), so it is no longer a candidate."
\* Literally: "B, R: the bound and released IDs; else the least key of Pool."
OwnerOf(t, x, id) ==
    LET B == {r \in t.out : r.id = id /\ r.bd}
        R == {r \in t.rel : r.id = id}
        U == {r \in t.out : r.c = x /\ ~r.bd}
        D == {u \in t.du : u.c = x /\ u.by = 0}
        Pool == CASE Attribute = "sent" ->
                       {[key |-> r.sn, id |-> r.id, lv |-> TRUE, o |-> r.o] : r \in {s \in U : s.sn # 0}}
                       \cup {[key |-> u.sn, id |-> u.id, lv |-> FALSE, o |-> "B"] : u \in {v \in D : v.sn # 0}}
                  [] Attribute = "begin" ->
                       {[key |-> r.id, id |-> r.id, lv |-> TRUE, o |-> r.o] : r \in U}
                       \cup {[key |-> u.id, id |-> u.id, lv |-> FALSE, o |-> "B"] : u \in D}
                  [] OTHER -> {[key |-> r.id, id |-> r.id, lv |-> TRUE, o |-> r.o] : r \in U}
        P == CHOOSE p \in Pool : \A q \in Pool : p.key <= q.key
    IN CASE B # {} -> [o |-> (CHOOSE r \in B : TRUE).o, st |-> FALSE, k |-> id]
         [] R # {} -> [o |-> (CHOOSE r \in R : TRUE).o, st |-> TRUE, k |-> id]
         [] Pool # {} -> [o |-> P.o, st |-> ~P.lv, k |-> P.id]
         [] OTHER -> [o |-> "B", st |-> FALSE, k |-> 0]

\* In English: "The event of a request the machine still has without an ID
\* (live and unbound, or released and not yet bound or ended)."
UnboundOwn(t, id) ==
    \/ \E r \in t.out : r.id = id /\ ~r.bd
    \/ \E u \in t.du : u.id = id /\ u.by = 0

\* In English: "A released unbound request that took its terminal event is
\* ended by it (Settle moves it from unbound to ended, marked by the event):
\* it no longer takes events."
SettleD(t, rt, e) ==
    IF Attribute \in {"begin", "sent"} /\ rt.st /\ e.k = "e"
    THEN [t EXCEPT !.du = {IF u.id = rt.k /\ u.by = 0 THEN [u EXCEPT !.by = e.id] ELSE u : u \in @}]
    ELSE t

\* In English: "Base's routing (LedgerStateBlocks C5), on the same state."
C5(x, id) ==
    IF /\ cd.rq # NoQ /\ cd.rq.ph = "bg" /\ cd.rq.c = x
       /\ (~cd.rq.bd \/ cd.rq.tk = id)
       /\ ~\E r \in rq.rel : r.id = id
    THEN "C" ELSE "B"

\* In English: "The rank rule: a Batches claim waits for no request and no
\* candidate claim (35.15 #1)."
Grant(t, x) ==
    CASE Rank = "rank" -> Idle(t, x) /\ t.cl[x] # "C"
      [] Rank = "idle" -> Idle(t, x)
      [] OTHER -> TRUE
ClaimB(t, x) ==
    LET t1 == IF Rank = "symmetric"
              THEN Drop(t, {r \in t.out : r.c = x /\ r.o = "C"}) ELSE t
    IN [t1 EXCEPT !.cl[x] = "B"]

\* In English: "The alternative's rule (35.29-35.31)."
AltOk(t, y) ==
    CASE AltRule = "narrow" -> Grant(t, y) /\ t.cl[y] = "N"
      [] AltRule \in {"idle", "released"} -> Grant(t, y) /\ t.cl[y] = "N" /\ ~Undrained(t, y)
      [] OTHER -> t.cl[y] \in {"N", "B"}

-----------------------------------------------------------------------------
\* batches.Machine

\* In English: "The capacity reading and its version: the end count, and
\* whether a caller need not wait. The version rises on every change: the
\* end count rises exactly when the batch turns idle."
Snap(m) == [e |-> m.ends, i |-> ~m.on /\ ~m.cont]
Ver(rd) == 2 * rd.e + (IF rd.i THEN 0 ELSE 1)
Bump(m) == IF ~Snap(bt).i /\ Snap(m).i THEN [m EXCEPT !.ends = @ + 1] ELSE m

\* In English: "Released batch requests whose RequestRange has not returned
\* keep a deadline (#7026)."
Orph(R) == IF KeepUnbound
           THEN {[id |-> r.id, c |-> r.c, dl |-> "on"] : r \in {s \in R : s.o = "B" /\ ~s.bd}}
           ELSE {}

AltLapsed(t, m) == m.on /\ m.sh # None /\ t.cl[m.sh] # "B"
Lapsed(t, m) == m.on /\ (t.cl[m.c] # "B" \/ (AltLapse = "batch" /\ AltLapsed(t, m)))

\* In English: "Tear the batch down: its two tickets are released, their
\* claims end once idle, its held blocks go; with retry and headers queued
\* a continuation is due unless sealed."
TearR(t, m) == {r \in t.out : r.id \in {m.tk, m.shk} /\ r.id # 0}
TearT(t, m) ==
    LET t1 == Drop(t, TearR(t, m))
    IN [t1 EXCEPT !.cl = [x \in Conns |->
                            IF x \in {m.c, m.sh} /\ t1.cl[x] = "B" /\ Idle(t1, x)
                            THEN "N" ELSE t1.cl[x]]]
TearM(t, m, retry) ==
    [m EXCEPT !.on = FALSE, !.c = None, !.tk = 0, !.sh = None, !.shk = 0,
              !.al = FALSE, !.held = {}, !.vf = {}, !.pdl = "off",
              !.nt = {}, !.cp = 0, !.fl = 0, !.pf = FALSE, !.lk = 0,
              !.orph = @ \cup Orph(TearR(t, m)),
              !.cont = @ \/ (retry /\ m.hq > 0 /\ ~m.sealed)]
Tear(t, m, retry) == [t |-> TearT(t, m), m |-> TearM(t, m, retry)]

\* In English: "The batch side of a candidate's claim (a sibling call in
\* the same step): the primary's claim lapsed tears the batch down; the
\* alternative's alone drops the alternative, its delivered blocks kept as
\* the primary's (35.31 #2)."
OnLapse(t, m) ==
    CASE Lapsed(t, m) -> Tear(t, m, FALSE)
      [] AltLapsed(t, m) ->
           LET R == {r \in t.out : r.id = m.shk} IN
           [t |-> Drop(t, R),
            m |-> [m EXCEPT !.sh = None, !.shk = 0, !.al = TRUE,
                            !.lk = IF VerifyErr = "fault" THEN m.shk ELSE @,
                            !.orph = @ \cup Orph(R),
                            !.held = IF AltLapse = "alt"
                                     THEN {IF b.tk = m.shk THEN [b EXCEPT !.tk = m.tk] ELSE b : b \in @}
                                     ELSE @]]
      [] OTHER -> [t |-> t, m |-> m]
AltTear(t, m) == Lapsed(t, m) /\ t.cl[m.c] = "B"

\* In English: "Tear the batch down for an input of caller p whose shell
\* decides the retry (an expiry, a failed send). With RetryBy "shell" the
\* teardown makes no continuation due: Dingo's machine tears the batch down
\* and the shell, in a later input of the same caller, asks for the retry
\* (Ranges.Continue, shell_ranges.go:428) if headers are queued; p owes that
\* decision until it makes it (bt.rt). With "tear" the teardown makes the
\* continuation due itself."
\* Literally: "Tear with the retry in it, or Tear without it and p added to
\* the owed retries when headers are queued and the machine is not sealed."
TearBy(p, t, m) ==
    LET d == Tear(t, m, RetryBy = "tear")
    IN [t |-> d.t,
        m |-> IF RetryBy = "shell" /\ m.hq > 0 /\ ~m.sealed
              THEN [d.m EXCEPT !.rt = @ \cup {p}] ELSE d.m]

\* In English: "Take blocks bl for the chain at the batch's stamp: emitted
\* now, or (InsertAck) queued while an insert is in flight."
TakeIns(m, bl) ==
    LET sq == m.sq + 1 IN
    IF InsertAck /\ m.ins # 0
    THEN [m |-> [m EXCEPT !.sq = sq, !.rdy = Append(@, [sq |-> sq, g |-> m.g, bl |-> bl])],
          e |-> <<>>]
    ELSE [m |-> [m EXCEPT !.sq = sq, !.ins = sq], e |-> <<EIns(sq, m.g, bl)>>]

\* In English: "A copy of the block with hash h is held, or in verification,
\* for the same batch (35.30 #2): the duplicate check."
Dup(S, h, T) ==
    /\ AltDedupe # "none" /\ h # 0
    /\ \E b \in S : b.h = h /\ (AltDedupe = "buffer" \/ b.tk \in T)
\* In English: "The same block is already held, or in verification, for the
\* same batch, whatever the dedupe rule."
Noted(m, h, T) == h # 0 /\ \E b \in m.held \cup m.vf : b.h = h /\ b.tk \in T

\* In English: "Hold a block, arrived at stamp g, unless (DedupeAt
\* "verified") a copy is held for the same batch."
Hold(held, id, h, g, T) ==
    IF DedupeAt = "verified" /\ Dup(held, h, T)
    THEN held
    ELSE held \cup {[tk |-> id, h |-> h, ag |-> g]}

Cur(t, m, id) == m.on /\ id \in {m.tk, m.shk} /\ id # 0 /\ \E r \in t.out : r.id = id
CurE(t, m, id, c) ==
    IF AltEndBy = "conn"
    THEN m.on /\ c \in {m.c, m.sh} /\ \E r \in t.out : r.id = id /\ r.o = "B"
    ELSE Cur(t, m, id)
Reserve(t, k) == [t EXCEPT !.out = {IF r.id = k THEN [r EXCEPT !.rs = TRUE] ELSE r : r \in @}]

\* In English: "The copies of the batch's block that arrived and the ones
\* whose verification failed are counted (only where a copy can be lost)."
Track == VerifyErr # "off" \/ NoteScope = "batch"

\* In English: "The range end of a primary whose block failed verification
\* while an alternative runs (VerifyErr "fault"): the primary's request
\* ends and the alternative becomes the batch's primary, its copies held
\* for it."
Handoff(t, m, id) ==
    [t |-> Free(EndEarly(t, id), m.c, "B"),
     m |-> [m EXCEPT !.c = m.sh, !.tk = m.shk, !.sh = None, !.shk = 0, !.pf = FALSE],
     e |-> <<>>, pe |-> FALSE, ae |-> FALSE, le |-> FALSE, lnr |-> FALSE]

\* In English: "A range end of the batch: the primary's ends it, or the
\* alternative's, arriving first, is promoted (35.29) and the losing
\* primary stays reserved. The batch's blocks are taken for the chain;
\* none means a resync; the headers drain once the blocks are taken
\* (HeldFetched); the connection is offered for a replay at the stamp; a
\* continuation is woken if headers remain."
Done0(t, m, id, c) ==
    LET ins == {b \in m.held : b.tk \in {m.tk, m.shk}}
        prom == IF AltEndBy = "conn" THEN c = m.sh ELSE id = m.shk
        t0 == EndEarly(t, id)
        \* the promoted alternative's own dispatch may still be out: its
        \* release at the batch's end keeps its deadline, as a teardown keeps
        \* an orphan's (batches/orphans.go release, with the batch's deadline
        \* cleared by the range end)
        altOrph == IF KeepUnbound /\ prom /\ \E r \in t.out : r.id = m.shk /\ ~r.bd
                   THEN {[id |-> m.shk, c |-> m.sh, dl |-> "on"]} ELSE {}
        t1 == IF prom THEN Free(Free(Reserve(t0, m.tk), m.sh, "B"), m.c, "B")
              ELSE TearT(t0, m)
        applied == ins # {}
        hq == IF applied /\ HeldFetched THEN 0 ELSE m.hq
        m0 == IF prom THEN [TearM([t0 EXCEPT !.out = {}], m, FALSE) EXCEPT !.orph = @ \cup altOrph]
              ELSE TearM(t0, m, FALSE)
        m1 == [m0 EXCEPT !.hq = hq, !.cont = hq > 0 /\ ~m.sealed]
        I == IF applied THEN TakeIns(m1, {[h |-> b.h, tk |-> b.tk, ag |-> b.ag] : b \in ins})
             ELSE [m |-> m1, e |-> <<>>]
    IN [t |-> t1, m |-> I.m,
        e |-> I.e \o (IF applied THEN <<>> ELSE <<EResync(c)>>) \o <<ERep(c, m.g)>>
                  \o (IF I.m.cont THEN <<EWake>> ELSE <<>>),
        pe |-> prom /\ ~applied,
        ae |-> ~prom /\ m.al /\ ~applied /\ (~Track \/ m.cp > m.fl),
        le |-> Track /\ m.cp > m.fl /\ ~applied,
        lnr |-> Track /\ m.cp > m.fl /\ ~applied /\ ~I.m.cont]

\* In English: "A range end: a failed primary's hands over (VerifyErr
\* "fault"), any other is Done0."
Done(t, m, id, c) ==
    IF VerifyErr = "fault" /\ id = m.tk /\ m.pf /\ m.sh # None /\ AltEndBy = "ticket"
    THEN Handoff(t, m, id)
    ELSE Done0(t, m, id, c)

\* In English: "Connections that may take the alternative now."
Draining(m, y) ==
    \/ srv[y] # <<>>
    \/ \E z \in m.orph : z.c = y
    \/ \E p \in Procs : \E i \in 1..Len(fx[p]) : fx[p][i].k = "SendRange" /\ fx[p][i].c = y
\* In English: "Peer y has observed range r's end header (r = 0: a fork
\* range, always served)."
HasRange(y, r) == r = 0 \/ env.seen[y] >= 2 * r
\* In English: "The alternative's peer rule (#7071): y has observed the
\* range's end header, or with the mutation only its start."
AltSees(y, r) == IF AltPeers = "end" THEN HasRange(y, r) ELSE env.seen[y] >= 2 * r - 1
AltYs(t, x, r) == {y \in Conns \ {x} : up[y] /\ y # env.stuck /\ AltOk(t, y) /\ AltSees(y, r)}

\* In English: "Begin the alternative on y under its own Batches claim."
BeginAlt(t, m, y) ==
    LET id == t.nx + 1 IN
    [t |-> Begun(ClaimB(t, y), y, "B"), m |-> [m EXCEPT !.sh = y, !.shk = id],
     e |-> <<ESend(id, y, m.rg, "A")>>,
     busy |-> t.cl[y] # "N" \/ ~Idle(t, y), drain |-> Draining(m, y),
     short |-> ~HasRange(y, m.rg)]

\* In English: "Begin the batch on x: claim and begin in one step under the
\* rank rule, arm the primary's deadline, send the range."
BeginB(t, m, x) ==
    LET id == t.nx + 1 IN
    [t |-> Begun(ClaimB(t, x), x, "B"),
     m |-> [m EXCEPT !.on = TRUE, !.c = x, !.tk = id, !.sh = None, !.shk = 0,
                     !.al = FALSE, !.cont = FALSE, !.pdl = "on"],
     e |-> <<ESend(id, x, m.rg, "B")>>]

\* In English: "A start by a continuation is refused once sealed; a direct
\* start too with SealRefuses (#7028)."
Gated(p, m) == m.sealed /\ (p # "in" \/ SealRefuses)

-----------------------------------------------------------------------------
\* candidates.Machine

DiscT(t, q) ==
    IF q = NoQ THEN t
    ELSE Free(Drop(t, {r \in t.out : r.o = "C" /\ r.id = q.tk /\ q.tk # 0}), q.c, "C")
QMine(x) == cd.rq # NoQ /\ cd.rq.c = x

\* In English: "Begin the requested candidate on x, its deadline armed
\* (35.16 #5), and send."
BeginC(t, q, x) ==
    LET id == t.nx + 1 IN
    [t |-> Begun(t, x, "C"),
     q |-> [q EXCEPT !.rq.ph = "bg", !.rq.tk = id, !.rq.dl = "on"],
     e |-> <<ESend(id, x, 0, "C")>>]

\* In English: "The candidate's side of an event routed to it."
CandEff(t, x, id, k, st) ==
    LET q == cd.rq
        mine == /\ ~st /\ q # NoQ /\ q.c = x /\ ~\E r \in t.rel : r.id = id
                /\ \/ q.ph = "cl"
                   \/ /\ q.ph = "bg" /\ (~q.bd \/ q.tk = id)
                      /\ \E r \in t.out : r.id = q.tk
        other == k = "e" /\ \E r \in t.out : r.id = id /\ r.o = "C"
    IN CASE ~mine /\ other -> [t |-> Free(Ended(t, id), x, "C"), q |-> cd, cfor |-> FALSE, e |-> <<>>]
         [] ~mine -> [t |-> t, q |-> cd, cfor |-> FALSE, e |-> <<>>]
         [] k = "b" -> [t |-> t, q |-> [cd EXCEPT !.rq.got = TRUE], cfor |-> id # q.tk, e |-> <<>>]
         [] OTHER ->
              LET t1 == DiscT(Ended(t, q.tk), q) IN
              [t |-> IF TrackDr /\ AltRule = "idle" /\ ~q.bd /\ q.tk # 0
                     THEN [t1 EXCEPT !.du = @ \cup {[id |-> q.tk, c |-> x, by |-> id, sn |-> SnOf(t, q.tk)]}]
                     ELSE t1,
               q |-> [cd EXCEPT !.rq = NoQ, !.fe = @ + IF q.got THEN 1 ELSE 0],
               cfor |-> id # q.tk,
               e |-> IF q.got THEN <<EFork>> ELSE <<>>]

-----------------------------------------------------------------------------
\* The shell

\* In English: "p is between calls: nothing pending, and no retry decision
\* owed (RetryBy "shell"): the shell's call has returned."
Rest(p) == fx[p] = <<>> /\ todo[p] = <<>> /\ p \notin bt.rt
\* In English: "p has nothing pending but perhaps a retry decision it owes."
Settled(p) == fx[p] = <<>> /\ todo[p] = <<>>
\* In English: "p may act: always, or with "locked" only while no other
\* caller is in the middle of a run."
Can(p) == Perform # "locked" \/ \A q \in Procs \ {p} : Rest(q)
\* In English: "The fork loop is inside a switch, holding chainsyncMutex:
\* from Take until its Install's effects are performed (Install returns
\* after its shell performs them)."
FkBody == ForkOn /\ (pc["fk"] \in {"ia", "ir", "rs", "it"} \/ ~Rest("fk"))
\* In English: "Intake may start a call: chainsyncMutex is free."
CsFree == ~FkBody

\* In English: "One coordinator step by p: the machines take their new
\* values; the step's effects, then the capacity publish if the reading
\* changed, then (Gauges) the gauges at a new version if they changed,
\* become p's pending items, ahead of any it already had (only a
\* result step can leave some, under "depth")."
GView(t, m) == [n |-> Cardinality(t.out), s |-> IF m.on THEN m.c ELSE None]
Out(p, t, m, q, E, h, a) ==
    LET m1 == Bump(m)
        pub == IF Snap(m1) # Snap(bt) THEN <<EPub(Snap(m1))>> ELSE <<>>
        gch == Gauges # "off" /\ GView(t, m1) # GView(rq, bt)
        m2 == IF gch THEN [m1 EXCEPT !.gv = @ + 1] ELSE m1
        gset == IF gch THEN <<ESetG(m2.gv, GView(t, m1))>> ELSE <<>>
    IN /\ rq' = t /\ bt' = m2 /\ cd' = q
       /\ fx' = [fx EXCEPT ![p] = (E \o pub \o gset) \o @]
       /\ hist' = h /\ act' = a

Go(p, l) == pc' = [pc EXCEPT ![p] = l]
GoHome(p) == /\ pc' = [pc EXCEPT ![p] = Home(p)] /\ arg' = [arg EXCEPT ![p] = NoArg]

\* In English: "A result of p's effect, queued for p: at the end of its
\* round, or with "depth" at the front, stepped before anything else."
Push(p, r) == todo' = [todo EXCEPT ![p] = IF Perform = "depth" THEN <<r>> \o @ ELSE Append(@, r)]

-----------------------------------------------------------------------------
\* Performing an effect (one step, no lock)

\* In English: "RequestRange: on a closed connection it fails; on a
\* blocking stalled one it waits until the connection closes; on a mute one
\* it returns with nothing to come; otherwise the peer queues the block
\* and the range end, or the range end alone (NoBlocks) if it has not
\* observed the range's end header. Its result is p's next input."
Answer(id, h, s) == <<[id |-> id, k |-> "b", h |-> h, s |-> s],
                      [id |-> id, k |-> "e", h |-> h, s |-> s]>>
\* In English: "The result of the call e, queued for p. With SendOrder
\* "machine" the caller first steps Called(conn, seq), at the front of what it
\* has queued (the shell takes the lock as soon as the call returns), then the
\* result (Sent); with "machine-sent" Called follows the result, so the turn
\* is held until Sent is stepped. Otherwise only the result."
\* Literally: "todo[p] gets a Called item for the call's connection and sequence
\* ahead of everything, then the result as Push puts it; for "machine-sent" the
\* Called item after the result; for the other orders, only the result."
PushSend(p, e, r) ==
    LET called == [R0 EXCEPT !.k = "Called", !.c = e.c, !.sq = e.sq]
        res == IF Perform = "depth" THEN <<r>> \o todo[p] ELSE Append(todo[p], r)
    IN CASE ~Mach -> Push(p, r)
         [] SendOrder = "machine-sent" ->
              todo' = [todo EXCEPT ![p] = IF Perform = "depth" THEN <<r, called>> \o @
                                          ELSE Append(Append(@, r), called)]
         [] OTHER -> todo' = [todo EXCEPT ![p] = <<called>> \o res]
PerfSend(p, e) ==
    LET x == e.c
        res(k) == [R0 EXCEPT !.k = k, !.tk = e.tk, !.s = e.s]
        \* the call is out of the recorded order: its sequence is not the
        \* next one on the connection (only where a sequence was recorded);
        \* with the turn in the machine, a number below one already called,
        \* on a connection still open (a call on a closed one fails and
        \* reaches no peer)
        late == IF Mach THEN up[x] /\ e.sq <= env.iss[x]
                ELSE SendOrder \in {"turn", "free", "keep"} /\ e.sq # env.iss[x] + 1
    IN /\ hist' = [hist EXCEPT !.sendOrd = @ \/ late]
       /\ CASE ~up[x] -> PushSend(p, e, res("RequestFailed")) /\ UNCHANGED <<srv, ch>>
            [] env.stuck = x /\ Stall = "block" -> FALSE
            [] env.stuck = x -> PushSend(p, e, res("Bound")) /\ UNCHANGED <<srv, ch>>
            [] OTHER -> /\ srv' = [srv EXCEPT ![x] = @ \o
                                         IF HasRange(x, e.h) THEN Answer(e.tk, e.h, e.s)
                                         ELSE <<Answer(e.tk, e.h, e.s)[2]>>]
                        /\ PushSend(p, e, res("Bound")) /\ UNCHANGED <<ch>>

\* In English: "A recorded send may call RequestRange: with SendOrder "turn"
\* only when every send recorded before it on its connection has returned
\* (the connection's turn is its sequence); with "free" at any time; with
\* "none" there is nothing recorded. With SendOrder "machine" the caller's
\* last read of the view said so (tw, "go"); "machine-free" never waits."
\* Literally: "e.sq is not 0 and, for "turn", is one past the calls made."
SendReady(p, e) ==
    CASE SendOrder \in {"turn", "keep"} -> e.sq # 0 /\ e.sq = env.iss[e.c] + 1
      [] SendOrder \in {"free", "machine-free"} -> e.sq # 0
      [] Mach -> e.sq # 0 /\ env.tw[p].ph = "go"
      [] OTHER -> TRUE   \* "none", "atomic"

\* In English: "p must step a Called before anything else: it is the first of
\* its queued results. A caller does nothing but this between RequestRange
\* returning and the step."
\* Literally: "the head of todo[p] is a Called item."
CalledNext(p) == todo[p] # <<>> /\ Head(todo[p]).k = "Called"
\* In English: "The send at the head of p's pending effects is recorded and has
\* not been called yet (SendOrder "machine"): it is waiting for its turn, or
\* about to read the view."
\* Literally: "machine order, p has no Called to step, and the head of fx[p] is a
\* SendRange with a sequence."
WaitsTurn(p) ==
    /\ Mach /\ ~CalledNext(p) /\ fx[p] # <<>>
    /\ Head(fx[p]).k = "SendRange" /\ Head(fx[p]).sq # 0

\* In English: "Sending(k): the shell, about to call RequestRange for the
\* SendRange at the head of its pending effects, tells the coordinator, in
\* a step under the lock, that ticket k is the next one sent on its
\* connection. The requests machine gives it the connection's next send
\* sequence, on the live request or the released unbound one. The step is
\* the caller's own input; no effect comes of it. Until the call has been
\* made the caller is not at rest."
\* Literally: "head of fx[p] is a SendRange with sq = 0; rq.sq[c] rises by one
\* and the request of the ticket carries it; the effect keeps it."
SendRecord(p) ==
    /\ (SendOrder \in {"turn", "free", "keep"} \/ Mach) /\ p \in Procs /\ fx[p] # <<>> /\ Can(p)
    /\ ~CalledNext(p)
    /\ Perform = "depth" => todo[p] = <<>>
    /\ LET e == Head(fx[p])
           n == rq.sq[e.c] + 1
       IN /\ e.k = "SendRange" /\ e.sq = 0
          /\ rq' = Recorded(rq, e.tk, e.c, n)
          /\ fx' = [fx EXCEPT ![p] = <<[e EXCEPT !.sq = n]>> \o Tail(@)]
          /\ act' = [input |-> "Sending", by |-> p, id |-> e.tk, conn |-> e.c, seq |-> n]
    /\ UNCHANGED <<pc, arg, todo, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>

\* In English: "The loops' contexts are cancelled: the batch loop's and the
\* fork loop's by Close's step k4, the timer driver's by its own cancel. Intake
\* and the subscriber are stopped at rest before it, so have no send waiting."
CtxDone(p) ==
    \/ p = "fw" /\ env.fwc
    \/ p = "fk" /\ env.fkc
    \/ p = "tm" /\ env.tmc

\* In English: "TurnObserve (SendOrder "machine"): the caller about to call
\* RequestRange for its recorded send reads, in one hold of the shell's lock,
\* the view (may this send call now: MayCall) and the shell's current change
\* signal. If it may, it calls; if not, it waits on the signal it read, with
\* no lock."
\* Literally: "head of fx[p] is a recorded SendRange, tw[p] idle: tw[p] becomes
\* go if MayCall, else awaiting the current signal."
TurnObserve(p) ==
    /\ WaitsTurn(p) /\ SendOrder # "machine-split" /\ env.tw[p].ph = "idle" /\ Can(p)
    /\ Perform = "depth" => todo[p] = <<>>
    /\ LET e == Head(fx[p])
           may == SendOrder = "machine-free" \/ MayCall(rq, e.c, e.sq)
       IN /\ env' = [env EXCEPT !.tw[p] = IF may THEN [NoTw EXCEPT !.ph = "go"]
                                           ELSE [ph |-> "aw", tk |-> e.tk, ok |-> FALSE],
                                !.rg = IF may THEN @ ELSE @ \cup {e.tk}]
          /\ act' = [shell |-> "TurnObserve", by |-> p, conn |-> e.c, seq |-> e.sq, may |-> may]
    /\ UNCHANGED <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, hist>>

\* In English: "TurnView and TurnSignal (SendOrder "machine-split", mutation):
\* the view is read in one hold and the signal in another, so a step that
\* changes the view and swaps the signal can fall between the two, leaving the
\* caller waiting on a signal nobody will close."
TurnView(p) ==
    /\ WaitsTurn(p) /\ SendOrder = "machine-split" /\ env.tw[p].ph = "idle" /\ Can(p)
    /\ Perform = "depth" => todo[p] = <<>>
    /\ LET e == Head(fx[p]) IN
       /\ env' = [env EXCEPT !.tw[p] = [ph |-> "v", tk |-> e.tk, ok |-> MayCall(rq, e.c, e.sq)]]
       /\ act' = [shell |-> "TurnView", by |-> p, conn |-> e.c, seq |-> e.sq]
    /\ UNCHANGED <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, hist>>
TurnSignal(p) ==
    /\ WaitsTurn(p) /\ SendOrder = "machine-split" /\ env.tw[p].ph = "v" /\ Can(p)
    /\ env' = [env EXCEPT !.tw[p] = IF env.tw[p].ok THEN [NoTw EXCEPT !.ph = "go"]
                                     ELSE [ph |-> "aw", tk |-> env.tw[p].tk, ok |-> FALSE],
                          !.rg = IF env.tw[p].ok THEN @ ELSE @ \cup {env.tw[p].tk}]
    /\ act' = [shell |-> "TurnSignal", by |-> p]
    /\ UNCHANGED <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, hist>>

\* In English: "TurnCancel: the caller's context ends while its send waits on
\* the signal (the wait selects on the signal and the context): Close
\* cancelled the loop's (CtxDone), or, once in a run, the context of any
\* caller's call ended (UNSOURCED: Dingo's calls take the context of the
\* callback that makes them). The send is never made, its turn
\* is passed (Called with never set) after its failure has been applied, and it
\* ends as a failed send. With "machine-never" the turn is not passed, with
\* "machine-neverearly" it is passed before the failure (mutations)."
\* Literally: "head of fx[p] is a recorded SendRange awaiting the signal, the
\* context done or the one spontaneous end unused: the effect is dropped,
\* Called(never) and RequestFailed are queued."
TurnCancel(p) ==
    /\ WaitsTurn(p) /\ (CtxDone(p) \/ env.cx = 0) /\ env.tw[p].ph = "aw" /\ Can(p)
    /\ Perform = "depth" => todo[p] = <<>>
    /\ LET e == Head(fx[p])
           called == [R0 EXCEPT !.k = "Called", !.c = e.c, !.sq = e.sq, !.nv = TRUE]
           failed == [R0 EXCEPT !.k = "RequestFailed", !.tk = e.tk, !.s = e.s]
           \* the failure first: the request of a send never made is still
           \* unbound, with a sequence below those of the sends behind it, and
           \* would be given the event of the next send the peer answers
           ins == CASE SendOrder = "machine-never" -> <<failed>>
                    [] SendOrder = "machine-neverearly" -> <<called, failed>>
                    [] OTHER -> <<failed, called>>
       IN /\ todo' = [todo EXCEPT ![p] = IF Perform = "depth" THEN ins \o @ ELSE @ \o ins]
          /\ act' = [shell |-> "TurnCancel", by |-> p, id |-> e.tk, conn |-> e.c, seq |-> e.sq]
    /\ fx' = [fx EXCEPT ![p] = Tail(@)]
    /\ env' = [env EXCEPT !.tw[p] = NoTw, !.rg = @ \ {Head(fx[p]).tk},
                          !.cx = IF CtxDone(p) THEN @ ELSE 1]
    /\ UNCHANGED <<pc, arg, rq, bt, cd, ch, cap, gg, rp, srv, up, hist>>

\* In English: "Called(conn, n), one coordinator step by p, the sender, right
\* after its RequestRange returned (or for a send it never made): the
\* requests machine moves the connection's next number past every consecutive
\* returned one. If that changes the view (the next number moved), the shell
\* swaps its change signal under the lock (the callers registered on it are
\* set aside) and the old one is closed by an effect performed after the unlock
\* (Fire), which wakes them. With "machine-quiet" it is not."
\* Literally: "head of todo[p] is a Called; rq takes Called(c, sq); if the next
\* number or a line changed, the registered set is emptied and, if it was not
\* empty, Fire(that set) is p's first effect."
CalledStep(p) ==
    /\ p \in Procs /\ CalledNext(p) /\ Can(p)
    /\ LET r == Head(todo[p])
           t1 == Called(rq, r.c, r.sq)
           sw == (t1.tn # rq.tn \/ t1.ln # rq.ln) /\ SendOrder # "machine-quiet"
       IN /\ rq' = t1
          /\ todo' = [todo EXCEPT ![p] = Tail(@)]
          /\ env' = IF sw THEN [env EXCEPT !.rg = {}] ELSE env
          /\ fx' = IF sw /\ env.rg # {} THEN [fx EXCEPT ![p] = <<EFire(env.rg)>> \o @] ELSE fx
          /\ act' = [input |-> "Called", by |-> p, conn |-> r.c, seq |-> r.sq,
                     never |-> r.nv, next |-> t1.tn[r.c]]
    /\ UNCHANGED <<pc, arg, bt, cd, ch, cap, gg, rp, srv, up, hist>>

\* In English: "The chain insert: with InsertPin the stamp is checked under
\* the generation pin, atomically with the write, and a stale one dropped.
\* Recorded: a stale stamp inserted, a block inserted twice at one
\* generation, an insert performed after a later-emitted one, a block
\* inserted under a stamp other than the one it arrived at."
PerfIns(p, e) ==
    LET ok == ~InsertPin \/ e.g = ch.gen
        twice == \E b \in e.bl : b.h # 0 /\ ([h |-> b.h, g |-> ch.gen] \in ch.ap
                                            \/ \E c \in e.bl : c # b /\ c.h = b.h)
    IN /\ ch' = IF ok
                THEN [ch EXCEPT !.n = @ + Cardinality(e.bl), !.last = e.sq,
                                !.ap = @ \cup {[h |-> b.h, g |-> ch.gen] : b \in {c \in e.bl : c.h # 0}}]
                ELSE [ch EXCEPT !.last = e.sq]
       /\ hist' = [hist EXCEPT !.staleIns = @ \/ (ok /\ e.g # ch.gen),
                               !.foreign = @ \/ (ok /\ \E b \in e.bl : b.ag # e.g),
                               !.dup = @ \/ (ok /\ twice),
                               !.insOrder = @ \/ e.sq < ch.last]
       /\ IF InsertLost THEN UNCHANGED todo
          ELSE Push(p, [R0 EXCEPT !.k = "Inserted", !.sq = e.sq])
       /\ UNCHANGED srv

\* In English: "The capacity receiver keeps a reading only if it is not
\* older by its version rule; a parked waiter is woken if the end count it
\* reads moved. Recorded: a reading older than the one held accepted."
CapTake(rd) ==
    CASE CapVersion = "view" -> Ver(rd) >= Ver(cap.now)
      [] CapVersion = "ends" -> rd.e >= cap.now.e
      [] OTHER -> TRUE
PerfPub(e) ==
    LET ok == CapTake(e.rd) IN
    /\ cap' = IF ok
              THEN [now |-> e.rd,
                    bc |-> cap.bc \/ (CapOn /\ pc["wt"] = "pk" /\ e.rd.e # cap.now.e)]
              ELSE cap
    /\ hist' = [hist EXCEPT !.older = @ \/ (ok /\ Ver(e.rd) < Ver(cap.now))]

\* In English: "The replay slot keeps an offer unless (ReplayVersion) it is
\* of an older generation than the chain's. An offer can also go stale in
\* the slot: the rollback is chain I/O, outside the coordinator, so the
\* taker checks again."
PerfRep(e) ==
    LET ok == ~ReplayVersion \/ e.g >= ch.gen IN
    /\ rp' = IF ok THEN [c |-> e.c, g |-> e.g] ELSE rp
    /\ UNCHANGED hist

\* In English: "The gauge receiver keeps a write unless (Gauges "version")
\* it is older than the version it shows. Recorded: an older write taken."
PerfGauge(e) ==
    LET ok == Gauges = "none" \/ e.gv >= gg.v IN
    /\ gg' = IF ok THEN [v |-> e.gv, n |-> e.gd.n, s |-> e.gd.s] ELSE gg
    /\ hist' = [hist EXCEPT !.gOld = @ \/ (ok /\ e.gv < gg.v)]

Perform1(p) ==
    /\ p \in Procs /\ fx[p] # <<>> /\ Can(p) /\ ~CalledNext(p)
    /\ Perform = "depth" => todo[p] = <<>>
    /\ LET e == Head(fx[p]) IN
       /\ e.k = "SendRange" => SendReady(p, e)
       /\ fx' = [fx EXCEPT ![p] = Tail(@)]
       /\ act' = IF e.k = "SetGauges"
                 THEN [perform |-> e.k, by |-> p, version |-> e.gv, inFlight |-> e.gd.n,
                       selected |-> e.gd.s]
                 ELSE [perform |-> e.k, by |-> p, id |-> e.tk, conn |-> e.c, h |-> e.h,
                       stamp |-> e.g, seq |-> e.sq, ends |-> e.rd.e, idle |-> e.rd.i,
                       woke |-> {q \in Procs : env.tw[q].ph = "aw" /\ env.tw[q].tk \in e.ws}]
       /\ CASE e.k = "SendRange" ->
                 /\ PerfSend(p, e) /\ UNCHANGED <<cap, gg, rp>>
                 /\ env' = IF Mach THEN [env EXCEPT !.iss[e.c] = IF e.sq > @ THEN e.sq ELSE @,
                                                    !.tw[p] = NoTw]
                           ELSE IF SendOrder \in {"none", "atomic"} \/ (SendOrder = "keep" /\ ~up[e.c]) THEN env
                           ELSE [env EXCEPT !.iss[e.c] = @ + 1]
            [] e.k = "InsertBlocks" ->
                 PerfIns(p, e) /\ UNCHANGED <<cap, gg, rp, env>>
            [] e.k = "RecycleConn" ->
                 /\ env' = [env EXCEPT !.rcq = @ \cup {e.c}, !.nrc = @ + 1]
                 /\ UNCHANGED <<todo, srv, ch, cap, gg, rp, hist>>
            [] e.k = "Resync" ->
                 /\ env' = [env EXCEPT !.rsy = @ + 1]
                 /\ UNCHANGED <<todo, srv, ch, cap, gg, rp, hist>>
            [] e.k = "WakeLoop" ->
                 /\ env' = [env EXCEPT !.wake = TRUE]
                 /\ UNCHANGED <<todo, srv, ch, cap, gg, rp, hist>>
            [] e.k = "ForkReady" ->
                 /\ env' = [env EXCEPT !.frk = TRUE]
                 /\ UNCHANGED <<todo, srv, ch, cap, gg, rp, hist>>
            [] e.k = "PublishCapacity" ->
                 PerfPub(e) /\ UNCHANGED <<todo, srv, ch, gg, rp, env>>
            [] e.k = "OfferReplay" ->
                 PerfRep(e) /\ UNCHANGED <<todo, srv, ch, cap, gg, env>>
            [] e.k = "Verify" ->
                 \E er \in IF VerifyErr # "off" /\ env.vfl = 0 THEN BOOLEAN ELSE {FALSE} :
                   /\ Push(p, [R0 EXCEPT !.k = "Verified", !.tk = e.tk, !.h = e.h, !.g = e.g,
                                         !.er = er])
                   /\ env' = IF er THEN [env EXCEPT !.vfl = 1] ELSE env
                   /\ UNCHANGED <<srv, ch, cap, gg, rp, hist>>
            [] e.k = "SetGauges" ->
                 PerfGauge(e) /\ UNCHANGED <<todo, srv, ch, cap, rp, env>>
            [] e.k = "Fire" ->
                 /\ env' = [env EXCEPT !.tw = [q \in Procs |->
                                IF env.tw[q].ph = "aw" /\ env.tw[q].tk \in e.ws
                                THEN NoTw ELSE env.tw[q]]]
                 /\ UNCHANGED <<todo, srv, ch, cap, gg, rp, hist>>
    /\ rq' = IF SendOrder = "atomic" /\ Head(fx[p]).k = "SendRange"
             THEN Recorded(rq, Head(fx[p]).tk, Head(fx[p]).c, rq.sq[Head(fx[p]).c] + 1)
             ELSE rq
    /\ UNCHANGED <<pc, arg, bt, cd, up>>

-----------------------------------------------------------------------------
\* Results stepped as inputs (one coordinator step each)

\* In English: "Bound: the ticket is bound (a candidate's deadline re-armed
\* at its bind); an orphan's dispatch has returned; at the primary's bind
\* the alternative is begun (35.29) if a connection may take it."
StepBound(p, r) ==
    LET tk == r.tk
        t1 == BoundT(rq, tk, IF r.s = "C" THEN "C" ELSE "B")
        m0 == [bt EXCEPT !.orph = {z \in @ : z.id # tk}]
        q1 == IF cd.rq # NoQ /\ cd.rq.tk = tk
              THEN [cd EXCEPT !.rq.bd = TRUE, !.rq.dl = "on"] ELSE cd
        live == bt.on /\ bt.tk = tk /\ bt.sh = None
        Ys == AltYs(t1, bt.c, bt.rg)
        a == [input |-> "Bound", by |-> p, id |-> tk, alt |-> None]
    IN IF Alternative /\ AltAfterBind /\ live /\ Ys # {}
       THEN \E y \in Ys :
              LET b == BeginAlt(t1, m0, y) IN
              Out(p, b.t, b.m, q1, b.e,
                  [hist EXCEPT !.altBusy = @ \/ b.busy, !.altDrain = @ \/ b.drain,
                               !.altShort = @ \/ b.short,
                               !.refetch = @ \/ bt.rg \in Fetched],
                  [a EXCEPT !.alt = y])
       ELSE Out(p, t1, m0, q1, <<>>, hist, a)

\* In English: "RequestFailed: the ticket ends; the primary's tears the
\* batch down with a retry; the alternative's drops it; the candidate's
\* discards it; an orphan's is forgotten."
StepFailed(p, r) ==
    LET tk == r.tk
        t0 == Ended(rq, tk)
        m0 == [bt EXCEPT !.orph = {z \in @ : z.id # tk}]
        a == [input |-> "RequestFailed", by |-> p, id |-> tk]
    IN CASE bt.on /\ bt.tk = tk ->
              LET d == TearBy(p, t0, m0) IN
              Out(p, d.t, d.m, cd, IF d.m.cont THEN <<EWake>> ELSE <<>>, hist, a)
         [] bt.on /\ bt.shk = tk ->
              Out(p, Free(t0, bt.sh, "B"), [m0 EXCEPT !.sh = None, !.shk = 0], cd, <<>>, hist, a)
         [] cd.rq # NoQ /\ cd.rq.tk = tk ->
              Out(p, DiscT(t0, cd.rq), m0, [cd EXCEPT !.rq = NoQ], <<>>, hist, a)
         [] OTHER -> Out(p, t0, m0, cd, <<>>, hist, a)

\* In English: "Inserted: the insert in flight is acknowledged, and the
\* next queued one is emitted."
StepInserted(p, r) ==
    LET m0 == [bt EXCEPT !.ins = IF @ = r.sq THEN 0 ELSE @]
        nxt == InsertAck /\ m0.ins = 0 /\ m0.rdy # <<>>
        h1 == Head(m0.rdy)
        a == [input |-> "Inserted", by |-> p, seq |-> r.sq]
    IN IF nxt
       THEN Out(p, rq, [m0 EXCEPT !.ins = h1.sq, !.rdy = Tail(@)], cd,
                <<EIns(h1.sq, h1.g, h1.bl)>>, hist, a)
       ELSE Out(p, rq, m0, cd, <<>>, hist, a)

\* In English: "Verified: the block's header verification returned. Its
\* ticket still current, the block is held for it (DedupeAt "verified":
\* unless a copy is held); otherwise it is dropped (a teardown, a lapse or
\* a promotion came between). With VerifyGate "late" a running batch holds
\* it whatever happened, under the batch's primary ticket. A failed
\* verification holds nothing. Its connection is not recycled: the model's
\* failure is a local error (Dingo recycles only for a header verification
\* error, not for the marker or flush errors on the same path). With VerifyErr "fault" the
\* failing ticket leaves the batch: an alternative is dropped (its request
\* released, as at a lapse), a primary is marked so that its range end
\* hands the batch to a live alternative. With "fault" a copy in
\* verification when its alternative lapses or closes is kept for the
\* primary, like the alternative's held copies (bt.lk names that ticket)."
VerifyFault(t, m, tk) ==
    CASE VerifyErr = "fault" /\ Cur(t, m, tk) /\ tk = m.shk ->
           LET R == {r \in t.out : r.id = m.shk} IN
           [t |-> Free(Drop(t, R), m.sh, "B"),
            m |-> [m EXCEPT !.sh = None, !.shk = 0, !.orph = @ \cup Orph(R)]]
      [] VerifyErr = "fault" /\ Cur(t, m, tk) /\ tk = m.tk ->
           [t |-> t, m |-> [m EXCEPT !.pf = TRUE]]
      [] OTHER -> [t |-> t, m |-> m]
StepVerified(p, r) ==
    LET cp == [tk |-> r.tk, h |-> r.h, ag |-> r.g]
        m0 == [bt EXCEPT !.vf = @ \ {cp}]
        T == {bt.tk, bt.shk}
        a == [input |-> "Verified", by |-> p, id |-> r.tk, h |-> r.h]
    IN CASE r.er ->
              LET f == VerifyFault(rq, [m0 EXCEPT !.fl = @ + IF cp \in bt.vf THEN 1 ELSE 0], r.tk) IN
              Out(p, f.t, f.m, cd, <<>>, hist, a @@ [err |-> TRUE])
         [] Cur(rq, bt, r.tk) ->
              Out(p, rq, [m0 EXCEPT !.held = Hold(@, r.tk, r.h, r.g, T)], cd, <<>>, hist, a)
         [] bt.on /\ bt.lk # 0 /\ r.tk = bt.lk /\ cp \in bt.vf ->
              Out(p, rq, [m0 EXCEPT !.held = Hold(@, bt.tk, r.h, r.g, T)], cd, <<>>, hist, a)
         [] VerifyGate = "late" /\ bt.on ->
              Out(p, rq, [m0 EXCEPT !.held = Hold(@, bt.tk, r.h, r.g, T)], cd, <<>>, hist, a)
         [] OTHER -> Out(p, rq, m0, cd, <<>>, hist, a)

Resume(p) ==
    /\ p \in Procs /\ todo[p] # <<>> /\ Can(p) /\ ~CalledNext(p)
    /\ Perform # "depth" => fx[p] = <<>>
    /\ LET r == Head(todo[p]) IN
       /\ todo' = [todo EXCEPT ![p] = Tail(@)]
       /\ CASE r.k = "Bound" -> StepBound(p, r)
            [] r.k = "RequestFailed" -> StepFailed(p, r)
            [] r.k = "Inserted" -> StepInserted(p, r)
            [] r.k = "Verified" -> StepVerified(p, r)
    /\ UNCHANGED <<pc, arg, ch, cap, gg, rp, srv, up, env>>

-----------------------------------------------------------------------------
\* Intake (every call holds chainsyncMutex)

\* In English: "The headers each open peer has observed once range r is
\* queued: its start header, or its start and end; the peer the headers
\* came from has both. A closed peer's are no longer read."
Seens(r) ==
    {f \in [Conns -> 0..2 * r] :
        /\ \A x \in Conns : IF up[x] THEN f[x] \in {2 * r - 1, 2 * r} ELSE f[x] = env.seen[x]
        /\ (\E x \in Conns : up[x]) => \E x \in Conns : up[x] /\ f[x] = 2 * r}

\* In English: "A header range is queued, each peer observing its start or
\* the whole range; if no batch runs or is due, intake goes on to start
\* one on some open connection that has the range."
InHdr ==
    /\ pc["in"] = "idle" /\ Rest("in") /\ Can("in") /\ CsFree
    /\ env.rng < MaxRange /\ bt.hq = 0
    /\ \E f \in Seens(env.rng + 1) :
         /\ env' = [env EXCEPT !.rng = @ + 1, !.seen = f]
         /\ Out("in", rq, [bt EXCEPT !.hq = 1, !.rg = env.rng + 1], cd, <<>>, hist,
                [input |-> "Headers", by |-> "in", range |-> env.rng + 1, seen |-> f])
         /\ IF ~bt.on /\ ~bt.cont /\ \E x \in Conns : up[x]
            THEN \E x \in {y \in Conns : up[y] /\ f[y] >= 2 * (env.rng + 1)} :
                   /\ arg' = [arg EXCEPT !["in"].c = x]
                   /\ Go("in", "fa")
            ELSE UNCHANGED <<pc, arg>>
    /\ UNCHANGED <<todo, ch, cap, gg, rp, srv, up>>

\* In English: "The chain has blocks it was asked for and has not answered:
\* an InsertBlocks is in flight or queued behind the one in flight."
\* Literally: "bt.ins is the sequence number of the insert emitted and not
\* acknowledged (0: none), bt.rdy the inserts queued behind it."
InsPending == bt.ins # 0 \/ bt.rdy # <<>>

\* In English: "Fetch(x), the direct start: refused when a batch runs or
\* once sealed (#7028); begun if the rank rule grants x, else given up
\* (the AwaitIdle limit). live: whether the begin checks for a running
\* batch (only ContSplit's second step does not). A begin over a running
\* batch is recorded. While the chain has blocks it has not answered for the
\* start is refused (ErrInserting, internal/state/machine.go refusal, after
\* the busy, claimed and not-idle refusals) and the caller waits, with no
\* time limit, for the view to change and starts again (shell.go awaitIdle,
\* noInserts): the action is not enabled until the chain answers, and the
\* caller keeps its place (pc and arg) meanwhile."
Fetch(p, x, live, a) ==
    CASE (live /\ bt.on) \/ Gated(p, bt) ->
           Out(p, rq, [bt EXCEPT !.cont = IF p = "in" THEN @ ELSE FALSE], cd, <<>>, hist, a)
      [] ~Grant(rq, x) ->
           Out(p, rq, [bt EXCEPT !.cont = IF p = "in" THEN @ ELSE FALSE], cd, <<>>, hist, a)
      [] InsertGate = "refuse" /\ InsPending -> FALSE
      [] OTHER ->
           LET b == BeginB(rq, bt, x)
               h == [hist EXCEPT !.beginSealed = @ \/ bt.sealed,
                                 !.over = @ \/ bt.on,
                                 !.lost = @ \/ (cd.rq # NoQ /\ cd.rq.c = x /\ rq.cl[x] = "C"),
                                 !.refetch = @ \/ bt.rg \in Fetched]
               Ys == AltYs(b.t, x, bt.rg)
           IN IF Alternative /\ ~AltAfterBind /\ Ys # {}
              THEN \E y \in Ys :
                     LET c == BeginAlt(b.t, b.m, y) IN
                     Out(p, c.t, c.m, cd, b.e \o c.e,
                         [h EXCEPT !.altBusy = @ \/ c.busy, !.altDrain = @ \/ c.drain,
                                   !.altShort = @ \/ c.short],
                         [a EXCEPT !.alt = y])
              ELSE Out(p, b.t, b.m, cd, b.e, h, a)

InFetch ==
    /\ pc["in"] = "fa" /\ Rest("in") /\ Can("in")
    /\ Fetch("in", arg["in"].c, TRUE, [input |-> "Fetch", by |-> "in", conn |-> arg["in"].c, alt |-> None])
    /\ GoHome("in")
    /\ UNCHANGED <<todo, ch, cap, gg, rp, srv, up, env>>

\* In English: "Request(x), a fork candidate: the one requested is
\* discarded; Claim(x) for Candidates releases the batch's requests on x
\* and, as a sibling call, lapses the batch (primary: torn down;
\* alternative: dropped, 35.30 #3); the candidate begins at once if x is
\* idle, else intake waits on the view."
InReq(x) ==
    /\ pc["in"] = "idle" /\ Rest("in") /\ Can("in") /\ CsFree
    /\ up[x] /\ env.cand < MaxCand /\ ~cd.closed
    /\ CandStall \/ x # env.stuck
    /\ env' = [env EXCEPT !.cand = @ + 1]
    /\ LET t1 == DiscT(rq, cd.rq)
           R == IF t1.cl[x] = "B" THEN {r \in t1.out : r.c = x /\ r.o = "B"} ELSE {}
           t2 == [Drop(t1, R) EXCEPT !.cl[x] = "C"]
           m2 == [bt EXCEPT !.orph = @ \cup Orph(R)]
           l == OnLapse(t2, m2)
           q0 == [cd EXCEPT !.rq = [NoQ EXCEPT !.c = x, !.ph = "cl"]]
           b == BeginC(l.t, q0, x)
           h == [hist EXCEPT !.altTear = @ \/ AltTear(t2, m2)]
           a == [input |-> "Request", by |-> "in", conn |-> x]
       IN IF Idle(l.t, x)
          THEN Out("in", b.t, l.m, b.q, b.e, h, a) /\ GoHome("in")
          ELSE /\ Out("in", l.t, l.m, q0, <<>>, h, a)
               /\ arg' = [arg EXCEPT !["in"].c = x] /\ Go("in", "qb")
    /\ UNCHANGED <<todo, ch, cap, gg, rp, srv, up>>

\* In English: "The wait on the view ends: x idle and the candidate still
\* requested with its claim, it begins; otherwise it is discarded (the
\* limit passed, or it was replaced). A claim a batch took is recorded as
\* lost, one ended under it as freed."
InDrain ==
    /\ pc["in"] = "qb" /\ Rest("in") /\ Can("in")
    /\ LET x == arg["in"].c
           ok == QMine(x) /\ cd.rq.ph = "cl" /\ rq.cl[x] = "C"
           a == [input |-> "Drained", by |-> "in", conn |-> x]
       IN IF ok /\ Idle(rq, x)
          THEN LET b == BeginC(rq, cd, x) IN Out("in", b.t, bt, b.q, b.e, hist, a)
          ELSE Out("in", IF QMine(x) THEN DiscT(rq, cd.rq) ELSE rq, bt,
                   IF QMine(x) THEN [cd EXCEPT !.rq = NoQ] ELSE cd, <<>>,
                   [hist EXCEPT !.lost = @ \/ (QMine(x) /\ rq.cl[x] = "B"),
                                !.freed = @ \/ (QMine(x) /\ rq.cl[x] = "N" /\ up[x])],
                   [a EXCEPT !.input = "GiveUp"])
    /\ GoHome("in")
    /\ UNCHANGED <<todo, ch, cap, gg, rp, srv, up, env>>

\* In English: "Forget(x), a closed connection's handler, one step: the
\* candidate on x discarded, every request and claim on x gone, a batch
\* on x torn down with a retry, an alternative on x dropped."
InForget(x) ==
    /\ pc["in"] = "idle" /\ Rest("in") /\ Can("in") /\ CsFree /\ x \in env.fg
    /\ LET t0 == IF QMine(x) THEN DiscT(rq, cd.rq) ELSE rq
           \* with the turn in the machine the line of the connection goes with
           \* the requests (D91); a send waiting for its turn may then call, and
           \* the call fails. The step changes the view of the waiting sends, so
           \* it swaps the shell's change signal and the old one is closed by an
           \* effect after the unlock, unless the mutation says otherwise
           sw == Mach /\ rq.ln[x] /\ SendOrder \notin {"machine-quiet", "machine-forget"}
           fire == IF sw /\ env.rg # {} THEN <<EFire(env.rg)>> ELSE <<>>
           t1 == [Drop(t0, OnConn(t0, x)) EXCEPT !.cl[x] = "N",
                                                 !.dr = {d \in @ : d.c # x},
                                                 !.du = {u \in @ : u.c # x},
                                                 !.ln[x] = IF Mach THEN FALSE ELSE @]
           m0 == [bt EXCEPT !.orph = {z \in @ : z.c # x}]
           q == IF QMine(x) THEN [cd EXCEPT !.rq = NoQ] ELSE cd
           a == [input |-> "Forget", by |-> "in", conn |-> x]
       IN /\ env' = [env EXCEPT !.fg = @ \ {x}, !.rg = IF sw THEN {} ELSE @]
          /\ CASE bt.on /\ bt.c = x ->
                 LET d == Tear(t1, m0, TRUE) IN
                 Out("in", d.t, d.m, q, fire \o IF d.m.cont THEN <<EWake>> ELSE <<>>, hist, a)
            [] bt.on /\ bt.sh = x ->
                 Out("in", t1, [m0 EXCEPT !.sh = None, !.shk = 0,
                                          !.lk = IF AltCloseKeeps THEN bt.shk ELSE @,
                                          !.held = IF AltCloseKeeps
                                                   THEN {IF b.tk = bt.shk THEN [b EXCEPT !.tk = bt.tk] ELSE b : b \in @}
                                                   ELSE @],
                     q, fire, hist, a)
            [] OTHER -> Out("in", t1, m0, q, fire, hist, a)
    /\ UNCHANGED <<pc, arg, todo, ch, cap, gg, rp, srv, up>>

\* In English: "Intake takes the replay slot's offer and replays from its
\* connection, unless (ReplayVersion) the chain has moved past the offer's
\* generation since. Recorded: a stale offer replayed."
InReplay ==
    /\ pc["in"] = "idle" /\ Rest("in") /\ CsFree /\ rp.c # None
    /\ rp' = [c |-> None, g |-> 0]
    /\ hist' = [hist EXCEPT !.staleRp = @ \/ (~ReplayVersion /\ rp.g < ch.gen)]
    /\ act' = [shell |-> "TakeReplay", by |-> "in", conn |-> rp.c, stamp |-> rp.g,
               stale |-> rp.g < ch.gen]
    /\ UNCHANGED <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, srv, up, env>>

-----------------------------------------------------------------------------
\* The subscriber

\* In English: "The next event on x, one step: routed inside the step. The
\* candidate's side, or the batch's: a block of the current batch arrives
\* (Received, the machine's Arrived): dropped as a duplicate of a copy held
\* or in verification for the batch, else noted and its verification
\* emitted (Verify; held at Verified); a range end of it is Done, a
\* reserved primary's range end ends it. A candidate's blocks are fork
\* blocks, verified by the fork switch, not here. With NoteScope "batch"
\* the hash is also noted for the rest of the batch, and a later copy is
\* dropped while it is noted. Recorded: a block sent to verification while
\* a copy is held or in verification for the batch; a copy dropped as a
\* duplicate while no copy of it is held or in verification (lost)."
SubEvent(x) ==
    /\ pc["sub"] = "idle" /\ Rest("sub") /\ Can("sub") /\ srv[x] # <<>>
    /\ srv' = [srv EXCEPT ![x] = Tail(@)]
    /\ LET e == Head(srv[x])
           rt == OwnerOf(rq, x, e.id)
           h0 == [hist EXCEPT !.misroute = @ \/ (~rt.st /\ rt.o # C5(x, e.id)),
                              !.wrongReq = @ \/ (Attribute \in {"begin", "sent"} /\ rt.k # e.id /\ UnboundOwn(rq, e.id)),
                              !.altMis = @ \/ (/\ \E r \in rq.out : r.id = e.id
                                               /\ \/ e.s = "A" /\ rt.o = "C"
                                                  \/ e.s = "C" /\ rt.o = "B")]
           a == [input |-> IF e.k = "b" THEN "Received" ELSE "RangeEnd", by |-> "sub",
                 conn |-> x, id |-> e.id, h |-> e.h]
           cur == /\ ~rt.st
                  /\ IF e.k = "e" THEN CurE(rq, bt, e.id, x) ELSE Cur(rq, bt, e.id)
           rsv == \E r \in rq.out : r.id = e.id /\ r.rs
           h1 == [h0 EXCEPT !.relCur = @ \/ (cur /\ \E r \in rq.rel : r.id = e.id),
                            !.lateCur = @ \/ (cur /\ rsv)]
       IN CASE rt.o = "C" ->
                 LET c == CandEff(DrainedBy(rq, x, e.id, e.k), x, e.id, e.k, rt.st) IN
                 Out("sub", c.t, bt, c.q, c.e, [h0 EXCEPT !.cfor = @ \/ c.cfor], a)
            [] ~cur ->
                 Out("sub", SettleD(DrainedBy(IF rsv /\ e.k = "e" THEN Free(Ended(rq, e.id), x, "B")
                                              ELSE rq, x, e.id, e.k), rt, e),
                     bt, cd, <<>>, h1, a)
            [] e.k = "b" ->
                 LET T == {bt.tk, bt.shk}
                     dup == /\ DedupeAt = "arrived"
                            /\ \/ Dup(bt.held \cup bt.vf, e.h, T)
                               \/ NoteScope = "batch" /\ e.h # 0 /\ e.h \in bt.nt
                     lost == dup /\ ~\E b \in bt.held \cup bt.vf : b.h = e.h
                     m1 == [bt EXCEPT !.cp = IF Track THEN @ + 1 ELSE @]
                 IN IF dup
                    THEN Out("sub", rq, m1, cd, <<>>, [h1 EXCEPT !.vlost = @ \/ lost], a)
                    ELSE Out("sub", rq,
                             [m1 EXCEPT !.vf = @ \cup {[tk |-> e.id, h |-> e.h, ag |-> bt.g]},
                                        !.nt = IF NoteScope = "batch" THEN @ \cup {e.h} ELSE @],
                             cd, <<EVer(e.id, x, e.h, bt.g)>>,
                             [h1 EXCEPT !.reVer = @ \/ Noted(bt, e.h, T)], a)
            [] OTHER ->
                 LET d == Done(rq, bt, e.id, x) IN
                 Out("sub", d.t, d.m, cd, d.e,
                     [h1 EXCEPT !.promEmpty = @ \/ d.pe, !.altEmpty = @ \/ d.ae,
                                !.vlost = @ \/ d.le,
                                !.lend = @ \/ d.le, !.lendNR = @ \/ d.lnr], a)
    /\ UNCHANGED <<pc, arg, todo, ch, cap, gg, rp, up, env>>

-----------------------------------------------------------------------------
\* The batch loop

\* In English: "The open connections that have the batch's range: a
\* primary is begun only on one (the header source or the selected
\* connection)."
Prims == {y \in Conns : up[y] /\ HasRange(y, bt.rg)}

\* In English: "Woken (WakeLoop), the loop reads the view: a continuation
\* due starts on some open connection that has the range, or is given up
\* (none is, or the one picked cannot be claimed); cancelled at rest, it exits. With
\* ContSplit the loop clears the continuation in this step and begins it
\* in a later one (FwBegin)."
FwWake ==
    /\ pc["fw"] = "loop" /\ Rest("fw") /\ Can("fw") /\ env.wake
    /\ env' = [env EXCEPT !.wake = FALSE]
    /\ CASE bt.cont /\ ContSplit /\ Prims # {} ->
              \E x \in Prims :
                /\ Out("fw", rq, [bt EXCEPT !.cont = FALSE], cd, <<>>, hist,
                       [input |-> "Continue", by |-> "fw", conn |-> x, alt |-> None])
                /\ arg' = [arg EXCEPT !["fw"].c = x] /\ Go("fw", "fb")
         [] bt.cont /\ Prims # {} ->
              /\ \E x \in Prims :
                   Fetch("fw", x, TRUE, [input |-> "Continue", by |-> "fw", conn |-> x, alt |-> None])
              /\ UNCHANGED <<pc, arg>>
         [] bt.cont ->
              /\ Out("fw", rq, [bt EXCEPT !.cont = FALSE], cd, <<>>, hist,
                     [input |-> "Continue", by |-> "fw", conn |-> None, alt |-> None])
              /\ UNCHANGED <<pc, arg>>
         [] OTHER ->
              /\ act' = [shell |-> "Woken", by |-> "fw"]
              /\ UNCHANGED <<pc, arg, rq, bt, cd, fx, hist>>
    /\ UNCHANGED <<todo, ch, cap, gg, rp, srv, up>>
\* In English: "ContSplit's second step: the begin, not checking whether a
\* batch began since the continuation was read."
FwBegin ==
    /\ pc["fw"] = "fb" /\ Rest("fw") /\ Can("fw")
    /\ Fetch("fw", arg["fw"].c, FALSE,
             [input |-> "Begin", by |-> "fw", conn |-> arg["fw"].c, alt |-> None])
    /\ GoHome("fw")
    /\ UNCHANGED <<todo, ch, cap, gg, rp, srv, up, env>>
\* In English: "The shell's retry decision of p, in an input after the one
\* that tore the batch down (RetryBy "shell"): if headers are still queued,
\* the machine is not sealed and no continuation is due, one is made due and
\* the loop woken (Ranges.Continue: not when one already is or the machine
\* is sealed); otherwise nothing. p makes it once its effects and results
\* are done."
\* Literally: "p owes a retry, has nothing pending; the owed retry is
\* cleared and, if hq > 0, not sealed and not due, cont is set and WakeLoop
\* emitted."
ShRetry(p) ==
    /\ p \in bt.rt /\ Settled(p) /\ Can(p)
    /\ LET m1 == [bt EXCEPT !.rt = @ \ {p}]
           go == bt.hq > 0 /\ ~bt.sealed /\ ~bt.cont
       IN Out(p, rq, IF go THEN [m1 EXCEPT !.cont = TRUE] ELSE m1, cd,
              IF go THEN <<EWake>> ELSE <<>>, hist,
              [input |-> "Continue", by |-> p, conn |-> None, alt |-> None])
    /\ UNCHANGED <<pc, arg, todo, ch, cap, gg, rp, srv, up, env>>

\* In English: "A loop exits at rest, or with CloseWait "effects" with its
\* effects or results still pending."
Exits(p) == Rest(p) \/ CloseWait = "effects"
FwExit ==
    /\ pc["fw"] = "loop" /\ Exits("fw") /\ env.fwc
    /\ Go("fw", "exit") /\ act' = [shell |-> "Exit", by |-> "fw"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>

-----------------------------------------------------------------------------
\* The timer and deadline driver

\* In English: "The armed deadlines: the primary's, each orphan's, the
\* candidate's."
Armed ==
    {[w |-> "P", id |-> bt.tk, c |-> bt.c] : i \in IF bt.on /\ bt.pdl = "on" THEN {1} ELSE {}}
    \cup {[w |-> "O", id |-> z.id, c |-> z.c] : z \in {z \in bt.orph : z.dl = "on"}}
    \cup {[w |-> "C", id |-> cd.rq.tk, c |-> cd.rq.c] :
            i \in IF cd.rq # NoQ /\ cd.rq.dl = "on" THEN {1} ELSE {}}

\* In English: "A RequestRange for ticket id is blocked on the stalled
\* connection."
Blocked(id) ==
    \E p \in Procs : /\ fx[p] # <<>> /\ Head(fx[p]).k = "SendRange"
                     /\ Head(fx[p]).tk = id /\ Stall = "block"
                     /\ env.stuck = Head(fx[p]).c /\ up[Head(fx[p]).c]

\* In English: "Expire, one step with the time as input: the deadline k has
\* passed. The primary unbound recycles its connection; sealed, nothing
\* more; otherwise the batch is torn down and retried as a continuation.
\* An orphan recycles its connection (#7026). The candidate is discarded,
\* recycling its connection only while unbound (#7027)."
ExpireK(k) ==
    LET a == [input |-> "Expire", by |-> "tm", which |-> k.w, id |-> k.id]
        unbound == \E r \in rq.out : r.id = bt.tk /\ ~r.bd
    IN CASE k.w = "P" /\ unbound ->
              Out("tm", rq, [bt EXCEPT !.pdl = "off"], cd, <<ERcy(bt.c)>>, hist, a)
         [] k.w = "P" /\ bt.sealed ->
              Out("tm", rq, [bt EXCEPT !.pdl = "off"], cd, <<>>, hist, a)
         [] k.w = "P" ->
              LET d == TearBy("tm", rq, bt) IN
              Out("tm", d.t, d.m, cd, IF d.m.cont THEN <<EWake>> ELSE <<>>, hist, a)
         [] k.w = "O" ->
              Out("tm", rq, [bt EXCEPT !.orph = {IF z.id = k.id THEN [z EXCEPT !.dl = "off"] ELSE z : z \in @}],
                  cd, <<ERcy(k.c)>>, hist, a)
         [] OTHER ->
              LET bound == cd.rq.bd
                  rc == CandRecycle = "always" \/ (CandRecycle = "unbound" /\ ~bound)
                  ret == ~\E p \in Procs : \E i \in 1..Len(fx[p]) :
                             fx[p][i].k = "SendRange" /\ fx[p][i].tk = k.id
              IN Out("tm", DiscT(rq, cd.rq), bt, [cd EXCEPT !.rq = NoQ],
                     IF rc THEN <<ERcy(k.c)>> ELSE <<>>,
                     [hist EXCEPT !.candRcy = @ \/ (rc /\ bound), !.candRet = @ \/ (rc /\ ret)], a)

TmExpire ==
    /\ pc["tm"] = "loop" /\ Rest("tm") /\ Can("tm")
    /\ \E k \in Armed :
         /\ env.due < MaxExpire \/ Blocked(k.id)
         /\ env' = [env EXCEPT !.due = @ + IF Blocked(k.id) THEN 0 ELSE 1]
         /\ ExpireK(k)
    /\ UNCHANGED <<pc, arg, todo, ch, cap, gg, rp, srv, up>>
TmExit ==
    /\ pc["tm"] = "loop" /\ Exits("tm") /\ env.tmc
    /\ Go("tm", "exit") /\ act' = [shell |-> "Exit", by |-> "tm"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>

-----------------------------------------------------------------------------
\* The fork loop (a switch holds chainsyncMutex from Take to its install)

\* In English: "The loop reads the view: a parked fork is taken (intake
\* not in a call); none, it sleeps until ForkReady."
FkLoop ==
    /\ "fk" \in Procs /\ pc["fk"] = "loop" /\ Rest("fk") /\ Can("fk")
    /\ ~env.fkc
    /\ IF cd.fe > 0
       THEN /\ pc["in"] = "idle" /\ Rest("in")
            /\ Out("fk", rq, bt, [cd EXCEPT !.fe = @ - 1], <<>>, hist,
                   [input |-> "Take", by |-> "fk"])
            /\ Go("fk", IF SwitchRefuse = "none" THEN "ir" ELSE "ia")
       ELSE /\ Go("fk", "sl") /\ act' = [shell |-> "Sleep", by |-> "fk"]
            /\ UNCHANGED <<rq, bt, cd, fx, hist>>
    /\ UNCHANGED <<arg, todo, ch, cap, gg, rp, srv, up, env>>
FkSleep ==
    /\ "fk" \in Procs /\ pc["fk"] = "sl" /\ env.frk
    /\ env' = [env EXCEPT !.frk = FALSE]
    /\ Go("fk", "loop") /\ act' = [shell |-> "ForkWoken", by |-> "fk"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, hist>>
FkExit ==
    /\ "fk" \in Procs /\ pc["fk"] \in {"loop", "sl"} /\ Exits("fk") /\ env.fkc
    /\ Go("fk", "exit") /\ act' = [shell |-> "Exit", by |-> "fk"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>

\* In English: "The preflight (35.21 #1): closed counts as stale; from here
\* through the rollback the switch holds rollbackMutex."
FkCheck ==
    /\ "fk" \in Procs /\ pc["fk"] = "ia"
    /\ IF env.lclosed THEN Go("fk", "loop") ELSE Go("fk", "ir")
    /\ act' = [shell |-> "Preflight", by |-> "fk", closed |-> env.lclosed]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>
RollbackHeld == "fk" \in Procs /\ pc["fk"] = "ir"

\* In English: "The chain rolls back to the fork's ancestor: a new
\* generation (chain I/O, outside the machines)."
FkRollback ==
    /\ "fk" \in Procs /\ pc["fk"] = "ir"
    /\ ch' = [ch EXCEPT !.gen = @ + 1]
    /\ hist' = [hist EXCEPT !.rbClose = @ \/ env.lclosed]
    /\ arg' = [arg EXCEPT !["fk"].ck = env.lclosed]
    /\ Go("fk", "rs") /\ act' = [shell |-> "Rollback", by |-> "fk", gen |-> ch.gen + 1]
    /\ UNCHANGED <<fx, todo, rq, bt, cd, cap, gg, rp, srv, up, env>>

\* In English: "Reset{stamp}: the batch and its queued inserts are dropped,
\* the headers cleared, the stamp taken from the chain."
FkReset ==
    /\ "fk" \in Procs /\ pc["fk"] = "rs" /\ Rest("fk") /\ Can("fk")
    /\ LET d == IF bt.on THEN Tear(rq, bt, FALSE) ELSE [t |-> rq, m |-> bt] IN
       Out("fk", d.t, [d.m EXCEPT !.hq = 0, !.cont = FALSE, !.held = {}, !.vf = {}, !.rdy = <<>>,
                                  !.g = ch.gen, !.nt = {}, !.cp = 0, !.fl = 0, !.pf = FALSE, !.lk = 0],
           cd, <<>>, hist,
           [input |-> "Reset", by |-> "fk", stamp |-> ch.gen])
    /\ Go("fk", "it")
    /\ UNCHANGED <<arg, todo, ch, cap, gg, rp, srv, up, env>>

\* In English: "Install{fork}: the fork's blocks are taken for the chain at
\* the stamp (35.21 #2: no refusal after Seal); after the coordinator's
\* Close it is refused, leaving the chain rolled back without the fork."
FkInstall ==
    /\ "fk" \in Procs /\ pc["fk"] = "it" /\ Rest("fk") /\ Can("fk")
    /\ LET a == [input |-> "Install", by |-> "fk", stamp |-> bt.g] IN
       IF bt.closed
       THEN Out("fk", rq, bt, cd, <<>>,
                [hist EXCEPT !.rbDrop = TRUE, !.instClosed = TRUE], a)
       ELSE LET I == TakeIns(bt, {[h |-> 0, tk |-> 0, ag |-> bt.g]}) IN
            Out("fk", rq, I.m, cd, I.e, [hist EXCEPT !.instLate = @ \/ arg["fk"].ck], a)
    /\ Go("fk", "loop")
    /\ UNCHANGED <<arg, todo, ch, cap, gg, rp, srv, up, env>>

-----------------------------------------------------------------------------
\* The capacity waiter (reads the published reading only)

Rd == cap.now
WtObs ==
    /\ "wt" \in Procs /\ pc["wt"] = "idle"
    /\ IF Rd.i THEN Go("wt", "done") /\ UNCHANGED arg
       ELSE /\ arg' = [arg EXCEPT !["wt"].e = Rd.e] /\ Go("wt", "cw")
    /\ act' = [shell |-> "Observe", by |-> "wt"]
    /\ UNCHANGED <<fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>
WtAwait ==
    /\ "wt" \in Procs /\ pc["wt"] = "cw"
    /\ Go("wt", IF Rd.e # arg["wt"].e THEN "idle" ELSE "pk")
    /\ act' = [shell |-> "Await", by |-> "wt"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>
WtWake ==
    /\ "wt" \in Procs /\ pc["wt"] = "pk" /\ cap.bc
    /\ cap' = [cap EXCEPT !.bc = FALSE]
    /\ Go("wt", "cw") /\ act' = [shell |-> "Woken", by |-> "wt"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, gg, rp, srv, up, env, hist>>
WtCancel ==
    /\ "wt" \in Procs /\ pc["wt"] \in {"cw", "pk"} /\ \E x \in Conns : ~up[x]
    /\ Go("wt", "done") /\ act' = [shell |-> "Cancel", by |-> "wt"]
    /\ UNCHANGED <<arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, srv, up, env, hist>>

-----------------------------------------------------------------------------
\* Close (35.21, 35.24)

\* In English: "k0: the ledger stores closed (under rollbackMutex with
\* "check"). k1: Seal, one step: the candidate discarded (its connection
\* recycled if unbound, 35.17 #3), the queue closed, the batch sealed. k2:
\* intake and the subscriber stop at rest. k3: chainsyncMutex taken and
\* released once (35.24). k4: Close, one step; the batch loop and the fork
\* loop are cancelled. k5: both joined, then the timer driver is
\* cancelled. k6: it is joined (not with CloseWait "timer"). The timer
\* driver goes last (TimerLast): a loop blocked in RequestRange returns
\* only when an expiry recycles its connection."
CloseStep ==
    /\ "cl" \in Procs /\ Rest("cl") /\ Can("cl")
    /\ \/ /\ pc["cl"] = "idle"
          /\ SwitchRefuse = "check" => ~RollbackHeld
          /\ env' = [env EXCEPT !.lclosed = TRUE]
          /\ Go("cl", "k1") /\ act' = [shell |-> "StoreClosed", by |-> "cl"]
          /\ UNCHANGED <<fx, rq, bt, cd, hist>>
       \/ /\ pc["cl"] = "k1"
          /\ LET q == cd.rq
                 rcy == CandCloseRecycle /\ q # NoQ /\ q.ph = "bg" /\ ~q.bd
             IN Out("cl", DiscT(rq, q), [bt EXCEPT !.sealed = TRUE],
                    [rq |-> NoQ, fe |-> 0, closed |-> TRUE],
                    IF rcy THEN <<ERcy(q.c)>> ELSE <<>>, hist,
                    [input |-> "Seal", by |-> "cl"])
          /\ Go("cl", "k2") /\ UNCHANGED env
       \/ /\ pc["cl"] = "k2"
          /\ pc["in"] = "idle" /\ Rest("in") /\ pc["sub"] = "idle" /\ Rest("sub")
          /\ pc' = [pc EXCEPT !["cl"] = "k3", !["in"] = "stopped", !["sub"] = "stopped"]
          /\ act' = [shell |-> "StopCallers", by |-> "cl"]
          /\ UNCHANGED <<fx, rq, bt, cd, hist, env>>
       \/ /\ pc["cl"] = "k3"
          /\ CloseWaitsCS => ~FkBody
          /\ Go("cl", "k4") /\ act' = [shell |-> "WaitSwitch", by |-> "cl"]
          /\ UNCHANGED <<fx, rq, bt, cd, hist, env>>
       \/ /\ pc["cl"] = "k4"
          /\ Out("cl", rq, [bt EXCEPT !.closed = TRUE], cd, <<>>, hist,
                 [input |-> "Close", by |-> "cl"])
          /\ env' = [env EXCEPT !.fwc = TRUE, !.fkc = TRUE, !.tmc = ~TimerLast]
          /\ Go("cl", "k5")
       \/ /\ pc["cl"] = "k5"
          /\ pc["fw"] = "exit" /\ (ForkOn => pc["fk"] = "exit")
          /\ env' = [env EXCEPT !.tmc = TRUE]
          /\ Go("cl", "k6") /\ act' = [shell |-> "JoinLoops", by |-> "cl"]
          /\ UNCHANGED <<fx, rq, bt, cd, hist>>
       \/ /\ pc["cl"] = "k6"
          /\ CloseWait # "timer" => pc["tm"] = "exit"
          /\ Go("cl", "done") /\ act' = [shell |-> "JoinTimer", by |-> "cl"]
          /\ UNCHANGED <<fx, rq, bt, cd, hist, env>>
    /\ UNCHANGED <<arg, todo, ch, cap, gg, rp, srv, up>>

-----------------------------------------------------------------------------
\* Environment

\* In English: "The connection manager acts on a recycle request: the
\* connection closes, its answers are lost, a blocked RequestRange returns,
\* and intake's Forget is owed."
Recycle(x) ==
    /\ x \in env.rcq
    /\ IF up[x]
       THEN /\ up' = [up EXCEPT ![x] = FALSE]
            /\ srv' = [srv EXCEPT ![x] = <<>>]
            /\ env' = [env EXCEPT !.rcq = @ \ {x}, !.fg = @ \cup {x}]
       ELSE /\ env' = [env EXCEPT !.rcq = @ \ {x}]
            /\ UNCHANGED <<up, srv>>
    /\ act' = [env |-> "Recycle", conn |-> x]
    /\ UNCHANGED <<pc, arg, fx, todo, rq, bt, cd, ch, cap, gg, rp, hist>>

-----------------------------------------------------------------------------
Quiet == \A p \in Procs :
            Rest(p) /\ pc[p] \in {"idle", "loop", "sl", "exit", "stopped", "done"}

InStep == InHdr \/ InFetch \/ InDrain \/ InReplay
          \/ \E x \in Conns : InReq(x) \/ InForget(x)
FkStep == FkLoop \/ FkSleep \/ FkExit \/ FkCheck \/ FkRollback \/ FkReset \/ FkInstall
WtStep == WtObs \/ WtAwait \/ WtWake \/ WtCancel

Step(p) ==
    \/ Perform1(p) \/ SendRecord(p) \/ Resume(p) \/ ShRetry(p)
    \/ CalledStep(p) \/ TurnObserve(p) \/ TurnView(p) \/ TurnSignal(p)
    \/ TurnCancel(p)
    \/ p = "in" /\ InStep
    \/ p = "sub" /\ \E x \in Conns : SubEvent(x)
    \/ p = "fw" /\ (FwWake \/ FwBegin \/ FwExit)
    \/ p = "tm" /\ (TmExpire \/ TmExit)
    \/ p = "fk" /\ FkStep
    \/ p = "wt" /\ WtStep
    \/ p = "cl" /\ CloseStep

Next ==
    \/ \E p \in Procs : Step(p)
    \/ \E x \in Conns : Recycle(x)
    \/ Quiet /\ UNCHANGED vars

Fairness ==
    /\ \A p \in Procs : WF_vars(Step(p))
    /\ \A x \in Conns : WF_vars(Recycle(x))

Spec == Init /\ [][Next]_vars
LiveSpec == Spec /\ Fairness

-----------------------------------------------------------------------------
\* Properties carried from LedgerStateBlocks

TypeOK ==
    /\ \A x \in Conns : rq.cl[x] \in {"N", "B", "C"}
    /\ bt.hq \in 0..1 /\ cd.fe \in 0..MaxCand
    /\ \A p \in Procs : Len(fx[p]) <= 7 /\ Len(todo[p]) <= 4

OneClaimPerConn ==
    \A x \in Conns :
        /\ ~(\E r, s \in OnConn(rq, x) : r.o # s.o)
        /\ \A r \in OnConn(rq, x) : r.o = rq.cl[x]

\* In English: "Every outstanding request belongs to a live owner: the
\* running batch's primary or alternative, a reserved losing primary, the
\* requested candidate, or a dispatch not yet settled."
OneLiveRequest ==
    \A r \in rq.out :
        \/ r.o = "B" /\ bt.on /\ r.id \in {bt.tk, bt.shk}
        \/ r.o = "B" /\ r.rs
        \/ r.o = "C" /\ cd.rq # NoQ /\ cd.rq.tk = r.id
        \/ InFlight(r.id)

RouteMatchesBase == ~hist.misroute
CandidatePreemptsBatch ==
    cd.rq # NoQ /\ up[cd.rq.c] => \A r \in OnConn(rq, cd.rq.c) : r.o = "C"
NotLostToBatch == ~hist.lost
ClaimDoesNotWait ==
    pc["in"] = "qb" /\ QMine(arg["in"].c) => \A r \in OnConn(rq, arg["in"].c) : r.o # "B"
ReleasedIsStale == ~hist.relCur
CandOwnEvents == ~hist.cfor

\* In English: "ForgetOrder: once intake is at rest, nothing of a closed and
\* forgotten connection is left outside a dispatch not yet settled."
ForgetOrder ==
    pc["in"] \in {"idle", "stopped"} /\ Rest("in") =>
        \A x \in Conns : ~up[x] /\ x \notin env.fg =>
            /\ \A r \in OnConn(rq, x) : InFlight(r.id)
            /\ rq.cl[x] = "N" \/ \E r \in OnConn(rq, x) : InFlight(r.id)
            /\ cd.rq.c # x
            /\ (bt.on /\ bt.c = x) => InFlight(bt.tk)

\* In English: "NoRunOnLapsedClaim (replaces NoStepOnLapsedClaim): no state
\* has the batch running on a claim a candidate took. The lapse is a
\* sibling call inside the candidate's step."
NoRunOnLapsedClaim == ~Lapsed(rq, bt) /\ ~AltLapsed(rq, bt)

CandidateTimeoutSparesBound == ~hist.candRcy
CandidateTimeoutSparesReturned == ~hist.candRet
NoBeginAfterClosed == ~hist.beginSealed
NoInstallAfterClosedCheck == ~hist.instLate
NoRollbackAfterClosed == ~hist.rbClose
RollbackInstalls == ~hist.rbDrop
NoInstallAfterPumpClose == ~hist.instClosed
CloseJoins ==
    CloseOn /\ pc["cl"] = "done" =>
        \A p \in Procs \ {"cl", "wt"} : pc[p] \in {"exit", "stopped"}

\* In English: "NoStartOverLive: a batch begins only when none is running,
\* so a begin never overwrites a live batch's tickets, deadline and
\* blocks (Dingo's start over a live batch, LedgerStateNet's
\* NoStartOverLive)."
NoStartOverLive == ~hist.over

\* In English: "NoEffectAfterClose: once Close has returned no block-fetch
\* caller takes a step: no effect is performed, no result or input is
\* stepped, no deadline expires, no caller moves except to exit (an exit
\* is no effect; a caller not joined is CloseJoins's). Only the
\* connection manager acting on a recycle already performed, and the
\* capacity waiter reading the published reading, still move."
ShellVars == <<fx, todo, rq, bt, cd, ch, rp, cap.now, gg, hist,
               [k \in DOMAIN env \ {"rcq", "fg"} |-> env[k]]>>
NoEffectAfterClose ==
    [][CloseOn /\ pc["cl"] = "done" =>
         /\ UNCHANGED ShellVars
         /\ \A p \in Procs \ {"wt"} : pc'[p] \in {pc[p], "exit"}]_vw

\* In English: "QueueContiguous: no insert reaches the chain with a stamp
\* of an older generation."
QueueContiguous == ~hist.staleIns

AltOnlyIdle == ~hist.altBusy
AltNotDraining == ~hist.altDrain
AltRoutesToPump == ~hist.altMis
CandNotDelayed == pc["in"] = "qb" /\ QMine(arg["in"].c) => Idle(rq, arg["in"].c)
CandClaimKept == ~hist.freed
NoOrphanClaim == \A x \in Conns : rq.cl[x] = "C" => QMine(x) \/ ~Idle(rq, x)
NoDoubleApply == ~hist.dup
PromotionApplies == ~hist.promEmpty
LateDropped == ~hist.lateCur
ReservedShape ==
    \A r \in rq.out : r.rs =>
        /\ r.o = "B" /\ r.bd /\ rq.cl[r.c] = "B"
        /\ ~(bt.on /\ r.id \in {bt.tk, bt.shk})
AltLapseKeepsBatch == ~hist.altTear /\ ~hist.altEmpty

\* In English: "AltHasRange (#7071): an alternative is begun only on a peer
\* whose chain holds the whole range (it has observed the range's end
\* header), so it never answers NoBlocks."
AltHasRange == ~hist.altShort

\* In English: "VerifyOnce: a block is sent to verification only if no copy
\* is held or in verification for the same batch: the duplicate check
\* comes before the verification, so a duplicate is never verified."
VerifyOnce == ~hist.reVer

\* In English: "BlockKeepsStamp: every block reaches the chain under the
\* stamp of the batch it arrived for: a block whose verification returns
\* after its batch was torn down is never held by a later batch."
BlockKeepsStamp == ~hist.foreign

\* In English: "GaugeNewest: the gauge receiver never takes a write older
\* than the one it shows. GaugeSettles: with no SetGauges pending the
\* gauges show the machines' state."
GaugeNewest == ~hist.gOld

\* In English: "ValidCopyNotLost: a copy of the running batch's block is
\* dropped as a duplicate only while another copy of it is held or in
\* verification for the batch, and a batch whose range ends after a copy
\* that did not fail verification arrived for it takes the block for the
\* chain. A failed verification (a local error) must not leave a note
\* that drops another peer's copy."
ValidCopyNotLost == ~hist.vlost

\* In English: "LossRetried: a batch that ends with no block taken for the
\* chain although a copy that did not fail arrived for it leaves its range
\* due as a continuation (it is refetched, not stranded)."
LossRetried == ~hist.lendNR

\* In English: "Probe: no batch ends with no block taken for the chain
\* although a copy that did not fail arrived for it."
LossEndsBatchProbe == ~hist.lend
GaugeSettles ==
    Gauges # "off" /\ ~PendFxOf("SetGauges") => [n |-> gg.n, s |-> gg.s] = GView(rq, bt)

-----------------------------------------------------------------------------
\* Effect ordering

\* In English: "InsertOrdered: the chain sees inserts in the order the
\* machine emitted them. OneInsertInFlight: at most one emitted and not
\* acknowledged."
InsertOrdered == ~hist.insOrder
OneInsertInFlight == InsFlight <= 1

\* In English: "ReadingNewest: the capacity receiver never takes a reading
\* older than the one it holds. ReadingSettles: with no publish pending the
\* reading is the batch state's."
PubPending == PendFxOf("PublishCapacity")
ReadingNewest == ~hist.older
ReadingSettles == ~PubPending => cap.now = Snap(bt)
CallerWakes ==
    CapOn /\ pc["wt"] = "pk" /\ ~cap.bc /\ ~PubPending => Rd.e = arg["wt"].e
NoLostWakeup == CapOn /\ pc["wt"] = "pk" /\ ~cap.bc /\ ~PubPending => ~Rd.i

\* In English: "StaleReplayIgnored: intake never replays an offer of a
\* generation the chain has left."
StaleReplayIgnored == ~hist.staleRp

\* In English: "HeldNotRefetched: no range is requested once its blocks are
\* taken for the chain: while they wait behind the insert in flight, while
\* their insert is pending, or once on the chain at this generation
\* (ouroboros-network BlockFetch/Client.hs adds to ChainDB before dropping
\* from its in-flight set)."
HeldNotRefetched == ~hist.refetch

\* In English: "One live unbound request per connection: the oldest-unbound
\* route never has two live candidates, so the order two callers perform
\* SendRange on one connection never misroutes a live request."
OneLiveUnboundPerConn ==
    \A x \in Conns : Cardinality({r \in OnConn(rq, x) : ~r.bd}) <= 1

\* In English: "No lost wake: a continuation due with the loop asleep has
\* a wake set or pending; a parked fork with the fork loop asleep has a
\* ForkReady set or pending."
ContNotLost ==
    bt.cont /\ pc["fw"] = "loop" /\ Rest("fw") => env.wake \/ PendFxOf("WakeLoop")
ForkNotLost ==
    ForkOn /\ cd.fe > 0 /\ pc["fk"] = "sl" => env.frk \/ PendFxOf("ForkReady")

\* In English: "EventToItsRequest: an event of a request the machine still has
\* without an ID (live, or released before its dispatch returned) is given
\* to that request, not to another unbound request of the connection. The
\* peer answers a connection's requests in the order they were sent, so the
\* route is right only if the machine orders the unbound requests the way
\* they were sent."
\* Literally: "no event arrives for which the route's request k differs from
\* the event's own id while the event's request is unbound in the table."
EventToItsRequest == ~hist.wrongReq

\* In English: "SendsInRecordedOrder: on every connection the shell calls
\* RequestRange in the order the coordinator recorded the sends (Sending):
\* a call is never made while an earlier-recorded one on its connection has
\* not been."
SendsInRecordedOrder == ~hist.sendOrd

\* In English: "Probe: no connection has two requests whose dispatch has not
\* returned and whose events are to come (live, or released and unbound)."
TwoUnboundProbe ==
    \A x \in Conns : Cardinality({r \in OnConn(rq, x) : ~r.bd})
                     + Cardinality({u \in rq.du : u.c = x /\ u.by = 0}) < 2

\* In English: "Probe: no connection has two recorded requests, unbound, whose
\* send order is the reverse of their begin order: the case the begin order
\* misattributes."
ReorderedPairProbe ==
    \A x \in Conns :
        LET Q == {[id |-> r.id, sn |-> r.sn] : r \in {s \in OnConn(rq, x) : ~s.bd /\ s.sn # 0}}
                 \cup {[id |-> u.id, sn |-> u.sn] : u \in {v \in rq.du : v.c = x /\ v.by = 0 /\ v.sn # 0}}
        IN ~\E a, b \in Q : a.id < b.id /\ a.sn > b.sn

\* In English: "DrainsEnd: no released request is left draining that no
\* terminal event can reach: each entry of the connection's draining set
\* (a request released or ended ahead of its terminal event) has its event
\* still to come: queued at the peer's answers, its RequestRange not
\* returned yet, a stalled connection that answers nothing, or a closed
\* one (whose Forget clears the entry). An entry whose event another
\* request took stays for ever, and with it the connection is lost to
\* the alternative (35.31 #1)."
\* Literally: "for every d in rq.dr, a range end of d.id is in srv[d.c], or
\* d.id is in flight, or the connection is the stalled one, or it is down."
DrainsEnd ==
    \A d \in rq.dr :
        \/ \E i \in 1..Len(srv[d.c]) : srv[d.c][i].id = d.id /\ srv[d.c][i].k = "e"
        \/ InFlight(d.id)
        \/ env.stuck = d.c
        \/ ~up[d.c]

\* In English: "SendTurnComes: a send recorded and waiting to call RequestRange
\* (or blocked in it) is eventually called: no recorded send waits for ever
\* behind another on its connection. Needs the turn to pass on when a call
\* returns, failed or not. The next send of the caller is recorded in a step
\* of its own, so the head is unrecorded between two calls."
\* Literally: "for each caller, always: if the head of its pending effects is
\* a SendRange with a sequence, eventually it is not."
RecordedHead(p) == fx[p] # <<>> /\ Head(fx[p]).k = "SendRange" /\ Head(fx[p]).sq # 0
SendTurnComes == \A p \in Procs : [](RecordedHead(p) => <>~RecordedHead(p))

\* In English: "A send to a recycled connection ends as RequestFailed: no
\* request stays on a closed connection whose Forget has run, unless its
\* dispatch has not settled."
NoLiveTicketOnDeadConn ==
    \A r \in rq.out : ~up[r.c] /\ r.c \notin env.fg => InFlight(r.id)

\* In English: "Probe: under the rank rule a claiming candidate never waits
\* on the view: the connection is idle in the claim's own step."
CandNeverWaits == pc["in"] # "qb"

\* Liveness
CloseReturns == CloseOn => <>(pc["cl"] = "done")
CandBegins == [](cd.rq.ph = "cl" => <>(cd.rq.ph # "cl"))

\* In English: "RefusedBegins: a direct start refused while the chain has
\* blocks it has not answered for waits, and begins (or is given up) once
\* the chain has answered; it does not wait for ever. Needs the chain to
\* answer (InsertLost FALSE): the shell's wait has no time limit, so a chain
\* that never answers holds the caller for ever, as in the code it replaces."
\* Literally: "always, if intake is at its start (pc fa) with an insert
\* pending, it eventually leaves pc fa."
RefusedBegins == [](pc["in"] = "fa" => <>(pc["in"] # "fa"))

\* In English: "ContBegins: a continuation due while the chain has blocks it
\* has not answered for is consumed once the chain has answered: the loop's
\* start waits for the answer and then runs."
ContBegins == [](bt.cont => <>~bt.cont)
LapseSeen == [](Lapsed(rq, bt) => <>~Lapsed(rq, bt))
SendReturns == \A p \in Procs : [](fx[p] # <<>> /\ Head(fx[p]).k = "SendRange"
                                   => <>(fx[p] = <<>> \/ Head(fx[p]).k # "SendRange"))

\* In English: "TurnNotLost: no lost wake for a send waiting for its turn
\* (SendOrder "machine"): a caller waiting on the signal, whose turn has come,
\* is in a set of waiters whose signal is closed by a pending effect. The signal
\* is swapped under the lock by the step that changes the view, with the
\* callers registered on it set aside to be woken after the unlock, and a waiter
\* reads the view and registers in one hold, so a waiter registered on the
\* current signal has a view the next change has not yet outdated."
\* Literally: "for every caller with a recorded send waiting on the signal where
\* MayCall holds: some caller has a Fire pending whose set holds its send's
\* ticket."
FirePending(tk) == \E q \in Procs : \E i \in 1..Len(fx[q]) :
                      fx[q][i].k = "Fire" /\ tk \in fx[q][i].ws
TurnNotLost ==
    \A p \in Procs :
        Mach /\ WaitsTurn(p) /\ env.tw[p].ph = "aw"
             /\ MayCall(rq, Head(fx[p]).c, Head(fx[p]).sq)
        => FirePending(env.tw[p].tk)

\* In English: "TurnNotEarly: the turn of a connection is never passed beyond
\* a send that is still in its call: a send cleared to call RequestRange, or
\* one whose Called has not been stepped yet, is not below the connection's
\* next number. (A gone line is exempt: the call fails.) A send never made,
\* cancelled while an earlier one is in its call, waits in the returned set
\* instead of moving the next number past that call."
\* Literally: "for every Called of a made send in a todo, and every caller
\* cleared to call, the line is gone or the next number is not above the
\* send's number."
TurnNotEarly ==
    /\ \A p \in Procs : \A i \in 1..Len(todo[p]) :
          (Mach /\ todo[p][i].k = "Called" /\ ~todo[p][i].nv /\ rq.ln[todo[p][i].c])
          => rq.tn[todo[p][i].c] <= todo[p][i].sq
    /\ \A p \in Procs :
          (Mach /\ fx[p] # <<>> /\ Head(fx[p]).k = "SendRange" /\ env.tw[p].ph = "go"
                /\ rq.ln[Head(fx[p]).c])
          => rq.tn[Head(fx[p]).c] <= Head(fx[p]).sq

\* In English: "The turn of the send at the head of p's effects has come."
\* Literally: "that send is a recorded SendRange and MayCall holds for it."
TurnCame(p) == fx[p] # <<>> /\ Head(fx[p]).k = "SendRange" /\ Head(fx[p]).sq # 0
               /\ MayCall(rq, Head(fx[p]).c, Head(fx[p]).sq)

\* In English: "TurnWakes: a send waiting on its signal whose turn has come is
\* eventually woken: it does not wait for ever."
\* Literally: "always, if a caller awaits the signal and its send's turn has come,
\* eventually it does not await the signal."
TurnWakes == \A p \in Procs :
    [](Mach /\ env.tw[p].ph = "aw" /\ TurnCame(p) => <>(env.tw[p].ph # "aw"))

\* In English: "Probes (Bug configs that must fail): the passing machine configs
\* reach a send waiting on the signal, a woken one, a cancelled one, a Called
\* for a send never made, a send returned ahead of an earlier one, and a send
\* cancelled by Close's cancel of a loop's context."
\* Literally: "no caller waits on a signal; the last step woke no caller; was not
\* a TurnCancel; not a Called with never set; every returned set is empty; not a
\* TurnCancel of a caller whose context Close cancelled."
TurnParkProbe == \A p \in Procs : env.tw[p].ph # "aw"
TurnWokenProbe == ~("woke" \in DOMAIN act /\ act.woke # {})
TurnCancelProbe == ~("shell" \in DOMAIN act /\ act.shell = "TurnCancel")
CalledNeverProbe == ~("never" \in DOMAIN act /\ act.never)
ReturnedAheadProbe == \A x \in Conns : rq.rt[x] = {}
CloseCancelProbe == ~("shell" \in DOMAIN act /\ act.shell = "TurnCancel" /\ CtxDone(act.by))

Sym == Permutations(Conns)
=============================================================================
