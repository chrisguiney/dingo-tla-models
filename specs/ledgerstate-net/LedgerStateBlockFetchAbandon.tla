------------------------ MODULE LedgerStateBlockFetchAbandon ------------------------
(***************************************************************************)
(* Q3 of the LedgerState refactor (F-C12): Route.Abandon ends the running  *)
(* batch for a fork restart but keeps the batch's ticket, and what a close *)
(* or a second Abandon then finds.                                         *)
(*                                                                         *)
(* Code modelled: dingo ledger/internal/blockfetch at 6bbf055c1            *)
(* (worktree ledgerstate-refactor):                                        *)
(*   batches/route.go 152-166     Route.Abandon                            *)
(*   batches/forget.go 30-56      Machine.Forget and postForget            *)
(*   batches/internal/batch/links.go 46-67 ActiveTicket, Bound,            *)
(*                                ClearActive (does not clear the ticket)  *)
(*   batches/internal/batch/latch.go 112-136 MarkDiscard, DrainDiscard     *)
(*   batches/internal/batch/state.go 142-145 State.Idle                    *)
(*   batches/machine.go 610-634   teardown (clears the ticket, keeps the   *)
(*                                active connection)                       *)
(*   internal/state/apply.go 50-52 readingOf: Idle = no ticket bound and   *)
(*                                no continuation                          *)
(*   internal/state/machine.go 267-275 Machine.Forget                      *)
(*   ledger/chainsync.go 6327-6360 restartQueuedBlockfetchAfterFork:       *)
(*                                Status, Abandon, ClearActive, Fetch as   *)
(*                                four separate client calls               *)
(*   client_ranges.go 70-100      Ranges.Fetch: the restart's begin waits  *)
(*                                for the connection's table to go idle    *)
(*                                (awaitIdle) and ends in an error on a    *)
(*                                cancelled context or a closed connection *)
(*                                                                         *)
(* This module is standalone: LedgerStateBlockFetch.tla has no Abandon,    *)
(* no restart handler and no discard latch, and its reading is the batch's *)
(* "on" flag, not the ticket. One connection's batch, its request table    *)
(* entries and the discard latch's count are all this module keeps.        *)
(*                                                                         *)
(* Constants (the Go as it is is the first value of each):                 *)
(*   ForgetClears  FALSE: Forget leaves a bound ticket of a batch that is   *)
(*                 not running (the Go). TRUE: the fix, Forget clears the   *)
(*                 active connection and the ticket when they are the       *)
(*                 closed connection's, running or not.                     *)
(*   SettleClears  FALSE: the abandoned request's terminal event leaves the *)
(*                 ticket bound (the Go). TRUE: the event that settles the  *)
(*                 request the ticket names, with no batch running, clears  *)
(*                 the ticket.                                              *)
(*   AbandonGuard  "none": Abandon marks the latch whether or not a batch   *)
(*                 runs (the Go). "running": Abandon does nothing when no   *)
(*                 batch runs.                                              *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS Conns, Handlers, ForgetClears, SettleClears, AbandonGuard, MaxReq

None == "none"

VARIABLES
    run,    \* a batch is in flight (State.Running)
    act,    \* the active connection, or None (Links.Active)
    tk,     \* the bound ticket's request id, 0 for none (Links.ActiveTicket)
    tkc,    \* the connection of that ticket
    rq,     \* the request table: requests outstanding, each with its
            \* connection and whether the latch counts it as abandoned
    disc,   \* the discard latch: abandoned requests counted per connection
    up,     \* per connection: open
    hd,     \* per restart handler: where it is and the connection it restarts
    nx,     \* tickets issued so far
    lost    \* history: an event of a live request was absorbed by the latch

vars == <<run, act, tk, tkc, rq, disc, up, hd, nx, lost>>

Req(id, c, ab) == [id |-> id, c |-> c, ab |-> ab]
OnConn(c) == {r \in rq : r.c = c}
Abandoned(c) == {r \in rq : r.c = c /\ r.ab}

Init ==
    /\ run = FALSE /\ act = None /\ tk = 0 /\ tkc = None
    /\ rq = {} /\ disc = [c \in Conns |-> 0] /\ up = [c \in Conns |-> TRUE]
    /\ hd = [h \in Handlers |-> [pc |-> "idle", c |-> None]]
    /\ nx = 0 /\ lost = FALSE

\* In English: "A batch begins on c: the table grants it a request, which is
\* bound to the batch (Machine.Begin and the Granted that answers its Start
\* in the same input, machine.go 342-352 and 376-405). It waits for the
\* connection to have no request outstanding (Ranges.Fetch's awaitIdle,
\* client_ranges.go 97-100) and for no batch to run."
\* Literally: the table gains one request on c, the batch runs on c, and the
\* ticket names the request.
BeginCore(c) ==
    /\ up[c] /\ ~run /\ OnConn(c) = {} /\ nx < MaxReq
    /\ run' = TRUE /\ act' = c /\ tk' = nx + 1 /\ tkc' = c
    /\ rq' = rq \cup {Req(nx + 1, c, FALSE)}
    /\ nx' = nx + 1
    /\ UNCHANGED <<disc, up, lost>>

BeginOn(c) == BeginCore(c) /\ UNCHANGED hd

\* In English: "The batch loop begins a batch on its own."
LoopBegin == \E c \in Conns : BeginOn(c)

\* In English: "The peer's terminal event of a request r arrives and the
\* table settles r. While the latch counts requests on r's connection it
\* absorbs the event and counts one down (Route.Terminal, route.go 117-130),
\* whichever request it ends. Otherwise, if r is the running batch's request,
\* the batch ends and its ticket and connection go (Finish)."
\* Literally: r leaves the table; the latch count of r's connection drops by
\* one when it is above zero; lost is set when the event absorbed was not an
\* abandoned request's.
Term(r) ==
    /\ r \in rq /\ up[r.c]
    /\ rq' = rq \ {r}
    /\ \/ /\ disc[r.c] > 0
          /\ disc' = [disc EXCEPT ![r.c] = @ - 1]
          /\ lost' = (lost \/ ~r.ab)
          /\ \/ /\ SettleClears /\ ~run /\ tk = r.id
                /\ tk' = 0 /\ tkc' = None
                /\ UNCHANGED <<run, act>>
             \/ /\ ~(SettleClears /\ ~run /\ tk = r.id)
                /\ UNCHANGED <<run, act, tk, tkc>>
       \/ /\ disc[r.c] = 0
          /\ UNCHANGED <<disc, lost>>
          /\ \/ /\ run /\ tk = r.id
                /\ run' = FALSE /\ act' = None /\ tk' = 0 /\ tkc' = None
             \/ /\ ~(run /\ tk = r.id)
                /\ UNCHANGED <<run, act, tk, tkc>>
    /\ UNCHANGED <<up, hd, nx>>

\* In English: "The batch's deadline passes and the batch is torn down:
\* machine.go 610-634. Its request is released from the table, the ticket
\* is cleared, and the active connection stays set until a caller's
\* ClearActive."
Expire ==
    /\ run
    /\ run' = FALSE /\ tk' = 0 /\ tkc' = None
    /\ rq' = {r \in rq : r.id # tk}
    /\ UNCHANGED <<act, disc, up, hd, nx, lost>>

\* In English: "Connection c closes and Machine.Forget runs for it, in one
\* input (state/machine.go 267-275): the table forgets every request of c; the
\* batch machine tears down a batch running on c and clears its connection
\* (forget.go 38-52). With ForgetClears, a batch that is not running but whose
\* connection or ticket is c's is cleared as well."
\* Literally: c is closed and its table entries go; a running batch on c ends
\* with no ticket; with ForgetClears a ticket on c is dropped.
Forget(c) ==
    /\ up[c]
    /\ up' = [up EXCEPT ![c] = FALSE]
    /\ rq' = {r \in rq : r.c # c}
    /\ \/ /\ run /\ act = c
          /\ run' = FALSE /\ act' = None /\ tk' = 0 /\ tkc' = None
       \/ /\ ~(run /\ act = c)
          /\ ForgetClears /\ (act = c \/ tkc = c)
          /\ act' = (IF act = c THEN None ELSE act)
          /\ tk' = (IF tkc = c THEN 0 ELSE tk)
          /\ tkc' = (IF tkc = c THEN None ELSE tkc)
          /\ UNCHANGED run
       \/ /\ ~(run /\ act = c)
          /\ ~(ForgetClears /\ (act = c \/ tkc = c))
          /\ UNCHANGED <<run, act, tk, tkc>>
    /\ UNCHANGED <<disc, hd, nx, lost>>

-----------------------------------------------------------------------------
\* The restart handler (chainsync.go 6327-6360), one client call per step

\* In English: "The handler reads Status and sees the batch running on its
\* connection; it holds no lock afterwards."
HRead(h) ==
    /\ hd[h].pc = "idle"
    /\ \E c \in Conns :
          /\ up[c]
          /\ run /\ act = c
          /\ hd' = [hd EXCEPT ![h] = [pc |-> "ab", c |-> c]]
    /\ UNCHANGED <<run, act, tk, tkc, rq, disc, up, nx, lost>>

\* In English: "Route.Abandon (route.go 152-166): the batch ends, its ticket
\* and active connection are kept, the latch counts one more abandoned
\* request on the active connection, and the request stays in the table. With
\* AbandonGuard = "running" a call when no batch runs does nothing."
\* Literally: run is FALSE; disc of the active connection rises by one; the
\* request the ticket names is marked abandoned when it is in the table.
HAbandon(h) ==
    /\ hd[h].pc = "ab"
    /\ \/ /\ AbandonGuard = "running" /\ ~run
          /\ UNCHANGED <<run, rq, disc>>
       \/ /\ ~(AbandonGuard = "running" /\ ~run)
          /\ act = None
          /\ UNCHANGED <<run, rq, disc>>   \* the zero connection: no event carries its key
       \/ /\ ~(AbandonGuard = "running" /\ ~run)
          /\ act # None
          /\ run' = FALSE
          /\ disc' = [disc EXCEPT ![act] = @ + 1]
          /\ rq' = {(IF r.id = tk /\ run THEN [r EXCEPT !.ab = TRUE] ELSE r) : r \in rq}
    /\ hd' = [hd EXCEPT ![h].pc = "clr"]
    /\ UNCHANGED <<act, tk, tkc, up, nx, lost>>

\* In English: "ClearActive (route.go 168-172), taken when no batch runs
\* any more; a batch another step began is left running and the handler is
\* done. It does not clear the ticket."
HClear(h) ==
    /\ hd[h].pc = "clr"
    /\ \/ /\ run
          /\ hd' = [hd EXCEPT ![h].pc = "done"]
          /\ UNCHANGED act
       \/ /\ ~run
          /\ hd' = [hd EXCEPT ![h].pc = "beg"]
          /\ act' = None
    /\ UNCHANGED <<run, tk, tkc, rq, disc, up, nx, lost>>

\* In English: "The restart's Fetch begins a batch on the handler's
\* connection once the table is idle there."
HBegin(h) ==
    /\ hd[h].pc = "beg"
    /\ BeginCore(hd[h].c)
    /\ hd' = [hd EXCEPT ![h].pc = "done"]

\* In English: "The restart ends without a batch: the connection closed while
\* it waited, the context was cancelled, a fork candidate holds the
\* connection or the request failed to send (Ranges.Fetch's error returns)."
HGiveUp(h) ==
    /\ hd[h].pc = "beg"
    /\ hd' = [hd EXCEPT ![h].pc = "done"]
    /\ UNCHANGED <<run, act, tk, tkc, rq, disc, up, nx, lost>>

\* In English: "The model may rest when its ticket budget MaxReq is spent or
\* every connection is closed: nothing more can begin or answer. This is the
\* bound of the model, not a behaviour of the code. It is enabled only then,
\* so a state that cannot move before that is still reported as a deadlock."
\* Literally: a stutter step when nx = MaxReq or no connection is up.
Spent == (nx = MaxReq \/ \A c \in Conns : ~up[c]) /\ UNCHANGED vars

Next ==
    \/ Spent
    \/ LoopBegin \/ Expire
    \/ \E r \in rq : Term(r)
    \/ \E c \in Conns : Forget(c)
    \/ \E h \in Handlers : HRead(h) \/ HAbandon(h) \/ HClear(h) \/ HBegin(h) \/ HGiveUp(h)

Spec == Init /\ [][Next]_vars

\* In English: "Connections are interchangeable." (Safety configs only.)
Sym == Permutations(Conns)

-----------------------------------------------------------------------------
\* Invariants

TypeOK ==
    /\ run \in BOOLEAN /\ act \in Conns \cup {None}
    /\ tk \in 0..MaxReq /\ tkc \in Conns \cup {None}
    /\ (tk = 0) = (tkc = None)
    /\ disc \in [Conns -> 0..MaxReq]
    /\ up \in [Conns -> BOOLEAN]

\* In English: "postForget (forget.go 40-52): no request of a closed
\* connection is tracked by the batch machine."
\* Literally: the bound ticket is not on a closed connection.
NoTrackedOnClosed == \A c \in Conns : ~up[c] => tkc # c

\* In English: "A bound ticket has a request behind it: the reading says not
\* idle (readingOf, apply.go 50-52) only while a batch runs or the request the
\* ticket names is outstanding in the table. Otherwise a capacity wait
\* waits for a batch no input has asked for."
\* Literally: a non-zero ticket is a request in the table or a batch runs.
BoundIsLive == tk # 0 => run \/ \E r \in rq : r.id = tk

\* In English: "The latch never counts more abandoned requests on an open
\* connection than the table still has abandoned there; a count with no
\* request behind it absorbs the next batch's terminal event (Route.Terminal)."
\* Literally: for each open connection, disc is at most the number of
\* abandoned requests outstanding on it.
DiscardNotLeaked == \A c \in Conns : up[c] => disc[c] <= Cardinality(Abandoned(c))

\* In English: "An event of a request the latch did not abandon is never
\* absorbed by it."
\* Literally: lost is never set.
LiveEventKept == ~lost

=============================================================================
