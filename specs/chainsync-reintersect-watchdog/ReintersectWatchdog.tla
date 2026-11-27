------------------------ MODULE ReintersectWatchdog ------------------------
(***************************************************************************)
(* The watchdog Dingo puts on an in-place chain-sync re-intersect, while   *)
(* the client drains the replies it already requested.                     *)
(*                                                                         *)
(* Reference:                                                              *)
(*   [R1] ouroboros-consensus ec239d57f618 MiniProtocol/ChainSync/         *)
(*        Client.hs 925-951 drainThePipe: collect every in-flight reply    *)
(*        and discard it, then continue; 1536-1546: a header that no       *)
(*        longer intersects drains the pipe and sends MsgFindIntersect.    *)
(*        No wall-clock bound is put on the drain.                         *)
(*   [R2] ouroboros-network 5f356486ab3e ChainSync/Codec.hs 54-73: the     *)
(*        chain-sync time limits are per protocol state, the time the      *)
(*        client waits for the peer's next message (mustReply, idle).      *)
(*   [R3] ouroboros-consensus ec239d57f618 MiniProtocol/ChainSync/         *)
(*        Client.hs 1925-1935: the Limit on Patience bucket is paused      *)
(*        while the node waits on its own forecast horizon or selection,   *)
(*        "as our peer is not responsible for this waiting time".          *)
(*                                                                         *)
(* Dingo (integration fbd288d62, origin/main f4e9f6fb8, same code):        *)
(*   [D1] ouroboros/chainsync.go reintersectWithWatchdog: one             *)
(*        context.WithTimeout(chainsyncReintersectTimeout = 5 s) covers   *)
(*        building the points, the drain and the FindIntersect answer of  *)
(*        an outbound connection; expiry closes the connection.           *)
(*   [D2] ouroboros/chainsync.go chainsyncReintersectPreservesReplies and *)
(*        chainsyncCursorCondemned: a deferred header validation recovery *)
(*        keeps processing every drained reply in full, so each one can   *)
(*        wait on the ledger (header capacity, catch-up band, deferred    *)
(*        verification), each wait bounded by catchUpBandWaitTimeout      *)
(*        (60 s). Other reasons discard drained replies at once.          *)
(*                                                                         *)
(* One connection, one re-intersect, from the moment its points are       *)
(* built. The peer owes W replies; it delivers them in order, or stops    *)
(* (a peer parked at its tip). The client hands each delivered reply to   *)
(* one callback at a time, which takes 1..C ticks of local work. Time     *)
(* passes in ticks; the watchdog fires every T ticks.                      *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    W,            \* replies outstanding when the re-intersect starts
    C,            \* the most ticks one callback takes
    T,            \* the watchdog period in ticks
    Mode,         \* "total": Dingo [D1], one bound on the whole drain;
                  \* "silence": the fix, the bound counts only ticks with
                  \* no callback running or finished; "completions": a
                  \* mutation that ignores a callback still running;
                  \* "none": a mutation with no watchdog
    PeerCanStall  \* TRUE when the peer may stop sending, as at its tip

\* In English: "The smaller of a and b."
\* Literally: "Min(a, b) is defined as: if a is at most b then a, else b."
Min(a, b) == IF a <= b THEN a ELSE b

VARIABLES
    phase,      \* "drain", "done" (FindIntersect sent) or "closed"
    owed,       \* replies the peer has not sent yet
    queued,     \* replies received and not yet handed to a callback
    busy,       \* ticks left in the running callback; 0 when none runs
    stalled,    \* TRUE once the peer has stopped sending
    clock,      \* ticks since the watchdog was last armed
    progressed, \* a callback finished since the watchdog was last armed
    silent      \* consecutive ticks with no callback running, capped at T

\* Literally: "vars is defined as the tuple of all eight variables."
vars == <<phase, owed, queued, busy, stalled, clock, progressed, silent>>

\* In English: "The run has just built its points; the peer owes every
\* reply and no callback runs."
\* Literally: "Init is defined as: phase is "drain", owed is W, queued is
\*   0, busy is 0, stalled is FALSE, clock is 0, progressed is FALSE and
\*   silent is 0."
Init ==
    /\ phase = "drain"
    /\ owed = W
    /\ queued = 0
    /\ busy = 0
    /\ stalled = FALSE
    /\ clock = 0
    /\ progressed = FALSE
    /\ silent = 0

\* In English: "The peer sends its next owed reply."
\* Literally: "Deliver is defined as: phase is "drain", stalled is FALSE
\*   and owed is above 0; owed goes down by one and queued up by one; the
\*   other variables are unchanged."
Deliver ==
    /\ phase = "drain" /\ ~stalled /\ owed > 0
    /\ owed' = owed - 1
    /\ queued' = queued + 1
    /\ UNCHANGED <<phase, busy, stalled, clock, progressed, silent>>

\* In English: "The peer stops sending, as a peer at its tip does."
\* Literally: "Stall is defined as: PeerCanStall is TRUE, stalled is FALSE
\*   and owed is above 0; stalled becomes TRUE; the other variables are
\*   unchanged."
Stall ==
    /\ PeerCanStall /\ ~stalled /\ owed > 0 /\ phase = "drain"
    /\ stalled' = TRUE
    /\ UNCHANGED <<phase, owed, queued, busy, clock, progressed, silent>>

\* In English: "The client hands the next received reply to its callback
\* as soon as none runs; the callback will take between 1 and C ticks."
\* Literally: "StartCallback is defined as: phase is "drain", busy is 0
\*   and queued is above 0; queued goes down by one, and busy in the next
\*   state is some number from 1 to C; the other variables are
\*   unchanged."
\* (\E d \in 1..C : P is "there exists a d in 1..C such that P": TLC
\* explores every choice.)
StartCallback ==
    /\ phase = "drain" /\ busy = 0 /\ queued > 0
    /\ queued' = queued - 1
    /\ \E d \in 1..C : busy' = d
    /\ UNCHANGED <<phase, owed, stalled, clock, progressed, silent>>

\* In English: "Every reply has been collected and handled, so the client
\* sends MsgFindIntersect; the run no longer waits on the drain."
\* Literally: "Finish is defined as: phase is "drain" and owed, queued and
\*   busy are all 0; phase becomes "done"; the other variables are
\*   unchanged."
Finish ==
    /\ phase = "drain" /\ owed = 0 /\ queued = 0 /\ busy = 0
    /\ phase' = "done"
    /\ UNCHANGED <<owed, queued, busy, stalled, clock, progressed, silent>>

\* In English: "One tick passes. A running callback does one tick of work
\* and may finish; a tick with no callback running counts as silence.
\* Time passes only while a callback runs or the client waits on a peer
\* that has stopped: a received reply starts its callback at once, a
\* peer that has not stopped sends before the client sits idle, the
\* client sends MsgFindIntersect as soon as the drain ends, and the
\* watchdog fires before its period is exceeded."
\* Literally: "Tick is defined as: phase is "drain", clock is below T,
\*   and either busy is above 0, or stalled is TRUE, owed is above 0 and
\*   queued is 0; busy goes down by one if above 0; progressed becomes
\*   TRUE if busy was 1, else stays; silent becomes 0 if busy was above
\*   0, else the smaller of silent + 1 and T; clock goes up by one; the
\*   other variables are unchanged."
Tick ==
    /\ phase = "drain" /\ clock < T
    /\ \/ busy > 0
       \/ stalled /\ owed > 0 /\ queued = 0
    /\ busy' = IF busy > 0 THEN busy - 1 ELSE 0
    /\ progressed' = (progressed \/ busy = 1)
    /\ silent' = IF busy > 0 THEN 0 ELSE Min(silent + 1, T)
    /\ clock' = clock + 1
    /\ UNCHANGED <<phase, owed, queued, stalled>>

\* In English: "Whether the watchdog, firing now, lets the run go on."
\* Literally: "Rearms is defined as: in the case Mode is "total", FALSE;
\*   "silence", busy is above 0 or progressed is TRUE; "completions",
\*   progressed is TRUE; "none", TRUE."
Rearms ==
    CASE Mode = "total"       -> FALSE
      [] Mode = "silence"     -> busy > 0 \/ progressed
      [] Mode = "completions" -> progressed
      [] Mode = "none"        -> TRUE

\* In English: "The watchdog period ends. It either re-arms or gives up,
\* and giving up closes the connection [D1]."
\* Literally: "Fire is defined as: phase is "drain" and clock equals T;
\*   if Rearms then clock becomes 0, progressed FALSE and phase stays,
\*   else phase becomes "closed" and clock and progressed stay; the other
\*   variables are unchanged."
Fire ==
    /\ phase = "drain" /\ clock = T
    /\ IF Rearms
         THEN /\ clock' = 0 /\ progressed' = FALSE
              /\ UNCHANGED phase
         ELSE /\ phase' = "closed"
              /\ UNCHANGED <<clock, progressed>>
    /\ UNCHANGED <<owed, queued, busy, stalled, silent>>

\* In English: "Once the run has finished or the connection is closed,
\* nothing changes."
\* Literally: "Ended is defined as: phase is "done" or "closed", and no
\*   variable changes."
Ended == phase \in {"done", "closed"} /\ UNCHANGED vars

\* Literally: "Next is defined as: one of the actions above happens."
Next == Deliver \/ Stall \/ StartCallback \/ Finish \/ Tick \/ Fire \/ Ended

\* In English: "Every action that stays possible eventually happens."
\* Literally: "Spec is defined as: Init holds, every step is a Next step
\*   or leaves vars unchanged, and each of Deliver, StartCallback, Finish,
\*   Tick and Fire is weakly fair."
\* (WF_vars(A) is weak fairness: an action that stays enabled forever is
\* eventually taken. Stall gets none: the peer need never stop.)
Spec ==
    /\ Init /\ [][Next]_vars
    /\ WF_vars(Deliver) /\ WF_vars(StartCallback) /\ WF_vars(Finish)
    /\ WF_vars(Tick) /\ WF_vars(Fire)

\* In English: "Every variable stays in its range."
\* Literally: "TypeOK is defined as: phase is one of the three phases,
\*   owed and queued add up to at most W, busy is in 0..C, stalled and
\*   progressed are booleans, and clock and silent are in 0..T."
TypeOK ==
    /\ phase \in {"drain", "done", "closed"}
    /\ owed + queued <= W
    /\ busy \in 0..C
    /\ stalled \in BOOLEAN /\ progressed \in BOOLEAN
    /\ clock \in 0..T /\ silent \in 0..T

\* In English: "The watchdog closes the connection only after T ticks in
\* which no callback ran: only for the peer's silence, never for the
\* node's own work on the replies it already received [R2][R3]."
\* Literally: "CloseBlamesPeer is defined as: if phase is "closed" then
\*   silent is at least T."
CloseBlamesPeer == phase = "closed" => silent >= T

\* In English: "A peer that keeps sending lets the run reach
\* MsgFindIntersect, however long the node spends on each reply [R1]."
\* Literally: "Completes is defined as: eventually phase is "done"."
\* (<>P is "eventually P".)
Completes == <>(phase = "done")

\* In English: "A peer that stops sending with replies owed still gets
\* the connection closed."
\* Literally: "SilentPeerClosed is defined as: whenever stalled is TRUE and
\*   owed is above 0, eventually phase is "closed"."
\* (P ~> Q is "P leads to Q": whenever P holds, Q holds then or later.)
SilentPeerClosed == (stalled /\ owed > 0) ~> (phase = "closed")
=============================================================================
