---------------------- MODULE ChainSyncServerIntersect ----------------------
(***************************************************************************)
(* Dingo's chain-sync server for one connection: where it serves from      *)
(* after the client finds an intersection.                                 *)
(*                                                                         *)
(* The client has agency in Idle and may send MsgFindIntersect there at    *)
(* any time, as often as it likes [R1]. The reference server moves its     *)
(* follower to the intersection, and the first instruction after a found   *)
(* intersection is a roll back to it [R2][R3]. When no point is on the     *)
(* chain the follower does not move [R3]. MsgDone ends the protocol [R1];  *)
(* gOuroboros instead restarts the same Server on that connection [G1],    *)
(* and the client may start over with MsgFindIntersect.                    *)
(*                                                                         *)
(* Dingo (origin/main bc5956337, gOuroboros v0.220.4):                     *)
(*   [D1] ouroboros/chainsync.go chainsyncServerFindIntersect (1310): on   *)
(*        a found point it calls chainsync.State.AddClient(connId, point,  *)
(*        Server) and answers MsgIntersectFound(point).                    *)
(*   [D2] chainsync/chainsync.go AddClient (493-529): with state already   *)
(*        registered for connId it returns it unchanged (504); otherwise   *)
(*        it opens a chain iterator at the point and sets                  *)
(*        NeedsInitialRollback.                                            *)
(*   [D3] ouroboros/chainsync.go chainsyncServerRequestNext (1494): gets   *)
(*        the state through AddClient at the ledger tip (1513); if         *)
(*        NeedsInitialRollback it sends MsgRollBackward(Cursor) and clears *)
(*        it (1532-1546); otherwise it sends the iterator's next block, or *)
(*        MsgAwaitReply and serves the block once it arrives.              *)
(* So a second MsgFindIntersect on the same connection, or the first one   *)
(* after MsgDone, answers MsgIntersectFound(P) and keeps serving from the  *)
(* old iterator.                                                           *)
(*                                                                         *)
(* Constant Reintersect: FALSE is Dingo main; TRUE is the fix, where a     *)
(* found intersection replaces the connection's state with fresh state at  *)
(* the point (a new iterator, NeedsInitialRollback set). Constant          *)
(* IntersectFirst lets the client send MsgFindIntersect only as the first *)
(* message of a session, as a client that connects does, so a failure     *)
(* must go through MsgDone.                                                *)
(*                                                                         *)
(* The chain is linear, points 0 (origin) to tip, and only grows: forks    *)
(* and rollbacks of the chain itself are not modelled.                     *)
(*                                                                         *)
(* Sources.                                                                *)
(*   [R1] IntersectMBO/ouroboros-network 5f356486ab3e,                     *)
(*        ouroboros-network/protocols/lib/Ouroboros/Network/Protocol/      *)
(*        ChainSync/Type.hs 144-169: MsgFindIntersect StIdle -> StIntersect, *)
(*        MsgDone StIdle -> StDone; StIdle is client agency (177).         *)
(*   [R2] IntersectMBO/ouroboros-consensus 136122cc666c,                   *)
(*        ouroboros-consensus/src/ouroboros-consensus/Ouroboros/Consensus/ *)
(*        MiniProtocol/ChainSync/Server.hs 109-166: idle accepts           *)
(*        MsgFindIntersect in every round; handleFindIntersect calls       *)
(*        followerForward and answers MsgIntersectFound pt, then idle.     *)
(*   [R3] same commit, .../Storage/ChainDB/API.hs 1033-1043:               *)
(*        followerForward moves the follower to the first point on the     *)
(*        chain, returns Nothing if it did not move; after a success the   *)
(*        first followerInstruction is a RollBack to that point.           *)
(*   [G1] gOuroboros v0.220.4 protocol/chainsync/server.go handleDone      *)
(*        (302-316): StopForRestart, initProtocol, Start on the same       *)
(*        Server and CallbackContext.                                      *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    MaxTip,        \* the highest slot the chain grows to
    Reintersect,   \* the fix: a found intersection gives fresh state
    IntersectFirst \* MsgFindIntersect only as a session's first message

\* Literally: "None is defined as the number MaxTip + 1, which no point
\*   equals."
None == MaxTip + 1
\* Literally: "Points is defined as the numbers 0 to MaxTip."
Points == 0..MaxTip

VARIABLES
    tip,     \* the ledger tip: the chain is points 0..tip
    proto,   \* the protocol state: "idle" (client agency) or "await"
             \* (server sent MsgAwaitReply and owes a roll)
    srv,     \* Dingo's state for the connection: [has, pos, rb], the
             \* iterator's position (its Cursor) and NeedsInitialRollback
    found,   \* the point of the last MsgIntersectFound not yet followed by
             \* a roll, or None
    last,    \* the last roll sent: [kind, pt, after], after being the
             \* intersection it followed (or None)
    started  \* TRUE once the client sent a message this session

\* Literally: "vars is defined as the tuple of all six variables."
vars == <<tip, proto, srv, found, last, started>>

\* In English: "Nothing is registered; no roll was sent."
\* Literally: "Init is defined as: tip equals 0, proto equals "idle", srv
\*   is the record with has FALSE, pos 0 and rb FALSE, found equals None,
\*   last is the record with kind "none", pt 0 and after None, and started is
\*   FALSE."
Init ==
    /\ tip = 0
    /\ proto = "idle"
    /\ srv = [has |-> FALSE, pos |-> 0, rb |-> FALSE]
    /\ found = None
    /\ last = [kind |-> "none", pt |-> 0, after |-> None]
    /\ started = FALSE

\* In English: "Send a roll: record it with the intersection it follows,
\* which is then used up."
\* Literally: "Roll(k, p) is defined as: last in the next state is the
\*   record with kind k, pt p and after found, and found in the next state
\*   equals None."
Roll(k, p) ==
    /\ last' = [kind |-> k, pt |-> p, after |-> found]
    /\ found' = None

\* In English: "A block is added to the chain."
\* Literally: "Grow is defined as: tip is less than MaxTip, tip in the next
\*   state is tip + 1, and the other variables are unchanged."
Grow ==
    /\ tip < MaxTip
    /\ tip' = tip + 1
    /\ UNCHANGED <<proto, srv, found, last, started>>

\* In English: "MsgFindIntersect([p]) with p on the chain [D1]: the server
\* answers MsgIntersectFound(p). With no state, or with Reintersect, the
\* state is fresh at p; otherwise AddClient keeps the old state [D2]."
\* Literally: "FindFound(p) is defined as: proto equals "idle", p is at
\*   most tip, and (IntersectFirst implies not started); found in the next
\*   state equals p, started in the next state is TRUE, and srv in the next
\*   state is, if srv.has is not true or Reintersect, the record with has
\*   TRUE, pos p and rb TRUE, else srv; and tip, proto and last are
\*   unchanged."
FindFound(p) ==
    /\ proto = "idle" /\ p <= tip
    /\ IntersectFirst => ~started
    /\ found' = p
    /\ started' = TRUE
    /\ srv' = IF ~srv.has \/ Reintersect
                 THEN [has |-> TRUE, pos |-> p, rb |-> TRUE]
                 ELSE srv
    /\ UNCHANGED <<tip, proto, last>>

\* In English: "MsgFindIntersect with no point on the chain: the server
\* answers MsgIntersectNotFound and nothing moves [R3]."
\* Literally: "FindNotFound is defined as: proto equals "idle", and
\*   (IntersectFirst implies not started); started in the next state is TRUE,
\*   and the other variables are unchanged."
FindNotFound ==
    /\ proto = "idle"
    /\ IntersectFirst => ~started
    /\ started' = TRUE
    /\ UNCHANGED <<tip, proto, srv, found, last>>

\* In English: "MsgRequestNext [D3]. With no state, AddClient creates it at
\* the tip and the server rolls back to the tip. With NeedsInitialRollback
\* set it rolls back to the cursor. Otherwise it rolls forward to the next
\* block, or sends MsgAwaitReply at the tip."
\* Literally: "RequestNext is defined as: proto equals "idle", and: if
\*   srv.has is not true then srv in the next state is the record with has
\*   TRUE, pos tip and rb FALSE, and Roll("back", tip), and proto is
\*   unchanged; else if srv.rb then srv in the next state is srv with rb
\*   FALSE, and Roll("back", srv.pos), and proto is unchanged; else if
\*   srv.pos is less than tip then srv in the next state is srv with pos
\*   srv.pos + 1, and Roll("fwd", srv.pos + 1), and proto is unchanged;
\*   else proto in the next state is "await" and srv, found and last are
\*   unchanged; and started in the next state is TRUE, and tip is
\*   unchanged."
RequestNext ==
    /\ proto = "idle"
    /\ IF ~srv.has
           THEN /\ srv' = [has |-> TRUE, pos |-> tip, rb |-> FALSE]
                /\ Roll("back", tip) /\ UNCHANGED proto
       ELSE IF srv.rb
           THEN /\ srv' = [srv EXCEPT !.rb = FALSE]
                /\ Roll("back", srv.pos) /\ UNCHANGED proto
       ELSE IF srv.pos < tip
           THEN /\ srv' = [srv EXCEPT !.pos = srv.pos + 1]
                /\ Roll("fwd", srv.pos + 1) /\ UNCHANGED proto
       ELSE /\ proto' = "await"
            /\ UNCHANGED <<srv, found, last>>
    /\ started' = TRUE
    /\ UNCHANGED tip

\* In English: "After MsgAwaitReply, the next block arrives and the server
\* rolls forward to it."
\* Literally: "Serve is defined as: proto equals "await" and srv.pos is
\*   less than tip; srv in the next state is srv with pos srv.pos + 1, and
\*   Roll("fwd", srv.pos + 1), and proto in the next state is "idle", and
\*   tip and started are unchanged."
Serve ==
    /\ proto = "await" /\ srv.pos < tip
    /\ srv' = [srv EXCEPT !.pos = srv.pos + 1]
    /\ Roll("fwd", srv.pos + 1)
    /\ proto' = "idle"
    /\ UNCHANGED <<tip, started>>

\* In English: "MsgDone: gOuroboros restarts the same Server [G1]. Dingo's
\* state for the connection stays; a new session begins with no
\* intersection."
\* Literally: "Done is defined as: proto equals "idle"; found in the next
\*   state equals None, started in the next state is FALSE, and tip, proto,
\*   srv and last are unchanged."
Done ==
    /\ proto = "idle"
    /\ found' = None
    /\ started' = FALSE
    /\ UNCHANGED <<tip, proto, srv, last>>

\* In English: "The client waits at the end of the modelled chain: not a
\* deadlock, the chain stops growing only because MaxTip bounds it."
\* Literally: "AtMaxTip is defined as: proto equals "await" and tip equals
\*   MaxTip, and all variables are unchanged."
AtMaxTip ==
    /\ proto = "await" /\ tip = MaxTip
    /\ UNCHANGED vars

\* Literally: "Next is defined as: Grow, or there exists a point p such
\*   that FindFound(p), or FindNotFound, or RequestNext, or Serve, or
\*   Done, or AtMaxTip."
Next ==
    \/ Grow
    \/ \E p \in Points : FindFound(p)
    \/ FindNotFound \/ RequestNext \/ Serve \/ Done \/ AtMaxTip

\* Literally: "Spec is defined as: Init, and always [Next] on vars."
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Properties *)

\* In English: "After MsgIntersectFound for point P, the next roll follows
\* P: MsgRollBackward(P), or MsgRollForward of the block after P [R3]."
\* Literally: "FollowsIntersect is defined as: if last.after does not equal
\*   None then (last.kind equals "back" and last.pt equals last.after) or
\*   (last.kind equals "fwd" and last.pt equals last.after + 1)."
FollowsIntersect ==
    last.after /= None =>
        \/ last.kind = "back" /\ last.pt = last.after
        \/ last.kind = "fwd" /\ last.pt = last.after + 1
=============================================================================
