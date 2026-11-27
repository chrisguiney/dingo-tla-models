--------------------------- MODULE PeerGovCloseLane ---------------------------
(***************************************************************************)
(* How close events reach Dingo's peer governor, and what the governor     *)
(* lock does to the connection's callbacks while it closes a connection.   *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8, gOuroboros v0.220.4):                     *)
(*   lane     PeerGovernor.Start subscribes handleConnectionClosedEvent    *)
(*            with EventBus.SubscribeFunc (peergov/peergov.go 438-451):    *)
(*            a buffer of DefaultSubscriberBuffer (1024) events and        *)
(*            SubscriberBackpressureDetach (event/event.go 46, 106-112).   *)
(*   publish  the connection manager's watcher removes the closed          *)
(*            connection from its table, then Publishes ConnectionClosed   *)
(*            (connmanager/connection_manager.go 1030-1066). With the      *)
(*            buffer full, deliverWait waits; under the detach policy it   *)
(*            gives up after channelDeliveryTimeout (5 s), closes the      *)
(*            subscriber and Publish unsubscribes it (event/event.go       *)
(*            480-550). Nothing subscribes the governor again.             *)
(*   handler  handleConnectionClosedEvent takes p.mu, finds the peer       *)
(*            holding the closed ConnectionId and makes it cold            *)
(*            (peergov/connections.go 979-1189).                           *)
(*   gov      a governor pass holding p.mu: reconcile, gossipChurn. While  *)
(*            p.mu is held the handler waits, so its buffer fills.         *)
(*            gossipChurn closes a demoted peer's connection with p.mu     *)
(*            held (peergov/churn.go 121-142); so do reconcile's bootstrap *)
(*            branch (reconcile.go 115-135), enforceStateLimit             *)
(*            (reconcile.go 719-734) and LoadTopologyConfig                *)
(*            (topology.go 318-330).                                       *)
(*   cb       a protocol callback of the connection that takes p.mu: the   *)
(*            chain-sync client's updateChainsyncMetrics calls             *)
(*            UpdatePeerChainSyncObservation (ouroboros/chainsync.go       *)
(*            3905-3970), keep-alive calls RecordServedActivityByConnId.   *)
(*                                                                         *)
(* gOuroboros (summarised from gouroboros-tla-models                       *)
(* specs/connection/ConnectionLifecycle.tla): constant JoinedClose is TRUE *)
(* when Connection.Close waits for running callbacks (7cd17437), FALSE for *)
(* v0.220.4, whose Close waits only for the muxer and its own goroutines   *)
(* (connection.go 258-266, 372-396). Either way Close closes doneChan      *)
(* first, so no new callback starts.                                       *)
(*                                                                         *)
(* Constants:                                                              *)
(*   Policy        "detach" (Dingo) or "block" (the fix: the subscription  *)
(*                 is SubscriberBackpressureBlock, as node.go              *)
(*                 subscribeRequiredEvent does for one-shot transitions)   *)
(*   JoinedClose   as above                                                *)
(*   CloseUnlocked the fix for JoinedClose: the pass releases p.mu before  *)
(*                 it closes the connection                                *)
(*   Cap           the lane's buffer (1024 in Dingo; small here)           *)
(*                                                                         *)
(* The 5 s bound is abstracted: the publisher may give up whenever the     *)
(* lane is full while the handler waits for p.mu. Each connection is held  *)
(* by its own peer, which the model calls by the connection's number.      *)
(*                                                                         *)
(* Reference: UNSOURCED for the lane (ouroboros-network has no event bus;  *)
(* its governor reads connection state from STM, Governor.hs 588-620, so  *)
(* it cannot miss a close). HeldIsLive asks the rule the reference keeps   *)
(* by construction: a peer does not hold a dead connection once its close  *)
(* is no longer pending.                                                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    N,              \* number of connections, each held by its own peer
    Cap,            \* the lane's buffer
    Policy,         \* "detach" or "block"
    JoinedClose,    \* Close waits for running callbacks (gOuroboros 7cd17437)
    CloseUnlocked   \* the fix: a pass closes connections with p.mu released

\* Literally: "Conns is defined as the set of numbers from 1 to N."
Conns == 1..N

VARIABLES
    conn,      \* per connection: "open", "closing" (doneChan closed, Close
               \* waiting), "closed"
    held,      \* per connection: TRUE while its peer still holds it
    pub,       \* connections whose watcher has not yet published the close
    lane,      \* the governor's subscriber buffer
    attached,  \* the governor is still subscribed
    lock,      \* who holds p.mu: "none", "gov", or "cb" (the callback whose
               \* cb entry is "in"); the handler's hold is one atomic step
    gov,       \* the governor pass: "idle", "locked", "closing" (Close of
               \* victim running)
    victim,    \* the connection the pass is closing, or 0
    cb         \* per connection: "idle", "want" (waiting for p.mu), "in"

\* Literally: "vars is defined as the tuple of every variable."
vars == <<conn, held, pub, lane, attached, lock, gov, victim, cb>>

\* In English: "Every connection is open and held; nothing runs."
\* Literally: "Init is defined as: conn maps every connection to "open",
\*   held to TRUE, cb to "idle"; pub is empty; lane is the empty sequence;
\*   attached is TRUE; lock equals "none"; gov equals "idle"; victim
\*   equals 0."
Init ==
    /\ conn = [c \in Conns |-> "open"]
    /\ held = [c \in Conns |-> TRUE]
    /\ pub = {}
    /\ lane = <<>>
    /\ attached = TRUE
    /\ lock = "none"
    /\ gov = "idle"
    /\ victim = 0
    /\ cb = [c \in Conns |-> "idle"]

-----------------------------------------------------------------------------
(* The connection and its watcher *)

\* In English: "Connection c fails or the remote closes it. The watcher
\* will publish its close."
\* Literally: "RemoteClose(c) is defined as: conn[c] equals "open"; conn in
\*   the next state is conn with c mapped to "closed", pub is pub with c
\*   added, and the other variables are unchanged."
RemoteClose(c) ==
    /\ conn[c] = "open"
    /\ conn' = [conn EXCEPT ![c] = "closed"]
    /\ pub' = pub \cup {c}
    /\ UNCHANGED <<held, lane, attached, lock, gov, victim, cb>>

\* In English: "The watcher publishes c's close into the governor's lane.
\* With room, the event is queued. A detached governor gets nothing."
\* Literally: "Publish(c) is defined as: c is in pub, and (attached is
\*   FALSE, or the length of lane is less than Cap); pub in the next state
\*   is pub without c; lane is lane with c appended if attached, else
\*   unchanged; and the other variables are unchanged."
Publish(c) ==
    /\ c \in pub
    /\ ~attached \/ Len(lane) < Cap
    /\ pub' = pub \ {c}
    /\ lane' = IF attached THEN Append(lane, c) ELSE lane
    /\ UNCHANGED <<conn, held, attached, lock, gov, victim, cb>>

\* In English: "Under the detach policy, a publisher that waited on a full
\* lane while the handler is stuck behind p.mu gives up: the governor is
\* unsubscribed, its queued events are dropped, and this one too."
\* Literally: "Detach(c) is defined as: Policy equals "detach", c is in
\*   pub, attached, the length of lane equals Cap, and lock does not equal
\*   "none"; attached in the next state is FALSE, lane is empty, pub is
\*   pub without c, and the other variables are unchanged."
Detach(c) ==
    /\ Policy = "detach" /\ c \in pub /\ attached
    /\ Len(lane) = Cap /\ lock /= "none"
    /\ attached' = FALSE
    /\ lane' = <<>>
    /\ pub' = pub \ {c}
    /\ UNCHANGED <<conn, held, lock, gov, victim, cb>>

-----------------------------------------------------------------------------
(* The governor *)

\* In English: "handleConnectionClosedEvent takes p.mu, and the peer
\* holding the oldest queued connection drops it."
\* Literally: "Handle is defined as: attached, lane is not empty, and lock
\*   equals "none"; held in the next state is held with Head(lane) mapped
\*   to FALSE, lane equals Tail(lane), and the other variables are
\*   unchanged."
Handle ==
    /\ attached /\ lane /= <<>> /\ lock = "none"
    /\ held' = [held EXCEPT ![Head(lane)] = FALSE]
    /\ lane' = Tail(lane)
    /\ UNCHANGED <<conn, pub, attached, lock, gov, victim, cb>>

\* In English: "A governor pass (reconcile, churn) takes p.mu."
\* Literally: "GovLock is defined as: gov equals "idle" and lock equals
\*   "none"; gov in the next state equals "locked", lock equals "gov", and
\*   the other variables are unchanged."
GovLock ==
    /\ gov = "idle" /\ lock = "none"
    /\ gov' = "locked"
    /\ lock' = "gov"
    /\ UNCHANGED <<conn, held, pub, lane, attached, victim, cb>>

\* In English: "The pass releases p.mu."
\* Literally: "GovUnlock is defined as: gov equals "locked"; gov in the
\*   next state equals "idle", lock equals "none", and the other variables
\*   are unchanged."
GovUnlock ==
    /\ gov = "locked"
    /\ gov' = "idle"
    /\ lock' = "none"
    /\ UNCHANGED <<conn, held, pub, lane, attached, victim, cb>>

\* In English: "Churn demotes peer c and drops its connection from the
\* peer, then calls Close on it: doneChan closes at once. Dingo calls
\* Close with p.mu held; with CloseUnlocked it releases p.mu first."
\* Literally: "ChurnClose(c) is defined as: gov equals "locked", held[c],
\*   and conn[c] equals "open"; held in the next state is held with c
\*   mapped to FALSE, conn is conn with c mapped to "closing", victim
\*   equals c, gov equals "closing", lock equals "none" if CloseUnlocked
\*   else unchanged, and the other variables are unchanged."
ChurnClose(c) ==
    /\ gov = "locked" /\ held[c] /\ conn[c] = "open"
    /\ held' = [held EXCEPT ![c] = FALSE]
    /\ conn' = [conn EXCEPT ![c] = "closing"]
    /\ victim' = c
    /\ gov' = "closing"
    /\ lock' = IF CloseUnlocked THEN "none" ELSE lock
    /\ UNCHANGED <<pub, lane, attached, cb>>

\* In English: "Close returns: with JoinedClose only once the victim's
\* callback has returned. The watcher will publish the close. The pass
\* goes on holding p.mu (it re-takes it if it had released it)."
\* Literally: "CloseDone is defined as: gov equals "closing", (JoinedClose
\*   implies cb[victim] equals "idle"), and (lock equals "gov" or lock
\*   equals "none"); conn in the next state is conn with victim mapped to
\*   "closed", pub is pub with victim added, gov equals "locked", lock
\*   equals "gov", victim equals 0, and the other variables are
\*   unchanged."
CloseDone ==
    /\ gov = "closing"
    /\ JoinedClose => cb[victim] = "idle"
    /\ lock \in {"gov", "none"}
    /\ conn' = [conn EXCEPT ![victim] = "closed"]
    /\ pub' = pub \cup {victim}
    /\ gov' = "locked"
    /\ lock' = "gov"
    /\ victim' = 0
    /\ UNCHANGED <<held, lane, attached, cb>>

-----------------------------------------------------------------------------
(* A protocol callback of a connection *)

\* In English: "A callback of open connection c starts and wants p.mu."
\* Literally: "CbStart(c) is defined as: conn[c] equals "open" and cb[c]
\*   equals "idle"; cb in the next state is cb with c mapped to "want",
\*   and the other variables are unchanged."
CbStart(c) ==
    /\ conn[c] = "open" /\ cb[c] = "idle"
    /\ cb' = [cb EXCEPT ![c] = "want"]
    /\ UNCHANGED <<conn, held, pub, lane, attached, lock, gov, victim>>

\* In English: "The callback takes p.mu."
\* Literally: "CbLock(c) is defined as: cb[c] equals "want" and lock
\*   equals "none"; cb in the next state is cb with c mapped to "in", lock
\*   equals "cb", and the other variables are unchanged."
CbLock(c) ==
    /\ cb[c] = "want" /\ lock = "none"
    /\ cb' = [cb EXCEPT ![c] = "in"]
    /\ lock' = "cb"
    /\ UNCHANGED <<conn, held, pub, lane, attached, gov, victim>>

\* In English: "The callback releases p.mu and returns."
\* Literally: "CbDone(c) is defined as: cb[c] equals "in"; cb in the next
\*   state is cb with c mapped to "idle", lock equals "none", and the other
\*   variables are unchanged."
CbDone(c) ==
    /\ cb[c] = "in"
    /\ cb' = [cb EXCEPT ![c] = "idle"]
    /\ lock' = "none"
    /\ UNCHANGED <<conn, held, pub, lane, attached, gov, victim>>

-----------------------------------------------------------------------------

\* In English: "Nothing is left to do: every connection is closed and its
\* close delivered or dropped, the pass is idle and no callback runs."
\* Literally: "Quiet is defined as: for all c, conn[c] equals "closed" and
\*   cb[c] equals "idle"; pub is empty; lane is empty; gov equals "idle"."
Quiet ==
    /\ \A c \in Conns : conn[c] = "closed" /\ cb[c] = "idle"
    /\ pub = {} /\ lane = <<>> /\ gov = "idle"

\* Literally: "Next is defined as: some step of a connection, the governor
\*   or a callback; or Quiet and nothing changes."
Next ==
    \/ \E c \in Conns :
          \/ RemoteClose(c) \/ Publish(c) \/ Detach(c) \/ ChurnClose(c)
          \/ CbStart(c) \/ CbLock(c) \/ CbDone(c)
    \/ Handle \/ GovLock \/ GovUnlock \/ CloseDone
    \/ Quiet /\ UNCHANGED vars

\* Literally: "Spec is defined as: Init, and always Next or vars unchanged."
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants *)

\* Literally: "TypeOK is defined as: each variable is in its set."
TypeOK ==
    /\ conn \in [Conns -> {"open", "closing", "closed"}]
    /\ held \in [Conns -> BOOLEAN]
    /\ pub \subseteq Conns
    /\ lane \in Seq(Conns)
    /\ attached \in BOOLEAN
    /\ lock \in {"none", "gov", "cb"}
    /\ gov \in {"idle", "locked", "closing"}
    /\ victim \in Conns \cup {0}
    /\ cb \in [Conns -> {"idle", "want", "in"}]

\* In English: "A peer holds only a connection that is open, or whose close
\* is still on its way to the handler. Once a close is dropped, the peer
\* stays warm or hot on a dead connection for good: nothing redials it, and
\* an outbound worker stops because the peer still has a client
\* connection."
\* Literally: "HeldIsLive is defined as: for all c, if held[c] and conn[c]
\*   equals "closed", then c is in pub, or there exists an i in the domain
\*   of lane with lane[i] equal to c."
HeldIsLive ==
    \A c \in Conns :
        (held[c] /\ conn[c] = "closed") =>
            (c \in pub \/ \E i \in DOMAIN lane : lane[i] = c)
=============================================================================
