--------------------------- MODULE DmqLocalFeeder ---------------------------
(***************************************************************************)
(* Dingo's DMQ local message notification: the feeder goroutine each local *)
(* connection gets, and the pool cursor it reads with.                     *)
(*                                                                         *)
(* When a local connection arrives, the stack starts a feeder for it       *)
(* [D1]. The feeder reads the message pool through a per-consumer cursor   *)
(* named by a string, consumerID, and hands each message to the            *)
(* connection's notification server queue [D2]. A message the queue        *)
(* refuses is held and offered again, so the feeder makes no progress      *)
(* while the queue refuses it [D2]. The queue refuses a message it has     *)
(* already queued or already delivered, for good [G1]. When the connection *)
(* closes, the close callback cancels the feeder [D3]; the feeder returns  *)
(* at its next wait and, on its way out, deletes the cursor named          *)
(* consumerID [D1]. A cursor that does not exist is created at the start   *)
(* of the pool by the first read under that name [D4].                     *)
(*                                                                         *)
(* consumerID is the connection id's string [D1]. For a Unix socket the    *)
(* remote half of that string is "unix@" and the accepted socket's file    *)
(* descriptor number [D5], and the local half is the socket path. The      *)
(* kernel hands a freed descriptor number to the next accept, so a         *)
(* connection that opens after another one closed can carry the same       *)
(* string, while the old connection's feeder has not yet run its exit.    *)
(* The connection manager's own maps compare the address values, which    *)
(* are distinct per connection, so only the string collides.              *)
(*                                                                         *)
(* The reference, dmq-node's local message notification server, keeps a  *)
(* connection's position in that connection's own server loop, so two    *)
(* connections never share one (UNSOURCED: dmq-node not read for this;     *)
(* the model asks that a connection read only its own position).          *)
(*                                                                         *)
(* Connections open one after another (the next only once the previous    *)
(* has closed, which is when its descriptor is free). Messages are         *)
(* admitted at any time and never expire here; expiry and the queue size  *)
(* bound are left out. Every pool read and every queue offer is one step.  *)
(*                                                                         *)
(* Constants:                                                              *)
(*   CursorKey  "name" (Dingo: the connection id's string) or "conn" (a    *)
(*              name no other connection can carry)                        *)
(*   SameName   TRUE: every connection gets the same descriptor number,    *)
(*              so the same string; FALSE: every string differs            *)
(*   ExitReleases TRUE (Dingo): the feeder deletes its cursor on exit      *)
(*                                                                         *)
(* Sources. Dingo f4e9f6fb8:                                               *)
(*   [D1] dmq/stack.go 573-600 handleInbound: consumerID 588, feeder with  *)
(*        deferred RemovePeer 589-592.                                     *)
(*   [D2] dmq/stack.go 618-676 feed: NextForPeer 636, AddMessage 646, a    *)
(*        refused message is kept in pending 646-652, waits 661-675.       *)
(*   [D3] dmq/stack.go 602-611 handleClosed cancels the feeder.            *)
(*   [D4] dmq/mempool.go 393-430 NextForPeer, RemovePeer, cursorFor.       *)
(*   [D5] connmanager/unix.go 32-70 NewUnixConn: remote "unix@<fd>".       *)
(* gOuroboros v0.220.4:                                                    *)
(*   [G1] protocol/localmessagenotification/server.go 95-145 AddMessage:   *)
(*        "message already acknowledged" 121-123, "message already         *)
(*        queued" 125-128.                                                 *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NConns,       \* the connections, numbered in the order they open
    Msgs,         \* message ids
    CursorKey,    \* "name" or "conn"
    SameName,     \* BOOLEAN
    ExitReleases  \* BOOLEAN

VARIABLES
    pool,     \* sequence of message ids, in admission order (seq = position)
    cstate,   \* each connection: "new", "open" or "closed"
    fstate,   \* each connection's feeder: "none", "running", "cancelled" or "gone"
    has,      \* the cursor names the pool holds
    cur,      \* each cursor name's lastSeq (meaningful only for names in has)
    pending,  \* each feeder's held message, or "none"
    queued,   \* each connection's server: the messages it has taken
    caught,   \* each feeder: its last read found nothing new
    repeat    \* ghost: some feeder offered its server a message it had taken

\* Literally: "vars is defined as the tuple of all nine variables."
vars == <<pool, cstate, fstate, has, cur, pending, queued, caught, repeat>>

\* In English: "The connections, 1 to NConns."
\* Literally: "C is defined as the integers from 1 to NConns."
C == 1..NConns

\* In English: "The string connection c's id renders as: one shared string
\* when descriptors are reused (number 0 stands for it), else c's own."
\* Literally: "Name(c) is defined as the record with kind "name" and n
\*   equal to 0 if SameName, else c."
\* A record `[kind |-> "name", n |-> 0]` is like a Go struct value; two
\* records are equal when every field is.
Name(c) == [kind |-> "name", n |-> IF SameName THEN 0 ELSE c]

\* In English: "The name of the cursor connection c's feeder reads."
\* Literally: "Key(c) is defined as the record with kind "conn" and n equal
\*   to c when CursorKey is "conn", else Name(c)."
Key(c) == IF CursorKey = "conn" THEN [kind |-> "conn", n |-> c] ELSE Name(c)

\* In English: "Every name a cursor can have."
\* Literally: "Keys is defined as the set of records whose kind is "name"
\*   or "conn" and whose n is from 0 to NConns."
\* `[kind : S, n : T]` is the set of all such records.
Keys == [kind : {"name", "conn"}, n : 0..NConns]

\* In English: "The messages in the pool, as a set."
\* Literally: "InPool is defined as the set of pool[i] for every i in the
\*   domain of pool."
InPool == {pool[i] : i \in DOMAIN pool}

\* In English: "A feeder that has not yet returned."
\* Literally: "Live(c) is defined as: fstate[c] is "running" or
\*   "cancelled"."
Live(c) == fstate[c] \in {"running", "cancelled"}

\* In English: "Every variable holds a value of the right kind."
\* Literally: "TypeOK is defined as: pool is a sequence of Msgs, and cstate,
\*   fstate, cur, pending, queued and caught are functions from their
\*   domains into their ranges, and has is a subset of Keys, and repeat is
\*   a boolean."
TypeOK ==
    /\ pool \in Seq(Msgs)
    /\ cstate \in [C -> {"new", "open", "closed"}]
    /\ fstate \in [C -> {"none", "running", "cancelled", "gone"}]
    /\ has \subseteq Keys
    /\ cur \in [Keys -> Nat]
    /\ pending \in [C -> Msgs \cup {"none"}]
    /\ queued \in [C -> SUBSET Msgs]
    /\ caught \in [C -> BOOLEAN]
    /\ repeat \in BOOLEAN

\* In English: "An empty pool, no connection yet."
\* Literally: "Init is defined as: pool is empty, and every connection is
\*   "new" with no feeder, and no cursor exists, and every cursor value is
\*   0, and nothing is pending, queued or caught up, and repeat is FALSE."
Init ==
    /\ pool = <<>>
    /\ cstate = [c \in C |-> "new"]
    /\ fstate = [c \in C |-> "none"]
    /\ has = {}
    /\ cur = [k \in Keys |-> 0]
    /\ pending = [c \in C |-> "none"]
    /\ queued = [c \in C |-> {}]
    /\ caught = [c \in C |-> FALSE]
    /\ repeat = FALSE
-----------------------------------------------------------------------------
(* The pool and the connections. *)

\* In English: "Admit message m; every feeder's wait is woken, so none is
\* caught up any longer [D4]."
\* Literally: "Admit(m) is defined as: m is not in the pool, and pool in the
\*   next state is pool with m appended, and caught in the next state is
\*   FALSE for every connection, and the rest is unchanged."
Admit(m) ==
    /\ m \notin InPool
    /\ pool' = Append(pool, m)
    /\ caught' = [c \in C |-> FALSE]
    /\ UNCHANGED <<cstate, fstate, has, cur, pending, queued, repeat>>

\* In English: "Connection c opens once every earlier one has
\* closed (its descriptor is free), and the stack starts its feeder [D1]."
\* Literally: "Open(c) is defined as: connection c is "new", and for every
\*   j below c connection j is "closed", and c becomes "open" with
\*   a "running" feeder, and the rest is unchanged."
\* `[f EXCEPT ![x] = v]` is f with the value at x replaced by v, like a
\* copy of a Go map with one key set.
Open(c) ==
    /\ cstate[c] = "new"
    /\ \A j \in 1..(c - 1) : cstate[j] = "closed"
    /\ cstate' = [cstate EXCEPT ![c] = "open"]
    /\ fstate' = [fstate EXCEPT ![c] = "running"]
    /\ UNCHANGED <<pool, has, cur, pending, queued, caught, repeat>>

\* In English: "Connection c closes; the close callback cancels its feeder
\* [D3]. The feeder has not returned yet."
\* Literally: "Close(c) is defined as: c is "open", and c becomes "closed",
\*   and its feeder becomes "cancelled", and the rest is unchanged."
Close(c) ==
    /\ cstate[c] = "open"
    /\ cstate' = [cstate EXCEPT ![c] = "closed"]
    /\ fstate' = [fstate EXCEPT ![c] = "cancelled"]
    /\ UNCHANGED <<pool, has, cur, pending, queued, caught, repeat>>
-----------------------------------------------------------------------------
(* One feeder. *)

\* In English: "A live feeder with nothing held reads its cursor: the next
\* message after lastSeq, creating the cursor at the start of the pool if
\* its name is unknown [D4]. A cancelled feeder can still be in its drain
\* loop, which does not look at the cancel [D2]."
\* Literally: "Take(c) is defined as: c's feeder is live and holds nothing,
\*   and with k the cursor name and last its lastSeq (0 when k is not in
\*   has): has in the next state includes k, and if last is below Len(pool)
\*   then cur[k] becomes last + 1 and pending[c] becomes pool[last + 1],
\*   else cur and pending are unchanged and caught[c] becomes TRUE."
Take(c) ==
    /\ Live(c) /\ pending[c] = "none"
    /\ LET k == Key(c)
           last == IF k \in has THEN cur[k] ELSE 0
       IN /\ has' = has \cup {k}
          /\ IF last < Len(pool)
                THEN /\ cur' = [cur EXCEPT ![k] = last + 1]
                     /\ pending' = [pending EXCEPT ![c] = pool[last + 1]]
                     /\ UNCHANGED caught
                ELSE /\ cur' = [cur EXCEPT ![k] = last]
                     /\ caught' = [caught EXCEPT ![c] = TRUE]
                     /\ UNCHANGED pending
    /\ UNCHANGED <<pool, cstate, fstate, queued, repeat>>

\* In English: "The feeder offers its held message to the connection's
\* server queue. The queue takes a message it has not taken before; one it
\* has already taken it refuses, and the feeder keeps holding it [D2][G1]."
\* Literally: "Offer(c) is defined as: c's feeder is live and holds a
\*   message m; if m is in queued[c] then repeat becomes TRUE and the rest
\*   is unchanged, else queued[c] gains m and pending[c] becomes "none"."
Offer(c) ==
    /\ Live(c) /\ pending[c] # "none"
    /\ LET m == pending[c] IN
       IF m \in queued[c]
          THEN /\ repeat' = TRUE
               /\ UNCHANGED <<queued, pending>>
          ELSE /\ queued' = [queued EXCEPT ![c] = @ \cup {m}]
               /\ pending' = [pending EXCEPT ![c] = "none"]
               /\ UNCHANGED repeat
    /\ UNCHANGED <<pool, cstate, fstate, has, cur, caught>>

\* In English: "A cancelled feeder returns from its wait and, on its way
\* out, deletes the cursor with its name [D1]."
\* Literally: "Exit(c) is defined as: c's feeder is "cancelled", and it
\*   becomes "gone", and has in the next state is has without Key(c) when
\*   ExitReleases, else has, and the rest is unchanged."
\* `@` inside EXCEPT stands for the old value at that key.
Exit(c) ==
    /\ fstate[c] = "cancelled"
    /\ fstate' = [fstate EXCEPT ![c] = "gone"]
    /\ has' = IF ExitReleases THEN has \ {Key(c)} ELSE has
    /\ UNCHANGED <<pool, cstate, cur, pending, queued, caught, repeat>>

\* In English: "Every connection has closed and every feeder has returned:
\* the run is over."
\* Literally: "Done is defined as: every connection is "closed" and every
\*   feeder is "gone", and nothing changes."
Done ==
    /\ \A c \in C : cstate[c] = "closed" /\ fstate[c] = "gone"
    /\ UNCHANGED vars

\* Literally: "Next is defined as: some message is admitted, or some
\*   connection opens, closes, or its feeder takes, offers or exits, or
\*   the run is done."
Next ==
    \/ \E m \in Msgs : Admit(m)
    \/ \E c \in C : Open(c) \/ Close(c) \/ Take(c) \/ Offer(c) \/ Exit(c)
    \/ Done

\* Literally: "Spec is defined as: Init holds, and every step is a Next
\*   step or leaves vars unchanged."
Spec == Init /\ [][Next]_vars
-----------------------------------------------------------------------------
(* Invariants. *)

\* In English: "An open connection whose feeder has caught up has been
\* handed every message in the pool."
\* Literally: "NoMissed is defined as: for every connection c that is
\*   "open" with its feeder "running" and caught up, every message in the
\*   pool is in queued[c]."
NoMissed ==
    \A c \in C :
        (cstate[c] = "open" /\ fstate[c] = "running" /\ caught[c])
            => InPool \subseteq queued[c]

\* In English: "No feeder ever offers its connection a message that
\* connection already took. The queue refuses such a message for good, and
\* the feeder holds it, so nothing after it would be delivered."
\* Literally: "NoRepeatOffer is defined as: repeat is FALSE."
NoRepeatOffer == ~repeat

\* In English: "Every cursor belongs to a feeder that has not returned: no
\* cursor outlives its feeder."
\* Literally: "CursorsReleased is defined as: for every name k in has there
\*   exists a connection c whose feeder is live and whose cursor name is
\*   k."
CursorsReleased ==
    \A k \in has : \E c \in C : Live(c) /\ Key(c) = k
=============================================================================
