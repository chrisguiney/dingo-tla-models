---------------------------- MODULE DmqPoolRelay ----------------------------
(***************************************************************************)
(* Dingo's DMQ message pool between its sources and one node-to-node peer: *)
(* what is admitted, what is kept, and what is announced and served back.  *)
(*                                                                         *)
(* Two sources submit messages: a local client [D1] and the peer, whose    *)
(* announced messages this node fetches [D2]. Each runs the admission in   *)
(* two steps, as Add does: checks without the pool lock (expiry, the       *)
(* authenticator, an early duplicate test), then the insert under the      *)
(* write lock, which checks expiry, duplicate and capacity again [D3].     *)
(* The pool holds entries in arrival order with a sequence number that     *)
(* only grows; a sweep removes the expired ones [D3].                      *)
(*                                                                         *)
(* The same peer also pulls from this node. Its cursor is the last         *)
(* sequence number it was given, and each read returns the first entry     *)
(* with a larger one [D3]. An entry that has expired, or whose id the peer *)
(* itself announced, is passed over without being announced [D4]; the     *)
(* announced ids are remembered in a set of bounded size that forgets the  *)
(* oldest [D5]. A body is served only if the pool still holds the message *)
(* and it has not expired [D4].                                            *)
(*                                                                         *)
(* The reference's outbound side (tx-submission, which message submission  *)
(* V1 is) announces every pool entry after its cursor and keeps no record  *)
(* of where an entry came from [R1]; nothing in it forbids announcing an   *)
(* id back to the peer that sent it. V2's outbound was not read for this   *)
(* (UNSOURCED). NotEchoed is therefore asked only of a remembered set at   *)
(* least as large as the message set; EchoProbeBug shows what a smaller    *)
(* one allows.                                                             *)
(*                                                                         *)
(* Message validity (signatures, KES, counters) is gOuroboros's and is     *)
(* modelled there; here a message is authentic or not, and has an expiry   *)
(* time. Expiry precision is also modelled there; here a message is valid  *)
(* while now <= its expiry. The per-pool announcement spacing and the     *)
(* byte bounds are not modelled.                                           *)
(*                                                                         *)
(* Mutations, the constants:                                               *)
(*   RecheckUnderLock  TRUE (Dingo): the insert re-checks duplicate and    *)
(*                     expiry under the write lock [D3] 299-310            *)
(*   Authenticate      TRUE (Dingo): no message reaches the pool without   *)
(*                     the authenticator [D1][D2]                          *)
(*   FilterAnnounce    TRUE (Dingo): an expired entry is not announced     *)
(*   FilterServe       TRUE (Dingo): an expired body is not served         *)
(*   CursorBySeq       TRUE (Dingo): the cursor is a sequence number;      *)
(*                     FALSE: a position in the slice, which the sweep's   *)
(*                     compaction shifts                                   *)
(*                                                                         *)
(* Sources. IntersectMBO/ouroboros-network commit 5f356486ab3e:            *)
(*   [R1] TxSubmission/Outbound.hs 123-232: the outbound reads the        *)
(*        entries after its last ticket and announces them.                *)
(* Dingo f4e9f6fb8:                                                        *)
(*   [D1] dmq/stack.go admit: precheck, VerifyMessage, addToPool.          *)
(*   [D2] dmq/peer_sync.go acceptFromPeer: precheck, Has, then the        *)
(*        batch is authenticated before any Add.                           *)
(*   [D3] dmq/mempool.go Add 259-339 (early duplicate 281-286, insert      *)
(*        under the lock 299-325), NextForPeer 393-411, removeExpired      *)
(*        450-481.                                                         *)
(*   [D4] dmq/peer_sync.go nextMessageIDs (usable: valid and not known),  *)
(*        onRequestSigs (Get and valid).                                   *)
(*   [D5] dmq/peer_idset.go idSet, dmq/peer_sync.go onReplyIDs.           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    NMsgs,            \* message ids are 1..NMsgs; message m expires at time m
    Authentic,        \* the ids whose messages pass the authenticator
    MaxTime,          \* the clock stops here
    MaxPool,          \* entries the pool holds at most
    KnownCap,         \* ids of the peer's the set remembers
    RecheckUnderLock, \* BOOLEAN
    Authenticate,     \* BOOLEAN
    FilterAnnounce,   \* BOOLEAN
    FilterServe,      \* BOOLEAN
    CursorBySeq       \* BOOLEAN

\* In English: "The message ids; 0 stands for none."
\* Literally: "Msgs is defined as the integers from 1 to NMsgs."
Msgs == 1..NMsgs

\* In English: "The two sources."
\* Literally: "Sources is defined as the set holding "local" and "peer"."
Sources == {"local", "peer"}

VARIABLES
    now,         \* the clock
    pool,        \* sequence of [m, seq], in arrival order
    nextSeq,     \* the next sequence number
    sub,         \* each source's admission: [st, m]
    cursor,      \* the peer's cursor: a sequence number, or a position
    taken,       \* ghost: the entries' sequence numbers the cursor returned
    takenTwice,  \* ghost: the cursor returned one entry twice
    known,       \* sequence of ids the peer announced, oldest first
    everKnown,   \* ghost: every id the peer ever announced
    announced,   \* ids announced to the peer
    served,      \* ids whose body was served to the peer
    stale,       \* ghost: an expired id was announced or served
    echoed       \* ghost: an id the peer announced was announced to it

\* Literally: "vars is defined as the tuple of all thirteen variables."
vars == <<now, pool, nextSeq, sub, cursor, taken, takenTwice, known,
          everKnown, announced, served, stale, echoed>>

\* In English: "The elements of a sequence, as a set."
\* Literally: "Range(s) is defined as the set of s[i] for every i in the
\*   domain of s."
Range(s) == {s[i] : i \in DOMAIN s}

\* In English: "The ids in the pool."
\* Literally: "InPool is defined as the set of e.m for every e in the range
\*   of pool."
InPool == {e.m : e \in Range(pool)}

\* In English: "Message m has not expired. Message m expires at time m, so
\* the messages expire one after another."
\* Literally: "Valid(m) is defined as: now is at most m."
Valid(m) == now <= m

\* In English: "The largest sequence number the cursor has passed: the
\* cursor itself, or, for a position, the sequence number at that position
\* (0 before the first)."
\* Literally: "PassedSeq is defined as cursor if CursorBySeq; else 0 if
\*   cursor is 0, else pool[cursor].seq if cursor is a position in pool,
\*   else nextSeq - 1."
PassedSeq ==
    IF CursorBySeq THEN cursor
    ELSE IF cursor = 0 THEN 0
    ELSE IF cursor <= Len(pool) THEN pool[cursor].seq
    ELSE nextSeq - 1

\* In English: "Every variable holds a value of the right kind."
\* Literally: "TypeOK is defined as: now is in 0..MaxTime, and pool is a
\*   sequence of records of an id and a natural number, and each source's
\*   admission is a record of a phase and an id or 0, and the sets are
\*   subsets of Msgs or of Nat, and known is a sequence of Msgs, and the
\*   flags are booleans."
TypeOK ==
    /\ now \in 0..MaxTime
    /\ pool \in Seq([m : Msgs, seq : Nat])
    /\ nextSeq \in Nat /\ cursor \in Nat
    /\ sub \in [Sources -> [st : {"idle", "checked"}, m : Msgs \cup {0}]]
    /\ taken \subseteq Nat /\ takenTwice \in BOOLEAN
    /\ known \in Seq(Msgs) /\ everKnown \subseteq Msgs
    /\ announced \subseteq Msgs /\ served \subseteq Msgs
    /\ stale \in BOOLEAN /\ echoed \in BOOLEAN

\* In English: "An empty pool at time 0; nothing announced either way."
\* Literally: "Init is defined as: now is 0, pool is empty, nextSeq is 1,
\*   both sources are idle, the cursor is 0, and every set and sequence is
\*   empty and every flag FALSE."
Init ==
    /\ now = 0 /\ pool = <<>> /\ nextSeq = 1
    /\ sub = [s \in Sources |-> [st |-> "idle", m |-> 0]]
    /\ cursor = 0 /\ taken = {} /\ takenTwice = FALSE
    /\ known = <<>> /\ everKnown = {}
    /\ announced = {} /\ served = {}
    /\ stale = FALSE /\ echoed = FALSE
-----------------------------------------------------------------------------
(* The clock and the pool. *)

\* In English: "Time passes."
\* Literally: "Tick is defined as: now is below MaxTime, and now grows by
\*   1, and the rest is unchanged."
Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<pool, nextSeq, sub, cursor, taken, takenTwice, known,
                   everKnown, announced, served, stale, echoed>>

\* In English: "The sweep removes every expired entry and compacts the
\* slice, keeping the order [D3]. A cursor that is a position is not
\* moved."
\* Literally: "Sweep is defined as: some entry in the pool has expired, and
\*   pool in the next state is the subsequence of entries still valid, and
\*   the rest is unchanged."
\* `SelectSeq(s, Test)` keeps the elements of s for which Test is TRUE,
\* like a filter loop that appends to a new slice.
Sweep ==
    /\ \E e \in Range(pool) : ~Valid(e.m)
    /\ LET Keep(e) == Valid(e.m) IN pool' = SelectSeq(pool, Keep)
    /\ UNCHANGED <<now, nextSeq, sub, cursor, taken, takenTwice, known,
                   everKnown, announced, served, stale, echoed>>
-----------------------------------------------------------------------------
(* Admission. *)

\* In English: "The peer announces m to this node; its pulling side
\* remembers the id so as not to announce it back, forgetting the oldest
\* past KnownCap [D5]."
\* Literally: "PeerAnnounces(m) is defined as: m is not in known, and known
\*   in the next state is known with m appended, without its first element
\*   when that would exceed KnownCap, and everKnown gains m, and the rest is
\*   unchanged."
PeerAnnounces(m) ==
    /\ m \notin Range(known)
    /\ LET k == Append(known, m)
       IN known' = IF Len(k) > KnownCap THEN Tail(k) ELSE k
    /\ everKnown' = everKnown \cup {m}
    /\ UNCHANGED <<now, pool, nextSeq, sub, cursor, taken, takenTwice,
                   announced, served, stale, echoed>>

\* In English: "Source s starts admitting m: the checks before the lock.
\* A local client may submit any message; the peer's are those it
\* announced. An expired one, one the authenticator refuses, or one
\* already held, is refused here [D1][D2][D3]."
\* Literally: "Check(s, m) is defined as: s is idle, and (s is local or m
\*   is in everKnown), and m is valid, and (not Authenticate or m is in
\*   Authentic), and m is not in the pool, and s becomes checked with m,
\*   and the rest is unchanged."
Check(s, m) ==
    /\ sub[s].st = "idle"
    /\ s = "local" \/ m \in everKnown
    /\ Valid(m)
    /\ ~Authenticate \/ m \in Authentic
    /\ m \notin InPool
    /\ sub' = [sub EXCEPT ![s] = [st |-> "checked", m |-> m]]
    /\ UNCHANGED <<now, pool, nextSeq, cursor, taken, takenTwice, known,
                   everKnown, announced, served, stale, echoed>>

\* In English: "Source s inserts its message under the write lock: still
\* valid, still not held, and room left, or it is refused [D3]."
\* Literally: "Insert(s) is defined as: s is checked with message m, and if
\*   (RecheckUnderLock implies m is valid and not in the pool) and the pool
\*   is below MaxPool, the entry of m with nextSeq is appended and nextSeq
\*   grows by 1, else the pool is unchanged; s becomes idle either way."
\* `A => B` is "if A then B" (TRUE when A is FALSE).
Insert(s) ==
    /\ sub[s].st = "checked"
    /\ LET m == sub[s].m IN
       IF /\ RecheckUnderLock => (Valid(m) /\ m \notin InPool)
          /\ Len(pool) < MaxPool
          THEN /\ pool' = Append(pool, [m |-> m, seq |-> nextSeq])
               /\ nextSeq' = nextSeq + 1
          ELSE UNCHANGED <<pool, nextSeq>>
    /\ sub' = [sub EXCEPT ![s] = [st |-> "idle", m |-> 0]]
    /\ UNCHANGED <<now, cursor, taken, takenTwice, known, everKnown,
                   announced, served, stale, echoed>>
-----------------------------------------------------------------------------
(* Serving the peer. *)

\* In English: "The position of the first entry the cursor has not passed,
\* or 0 when there is none."
\* Literally: "NextPos is defined as: when CursorBySeq, the smallest
\*   position i whose entry's seq exceeds cursor (0 if none); else
\*   cursor + 1 when that is a position of pool, else 0."
\* `CHOOSE x \in S : P(x)` picks the one x in S with P(x), here the
\* smallest qualifying position.
NextPos ==
    IF CursorBySeq
       THEN LET Later == {i \in DOMAIN pool : pool[i].seq > cursor}
            IN IF Later = {} THEN 0
               ELSE CHOOSE i \in Later : \A j \in Later : i <= j
       ELSE IF cursor + 1 <= Len(pool) THEN cursor + 1 ELSE 0

\* In English: "The serving side reads the next entry for the peer and
\* moves the cursor past it. It announces it unless it has expired or the
\* peer announced it [D3][D4]."
\* Literally: "Announce is defined as: NextPos is a position, and with e
\*   that entry: the cursor moves to e.seq (or the position), taken gains
\*   e.seq, takenTwice is set if e.seq was already taken, and when e.m is
\*   usable (valid unless FilterAnnounce is off, and not in known) it is
\*   announced, setting stale if it has expired and echoed if the peer ever
\*   announced it."
Announce ==
    /\ NextPos # 0
    /\ LET i == NextPos
           e == pool[i]
           usable == (FilterAnnounce => Valid(e.m)) /\ e.m \notin Range(known)
       IN /\ cursor' = IF CursorBySeq THEN e.seq ELSE i
          /\ taken' = taken \cup {e.seq}
          /\ takenTwice' = (takenTwice \/ e.seq \in taken)
          /\ IF usable
                THEN /\ announced' = announced \cup {e.m}
                     /\ stale' = (stale \/ ~Valid(e.m))
                     /\ echoed' = (echoed \/ e.m \in everKnown)
                ELSE UNCHANGED <<announced, stale, echoed>>
    /\ UNCHANGED <<now, pool, nextSeq, sub, known, everKnown, served>>

\* In English: "The peer asks for the body of an announced id; it is sent
\* if the pool still holds it and it has not expired [D4]."
\* Literally: "Serve(m) is defined as: m was announced and not yet served,
\*   and m is in the pool, and (FilterServe implies m is valid), and served
\*   gains m, and stale is set if m has expired, and the rest is
\*   unchanged."
Serve(m) ==
    /\ m \in announced /\ m \notin served
    /\ m \in InPool
    /\ FilterServe => Valid(m)
    /\ served' = served \cup {m}
    /\ stale' = (stale \/ ~Valid(m))
    /\ UNCHANGED <<now, pool, nextSeq, sub, cursor, taken, takenTwice,
                   known, everKnown, announced, echoed>>

\* Literally: "Next is defined as: the clock ticks, or the pool is swept,
\*   or the peer announces a message, or a source checks or inserts, or the
\*   serving side announces or serves, or nothing changes (the run may
\*   stop anywhere)."
Next ==
    \/ Tick \/ Sweep \/ Announce
    \/ \E m \in Msgs : PeerAnnounces(m) \/ Serve(m)
    \/ \E s \in Sources : Insert(s) \/ \E m \in Msgs : Check(s, m)
    \/ UNCHANGED vars

\* Literally: "Spec is defined as: Init holds, and every step is a Next
\*   step or leaves vars unchanged."
Spec == Init /\ [][Next]_vars
-----------------------------------------------------------------------------
(* Invariants. *)

\* In English: "The pool holds each id at most once."
\* Literally: "StoredAtMostOnce is defined as: for all positions i and j of
\*   pool, if their ids are equal then i equals j."
StoredAtMostOnce ==
    \A i, j \in DOMAIN pool : pool[i].m = pool[j].m => i = j

\* In English: "Only authentic messages are held."
\* Literally: "OnlyAuthentic is defined as: InPool is a subset of
\*   Authentic."
OnlyAuthentic == InPool \subseteq Authentic

\* In English: "Nothing expired is ever announced or served to the peer."
\* Literally: "NeverStale is defined as: stale is FALSE."
NeverStale == ~stale

\* In English: "The pool never exceeds its bound."
\* Literally: "PoolBounded is defined as: Len(pool) is at most MaxPool, and
\*   Len(known) is at most KnownCap."
PoolBounded == Len(pool) <= MaxPool /\ Len(known) <= KnownCap

\* In English: "The cursor never returns an entry twice, and every held
\* entry it has passed it returned: nothing skipped, across any sweep."
\* Literally: "CursorExact is defined as: takenTwice is FALSE, and for
\*   every entry e in the pool with e.seq at most PassedSeq, e.seq is in
\*   taken."
CursorExact ==
    /\ ~takenTwice
    /\ \A e \in Range(pool) : e.seq <= PassedSeq => e.seq \in taken

\* In English: "No id the peer announced is announced back to it."
\* Literally: "NotEchoed is defined as: echoed is FALSE."
NotEchoed == ~echoed
=============================================================================
