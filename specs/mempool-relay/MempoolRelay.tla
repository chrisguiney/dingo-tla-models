---------------------------- MODULE MempoolRelay ----------------------------
(***************************************************************************)
(* Dingo's mempool and one relay consumer: the cursor a tx-submission      *)
(* client reads the pool with, against every way the pool changes under    *)
(* it, and the wait for a new transaction against shutdown.                *)
(*                                                                         *)
(* The reference numbers every admitted transaction with a ticket that     *)
(* only grows, and the outbound side remembers the last ticket it          *)
(* announced, lastIdx; each request reads "the transactions after lastIdx" *)
(* from a fresh snapshot [R1]. Removal never moves that cursor, so no      *)
(* transaction is skipped or announced twice. A blocking request waits in  *)
(* STM until that list is not empty, or until Terminate [R1].              *)
(*                                                                         *)
(* Dingo keeps the pool as a slice in admission order and each consumer's  *)
(* cursor as an index into it, nextTxIdx [D1]. Every path that deletes     *)
(* from the slice moves every cursor: a removal at index i decrements a    *)
(* cursor greater than i [D3]; eviction of the k oldest subtracts k,       *)
(* clamped at 0 [D4]; a revalidation swap sets the cursor to the number of *)
(* survivors among the entries before it [D5]. The model keeps the         *)
(* reference's ticket cursor as a ghost, lastTk, and checks that the index *)
(* passes exactly the entries whose ticket is at most lastTk               *)
(* (CursorMatchesTickets).                                                 *)
(*                                                                         *)
(* A consumer that finds nothing subscribes for AddTransaction events      *)
(* while it still holds the pool read lock, then waits for an event, its   *)
(* own cancel (the connection-closed cleanup, RemoveConsumer) or the       *)
(* mempool's done channel [D1][D6][D7]. An admission commits under the     *)
(* pool write lock and publishes its event after releasing it [D2].        *)
(*                                                                         *)
(* Mutations, the constants:                                               *)
(*   RemoveShift   "after" (Dingo: cursor > i) or "atOrAfter" (cursor >= i)*)
(*   EvictShift    "clamp" (Dingo) or "none" (cursor left alone)           *)
(*   RebuildCursor "translate" (Dingo: survivors before the cursor read at *)
(*                 the commit), "keep" (index left, clamped to the new     *)
(*                 length) or "snapshot" (survivors before the cursor read *)
(*                 when the rebuild took its snapshot)                     *)
(*   SkipOffered   TRUE (Dingo): a hash still in the unacknowledged window *)
(*                 is passed over, not offered again [D1] 156              *)
(*   SubscribeUnderLock TRUE (Dingo): the subscription is made before the  *)
(*                 read lock is released [D1] 211                          *)
(*   WaitOnStop    TRUE (Dingo): the wait also ends on the mempool's done  *)
(*                 channel [D1] 229                                        *)
(*   CloseCancels  TRUE: the connection closes and its cleanup cancels the *)
(*                 consumer [D6]; FALSE: nothing but the mempool stop can  *)
(*                 end the wait                                            *)
(*                                                                         *)
(* Ledger validity is not modelled: which entries a revalidation drops is  *)
(* chosen freely. Byte budgets, the per-consumer body cache and its slot   *)
(* wait, and the DAG ordering are not modelled; the window bound stands in *)
(* for the cache limit.                                                    *)
(*                                                                         *)
(* Sources. IntersectMBO/ouroboros-network commit 5f356486ab3e:            *)
(*   [R1] ouroboros-network/lib/Ouroboros/Network/TxSubmission/            *)
(*        Outbound.hs 123-232: client unackedSeq lastIdx; update keeps     *)
(*        only tickets after lastIdx (167) and moves lastIdx to the last   *)
(*        one announced (170-172); the blocking reply waits on             *)
(*        mempoolTxIdsAfter lastIdx being non-empty or Terminate (194-200);*)
(*        the non-blocking one reads the same list (223-226).              *)
(*   [R2] ouroboros-network/lib/Ouroboros/Network/TxSubmission/Mempool/    *)
(*        Reader.hs 53-56: MempoolSnapshot, mempoolTxIdsAfter by ticket.   *)
(* Dingo f4e9f6fb8:                                                        *)
(*   [D1] mempool/consumer.go 108-236 NextTx: read lock 120, cursor test   *)
(*        124, offered skip 156, subscribe 211, wait 225-233.              *)
(*   [D2] mempool/mempool.go 2337-2536 addTransactionAttempt: capacity     *)
(*        check 2392, eviction at commit 2481; AddTransaction publishes    *)
(*        the event after the commit, 2277.                                *)
(*   [D3] mempool/mempool.go 3022-3066 removeTransactionByIndexLocked,     *)
(*        3044.                                                            *)
(*   [D4] mempool/mempool.go 3068-3167 evictOldestLocked, 3123.            *)
(*   [D5] mempool/mempool.go 1646-1800 rebuildOverlayAttempt: prefixValid  *)
(*        1711-1717, abort when mutationSeq moved 1726, cursor 1748.       *)
(*   [D6] mempool/mempool.go 1000-1009 RemoveConsumer; consumer.go 97-106  *)
(*        cancel.                                                          *)
(*   [D7] mempool/mempool.go 1039-1057 Stop closes done.                   *)
(*   [D8] mempool/consumer.go 326-353 AcknowledgeOffered.                  *)
(*                                                                         *)
(* Symbols are explained in the gOuroboros models' KeepAlive.tla header.  *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Txs,                \* transaction ids
    MaxAdds,            \* admissions in all (re-admissions included)
    Capacity,           \* pool entries; an admission into a full pool evicts the oldest
    Window,             \* unacknowledged ids the peer allows
    RemoveShift,        \* "after" or "atOrAfter"
    EvictShift,         \* "clamp" or "none"
    RebuildCursor,      \* "translate", "keep" or "snapshot"
    SkipOffered,        \* BOOLEAN
    SubscribeUnderLock, \* BOOLEAN
    WaitOnStop,         \* BOOLEAN
    CloseCancels        \* BOOLEAN

VARIABLES
    pool,        \* sequence of [tx, tk]: the slice m.transactions, oldest first
    nextTk,      \* the next ticket (Dingo's MempoolTransaction.seq)
    adds,        \* admissions so far
    cursor,      \* consumer.nextTxIdx: entries 1..cursor have been passed
    lastTk,      \* ghost: the reference's lastIdx, the last ticket passed
    offered,     \* consumer.offered: ids announced and not acknowledged
    announced,   \* ghost: tickets announced, in order
    cpc,         \* consumer: "idle", "checked", "waiting" or "exited"
    sub,         \* TRUE while the consumer holds an AddTransaction subscription
    woke,        \* TRUE once an event reached that subscription
    unpublished, \* admissions committed whose event is not yet published
    rpc,         \* revalidation: "idle" or "snapped"
    snap,        \* what the revalidation snapshot read: [seq, cur]
    mutSeq,      \* mutationSeq
    stopped,     \* the mempool's done channel is closed
    cancelled    \* the consumer's done channel is closed

\* Literally: "vars is defined as the tuple of all sixteen variables."
vars == <<pool, nextTk, adds, cursor, lastTk, offered, announced, cpc, sub,
          woke, unpublished, rpc, snap, mutSeq, stopped, cancelled>>

\* In English: "The ids in a sequence, as a set."
\* Literally: "Range(s) is defined as the set of s[i] for every i in the
\*   domain of s."
Range(s) == {s[i] : i \in DOMAIN s}

\* In English: "The transactions in the pool now."
\* Literally: "InPool is defined as the set of e.tx for every e in the range
\*   of pool."
InPool == {e.tx : e \in Range(pool)}

\* In English: "Sequence s without its i-th element."
\* Literally: "RemoveAt(s, i) is defined as the first i - 1 elements of s
\*   followed by the elements from i + 1 to the end."
\* `SubSeq(s, m, n)` is s[m..n], like s[m-1:n] in Go; `\o` joins two
\* sequences, like append(a, b...).
RemoveAt(s, i) == SubSeq(s, 1, i - 1) \o SubSeq(s, i + 1, Len(s))

\* In English: "How many of the first c pool entries survive a drop of the
\* tickets in D."
\* Literally: "Survivors(c, D) is defined as the number of elements of the
\*   set of positions i from 1 to the smaller of c and Len(pool) such that
\*   pool[i].tk is not in D."
Survivors(c, D) ==
    Cardinality({i \in 1..(IF c < Len(pool) THEN c ELSE Len(pool)) :
                    pool[i].tk \notin D})

\* In English: "Every variable holds a value of the right kind."
\* Literally: "TypeOK is defined as: pool is a sequence of records whose tx
\*   is in Txs and tk is a natural number, and cursor and the counters are
\*   natural numbers, and offered is a sequence of Txs, and cpc and rpc are
\*   one of their phases, and the flags are booleans."
TypeOK ==
    /\ pool \in Seq([tx : Txs, tk : Nat])
    /\ nextTk \in Nat /\ adds \in Nat /\ cursor \in Nat /\ lastTk \in Nat
    /\ unpublished \in Nat /\ mutSeq \in Nat
    /\ offered \in Seq(Txs) /\ announced \in Seq(Nat)
    /\ cpc \in {"idle", "checked", "waiting", "exited"}
    /\ rpc \in {"idle", "snapped"}
    /\ sub \in BOOLEAN /\ woke \in BOOLEAN
    /\ stopped \in BOOLEAN /\ cancelled \in BOOLEAN

\* In English: "An empty, running pool and a consumer that has read
\* nothing."
\* Literally: "Init is defined as: pool is the empty sequence, nextTk is 1,
\*   and every counter is 0, and offered and announced are empty, and cpc is
\*   "idle", and rpc is "idle", and snap is the record with seq 0 and cur 0,
\*   and every flag is FALSE."
Init ==
    /\ pool = <<>> /\ nextTk = 1 /\ adds = 0
    /\ cursor = 0 /\ lastTk = 0
    /\ offered = <<>> /\ announced = <<>>
    /\ cpc = "idle" /\ sub = FALSE /\ woke = FALSE /\ unpublished = 0
    /\ rpc = "idle" /\ snap = [seq |-> 0, cur |-> 0] /\ mutSeq = 0
    /\ stopped = FALSE /\ cancelled = FALSE
-----------------------------------------------------------------------------
(* The pool. *)

\* In English: "Admit t under the write lock, a new ticket at the end. A
\* full pool first evicts its oldest entry, moving the cursor back by one,
\* never below 0 [D2][D4]. The event is published later."
\* Literally: "Add(t) is defined as: the mempool is not stopped, and fewer
\*   than MaxAdds admissions happened, and t is not in the pool, and with
\*   full meaning Len(pool) equals Capacity and kept meaning the pool
\*   without its first entry when full (else the pool): pool in the next
\*   state is kept with the record of t and nextTk appended, and cursor in
\*   the next state is, when full, cursor - 1 (0 when cursor is at most 1)
\*   under "clamp" or cursor under "none" (else cursor), and nextTk, adds,
\*   unpublished and mutSeq each grow by 1, and the rest is unchanged."
Add(t) ==
    /\ ~stopped /\ adds < MaxAdds /\ t \notin InPool
    /\ LET full == Len(pool) = Capacity
           kept == IF full THEN Tail(pool) ELSE pool
       IN /\ pool' = Append(kept, [tx |-> t, tk |-> nextTk])
          /\ cursor' = IF full /\ EvictShift = "clamp"
                          THEN (IF cursor > 1 THEN cursor - 1 ELSE 0)
                          ELSE cursor
    /\ nextTk' = nextTk + 1 /\ adds' = adds + 1
    /\ unpublished' = unpublished + 1 /\ mutSeq' = mutSeq + 1
    /\ UNCHANGED <<lastTk, offered, announced, cpc, sub, woke, rpc, snap,
                   stopped, cancelled>>

\* In English: "AddTransaction publishes one committed admission's event,
\* outside the pool locks; a subscribed consumer receives it [D2] 2277."
\* Literally: "Publish is defined as: unpublished is greater than 0, and
\*   unpublished in the next state is one less, and woke in the next state
\*   is woke or sub, and the rest is unchanged."
Publish ==
    /\ unpublished > 0
    /\ unpublished' = unpublished - 1
    /\ woke' = (woke \/ sub)
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   cpc, sub, rpc, snap, mutSeq, stopped, cancelled>>

\* In English: "Remove the entry at position i (a confirmation, expiry or
\* explicit removal) under the write lock; a cursor past it moves back
\* [D3]."
\* Literally: "Remove(i) is defined as: the mempool is not stopped, and
\*   pool in the next state is pool without position i, and cursor in the
\*   next state is cursor - 1 if cursor is at least i (under "after") or at
\*   least i - 1 (under "atOrAfter"), else cursor, and mutSeq grows by 1,
\*   and the rest is unchanged."
\* Go indexes from 0 and TLA+ from 1: Dingo's "nextTxIdx > txIdx" is
\* "cursor >= i" here.
Remove(i) ==
    /\ ~stopped
    /\ pool' = RemoveAt(pool, i)
    /\ cursor' = IF (RemoveShift = "after" /\ cursor >= i)
                    \/ (RemoveShift = "atOrAfter" /\ cursor >= i - 1)
                 THEN cursor - 1 ELSE cursor
    /\ mutSeq' = mutSeq + 1
    /\ UNCHANGED <<nextTk, adds, lastTk, offered, announced, cpc, sub, woke,
                   unpublished, rpc, snap, stopped, cancelled>>

\* In English: "A revalidation snapshots the live order and the mutation
\* sequence; it validates without the pool lock afterwards [D5]."
\* Literally: "RebuildSnap is defined as: the mempool is not stopped, and
\*   rpc is "idle", and rpc in the next state is "snapped", and snap in the
\*   next state records mutSeq and cursor, and the rest is unchanged."
RebuildSnap ==
    /\ ~stopped /\ rpc = "idle"
    /\ rpc' = "snapped" /\ snap' = [seq |-> mutSeq, cur |-> cursor]
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   cpc, sub, woke, unpublished, mutSeq, stopped, cancelled>>

\* In English: "The pool changed since the snapshot (Dingo replays the
\* journal and snapshots again), or the mempool stopped: this attempt ends
\* without a swap [D5] 1726."
\* Literally: "RebuildAbort is defined as: rpc is "snapped", and mutSeq
\*   differs from snap.seq or the mempool is stopped, and rpc in the next
\*   state is "idle", and the rest is unchanged."
RebuildAbort ==
    /\ rpc = "snapped" /\ (mutSeq # snap.seq \/ stopped)
    /\ rpc' = "idle"
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   cpc, sub, woke, unpublished, snap, mutSeq, stopped,
                   cancelled>>

\* In English: "Nothing changed since the snapshot: swap in the survivors,
\* dropping the entries whose tickets are in D, and move the cursor [D5]."
\* Literally: "RebuildCommit(D) is defined as: rpc is "snapped", and the
\*   mempool is not stopped, and mutSeq equals snap.seq, and pool in the
\*   next state is the subsequence of pool whose tickets are not in D, and
\*   cursor in the next state is the survivors before cursor ("translate"),
\*   the smaller of cursor and the new length ("keep") or the survivors
\*   before snap.cur ("snapshot"), and mutSeq grows by 1 when D is not empty,
\*   and rpc is "idle" again, and the rest is unchanged."
\* `SelectSeq(s, Test)` keeps the elements of s for which Test is TRUE, in
\* order; `LAMBDA e : ...` is an unnamed one-argument operator.
RebuildCommit(D) ==
    /\ rpc = "snapped" /\ ~stopped /\ mutSeq = snap.seq
    /\ LET kept == SelectSeq(pool, LAMBDA e : e.tk \notin D)
       IN /\ pool' = kept
          /\ cursor' = CASE RebuildCursor = "translate" -> Survivors(cursor, D)
                         [] RebuildCursor = "keep" ->
                                IF cursor < Len(kept) THEN cursor ELSE Len(kept)
                         [] RebuildCursor = "snapshot" -> Survivors(snap.cur, D)
    /\ mutSeq' = IF D = {} THEN mutSeq ELSE mutSeq + 1
    /\ rpc' = "idle"
    /\ UNCHANGED <<nextTk, adds, lastTk, offered, announced, cpc, sub, woke,
                   unpublished, snap, stopped, cancelled>>

\* In English: "Node shutdown stops the mempool and closes its done
\* channel [D7]."
\* Literally: "Stop is defined as: stopped is FALSE, and stopped in the next
\*   state is TRUE, and the rest is unchanged."
Stop ==
    /\ ~stopped /\ stopped' = TRUE
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   cpc, sub, woke, unpublished, rpc, snap, mutSeq, cancelled>>

\* In English: "The connection closes and its cleanup cancels the consumer
\* [D6]."
\* Literally: "Cancel is defined as: CloseCancels is TRUE, and cancelled is
\*   FALSE, and cancelled in the next state is TRUE, and the rest is
\*   unchanged."
Cancel ==
    /\ CloseCancels /\ ~cancelled /\ cancelled' = TRUE
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   cpc, sub, woke, unpublished, rpc, snap, mutSeq, stopped>>
-----------------------------------------------------------------------------
(* The consumer and its peer. *)

\* In English: "One pass of NextTx under the read lock, when the peer's
\* window has room [D1]. An entry at the cursor is announced, or passed
\* over when its id is still unacknowledged; either way the cursor and the
\* ghost ticket move past it. With nothing at the cursor, the consumer
\* subscribes (under the lock, or after it with the mutation)."
\* Literally: "Next is defined as: cpc is "idle", and cancelled is FALSE,
\*   and Len(offered) is less than Window, and if cursor is less than
\*   Len(pool) then, with e the entry after the cursor: cursor grows by 1,
\*   and lastTk becomes e.tk, and offered and announced grow by e unless
\*   SkipOffered holds and e.tx is already offered; else cpc in the next
\*   state is "waiting" with sub TRUE when SubscribeUnderLock, or "checked"
\*   otherwise; and the rest is unchanged."
Next ==
    /\ cpc = "idle" /\ ~cancelled /\ Len(offered) < Window
    /\ IF cursor < Len(pool)
       THEN LET e == pool[cursor + 1]
                skip == SkipOffered /\ e.tx \in Range(offered)
            IN /\ cursor' = cursor + 1
               /\ lastTk' = e.tk
               /\ offered' = IF skip THEN offered ELSE Append(offered, e.tx)
               /\ announced' = IF skip THEN announced
                                 ELSE Append(announced, e.tk)
               /\ UNCHANGED <<cpc, sub>>
       ELSE /\ IF SubscribeUnderLock
               THEN cpc' = "waiting" /\ sub' = TRUE
               ELSE cpc' = "checked" /\ sub' = sub
            /\ UNCHANGED <<cursor, lastTk, offered, announced>>
    /\ UNCHANGED <<pool, nextTk, adds, woke, unpublished, rpc, snap, mutSeq,
                   stopped, cancelled>>

\* In English: "With the mutation, the subscription is made after the read
\* lock was released."
\* Literally: "Subscribe is defined as: cpc is "checked", and cpc in the
\*   next state is "waiting", and sub in the next state is TRUE, and the
\*   rest is unchanged."
Subscribe ==
    /\ cpc = "checked"
    /\ cpc' = "waiting" /\ sub' = TRUE
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   woke, unpublished, rpc, snap, mutSeq, stopped, cancelled>>

\* In English: "An event ends the wait; NextTx unsubscribes and reads the
\* pool again [D1] 226-228."
\* Literally: "Wake is defined as: cpc is "waiting", and woke is TRUE, and
\*   cpc in the next state is "idle", and sub and woke in the next state are
\*   FALSE, and the rest is unchanged."
Wake ==
    /\ cpc = "waiting" /\ woke
    /\ cpc' = "idle" /\ sub' = FALSE /\ woke' = FALSE
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   unpublished, rpc, snap, mutSeq, stopped, cancelled>>

\* In English: "The consumer's cancel, or (unless the mutation drops it)
\* the mempool's stop, ends the wait, and NextTx returns nothing [D1]
\* 229-235. An idle consumer that is cancelled returns at its next pass
\* [D1] 114-117."
\* Literally: "Exit is defined as: cpc is "waiting" and the consumer is
\*   cancelled or the mempool stopped with WaitOnStop, or cpc is "idle" and
\*   the consumer is cancelled; and cpc in the next state is "exited", and
\*   sub in the next state is FALSE, and the rest is unchanged."
Exit ==
    /\ \/ cpc = "waiting" /\ (cancelled \/ (stopped /\ WaitOnStop))
       \/ cpc = "idle" /\ cancelled
    /\ cpc' = "exited" /\ sub' = FALSE
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, offered, announced,
                   woke, unpublished, rpc, snap, mutSeq, stopped, cancelled>>

\* In English: "The peer acknowledges the oldest n ids it was offered, in
\* its next request [D8]."
\* Literally: "Ack(n) is defined as: cpc is "idle", and n is between 1 and
\*   Len(offered), and offered in the next state is offered without its
\*   first n elements, and the rest is unchanged."
Ack(n) ==
    /\ cpc = "idle" /\ n \in 1..Len(offered)
    /\ offered' = SubSeq(offered, n + 1, Len(offered))
    /\ UNCHANGED <<pool, nextTk, adds, cursor, lastTk, announced, cpc, sub,
                   woke, unpublished, rpc, snap, mutSeq, stopped, cancelled>>

\* In English: "The consumer has returned and the mempool stopped: nothing
\* is left to do, so the system may stay as it is."
\* Literally: "Terminated is defined as: stopped is TRUE, and cpc is
\*   "exited", and no variable changes."
Terminated == stopped /\ cpc = "exited" /\ UNCHANGED vars

\* In English: "Any one of the steps above happens."
\* Literally: "NextState is defined as: some t in Txs with Add(t), or
\*   Publish, or some position i of the pool with Remove(i), or RebuildSnap,
\*   or RebuildAbort, or some set D of the pool's tickets with
\*   RebuildCommit(D), or Stop, or Cancel, or Next, or Subscribe, or Wake,
\*   or Exit, or some n with Ack(n), or Terminated."
\* `SUBSET S` is the set of all subsets of S.
NextState ==
    \/ \E t \in Txs : Add(t)
    \/ Publish
    \/ \E i \in 1..Len(pool) : Remove(i)
    \/ RebuildSnap \/ RebuildAbort
    \/ \E D \in SUBSET {pool[i].tk : i \in 1..Len(pool)} : RebuildCommit(D)
    \/ Stop \/ Cancel
    \/ Next \/ Subscribe \/ Wake \/ Exit
    \/ \E n \in 1..Window : Ack(n)
    \/ Terminated

\* Literally: "Spec is defined as: Init, and always either NextState or
\*   vars unchanged."
Spec == Init /\ [][NextState]_vars
-----------------------------------------------------------------------------
(* Invariants. *)

\* In English: "The pool never holds more than its capacity."
\* Literally: "WithinCapacity is defined as: Len(pool) is at most Capacity."
WithinCapacity == Len(pool) <= Capacity

\* In English: "The cursor never points past the end of the pool."
\* Literally: "CursorInRange is defined as: cursor is at most Len(pool)."
CursorInRange == cursor <= Len(pool)

\* In English: "The pool is in ticket order, as the reference's is."
\* Literally: "PoolInTicketOrder is defined as: for all positions i and j of
\*   the pool, if i is less than j then pool[i].tk is less than pool[j].tk."
PoolInTicketOrder ==
    \A i, j \in 1..Len(pool) : i < j => pool[i].tk < pool[j].tk

\* In English: "The index cursor has passed exactly the entries the
\* reference's ticket cursor has: none skipped, none to be read again [R1]."
\* Literally: "CursorMatchesTickets is defined as: for all positions i of
\*   the pool, i is at most cursor if and only if pool[i].tk is at most
\*   lastTk."
CursorMatchesTickets ==
    \A i \in 1..Len(pool) : (i <= cursor) <=> (pool[i].tk <= lastTk)

\* In English: "No admission is announced twice."
\* Literally: "NoRepeatAnnounce is defined as: for all positions i and j of
\*   announced, if i differs from j then announced[i] differs from
\*   announced[j]."
NoRepeatAnnounce ==
    \A i, j \in DOMAIN announced : i # j => announced[i] # announced[j]

\* In English: "No id appears twice in the unacknowledged window, so an
\* acknowledgement forgets the body it means [D8]."
\* Literally: "OfferedDistinct is defined as: for all positions i and j of
\*   offered, if i differs from j then offered[i] differs from offered[j]."
OfferedDistinct ==
    \A i, j \in DOMAIN offered : i # j => offered[i] # offered[j]

\* In English: "A consumer that waits with no event delivered or still to
\* be published, and nothing else to end its wait, has read the whole
\* pool: no admission was missed."
\* Literally: "NoLostWakeup is defined as: if cpc is "waiting", and woke is
\*   FALSE, and unpublished is 0, and neither stopped nor cancelled, then
\*   cursor equals Len(pool)."
NoLostWakeup ==
    (cpc = "waiting" /\ ~woke /\ unpublished = 0 /\ ~stopped /\ ~cancelled)
        => cursor = Len(pool)
=============================================================================
