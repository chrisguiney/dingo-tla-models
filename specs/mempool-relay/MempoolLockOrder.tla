--------------------------- MODULE MempoolLockOrder ---------------------------
(***************************************************************************)
(* The order in which Dingo's mempool paths take their locks, and the      *)
(* ledger lock the mempool's commits run under. Each path is one goroutine *)
(* that takes its locks in order, holds them all, then releases them. A    *)
(* deadlock (every unfinished path waiting) is a lock-order inversion.     *)
(*                                                                         *)
(* The pool lock and the ledger's validation-commit lock are sync.RWMutex: *)
(* once a writer has called Lock, a new RLock waits for it [G1], so two    *)
(* read holders can deadlock through a third goroutine's pending Lock.     *)
(*                                                                         *)
(* The paths at Dingo f4e9f6fb8 (Variant "dingo"):                         *)
(*   nextTx    pool R, nextTxIdxMu, cacheMutex, relayCacheMutex [D1]       *)
(*   commit    mutationMutex, ledger R, pool W, consumersMutex,            *)
(*             nextTxIdxMu: an admission's or a revalidation's commit,     *)
(*             run by commitIfCurrent under the ledger read lock [D2][L1]  *)
(*   remove    mutationMutex, pool W, consumersMutex, nextTxIdxMu [D3]     *)
(*   stop      mutationMutex, pool W, consumersMutex, cacheMutex,          *)
(*             relayCacheMutex: Stop's teardown clearing caches [D4]       *)
(*   ack       cacheMutex, relayCacheMutex: AcknowledgeOffered, and        *)
(*             RemoveConsumer's cancel and ClearCache [D5]                 *)
(*   addCons   pool R, consumersMutex: AddConsumer [D6]                    *)
(*   capacity  capacityMu, ledger R: refreshCapacity calls CapacityFunc,   *)
(*             which reads the ledger, holding no pool lock [D7]           *)
(*   publish   ledger W: a ledger snapshot publication [L2]                *)
(* Mutations:                                                              *)
(*   "ackIdx"            ack takes nextTxIdxMu under cacheMutex, the       *)
(*                       reverse of nextTx                                 *)
(*   "capacityUnderPool" refreshCapacity reads CapacityFunc while holding  *)
(*                       the pool read lock                                *)
(*                                                                         *)
(* Sources. Go 1.23 sync/rwmutex.go [G1]: "If any goroutine calls Lock     *)
(* while the lock is already held by one or more readers, concurrent calls *)
(* to RLock will block until the writer has acquired (and released) the    *)
(* lock".                                                                  *)
(* Dingo f4e9f6fb8:                                                        *)
(*   [D1] mempool/consumer.go 120-121, 156 (isOffered), 269 (cache-        *)
(*        Transaction), mempool/mempool.go 1015-1023.                      *)
(*   [D2] mempool/mempool.go 2473-2481, 1737-1750.                         *)
(*   [D3] mempool/mempool.go 2907-2911, 3043.                              *)
(*   [D4] mempool/mempool.go 1084-1095, consumer.go 301-315.               *)
(*   [D5] mempool/consumer.go 331-353, mempool/mempool.go 1000-1009.       *)
(*   [D6] mempool/mempool.go 968-986.                                      *)
(*   [D7] mempool/mempool.go 2850-2878; node_mempool_capacity.go 109-120.  *)
(*   [L1] ledger/state.go 16170-16171: commitIfCurrent holds               *)
(*        txValidationCommitMutex.RLock around the mempool's commit.       *)
(*   [L2] ledger/state.go 2740-2742: publishSnapshotsLocked takes          *)
(*        txValidationCommitMutex.Lock.                                    *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANT Variant   \* "dingo", "ackIdx" or "capacityUnderPool"

VARIABLES
    pc,     \* pc[p]: how many of path p's locks p holds
    req,    \* req[p]: TRUE once p has called Lock/RLock on its next lock
    done    \* done[p]: TRUE once p has released everything

\* Literally: "vars is defined as the tuple of pc, req and done."
vars == <<pc, req, done>>

\* In English: "The two reader/writer locks."
\* Literally: "RW is defined as the set of "pool" and "ledger"."
RW == {"pool", "ledger"}

\* In English: "An exclusive (writer) hold of lock l, and a shared one."
\* Literally: "W(l) is the record with l and w TRUE; R(l) the one with w
\*   FALSE."
W(l) == [l |-> l, w |-> TRUE]
R(l) == [l |-> l, w |-> FALSE]

\* In English: "Each path's locks, in the order it takes them."
\* Literally: "Paths is defined as the function from path names to
\*   sequences of holds given below, with ack and capacity depending on
\*   Variant."
Paths ==
    [nextTx   |-> <<R("pool"), W("idx"), W("cache"), W("relay")>>,
     commit   |-> <<W("mutation"), R("ledger"), W("pool"), W("consumers"),
                    W("idx")>>,
     remove   |-> <<W("mutation"), W("pool"), W("consumers"), W("idx")>>,
     stop     |-> <<W("mutation"), W("pool"), W("consumers"), W("cache"),
                    W("relay")>>,
     ack      |-> IF Variant = "ackIdx"
                    THEN <<W("cache"), W("idx")>>
                    ELSE <<W("cache"), W("relay")>>,
     addCons  |-> <<R("pool"), W("consumers")>>,
     capacity |-> IF Variant = "capacityUnderPool"
                    THEN <<R("pool"), W("capacity"), R("ledger")>>
                    ELSE <<W("capacity"), R("ledger")>>,
     publish  |-> <<W("ledger")>>]

\* Literally: "Procs is defined as the domain of Paths: the path names."
Procs == DOMAIN Paths

\* In English: "The locks p holds now: the first pc[p] of its path, until
\* it has released them."
\* Literally: "Held(p) is defined as: the empty set if done[p], else the
\*   set of Paths[p][i] for i from 1 to pc[p]."
Held(p) == IF done[p] THEN {} ELSE {Paths[p][i] : i \in 1..pc[p]}

\* In English: "Lock l with writer mode w can be granted to p now: a
\* writer needs no other holder; a reader needs no other writer holding it
\* and, for a reader/writer lock, none that has already called Lock [G1]."
\* Literally: "Grantable(p, h) is defined as: for all q other than p and
\*   every hold g of q on h.l, g is a read hold and h is a read; and if h is
\*   a read of a lock in RW, no q other than p has requested a write of h.l
\*   it does not hold yet."
Grantable(p, h) ==
    /\ \A q \in Procs \ {p} : \A g \in Held(q) :
          g.l = h.l => (~g.w /\ ~h.w)
    /\ (~h.w /\ h.l \in RW) =>
          \A q \in Procs \ {p} :
             ~(req[q] /\ ~done[q] /\ pc[q] < Len(Paths[q])
               /\ Paths[q][pc[q] + 1] = W(h.l))

\* In English: "p calls Lock or RLock on its next lock."
\* Literally: "Request(p) is defined as: p is not done, and has not
\*   requested, and has locks left to take, and req[p] becomes TRUE."
Request(p) ==
    /\ ~done[p] /\ ~req[p] /\ pc[p] < Len(Paths[p])
    /\ req' = [req EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<pc, done>>

\* In English: "The lock p asked for is granted."
\* Literally: "Acquire(p) is defined as: req[p] is TRUE, and the next hold
\*   of p's path is grantable, and pc[p] grows by 1, and req[p] becomes
\*   FALSE."
Acquire(p) ==
    /\ req[p] /\ Grantable(p, Paths[p][pc[p] + 1])
    /\ pc' = [pc EXCEPT ![p] = pc[p] + 1]
    /\ req' = [req EXCEPT ![p] = FALSE]
    /\ UNCHANGED done

\* In English: "p holds its whole path, does its work, and releases it."
\* Literally: "Release(p) is defined as: p is not done, and pc[p] equals the
\*   length of its path, and done[p] becomes TRUE."
Release(p) ==
    /\ ~done[p] /\ pc[p] = Len(Paths[p])
    /\ done' = [done EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<pc, req>>

\* In English: "Every path has finished; nothing is left to do."
\* Literally: "Finished is defined as: done[p] for every p, and nothing
\*   changes."
Finished == (\A p \in Procs : done[p]) /\ UNCHANGED vars

\* Literally: "Init is defined as: pc is 0, req and done are FALSE, for
\*   every path."
Init ==
    /\ pc = [p \in Procs |-> 0]
    /\ req = [p \in Procs |-> FALSE]
    /\ done = [p \in Procs |-> FALSE]

\* Literally: "Next is defined as: some p takes a Request, Acquire or
\*   Release step, or Finished."
Next == (\E p \in Procs : Request(p) \/ Acquire(p) \/ Release(p)) \/ Finished

\* Literally: "Spec is defined as: Init, and always Next or vars unchanged."
Spec == Init /\ [][Next]_vars

\* In English: "pc stays within each path."
\* Literally: "TypeOK is defined as: pc[p] is between 0 and the length of
\*   p's path, and req[p] and done[p] are booleans, for every p."
TypeOK ==
    \A p \in Procs :
        /\ pc[p] \in 0..Len(Paths[p])
        /\ req[p] \in BOOLEAN /\ done[p] \in BOOLEAN
=============================================================================
