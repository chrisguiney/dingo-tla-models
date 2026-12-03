----------------------------- MODULE SetStage -----------------------------
(***************************************************************************)
(* The per-transaction staged batches of Dingo's in-memory LedgerDB sets  *)
(* (the live UTxO set and the sets that ride with it): staged under       *)
(* utxoSetMu, applied after commit under utxoSetApplyMu, merged by        *)
(* readers over the applied set. The plan's sets.Stage owns both locks    *)
(* and keeps the algorithm, so one behaviour serves as current and        *)
(* target (see README); the mutations are what a careless move breaks.    *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*   [S1] utxo_set.go utxoSetBatchForTxn 451-492: under utxoSetMu, find   *)
(*        or create the transaction's batch (numbered by utxoSetSeq) and  *)
(*        stage into it; the first call registers OnFinish (forget an     *)
(*        uncommitted batch) and AfterCommit (applyUtxoSet).              *)
(*   [S2] applyAndForgetUtxoSet 659-664: utxoSetApplyMu.Lock, apply the   *)
(*        batch to config.UtxoSet, then (deferred, still under the write  *)
(*        lock) forgetUtxoSetBatch 556-571 removes it from the maps under *)
(*        utxoSetMu. A rollback batch's event is published after the      *)
(*        unlock (651-656).                                               *)
(*   [S3] Readers (getThroughBatches 1027-1047, iterateLiveUtxos          *)
(*        1399-1430, stakeWithBatch 957-979, and the *_set.go readers):   *)
(*        utxoSetApplyMu.RLock, then utxoSetBatchesSeenBy 580-626: copy   *)
(*        the map under utxoSetMu, then outside it keep each batch whose  *)
(*        transaction IsCommitted, sorted by seq; merge them over the set.*)
(*        pinSetReadsResult (nonce_set.go 252-333) does the same under    *)
(*        RLock (TryRLock at the commit anchor) to pin a read.            *)
(*   [S4] state.go 1666-1683: the fields and their comments.              *)
(*                                                                         *)
(* Abstracted: one staging call per writer; the set's own store, its      *)
(* failure latch (utxoSetFailed) and snapshots; batch contents (a batch   *)
(* is its writer's name); seq order (a view is a set). The commit-anchor  *)
(* reader (CommitPublished instead of IsCommitted, TryRLock) is the same  *)
(* shape and is left out.                                                 *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Writers,   \* write transactions, one batch each (symmetric)
    Readers,   \* set readers (symmetric)
    PReaders,  \* pool-history readers sharing one kept read (symmetric)
    Aborts,    \* TRUE: a writer may roll back instead of committing
    Mut        \* mutations

ASSUME Mut \subseteq {"ForgetOutsideApply", "ForgetBeforeApply",
                      "ReaderNoApplyMu", "ReaderInverts", "NoApplyCount"}

\* In English: "Every goroutine."
\* Literally: "the union of Writers and Readers."
Procs == Writers \cup Readers \cup PReaders

\* In English: "Lock ranks: utxoSetApplyMu outside utxoSetMu."
\* Literally: "a record from the two lock names to numbers."
Rank == [apply |-> 70, set |-> 72]

VARIABLES
    pc,         \* goroutine -> label
    setOwner,   \* utxoSetMu: owner (on false when none)
    applyW,     \* utxoSetApplyMu write side: owner (on false when none)
    applyR,     \* utxoSetApplyMu read side: the readers holding it
    inMap,      \* batches in utxoSetBatches
    committed,  \* batches whose transaction committed
    applied,    \* batches applied to config.UtxoSet
    todo,       \* reader -> batches copied from the map, not yet checked
    seen,       \* reader -> committed batches it will merge
    before,     \* reader -> batches committed when it took its lock
    gh,         \* ghost: double (a batch counted twice), missing, pmissing
    cnt,        \* utxoSetApplies: batches begun applying [S5]
    kept,       \* the pool-history share's kept read: applies and what it
                \* read from the set, (on false when none)
    rd          \* pool-history reader -> applies and staged batches as it
                \* took them

vars == <<pc, setOwner, applyW, applyR, inMap, committed, applied, todo,
          seen, before, gh, cnt, kept, rd>>

Init ==
    /\ pc = [p \in Procs |-> IF p \in Writers THEN "w_stage"
                            ELSE IF p \in Readers THEN "r_lock"
                            ELSE "p_lock"]
    /\ setOwner = "none" /\ applyW = "none" /\ applyR = {}
    /\ inMap = {} /\ committed = {} /\ applied = {}
    /\ todo = [r \in Readers \cup PReaders |-> {}]
    /\ seen = [r \in Readers \cup PReaders |-> {}]
    /\ before = [r \in Readers \cup PReaders |-> {}]
    /\ gh = [double |-> FALSE, missing |-> FALSE, pmissing |-> FALSE]
    /\ cnt = 0 /\ kept = [on |-> FALSE, a |-> 0, h |-> {}]
    /\ rd = [r \in PReaders |-> [a |-> 0, st |-> {}]]

\* In English: "Writer w stages its batch under utxoSetMu [S1]."
\* Literally: "pc of w is w_stage and utxoSetMu free; w joins inMap; pc
\*   w_end."
WStage(w) ==
    /\ pc[w] = "w_stage" /\ setOwner = "none"
    /\ inMap' = inMap \cup {w}
    /\ pc' = [pc EXCEPT ![w] = "w_end"]
    /\ UNCHANGED <<setOwner, applyW, applyR, committed, applied, todo, seen,
                   before, gh, cnt, kept, rd>>

\* In English: "The transaction commits (no ledger lock), or rolls back and
\*   OnFinish forgets the batch under utxoSetMu."
\* Literally: "pc of w is w_end; either w joins committed and pc is the
\*   apply step (w_forget first under ForgetBeforeApply), or, with Aborts
\*   and utxoSetMu free, w leaves inMap and pc w_done."
WEnd(w) ==
    /\ pc[w] = "w_end"
    /\ \/ /\ committed' = committed \cup {w}
          /\ pc' = [pc EXCEPT ![w] = IF "ForgetBeforeApply" \in Mut
                                     THEN "w_forget" ELSE "w_lock"]
          /\ UNCHANGED inMap
       \/ /\ Aborts /\ setOwner = "none"
          /\ inMap' = inMap \ {w}
          /\ pc' = [pc EXCEPT ![w] = "w_done"]
          /\ UNCHANGED committed
    /\ UNCHANGED <<setOwner, applyW, applyR, applied, todo, seen, before, gh, cnt, kept, rd>>

\* In English: "The commit callback takes utxoSetApplyMu for writing [S2]."
\* Literally: "pc of w is w_lock; no owner and no readers; applyW is w;
\*   pc w_apply."
WLock(w) ==
    /\ pc[w] = "w_lock" /\ applyW = "none" /\ applyR = {}
    /\ applyW' = w
    /\ cnt' = cnt + 1
    /\ pc' = [pc EXCEPT ![w] = "w_apply"]
    /\ UNCHANGED <<setOwner, applyR, inMap, committed, applied, todo, seen,
                   before, gh, kept, rd>>

\* In English: "Apply the batch to the set; then forget it still under the
\*   write lock, or, under the mutations, release first or end."
\* Literally: "pc of w is w_apply; w joins applied; next label w_forget,
\*   w_unlock (ForgetBeforeApply: already forgotten) or w_unlock with the
\*   forget after it (ForgetOutsideApply)."
WApply(w) ==
    /\ pc[w] = "w_apply"
    /\ applied' = applied \cup {w}
    /\ pc' = [pc EXCEPT ![w] = IF "ForgetBeforeApply" \in Mut
                                  \/ "ForgetOutsideApply" \in Mut
                               THEN "w_unlock" ELSE "w_forget"]
    /\ UNCHANGED <<setOwner, applyW, applyR, inMap, committed, todo, seen,
                   before, gh, cnt, kept, rd>>

\* In English: "Forget the batch under utxoSetMu."
\* Literally: "pc of w is w_forget, utxoSetMu free; w leaves inMap; next
\*   is w_lock (ForgetBeforeApply), w_done (ForgetOutsideApply, after the
\*   unlock) or w_unlock."
WForget(w) ==
    /\ pc[w] = "w_forget" /\ setOwner = "none"
    /\ inMap' = inMap \ {w}
    /\ pc' = [pc EXCEPT ![w] =
                IF "ForgetBeforeApply" \in Mut /\ w \notin applied
                THEN "w_lock"
                ELSE IF "ForgetOutsideApply" \in Mut THEN "w_done"
                ELSE "w_unlock"]
    /\ UNCHANGED <<setOwner, applyW, applyR, committed, applied, todo, seen,
                   before, gh, cnt, kept, rd>>

\* In English: "Release utxoSetApplyMu."
\* Literally: "pc of w is w_unlock; applyW none; pc w_forget under
\*   ForgetOutsideApply, else w_done."
WUnlock(w) ==
    /\ pc[w] = "w_unlock"
    /\ applyW' = "none"
    /\ pc' = [pc EXCEPT ![w] = IF "ForgetOutsideApply" \in Mut
                               THEN "w_forget" ELSE "w_done"]
    /\ UNCHANGED <<setOwner, applyR, inMap, committed, applied, todo, seen,
                   before, gh, cnt, kept, rd>>

\* In English: "A reader takes utxoSetApplyMu for reading [S3] (the
\*   ReaderInverts mutation copies the map first and locks afterwards)."
\* Literally: "pc of r is r_lock; unless ReaderNoApplyMu, no writer owns
\*   it and r joins applyR; before is committed; pc r_list (r_lock2 under
\*   ReaderInverts: then r_lock takes utxoSetMu first)."
RLock(r) ==
    /\ pc[r] = "r_lock"
    /\ IF "ReaderInverts" \in Mut
       THEN /\ setOwner = "none" /\ setOwner' = r
            /\ todo' = [todo EXCEPT ![r] = inMap]
            /\ pc' = [pc EXCEPT ![r] = "r_lock2"]
            /\ UNCHANGED <<applyR, before, cnt, kept, rd>>
       ELSE /\ IF "ReaderNoApplyMu" \in Mut THEN UNCHANGED applyR
               ELSE applyW = "none" /\ applyR' = applyR \cup {r}
            /\ before' = [before EXCEPT ![r] = committed]
            /\ pc' = [pc EXCEPT ![r] = "r_list"]
            /\ UNCHANGED <<setOwner, todo, cnt, kept, rd>>
    /\ UNCHANGED <<applyW, inMap, committed, applied, seen, gh, cnt, kept, rd>>

\* In English: "Under the inversion: holding utxoSetMu, take
\*   utxoSetApplyMu for reading, then release utxoSetMu."
\* Literally: "pc of r is r_lock2, no writer owns applyMu; r joins
\*   applyR, setOwner none, before is committed, pc r_check."
RLock2(r) ==
    /\ pc[r] = "r_lock2" /\ applyW = "none"
    /\ applyR' = applyR \cup {r} /\ setOwner' = "none"
    /\ before' = [before EXCEPT ![r] = committed]
    /\ pc' = [pc EXCEPT ![r] = "r_check"]
    /\ UNCHANGED <<applyW, inMap, committed, applied, todo, seen, gh, cnt, kept, rd>>

\* In English: "Copy the batch map under utxoSetMu."
\* Literally: "pc of r is r_list, utxoSetMu free; todo is inMap; r_check."
RList(r) ==
    /\ pc[r] = "r_list" /\ setOwner = "none"
    /\ todo' = [todo EXCEPT ![r] = inMap]
    /\ pc' = [pc EXCEPT ![r] = "r_check"]
    /\ UNCHANGED <<setOwner, applyW, applyR, inMap, committed, applied,
                   seen, before, gh, cnt, kept, rd>>

\* In English: "Outside utxoSetMu, check the copied batches one at a time,
\*   in any order, keeping the committed ones; when none is left, merge
\*   them over the applied set: a batch merged twice or a commit from
\*   before the lock that is in neither is a wrong read."
\* Literally: "pc of r is r_check; for some b in todo, b leaves todo and
\*   joins seen if committed; with todo empty, double and missing are
\*   recorded and pc r_unlock."
RCheck(r) ==
    /\ pc[r] = "r_check"
    /\ IF todo[r] # {}
       THEN \E bt \in todo[r] :
              /\ todo' = [todo EXCEPT ![r] = @ \ {bt}]
              /\ seen' = [seen EXCEPT ![r] = IF bt \in committed
                                             THEN @ \cup {bt} ELSE @]
              /\ UNCHANGED <<pc, gh, cnt, kept, rd>>
       ELSE /\ gh' = [gh EXCEPT
                        !.double = @ \/ (seen[r] \cap applied # {}),
                        !.missing = @ \/ ~(before[r] \subseteq
                                           (seen[r] \cup applied))]
            /\ pc' = [pc EXCEPT ![r] = "r_unlock"]
            /\ UNCHANGED <<todo, seen, cnt, kept, rd>>
    /\ UNCHANGED <<setOwner, applyW, applyR, inMap, committed, applied,
                   before, cnt, kept, rd>>

\* In English: "Release the read side."
\* Literally: "pc of r is r_unlock; r leaves applyR; pc r_done."
RUnlock(r) ==
    /\ pc[r] = "r_unlock"
    /\ applyR' = applyR \ {r}
    /\ pc' = [pc EXCEPT ![r] = "r_done"]
    /\ UNCHANGED <<setOwner, applyW, inMap, committed, applied, todo, seen,
                   before, gh, cnt, kept, rd>>

\* In English: "A pool-history reader takes utxoSetApplyMu for reading and,
\*   under utxoSetMu, reads the count of batches begun applying and the
\*   committed batches still in the map (stagedPoolHistory) [S5]."
\* Literally: "pc of r is p_lock; no writer owns applyMu; r joins applyR;
\*   rd of r is cnt and the committed batches in inMap; before is
\*   committed; pc p_unlock."
PLock(r) ==
    /\ pc[r] = "p_lock" /\ applyW = "none"
    /\ applyR' = applyR \cup {r}
    /\ rd' = [rd EXCEPT ![r] = [a |-> cnt, st |-> inMap \cap committed]]
    /\ before' = [before EXCEPT ![r] = committed]
    /\ pc' = [pc EXCEPT ![r] = "p_unlock"]
    /\ UNCHANGED <<setOwner, applyW, inMap, committed, applied, todo, seen,
                   gh, cnt, kept>>

\* In English: "Release the read side; the committed history is read from
\*   the set afterwards, outside the lock."
\* Literally: "pc of r is p_unlock; r leaves applyR; pc p_hist."
PUnlock(r) ==
    /\ pc[r] = "p_unlock"
    /\ applyR' = applyR \ {r}
    /\ pc' = [pc EXCEPT ![r] = "p_hist"]
    /\ UNCHANGED <<setOwner, applyW, inMap, committed, applied, todo, seen,
                   before, gh, cnt, kept, rd>>

\* In English: "Read the committed history: the share's kept read serves
\*   it when no batch began applying since the read took its staged
\*   batches (any kept read under the NoApplyCount mutation); otherwise
\*   the set is read now and kept. The batches the reader ends up with are
\*   its staged ones and what it read of the set; a batch committed before
\*   its lock that is in neither is a wrong read."
\* Literally: "pc of r is p_hist; hist is the kept read when it is usable,
\*   else applied; kept is replaced in the second case; pmissing records
\*   before of r not within rd's staged batches and hist; pc p_done."
PHist(r) ==
    /\ pc[r] = "p_hist"
    /\ LET usable == kept.on
                      /\ ("NoApplyCount" \in Mut \/ kept.a = rd[r].a)
           hist == IF usable THEN kept.h ELSE applied IN
       /\ kept' = IF usable THEN kept ELSE [on |-> TRUE, a |-> rd[r].a, h |-> applied]
       /\ gh' = [gh EXCEPT !.pmissing =
                     @ \/ ~(before[r] \subseteq (rd[r].st \cup hist))]
    /\ pc' = [pc EXCEPT ![r] = "p_done"]
    /\ UNCHANGED <<setOwner, applyW, applyR, inMap, committed, applied, todo,
                   seen, before, cnt, rd>>

\* In English: "Everyone has finished."
\* Literally: "every pc is w_done or r_done."
Terminated == \A p \in Procs : pc[p] \in {"w_done", "r_done", "p_done"}

Next ==
    \/ \E w \in Writers : WStage(w) \/ WEnd(w) \/ WLock(w) \/ WApply(w)
                          \/ WForget(w) \/ WUnlock(w)
    \/ \E r \in Readers : RLock(r) \/ RLock2(r) \/ RList(r) \/ RCheck(r)
                          \/ RUnlock(r)
    \/ \E r \in PReaders : PLock(r) \/ PUnlock(r) \/ PHist(r)
    \/ (Terminated /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* In English: "Writers are interchangeable, and so are readers."
\* Literally: "the union of the permutations of Writers and of Readers."
Perms == Permutations(Writers) \cup Permutations(Readers)
         \cup Permutations(PReaders)

\* In English: "A reader never merges a batch the set already holds."
\* Literally: "the double flag is false."
NoDoubleCount == ~gh.double

\* In English: "A reader sees every batch committed before it locked."
\* Literally: "the missing flag is false."
NoLostBatch == ~gh.missing

\* In English: "Every committed batch reaches the set and leaves the map;
\*   an aborted one only leaves the map (checked at the end)."
\* Literally: "Terminated implies applied is committed and inMap empty."
AllApplied == Terminated => applied = committed /\ inMap = {}

\* In English: "The lock a goroutine is waiting for."
\* Literally: "apply or set or none, by label."
Wants(p) ==
    CASE pc[p] \in {"w_lock", "r_lock2", "p_lock"} -> "apply"
      [] pc[p] = "r_lock" /\ "ReaderInverts" \notin Mut -> "apply"
      [] pc[p] \in {"w_stage", "w_forget", "r_list"} -> "set"
      [] pc[p] = "r_lock" -> "set"
      [] OTHER -> "none"

\* In English: "Only utxoSetApplyMu may be held while waiting for
\*   utxoSetMu, never the reverse."
\* Literally: "for every p wanting a lock, the locks p holds rank lower."
LockOrder ==
    \A p \in Procs :
        Wants(p) # "none" =>
            /\ (setOwner = p => Rank.set < Rank[Wants(p)])
            /\ ((applyW = p \/ p \in applyR) => Rank.apply < Rank[Wants(p)])

\* In English: "A pool-history read never loses a batch: every batch
\*   committed before its lock is in its staged batches or in the history
\*   it read, whether that was read now or kept by an earlier read."
\* Literally: "the pmissing flag is false."
PoolReadComplete == ~gh.pmissing
=============================================================================
