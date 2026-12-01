------------------------ MODULE LedgerStateIntakeOwed ------------------------
(***************************************************************************)
(* What a batch start owes, with the blocks/ split (DESIGN-fetch-queue.md *)
(* 35.4 item 1, 35.8): Pump.Fetch and Refetch run with the intake lock    *)
(* held and return their owed work (rejected headers' closures, resyncs)  *)
(* in an Outcome; the caller settles it after its outermost intake unlock *)
(* (C11's order), and Pipeline.Settle is gone. Every CS section of        *)
(* LedgerStateIntake that starts a batch (batch goes from none to a       *)
(* connection while the goroutine holds CS) leaves its goroutine one owed *)
(* value; the goroutine settles it after it released CS and before it     *)
(* takes CS again. The intake model itself is unchanged.                  *)
(***************************************************************************)
EXTENDS LedgerStateIntake

VARIABLES
    ow,   \* per goroutine: owed values not yet settled
    st    \* owed values settled, in all, and those settled with CS held

\* In English: "A step of the intake model, with each batch start counted
\* against the goroutine holding CS in that step. A goroutine with
\* something owed settles it before it takes CS again."
\* Literally: "OwedNext: Next holds; for every p, ow'[p] is ow[p] plus one
\* if batch goes from None to some connection and csh = p; and no p with
\* ow[p] > 0 takes CS."
Starts(p) == batch = None /\ batch' # None /\ csh = p
OwedNext ==
    /\ Next
    /\ ow' = [p \in Procs |-> ow[p] + IF Starts(p) THEN 1 ELSE 0]
    /\ \A p \in Procs : ow[p] > 0 => ~(csh # p /\ csh' = p)
    /\ UNCHANGED st

\* In English: "Settle what p owes: closures, then resyncs, after the
\* unlock; counted, and recorded if CS is still p's."
\* Literally: "Settle(p): ow[p] > 0; ow[p] becomes 0, st.n grows by ow[p]
\* and st.locked records CS held by p."
Settle(p) ==
    /\ ow[p] > 0
    /\ ow' = [ow EXCEPT ![p] = 0]
    /\ st' = [n |-> st.n + ow[p], locked |-> st.locked \/ csh = p]
    /\ UNCHANGED vars

\* In English: "The intake model with nothing owed at the start."
\* Literally: "OwedInit is Init with every ow[p] 0 and st empty; OwedSpec
\* is OwedInit and always OwedNext or some Settle, or the tuple of every
\* variable unchanged."
OwedInit == Init /\ ow = [p \in Procs |-> 0] /\ st = [n |-> 0, locked |-> FALSE]
OwedSpec == OwedInit /\ [][OwedNext \/ \E p \in Procs : Settle(p)]_<<vars, ow, st>>

\* In English: "Each owed value is settled once, after its goroutine's
\* intake unlock: a goroutine never carries two, and none is settled with
\* CS held."
\* Literally: "OwedOnce: every ow[p] is at most 1. OwedAfterUnlock:
\* st.locked is FALSE."
OwedOnce == \A p \in Procs : ow[p] <= 1
OwedAfterUnlock == ~st.locked
==============================================================================
