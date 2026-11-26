----------------------------- MODULE SplitPoint -----------------------------
(***************************************************************************)
(* One block whose UTxO changes are more than one Badger transaction      *)
(* takes, written to Dingo's live UTxO store (badgerutxo), then possibly  *)
(* rolled back by the chain, with a crash allowed between any two         *)
(* transactions and the startup recovery after it.                       *)
(*                                                                         *)
(* Dingo sources (blinklabs-io/dingo, database/ledgerdb/badgerutxo):       *)
(*   [D1] chunk.go pointUnits, takeUnits, applyChunked: a block's changes *)
(*        are one unit that a transaction never splits; a unit alone that *)
(*        is too big fails with ErrTxnTooBig and the batch fails. A        *)
(*        chunked batch sets the failure mark in its first transaction    *)
(*        and clears it with the tip in its last.                         *)
(*   [D2] store.go applyLedgerTxn: each transaction writes one journal    *)
(*        record per point it holds, with the prior state of every output *)
(*        it touches and the tip before it; a transaction that continues  *)
(*        a point the previous one wrote records that point as the tip    *)
(*        before it (chainState).                                         *)
(*   [D3] journal.go rollback: undoes the newest record per transaction   *)
(*        and sets the tip to the record's tip before it. Only a rollback *)
(*        that records itself pending (rollbackPendingKey) makes readers  *)
(*        wait and is resumed at startup (ResumeRollback).                *)
(*   [D4] recovery.go PointBefore, internal/utxoset rewindFailed: at      *)
(*        startup a failure mark rolls the store back to the tip before   *)
(*        its oldest record at or after the mark, then clears the mark.   *)
(*                                                                         *)
(* Reference: UNSOURCED. cardano-node's LedgerDB applies and rolls back a *)
(* block atomically; splitting one block over several storage            *)
(* transactions is Dingo's own. The property checked is the one an       *)
(* atomic store gives: whenever no mark makes readers wait, the outputs   *)
(* are exactly those of the tip.                                          *)
(*                                                                         *)
(* Badger rejects a transaction past its size limit with ErrTxnTooBig     *)
(* (dgraph-io/badger v4 txn.go checkSize). The block has two halves, h1   *)
(* and h2; each fits in a transaction and both together do not.           *)
(*                                                                         *)
(* Symbols are read as in specs/hello/Hello.tla.                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    SplitPoint,       \* a point too big for one transaction is written in several
    PendingOnSplit,   \* a rollback over a split point records itself pending first
    MaxCrashes        \* crashes per behaviour

\* Literally: "SplitPoint and PendingOnSplit are each TRUE or FALSE, and
\*   MaxCrashes is a natural number."
ASSUME /\ SplitPoint \in BOOLEAN
       /\ PendingOnSplit \in BOOLEAN
       /\ MaxCrashes \in Nat

\* Literally: "Full is the function from "Q" to the empty set and from "P"
\*   to the set of h1 and h2."
\* In English: the outputs a store at each tip holds. Q is the block before
\* the big block P; P's changes are the two halves.
\* `[x \in S |-> e]` builds a function, like a Go map from every x in S to e.
Full == [t \in {"Q", "P"} |-> IF t = "P" THEN {"h1", "h2"} ELSE {}]

VARIABLES
    tip,      \* the store's tip: "Q" or "P"
    applied,  \* the halves of P whose writes are in the store
    recs,     \* the journal records of P, oldest first
    mark,     \* the failure mark [D1]
    pending,  \* the rollback pending mark [D3]
    phase,    \* "apply", "applied", "rollback", "crashed", "done" or "toobig"
    why,      \* why a rollback runs: "chain" or "rewind"
    pc,       \* the next transaction of the apply
    crashes   \* crashes so far
vars == <<tip, applied, recs, mark, pending, phase, why, pc, crashes>>

\* Literally: "Init: the tip is Q, nothing applied, no records or marks,
\*   phase "apply" at its first transaction, no crashes."
Init == /\ tip = "Q"
        /\ applied = {}
        /\ recs = <<>>
        /\ mark = FALSE
        /\ pending = FALSE
        /\ phase = "apply"
        /\ why = "chain"
        /\ pc = 1
        /\ crashes = 0

\* Literally: "ApplyWhole: phase is "apply" and SplitPoint is off; phase
\*   becomes "toobig"."
\* In English: Dingo main puts the whole block in one transaction, which
\* Badger refuses, on every attempt [D1].
ApplyWhole ==
    /\ phase = "apply"
    /\ ~SplitPoint
    /\ phase' = "toobig"
    /\ UNCHANGED <<tip, applied, recs, mark, pending, why, pc, crashes>>

\* Literally: "ApplyFirst: phase is "apply", SplitPoint is on and pc is 1;
\*   the mark is set, h1 is applied, record r1 is appended and pc becomes 2."
\* In English: the first transaction writes the first half under the
\* failure mark, with a record whose tip before it is Q [D1, D2].
\* `Append(s, x)` adds x at the end of sequence s.
ApplyFirst ==
    /\ phase = "apply"
    /\ SplitPoint
    /\ pc = 1
    /\ mark' = TRUE
    /\ applied' = applied \cup {"h1"}
    /\ recs' = Append(recs, "r1")
    /\ pc' = 2
    /\ UNCHANGED <<tip, pending, phase, why, crashes>>

\* Literally: "ApplyLast: phase is "apply" and pc is 2; h2 is applied,
\*   record r2 appended, the tip becomes P, the mark is cleared and phase
\*   becomes "applied"."
\* In English: the last transaction writes the second half with a record
\* whose tip before it is P itself, moves the tip and clears the mark [D2].
ApplyLast ==
    /\ phase = "apply"
    /\ pc = 2
    /\ applied' = applied \cup {"h2"}
    /\ recs' = Append(recs, "r2")
    /\ tip' = "P"
    /\ mark' = FALSE
    /\ phase' = "applied"
    /\ UNCHANGED <<pending, why, pc, crashes>>

\* Literally: "ChainRollback: phase is "applied"; phase becomes "rollback"
\*   for the chain, and pending is set if PendingOnSplit holds and r2 is
\*   among the records."
\* In English: the chain switches away from P, and the ledger rolls the
\* store back to Q [D3]. The fixed version sees a record that continues a
\* point among those it undoes and records the rollback pending first.
ChainRollback ==
    /\ phase = "applied"
    /\ phase' = "rollback"
    /\ why' = "chain"
    /\ pending' = (PendingOnSplit /\ "r2" \in {recs[i] : i \in 1..Len(recs)})
    /\ UNCHANGED <<tip, applied, recs, mark, pc, crashes>>

\* Literally: "Stay: phase is "applied"; phase becomes "done"."
\* In English: the chain keeps P.
Stay ==
    /\ phase = "applied"
    /\ phase' = "done"
    /\ UNCHANGED <<tip, applied, recs, mark, pending, why, pc, crashes>>

\* Literally: "Undo: phase is "rollback" and there is a record; the newest
\*   record is removed with its half, and the tip becomes P for r2 and Q for
\*   r1."
\* In English: one rollback transaction undoes the newest record and sets
\* the tip to the tip before it [D3]. r2's tip before it is P.
\* `SubSeq(s, 1, n)` is the first n elements of s, like s[:n] in Go.
Undo ==
    /\ phase = "rollback"
    /\ Len(recs) > 0
    /\ LET r == recs[Len(recs)]
       IN /\ applied' = applied \ {IF r = "r2" THEN "h2" ELSE "h1"}
          /\ tip' = IF r = "r2" THEN "P" ELSE "Q"
    /\ recs' = SubSeq(recs, 1, Len(recs) - 1)
    /\ UNCHANGED <<mark, pending, phase, why, pc, crashes>>

\* Literally: "Finish: phase is "rollback" and no record is left; pending
\*   is cleared; a rewind clears the mark and replays the block, a chain
\*   rollback is done."
\* In English: the last rollback transaction clears the pending mark;
\* startup clears the failure mark once rewound, and the ledger applies
\* the block again [D3, D4].
Finish ==
    /\ phase = "rollback"
    /\ Len(recs) = 0
    /\ pending' = FALSE
    /\ IF why = "rewind"
       THEN /\ mark' = FALSE
            /\ phase' = "apply"
            /\ pc' = 1
       ELSE /\ phase' = "done"
            /\ UNCHANGED <<mark, pc>>
    /\ UNCHANGED <<tip, applied, recs, why, crashes>>

\* Literally: "Crash: phase is "apply" or "rollback" and fewer than
\*   MaxCrashes crashes so far; phase becomes "crashed"."
\* In English: the process stops between two transactions.
Crash ==
    /\ phase \in {"apply", "rollback"}
    /\ crashes < MaxCrashes
    /\ phase' = "crashed"
    /\ crashes' = crashes + 1
    /\ UNCHANGED <<tip, applied, recs, mark, pending, why, pc>>

\* Literally: "Restart: phase is "crashed"; with either mark, a rollback
\*   runs, a rewind when the failure mark is set; with neither, the block
\*   is applied again from Q, or the store stays at P."
\* In English: startup resumes a pending rollback and rewinds a failure
\* mark [D3, D4]; with no mark it trusts the store.
Restart ==
    /\ phase = "crashed"
    /\ IF mark \/ pending
       THEN /\ phase' = "rollback"
            /\ why' = IF mark THEN "rewind" ELSE "chain"
            /\ UNCHANGED pc
       ELSE /\ phase' = IF tip = "Q" THEN "apply" ELSE "done"
            /\ pc' = 1
            /\ UNCHANGED why
    /\ UNCHANGED <<tip, applied, recs, mark, pending, crashes>>

\* Literally: "Finished: phase is "done" or "toobig" and nothing changes."
\* In English: the end of a behaviour; not a deadlock.
Finished == phase \in {"done", "toobig"} /\ UNCHANGED vars

\* Literally: "Next is one of the actions."
Next == ApplyWhole \/ ApplyFirst \/ ApplyLast \/ ChainRollback \/ Stay
        \/ Undo \/ Finish \/ Crash \/ Restart \/ Finished

\* Literally: "Spec is Init and always Next or vars unchanged."
Spec == Init /\ [][Next]_vars

\* Literally: "NeverTooBig: phase is not "toobig"."
\* In English: every transaction fits.
NeverTooBig == phase # "toobig"

\* Literally: "Consistent: if neither mark is set, applied equals Full of
\*   the tip."
\* In English: a reader, which waits only while a mark is set, sees the
\* outputs of exactly the tip: never half a block.
Consistent == ~mark /\ ~pending => applied = Full[tip]
=============================================================================
