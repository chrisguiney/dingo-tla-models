---------------------------- MODULE HdrStore ----------------------------
(***************************************************************************)
(* The publisher of LedgerState's snapshots as the refactor plan's         *)
(* tip.Store: one writer, one method, Publish(snapshot), and readers that  *)
(* load the published snapshot. The question it answers (TEST-INVENTORY,   *)
(* P5 tip.Store): can a single-writer Publish ever produce a snapshot with *)
(* a tip but no matching epoch, era, parameters or nonce? 105 tests set   *)
(* only currentTip and 67 only currentEra before publishing.               *)
(*                                                                         *)
(* Dingo (fb10c7e19, ledger/):                                             *)
(*  [S1] state.go 2538-2640 publishSnapshotsLocked / storeSnapshots: under *)
(*       ls.Lock, fence.Publish builds the consensus snapshot (epoch, era, *)
(*       parameters, epoch cache, transition) and the tip snapshot (tip,   *)
(*       tip nonce) from the writer-owned fields at once. The plan's       *)
(*       tip.Store.Publish takes that value as one argument.               *)
(*  [S2] the writers, each of which sets a group of fields and publishes:  *)
(*       chunk apply (state.go 10069-10077 at the base): tip, nonce, and,  *)
(*       across a boundary, epoch, era, parameters, cache; rollback        *)
(*       (state.go 5122-5256 and heal_truncate_gap_nonce.go 440-449): all  *)
(*       of them, then the nonce again; eager advance (verify_header.go    *)
(*       3965-3971): the cache tail only; the evaluations (state.go 11373- *)
(*       11379 and 11660-11685 at fb10c7e19): the transition only;         *)
(*       mid-epoch era switch (mid_epoch_era.go 239-249): era, parameters  *)
(*       and the cache tail's era at one tip.                              *)
(* Abstracted: a snapshot is one record. The nonce is the tip it belongs   *)
(* to (-1 when empty). An epoch is EL tips. Parameters are the pair (era,  *)
(* epoch) they were computed for. The era is 1 before epoch H and 2 from   *)
(* it. The cache is the highest epoch it holds. The transition is a flag.  *)
(* The generation, the fence and the two-pointer store are not modelled    *)
(* (HdrNonce and ledgerstate-leaf model them); here one Publish is one     *)
(* atomic replacement of the pointer readers load.                         *)
(*                                                                         *)
(* Mut: TipOnly (a writer sets only the tip, as the tests do), EraOnly (a  *)
(* writer sets only the era), SplitApply (apply publishes the tip and      *)
(* nonce, then the epoch fields in a second Publish), TwoLoads (a reader   *)
(* takes the tip part and the epoch part from two loads), TipNonceOnly (a  *)
(* block apply that sets tip and nonce but not the epoch fields).          *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Mut, NT, EL, H, MaxCm, MaxRb, Atomic

Has(m) == m \in Mut
EpochOf(t) == IF t = 0 THEN 1 ELSE (t - 1) \div EL + 1
EraOf(e) == IF e >= H THEN 2 ELSE 1
Max(a, b) == IF a > b THEN a ELSE b

VARIABLES pub, heal, rbs, half, rd, part, rpc

vars == <<pub, heal, rbs, half, rd, part, rpc>>

\* In English: the complete snapshot a writer builds for a tip: every field
\* is derived from the same tip, so none can come from another apply.
\* Literally: a record whose epoch, era and parameters are functions of the
\* epoch containing t, whose cache covers that epoch, and whose nonce is n.
Snap(t, n, cm, tr) ==
  LET e == EpochOf(t)
  IN [tip |-> t, nonce |-> n, ep |-> e, era |-> EraOf(e), pm |-> <<EraOf(e), e>>,
      cm |-> Max(cm, e), tr |-> tr]

Init ==
  /\ pub = Snap(0, 0, 1, FALSE)
  /\ heal = FALSE /\ rbs = 0 /\ half = FALSE
  /\ rd = pub /\ part = pub /\ rpc = "Idle"

\* ---- the writers: each one is one Publish of a complete snapshot ----

\* In English: apply a block: tip, nonce, and across a boundary the epoch,
\* era, parameters and cache, in one Publish.
Apply ==
  /\ pub.tip < NT /\ ~heal /\ ~half
  /\ LET t2 == pub.tip + 1 IN
     IF Has("TipOnly")
       THEN pub' = [pub EXCEPT !.tip = t2]
     ELSE IF Has("TipNonceOnly")
       THEN pub' = [pub EXCEPT !.tip = t2, !.nonce = t2]
     ELSE IF Has("SplitApply")
       THEN pub' = [pub EXCEPT !.tip = t2, !.nonce = t2]
     ELSE pub' = Snap(t2, t2, pub.cm, pub.tr)
  /\ half' = (Has("SplitApply") /\ EpochOf(pub.tip + 1) # pub.ep)
  /\ UNCHANGED <<heal, rbs, rd, part, rpc>>

\* The second Publish of a split apply: the epoch fields for the tip.
ApplyRest ==
  /\ half
  /\ pub' = Snap(pub.tip, pub.nonce, pub.cm, pub.tr)
  /\ half' = FALSE
  /\ UNCHANGED <<heal, rbs, rd, part, rpc>>

\* In English: a peer rollback: everything is rebuilt for the truncation
\* point; the tip nonce is empty until the heal's second Publish unless the
\* repair is part of the first (Atomic).
Rollback ==
  /\ pub.tip > 0 /\ rbs < MaxRb /\ ~heal /\ ~half
  /\ \E d \in 1..pub.tip :
       pub' = Snap(pub.tip - d, IF Atomic THEN pub.tip - d ELSE -1,
                   EpochOf(pub.tip - d), FALSE)
  /\ heal' = ~Atomic /\ rbs' = rbs + 1
  /\ UNCHANGED <<half, rd, part, rpc>>

Heal ==
  /\ heal
  /\ pub' = [pub EXCEPT !.nonce = pub.tip]
  /\ heal' = FALSE
  /\ UNCHANGED <<rbs, half, rd, part, rpc>>

\* In English: the eager epoch-cache advance appends one epoch.
Eager ==
  /\ pub.cm < MaxCm /\ ~half
  /\ pub' = [pub EXCEPT !.cm = @ + 1]
  /\ UNCHANGED <<heal, rbs, half, rd, part, rpc>>

\* In English: an evaluation finds the transition.
Eval ==
  /\ ~pub.tr /\ ~half
  /\ pub' = [pub EXCEPT !.tr = TRUE]
  /\ UNCHANGED <<heal, rbs, half, rd, part, rpc>>

\* In English: the mid-epoch era switch of the epoch before the hard fork:
\* era, parameters at one tip.
EraSwitch ==
  /\ pub.ep + 1 = H /\ pub.era = EraOf(pub.ep) /\ ~heal /\ ~half
  /\ pub' = [pub EXCEPT !.era = 2, !.pm = <<2, pub.ep>>]
  /\ UNCHANGED <<heal, rbs, half, rd, part, rpc>>

\* A writer that sets only the era (the tests' shape), under EraOnly.
PartialEra ==
  /\ Has("EraOnly") /\ ~heal /\ ~half
  /\ pub' = [pub EXCEPT !.era = 2]
  /\ UNCHANGED <<heal, rbs, half, rd, part, rpc>>

\* ---- readers ----

\* In English: a reader takes the published snapshot as one value.
Load ==
  /\ ~Has("TwoLoads") /\ rd' = pub
  /\ UNCHANGED <<pub, heal, rbs, half, part, rpc>>

Load1 ==
  /\ Has("TwoLoads") /\ rpc = "Idle"
  /\ part' = pub /\ rpc' = "Two"
  /\ UNCHANGED <<pub, heal, rbs, half, rd>>

Load2 ==
  /\ rpc = "Two"
  /\ rd' = [part EXCEPT !.ep = pub.ep, !.era = pub.era, !.pm = pub.pm, !.cm = pub.cm]
  /\ rpc' = "Idle"
  /\ UNCHANGED <<pub, heal, rbs, half, part>>

Quiet == ~heal /\ ~half /\ rpc = "Idle"
Terminated == Quiet /\ pub.tip = NT /\ rbs = MaxRb /\ pub.cm = MaxCm /\ pub.tr
              /\ UNCHANGED vars

Next ==
  \/ Apply \/ ApplyRest \/ Rollback \/ Heal \/ Eager \/ Eval \/ EraSwitch
  \/ PartialEra \/ Load \/ Load1 \/ Load2 \/ Terminated

Spec == Init /\ [][Next]_vars

TypeOK ==
  /\ pub.tip \in 0..NT /\ pub.nonce \in -1..NT /\ pub.cm \in 1..MaxCm
  /\ pub.ep \in 1..MaxCm /\ pub.era \in 1..2 /\ pub.tr \in BOOLEAN

\* In English: a snapshot is complete and consistent: its epoch is the one
\* containing its tip, its era is the epoch's (or the next era's during the
\* mid-epoch switch before the transition), its parameters were computed for
\* that era and epoch, and its epoch cache covers the epoch.
\* Literally: ep = EpochOf(tip), era = EraOf(ep) or the switched era of the
\* epoch before H, pm = <<era, ep>>, cm >= ep.
Consistent(s) ==
  /\ s.ep = EpochOf(s.tip)
  /\ \/ s.era = EraOf(s.ep)
     \/ s.era = 2 /\ s.ep + 1 = H
  /\ s.pm = <<s.era, s.ep>>
  /\ s.cm >= s.ep

\* In English: the tip nonce is the nonce of the snapshot's tip. Fails in the
\* gap between a rollback's first Publish and its heal unless the repair is
\* part of the first.
NonceSound(s) == s.nonce = s.tip

PubConsistent == Consistent(pub)
PubNonceSound == NonceSound(pub)

\* In English: whatever a reader loaded, now or earlier, was consistent.
ReaderConsistent == Consistent(rd)
=============================================================================
