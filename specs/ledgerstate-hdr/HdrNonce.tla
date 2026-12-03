---------------------------- MODULE HdrNonce ----------------------------
(***************************************************************************)
(* The nonce and epoch-cache state of Dingo's LedgerState: the tip block   *)
(* nonce and the epoch cache, with every goroutine that writes them and    *)
(* the readers that must see a value consistent with the published tip.    *)
(* One spec checks the code at 9c3aae104 (Mode = "current") and the plan's *)
(* nonce.Book (Mode = "target": the Book owns the writes, tip.Store        *)
(* publishes; readers take the paired snapshot).                           *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*  [N1] state.go 10069-10077 chunk publish: under ls.Lock set currentTip  *)
(*       and currentTipBlockNonce; epoch rollover (8904) replaces the      *)
(*       epoch cache and current epoch; both then publishSnapshotsLocked.  *)
(*  [N2] state.go 2737-2776 publishSnapshotsLocked stores the consensus    *)
(*       snapshot (epoch cache, era, transition) and THEN the tip snapshot *)
(*       (tip, tip nonce), under the fence's write lock; loadStateSnapshots*)
(*       (2890) retries until both carry one generation, but                *)
(*       loadConsensusSnapshot and loadTipSnapshot alone can be read apart *)
(*       (verify_header.go 4094-4103, advanceEpochCacheToSlot 3896).       *)
(*  [N3] state.go 5150-5250 rollback: epochs reloaded from the rows        *)
(*       (cache replaced, an eagerly advanced entry dropped), the tip nonce*)
(*       from the truncation (empty when its row was pruned), publish, then*)
(*       5274 healTruncateGapBlockNonces under a second ls.Lock publishes  *)
(*       the repaired nonce, and only then ConsensusStateRestoredFunc and  *)
(*       the resync events. The rollback holds the writer mutex throughout *)
(*       (5632), so apply cannot interleave.                               *)
(*  [N4] verify_header.go 3900-3975 advanceEpochCacheToSlot: read the      *)
(*       consensus snapshot, compute the next epoch's nonce from chain data*)
(*       with no lock, then under ls.Lock append the entry if the cache    *)
(*       tail is unchanged (same epoch, start, length, nonce); it does not *)
(*       compare a generation or the nonce inputs.                         *)
(*  [N5] state.go 3169, 3180: startup heals run before any subscriber and  *)
(*       are single-threaded: not modelled.                                *)
(* Re-checked at fb10c7e19 (ledger/): [N1] chunk publish state.go 9933 and  *)
(* 9971 (publishCommittedSnapshotsLocked); rollover 8756-8765; [N2]        *)
(* storeSnapshots state.go 2569-2640 (the consensus pointer, then the tip  *)
(* pointer, inside fence.Publish, tip/fence.go 99); tip.Snapshots.Paired   *)
(* (tip/generations.go) is the retrying paired load; [N3] rollback         *)
(* state.go 5113-5124 (transition reset, nonce, ready-gate reset, publish),*)
(* heal 5144 and heal_truncate_gap_nonce.go 445-448 (second publish), the  *)
(* restore callback 5152; [N4] verify_header.go 3870-3975, still reading   *)
(* the consensus snapshot at 3876 and, in computeEpochNonceForSlot, the    *)
(* tip snapshot later (4094): UnpairedConsistent still fails in the code.  *)
(* Abstracted: a nonce is the tip it belongs to (correct iff nonce = tip, *)
(* -1 when empty); an epoch is a pair of tips; the inputs of the eagerly   *)
(* computed nonce are a version that a deep (Genesis-mode) rollback bumps. *)
(*                                                                         *)
(* Mut: RolloverNoCache (a rollover forgets the cache), NoHeal /           *)
(* RestoreEarly (restore before the heal).                                 *)
(***************************************************************************)
EXTENDS Integers, FiniteSets, TLC

CONSTANTS Mode, Mut, NT, EL, MaxEp, MaxRb, Gap, UnpairedOn, Atomic, EagerGuard

Has(m) == m \in Mut
NONE == "none"
EpochOf(t) == IF t = 0 THEN 1 ELSE (t - 1) \div EL + 1

VARIABLES tip, nonce, ct, ce, ever, inVer,
          cG, cCt, cCe, cEv, tG, tTip, tNonce, gen,
          pend, lsh, wr, rb, rbs,
          ephase, erct, erver, upc, urc,
          restBad, eagerStale, torn

vars == <<tip, nonce, ct, ce, ever, inVer, cG, cCt, cCe, cEv, tG, tTip, tNonce,
          gen, pend, lsh, wr, rb, rbs, ephase, erct, erver, upc, urc, restBad,
          eagerStale, torn>>

\* writer fields changed under ls; the two stores follow
Writer(tp, nn, t2, e2, ev2) ==
  /\ lsh = NONE /\ pend = "Idle"
  /\ tip' = tp /\ nonce' = nn /\ ct' = t2 /\ ce' = e2 /\ ever' = ev2
  /\ pend' = "C" /\ lsh' = "W" /\ gen' = gen + 1

PubC ==
  /\ pend = "C"
  /\ cG' = gen /\ cCt' = ct /\ cCe' = ce /\ cEv' = ever
  /\ pend' = "T"
  /\ UNCHANGED <<tip, nonce, ct, ce, ever, inVer, tG, tTip, tNonce, gen, lsh, wr,
                 rb, rbs, ephase, erct, erver, upc, urc, restBad, eagerStale, torn>>

PubT ==
  /\ pend = "T"
  /\ tG' = gen /\ tTip' = tip /\ tNonce' = nonce
  /\ pend' = "Idle" /\ lsh' = NONE
  /\ UNCHANGED <<tip, nonce, ct, ce, ever, inVer, cG, cCt, cCe, cEv, gen, wr, rb,
                 rbs, ephase, erct, erver, upc, urc, restBad, eagerStale, torn>>

\* ---- block apply (needs the writer mutex) ----
Apply ==
  /\ ~wr /\ tip < NT /\ rb = "Idle"
  /\ LET t2 == tip + 1 e2 == EpochOf(t2) IN
     Writer(t2, t2,
            IF e2 > ce /\ ~Has("RolloverNoCache") THEN IF e2 > ct THEN e2 ELSE ct ELSE ct,
            IF e2 > ce THEN e2 ELSE ce,
            IF e2 > ce THEN 0 ELSE ever)
  /\ UNCHANGED <<inVer, cG, cCt, cCe, cEv, tG, tTip, tNonce, wr, rb, rbs, ephase,
                 erct, erver, upc, urc, restBad, eagerStale, torn>>

\* ---- rollback: truncate, reload, publish; heal; then restore ----
RbStart ==
  /\ ~wr /\ rb = "Idle" /\ rbs < MaxRb /\ tip > 0
  /\ \E d \in 1..tip, deep \in (IF Gap THEN {FALSE, TRUE} ELSE {FALSE}) :
       /\ Writer(tip - d, IF deep /\ ~Atomic THEN -1 ELSE tip - d,
                 EpochOf(tip - d), EpochOf(tip - d), 0)
       /\ inVer' = IF deep THEN inVer + 1 ELSE inVer
       /\ rb' = IF deep /\ ~Atomic THEN "Heal" ELSE "Restore"
  /\ wr' = TRUE /\ rbs' = rbs + 1
  /\ UNCHANGED <<cG, cCt, cCe, cEv, tG, tTip, tNonce, ephase, erct, erver, upc,
                 urc, restBad, eagerStale, torn>>

\* the heal runs after the first publish completed (the second ls.Lock)
RbHeal ==
  /\ rb = "Heal" /\ pend = "Idle"
  /\ IF Has("NoHeal") \/ Has("RestoreEarly")
       THEN /\ rb' = "Restore"
            /\ UNCHANGED <<tip, nonce, ct, ce, ever, pend, lsh, gen>>
       ELSE /\ Writer(tip, tip, ct, ce, ever) /\ rb' = "Restore"
  /\ UNCHANGED <<inVer, cG, cCt, cCe, cEv, tG, tTip, tNonce, wr, rbs, ephase, erct,
                 erver, upc, urc, restBad, eagerStale, torn>>

\* ConsensusStateRestoredFunc and the resync events read the published state
RbRestore ==
  /\ rb = "Restore" /\ pend = "Idle"
  /\ restBad' = (restBad \/ tNonce # tTip)
  /\ rb' = IF Has("RestoreEarly") /\ nonce # tip THEN "LateHeal" ELSE "Idle"
  /\ wr' = (rb' # "Idle")
  /\ UNCHANGED <<tip, nonce, ct, ce, ever, inVer, cG, cCt, cCe, cEv, tG, tTip,
                 tNonce, gen, pend, lsh, rbs, ephase, erct, erver, upc, urc,
                 eagerStale, torn>>

RbLateHeal ==
  /\ rb = "LateHeal" /\ pend = "Idle"
  /\ Writer(tip, tip, ct, ce, ever) /\ rb' = "Idle" /\ wr' = FALSE
  /\ UNCHANGED <<inVer, cG, cCt, cCe, cEv, tG, tTip, tNonce, rbs, ephase, erct,
                 erver, upc, urc, restBad, eagerStale, torn>>

\* ---- eager epoch-cache advance for header verification ----
ERead ==
  /\ ephase = "Idle" /\ cCt < MaxEp
  /\ ephase' = "Commit" /\ erct' = cCt /\ erver' = inVer
  /\ UNCHANGED <<tip, nonce, ct, ce, ever, inVer, cG, cCt, cCe, cEv, tG, tTip,
                 tNonce, gen, pend, lsh, wr, rb, rbs, upc, urc, restBad,
                 eagerStale, torn>>

ECommit ==
  /\ ephase = "Commit"
  /\ ephase' = "Idle"
  /\ IF ct = erct /\ ct < MaxEp /\ (~EagerGuard \/ inVer = erver)
       THEN /\ Writer(tip, nonce, ct + 1, ce, erver)
            /\ eagerStale' = (eagerStale \/ erver # inVer)
       ELSE UNCHANGED <<tip, nonce, ct, ce, ever, pend, lsh, gen, eagerStale>>
  /\ UNCHANGED <<inVer, cG, cCt, cCe, cEv, tG, tTip, tNonce, wr, rb, rbs, erct,
                 erver, upc, urc, restBad, torn>>

\* ---- a reader that loads the consensus and tip snapshots apart ----
URead1 ==
  /\ UnpairedOn /\ upc = "Idle"
  /\ upc' = "Two" /\ urc' = cCt
  /\ UNCHANGED <<tip, nonce, ct, ce, ever, inVer, cG, cCt, cCe, cEv, tG, tTip,
                 tNonce, gen, pend, lsh, wr, rb, rbs, ephase, erct, erver,
                 restBad, eagerStale, torn>>

URead2 ==
  /\ upc = "Two"
  /\ torn' = (torn \/ urc < EpochOf(tTip))
  /\ upc' = "Idle"
  /\ UNCHANGED <<tip, nonce, ct, ce, ever, inVer, cG, cCt, cCe, cEv, tG, tTip,
                 tNonce, gen, pend, lsh, wr, rb, rbs, ephase, erct, erver, urc,
                 restBad, eagerStale>>

Quiet == pend = "Idle" /\ rb = "Idle" /\ ephase = "Idle" /\ upc = "Idle"
Terminated == Quiet /\ tip = NT /\ rbs = MaxRb /\ UNCHANGED vars

Init ==
  /\ tip = 0 /\ nonce = 0 /\ ct = 1 /\ ce = 1 /\ ever = 0 /\ inVer = 0
  /\ cG = 0 /\ cCt = 1 /\ cCe = 1 /\ cEv = 0 /\ tG = 0 /\ tTip = 0 /\ tNonce = 0
  /\ gen = 0 /\ pend = "Idle" /\ lsh = NONE /\ wr = FALSE /\ rb = "Idle" /\ rbs = 0
  /\ ephase = "Idle" /\ erct = 0 /\ erver = 0 /\ upc = "Idle" /\ urc = 0
  /\ restBad = FALSE /\ eagerStale = FALSE /\ torn = FALSE

Next ==
  \/ Apply \/ RbStart \/ RbHeal \/ RbRestore \/ RbLateHeal \/ PubC \/ PubT
  \/ ERead \/ ECommit \/ URead1 \/ URead2 \/ Terminated

Spec == Init /\ [][Next]_vars

TypeOK == /\ tip \in 0..NT /\ ct \in 1..MaxEp /\ ce \in 1..MaxEp

\* In English: a reader that loads both snapshots as a pair sees the cache
\* cover the tip's epoch and the current epoch match it.
PairedConsistent ==
  cG = tG => /\ cCt >= EpochOf(tTip) /\ cCe = EpochOf(tTip)

\* In English: the restore event and the resync that follows are emitted only
\* after the published nonce is the tip's.
NonceRepairedBeforeRestore == ~restBad

\* In English: no reader ever sees the new tip published with an empty or
\* wrong nonce.
PublishedNonceMatchesTip == cG = tG => tNonce = tTip

\* In English: a reader that loads the two snapshots apart never sees a cache
\* older than the tip's epoch.
UnpairedConsistent == ~torn

\* In English: an eagerly appended entry was computed from the inputs that are
\* current when it is published.
EagerFresh == ~eagerStale
=============================================================================
