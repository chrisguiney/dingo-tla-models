---------------------------- MODULE HdrMarkers ----------------------------
(***************************************************************************)
(* Deferred header markers of Dingo's LedgerState: the in-memory set       *)
(* (deferredHeaderValidation under deferredHeaderValidationMu), the        *)
(* durable marker rows, the durable floor, admission, bounding, apply and  *)
(* the AfterCommit delete. The refactor moves them into header.Verifier;   *)
(* no action changes, so one spec states what the code does and what must  *)
(* still hold after the move.                                              *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*  [M1] chainsync.go 7097-7130 admission: mark in memory, persist the     *)
(*       row, bound; undo both on a stale batch.                           *)
(*  [M2] chainsync.go 584-638 boundDeferredHeaderValidation under          *)
(*       deferredHeaderValidationBoundMu: over the limit, evict the        *)
(*       lowest slots down to 3/4 of it, persist the floor FIRST, then     *)
(*       drop the in-memory entries and raise the in-memory floor under DH,*)
(*       then delete the rows (deletePersistedDeferredMarkers 827).        *)
(*  [M3] chainsync.go 888-956 deleteDeferredMarkerUnlessReadmitted: delete *)
(*       the row, re-test membership, re-persist when the point came back; *)
(*       the membership test before the delete is not atomic with it.      *)
(*  [M4] chainsync.go 1098-1145 deferredHeaderValidationRequired: take the *)
(*       in-memory entry (consume), required if taken, below the floor, or *)
(*       a durable row exists. state.go 10530 calls it inside the apply    *)
(*       transaction.                                                      *)
(*  [M5] chainsync.go 1061-1096 clearPersistentDeferredHeaderValidation:   *)
(*       with a transaction the row is deleted in AfterCommit, so a crash  *)
(*       before commit leaves the marker.                                  *)
(*  [M6] chainsync.go 977-1041 repopulate at Start: memory and floor are   *)
(*       rebuilt from the rows.                                            *)
(* A block joins the chain (and so can be applied) once its row is persisted. A block's slot is its number; a block below the floor is verified at    *)
(* apply whether or not it has a marker. Apply may abort and retry; a      *)
(* crash loses memory and every uncommitted apply.                         *)
(*                                                                         *)
(* Mut: DeleteBeforeCommit (the row is deleted before the commit),         *)
(* DelBeforeFloor (rows are deleted before the floor is persisted),        *)
(* NoRestore (no re-persist after a re-deferral).                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS NB, Limit, MaxAdm, MaxCrash, MaxRb, Mut

Has(m) == m \in Mut
Blocks == 1..NB

VARIABLES mem, dur, floor, durFloor, applied, verified, deferred, adm,
          apc, an, req, apt,
          ipc, ib,
          bpc, bwant, bE, bF, bk, bstage,
          crashes, rbs, lost

vars == <<mem, dur, floor, durFloor, applied, verified, deferred, adm, apc, an,
          req, apt, ipc, ib, bpc, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

Max2(a, b) == IF a > b THEN a ELSE b

\* lowest k elements of a set of numbers
Lowest(S, k) == CHOOSE E \in SUBSET S :
    Cardinality(E) = k /\ \A x \in E, y \in S \ E : x < y

\* ---- admission: mark, persist, then ask for a bound ----
IAdmit ==
  /\ ipc = "Idle"
  /\ \E b \in Blocks :
       /\ b \notin applied /\ b \notin mem /\ adm[b] < MaxAdm
       /\ mem' = mem \cup {b}
       /\ adm' = [adm EXCEPT ![b] = @ + 1]
       /\ ib' = b /\ ipc' = "Persist"
  /\ UNCHANGED <<dur, floor, durFloor, applied, verified, deferred, apc, an, req, apt,
                 bpc, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

IPersist ==
  /\ ipc = "Persist"
  /\ dur' = dur \cup {ib} /\ ipc' = "Idle" /\ bwant' = TRUE
  /\ deferred' = deferred \cup {ib}
  /\ UNCHANGED <<mem, floor, durFloor, applied, verified, adm, apc, an,
                 req, apt, ib, bpc, bE, bF, bk, bstage, crashes, rbs, lost>>

\* ---- bounder (serialized by deferredHeaderValidationBoundMu) ----
BSnap ==
  /\ bpc = "Idle" /\ bwant
  /\ bwant' = FALSE
  /\ IF Cardinality(mem) <= Limit
       THEN /\ UNCHANGED <<bpc, bE, bF>>
       ELSE LET k == Cardinality(mem) - (Limit * 3) \div 4
                E == Lowest(mem, k)
            IN /\ bE' = E
               /\ bF' = Max2(floor, (CHOOSE m \in E : \A x \in E : x <= m) + 1)
               /\ bpc' = IF Has("DelBeforeFloor") THEN "Mem" ELSE "Fl"
  /\ UNCHANGED <<mem, dur, floor, durFloor, applied, verified, deferred, adm,
                 apc, an, req, apt, ipc, ib, bk, bstage, crashes, rbs, lost>>

BFloor ==
  /\ bpc = "Fl"
  /\ durFloor' = Max2(durFloor, bF)
  /\ bpc' = IF Has("DelBeforeFloor") THEN "Idle" ELSE "Mem"
  /\ UNCHANGED <<mem, dur, floor, applied, verified, deferred, adm, apc, an,
                 req, apt, ipc, ib, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

BMem ==
  /\ bpc = "Mem"
  /\ floor' = Max2(floor, bF) /\ mem' = mem \ bE
  /\ bpc' = "Del" /\ bk' = 0 /\ bstage' = "T"
  /\ UNCHANGED <<dur, durFloor, applied, verified, deferred, adm, apc, an, req,
                 apt, ipc, ib, bwant, bE, bF, crashes, rbs, lost>>

\* per key: test membership, delete the row, re-test and restore
BDelPick ==
  /\ bpc = "Del" /\ bstage = "T" /\ bk = 0
  /\ IF bE = {} THEN /\ bpc' = IF Has("DelBeforeFloor") THEN "Fl" ELSE "Idle"
                     /\ UNCHANGED <<bk, bstage, bE>>
     ELSE \E k \in bE : /\ bk' = k /\ bE' = bE \ {k} /\ bstage' = "D"
                        /\ UNCHANGED bpc
  /\ UNCHANGED <<mem, dur, floor, durFloor, applied, verified, deferred, adm,
                 apc, an, req, apt, ipc, ib, bwant, bF, crashes, rbs, lost>>

BTest ==
  /\ bpc = "Del" /\ bstage = "D" /\ bk # 0
  /\ IF bk \in mem THEN /\ bk' = 0 /\ bstage' = "T"   \* live: skip the delete
                   ELSE /\ bstage' = "X" /\ UNCHANGED bk
  /\ UNCHANGED <<mem, dur, floor, durFloor, applied, verified, deferred, adm,
                 apc, an, req, apt, ipc, ib, bpc, bwant, bE, bF, crashes, rbs, lost>>

BDelete ==
  /\ bpc = "Del" /\ bstage = "X"
  /\ dur' = dur \ {bk} /\ bstage' = "R"
  /\ UNCHANGED <<mem, floor, durFloor, applied, verified, deferred, adm, apc, an,
                 req, apt, ipc, ib, bpc, bwant, bE, bF, bk, crashes, rbs, lost>>

BRestore ==
  /\ bpc = "Del" /\ bstage = "R"
  /\ IF bk \in mem /\ ~Has("NoRestore") THEN dur' = dur \cup {bk} ELSE dur' = dur
  /\ bk' = 0 /\ bstage' = "T"
  /\ UNCHANGED <<mem, floor, durFloor, applied, verified, deferred, adm, apc, an,
                 req, apt, ipc, ib, bpc, bwant, bE, bF, crashes, rbs, lost>>

\* ---- apply of block an inside a transaction ----
\* A1 take and decide, A2 verify, A3 commit or abort, A4 AfterCommit delete
AStart ==
  /\ apc = "Idle"
  /\ \E n \in deferred :
       /\ n \notin applied /\ (n = 1 \/ (n - 1) \in applied)
       /\ an' = n
       /\ req' = (n \in mem \/ n < floor \/ n \in dur)
       /\ mem' = mem \ {n}
       /\ apc' = "Verify"
  /\ UNCHANGED <<dur, floor, durFloor, applied, verified, deferred, adm, apt, ipc,
                 ib, bpc, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

AVerify ==
  /\ apc = "Verify"
  /\ apt' = IF req THEN 1 ELSE 0
  /\ dur' = IF Has("DeleteBeforeCommit") /\ req THEN dur \ {an} ELSE dur
  /\ apc' = "Commit"
  /\ UNCHANGED <<mem, floor, durFloor, applied, verified, deferred, adm, an, req, ipc,
                 ib, bpc, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

ACommit ==
  /\ apc = "Commit"
  /\ \/ /\ applied' = applied \cup {an} /\ apc' = "After"
        /\ verified' = IF apt = 1 THEN verified \cup {an} ELSE verified
     \/ /\ applied' = applied /\ apc' = "Idle" /\ verified' = verified  \* the transaction fails
  /\ UNCHANGED <<mem, dur, floor, durFloor, deferred, adm, an, req, apt,
                 ipc, ib, bpc, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

AAfter ==
  /\ apc = "After"
  /\ dur' = IF req THEN dur \ {an} ELSE dur
  /\ apc' = "Idle"
  /\ UNCHANGED <<mem, floor, durFloor, applied, verified, deferred, adm, an, req,
                 apt, ipc, ib, bpc, bwant, bE, bF, bk, bstage, crashes, rbs, lost>>

\* a rollback removes the last applied block; it may be admitted again
Rollback ==
  /\ rbs < MaxRb /\ applied # {} /\ apc = "Idle"
  /\ LET top == CHOOSE m \in applied : \A x \in applied : x <= m IN
       applied' = applied \ {top}
  /\ rbs' = rbs + 1
  /\ UNCHANGED <<mem, dur, floor, durFloor, verified, deferred, adm, apc, an, req,
                 apt, ipc, ib, bpc, bwant, bE, bF, bk, bstage, crashes, lost>>

\* a crash: memory is rebuilt from the rows (Start), uncommitted work is lost
Crash ==
  /\ crashes < MaxCrash
  /\ crashes' = crashes + 1
  /\ lost' = lost \cup {b \in deferred \ applied :
                          b \in mem /\ b \notin dur /\ ~(ipc = "Persist" /\ ib = b)}
  /\ mem' = dur /\ floor' = durFloor
  /\ apc' = "Idle" /\ ipc' = "Idle" /\ bpc' = "Idle" /\ bwant' = (Cardinality(dur) > Limit)
  /\ bE' = {} /\ bk' = 0 /\ bstage' = "T"
  /\ UNCHANGED <<dur, durFloor, applied, verified, deferred, adm, an, req, apt, ib, bF, rbs>>

Init ==
  /\ mem = {} /\ dur = {} /\ floor = 0 /\ durFloor = 0
  /\ applied = {} /\ verified = {} /\ deferred = {} /\ adm = [b \in Blocks |-> 0]
  /\ apc = "Idle" /\ an = 0 /\ req = FALSE /\ apt = 0
  /\ ipc = "Idle" /\ ib = 0
  /\ bpc = "Idle" /\ bwant = FALSE /\ bE = {} /\ bF = 0 /\ bk = 0 /\ bstage = "T"
  /\ crashes = 0 /\ rbs = 0 /\ lost = {}

Next ==
  \/ IAdmit \/ IPersist \/ BSnap \/ BFloor \/ BMem \/ BDelPick \/ BTest
  \/ BDelete \/ BRestore \/ AStart \/ AVerify \/ ACommit \/ AAfter
  \/ Rollback \/ Crash
  \/ (applied = Blocks /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* In English: a block that was admitted with its header check deferred is
\* never committed without that check, across eviction, retry and crash.
\* Literally: every committed block that was ever deferred has been verified.
NoUnverifiedApply == \A b \in applied \cap deferred : b \in verified

\* In English: a crash never loses the retention pin of a deferred block that
\* is still unapplied (its in-memory marker had a durable row).
NoLostPin == lost = {}

TypeOK == /\ mem \subseteq Blocks /\ dur \subseteq Blocks /\ applied \subseteq Blocks
          /\ floor \in 0..(NB + 1) /\ durFloor \in 0..(NB + 1)
=============================================================================
