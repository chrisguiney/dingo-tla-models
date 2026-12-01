---------------------------- MODULE HdrLocks ----------------------------
(***************************************************************************)
(* Lock paths of the header, nonce, era and params owners (LedgerState     *)
(* refactor phase 5) against the locks they meet: ls (the embedded        *)
(* RWMutex), the publication fence (txValidationCommitMutex), the writer   *)
(* mutex, intake, gather and fetch. A thread runs one path: a sequence of  *)
(* acquire (X exclusive, R shared) and release (U) steps copied from the   *)
(* code at 9c3aae104. TLC finds every deadlock; a blocked Lock stops new   *)
(* RLock calls (Go's sync.RWMutex).                                        *)
(*                                                                         *)
(* Lock names: CS chainsyncMutex, GA blockPipelineGatherMutex, BF          *)
(* chainsyncBlockfetchMutex, WR transactionEventMutex, LS ls RWMutex, FE   *)
(* txValidationCommitMutex, DH deferredHeaderValidationMu, BD              *)
(* deferredHeaderValidationBoundMu, PH peerHeaderHistoryMu, FC             *)
(* forkHeaderNonceCacheMutex, NB nonce.Book leaf lock, EB era.Book lock.   *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*  apply: verify_header.go 3552 epochNonceHex takes ls.RLock, and on a    *)
(*   miss ls.Lock (cache fill), under the writer mutex via                 *)
(*   verifyDeferredBlockHeaderState (state.go 10530); chainsync.go 1098    *)
(*   takeDeferredHeaderValidation takes DH inside the txn.                 *)
(*  publish: state.go 2737 LS then FE.                                     *)
(*  peer rollback: state.go 5585-5650 CS, GA, BF, WR; publish LS, FE.      *)
(*  header pin: chainsync.go 6448 FE read, then BF (5302).                 *)
(*  admission: verify_header.go 857 epochNonceHex under CS; chainsync.go   *)
(*   2470 PH then FC (fork_header_nonce.go 856).                           *)
(*  marker: chainsync.go 7101 mark under BF; 584 bound BD then DH, DH      *)
(*   released around the database writes; verify_header.go 3764 prune      *)
(*   reads calculateStabilityWindow (ls.RLock, state.go 6455) before DH.   *)
(*  gather: state.go 6999 calculateStabilityWindow under GA.               *)
(* Target: epochNonceHex lives in nonce.Book under its own leaf lock NB;   *)
(* the stability window reads the published era; FC is taken after PH is   *)
(* released; era.Book commits through tip.Store (LS then FE), holding no   *)
(* lock of its own across the commit.                                      *)
(*                                                                         *)
(* Mut: EraBookFirst (era.Book takes EB, then LS; the apply site takes LS  *)
(* then EB), NbUnderLs (the hex cache fill reads the era under NB while a  *)
(* publisher holds LS and takes NB), VerifyUnderPin (a hex cache fill runs *)
(* while the verification generation pin is held), MithrilBf (the fetch    *)
(* handler reads ls under BF: the cycle of the network model), Reach (the  *)
(* P5 design's nonce.Epochs.Reach on the block face: under the writer,    *)
(* take the DH leaf for the marker, release it, then publish the epoch    *)
(* extension through ls and the fence; DESIGN-header.md 4.5, 7.4),         *)
(* ReachUnderPin (a thread holding the generation pin calls Reach: what    *)
(* section 7.4's pin rule forbids).                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS Mode, Mut, Threads, Runs

NONE == "none"
Locks == {"CS","GA","BF","WR","LS","FE","DH","BD","PH","FC","NB","EB"}
Has(m) == m \in Mut
X(l) == <<"X", l>>
R(l) == <<"R", l>>
U(l) == <<"U", l>>

CurApply == <<X("WR"), R("LS"), U("LS"), X("LS"), U("LS"), X("DH"), U("DH"), U("WR")>>
TgtApply == <<X("WR"), X("NB"), U("NB"), X("DH"), U("DH"), U("WR")>>
Publish == <<X("LS"), X("FE"), U("FE"), U("LS")>>
Rollback == <<X("CS"), X("GA"), X("BF"), X("WR"), X("LS"), X("FE"), U("FE"),
              U("LS"), U("WR"), U("BF"), U("GA"), U("CS")>>
Pin == <<X("CS"), R("FE"), X("BF"), U("BF"), U("FE"), U("CS")>>
CurAdmit == <<X("CS"), R("LS"), U("LS"), X("LS"), U("LS"), X("PH"), X("FC"),
              U("FC"), U("PH"), U("CS")>>
TgtAdmit == <<X("CS"), X("NB"), U("NB"), X("PH"), U("PH"), X("FC"), U("FC"), U("CS")>>
Mark == <<X("BF"), X("DH"), U("DH"), U("BF")>>
Bound == <<X("BD"), X("DH"), U("DH"), X("DH"), U("DH"), U("BD")>>
CurPrune == <<R("LS"), U("LS"), X("DH"), U("DH"), X("DH"), U("DH")>>
TgtPrune == <<X("DH"), U("DH"), X("DH"), U("DH")>>
CurGather == <<X("GA"), R("LS"), U("LS"), U("GA")>>
TgtGather == <<X("GA"), U("GA")>>

\* In English: block apply resolves a deferred header and extends the epoch
\* list: writer, marker leaf, then the publisher's write and the fence.
\* Literally: the sequence X WR, X DH, U DH, X LS, X FE, U FE, U LS, U WR.
Reach == <<X("WR"), X("DH"), U("DH"), X("LS"), X("FE"), U("FE"), U("LS"), U("WR")>>

\* In English: an admission that holds the generation pin (a read hold on
\* the fence) and reaches the publisher. The fence is a sync.RWMutex: the pin
\* blocks the fence write below it, and a publisher already holding LS and
\* waiting for the fence blocks the LS write.
\* Literally: the sequence X CS, R FE, X LS, X FE, U FE, U LS, U FE, U CS.
ReachUnderPin == <<X("CS"), R("FE"), X("LS"), X("FE"), U("FE"), U("LS"), U("FE"),
                   U("CS")>>

Paths ==
  {Publish, Rollback, Pin, Mark, Bound}
  \cup (IF Mode = "current" THEN {CurApply, CurAdmit, CurPrune, CurGather}
        ELSE {TgtApply, TgtAdmit, TgtPrune, TgtGather})
  \cup (IF Has("EraBookFirst") /\ Mode = "target"
        THEN {<<X("EB"), X("LS"), X("FE"), U("FE"), U("LS"), U("EB")>>,
              <<X("LS"), X("EB"), U("EB"), U("LS")>>} ELSE {})
  \cup (IF Has("NbUnderLs") /\ Mode = "target"
        THEN {<<X("NB"), R("LS"), U("LS"), U("NB")>>,
              <<X("LS"), X("NB"), U("NB"), U("LS")>>} ELSE {})
  \cup (IF Has("VerifyUnderPin")
        THEN {IF Mode = "current"
                THEN <<R("FE"), R("LS"), U("LS"), X("LS"), U("LS"), U("FE")>>
                ELSE <<R("FE"), X("NB"), U("NB"), U("FE")>>} ELSE {})
  \cup (IF Has("MithrilBf") THEN {<<X("BF"), R("LS"), U("LS"), U("BF")>>} ELSE {})
  \cup (IF Has("Reach") /\ Mode = "target" THEN {Reach} ELSE {})
  \cup (IF Has("ReachUnderPin") /\ Mode = "target" THEN {ReachUnderPin} ELSE {})

VARIABLES pth, pos, runs, w, r

vars == <<pth, pos, runs, w, r>>

Next1(t) == IF pos[t] >= 1 /\ pos[t] <= Len(pth[t]) THEN pth[t][pos[t]] ELSE <<>>

\* a writer whose next step is X on l and that cannot take it yet
Blocked(l) == {t \in Threads : Next1(t) = X(l) /\ ~(w[l] = NONE /\ r[l] = {})}

Pick(t) ==
  /\ pth[t] = <<>> /\ runs[t] > 0
  /\ \E p \in Paths : pth' = [pth EXCEPT ![t] = p]
  /\ pos' = [pos EXCEPT ![t] = 1]
  /\ runs' = [runs EXCEPT ![t] = @ - 1]
  /\ UNCHANGED <<w, r>>

Step(t) ==
  /\ pth[t] # <<>> /\ pos[t] >= 1 /\ pos[t] <= Len(pth[t])
  /\ LET op == Next1(t) l == op[2] IN
     /\ CASE op[1] = "X" ->
          /\ w[l] = NONE /\ r[l] = {}
          /\ w' = [w EXCEPT ![l] = t] /\ r' = r
        [] op[1] = "R" ->
          /\ w[l] = NONE /\ Blocked(l) = {}
          /\ r' = [r EXCEPT ![l] = @ \cup {t}] /\ w' = w
        [] OTHER ->
          /\ w' = [w EXCEPT ![l] = IF @ = t THEN NONE ELSE @]
          /\ r' = [r EXCEPT ![l] = @ \ {t}]
  /\ pos' = [pos EXCEPT ![t] = @ + 1]
  /\ UNCHANGED <<pth, runs>>

Finish(t) ==
  /\ pth[t] # <<>> /\ pos[t] > Len(pth[t])
  /\ pth' = [pth EXCEPT ![t] = <<>>]
  /\ UNCHANGED <<pos, runs, w, r>>

Terminated ==
  /\ \A t \in Threads : pth[t] = <<>> /\ runs[t] = 0
  /\ UNCHANGED vars

Init ==
  /\ pth = [t \in Threads |-> <<>>] /\ pos = [t \in Threads |-> 0]
  /\ runs = [t \in Threads |-> Runs]
  /\ w = [l \in Locks |-> NONE] /\ r = [l \in Locks |-> {}]

Next == (\E t \in Threads : Pick(t) \/ Step(t) \/ Finish(t)) \/ Terminated

Spec == Init /\ [][Next]_vars

Perms == Permutations(Threads)

\* In English: a lock held exclusively has no other holder.
ExclusiveHeld == \A l \in Locks : w[l] # NONE => r[l] = {}
=============================================================================
