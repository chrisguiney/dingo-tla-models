---------------------------- MODULE HdrLocks ----------------------------
(***************************************************************************)
(* Lock paths of the header, nonce, era and params owners (LedgerState     *)
(* refactor phase 5) against the locks they meet: ls (the embedded        *)
(* RWMutex), the publication fence (txValidationCommitMutex), the writer   *)
(* mutex, blockInsertMutex, intake, gather and fetch. A thread runs one    *)
(* path: a sequence of acquire (X exclusive, R shared) and release (U)     *)
(* steps copied from the code. TLC finds every deadlock; a blocked Lock    *)
(* stops new RLock calls (Go's sync.RWMutex).                              *)
(*                                                                         *)
(* Lock names: CS chainsyncMutex, GA blockPipelineGatherMutex, BF the      *)
(* block-fetch lock (a leaf, Client.mu, since 21d; the fetch mutex at the  *)
(* base), WR transactionEventMutex, IN blockInsertMutex, LS ls RWMutex,    *)
(* FE txValidationCommitMutex (the fence), DH deferredHeaderValidationMu,  *)
(* BD deferredHeaderValidationBoundMu, PH peerHeaderHistoryMu, FC          *)
(* forkHeaderNonceCacheMutex, NB nonce hex memo leaf, EB era.Book lock.    *)
(*                                                                         *)
(* Mode "current" is Dingo at fb10c7e19 (ledger/):                         *)
(*  pin: chainsync.go 5745 PinHeaderCryptoVerificationGeneration ->        *)
(*   tip/generations.go Pin -> tip/fence.go Hold (FE read). Since 21d      *)
(*   (eb5228322) the header handler takes its block-fetch steps with no    *)
(*   verdict pinned (chainsync.go 4408-4418 release before the buffer,     *)
(*   4700-4710 the queue-full start): under the pin it takes only chain    *)
(*   locks (not modelled: leaves).                                         *)
(*  apply: verify_header.go 3549 epochNonceHex takes ls.RLock, and on a    *)
(*   miss ls.Lock (cache fill), under the writer mutex via                 *)
(*   verifyDeferredBlockHeaderState (state.go 10402; chainsync.go 1142,    *)
(*   1167 passes allowEpochCacheAdvance = true, so the eager advance,      *)
(*   verify_header.go 3870, publishes under the writer); chainsync.go 664  *)
(*   takeDeferredHeaderValidation takes DH inside the txn.                 *)
(*  publish: state.go 2538-2640 publishSnapshotsLocked: LS held, then      *)
(*   fence.Publish (FE write).                                             *)
(*  peer rollback: state.go 5380-5560 rollbackChainAndStateDeferred: CS,   *)
(*   RB (rollbackMutex, not modelled), ls.RLock momentary, GA, drain, then *)
(*   IN with WR inside one closure (5501, 5517); after both are released   *)
(*   rollbackWithBlocks (Begin: FE write momentary; LS then FE publish;    *)
(*   heal: a second LS then FE; finish: FE write momentary).               *)
(*  recovery: replay_recovery.go 1118-1148 and 1290: IN then WR, no CS,    *)
(*   no BF; inside, validateAndEmitRollbackUndo reads ls (RLock) and       *)
(*   rollbackWithBlocks as above.                                          *)
(*  insert: fetch_deps.go 289, 303, 313 chainInserter Insert, Discard,     *)
(*   Current: IN alone, with the fetch lock and every pin released.        *)
(*  admission: verify_header.go 857 epochNonceHex under CS; peer history   *)
(*   PH then FC (internal/header/ancestry.go; the nesting F-N4).           *)
(*  verify (block face): blockfetch_verify.go 97-148 blockVerifier.Verify  *)
(*   runs with no block-fetch lock held and no pin; its marker steps       *)
(*   (Mark, Persist, Bound: 131-138) take DH and BD only. Settled (the     *)
(*   stale-copy clear, 161-171) runs inside a pump step, so DH is taken    *)
(*   under BF.                                                             *)
(*  marker: chainsync.go 518-570 bound BD then DH, DH released around the  *)
(*   database writes; verify_header.go 3768 prune reads                    *)
(*   calculateStabilityWindow (ls.RLock, state.go 6330) before DH.         *)
(*  gather: state.go 6836 calculateStabilityWindow under GA.               *)
(* Mode "base" is the same owners at 9c3aae104 (the pin held the fetch     *)
(* lock across the mismatch path, the peer rollback held it with the       *)
(* writer mutex across ls and the fence, the marker was written under it): *)
(* the verdicts of the first version of this spec stay reproducible.       *)
(* Target: epochNonceHex lives in nonce.Hex under its own leaf lock NB;   *)
(* the stability window reads the published era; FC is taken after PH is   *)
(* released; era.Book commits through tip.Store (LS then FE), holding no   *)
(* lock of its own across the commit.                                      *)
(*                                                                         *)
(* Mut: EraBookFirst (era.Book takes EB, then LS; the apply site takes LS  *)
(* then EB), NbUnderLs (the hex cache fill reads the era under NB while a  *)
(* publisher holds LS and takes NB), VerifyUnderPin (a hex cache fill runs *)
(* while the verification generation pin is held), MithrilBf (the fetch    *)
(* handler reads ls under BF: the cycle of the network model), PinTakesBf  *)
(* (the pin holder takes the fetch lock: 9c3aae104's shape, removed by     *)
(* 21d), PinTakesIn (the pin holder takes blockInsertMutex: the rule the   *)
(* rollback model's PinSafe states), ApplyTakesIn (the writer mutex holder *)
(* takes blockInsertMutex: the inversion of the recovery's order), Reach   *)
(* (the P5 design's nonce.Epochs.Reach on the block face: under the        *)
(* writer, take the DH leaf for the marker, release it, then publish the   *)
(* epoch extension through ls and the fence; DESIGN-header.md 4.5, 7.4),   *)
(* ReachUnderPin (a thread holding the generation pin calls Reach: what    *)
(* section 7.4's pin rule forbids).                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS Mode, Mut, Threads, Runs

ASSUME Mode \in {"base", "current", "target"}

NONE == "none"
Locks == {"CS","GA","BF","WR","IN","LS","FE","DH","BD","PH","FC","NB","EB"}
Has(m) == m \in Mut
X(l) == <<"X", l>>
R(l) == <<"R", l>>
U(l) == <<"U", l>>

CurApply == <<X("WR"), R("LS"), U("LS"), X("LS"), U("LS"), X("DH"), U("DH"), U("WR")>>
TgtApply == <<X("WR"), X("NB"), U("NB"), X("DH"), U("DH"), U("WR")>>
Publish == <<X("LS"), X("FE"), U("FE"), U("LS")>>

\* The base (9c3aae104) shapes, kept so the first version's verdicts reproduce.
BaseRollback == <<X("CS"), X("GA"), X("BF"), X("WR"), X("LS"), X("FE"), U("FE"),
                  U("LS"), U("WR"), U("BF"), U("GA"), U("CS")>>
BasePin == <<X("CS"), R("FE"), X("BF"), U("BF"), U("FE"), U("CS")>>

\* In English: the header handler's pin under the intake lock; since 21d it
\* takes no block-fetch step while the fence is held.
\* Literally: the sequence X CS, R FE, U FE, U CS.
CurPin == <<X("CS"), R("FE"), U("FE"), U("CS")>>

\* In English: the peer rollback: the insert and writer mutexes together in
\* one closure, released before the ledger rollback takes the fence and ls.
\* Literally: X CS, R LS, U LS, X GA, X IN, X WR, U WR, U IN, then Begin
\* (X FE, U FE), the publish (X LS, X FE, U FE, U LS), the heal's publish
\* (the same four), finish (X FE, U FE), U GA, U CS.
CurRollback == <<X("CS"), R("LS"), U("LS"), X("GA"), X("IN"), X("WR"), U("WR"),
                 U("IN"), X("FE"), U("FE"), X("LS"), X("FE"), U("FE"), U("LS"),
                 X("LS"), X("FE"), U("FE"), U("LS"), X("FE"), U("FE"), U("GA"),
                 U("CS")>>

\* In English: the replay recovery's rewind: insert mutex, then writer
\* mutex, held across the ledger rollback's fence and ls steps.
\* Literally: X IN, X WR, R LS, U LS, Begin, publish, finish, U WR, U IN.
CurRecover == <<X("IN"), X("WR"), R("LS"), U("LS"), X("FE"), U("FE"), X("LS"),
                X("FE"), U("FE"), U("LS"), X("FE"), U("FE"), U("WR"), U("IN")>>

\* In English: a chain insert, discard or generation reading.
\* Literally: X IN, U IN.
CurInsert == <<X("IN"), U("IN")>>

CurAdmit == <<X("CS"), R("LS"), U("LS"), X("LS"), U("LS"), X("PH"), X("FC"),
              U("FC"), U("PH"), U("CS")>>
TgtAdmit == <<X("CS"), X("NB"), U("NB"), X("PH"), U("PH"), X("FC"), U("FC"), U("CS")>>

\* In English: the settled-copy clear under the pump step's leaf lock.
\* Literally: X BF, X DH, U DH, U BF.
Settled == <<X("BF"), X("DH"), U("DH"), U("BF")>>

\* In English: Verify's marker write (Mark, Persist): no block-fetch lock.
\* Literally: X DH, U DH.
MarkFree == <<X("DH"), U("DH")>>

\* In English: the block face's Verify (blockfetch_verify.go 97-148, with no
\* lock held): the hex memo (ls read, then fill) and, at its end, Confirm's
\* momentary read of the fence (tip/generations.go 113-131).
\* Literally: R LS, U LS, X LS, U LS, R FE, U FE; the target's memo is the NB leaf.
CurVerify == <<R("LS"), U("LS"), X("LS"), U("LS"), R("FE"), U("FE")>>
TgtVerify == <<X("NB"), U("NB"), R("FE"), U("FE")>>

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
  {Publish, Bound}
  \cup (CASE Mode = "base" ->
            {BaseRollback, BasePin, Settled, CurApply, CurAdmit, CurPrune, CurGather}
        [] Mode = "current" ->
            {CurRollback, CurRecover, CurInsert, CurPin, Settled, MarkFree,
             CurVerify, CurApply, CurAdmit, CurPrune, CurGather}
        [] OTHER ->
            {CurRollback, CurRecover, CurInsert, CurPin, Settled, MarkFree,
             TgtVerify, TgtApply, TgtAdmit, TgtPrune, TgtGather})
  \cup (IF Has("EraBookFirst") /\ Mode = "target"
        THEN {<<X("EB"), X("LS"), X("FE"), U("FE"), U("LS"), U("EB")>>,
              <<X("LS"), X("EB"), U("EB"), U("LS")>>} ELSE {})
  \cup (IF Has("NbUnderLs") /\ Mode = "target"
        THEN {<<X("NB"), R("LS"), U("LS"), U("NB")>>,
              <<X("LS"), X("NB"), U("NB"), U("LS")>>} ELSE {})
  \cup (IF Has("VerifyUnderPin")
        THEN {IF Mode # "target"
                THEN <<R("FE"), R("LS"), U("LS"), X("LS"), U("LS"), U("FE")>>
                ELSE <<R("FE"), X("NB"), U("NB"), U("FE")>>} ELSE {})
  \cup (IF Has("MithrilBf") THEN {<<X("BF"), R("LS"), U("LS"), U("BF")>>} ELSE {})
  \cup (IF Has("PinTakesBf") /\ Mode # "base" THEN {BasePin} ELSE {})
  \cup (IF Has("PinTakesIn") THEN {<<R("FE"), X("IN"), U("IN"), U("FE")>>} ELSE {})
  \cup (IF Has("ApplyTakesIn") THEN {<<X("WR"), X("IN"), U("IN"), U("WR")>>} ELSE {})
  \cup (IF Has("Reach") THEN {Reach} ELSE {})
  \cup (IF Has("ReachUnderPin") THEN {ReachUnderPin} ELSE {})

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
