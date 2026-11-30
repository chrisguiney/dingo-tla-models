---------------------------- MODULE RollbackLocks ----------------------------
(***************************************************************************)
(* The locks of Dingo's rollback and recovery paths, checked for deadlock  *)
(* against the header admission's generation pin. One spec checks the     *)
(* code at 9c3aae104 (Mode = "current") and the rollback.Runner /         *)
(* recovery target (Mode = "target").                                     *)
(*                                                                         *)
(* Each goroutine runs a fixed program of lock steps read from the code;  *)
(* TLC's deadlock check finds a state where every unfinished goroutine    *)
(* waits for a lock another one holds.                                    *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*   [L1] chainsync.go 5069 pinChainsyncHeaderVerdict -> 6456             *)
(*        PinHeaderCryptoVerificationGeneration: txValidationCommitMutex  *)
(*        R-lock, kept only when txValidationTransitions = 0; held across *)
(*        the mismatch path's chainsyncBlockfetchMutex (5302), under      *)
(*        chainsyncMutex (handleEventChainsync 378). A failed pin waits   *)
(*        for the settled channel, bounded (header_admission_settle.go).  *)
(*   [L2] replay_recovery.go 1118-1120 (windowed rewind) and 1278-1280    *)
(*        (at-tip rewind): chainsyncBlockfetchMutex then                  *)
(*        transactionEventMutex, no chainsyncMutex; inside both,          *)
(*        validateAndEmitRollbackUndoEmitted (block_event.go 569) takes   *)
(*        ls.RLock (currentTip, mithrilLedgerSlot) and, when a rollback   *)
(*        intent is pending, recoverRollbackIntentLocked                  *)
(*        (rollback_intent.go 475; directly at 1286 on the at-tip path),  *)
(*        which reads ls and calls rollbackWithBlocks -> state.go 4692.   *)
(*        Callers hold rollbackMutex (withRollbackBoundary state.go 4561; *)
(*        replay_recovery.go 366, 917, 1996, 2197;                        *)
(*        header_validation_recovery.go 216) and take                     *)
(*        continuationAuditMutex briefly before (1530) and after (1584).  *)
(*   [L3] state.go 4692-5365 rollbackWithBlocksAndIntentOptions: ls.RLock *)
(*        4709; rewardPrecomputeWriteMu 4848-4871; beginTxValidation-     *)
(*        Transition 4940 (15640: fence W-lock, +1, unlock); truncation   *)
(*        on the worker 4942; ls.RLock 5010; ls.Lock 5161 ->              *)
(*        publishSnapshotsLocked 5254 (2737: fence W-lock) -> 5259; heal  *)
(*        5274 (second ls.Lock + publish); finish (deferred, fence W,     *)
(*        -1).                                                            *)
(*   [L4] state.go 5506-5650 peer rollback, called under chainsyncMutex:  *)
(*        rollbackMutex 5513, ls.RLock 5515, blockPipelineGatherMutex     *)
(*        5585, chainsyncBlockfetchMutex 5628, transactionEventMutex 5632 *)
(*        around the chain truncation and its undo preflight; then        *)
(*        rollbackWithBlocks [L3] with the fetch and writer mutexes       *)
(*        released.                                                        *)
(*   [L5] state.go 729-767 chunk: transactionEventMutex, ls.RLock of      *)
(*        currentTip, worker; publish after release (10069); bracketed by *)
(*        begin (9479) and finish. Same goroutine as replay recovery: the *)
(*        ledger pipeline (state.go 9988 -> replay_recovery.go 230).      *)
(*   [L6] state.go 11486-11504 runProtocolVersionBumpEvaluation and       *)
(*        11666-11810 the hard-fork stability goroutine: their own        *)
(*        goroutine (go at 11477, 11750); ls.Lock then, on a detected     *)
(*        transition, publishSnapshotsLocked (fence W-lock).              *)
(*                                                                         *)
(*   [L7] rollback_intent.go 475-552 recoverRollbackIntentLocked: ls.RLock *)
(*        504, ChainManager.RewindPrimaryChainToPoint 541 (chain/manager.go *)
(*        577 -> Chain.Rollback -> rollbackLocked chain/chain.go 2410:      *)
(*        batchCommitMutex), undo 546, rollbackWithBlocks 549. The peer     *)
(*        rollback's preflight runs inside RollbackDeferredWithPreflight    *)
(*        (chain/chain.go 2018-2036, batchCommitMutex held); its doc says   *)
(*        callers must settle a prior intent before the barrier.           *)
(*                                                                         *)
(* Target (plan: ~/Design.md rollback.Runner and recovery, ~/Code         *)
(* rules.md "Locks"; plan corrections in the brief): the same             *)
(* acquisitions in the same order, owned by the runner and the recovery   *)
(* types; the writer owns transactionEventMutex (ownership only); every   *)
(* read of currentTip or mithrilLedgerSlot goes through the atomic        *)
(* tip.Reader / nonce.Book (tip-reader and header-nonce phases), so no    *)
(* ls.RLock remains on these paths; tip.Store.Publish keeps the store     *)
(* lock -> fence order.                                                    *)
(*                                                                         *)
(* Abstracted: the database worker wait (no lock), the destructive        *)
(* transition (a database-level gate no other modelled goroutine holds),  *)
(* chain-internal locks, rewardPrecomputeMu and other leaves taken and    *)
(* released inside one step, the windowed descent's repeated steps (one   *)
(* step has every acquisition).                                           *)
(***************************************************************************)
EXTENDS Integers, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,           \* "current" (9c3aae104) | "target" (rollback.Runner)
    Mut,            \* mutations, each backing a *Bug.cfg
    IntentPending,  \* a rollback intent is pending when recovery rewinds
    Eval,           \* a protocol-version / hard-fork evaluation publishes
    PeerOn,         \* a peer-driven rollback runs
    PipeKinds,      \* programs the ledger pipeline may run, one per round
    PipeRounds      \* rounds of the pipeline goroutine

ASSUME Mode \in {"current", "target"}
ASSUME Mut \subseteq {"ReadsLs", "WriterBeforeFetch", "NoBoundary"}
ASSUME PipeKinds \subseteq {"chunk", "recover", "atTip", "iter"}

NONE == "none"

\* In English: "The goroutines: header admission, the ledger pipeline,
\* the peer rollback and the evaluation goroutine."
\* Literally: "Procs is the set of these four strings."
Procs == {"hdr", "pipe", "peer", "eval"}

\* In English: "Locks that have a shared (read) side."
\* Literally: "RW is the set of these three strings."
RW == {"gather", "ls", "fence"}

\* In English: "Every lock the programs use: chainsyncMutex, rollbackMutex,
\* the gather lock, continuationAuditMutex, the fetch mutex, the writer
\* mutex, the chain's batchCommitMutex, rewardPrecomputeWriteMu, the
\* embedded ls RWMutex and the fence (txValidationCommitMutex)."
\* Literally: "Locks is the set of these ten strings."
Locks == {"intake", "rb", "gather", "audit", "fetch", "tem", "chain",
          "rwm", "ls", "fence"}

\* ---- program steps ----
\* In English: "Take lock l exclusively / shared; release it; take and
\* release the fence exclusively in one step, moving the transition count
\* by d; the generation pin."
\* Literally: "each is a record naming the operation and its lock."
X(l) == [op |-> "acq", l |-> l, m |-> "w"]
S(l) == [op |-> "acq", l |-> l, m |-> "r"]
U(l) == [op |-> "rel", l |-> l, m |-> "w"]
Brief(l, d) == [op |-> "brief", l |-> l, m |-> "w", d |-> d]
Pin == [op |-> "pin", l |-> "fence", m |-> "r"]

\* In English: "Target reads currentTip and mithrilLedgerSlot from the
\* atomic snapshot; today, and under the ReadsLs mutation, under ls.RLock."
\* Literally: "LsReads is true when Mode is current or ReadsLs is a
\* mutation."
LsReads == Mode = "current" \/ "ReadsLs" \in Mut

\* In English: "A read of ledger fields: ls.RLock and RUnlock, or nothing."
\* Literally: "ReadLs is the two-step sequence or the empty sequence."
ReadLs == IF LsReads THEN <<S("ls"), U("ls")>> ELSE <<>>

\* In English: "Begin and finish of a validation transition [L3]."
\* Literally: "brief fence steps adding 1 and subtracting 1."
Begin == <<Brief("fence", 1)>>
Finish == <<Brief("fence", -1)>>

\* In English: "publishSnapshotsLocked: ls.Lock, the fence, ls.Unlock."
\* Literally: "three steps."
Publish == <<X("ls"), Brief("fence", 0), U("ls")>>

\* In English: "rollbackWithBlocksAndIntentOptions [L3]: read, the job
\* fence lock, begin, read, publish, the nonce heal's second publish,
\* finish."
\* Literally: "the concatenation of these step sequences."
LedgerRollback ==
    ReadLs \o <<X("rwm"), U("rwm")>> \o Begin \o ReadLs \o Publish
        \o Publish \o Finish

\* In English: "recoverRollbackIntentLocked with an intent pending
\* [L7]: read the tip, rewind the primary chain through the chain manager
\* (Chain.Rollback takes batchCommitMutex), the ledger rollback."
\* Literally: "a read, the chain lock taken and released, LedgerRollback."
IntentRecovery == ReadLs \o <<X("chain"), U("chain")>> \o LedgerRollback

\* In English: "The undo preflight (validateAndEmitRollbackUndoEmitted): an
\* interrupted rollback at another point is finished first when one is
\* pending, then the ledger fields are read [L2]."
\* Literally: "optional intent recovery then a read."
Preflight == (IF IntentPending THEN IntentRecovery ELSE <<>>) \o ReadLs

\* In English: "The fetch-then-writer bracket of a recovery rewind; the
\* WriterBeforeFetch mutation swaps them."
\* Literally: "two acquisitions in code order, or swapped."
RewindLocks ==
    IF "WriterBeforeFetch" \in Mut
    THEN <<X("tem"), X("fetch")>> ELSE <<X("fetch"), X("tem")>>

\* In English: "rollbackMutex around a recovery; the NoBoundary mutation
\* drops it."
\* Literally: "the acquisition (release), or nothing."
RbIn == IF "NoBoundary" \in Mut THEN <<>> ELSE <<X("rb")>>
RbOut == IF "NoBoundary" \in Mut THEN <<>> ELSE <<U("rb")>>

\* In English: "A recovery rewind [L2]: rollbackMutex, the audit pointer
\* taken, fetch and writer around the chain truncation and its preflight,
\* the audit settled, then the ledger rollback."
\* Literally: "the concatenation of these step sequences."
Recover ==
    RbIn \o <<X("audit"), U("audit")>> \o RewindLocks \o Preflight
        \o <<X("chain"), U("chain")>>
        \o <<U("tem"), U("fetch"), X("audit"), U("audit")>>
        \o LedgerRollback \o RbOut

\* In English: "The at-tip rewind finishes a pending intent first (1282),
\* outside the chain barrier, then runs its preflight inside
\* RollbackDeferredWithPreflight (1295); the intent is settled by then."
\* Literally: "as Recover, with the intent recovery before the chain lock
\* and a plain read inside it."
AtTip ==
    RbIn \o <<X("audit"), U("audit")>> \o RewindLocks
        \o (IF IntentPending THEN IntentRecovery ELSE <<>>)
        \o <<X("chain")>> \o ReadLs \o <<U("chain")>>
        \o <<U("tem"), U("fetch"), X("audit"), U("audit")>>
        \o LedgerRollback \o RbOut

\* In English: "A block-apply chunk [L5]."
\* Literally: "begin, writer, read, release, publish, finish."
Chunk == Begin \o <<X("tem")>> \o ReadLs \o <<U("tem")>> \o Publish \o Finish

\* In English: "The chain iterator's rollback (state.go 5840-5960):
\* rollbackMutex, the writer mutex across the read and the whole ledger
\* rollback, including its publish."
\* Literally: "the concatenation of these step sequences."
Iter == <<X("rb"), X("tem")>> \o ReadLs \o LedgerRollback \o <<U("tem"), U("rb")>>

\* In English: "The peer rollback [L4]: its preflight runs inside the
\* chain's RollbackDeferredWithPreflight barrier (state.go 5634)."
\* Literally: "the concatenation of these step sequences."
Peer ==
    <<X("intake"), X("rb")>> \o ReadLs
        \o <<X("gather"), X("fetch"), X("tem"), X("chain")>> \o Preflight
        \o <<U("chain"), U("tem"), U("fetch")>> \o LedgerRollback
        \o <<U("gather"), U("rb"), U("intake")>>

\* In English: "Header admission [L1]: intake, the pin, the fetch mutex."
\* Literally: "six steps."
Hdr == <<X("intake"), Pin, X("fetch"), U("fetch"), U("fence"), U("intake")>>

\* In English: "The evaluation goroutine [L6]: ls.Lock and a publish."
\* Literally: "ls exclusive, the fence briefly, release."
EvalProg == Publish

\* In English: "The program of each pipeline kind."
\* Literally: "a function from kind to step sequence."
PipeProg(k) == CASE k = "chunk"   -> Chunk
                 [] k = "recover" -> Recover
                 [] k = "atTip"   -> AtTip
                 [] k = "iter"    -> Iter

VARIABLES
    prog,     \* each goroutine's current program
    pc,       \* index of its next step; Len(prog)+1 = finished
    rounds,   \* pipeline rounds left
    wr,       \* exclusive holder of each lock
    rd,       \* shared holders of each RW lock
    trans     \* txValidationTransitions

vars == <<prog, pc, rounds, wr, rd, trans>>

\* In English: "The step a goroutine is at, if it has one."
\* Literally: "Cur(p) is prog[p][pc[p]]."
Cur(p) == prog[p][pc[p]]

\* In English: "Goroutine p has steps left."
\* Literally: "pc[p] is at most the program length."
Running(p) == pc[p] <= Len(prog[p])

\* In English: "q is blocked asking for l exclusively (Go: a blocked Lock
\* call stops new RLock calls)."
\* Literally: "q is running and its step takes l exclusively."
WantsX(q, l) == Running(q) /\ Cur(q).l = l /\ Cur(q).m = "w"
                /\ Cur(q).op \in {"acq", "brief"}

\* In English: "Lock l can be taken shared by p / exclusively."
\* Literally: "no exclusive holder and no other exclusive waiter; no holder at all."
CanS(p, l) == wr[l] = NONE /\ ~\E q \in Procs \ {p} : WantsX(q, l)
CanX(l) == wr[l] = NONE /\ rd[l] = {}

\* In English: "Locks goroutine p holds."
\* Literally: "the set of locks whose exclusive holder is p or whose
\* shared holders contain p."
Holds(p) == {l \in Locks : wr[l] = p \/ p \in rd[l]}

\* In English: "Every goroutine at its first step with its program; no lock held; no transition open."
\* Literally: "the conjunction of these equalities."
Init ==
    /\ prog = [p \in Procs |->
                 CASE p = "hdr"  -> Hdr
                   [] p = "peer" -> IF PeerOn THEN Peer ELSE <<>>
                   [] p = "eval" -> IF Eval THEN EvalProg ELSE <<>>
                   [] p = "pipe" -> <<>>]
    /\ pc = [p \in Procs |-> 1]
    /\ rounds = PipeRounds
    /\ wr = [l \in Locks |-> NONE]
    /\ rd = [l \in Locks |-> {}]
    /\ trans = 0

\* In English: "The pipeline, idle, starts a round of any allowed kind."
\* Literally: "pipe finished, rounds left, choose k, load its program."
PipeStart ==
    /\ ~Running("pipe") /\ rounds > 0
    /\ \E k \in PipeKinds :
         /\ prog' = [prog EXCEPT !["pipe"] = PipeProg(k)]
         /\ pc' = [pc EXCEPT !["pipe"] = 1]
    /\ rounds' = rounds - 1
    /\ UNCHANGED <<wr, rd, trans>>

\* In English: "p moves to its next step."
\* Literally: "pc[p] + 1."
Adv(p) == pc' = [pc EXCEPT ![p] = @ + 1]

\* In English: "p takes the lock its step names, if it can."
\* Literally: "an acq step: exclusive when CanX, shared when CanS."
Acquire(p) ==
    /\ Running(p) /\ Cur(p).op = "acq"
    /\ LET l == Cur(p).l IN
         IF Cur(p).m = "w"
         THEN /\ CanX(l) /\ wr' = [wr EXCEPT ![l] = p] /\ UNCHANGED rd
         ELSE /\ CanS(p, l) /\ rd' = [rd EXCEPT ![l] = @ \cup {p}]
              /\ UNCHANGED wr
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, trans>>

\* In English: "p releases the lock its step names."
\* Literally: "a rel step clears p from both holder fields."
Release(p) ==
    /\ Running(p) /\ Cur(p).op = "rel"
    /\ LET l == Cur(p).l IN
         /\ wr' = [wr EXCEPT ![l] = IF @ = p THEN NONE ELSE @]
         /\ rd' = [rd EXCEPT ![l] = @ \ {p}]
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, trans>>

\* In English: "Lock, change the transition count, unlock: one step."
\* Literally: "a brief step needs CanX and adds d to trans."
BriefStep(p) ==
    /\ Running(p) /\ Cur(p).op = "brief"
    /\ CanX(Cur(p).l)
    /\ trans' = trans + Cur(p).d
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, wr, rd>>

\* In English: "The pin: R-lock the fence and keep it while no transition
\* is open; otherwise wait for the settled channel and, as the bounded
\* wait allows, give up (release intake, skip the fetch section)."
\* Literally: "pin succeeds when CanS and trans = 0; gives up when trans
\* > 0 by jumping to the final release of intake."
PinStep(p) ==
    /\ Running(p) /\ Cur(p).op = "pin"
    /\ \/ /\ CanS(p, "fence") /\ trans = 0
          /\ rd' = [rd EXCEPT !["fence"] = @ \cup {p}]
          /\ Adv(p)
       \/ /\ trans > 0
          /\ pc' = [pc EXCEPT ![p] = Len(prog[p])]
          /\ UNCHANGED rd
    /\ UNCHANGED <<prog, rounds, wr, trans>>

\* In English: "Everyone is finished: stutter so the deadlock check only
\* reports real waits."
\* Literally: "no goroutine running, no pipeline rounds left, unchanged."
Terminated ==
    /\ \A p \in Procs : ~Running(p)
    /\ rounds = 0
    /\ UNCHANGED vars

\* In English: "Any step goroutine p can take."
\* Literally: "the disjunction of the four step kinds."
Step(p) == Acquire(p) \/ Release(p) \/ BriefStep(p) \/ PinStep(p)

\* In English: "The pipeline starts a round, some goroutine steps, or all have finished."
\* Literally: "the disjunction."
Next == PipeStart \/ (\E p \in Procs : Step(p)) \/ Terminated

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(PipeStart) /\ \A p \in Procs : WF_vars(Step(p))

\* ---- properties ----
TypeOK ==
    /\ \A l \in Locks : wr[l] \in Procs \cup {NONE} /\ rd[l] \subseteq Procs
    /\ \A l \in Locks \ RW : rd[l] = {}
    /\ trans \in 0..4

\* In English: "Exclusive and shared holders never overlap."
\* Literally: "for every lock, an exclusive holder means no shared holder."
Exclusive == \A l \in Locks : wr[l] # NONE => rd[l] = {}

\* In English: "Nobody waits for ls or for the fence's exclusive side while
\* holding the fetch mutex: a pin holder waits for fetch, and a fence
\* writer (directly, or behind an ls writer that publishes) waits for the
\* pin."
\* Literally: "for every goroutine holding fetch, its current step does not
\* acquire ls, nor the fence exclusively."
PinSafe ==
    \A p \in Procs :
        ("fetch" \in Holds(p) /\ Running(p)) =>
            ~(Cur(p).l = "ls" /\ Cur(p).op = "acq")
            /\ ~(Cur(p).l = "fence" /\ Cur(p).m = "w"
                 /\ Cur(p).op \in {"acq", "brief"})

\* In English: "Every goroutine finishes (liveness, under FairSpec)."
\* Literally: "eventually always none is running and no rounds are left."
AllDone == <>[]((\A p \in Procs : ~Running(p)) /\ rounds = 0)
=============================================================================
