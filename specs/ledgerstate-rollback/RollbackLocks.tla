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
(* Adopted (DESIGN-state-pattern.md 9 and 11.9 open point 2, Mode =     *)
(* "adopted"): the target with the block-fetch shell's lock a leaf        *)
(* (Client.mu, "cmu"), held only around a side-effect-free step, and the  *)
(* exclusion of chain inserts moved to LedgerState.blockInsertMutex       *)
(* ("bim"): the two recovery rewinds and the peer rollback hold it where  *)
(* they held the fetch mutex, the chain-insert effect takes it around the *)
(* chain write, and the header admission takes only the leaf under the    *)
(* pin. InsOn adds the insert's goroutine (the block-fetch subscriber     *)
(* performing InsertBlocks; today the same write under the fetch mutex,   *)
(* chainsync.go flushPendingBlockfetchBlocksDeferred at 8a7cac626).       *)
(*                                                                         *)
(* Machine (DESIGN-tip-machine.md decisions 8, 10, 11; Dingo 9963ede29,     *)
(* Mode = "machine"): the adopted shape with the two mutexes replaced by    *)
(* turns of the tip machine (turns.Machine, M1) and the fence's pins state  *)
(* of the machine with the refuse variant. Programs re-read at 9963ede29:   *)
(* a prior intent is settled (settlePriorRollbackIntent, rollback_intent.go *)
(* 481: the write turn alone, under the boundary) BEFORE blockInsertMutex   *)
(* and the chain barrier on the peer rollback (state.go 5620), the windowed *)
(* rewind (replay_recovery.go 1116) and the at-tip rewind (1310); the undo  *)
(* preflight no longer finishes an intent, it returns errRollbackIntent-    *)
(* Conflict (block_event.go 575-586). The windowed loop's settle releases   *)
(* the write turn and blockInsertMutex around the settle and takes them     *)
(* again (settleIntentReleasingRewindLocks, rollback_intent.go 512-522),    *)
(* then re-reads the chain tip at the loop top (replay_recovery.go 1177).   *)
(* The reconciliation still finishes an intent under blockInsertMutex and   *)
(* the write turn (prepareRollbackIntent, rollback_intent.go 274, called    *)
(* from state.go 12720-12790) and takes blockInsertMutex (state.go 12713).  *)
(* Turns are granted in request order (Request, then take at the head); a   *)
(* pin request that meets a queued fence writer fails at once (refuse).     *)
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
    PipeRounds,     \* rounds of the pipeline goroutine
    InsOn           \* a chain insert of fetched blocks runs

ASSUME Mode \in {"current", "target", "adopted", "machine"}
ASSUME Mut \subseteq {"ReadsLs", "WriterBeforeFetch", "NoBoundary",
                      "InsertUnderPin", "HdrInsertUnderPin", "InsertNoLock",
                      "PeerNoInsertLock", "ReconNoInsertLock",
                      \* machine only
                      "WindowConflict", "PreflightRecovers", "SettleInside",
                      "SettleHoldsInsert", "SettleNoReplan", "TurnsTogether",
                      "TemThenRb", "HdrTurnUnderPin", "Barge"}
ASSUME PipeKinds \subseteq {"chunk", "recover", "atTip", "iter", "recon"}

NONE == "none"

\* In English: "The machine mode: turns, plan and chain-write bookkeeping
\* are live only here, so every other mode keeps its states unchanged."
\* Literally: "IsM is true when Mode is machine."
IsM == Mode = "machine"

\* In English: "The two turns of turns.Machine: the boundary (was
\* rollbackMutex) and the write turn (was transactionEventMutex). They are
\* waits granted in request order, but they sit in the lock map so that
\* Holds, Exclusive and the order checks apply to them unchanged."
\* Literally: "Turns is the set of the strings rb and tem."
Turns == {"rb", "tem"}

\* In English: "The goroutines: header admission, the ledger pipeline,
\* the peer rollback, the evaluation goroutine and the chain insert."
\* Literally: "Procs is the set of these five strings."
Procs == {"hdr", "pipe", "peer", "eval", "ins"}

\* In English: "Locks that have a shared (read) side."
\* Literally: "RW is the set of these three strings."
RW == {"gather", "ls", "fence"}

\* In English: "Every lock the programs use: chainsyncMutex, rollbackMutex,
\* the gather lock, continuationAuditMutex, the fetch mutex, the writer
\* mutex, the chain's batchCommitMutex, rewardPrecomputeWriteMu, the
\* embedded ls RWMutex, the fence (txValidationCommitMutex), and in the
\* adopted mode blockInsertMutex and the shell's leaf Client.mu."
\* Literally: "Locks is the set of these twelve strings."
Locks == {"intake", "rb", "gather", "audit", "fetch", "tem", "chain",
          "rwm", "ls", "fence", "bim", "cmu"}

\* In English: "The lock that keeps chain inserts out of a rollback's
\* window: the fetch mutex, or blockInsertMutex in the adopted mode."
\* Literally: "bim when Mode is adopted, else fetch."
ExLock == IF Mode \in {"adopted", "machine"} THEN "bim" ELSE "fetch"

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
    THEN <<X("tem"), X(ExLock)>> ELSE <<X(ExLock), X("tem")>>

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
        \o <<U("tem"), U(ExLock), X("audit"), U("audit")>>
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
        \o <<U("tem"), U(ExLock), X("audit"), U("audit")>>
        \o LedgerRollback \o RbOut

\* In English: "A block-apply chunk [L5]."
\* Literally: "begin, writer, read, release, publish, finish."
Chunk == Begin \o <<X("tem")>> \o ReadLs \o <<U("tem")>> \o Publish \o Finish

\* In English: "The chain iterator's rollback (state.go 5840-5960):
\* rollbackMutex, the writer mutex across the read and the whole ledger
\* rollback, including its publish."
\* Literally: "the concatenation of these step sequences."
Iter == <<X("rb"), X("tem")>> \o ReadLs \o LedgerRollback \o <<U("tem"), U("rb")>>

\* In English: "The peer rollback's exclusion of inserts across its
\* generation advance, the chain truncation and the generation restore on
\* refusal (state.go 5493 at 8a7cac626); none under the PeerNoInsertLock
\* mutation (the adopted shell without it)."
\* Literally: "the exclusion lock's acquisition (release), or nothing."
PeerExIn == IF "PeerNoInsertLock" \in Mut THEN <<>> ELSE <<X(ExLock)>>
PeerExOut == IF "PeerNoInsertLock" \in Mut THEN <<>> ELSE <<U(ExLock)>>

\* In English: "The reconciliation's exclusion of inserts across its chain
\* truncation (state.go 12616-12660 at ad15becff, ledger/state.go 12654 at
\* fb10c7e19): the code takes none; the fix takes the exclusion lock after the
\* gather lock, as the peer rollback does, and holds it to the end of the
\* function (the worst case for the lock order). Under the ReconNoInsertLock
\* mutation: none, the code as it is."
\* Literally: "the exclusion lock's acquisition (release), or nothing."
ReconExIn == IF "ReconNoInsertLock" \in Mut THEN <<>> ELSE <<X(ExLock)>>
ReconExOut == IF "ReconNoInsertLock" \in Mut THEN <<>> ELSE <<U(ExLock)>>

\* In English: "The primary-chain/ledger reconciliation (reconcilePrimary-
\* ChainTipWithLedgerTip, run by the ledger reader on a missing iterator
\* start point, by the chainsync rollback handler after an over-K refusal,
\* by fork resolution after the pin is released, and by the plateau
\* watchdog; at startup no block-fetch runs): rollbackMutex, the gather
\* lock, the writer mutex around the intent preparation (which finishes a
\* pending intent, prepareRollbackIntent), the chain truncation and the
\* ledger rollback that follows it inside the writer mutex."
\* Literally: "the concatenation of these step sequences."
Recon ==
    RbIn \o <<X("gather")>> \o ReconExIn \o <<X("tem")>> \o Preflight
        \o <<X("chain"), U("chain")>> \o LedgerRollback
        \o <<U("tem")>> \o ReconExOut \o <<U("gather")>> \o RbOut

\* In English: "The peer rollback [L4]: its preflight runs inside the
\* chain's RollbackDeferredWithPreflight barrier (state.go 5634)."
\* Literally: "the concatenation of these step sequences."
Peer ==
    <<X("intake"), X("rb")>> \o ReadLs
        \o <<X("gather")>> \o PeerExIn \o <<X("tem"), X("chain")>> \o Preflight
        \o <<U("chain"), U("tem")>> \o PeerExOut \o LedgerRollback
        \o <<U("gather"), U("rb"), U("intake")>>

\* In English: "Header admission [L1]: intake, the pin, the fetch mutex;
\* adopted, the shell's leaf lock instead, and under the
\* HdrInsertUnderPin mutation blockInsertMutex too (a header path that
\* performs an insert with the pin held, which the plan's rank, after the
\* pin, would allow)."
\* Literally: "six steps, or six or eight in the adopted mode."
Hdr ==
    IF Mode \in {"adopted", "machine"}
    THEN <<X("intake"), Pin>>
           \o (IF "HdrTurnUnderPin" \in Mut THEN <<X("tem"), U("tem")>> ELSE <<>>)
           \o <<X("cmu"), U("cmu")>>
           \o (IF "HdrInsertUnderPin" \in Mut THEN <<X("bim"), U("bim")>> ELSE <<>>)
           \o <<U("fence"), U("intake")>>
    ELSE <<X("intake"), Pin, X("fetch"), U("fetch"), U("fence"), U("intake")>>

\* In English: "The evaluation goroutine [L6]: ls.Lock and a publish."
\* Literally: "ls exclusive, the fence briefly, release."
EvalProg == Publish

\* ---- machine mode (9963ede29) ----
\* In English: "A step with a tag naming the region of the program it is in
\* (settle, trunc); TagOf reads it, untagged steps read as a dash."
\* Literally: "Tg adds the field t to the step record."
Tg(s, t) == [x \in DOMAIN s \cup {"t"} |-> IF x = "t" THEN t ELSE s[x]]
TagOf(s) == IF "t" \in DOMAIN s THEN s.t ELSE "-"
TagSeq(q, t) == [i \in 1..Len(q) |-> Tg(q[i], t)]

\* In English: "Take the chain's batchCommitMutex to write the chain (a
\* truncation or an insert); every such step moves the chain generation cg."
\* Literally: "an exclusive acquire of chain with the flag w."
XW == [op |-> "acq", l |-> "chain", m |-> "w", w |-> TRUE]
WritesChain(s) == IF "w" \in DOMAIN s THEN s.w ELSE FALSE

\* In English: "The windowed loop re-reads the chain tip and re-plans its
\* step (replay_recovery.go 1177, the loop top); the plan records the chain
\* generation it read."
\* Literally: "a step that stores cg in the process's plan."
PlanS == [op |-> "plan", l |-> "none", m |-> "w"]

\* In English: "A ticket for both turns at once (the mutation: the
\* iterator rollback asks for the boundary and the write turn together)."
\* Literally: "a step that joins both queues."
Req2 == [op |-> "req2", l |-> "none", m |-> "w"]

\* In English: "recoverRollbackIntentLocked with an intent pending
\* (rollback_intent.go 524): the chain rewind, undo and ledger rollback.
\* The tip read is atomic in the machine form, so no ls read."
\* Literally: "a chain write then LedgerRollback."
MIR == <<XW, U("chain")>> \o LedgerRollback

\* In English: "settlePriorRollbackIntent (rollback_intent.go 481): the
\* write turn alone, the recovery when an intent is pending, the turn left.
\* Tagged settle: it runs outside blockInsertMutex and outside the
\* rewind's write turn."
\* Literally: "X(tem), optional recovery, U(tem), all tagged."
MSettle ==
    TagSeq(<<X("tem")>> \o (IF IntentPending THEN MIR ELSE <<>>) \o <<U("tem")>>,
           "settle")
\* In English: "The settle inside the windowed loop: an intent is pending by
\* definition (the preflight returned the conflict)."
MSettleP == TagSeq(<<X("tem")>> \o MIR \o <<U("tem")>>, "settle")

\* In English: "The undo preflight at 9963ede29 reads and refuses; under
\* PreflightRecovers it finishes the pending intent inside the chain barrier
\* as the code did at 9c3aae104 (F-R3)."
\* Literally: "MIR or nothing."
MPreflight == IF "PreflightRecovers" \in Mut /\ IntentPending THEN MIR ELSE <<>>

\* In English: "The settle with the rewind's locks released around it (today's
\* settleIntentReleasingRewindLocks, or the same as two segments): leave the
\* write turn and blockInsertMutex, settle, take them again in order, re-plan.
\* SettleInside keeps both (the settle then waits for the turn it holds);
\* SettleHoldsInsert keeps only blockInsertMutex; SettleNoReplan skips the
\* re-read of the chain tip."
\* Literally: "the in-loop settle sequence for the chosen form."
MGap ==
    IF "SettleInside" \in Mut THEN MSettleP
    ELSE IF "SettleHoldsInsert" \in Mut
         THEN <<U("tem")>> \o MSettleP \o <<X("tem")>> \o <<PlanS>>
         ELSE <<U("tem"), U(ExLock)>> \o MSettleP \o <<X(ExLock), X("tem")>>
              \o (IF "SettleNoReplan" \in Mut THEN <<>> ELSE <<PlanS>>)

\* In English: "The windowed recovery rewind: settle first, then
\* blockInsertMutex and the write turn, a plan, optionally one conflict that
\* settles inside the loop, the chain truncation, then the ledger rollback."
\* Literally: "the concatenation of these step sequences."
MRecover ==
    RbIn \o <<X("audit"), U("audit")>> \o MSettle
        \o <<X(ExLock), X("tem"), PlanS>>
        \o (IF "WindowConflict" \in Mut THEN MGap ELSE <<>>)
        \o MPreflight \o <<Tg(XW, "trunc"), U("chain")>>
        \o <<U("tem"), U(ExLock), X("audit"), U("audit")>>
        \o LedgerRollback \o RbOut

\* In English: "The at-tip rewind: settle first, then inside the chain barrier
\* the preflight (which only reads)."
\* Literally: "as MRecover without the plan or the loop."
MAtTip ==
    RbIn \o <<X("audit"), U("audit")>> \o MSettle
        \o <<X(ExLock), X("tem")>> \o MPreflight \o <<XW, U("chain")>>
        \o <<U("tem"), U(ExLock), X("audit"), U("audit")>>
        \o LedgerRollback \o RbOut

\* In English: "The reconciliation (state.go 12690-12790): rollbackMutex,
\* gather, blockInsertMutex, the write turn, then prepareRollbackIntent
\* finishes a pending intent under both, the chain rewind and the ledger
\* rollback, all held to the end."
\* Literally: "as Recon with the machine's recovery."
MRecon ==
    RbIn \o <<X("gather")>> \o ReconExIn \o <<X("tem")>>
        \o (IF IntentPending THEN MIR ELSE <<>>)
        \o <<XW, U("chain")>> \o LedgerRollback
        \o <<U("tem")>> \o ReconExOut \o <<U("gather")>> \o RbOut

\* In English: "The peer rollback: settle first (state.go 5620), then
\* blockInsertMutex, the write turn and the chain barrier around the
\* preflight, then the ledger half without them."
\* Literally: "the concatenation of these step sequences."
MPeer ==
    <<X("intake"), X("rb"), X("gather")>> \o MSettle
        \o PeerExIn \o <<X("tem"), XW>> \o MPreflight
        \o <<U("chain"), U("tem")>> \o PeerExOut \o LedgerRollback
        \o <<U("gather"), U("rb"), U("intake")>>

\* In English: "The iterator rollback: both turns, boundary first (or both
\* tickets together, or the write turn first, under the mutations)."
\* Literally: "the turn prefix for the chosen form."
MIter ==
    (IF "TurnsTogether" \in Mut THEN <<Req2, X("rb"), X("tem")>>
     ELSE IF "TemThenRb" \in Mut THEN <<X("tem"), X("rb")>>
     ELSE <<X("rb"), X("tem")>>)
    \o LedgerRollback \o <<U("tem"), U("rb")>>

MPipeProg(k) == CASE k = "chunk"   -> Chunk
                  [] k = "recover" -> MRecover
                  [] k = "atTip"   -> MAtTip
                  [] k = "iter"    -> MIter
                  [] k = "recon"   -> MRecon

\* In English: "The programs the pipeline goroutine may be running."
RecKinds == IF IsM THEN {MRecover, MAtTip, MRecon} ELSE {Recover, AtTip, Recon}

\* In English: "The chain insert of fetched blocks: under the exclusion
\* lock, the chain write (its stamp checked under the chain's mutex) and
\* the continuation audit. InsertNoLock: without the exclusion lock.
\* InsertUnderPin: the generation pin held around it (the plan's rank,
\* after the pin, would allow it); a failed pin skips the insert."
\* Literally: "the step sequence for each case."
InsWrite == <<IF IsM THEN XW ELSE X("chain"), U("chain"), X("audit"), U("audit")>>
InsProg ==
    LET body == IF "InsertNoLock" \in Mut THEN InsWrite
                ELSE <<X(ExLock)>> \o InsWrite \o <<U(ExLock)>>
    IN IF "InsertUnderPin" \in Mut THEN <<Pin>> \o body \o <<U("fence")>> ELSE body

\* In English: "The program of each pipeline kind."
\* Literally: "a function from kind to step sequence."
PipeProg(k) == IF IsM THEN MPipeProg(k) ELSE
               CASE k = "chunk"   -> Chunk
                 [] k = "recover" -> Recover
                 [] k = "atTip"   -> AtTip
                 [] k = "iter"    -> Iter
                 [] k = "recon"   -> Recon


VARIABLES
    prog,     \* each goroutine's current program
    pc,       \* index of its next step; Len(prog)+1 = finished
    rounds,   \* pipeline rounds left
    wr,       \* exclusive holder of each lock
    rd,       \* shared holders of each RW lock
    trans,    \* txValidationTransitions
    tq,       \* machine: tickets waiting for each turn, in request order
    cg,       \* machine: chain writes so far (truncations and inserts)
    pl        \* machine: the chain generation each process planned against

vars == <<prog, pc, rounds, wr, rd, trans, tq, cg, pl>>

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
                   [] p = "peer" -> IF PeerOn THEN (IF IsM THEN MPeer ELSE Peer) ELSE <<>>
                   [] p = "eval" -> IF Eval THEN EvalProg ELSE <<>>
                   [] p = "ins"  -> IF InsOn THEN InsProg ELSE <<>>
                   [] p = "pipe" -> <<>>]
    /\ pc = [p \in Procs |-> 1]
    /\ rounds = PipeRounds
    /\ wr = [l \in Locks |-> NONE]
    /\ rd = [l \in Locks |-> {}]
    /\ trans = 0
    /\ tq = [l \in Turns |-> <<>>]
    /\ cg = 0
    /\ pl = [p \in Procs |-> 0]

\* In English: "The pipeline, idle, starts a round of any allowed kind."
\* Literally: "pipe finished, rounds left, choose k, load its program."
PipeStart ==
    /\ ~Running("pipe") /\ rounds > 0
    /\ \E k \in PipeKinds :
         /\ prog' = [prog EXCEPT !["pipe"] = PipeProg(k)]
         /\ pc' = [pc EXCEPT !["pipe"] = 1]
    /\ rounds' = rounds - 1
    /\ UNCHANGED <<wr, rd, trans, tq, cg, pl>>

\* In English: "p moves to its next step."
\* Literally: "pc[p] + 1."
Adv(p) == pc' = [pc EXCEPT ![p] = @ + 1]

\* In English: "A turn goes to the oldest ticket of its level (FifoGrant); a
\* mutex takes whoever arrives. Under Barge a turn behaves as a mutex."
\* Literally: "true for a mutex or under Barge; else p heads the queue."
GrantOK(p, l) ==
    IF ~IsM \/ l \notin Turns \/ "Barge" \in Mut THEN TRUE
    ELSE tq[l] # <<>> /\ Head(tq[l]) = p

\* In English: "p takes the lock its step names, if it can."
\* Literally: "an acq step: exclusive when CanX, shared when CanS."
Acquire(p) ==
    /\ Running(p) /\ Cur(p).op = "acq"
    /\ LET l == Cur(p).l IN
         /\ IF Cur(p).m = "w"
            THEN /\ CanX(l) /\ GrantOK(p, l)
                 /\ wr' = [wr EXCEPT ![l] = p] /\ UNCHANGED rd
            ELSE /\ CanS(p, l) /\ rd' = [rd EXCEPT ![l] = @ \cup {p}]
                 /\ UNCHANGED wr
         /\ tq' = IF IsM /\ l \in Turns
                  THEN [tq EXCEPT ![l] = LET Keep(x) == x # p IN SelectSeq(@, Keep)]
                  ELSE tq
    /\ cg' = IF IsM /\ WritesChain(Cur(p)) THEN cg + 1 ELSE cg
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, trans, pl>>

\* In English: "p releases the lock its step names."
\* Literally: "a rel step clears p from both holder fields."
Release(p) ==
    /\ Running(p) /\ Cur(p).op = "rel"
    /\ LET l == Cur(p).l IN
         /\ wr' = [wr EXCEPT ![l] = IF @ = p THEN NONE ELSE @]
         /\ rd' = [rd EXCEPT ![l] = @ \ {p}]
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, trans, tq, cg, pl>>

\* In English: "Lock, change the transition count, unlock: one step."
\* Literally: "a brief step needs CanX and adds d to trans."
BriefStep(p) ==
    /\ Running(p) /\ Cur(p).op = "brief"
    /\ CanX(Cur(p).l)
    /\ trans' = trans + Cur(p).d
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, wr, rd, tq, cg, pl>>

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
       \/ /\ \/ trans > 0
             \/ IsM /\ \E q \in Procs \ {p} : WantsX(q, "fence")
          /\ pc' = [pc EXCEPT ![p] = Len(prog[p])]
          /\ UNCHANGED rd
    /\ UNCHANGED <<prog, rounds, wr, trans, tq, cg, pl>>

\* In English: "Machine: p joins the queue of the turn its step asks for."
\* Literally: "append p to tq of the step's lock unless already there."
InQ(l, p) == \E i \in 1..Len(tq[l]) : tq[l][i] = p
Request(p) ==
    /\ IsM /\ Running(p) /\ Cur(p).op = "acq" /\ Cur(p).m = "w"
    /\ Cur(p).l \in Turns /\ ~InQ(Cur(p).l, p)
    /\ tq' = [tq EXCEPT ![Cur(p).l] = Append(@, p)]
    /\ UNCHANGED <<prog, pc, rounds, wr, rd, trans, cg, pl>>

\* In English: "Machine mutation: one request joins both queues."
\* Literally: "append p to both queues."
Req2Step(p) ==
    /\ IsM /\ Running(p) /\ Cur(p).op = "req2"
    /\ tq' = [l \in Turns |-> Append(tq[l], p)]
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, wr, rd, trans, cg, pl>>

\* In English: "Machine: re-read the chain tip and plan against it."
\* Literally: "pl[p] becomes cg."
PlanStep(p) ==
    /\ IsM /\ Running(p) /\ Cur(p).op = "plan"
    /\ pl' = [pl EXCEPT ![p] = cg]
    /\ Adv(p)
    /\ UNCHANGED <<prog, rounds, wr, rd, trans, tq, cg>>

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
            \/ Request(p) \/ Req2Step(p) \/ PlanStep(p)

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
    /\ \A l \in Turns : tq[l] \in Seq(Procs)
    /\ cg \in 0..8 /\ pl \in [Procs -> 0..8]

\* In English: "Exclusive and shared holders never overlap."
\* Literally: "for every lock, an exclusive holder means no shared holder."
Exclusive == \A l \in Locks : wr[l] # NONE => rd[l] = {}

\* In English: "The locks some program takes while it holds the pin."
\* Literally: "every lock acquired at a step after a pin step of the same
\* program with no release of the fence between."
PinLocks ==
    UNION {{q[j].l : j \in {j \in 1..Len(q) :
                  /\ q[j].op = "acq"
                  /\ \E i \in 1..(j - 1) :
                       /\ q[i].op = "pin"
                       /\ ~\E k \in (i + 1)..(j - 1) : q[k].op = "rel" /\ q[k].l = "fence"}}
           : q \in {Hdr, InsProg}}

\* In English: "PinRankSafe (PinSafe for whatever lock a pin holder takes):
\* nobody waits for ls or for the fence's exclusive side while holding a
\* lock that a pin holder takes."
\* Literally: "for every goroutine holding a lock of PinLocks, its current
\* step does not acquire ls, nor the fence exclusively."
PinRankSafe ==
    \A p \in Procs :
        (Holds(p) \cap PinLocks # {} /\ Running(p)) =>
            ~(Cur(p).l = "ls" /\ Cur(p).op = "acq")
            /\ ~(Cur(p).l = "fence" /\ Cur(p).m = "w"
                 /\ Cur(p).op \in {"acq", "brief"})

\* In English: "Nobody waits for ls or for the fence's exclusive side while
\* holding the fetch mutex: a pin holder waits for fetch, and a fence
\* writer (directly, or behind an ls writer that publishes) waits for the
\* pin."
\* Literally: "for every goroutine holding fetch, its current step does not
\* acquire ls, nor the fence exclusively."
PinSafe ==
    IF IsM THEN PinRankSafe ELSE
    \A p \in Procs :
        ("fetch" \in Holds(p) /\ Running(p)) =>
            ~(Cur(p).l = "ls" /\ Cur(p).op = "acq")
            /\ ~(Cur(p).l = "fence" /\ Cur(p).m = "w"
                 /\ Cur(p).op \in {"acq", "brief"})

\* In English: "InsertExcluded: no chain insert is inside its write while a
\* recovery rewind or the peer rollback holds the writer around its
\* truncation, undo preflight and (peer) generation advance."
\* Literally: "never ins holds chain or audit while pipe runs Recover, AtTip
\* or Recon, or peer runs, holding tem."
InsWriting == Running("ins") /\ Holds("ins") \cap {"chain", "audit"} # {}
RollbackWindow(p) ==
    /\ Running(p) /\ "tem" \in Holds(p)
    /\ TagOf(Cur(p)) # "settle"
    /\ \/ p = "peer"
       \/ p = "pipe" /\ prog["pipe"] \in RecKinds
InsertExcluded == ~(InsWriting /\ \E p \in {"pipe", "peer"} : RollbackWindow(p))

\* In English: "TurnOrder: nobody asks for the boundary while holding the
\* write turn (a heal requests the boundary, then the write turn, in
\* sequence)."
\* Literally: "a process whose step takes rb does not hold tem."
TurnOrder ==
    \A p \in Procs :
        (Running(p) /\ Cur(p).op = "acq" /\ Cur(p).l = "rb") =>
            "tem" \notin Holds(p)

\* In English: "FifoGrant: a turn is granted to the oldest ticket of its
\* level."
\* Literally: "when a turn changes from free to held, the new holder heads
\* its queue in the step before."
FifoGrant ==
    [][\A l \in Turns, p \in Procs :
         (wr[l] = NONE /\ wr'[l] = p) => (tq[l] # <<>> /\ Head(tq[l]) = p)]_vars

\* In English: "SettleBeforeRewindLocks: the settle runs outside
\* blockInsertMutex (and, apart from its own, outside the write turn)."
\* Literally: "no process at a settle step holds the insert exclusion."
SettleBeforeRewindLocks ==
    \A p \in Procs :
        (Running(p) /\ TagOf(Cur(p)) = "settle") => ExLock \notin Holds(p)

\* In English: "PlanFresh: the windowed rewind truncates the chain only
\* against a plan read after the last chain write, so a settle that
\* rewound the chain, or an insert in the gap, forces a re-plan."
\* Literally: "at a truncation step the plan equals the chain generation."
PlanFresh ==
    \A p \in Procs :
        (Running(p) /\ TagOf(Cur(p)) = "trunc") => pl[p] = cg

\* In English: "Every goroutine finishes (liveness, under FairSpec)."
\* Literally: "eventually always none is running and no rounds are left."
AllDone == <>[]((\A p \in Procs : ~Running(p)) /\ rounds = 0)
=============================================================================
