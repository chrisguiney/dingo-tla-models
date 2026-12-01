---------------------------- MODULE LedgerLeaf ----------------------------
(***************************************************************************)
(* The publication fence of Dingo's ledger: txValidationCommitMutex and    *)
(* txValidationTransitions against snapshot publication, transaction       *)
(* validation sessions and header crypto-generation pins. One spec checks  *)
(* the code at 9c3aae104 (Owner = "ledger", Order = "LsFirst") and the     *)
(* refactor plan's placement (Owner = "gate": the fence moves into         *)
(* txcheck.Gate and tip.Store.Publish calls it).                           *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*   [F1] state.go 1580-1587: txValidationCommitMutex (RWMutex) and        *)
(*        txValidationTransitions (atomic counter).                        *)
(*   [F2] state.go 15638-15655 beginTxValidationTransition: W-lock, add 1, *)
(*        unlock; the returned finish (once) W-locks, adds -1, unlocks,    *)
(*        then notifyTxValidationSettled. Callers: rollover (8721-8931),   *)
(*        chunk apply (9479-10124), peer rollback (4940, 5260), mid-epoch  *)
(*        era change (mid_epoch_era.go 195-248). Begin precedes the        *)
(*        durable commit, finish follows the publish.                      *)
(*   [F3] state.go 2737-2770 publishSnapshotsLocked: under ls.Lock, W-lock *)
(*        the fence, one new generation, store both snapshots, notify the  *)
(*        publication and settle waiters, unlock. Order ls -> fence.       *)
(*   [F4] state.go 16194-16199 commitIfCurrent: R-lock the fence, run      *)
(*        stillCurrent (state.go 15888-15893: transitions == 0 and both    *)
(*        atomic snapshots carry the session's generation), then commit()  *)
(*        under the R lock. The session takes no ls lock: the comment at   *)
(*        1580-1585 says taking it deadlocks with a publisher that holds   *)
(*        the write lock.                                                  *)
(*   [F5] chainsync.go 6448-6474 PinHeaderCryptoVerificationGeneration     *)
(*        and 6504-6531 addChainsyncHeaderPinned: R-lock, check            *)
(*        transitions == 0 and both generations equal the pin's, return    *)
(*        with the R lock held until release. header_admission_settle.go   *)
(*        30-150 pinSettledHeaderAdmission: get txValidationSettledChan,   *)
(*        try to pin, on failure wait for the channel (bounded), retry.    *)
(*        chainsync.go 5160-5170: release the pin BEFORE later ledger      *)
(*        reads, "so a snapshot publisher holding the ledger write lock    *)
(*        cannot form a lock cycle with this generation pin".              *)
(*   [F6] state.go 2878-2885 notifyTxValidationSettled: swap in a fresh    *)
(*        channel and close the old one; must follow the state change it   *)
(*        reports.                                                         *)
(*   [F7] verify_header.go 573-596 withStableHeaderVerificationContext:    *)
(*        verify with no lock, then R-lock and compare the snapshot        *)
(*        pointers and the transition count (the pin is the same check).   *)
(*                                                                         *)
(* Abstracted: the leaf mutexes leiosSelectionMu (cancel on transition),   *)
(* the transactionEventMutex serialization of chunk against applied-state  *)
(* rollback (ledgerstate-write models it), validation itself, the header   *)
(* chain add under the pin, the epoch tick. A writer is any goroutine that *)
(* runs Begin -> commit -> publish -> finish. Go's RWMutex: a blocked      *)
(* Lock call stops new RLock calls.                                        *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, TLC

CONSTANTS
    Owner,          \* "ledger" (9c3aae104) | "gate" (plan)
    Order,          \* "LsFirst": publisher takes ls then fence; "FenceFirst": fence then ls
    Mut,            \* set of mutations, each backing a *Bug.cfg, and the Await variant
    Writers, Sessions, Pinners,
    BareWriters,    \* writers that publish with no Begin/finish bracket and no commit
    Rounds          \* transitions per writer

NONE == "none"

VARIABLES
    wpc, spc, ppc,      \* program counters
    trans,              \* txValidationTransitions
    durable,            \* the durable ledger state, as a counter
    gen, pubDur,        \* published generation and the durable state it names
    fw, fr,             \* fence writer holder, fence reader set
    lw, lr,             \* ls writer holder, ls reader set
    seq,                \* settled-channel generation
    pseq,               \* seq a pinner saw before its attempt
    snapGen, snapDur,   \* each session's snapshot
    pinGen,             \* generation a pinner pinned
    rounds              \* rounds left per writer

vars == <<wpc, spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
          pseq, snapGen, snapDur, pinGen, rounds>>

Has(m) == m \in Mut

\* ---- writers: Begin, commit, publish (ls and fence), finish ----
\* pc: Idle, Begin, Commit, P1, P2, Finish0, Finish, Notify, Done
\* P1 takes the first publish lock, P2 the second and publishes.
FenceWaiters == {w \in Writers :
    wpc[w] \in {"Begin", "Finish", "Finish0"} \cup
        (IF Order = "LsFirst" THEN {"P2"} ELSE {"P1"})}
LsWaiters == {w \in Writers :
    wpc[w] \in (IF Order = "LsFirst" THEN {"P1"} ELSE {"P2"})}

FenceFree == fw = NONE /\ fr = {}
LsFree == lw = NONE /\ lr = {}
\* a blocked Lock call stops new RLock calls (Go's sync.RWMutex)
CanRLock == fw = NONE /\ FenceWaiters = {}
CanLsRLock == lw = NONE /\ LsWaiters = {}

AfterCommit == IF Has("EndBeforePublish") THEN "Finish0" ELSE "P1"
Idle(w) == IF rounds[w] > 0 THEN "Idle" ELSE "Done"

WStart(w) ==
    /\ wpc[w] = "Idle" /\ rounds[w] > 0
    /\ wpc' = [wpc EXCEPT ![w] = IF w \in BareWriters THEN "P1" ELSE "Begin"]
    /\ rounds' = [rounds EXCEPT ![w] = @ - 1]
    /\ UNCHANGED <<spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen>>

\* Lock, add, unlock: nothing intervenes, so one action
WBegin(w) ==
    /\ wpc[w] = "Begin"
    /\ Has("BeginWithoutFence") \/ FenceFree
    /\ trans' = trans + 1
    /\ wpc' = [wpc EXCEPT ![w] = "Commit"]
    /\ UNCHANGED <<spc, ppc, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

WCommit(w) ==
    /\ wpc[w] = "Commit"
    /\ durable' = durable + 1
    /\ wpc' = [wpc EXCEPT ![w] = AfterCommit]
    /\ UNCHANGED <<spc, ppc, trans, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the first publish lock: ls (LsFirst) or the fence (FenceFirst)
WP1(w) ==
    /\ wpc[w] = "P1"
    /\ IF Order = "LsFirst"
         THEN /\ LsFree /\ lw' = w /\ UNCHANGED fw
         ELSE /\ FenceFree /\ fw' = w /\ UNCHANGED lw
    /\ wpc' = [wpc EXCEPT ![w] = "P2"]
    /\ UNCHANGED <<spc, ppc, trans, durable, gen, pubDur, fr, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the second lock, then publish both snapshots, notify, release both
WP2(w) ==
    /\ wpc[w] = "P2"
    /\ IF Order = "LsFirst"
         THEN (Has("PublishWithoutFence") \/ FenceFree)
         ELSE LsFree
    /\ lw' = NONE /\ fw' = NONE
    /\ gen' = gen + 1
    /\ pubDur' = durable
    /\ seq' = seq + 1
    /\ wpc' = [wpc EXCEPT ![w] =
                  IF w \in BareWriters \/ Has("EndBeforePublish") THEN "Notify"
                  ELSE IF Has("NotifyEarly") THEN "Notify" ELSE "Finish"]
    /\ UNCHANGED <<spc, ppc, trans, durable, fr, lr, pseq, snapGen, snapDur,
                   pinGen, rounds>>

\* finish: lock, add -1, unlock
WFinish(w) ==
    /\ wpc[w] \in {"Finish", "Finish0"}
    /\ Has("FinishWithoutFence") \/ FenceFree
    /\ trans' = trans - 1
    /\ wpc' = [wpc EXCEPT ![w] =
                  IF wpc[w] = "Finish0" THEN "P1"
                  ELSE IF Has("NotifyEarly") THEN Idle(w) ELSE "Notify"]
    /\ UNCHANGED <<spc, ppc, durable, gen, pubDur, fw, fr, lw, lr, seq, pseq,
                   snapGen, snapDur, pinGen, rounds>>

\* notifyTxValidationSettled. Correct: after the change it reports.
\* NotifyEarly: before the finish's decrement.
WNotify(w) ==
    /\ wpc[w] = "Notify"
    /\ seq' = seq + 1
    /\ wpc' = [wpc EXCEPT ![w] =
                  IF Has("NotifyEarly") /\ ~Has("EndBeforePublish")
                    THEN "Finish" ELSE Idle(w)]
    /\ UNCHANGED <<spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* ---- validation sessions ----
\* pc: Snap, Lock, Check, Mut, Done, Stale
SSnap(s) ==
    /\ spc[s] = "Snap"
    /\ snapGen' = [snapGen EXCEPT ![s] = gen]
    /\ snapDur' = [snapDur EXCEPT ![s] = pubDur]
    /\ spc' = [spc EXCEPT ![s] = IF Has("NoFence") THEN "Check" ELSE "Lock"]
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, pinGen, rounds>>

SLock(s) ==
    /\ spc[s] = "Lock"
    /\ CanRLock
    /\ fr' = fr \cup {s}
    /\ spc' = [spc EXCEPT ![s] = IF Has("SessionTakesLs") THEN "LockLs" ELSE "Check"]
    /\ UNCHANGED lr
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, lw, seq, 
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* bug: the session also takes the ls read lock while holding the fence
SLockLs(s) ==
    /\ spc[s] = "LockLs"
    /\ CanLsRLock
    /\ lr' = lr \cup {s}
    /\ spc' = [spc EXCEPT ![s] = "Check"]
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

SCheck(s) ==
    /\ spc[s] = "Check"
    /\ LET current == trans = 0 /\ gen = snapGen[s]
       IN IF Has("NoCheck") \/ current
            THEN spc' = [spc EXCEPT ![s] = "Mut"]
            ELSE spc' = [spc EXCEPT ![s] = "Stale"]
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the mutation, then release (commit() runs under the R lock)
SMut(s) ==
    /\ spc[s] = "Mut"
    /\ spc' = [spc EXCEPT ![s] = "Done"]
    /\ fr' = fr \ {s}
    /\ lr' = lr \ {s}
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, lw, seq, 
                   pseq, snapGen, snapDur, pinGen, rounds>>

SStale(s) ==
    /\ spc[s] = "Stale"
    /\ spc' = [spc EXCEPT ![s] = "Done"]
    /\ fr' = fr \ {s}
    /\ lr' = lr \ {s}
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, lw, seq, 
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* In English: Repin waits through Generations.AwaitSettled(ctx) (the P5
\* design, DESIGN-header.md 4.1) instead of selecting on a channel it took
\* before its pin attempt. AwaitSettled takes the channel itself, after the
\* failed attempt, so it must re-read the generation after taking it: a
\* transition that settled in between closed an older channel. ctx only adds
\* an exit and is not modelled.
\* Literally: Awaits holds when Mut has Await or AwaitNoRecheck.
Awaits == Has("Await") \/ Has("AwaitNoRecheck")

\* ---- header pinners (pinSettledHeaderAdmission) ----
\* pc: Try, [Await, Check], Wait, Held, Later, Done
\* A pinner reads the current generation (0 while a transition runs), and
\* tries to pin it; on failure it waits for the settled channel it obtained
\* before the attempt.
PTry(p) ==
    /\ ppc[p] = "Try"
    /\ IF trans = 0
         THEN \* a current generation exists: R-lock, re-check, hold
              /\ CanRLock
              /\ pinGen' = [pinGen EXCEPT ![p] = gen]
              /\ fr' = fr \cup {p}
              /\ ppc' = [ppc EXCEPT ![p] = "Held"]
              /\ UNCHANGED <<pseq>>
         ELSE IF Awaits
           THEN /\ ppc' = [ppc EXCEPT ![p] = "Await"]
                /\ UNCHANGED <<pseq, pinGen, fr>>
           ELSE /\ pseq' = [pseq EXCEPT ![p] = seq]
                /\ ppc' = [ppc EXCEPT ![p] = "Wait"]
                /\ UNCHANGED <<pinGen, fr>>
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, lw, lr, seq,
                   snapGen, snapDur, rounds>>

\* In English: AwaitSettled takes the current settled channel.
\* Literally: the pinner records seq and goes to re-check the generation;
\* under AwaitNoRecheck it goes straight to the wait.
PAwait(p) ==
    /\ ppc[p] = "Await"
    /\ pseq' = [pseq EXCEPT ![p] = seq]
    /\ ppc' = [ppc EXCEPT ![p] = IF Has("AwaitNoRecheck") THEN "Wait" ELSE "Check"]
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   snapGen, snapDur, pinGen, rounds>>

\* In English: AwaitSettled returns at once if a generation is current now
\* (Now() is not 0), else waits on the channel it took.
\* Literally: with no transition open the pinner retries its pin, else it
\* waits.
PCheck(p) ==
    /\ ppc[p] = "Check"
    /\ ppc' = [ppc EXCEPT ![p] = IF trans = 0 THEN "Try" ELSE "Wait"]
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the settled channel closes: a new generation of seq
PWake(p) ==
    /\ ppc[p] = "Wait"
    /\ seq # pseq[p]
    /\ ppc' = [ppc EXCEPT ![p] = "Try"]
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the queue mutation under the pin, then either release or (bug) a later
\* ledger read while the pin is still held
PHeld(p) ==
    /\ ppc[p] = "Held"
    /\ IF Has("PinnerReadsLs")
         THEN /\ ppc' = [ppc EXCEPT ![p] = "Later"]
              /\ UNCHANGED fr
         ELSE /\ ppc' = [ppc EXCEPT ![p] = "Done"]
              /\ fr' = fr \ {p}
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

PLater(p) ==
    /\ ppc[p] = "Later"
    /\ CanLsRLock
    /\ ppc' = [ppc EXCEPT ![p] = "Done"]
    /\ fr' = fr \ {p}
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

Terminated ==
    /\ \A w \in Writers : wpc[w] = "Done"
    /\ \A s \in Sessions : spc[s] = "Done"
    /\ \A p \in Pinners : ppc[p] = "Done"
    /\ UNCHANGED vars

Init ==
    /\ wpc = [w \in Writers |-> "Idle"]
    /\ spc = [s \in Sessions |-> "Snap"]
    /\ ppc = [p \in Pinners |-> "Try"]
    /\ trans = 0 /\ durable = 0 /\ gen = 1 /\ pubDur = 0
    /\ fw = NONE /\ fr = {} /\ lw = NONE /\ lr = {}
    /\ seq = 0
    /\ pseq = [p \in Pinners |-> 0]
    /\ snapGen = [s \in Sessions |-> 0] /\ snapDur = [s \in Sessions |-> 0]
    /\ pinGen = [p \in Pinners |-> 0]
    /\ rounds = [w \in Writers |-> Rounds]

Next ==
    \/ \E w \in Writers : WStart(w) \/ WBegin(w) \/ WCommit(w) \/ WP1(w)
                          \/ WP2(w) \/ WFinish(w) \/ WNotify(w)
    \/ \E s \in Sessions : SSnap(s) \/ SLock(s) \/ SLockLs(s) \/ SCheck(s) \/ SMut(s)
                           \/ SStale(s)
    \/ \E p \in Pinners : PTry(p) \/ PAwait(p) \/ PCheck(p) \/ PWake(p) \/ PHeld(p)
                          \/ PLater(p)
    \/ Terminated

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Next)

\* ---------------------------- properties ----------------------------

TypeOK ==
    /\ trans \in Nat /\ durable \in Nat /\ gen \in Nat /\ pubDur \in Nat
    /\ fr \subseteq (Sessions \cup Pinners)

\* In English: when a session mutates, the state it validated against is still
\* the published, durable one and no transition is in flight.
\* Literally: at the mutation step, its snapshot generation is the published
\* one, no Begin/finish bracket is open, and the durable state equals what
\* the snapshot named.
SessionCommitsCurrent ==
    \A s \in Sessions : spc[s] = "Mut" =>
        /\ snapGen[s] = gen
        /\ snapDur[s] = durable
        /\ trans = 0

\* In English: a pin keeps the generation it pinned for as long as it is held.
PinStable ==
    \A p \in Pinners : ppc[p] \in {"Held", "Later"} =>
        /\ pinGen[p] = gen
        /\ trans = 0

\* In English: with no transition open, the published state is the durable
\* state (publication happens before finish).
IdleConsistent ==
    trans = 0 => pubDur = durable

\* In English: a waiter that went to sleep after the last change settled
\* is woken: there is no stranded waiter in a settled state.
\* Literally: when no writer is mid-transition (all Idle/Done, or about to
\* notify), every waiting pinner has seen an older seq than the current one.
NoStrandedWaiter ==
    ((\A w \in Writers : wpc[w] \in {"Idle", "Done"})
       /\ trans = 0) =>
        \A p \in Pinners : ppc[p] = "Wait" => seq # pseq[p]

\* In English: a lock is taken only while its holders agree.
FenceExclusive == fw # NONE => fr = {}

PinEventuallyHeld ==
    \A p \in Pinners : <>(ppc[p] \in {"Held", "Later", "Done"})

\* Writers are interchangeable only when none is bare.
Perms == (IF BareWriters = {} THEN Permutations(Writers) ELSE {})
         \cup Permutations(Sessions) \cup Permutations(Pinners)

=============================================================================
