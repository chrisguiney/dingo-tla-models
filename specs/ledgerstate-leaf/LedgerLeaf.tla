---------------------------- MODULE LedgerLeaf ----------------------------
(***************************************************************************)
(* The publication fence of Dingo's ledger: txValidationCommitMutex and    *)
(* txValidationTransitions against snapshot publication, transaction       *)
(* validation sessions and header crypto-generation pins. One spec checks  *)
(* the code at 9c3aae104 (Owner = "ledger", Order = "LsFirst") and the     *)
(* refactor plan's placement (Owner = "gate": the fence moves into         *)
(* txcheck.Gate and tip.Store.Publish calls it).                           *)
(*                                                                         *)
(* Pin (T13): the production code this module stands for is now dingo's    *)
(* ledgerstate-writer commit e3846ec09 (R8), where the fence of [F1]-[F6]  *)
(* has moved into tip.Shell. The configs with Owner = "gate" describe it;  *)
(* the configs with Owner = "ledger" keep describing 9c3aae104, which no   *)
(* production code runs any more (kept as the history the Bug configs      *)
(* name). Where each [F] item lives at e3846ec09:                          *)
(*   [F1] the RWMutex and the counter: tip.Shell state, no ledger field    *)
(*   [F2] ledger/tip_transition.go 21-27 beginTxValidationTransition, which*)
(*        calls ledger/internal/tip/shell.go StartTransition 201; callers  *)
(*        state.go 4889 (peer and recovery rollback), 8869 (rollover),     *)
(*        9456 (chunk apply)                                               *)
(*   [F3] state.go 2562 publishSnapshotsLocked, which calls                *)
(*        tip.Shell.StartPublish (state.go 2600; shell.go 223)             *)
(*   [F4] the session's commit check: the shell's commit gate, not a       *)
(*        mutex in state.go                                                *)
(*   [F5] chainsync.go 5863 PinHeaderCryptoVerificationGeneration, 5904    *)
(*        addChainsyncHeaderPinned, which call tip.Shell.StartPin (182);   *)
(*        header_admission_settle.go 36 pinSettledHeaderAdmission, 124     *)
(*        pinHeaderVerdict                                                 *)
(*   [F6] tip_transition.go 31-42 txValidationSettledChan, which returns   *)
(*        tip.Shell.Settled()                                              *)
(*   [F7] verify_header.go 575 withStableHeaderVerificationContext         *)
(* The line numbers of the [F1]-[F7] list below are those of 9c3aae104.    *)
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
(*                                                                         *)
(* Fold (added at 9963ede29, ledger/internal/tip/fence.go and              *)
(* generations.go; DESIGN-tip-machine.md decision 8, section 2 M3):        *)
(*   "fence"  the spec above, unchanged.                                   *)
(*   "refuse" tip.Fence becomes a reader machine: pins are a count, every  *)
(*            machine input is one action, a writer that meets pins is     *)
(*            parked and counted in before its wake, a queued writer holds *)
(*            back new pins, and a pin request that is held back fails at  *)
(*            once.                                                        *)
(*   "park"   the same, but a held-back request waits and re-checks its   *)
(*            generation on wake, as Fence.Hold does (RLock, then current).*)
(* Fold actions are the F* definitions below; each cites its Go source.    *)
(*                                                                         *)
(* Wake (added at e6f96e352, ledger/internal/tip/shell.go apply 301, eval  *)
(* 314, broadcast 341, swap 346, pending 356, awaitWriter 367):            *)
(*   "hold"      (Mut without "Broadcast") the wake of a parked writer and *)
(*               the settle swap are part of the step that causes them;    *)
(*               each waiter is woken by a condition on the machine.       *)
(*   "broadcast" (Mut has "Broadcast") the protocol of shell.go: the input *)
(*               step only steps the machine; a SEPARATE shell step per    *)
(*               emitted wake effect swaps the channel (closing the old    *)
(*               one); a parked writer rechecks the machine and takes the  *)
(*               current channel in ONE step, then sleeps until it closes. *)
(*               Mutations WakeTakeLate, WakeBeforeGrant, WakeDropped (changed),  *)
(*               SettleDropped (the settle channel).                       *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets, Sequences, TLC

CONSTANTS
    Owner,          \* "ledger" (9c3aae104) | "gate" (plan)
    Order,          \* "LsFirst": publisher takes ls then fence; "FenceFirst": fence then ls
    Mut,            \* set of mutations, each backing a *Bug.cfg, and the Await variant
    Fold,           \* "fence" (today: RWMutex fence) | "refuse" | "park" (pin counter in a machine)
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
    rounds,             \* rounds left per writer
    pins,               \* Fold only: pins held (the machine's count)
    pub,                \* Fold only: the writer whose publish is admitted, or NONE
    queue,              \* Fold only: writers parked on a Park effect, in order
    want,               \* Fold only: the generation a pinner asked to pin
    act,                \* the step taken, for trace export (write-only: see vw)
    wk                  \* Wake = "broadcast" only: the channel protocol (WkInit)

\* The machine's variables; constant when Fold = "fence".
fv == <<pins, pub, queue, want>>

vars == <<wpc, spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
          pseq, snapGen, snapDur, pinGen, rounds, pins, pub, queue, want, act>>

\* In English: everything but act and wk. act is written by every step and read
\* by no action and no property.
\* Literally: the tuple of every variable except act and wk.
nv == <<wpc, spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
        pseq, snapGen, snapDur, pinGen, rounds, pins, pub, queue, want>>

\* In English: the part of a state TLC fingerprints (the VIEW): everything but
\* act. A VIEW without act merges only states that behave identically: the
\* counts of distinct states do not change, and the trace exporter still sees
\* act on the states it prints. wk is in it: it is read by the wake steps, so
\* two states that differ in wk are different states.
\* Literally: nv and wk. A VIEW is the part of a state TLC fingerprints; two
\* states with the same view count as one.
vw == <<nv, wk>>

\* vars and the wake variable. Specs and fairness use this subscript.
allv == <<vars, wk>>

Has(m) == m \in Mut

\* In English: a step the coordinator never sees, made by process p.
\* Literally: a record with the step's name and the process.
Sh(n, p) == [shell |-> n, by |-> ToString(p)]

\* In English: a step of the Go shell itself (the channel swaps of the wake
\* protocol), made by no writer, session or pinner.
\* Literally: a record with the step's name and the fixed string "shell"; a
\* string, not a model value, so symmetry does not rewrite it.
Shell(n) == [shell |-> n, by |-> "shell"]

\* ---- Wake = "broadcast": see the section before Terminated ----
Bc == Has("Broadcast")
Wake == IF Bc THEN "broadcast" ELSE "hold"

WkInit == [st |-> [w \in Writers |-> "none"], cb |-> 0, sb |-> 0, tk |-> 0]

Parked(w) == wpc[w] \in {"ParkB", "ParkP"}
Woken(w) == wpc[w] \in {"WokenB", "WokenP"}

\* In English: the settle channel's generation after an input that emitted a
\* Settle effect. Under "hold" the input bumps it; under "broadcast" only the
\* shell's later swap (BSwapS) does.
SeqAfter == IF Bc THEN seq ELSE seq + 1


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
    /\ UNCHANGED <<fv, spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen>>

\* Lock, add, unlock: nothing intervenes, so one action
WBegin(w) ==
    /\ Fold = "fence"
    /\ wpc[w] = "Begin"
    /\ Has("BeginWithoutFence") \/ FenceFree
    /\ trans' = trans + 1
    /\ wpc' = [wpc EXCEPT ![w] = "Commit"]
    /\ UNCHANGED <<fv, spc, ppc, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

WCommit(w) ==
    /\ wpc[w] = "Commit"
    /\ durable' = durable + 1
    /\ wpc' = [wpc EXCEPT ![w] = AfterCommit]
    /\ UNCHANGED <<fv, spc, ppc, trans, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the first publish lock: ls (LsFirst) or the fence (FenceFirst)
WP1(w) ==
    /\ wpc[w] = "P1"
    /\ IF Order = "LsFirst"
         THEN /\ LsFree /\ lw' = w /\ UNCHANGED fw
         ELSE /\ FenceFree /\ fw' = w /\ UNCHANGED lw
    /\ wpc' = [wpc EXCEPT ![w] = "P2"]
    /\ UNCHANGED <<fv, spc, ppc, trans, durable, gen, pubDur, fr, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the second lock, then publish both snapshots, notify, release both
WP2(w) ==
    /\ Fold = "fence"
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
    /\ UNCHANGED <<fv, spc, ppc, trans, durable, fr, lr, pseq, snapGen, snapDur,
                   pinGen, rounds>>

\* finish: lock, add -1, unlock
WFinish(w) ==
    /\ wpc[w] \in {"Finish", "Finish0"}
    /\ Has("FinishWithoutFence") \/ FenceFree
    /\ trans' = trans - 1
    /\ wpc' = [wpc EXCEPT ![w] =
                  IF wpc[w] = "Finish0" THEN "P1"
                  ELSE IF Has("NotifyEarly") THEN Idle(w) ELSE "Notify"]
    /\ UNCHANGED <<fv, spc, ppc, durable, gen, pubDur, fw, fr, lw, lr, seq, pseq,
                   snapGen, snapDur, pinGen, rounds>>

\* notifyTxValidationSettled. Correct: after the change it reports.
\* NotifyEarly: before the finish's decrement.
WNotify(w) ==
    /\ wpc[w] = "Notify"
    /\ seq' = SeqAfter
    /\ wpc' = [wpc EXCEPT ![w] =
                  IF Has("NotifyEarly") /\ ~Has("EndBeforePublish")
                    THEN "Finish" ELSE Idle(w)]
    /\ UNCHANGED <<fv, spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* ---- validation sessions ----
\* pc: Snap, Lock, Check, Mut, Done, Stale
SSnap(s) ==
    /\ spc[s] = "Snap"
    /\ snapGen' = [snapGen EXCEPT ![s] = gen]
    /\ snapDur' = [snapDur EXCEPT ![s] = pubDur]
    /\ spc' = [spc EXCEPT ![s] = IF Has("NoFence") THEN "Check" ELSE "Lock"]
    /\ UNCHANGED <<fv, wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, pinGen, rounds>>

SLock(s) ==
    /\ Fold = "fence"
    /\ spc[s] = "Lock"
    /\ CanRLock
    /\ fr' = fr \cup {s}
    /\ spc' = [spc EXCEPT ![s] = IF Has("SessionTakesLs") THEN "LockLs" ELSE "Check"]
    /\ UNCHANGED lr
    /\ UNCHANGED <<fv, wpc, ppc, trans, durable, gen, pubDur, fw, lw, seq, 
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* bug: the session also takes the ls read lock while holding the fence
SLockLs(s) ==
    /\ spc[s] = "LockLs"
    /\ CanLsRLock
    /\ lr' = lr \cup {s}
    /\ spc' = [spc EXCEPT ![s] = "Check"]
    /\ UNCHANGED <<fv, wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

SCheck(s) ==
    /\ spc[s] = "Check"
    /\ LET current == trans = 0 /\ gen = snapGen[s]
       IN IF Has("NoCheck") \/ current
            THEN spc' = [spc EXCEPT ![s] = "Mut"]
            ELSE spc' = [spc EXCEPT ![s] = "Stale"]
    /\ UNCHANGED <<fv, wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the mutation, then release (commit() runs under the R lock)
SMut(s) ==
    /\ Fold = "fence"
    /\ spc[s] = "Mut"
    /\ spc' = [spc EXCEPT ![s] = "Done"]
    /\ fr' = fr \ {s}
    /\ lr' = lr \ {s}
    /\ UNCHANGED <<fv, wpc, ppc, trans, durable, gen, pubDur, fw, lw, seq, 
                   pseq, snapGen, snapDur, pinGen, rounds>>

SStale(s) ==
    /\ spc[s] = "Stale"
    /\ spc' = [spc EXCEPT ![s] = "Done"]
    /\ fr' = fr \ {s}
    /\ lr' = lr \ {s}
    /\ UNCHANGED <<fv, wpc, ppc, trans, durable, gen, pubDur, fw, lw, seq, 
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
    /\ Fold = "fence"
    /\ ppc[p] = "Try"
    /\ IF trans = 0
         THEN \* a current generation exists: R-lock, re-check, hold
              /\ CanRLock
              /\ pinGen' = [pinGen EXCEPT ![p] = gen]
              /\ fr' = fr \cup {p}
              /\ ppc' = [ppc EXCEPT ![p] = "Held"]
              /\ UNCHANGED <<fv, pseq>>
         ELSE IF Awaits
           THEN /\ ppc' = [ppc EXCEPT ![p] = "Await"]
                /\ UNCHANGED <<fv, pseq, pinGen, fr>>
           ELSE /\ pseq' = [pseq EXCEPT ![p] = seq]
                /\ ppc' = [ppc EXCEPT ![p] = "Wait"]
                /\ UNCHANGED <<fv, pinGen, fr>>
    /\ UNCHANGED <<fv, wpc, spc, trans, durable, gen, pubDur, fw, lw, lr, seq,
                   snapGen, snapDur, rounds>>

\* In English: AwaitSettled takes the current settled channel.
\* Literally: the pinner records seq and goes to re-check the generation;
\* under AwaitNoRecheck it goes straight to the wait.
PAwait(p) ==
    /\ ppc[p] = "Await"
    /\ pseq' = [pseq EXCEPT ![p] = seq]
    /\ ppc' = [ppc EXCEPT ![p] = IF Has("AwaitNoRecheck") THEN "Wait" ELSE "Check"]
    /\ UNCHANGED <<fv, wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   snapGen, snapDur, pinGen, rounds>>

\* In English: AwaitSettled returns at once if a generation is current now
\* (Now() is not 0), else waits on the channel it took.
\* Literally: with no transition open the pinner retries its pin, else it
\* waits.
PCheck(p) ==
    /\ ppc[p] = "Check"
    /\ ppc' = [ppc EXCEPT ![p] = IF trans = 0 THEN "Try" ELSE "Wait"]
    /\ UNCHANGED <<fv, wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the settled channel closes: a new generation of seq
PWake(p) ==
    /\ ppc[p] = "Wait"
    /\ seq # pseq[p]
    /\ ppc' = [ppc EXCEPT ![p] = "Try"]
    /\ UNCHANGED <<fv, wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* the queue mutation under the pin, then either release or (bug) a later
\* ledger read while the pin is still held
PHeld(p) ==
    /\ Fold = "fence"
    /\ ppc[p] = "Held"
    /\ IF Has("PinnerReadsLs")
         THEN /\ ppc' = [ppc EXCEPT ![p] = "Later"]
              /\ UNCHANGED fr
         ELSE /\ ppc' = [ppc EXCEPT ![p] = "Done"]
              /\ fr' = fr \ {p}
    /\ UNCHANGED <<fv, wpc, spc, trans, durable, gen, pubDur, fw, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

PLater(p) ==
    /\ Fold = "fence"
    /\ ppc[p] = "Later"
    /\ CanLsRLock
    /\ ppc' = [ppc EXCEPT ![p] = "Done"]
    /\ fr' = fr \ {p}
    /\ UNCHANGED <<fv, wpc, spc, trans, durable, gen, pubDur, fw, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds>>

\* ======================================================================
\* The fold (Fold = "refuse" | "park"): tip.Fence becomes a reader machine.
\* Dingo 9963ede29 (ledger/internal/tip): fence.go and generations.go are the
\* "fence" side; the machine is DESIGN-tip-machine.md section 2 (M3) with
\* decision 8 (option b). The shell's mutex is held for one apply, so every
\* machine input is ONE action here; the lock is not modelled. State:
\* pins (a count), pub (an admitted publish), queue (parked writers). Effects:
\* Park (the shell blocks the caller on a channel after unlocking) and Wake
\* (a separate step: the machine has already counted the waiter in).
\* Writers: Begin and Publish wait for no pins; Finish waits for nothing (no
\* pin can be held while a transition is open). Writer preference: a queued
\* writer holds back new pins. Only Order = "LsFirst" is modelled.
\* ======================================================================

\* NoStands (mutation, refuse and park): Pin grants without the generation
\* check, so a reader pins or commits against a generation that is gone.
\* In English: a pin request is held back by a queued writer (writer
\* preference) or an admitted publish; NoWriterPref drops the queue test,
\* ParkOnPins (park only) holds a reader back for any held pin.
\* Literally: HeldBack is the machine's answer to Pin before it looks at the
\* generation.
HeldBack ==
    \/ (queue # <<>> /\ ~Has("NoWriterPref"))
    \/ pub # NONE
    \/ (Has("ParkOnPins") /\ pins > 0)

\* In English: Pin(generation) only succeeds while the generation stands.
\* Literally: no transition open and the published generation is g.
Stands(g) == trans = 0 /\ gen = g

\* In English: when the last pin leaves (or a publish ends) the machine
\* counts the waiting writers in before waking them: a Begin adds its
\* transition, a Publish is admitted. Adm is the last-pin case. HeadOnly (the
\* mutation) counts in only the head, which strands a second parked Begin.
\* Literally: LeadB is how many writers at the head of the queue wait for
\* Begin (a count of the prefixes that are all ParkB). Begins are admitted
\* together, since a counted-in Begin takes nothing exclusive; the first
\* waiting Publish after them is admitted too, and the drain stops there
\* (an admitted publish is exclusive). Taken(a) is how many leave the queue.
LeadB == IF Has("HeadOnly")
           THEN (IF queue # <<>> /\ wpc[queue[1]] = "ParkB" THEN 1 ELSE 0)
           ELSE Cardinality({i \in 1..Len(queue) :
                               \A j \in 1..i : wpc[queue[j]] = "ParkB"})
PubNext == /\ LeadB < Len(queue) /\ wpc[queue[LeadB + 1]] = "ParkP"
           /\ (~Has("HeadOnly") \/ LeadB = 0)
Adm == pins = 1 /\ queue # <<>> /\ ~Has("UnpinNoAdmit")
Taken(a) == IF a THEN LeadB + (IF PubNext THEN 1 ELSE 0) ELSE 0
TransAfter(a) == IF a THEN trans + LeadB ELSE trans
PubAfter(a) == IF a /\ PubNext THEN queue[LeadB + 1] ELSE pub
QueueAfter(a) == SubSeq(queue, Taken(a) + 1, Len(queue))
WpcAfter(a, base) ==
    [w \in Writers |->
        IF \E i \in 1..Taken(a) : queue[i] = w
          THEN (IF wpc[w] = "ParkB" THEN "WokenB" ELSE "WokenP")
          ELSE base[w]]

\* Unpin: one apply. NotifyUnderLock: the wake needs the write side, so an
\* unpin with a writer queued waits until it is the only pin.
UnpinOK == ~Has("NotifyUnderLock") \/ queue = <<>> \/ pins = 1
UnpinFx ==
    /\ UnpinOK
    /\ pins' = IF Has("LeakPin") THEN pins ELSE pins - 1
    /\ queue' = QueueAfter(Adm)
    /\ trans' = TransAfter(Adm)
    /\ pub' = PubAfter(Adm)
    /\ wpc' = WpcAfter(Adm, wpc)

\* ---- writers (fence.go Begin 75, Publish 98) ----
\* Begin: admitted at once when no pin, no admitted publish and nobody queued
\* (FIFO); otherwise Park. BeginUnderPin: ignores pins.
FBegin(w) ==
    /\ Fold # "fence" /\ wpc[w] = "Begin"
    /\ IF (pins = 0 \/ Has("BeginUnderPin")) /\ pub = NONE /\ queue = <<>>
         THEN /\ trans' = trans + 1
              /\ wpc' = [wpc EXCEPT ![w] = "Commit"]
              /\ UNCHANGED queue
         ELSE /\ queue' = Append(queue, w)
              /\ wpc' = [wpc EXCEPT ![w] = "ParkB"]
              /\ UNCHANGED trans
    /\ UNCHANGED <<spc, ppc, durable, gen, pubDur, fw, fr, lw, lr, seq, pseq,
                   snapGen, snapDur, pinGen, rounds, pins, pub, want>>

\* Publish input: admitted (pub set) or Park. PubUnderPin: ignores pins.
FPub(w) ==
    /\ Fold # "fence" /\ wpc[w] = "P2"
    /\ IF (pins = 0 \/ Has("PubUnderPin")) /\ pub = NONE /\ queue = <<>>
         THEN /\ pub' = w
              /\ wpc' = [wpc EXCEPT ![w] = "PubStore"]
              /\ UNCHANGED queue
         ELSE /\ queue' = Append(queue, w)
              /\ wpc' = [wpc EXCEPT ![w] = "ParkP"]
              /\ UNCHANGED pub
    /\ UNCHANGED <<spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds, pins, want>>

\* The shell stores both snapshots and feeds Published; the publish ends, the
\* ls lock is released, the settle channel is swapped, the next writer is
\* counted in.
FPubStore(w) ==
    /\ Fold # "fence" /\ wpc[w] = "PubStore"
    /\ LET a == pins = 0 /\ queue # <<>>
       IN /\ queue' = QueueAfter(a)
          /\ trans' = TransAfter(a)
          /\ pub' = IF a /\ PubNext THEN queue[LeadB + 1] ELSE NONE
          /\ wpc' = WpcAfter(a, [wpc EXCEPT ![w] =
                IF w \in BareWriters \/ Has("EndBeforePublish")
                  THEN "Notify" ELSE "Finish"])
    /\ gen' = gen + 1
    /\ pubDur' = durable
    /\ seq' = SeqAfter
    /\ lw' = NONE
    /\ UNCHANGED <<spc, ppc, durable, fw, fr, lr, pseq, snapGen, snapDur,
                   pinGen, rounds, pins, want>>

\* Wake: the shell unblocks a writer the machine already counted in.
FWake(w) ==
    /\ Fold # "fence" /\ wpc[w] \in {"WokenB", "WokenP"}
    /\ (~Bc \/ wk.st[w] \in {"none", "closed"})   \* not asleep on an open channel
    /\ wpc' = [wpc EXCEPT ![w] = IF @ = "WokenB" THEN "Commit" ELSE "PubStore"]
    /\ UNCHANGED <<spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds, pins, pub, queue, want>>

\* ---- validation sessions: IfCurrent as Pin, mutate, Unpin ----
\* Refuse: a held-back request is stale at once. Park: it waits for the
\* machine to open, then re-checks.
FSPin(s) ==
    /\ Fold # "fence" /\ spc[s] = "Lock"
    /\ IF HeldBack
         THEN /\ spc' = [spc EXCEPT ![s] = IF Fold = "park" THEN "Parked" ELSE "Stale"]
              /\ UNCHANGED pins
         ELSE IF Has("NoStands") \/ Stands(snapGen[s])
                THEN /\ spc' = [spc EXCEPT ![s] = "Mut"] /\ pins' = pins + 1
                ELSE /\ spc' = [spc EXCEPT ![s] = "Stale"] /\ UNCHANGED pins
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds, pub, queue, want>>

\* Wake of a parked session: re-check the generation. NoRecheck admits it.
FSWake(s) ==
    /\ Fold = "park" /\ spc[s] = "Parked" /\ ~HeldBack
    /\ IF Has("NoRecheck") \/ Stands(snapGen[s])
         THEN /\ spc' = [spc EXCEPT ![s] = "Mut"] /\ pins' = pins + 1
         ELSE /\ spc' = [spc EXCEPT ![s] = "Stale"] /\ UNCHANGED pins
    /\ UNCHANGED <<wpc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, pinGen, rounds, pub, queue, want>>

\* the mutation, then Unpin (the commit runs under the pin)
FSMut(s) ==
    /\ Fold # "fence" /\ spc[s] = "Mut"
    /\ spc' = [spc EXCEPT ![s] = "Done"]
    /\ UnpinFx
    /\ UNCHANGED <<ppc, durable, gen, pubDur, fw, fr, lw, lr, seq, pseq,
                   snapGen, snapDur, pinGen, rounds, want>>

\* ---- header pinners (generations.go Pin 86, AwaitSettled 133) ----
\* Try: read the standing generation (want) and the settle sequence; with no
\* generation, wait for a settle. Req: the Pin(want) input.
FPTry(p) ==
    /\ Fold # "fence" /\ ppc[p] = "Try"
    /\ pseq' = [pseq EXCEPT ![p] = seq]
    /\ IF trans = 0
         THEN /\ want' = [want EXCEPT ![p] = gen]
              /\ ppc' = [ppc EXCEPT ![p] = "Req"]
         ELSE /\ ppc' = [ppc EXCEPT ![p] = "Wait"]
              /\ UNCHANGED want
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   snapGen, snapDur, pinGen, rounds, pins, pub, queue>>

FPReq(p) ==
    /\ Fold # "fence" /\ ppc[p] = "Req"
    /\ IF HeldBack
         THEN /\ ppc' = [ppc EXCEPT ![p] = IF Fold = "park" THEN "Parked" ELSE "Wait"]
              /\ UNCHANGED <<pins, pinGen>>
         ELSE IF Has("NoStands") \/ Stands(want[p])
                THEN /\ ppc' = [ppc EXCEPT ![p] = "Held"] /\ pins' = pins + 1
                     /\ pinGen' = [pinGen EXCEPT ![p] = want[p]]
                ELSE /\ ppc' = [ppc EXCEPT ![p] = "Wait"]
                     /\ UNCHANGED <<pins, pinGen>>
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, rounds, pub, queue, want>>

FPWake(p) ==
    /\ Fold = "park" /\ ppc[p] = "Parked" /\ ~HeldBack
    /\ IF Has("NoRecheck") \/ Stands(want[p])
         THEN /\ ppc' = [ppc EXCEPT ![p] = "Held"] /\ pins' = pins + 1
              /\ pinGen' = [pinGen EXCEPT ![p] = want[p]]
         ELSE /\ ppc' = [ppc EXCEPT ![p] = "Wait"]
              /\ UNCHANGED <<pins, pinGen>>
    /\ UNCHANGED <<wpc, spc, trans, durable, gen, pubDur, fw, fr, lw, lr, seq,
                   pseq, snapGen, snapDur, rounds, pub, queue, want>>

\* the queue mutation under the pin, then Unpin (PinnerReadsLs: a ledger read
\* first; PinLoop: the pinner pins again, for the starvation config)
FPHeld(p) ==
    /\ Fold # "fence" /\ ppc[p] = "Held"
    /\ IF Has("PinnerReadsLs")
         THEN /\ ppc' = [ppc EXCEPT ![p] = "Later"]
              /\ UNCHANGED <<pins, queue, trans, pub, wpc>>
         ELSE /\ ppc' = [ppc EXCEPT ![p] = IF Has("PinLoop") THEN "Try" ELSE "Done"]
              /\ UnpinFx
    /\ UNCHANGED <<spc, durable, gen, pubDur, fw, fr, lw, lr, seq, pseq,
                   snapGen, snapDur, pinGen, rounds, want>>

FPLater(p) ==
    /\ Fold # "fence" /\ ppc[p] = "Later" /\ CanLsRLock
    /\ ppc' = [ppc EXCEPT ![p] = "Done"]
    /\ UnpinFx
    /\ UNCHANGED <<spc, durable, gen, pubDur, fw, fr, lw, lr, seq, pseq,
                   snapGen, snapDur, pinGen, rounds, want>>

\* ======================================================================
\* Wake = "broadcast": the shell's wake protocol (tip/shell.go e6f96e352).
\*   apply 301     one lock hold: step the machine, copy the view, no
\*                 channel work. Every F* action above is that hold.
\*   eval 314      after the unlock, per emitted effect: TurnGranted and
\*                 WriterWoken broadcast(&changed); Settle broadcast(&settled).
\*   broadcast 341 swap (a lock hold of its own) then close the old channel.
\*   pending 356   a parked caller: in ONE hold ask the machine whether it
\*                 is admitted; if not, take the current channel.
\*   awaitWriter 367  sleep until that channel closes, then pending again.
\* State, all in wk: st[w] is a parked writer's relation to the channel it
\* last took ("open": asleep on the current channel; "closed": the channel
\* it took was swapped out and closed; "checked": WakeTakeLate only, it
\* rechecked and has not yet taken a channel), cb the changed-swaps the
\* inputs emitted and the shell has not yet done, sb the same for the settle
\* channel, tk WakeBeforeGrant's swaps that ran ahead of a grant. A channel
\* is not numbered: "open" means "the channel that the next swap closes".
\* ======================================================================
\* In English: the writers an input moved from parked to counted in; each is
\* a WriterWoken or TurnGranted effect that eval broadcasts. (Primed: read
\* in the step that does it.)
Granted == {w \in Writers : Parked(w) /\ wpc'[w] \in {"WokenB", "WokenP"}}

\* In English: the writers whose input emitted a Settle effect: the publish
\* store (FPubStore) and the notify step.
Settles == {w \in Writers :
              \/ (wpc[w] = "PubStore" /\ wpc'[w] # "PubStore")
              \/ (wpc[w] = "Notify" /\ wpc'[w] # "Notify")}

\* In English: what every input step adds to the wake state: the effects eval
\* has still to broadcast, and the reset of a writer that returned from its
\* wait. WakeDropped: a grant emits no broadcast. WakeBeforeGrant: the grant
\* needs a swap that ran ahead of it, and emits none after.
\* Literally: wk' is wk with st[w] back to "none" for a writer that left the
\* Woken pc, cb raised by the grants, sb by the settles, and tk lowered by one
\* when a grant used a pre-swap; a grant without a pre-swap is not allowed.
WkTrack ==
    /\ (Bc /\ Has("WakeBeforeGrant") /\ Granted # {}) => wk.tk > 0
    /\ wk' = IF ~Bc THEN wk ELSE
         [st |-> [w \in Writers |->
                    IF Woken(w) /\ ~(wpc'[w] \in {"WokenB", "WokenP"})
                      THEN "none" ELSE wk.st[w]],
          cb |-> wk.cb + (IF Has("WakeDropped") \/ Has("WakeBeforeGrant")
                            THEN 0 ELSE Cardinality(Granted)),
          sb |-> wk.sb + (IF Has("SettleDropped") THEN 0 ELSE Cardinality(Settles)),
          tk |-> IF Has("WakeBeforeGrant") /\ Granted # {}
                   THEN wk.tk - 1 ELSE wk.tk]

CloseOpen == [w \in Writers |-> IF wk.st[w] = "open" THEN "closed" ELSE wk.st[w]]

\* In English: the shell does one pending changed-swap: new channel, old one
\* closed, every writer asleep on it wakes.
BSwapC ==
    /\ Bc /\ wk.cb > 0
    /\ wk' = [wk EXCEPT !.cb = @ - 1, !.st = CloseOpen]
    /\ act' = Shell("SwapChanged")
    /\ UNCHANGED nv

\* In English: the shell does one pending settle swap; a pinner waiting on
\* the old settle channel sees a newer seq.
BSwapS ==
    /\ Bc /\ wk.sb > 0
    /\ seq' = seq + 1
    /\ wk' = [wk EXCEPT !.sb = @ - 1]
    /\ act' = Shell("SwapSettled")
    /\ UNCHANGED <<wpc, spc, ppc, trans, durable, gen, pubDur, fw, fr, lw, lr,
                   pseq, snapGen, snapDur, pinGen, rounds, pins, pub, queue,
                   want>>

\* In English: pending, for a parked writer: ask the machine and, because it
\* is not yet admitted, take the current channel, in one lock hold.
\* WakeTakeLate: the channel is taken in a later hold (WTake).
WRecheck(w) ==
    /\ Bc /\ Parked(w) /\ wk.st[w] \in {"none", "closed"}
    /\ wk' = [wk EXCEPT !.st[w] = IF Has("WakeTakeLate") THEN "checked" ELSE "open"]
    /\ act' = Sh("Pending", w)
    /\ UNCHANGED nv

WTake(w) ==
    /\ Bc /\ wk.st[w] = "checked"
    /\ wk' = [wk EXCEPT !.st[w] = "open"]
    /\ act' = Sh("TakeChannel", w)
    /\ UNCHANGED nv

\* WakeBeforeGrant: the broadcast runs before the hold that grants.
BPre ==
    /\ Bc /\ Has("WakeBeforeGrant") /\ wk.tk = 0 /\ \E w \in Writers : Parked(w)
    /\ wk' = [wk EXCEPT !.tk = 1, !.st = CloseOpen]
    /\ act' = Shell("SwapChanged")
    /\ UNCHANGED nv

WkStep == BSwapC \/ BSwapS \/ BPre \/ \E w \in Writers : WRecheck(w) \/ WTake(w)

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
    /\ pins = 0 /\ pub = NONE /\ queue = <<>>
    /\ want = [p \in Pinners |-> 0]
    /\ act = [init |-> TRUE]
    /\ wk = WkInit

\* ---- the step taken (act), for trace export ----
\* scripts/model-traces.py documents the vocabulary. A step is one of:
\*   [input |-> [op |-> ..., ...]]  an input of the Go coordinator
\*                                  (ledger/internal/tip/internal/state,
\*                                  machine.go), named after its method;
\*   [shell |-> name, by |-> p]     a step of the shell or of the old fence
\*                                  that the coordinator never sees.
\* act names a process as a string (ToString turns the model value into
\* "w1"). TLC's symmetry reduction rewrites the model values inside every
\* variable and picks each state's representative from the whole state, so a
\* model value in act makes the VIEW merge fewer states: LeafFoldPark went
\* from 2,918,132 to 4,336,451 distinct states. Strings are not rewritten.
\* In English: the coordinator input op, fed by the writer w (Begin, Finish,
\* Publish, PublishDone); Publish also names the generation it asks for.
\* Literally: a record whose input field is itself a record.
WIn(op, w) == [input |-> [op |-> op, writer |-> ToString(w)]]

\* In English: the coordinator input Pin or Unpin of generation g, by p.
\* Literally: the same shape, with the process p in by and the generation in
\* gen.
PIn(op, p, g) == [input |-> [op |-> op, by |-> ToString(p), gen |-> g]]

\* In English: every step one process can take, each with the act it sets.
\* Fairness is per process. A step of the old fence (Fold = "fence") is a
\* shell step: the fence is not the coordinator. In a fold, WFinish is the
\* coordinator's Finish; a Publish asks for the next generation, which the
\* ls lock keeps unique between the request and PublishDone.
\* Literally: each action conjoined with the assignment of act'.
WAny(w) ==
    \/ WStart(w) /\ act' = Sh("Start", w)
    \/ WBegin(w) /\ act' = Sh("FenceBegin", w)
    \/ WCommit(w) /\ act' = Sh("Commit", w)
    \/ WP1(w) /\ act' = Sh("LockPublish", w)
    \/ WP2(w) /\ act' = Sh("FencePublish", w)
    \/ WFinish(w) /\ act' = IF Fold = "fence" THEN Sh("FenceFinish", w)
                                              ELSE WIn("Finish", w)
    \/ WNotify(w) /\ act' = Sh("Notify", w)
    \/ FBegin(w) /\ act' = WIn("Begin", w)
    \/ FPub(w) /\ act' = [input |-> [op |-> "Publish", writer |-> ToString(w), gen |-> gen + 1]]
    \/ FPubStore(w) /\ act' = WIn("PublishDone", w)
    \/ FWake(w) /\ act' = Sh("Woken", w)
SAny(s) ==
    \/ SSnap(s) /\ act' = Sh("Snapshot", s)
    \/ SLock(s) /\ act' = Sh("RLock", s)
    \/ SLockLs(s) /\ act' = Sh("RLockLs", s)
    \/ SCheck(s) /\ act' = Sh("Check", s)
    \/ SMut(s) /\ act' = Sh("Mutate", s)
    \/ SStale(s) /\ act' = Sh("Stale", s)
    \/ FSPin(s) /\ act' = PIn("Pin", s, snapGen[s])
    \/ FSWake(s) /\ act' = PIn("Pin", s, snapGen[s])
    \/ FSMut(s) /\ act' = PIn("Unpin", s, snapGen[s])
PAny(p) ==
    \/ PTry(p) /\ act' = Sh("Try", p)
    \/ PAwait(p) /\ act' = Sh("Await", p)
    \/ PCheck(p) /\ act' = Sh("Recheck", p)
    \/ PWake(p) /\ act' = Sh("Woken", p)
    \/ PHeld(p) /\ act' = Sh("Release", p)
    \/ PLater(p) /\ act' = Sh("ReadLs", p)
    \/ FPTry(p) /\ act' = Sh("ReadGeneration", p)
    \/ FPReq(p) /\ act' = PIn("Pin", p, want[p])
    \/ FPWake(p) /\ act' = PIn("Pin", p, want[p])
    \/ FPHeld(p) /\ act' = IF Has("PinnerReadsLs") THEN Sh("ReadLs", p)
                                                  ELSE PIn("Unpin", p, pinGen[p])
    \/ FPLater(p) /\ act' = PIn("Unpin", p, pinGen[p])

Core ==
    \/ \E w \in Writers : WAny(w)
    \/ \E s \in Sessions : SAny(s)
    \/ \E p \in Pinners : PAny(p)

Next ==
    \/ (Core /\ WkTrack)
    \/ WkStep
    \/ (Terminated /\ UNCHANGED wk)

Spec == Init /\ [][Next]_allv
FairSpec == Spec /\ WF_allv(Next)

\* In English: weak fairness for each process separately, so a process that
\* is continuously able to move eventually does (a writer's park request,
\* a pinner's retry). WF on all of Next lets pinners loop and starve a writer
\* by never scheduling it, which is not a finding.
FoldFair == Spec
    /\ \A w \in Writers : WF_allv(WAny(w) /\ WkTrack)
    /\ \A s \in Sessions : WF_allv(SAny(s) /\ WkTrack)
    /\ \A p \in Pinners : WF_allv(PAny(p) /\ WkTrack)
    \* Wake = "broadcast": the shell steps (the swap of each emitted wake) and
    \* each writer's recheck run when enabled. Vacuous under "hold".
    /\ WF_allv(BSwapC) /\ WF_allv(BSwapS) /\ WF_allv(BPre)
    /\ \A v \in Writers : WF_allv(WRecheck(v) \/ WTake(v))

\* ---------------------------- properties ----------------------------

TypeOK ==
    /\ trans \in Nat /\ durable \in Nat /\ gen \in Nat /\ pubDur \in Nat
    /\ fr \subseteq (Sessions \cup Pinners)
    /\ pins \in Nat /\ queue \in Seq(Writers)
    /\ wk.st \in [Writers -> {"none", "checked", "open", "closed"}]
    /\ wk.cb \in Nat /\ wk.sb \in Nat /\ wk.tk \in 0..1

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
    /\ ((\A w \in Writers : wpc[w] \in {"Idle", "Done"})
           /\ trans = 0 /\ wk.sb = 0) =>
            \A p \in Pinners : ppc[p] = "Wait" => seq # pseq[p]
    \* Fold: a writer parked on a Park effect has a pin ahead of it or an
    \* admitted publish; once the last pin leaves, the machine has counted it
    \* in (the head of the queue is never left behind an empty machine).
    /\ queue # <<>> => (pins > 0 \/ pub # NONE)

\* In English: Fold only. The machine's pin count is the number of readers
\* that hold a pin.
\* Literally: pins equals the sessions at Mut plus the pinners at Held or
\* Later.
PinCount ==
    Fold # "fence" =>
        pins = Cardinality({s \in Sessions : spc[s] = "Mut"})
             + Cardinality({p \in Pinners : ppc[p] \in {"Held", "Later"}})

\* In English: Fold = "park" only. A parked reader, woken, always finds its
\* generation gone: the writer it waited for retires every generation
\* (Begin opens a transition, Publish stores a new one). Parking never turns
\* a refusal into a pin; it only delays the same failure until the pins
\* drain. Holds for park; ParkOnPins (park behind a pin with no writer) is
\* the mutation that breaks it.
\* Literally: every parked reader whose wake is enabled has a generation
\* that no longer stands.
ParkWakeStale ==
    /\ \A s \in Sessions : (spc[s] = "Parked" /\ ~HeldBack) => ~Stands(snapGen[s])
    /\ \A p \in Pinners : (ppc[p] = "Parked" /\ ~HeldBack) => ~Stands(want[p])

\* In English: probe, not a rule. Fails (reachability) when a pinner was
\* refused although its generation still stands: the refusals the refuse
\* variant makes where the fence variant would have blocked.
\* Literally: a pinner at Wait with a standing generation it asked for, while
\* a writer is queued or publishing.
NoRefusedStanding ==
    \A p \in Pinners :
        ~(ppc[p] = "Wait" /\ want[p] # 0 /\ Stands(want[p])
          /\ (queue # <<>> \/ pub # NONE))

\* In English: probe. Fails when a pinner parks although its generation
\* stands.
NoParkedStanding ==
    \A p \in Pinners : ~(ppc[p] = "Parked" /\ Stands(want[p]))

\* In English (liveness): every parked waiter is eventually woken: writers
\* parked on Begin or Publish, and parked readers.
WaiterWoken ==
    /\ \A w \in Writers :
         wpc[w] \in {"ParkB", "ParkP"} ~> wpc[w] \notin {"ParkB", "ParkP"}
    /\ \A s \in Sessions : spc[s] = "Parked" ~> spc[s] # "Parked"
    /\ \A p \in Pinners : ppc[p] = "Parked" ~> ppc[p] # "Parked"

\* In English (liveness): a writer that parks is eventually woken AND
\* returns from its wait. WaiterWoken stops at the machine counting the writer
\* in (Woken); under Wake = "broadcast" the writer must also learn of it, so a
\* lost wake leaves it at Woken forever and breaks this property only.
\* Literally: a writer at ParkB, ParkP, WokenB or WokenP leads to one at none
\* of them.
WriterRuns ==
    \A w \in Writers :
        wpc[w] \in {"ParkB", "ParkP", "WokenB", "WokenP"}
          ~> wpc[w] \notin {"ParkB", "ParkP", "WokenB", "WokenP"}

\* In English (liveness): a writer that wants to begin or publish is
\* eventually admitted (writer preference holds new pins back).
WriterNotStarved ==
    \A w \in Writers :
        wpc[w] \in {"Begin", "ParkB", "P2", "ParkP"}
          ~> wpc[w] \notin {"Begin", "ParkB", "P2", "ParkP"}

\* In English: Wake = "broadcast". A writer the machine has counted in is not
\* asleep on a channel unless a swap is still to come that will close it: no
\* lost wake. WakeTakeLate, WakeBeforeGrant and WakeDropped break it.
\* Literally: for every writer at WokenB or WokenP with st "open" or
\* "checked" (it will take the channel), cb > 0.
NoLostWake ==
    \A w \in Writers :
        (Woken(w) /\ wk.st[w] \in {"open", "checked"}) => wk.cb > 0

\* In English: a lock is taken only while its holders agree.
FenceExclusive == fw # NONE => fr = {}

PinEventuallyHeld ==
    \A p \in Pinners : <>(ppc[p] \in {"Held", "Later", "Done"})

\* Writers are interchangeable only when none is bare.
Perms == (IF BareWriters = {} THEN Permutations(Writers) ELSE {})
         \cup Permutations(Sessions) \cup Permutations(Pinners)

=============================================================================
