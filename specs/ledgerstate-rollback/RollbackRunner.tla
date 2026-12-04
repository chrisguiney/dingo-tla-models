---------------------------- MODULE RollbackRunner ----------------------------
(***************************************************************************)
(* What Dingo's rollbacks restore and announce, step by step: the primary *)
(* chain, the durable ledger rows, the live set, the published tip and    *)
(* tip nonce, the ledger.tx undo events and the rollback intent, with a   *)
(* crash at any step and the start-up recovery that follows. One spec     *)
(* checks the code at 9c3aae104 (Mode = "current") and the rollback.Runner *)
(* plus recovery types (Mode = "target").                                 *)
(*                                                                         *)
(* Dingo (base 9c3aae104, ledger/):                                        *)
(*   [R1] Peer rollback, state.go 5506-5750 (callers hold chainsyncMutex):  *)
(*        rollbackMutex 5513 held to the end; fetch + writer mutexes        *)
(*        5628-5674 around Chain.RollbackDeferredWithPreflight, whose       *)
(*        preflight validateAndEmitRollbackUndo (block_event.go 569-640)    *)
(*        persists the intent (ensureRollbackIntent, rollback_intent.go     *)
(*        213) for the durable blocks above the point and emits their Undo  *)
(*        before the chain truncation; then rollbackWithBlocks 5687         *)
(*        without the writer: same-tip return on the in-memory tip          *)
(*        (4709-4733), job bracket, truncation txn 4942 (live set restore   *)
(*        staged in it: truncateLedgerStateInTxn 4654 -> utxo_set.go 490,   *)
(*        applied in AfterCommit), ls.Lock + publish 5161-5259 (new tip,    *)
(*        tip nonce from the truncation), heal second publish 5274          *)
(*        (heal_truncate_gap_nonce.go 442-449), finishRollbackIntent 5363.  *)
(*   [R2] Replay / at-tip / header-validation recovery, apply goroutine     *)
(*        (state.go 9988, 10007 -> replay_recovery.go 230, 823, 1792;       *)
(*        header_validation_recovery.go 112): rollbackMutex + destructive   *)
(*        transition; fetch + writer around the chain rewind               *)
(*        (replay_recovery.go 1106, 1272) with the same undo preflight;     *)
(*        writer released; then rollbackWithBlocks (396, 935, 2033;         *)
(*        hv 246) as [R1]; restartAfterRecovery 46.                        *)
(*   [R3] Reconciliation, state.go 12634-13042 (start-up 3262; runtime      *)
(*        6731, 13148 from chainsync.go 3924/6857 and the plateau watchdog  *)
(*        internal/chainsyncrecycler/recycler.go 653): rollbackMutex,       *)
(*        destructive, gather, writer 12850 held throughout; undo list      *)
(*        reconciliationUndoBlocks (block_event.go 882) bounded by the      *)
(*        in-memory tip; intent 12915; chain rewind 12962; truncation and   *)
(*        publish inside rollbackWithBlocksRetainingIntent 13007; undo      *)
(*        13027; finishRollbackIntentForPoint 13033.                       *)
(*   [R4] Chunk, state.go 729-767 + 10057-10123: writer, tip checks,        *)
(*        commit, Apply events in AfterCommit, writer released, then        *)
(*        publish. Rollover, state.go 8707-8930: no writer, no tip check.   *)
(*   [R5] Start-up, state.go 3074-3330: loadTip 12597 (in-memory tip :=     *)
(*        durable), recoverRollbackIntent 3219 (rollback_intent.go 475-552:  *)
(*        intent ahead of the tip -> undo, finish; point off the chain ->   *)
(*        undo, finish; otherwise rewind the chain 541, undo 546,           *)
(*        rollbackWithBlocks 549), reconcile 3262 [R3]; the pipeline starts *)
(*        after (3296, 3311).                                              *)
(*   [R6] The rollback bracket's exit (state.go 4872-4931) starts           *)
(*        goroutines no wait group joins (go runRewardPrecompute 4918;      *)
(*        retryRatificationApply -> go applyRatificationJob,                *)
(*        ratification_deferred.go 431).                                    *)
(*                                                                         *)
(* Target (~/Design.md rollback.Runner, recovery; brief corrections):     *)
(* the same steps in the same order, as the runner's ordered step list;   *)
(* the peer truncation stays outside the writer mutex (writer = ownership *)
(* only); recovery types call the runner at the same points; the job      *)
(* work the bracket's exit starts is enqueued on its owning runner, which *)
(* Close joins (the jobs-sets decision).                                  *)
(*                                                                         *)
(* Abstracted: one block per chunk, a block's slot is its height; ordered *)
(* lanes deliver at enqueue (so a crash loses no enqueued event; the       *)
(* intent's at-least-once contract is still exercised by crashes between  *)
(* emit and clear); the windowed descent is one step; Leios, endorser     *)
(* undo, the job bracket's own generations (specs/ledgerstate-jobs), lock *)
(* waits other than rollbackMutex and the writer (RollbackLocks); a       *)
(* rollback's fork-point redirect.                                        *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,        \* "current" | "target" | "machine" (target at 9963ede29)
    Mut,         \* mutations of the target step lists
    PeerRounds,  \* peer rollbacks
    ReconOn,     \* a runtime reconciliation may run
    RecoverOn,   \* the apply goroutine may run one replay recovery
    RolloverOn,  \* the apply goroutine may run one rollover
    ForkOn,      \* chain selection may switch the chain's last block once
    CrashOn,     \* one crash, then start-up recovery
    CloseOn,     \* Close runs
    Gap,         \* a rollback's target nonce row was pruned (deep rollback)
    InitLen,     \* blocks applied before the run
    MaxBlocks    \* blocks the chain receives during the run

ASSUME Mode \in {"current", "target", "machine"}
ASSUME PeerRounds \in 0..2
ASSUME Mut \subseteq {"NoSetRestore", "ClearBeforeUndo", "NoIntent",
                      "PublishBeforeTruncate", "NoHeal",
                      \* machine only
                      "TruncBeforeUndo", "RolloverNoBoundary", "RolloverUngated"}

NONE == "none"
\* In English: "No intent is pending (a record, so it compares with one)."
\* Literally: "the record with an empty point and no blocks, flagged off."
NoIntentRec == [on |-> FALSE, pt |-> <<>>, blocks |-> <<>>]
\* In English: "One goroutine name per peer rollback (at most two)."
\* Literally: "the first PeerRounds of the two names."
Peers == {<<"peer1", "peer2">>[i] : i \in 1..PeerRounds}

\* In English: "Every goroutine: the apply goroutine (chunks, the rollover,
\* replay recovery), peer rollbacks, the reconciliation, start-up, Close
\* and the job runner (target) or the bracket's goroutines (current)."
\* Literally: "the union of these sets."
Procs == {"apply", "recon", "boot", "closer", "jobs"} \cup Peers

\* ---- sequences ----
IsPrefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s
\* In English: "The smaller of two numbers; the set of a sequence's elements."
\* Literally: "a if a <= b else b; {s[i] : i in 1..Len(s)}."
Min(a, b) == IF a <= b THEN a ELSE b
Range(s) == {s[i] : i \in 1..Len(s)}

\* In English: "The longest common prefix of two sequences."
\* Literally: "the prefix of s of the largest length n such that both
\* agree on 1..n."
Common(s, t) ==
    LET n == CHOOSE n \in 0..Min(Len(s), Len(t)) :
               /\ SubSeq(s, 1, n) = SubSeq(t, 1, n)
               /\ \A m \in (n + 1)..Min(Len(s), Len(t)) :
                    SubSeq(s, 1, m) # SubSeq(t, 1, m)
    IN SubSeq(s, 1, n)

\* In English: "The elements of s above position n, newest first."
\* Literally: "s[Len(s)], s[Len(s)-1], ..., s[n+1]."
Above(s, n) == [i \in 1..(Len(s) - Min(n, Len(s))) |-> s[Len(s) + 1 - i]]

\* In English: "Undo events for blocks bs, in order."
\* Literally: "a record per element."
Undos(bs) == [i \in 1..Len(bs) |-> [k |-> "undo", b |-> bs[i]]]

\* ---- step lists: the runner's ordered steps per rollback kind ----
\* In English: "The peer rollback [R1] and recovery [R2]: lock, preflight
\* (intent), undo, chain truncation, writer released, same-tip check,
\* truncation, publish, heal, clear, unlock."
\* Literally: "a sequence of step names, with the mutations' reorders."
Heal == IF "NoHeal" \in Mut THEN <<>> ELSE <<"heal">>
\* In English: "Truncation then publish, swapped by the PublishBeforeTruncate mutation."
\* Literally: "a two-element sequence of step names."
TruncPub == IF "PublishBeforeTruncate" \in Mut
            THEN <<"pub", "trunc">> ELSE <<"trunc", "pub">>
PeerSteps ==
    (IF "TruncBeforeUndo" \in Mut
     THEN <<"pre", "chain", "undo", "unlockW", "read">>
     ELSE <<"pre", "undo", "chain", "unlockW", "read">>)
        \o TruncPub \o Heal
        \o <<"clear", "unlock">>

\* In English: "The reconciliation [R3]: preflight with the in-memory
\* bound, chain rewind, truncation, publish, heal, undo, clear (or clear
\* before undo under ClearBeforeUndo), unlock."
\* Literally: "a sequence of step names."
ReconSteps ==
    <<"pre", "chain">> \o TruncPub \o Heal
        \o (IF "ClearBeforeUndo" \in Mut THEN <<"clear", "undo">>
                                         ELSE <<"undo", "clear">>)
        \o <<"unlockW", "unlock">>

VARIABLES
    chain, nextId, added,   \* primary chain; fresh ids; blocks added
    dur, sets,              \* durable ledger rows; live set
    cur, pub,               \* in-memory tip; published [tip, nonce]
    ev,                     \* ledger.tx lane history
    intent,                 \* [on, pt, blocks]
    bnd,                    \* {base of the committed boundary row}, or {}
    pc, kind, step,         \* per goroutine
    pt, ub,                 \* rollback point and undo list per goroutine
    base, pending, roBase,  \* chunk and rollover state
    rb, tem,                \* rollbackMutex, writer mutex holders
    win,                    \* a chunk is between its tip check and its post
    okDurable, okExcl, okPubTrunc, okIntent, okUndo,
    truncd,                 \* the goroutine's truncation has committed
    forked, recDone, roDone, crashed, closed,
    work, late              \* bracket-exit work outstanding; work after Close

vars == <<chain, nextId, added, dur, sets, cur, pub, ev, intent, bnd, pc,
          kind, step, pt, ub, base, pending, roBase, rb, tem, win, okDurable,
          okExcl, okPubTrunc, okIntent, okUndo, truncd, forked, recDone, roDone, crashed,
          closed, work, late>>

\* In English: "The blocks applied before the run, numbered from 1."
\* Literally: "the sequence 1..InitLen."
Init0 == [i \in 1..InitLen |-> i]

Init ==
    /\ chain = Init0 /\ nextId = InitLen + 1 /\ added = 0
    /\ dur = Init0 /\ sets = Init0 /\ cur = Init0
    /\ pub = [tip |-> Init0, nonce |-> TRUE]
    /\ ev = [i \in 1..InitLen |-> [k |-> "apply", b |-> i]]
    /\ intent = NoIntentRec /\ bnd = {}
    /\ pc = [p \in Procs |-> IF p = "boot" THEN "none" ELSE "idle"]
    /\ kind = [p \in Procs |-> NONE]
    /\ step = [p \in Procs |-> 0]
    /\ pt = [p \in Procs |-> <<>>] /\ ub = [p \in Procs |-> <<>>]
    /\ base = <<>> /\ pending = <<>> /\ roBase = <<>>
    /\ rb = NONE /\ tem = NONE /\ win = FALSE
    /\ okDurable = TRUE /\ okExcl = TRUE /\ okPubTrunc = TRUE
    /\ okIntent = TRUE /\ okUndo = TRUE
    /\ truncd = [p \in Procs |-> FALSE]
    /\ forked = FALSE /\ recDone = FALSE /\ roDone = FALSE
    /\ crashed = FALSE /\ closed = FALSE /\ work = 0 /\ late = FALSE

\* In English: "The step list of p's rollback kind, its current step name, and moving to the next step."
\* Literally: "ReconSteps or PeerSteps; its step[p]-th element; step[p] + 1."
Steps(p) == IF kind[p] = "recon" THEN ReconSteps ELSE PeerSteps
StepName(p) == Steps(p)[step[p]]
Next1(p) == step' = [step EXCEPT ![p] = @ + 1]

\* ---- environment: the chain grows, chain selection switches once ----
ExtAdd ==
    /\ ~crashed /\ added < MaxBlocks
    /\ chain' = Append(chain, nextId) /\ nextId' = nextId + 1
    /\ added' = added + 1
    /\ UNCHANGED <<dur, sets, cur, pub, ev, intent, bnd, pc, kind, step, pt,
                   ub, base, pending, roBase, rb, tem, win, okDurable, okExcl,
                   okPubTrunc, okIntent, okUndo, truncd, forked, recDone, roDone, crashed,
                   closed, work, late>>

\* In English: "Chain selection switches the chain once: a fresh block replaces everything above some height."
\* Literally: "for some n below the length, chain becomes its first n blocks plus a fresh id."
ExtFork ==
    /\ ForkOn /\ ~forked /\ ~crashed /\ Len(chain) > 0
    /\ \E n \in 0..(Len(chain) - 1) :
         chain' = Append(SubSeq(chain, 1, n), nextId)
    /\ nextId' = nextId + 1 /\ forked' = TRUE
    /\ UNCHANGED <<added, dur, sets, cur, pub, ev, intent, bnd, pc, kind,
                   step, pt, ub, base, pending, roBase, rb, tem, win,
                   okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, recDone, roDone,
                   crashed, closed, work, late>>

\* ---- the apply goroutine [R4] ----
AVarsNoRb == <<nextId, added, intent, kind, step, pt, ub, okExcl,
               okPubTrunc, okIntent, okUndo, truncd, forked, recDone, crashed,
               closed, work, late>>
AVars == <<nextId, added, intent, kind, step, pt, ub, rb, okExcl,
           okPubTrunc, okIntent, okUndo, truncd, forked, recDone, crashed, closed, work, late>>

\* In English: "The apply goroutine gathers the next chain block above its in-memory tip."
\* Literally: "idle, cur a prefix of a longer chain; base := cur, pending := cur plus the next block."
AGather ==
    /\ pc["apply"] = "idle" /\ IsPrefix(cur, chain) /\ Len(chain) > Len(cur)
    /\ base' = cur /\ pending' = Append(cur, chain[Len(cur) + 1])
    /\ pc' = [pc EXCEPT !["apply"] = "lockW"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, roBase, tem, win,
                   okDurable, roDone>> /\ UNCHANGED AVars

\* In English: "The chunk takes the writer mutex."
\* Literally: "tem free; tem := apply."
ALockW ==
    /\ pc["apply"] = "lockW" /\ tem = NONE
    /\ tem' = "apply" /\ pc' = [pc EXCEPT !["apply"] = "check"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, base, pending,
                   roBase, win, okDurable, roDone>> /\ UNCHANGED AVars

\* In English: "The three tip checks: in-memory tip, the block on the
\* chain, the durable tip; a failed check restarts the pass."
\* Literally: "pass: win set, go commit; fail: release the writer, idle."
ACheck ==
    /\ pc["apply"] = "check"
    /\ IF cur = base /\ IsPrefix(pending, chain) /\ dur = base
       THEN /\ win' = TRUE /\ pc' = [pc EXCEPT !["apply"] = "commit"]
            /\ UNCHANGED tem
       ELSE /\ tem' = NONE /\ pc' = [pc EXCEPT !["apply"] = "idle"]
            /\ UNCHANGED win
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, base, pending,
                   roBase, okDurable, roDone>> /\ UNCHANGED AVars

\* In English: "The chunk commits: rows and, in its AfterCommit, the live set."
\* Literally: "dur and sets become pending."
ACommit ==
    /\ pc["apply"] = "commit"
    /\ dur' = pending /\ sets' = pending
    /\ pc' = [pc EXCEPT !["apply"] = "post"]
    /\ UNCHANGED <<chain, cur, pub, ev, bnd, base, pending, roBase, tem, win,
                   okDurable, roDone>> /\ UNCHANGED AVars

\* In English: "Post-commit: the Apply event, then the writer is released."
\* Literally: "append an apply event for the new block; tem free, window closed."
APost ==
    /\ pc["apply"] = "post"
    /\ ev' = Append(ev, [k |-> "apply", b |-> pending[Len(pending)]])
    /\ tem' = NONE /\ win' = FALSE
    /\ pc' = [pc EXCEPT !["apply"] = "pub"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, bnd, base, pending, roBase,
                   okDurable, roDone>> /\ UNCHANGED AVars

\* In English: "Publish the chunk's tip after the writer is released."
\* Literally: "cur and pub become pending; record whether it is durable."
APub ==
    /\ pc["apply"] = "pub"
    /\ cur' = pending /\ pub' = [tip |-> pending, nonce |-> TRUE]
    /\ okDurable' = (okDurable /\ pending = dur)
    /\ pc' = [pc EXCEPT !["apply"] = "idle"]
    /\ UNCHANGED <<chain, dur, sets, ev, bnd, base, pending, roBase, tem,
                   win, roDone>> /\ UNCHANGED AVars

\* In English: "The rollover gathers its base from the in-memory tip and
\* commits the boundary row with no writer and no tip check."
\* Literally: "two steps; the second writes bnd."
RoBoundary == Mode = "machine" /\ "RolloverNoBoundary" \notin Mut
\* In English: "The live chain-iterator loop's rollover checks that the base
\* is still on the primary chain before it commits (state.go 8870, opts.gated,
\* set at 7981); the gate is what rejects a base left by a stale publish
\* (F-W1). Other rollovers are ungated: RolloverUngated."
\* Literally: "cur is a prefix of the chain, or the gate is off."
RoGate == "RolloverUngated" \in Mut \/ IsPrefix(cur, chain)
ARoStart ==
    /\ RolloverOn /\ ~roDone /\ pc["apply"] = "idle" /\ Len(cur) > 0
    /\ (~RoBoundary \/ (rb = NONE /\ RoGate))
    /\ roBase' = cur /\ roDone' = TRUE
    /\ rb' = IF RoBoundary THEN "apply" ELSE rb
    /\ pc' = [pc EXCEPT !["apply"] = "roCommit"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, base, pending, tem,
                   win, okDurable>> /\ UNCHANGED AVarsNoRb

\* In English: "The rollover commits its boundary row on the base it gathered."
\* Literally: "bnd := {roBase}."
ARoCommit ==
    /\ pc["apply"] = "roCommit"
    /\ bnd' = {roBase}
    /\ pc' = [pc EXCEPT !["apply"] = IF RoBoundary THEN "roEnd" ELSE "idle"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, base, pending, roBase, tem,
                   win, okDurable, roDone>> /\ UNCHANGED AVars

\* In English: "The rollover leaves the boundary after its publication
\* (state.go 8869-8894 at 9963ede29: withRollbackBoundary spans admission,
\* the commit and publishEpochRollover)."
\* Literally: "rb becomes free."
ARoEnd ==
    /\ pc["apply"] = "roEnd"
    /\ rb' = NONE /\ pc' = [pc EXCEPT !["apply"] = "idle"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, base, pending, roBase,
                   tem, win, okDurable, roDone>> /\ UNCHANGED AVarsNoRb

\* In English: "Any step of the apply goroutine."
\* Literally: "the disjunction of its actions."
Apply == AGather \/ ALockW \/ ACheck \/ ACommit \/ APost \/ APub
         \/ ARoStart \/ ARoCommit \/ ARoEnd

\* ---- rollbacks: one step interpreter for every kind ----
RVars == <<nextId, added, base, pending, roBase, win, forked, roDone,
           crashed>>

\* In English: "A rollback starts: take rollbackMutex and the writer, and
\* choose its point: the peer any chain prefix below the tip, recovery
\* one block below the in-memory tip, the reconciliation the common
\* ancestor of an in-memory tip that left the chain."
\* Literally: "rb and tem free; set kind, pt, step 1."
RStart(p, k, point) ==
    /\ rb = NONE /\ tem = NONE
    /\ rb' = p /\ tem' = p
    /\ kind' = [kind EXCEPT ![p] = k]
    /\ pt' = [pt EXCEPT ![p] = point]
    /\ step' = [step EXCEPT ![p] = 1]
    /\ truncd' = [truncd EXCEPT ![p] = FALSE]
    /\ pc' = [pc EXCEPT ![p] = "run"]
    /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, intent, bnd, ub,
                   okDurable, okExcl, okPubTrunc, okIntent, okUndo, recDone, closed, work,
                   late>> /\ UNCHANGED RVars

\* In English: "A peer rollback to any chain prefix below the tip."
\* Literally: "for some n below the chain length, RStart with the first n blocks."
PeerStart(p) ==
    /\ pc[p] = "idle" /\ Len(chain) > 0
    /\ \E n \in 0..(Len(chain) - 1) : RStart(p, "peer", SubSeq(chain, 1, n))

\* In English: "Reconciliation starts when the in-memory tip left the chain, at their common ancestor."
\* Literally: "cur not a prefix of chain; RStart with Common(cur, chain)."
ReconStart ==
    /\ ReconOn /\ pc["recon"] = "idle" /\ ~IsPrefix(cur, chain)
    /\ RStart("recon", "recon", Common(cur, chain))

\* the apply goroutine is idle while it recovers, so its pc is reused
RecoverStart ==
    /\ RecoverOn /\ ~recDone /\ pc["apply"] = "idle" /\ Len(cur) > 0
    /\ RStart("apply", "recover", SubSeq(cur, 1, Len(cur) - 1))
       \* recDone is set when the recovery ends

\* In English: "Durable blocks above the point (the preflight reads the
\* durable tip); the reconciliation bounds them by the in-memory tip."
\* Literally: "Above(dur, |Common(dur, pt)|), filtered by height for recon."
UndoList(p) ==
    LET a == Above(dur, Len(Common(dur, pt[p])))
    IN IF kind[p] = "recon"
       THEN SelectSeq(a, LAMBDA b : \E i \in 1..Len(dur) :
                                     dur[i] = b /\ i <= Len(cur))
       ELSE a

\* In English: "Truncate the durable rows to the point's height; restore
\* the live set in the same transaction; drop a boundary row whose base
\* is gone."
\* Literally: "dur' is dur cut at Len(pt)."
Cut(p) == SubSeq(dur, 1, Min(Len(dur), Len(pt[p])))

\* In English: "Position of a step name in p's list; whether p has emitted
\* its undo before a truncation step (the reconciliation emits after its
\* commit by design, so it is exempt)."
\* Literally: "the index of the name; the kind is recon, or no undo is owed,
\* or the step counter is past the undo."
IdxOf(p, n) == CHOOSE i \in 1..Len(Steps(p)) : Steps(p)[i] = n
UndoFirst(p) ==
    kind[p] = "recon" \/ ub[p] = <<>> \/ step[p] > IdxOf(p, "undo")

\* In English: "One step of p's rollback list, by step name; the unlock step ends it and starts (current) or queues (target) the bracket-exit work."
\* Literally: "a CASE on StepName(p)."
RunStep(p) ==
    /\ pc[p] = "run"
    /\ LET s == StepName(p) IN
       CASE s = "pre" ->
              /\ ub' = [ub EXCEPT ![p] = UndoList(p)]
              /\ intent' = IF UndoList(p) # <<>> /\ "NoIntent" \notin Mut
                           THEN [on |-> TRUE, pt |-> pt[p],
                                 blocks |-> UndoList(p)]
                           ELSE intent
              /\ Next1(p)
              /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, tem, rb,
                             okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, pc>>
         [] s = "undo" ->
              /\ ev' = ev \o Undos(ub[p])
              /\ okExcl' = (okExcl /\ ~(win /\ ub[p] # <<>>))
              /\ okIntent' = (okIntent /\ (ub[p] = <<>> \/ intent.on))
              /\ Next1(p)
              /\ UNCHANGED <<chain, dur, sets, cur, pub, intent, bnd, tem,
                             rb, ub, okDurable, okPubTrunc, okUndo, truncd, pc>>
         [] s = "chain" ->
              /\ chain' = IF IsPrefix(pt[p], chain) THEN pt[p]
                          ELSE Common(chain, pt[p])
              /\ okExcl' = (okExcl /\ ~(win /\ chain' # chain))
              /\ okUndo' = (okUndo /\ UndoFirst(p))
              /\ Next1(p)
              /\ UNCHANGED <<dur, sets, cur, pub, ev, intent, bnd, tem, rb,
                             ub, okDurable, okPubTrunc, okIntent, truncd, pc>>
         [] s = "unlockW" ->
              /\ tem' = NONE /\ Next1(p)
              /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, intent, bnd, rb,
                             ub, okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, pc>>
         [] s = "read" ->
              \* same-tip return compares the point with the in-memory tip
              \* (4709-4733); a point above the durable tip skips the
              \* metadata rollback (4740-4764)
              /\ step' = [step EXCEPT ![p] =
                    IF cur = pt[p] \/ Len(pt[p]) > Len(dur)
                    THEN CHOOSE i \in 1..Len(Steps(p)) : Steps(p)[i] = "clear"
                    ELSE @ + 1]
              /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, intent, bnd,
                             tem, rb, ub, okDurable, okExcl, okPubTrunc, okIntent, okUndo,
                             truncd, pc>>
         [] s = "trunc" ->
              /\ dur' = Cut(p)
              /\ sets' = IF "NoSetRestore" \in Mut THEN sets ELSE Cut(p)
              /\ bnd' = {b \in bnd : IsPrefix(b, Cut(p))}
              /\ okExcl' = (okExcl /\ ~win)
              /\ okUndo' = (okUndo /\ UndoFirst(p))
              /\ truncd' = [truncd EXCEPT ![p] = TRUE]
              /\ Next1(p)
              /\ UNCHANGED <<chain, cur, pub, ev, intent, tem, rb, ub,
                             okDurable, okPubTrunc, okIntent, pc>>
         [] s = "pub" ->
              \* the new tip is the truncation's; the nonce row may be gone
              /\ cur' = Cut(p)
              /\ pub' = [tip |-> Cut(p), nonce |-> ~Gap]
              /\ okDurable' = (okDurable /\ Cut(p) = dur)
              /\ okPubTrunc' = (okPubTrunc /\ truncd[p])
              /\ okExcl' = (okExcl /\ ~win)
              /\ Next1(p)
              /\ UNCHANGED <<chain, dur, sets, ev, intent, bnd, tem, rb, ub,
                             okIntent, okUndo, truncd, pc>>
         [] s = "heal" ->
              /\ pub' = [pub EXCEPT !.nonce = TRUE]
              /\ Next1(p)
              /\ UNCHANGED <<chain, dur, sets, cur, ev, intent, bnd, tem, rb,
                             ub, okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, pc>>
         [] s = "clear" ->
              /\ intent' = NoIntentRec /\ Next1(p)
              /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd, tem, rb,
                             ub, okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, pc>>
         [] s = "unlock" ->
              \* the bracket's exit: job work started (current) or queued
              /\ rb' = NONE
              /\ tem' = IF tem = p THEN NONE ELSE tem
              /\ pc' = [pc EXCEPT ![p] = IF p = "apply" THEN "idle"
                                         ELSE "done"]
              /\ UNCHANGED <<chain, dur, sets, cur, pub, ev, intent, bnd, ub,
                             okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, step>>
    /\ recDone' = (recDone \/ (p = "apply" /\ StepName(p) = "unlock"))
    /\ work' = IF StepName(p) = "unlock" /\ (Mode = "current" \/ ~closed)
               THEN work + 1 ELSE work
    /\ UNCHANGED <<kind, pt, closed, late>> /\ UNCHANGED RVars

\* ---- crash and start-up [R5] ----
\* In English: "The process dies anywhere; memory is lost; loadTip sets
\* the in-memory and published tip to the durable one."
\* Literally: "every goroutine dead, locks free, cur and pub := dur."
Crash ==
    /\ CrashOn /\ ~crashed
    /\ crashed' = TRUE
    /\ pc' = [p \in Procs |-> IF p = "boot" THEN "intent" ELSE "dead"]
    /\ rb' = NONE /\ tem' = NONE /\ win' = FALSE
    /\ cur' = dur /\ pub' = [tip |-> dur, nonce |-> TRUE]
    /\ work' = 0
    /\ UNCHANGED <<chain, nextId, added, dur, sets, ev, intent, bnd, kind,
                   step, pt, ub, base, pending, roBase, okDurable, okExcl,
                   okPubTrunc, okIntent, okUndo, truncd, forked, recDone, roDone, closed, late>>

\* In English: "recoverRollbackIntent: an intent ahead of the tip or off
\* the chain gets its undo and is cleared; otherwise the chain is rewound
\* to its point, the undo emitted, the ledger truncated and published,
\* and the intent cleared."
\* Literally: "one step, by cases on intent."
BootIntent ==
    /\ pc["boot"] = "intent"
    /\ IF ~intent.on
       THEN UNCHANGED <<chain, dur, sets, cur, pub, ev, intent, bnd>>
       ELSE LET q == intent.pt
                c == SubSeq(dur, 1, Min(Len(dur), Len(q)))
            IN IF Len(cur) < Len(q) \/ ~IsPrefix(q, chain)
               THEN /\ ev' = ev \o Undos(intent.blocks) /\ intent' = NoIntentRec
                    /\ UNCHANGED <<chain, dur, sets, cur, pub, bnd>>
               ELSE /\ chain' = q /\ ev' = ev \o Undos(intent.blocks)
                    /\ dur' = c /\ sets' = c /\ cur' = c
                    /\ pub' = [tip |-> c, nonce |-> TRUE]
                    /\ bnd' = {b \in bnd : IsPrefix(b, c)}
                    /\ intent' = NoIntentRec
    /\ pc' = [pc EXCEPT !["boot"] = "reconcile"]
    /\ UNCHANGED <<nextId, added, kind, step, pt, ub, base, pending, roBase,
                   rb, tem, win, okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd,
                   forked, recDone, roDone, crashed, closed, work, late>>

\* In English: "Start-up reconciliation: a ledger tip off the chain is
\* rolled back to the common ancestor (chain rewound, rows truncated,
\* undo of the rows above, published)."
\* Literally: "one step; nothing when dur is a prefix of chain."
BootReconcile ==
    /\ pc["boot"] = "reconcile"
    /\ IF IsPrefix(dur, chain)
       THEN UNCHANGED <<chain, dur, sets, cur, pub, ev, bnd>>
       ELSE LET a == Common(dur, chain) IN
            /\ chain' = a /\ dur' = a /\ sets' = a /\ cur' = a
            /\ pub' = [tip |-> a, nonce |-> TRUE]
            /\ ev' = ev \o Undos(Above(dur, Len(a)))
            /\ bnd' = {b \in bnd : IsPrefix(b, a)}
    /\ pc' = [pc EXCEPT !["boot"] = "done"]
    /\ UNCHANGED <<nextId, added, intent, kind, step, pt, ub, base, pending,
                   roBase, rb, tem, win, okDurable, okExcl, okPubTrunc, okIntent, okUndo,
                   truncd, forked, recDone, roDone, crashed, closed, work,
                   late>>

\* ---- Close and the bracket's job work [R6] ----
\* In English: "Close: target joins the job runner (waits for its queue);
\* current returns without waiting."
\* Literally: "closed := TRUE, then done when work = 0 (target) or at
\* once (current)."
CloseStart ==
    /\ CloseOn /\ ~crashed /\ pc["closer"] = "idle"
    /\ closed' = TRUE /\ pc' = [pc EXCEPT !["closer"] = "join"]
    /\ UNCHANGED <<chain, nextId, added, dur, sets, cur, pub, ev, intent, bnd,
                   kind, step, pt, ub, base, pending, roBase, rb, tem, win,
                   okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, forked, recDone,
                   roDone, crashed, work, late>>

\* In English: "Close returns: at once today, after the job runner drained in the target."
\* Literally: "closer at join and (current or work = 0); closer done."
CloseJoin ==
    /\ pc["closer"] = "join" /\ (Mode = "current" \/ work = 0)
    /\ pc' = [pc EXCEPT !["closer"] = "done"]
    /\ UNCHANGED <<chain, nextId, added, dur, sets, cur, pub, ev, intent, bnd,
                   kind, step, pt, ub, base, pending, roBase, rb, tem, win,
                   okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, forked, recDone,
                   roDone, crashed, closed, work, late>>

\* In English: "One unit of bracket-exit work runs; after Close has
\* returned that is work after Close."
\* Literally: "work - 1; late when the closer is done."
JobRun ==
    /\ work > 0 /\ pc["jobs"] # "dead"
    /\ work' = work - 1
    /\ late' = (late \/ pc["closer"] = "done")
    /\ UNCHANGED <<chain, nextId, added, dur, sets, cur, pub, ev, intent, bnd,
                   pc, kind, step, pt, ub, base, pending, roBase, rb, tem,
                   win, okDurable, okExcl, okPubTrunc, okIntent, okUndo, truncd, forked,
                   recDone, roDone, crashed, closed>>

\* ---- next ----
Busy ==
    \/ ExtAdd \/ ExtFork \/ Apply \/ RecoverStart \/ ReconStart
    \/ (\E p \in Peers : PeerStart(p))
    \/ (\E p \in Procs : RunStep(p))
    \/ Crash \/ BootIntent \/ BootReconcile \/ CloseStart \/ CloseJoin
    \/ JobRun

\* In English: "Nothing but stuttering is possible."
\* Literally: "Busy is not enabled."
Quiet == ~ENABLED Busy

\* In English: "Stutter once quiet, so the deadlock check reports only real waits."
\* Literally: "Quiet and nothing changes."
Terminated == Quiet /\ UNCHANGED vars

Next == Busy \/ Terminated
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Busy)

\* ---- properties ----
TypeOK ==
    /\ rb \in Procs \cup {NONE} /\ tem \in Procs \cup {NONE}
    /\ intent.on \in BOOLEAN
    /\ work \in 0..(PeerRounds + 3)

\* In English: "Per block the lane alternates Apply, Undo, starting with
\* Apply (no duplicate Undo)."
\* Literally: "for every position i, the number of earlier events for the
\* same block is even exactly when event i is an Apply."
EventsAlternate ==
    \A i \in 1..Len(ev) :
        LET n == Cardinality({j \in 1..(i - 1) : ev[j].b = ev[i].b})
        IN (ev[i].k = "apply") = (n % 2 = 0)

\* In English: "The blocks a subscriber holds as applied: the last event
\* for the block is its Apply."
\* Literally: "the set of b whose latest event is an Apply."
View == {b \in {ev[i].b : i \in 1..Len(ev)} :
           LET last == CHOOSE i \in 1..Len(ev) :
                         ev[i].b = b /\ \A j \in (i + 1)..Len(ev) : ev[j].b # b
           IN ev[last].k = "apply"}

\* In English: "Once everything has run, the subscriber's view is the
\* durable ledger (undo delivered at least once for every removed block)."
\* Literally: "Quiet implies View = Range(dur)."
ConvergedView == Quiet => View = Range(dur)

\* In English: "Once everything has run after a crash, the durable ledger
\* is on the chain and no intent is left."
\* Literally: "Quiet and crashed imply dur is a prefix of chain and intent
\* is NONE."
Recovered == (Quiet /\ crashed) => IsPrefix(dur, chain) /\ ~intent.on

\* In English: "Every publish names the durable tip at that moment."
\* Literally: "the flag recorded at each publish."
PublishedIsDurable == okDurable

\* In English: "No rollback commits a truncation, publishes, rewinds the
\* chain or emits an undo between a chunk's passed check and its
\* post-commit steps."
RollbackExcluded == okExcl

\* In English: "IntentBeforeUndo: the durable intent is on whenever a
\* rollback with blocks to undo emits their undo."
\* Literally: "the flag recorded at each undo step."
IntentBeforeUndo == okIntent

\* In English: "UndoBeforeTruncate: a peer or recovery rollback emits its
\* undo before the chain truncation and before the ledger truncation."
\* Literally: "the flag recorded at each chain and truncation step."
UndoBeforeTruncate == okUndo

\* In English: "A rollback publishes only after its truncation committed."
RollbackPubAfterTrunc == okPubTrunc

\* In English: "The live set always equals the durable rows."
SetsMatchDur == sets = dur

\* In English: "A committed boundary row sits on durable blocks."
BoundaryOnDurable == \A b \in bnd : IsPrefix(b, dur)

\* In English: "The published tip nonce is never empty."
PublishedNonceValid == pub.nonce

\* In English: "Once quiet, the published nonce is healed."
NonceHealed == Quiet => pub.nonce

\* In English: "No bracket-exit work runs after Close returned."
NoWorkAfterClose == ~late

\* In English: "Every rollback finishes and Close returns (liveness)."
AllFinish == <>Quiet
=============================================================================
