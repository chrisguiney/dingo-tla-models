-------------------------- MODULE LedgerStateBlockFetchStarting --------------------------
(***************************************************************************)
(* Q19 of the LedgerState refactor: Machine.Promote clears the             *)
(* alternative's state but not m.starting (Machine.teardown does). Can an  *)
(* alternative's Start that has not been answered when a pre-queued        *)
(* request is promoted leave m.starting stale?                             *)
(*                                                                         *)
(* Code modelled: dingo ledger/internal/blockfetch at 6bbf055c1            *)
(* (worktree ledgerstate-refactor):                                        *)
(*   batches/machine.go 288-289  starting, "the begin whose Start the       *)
(*                               caller has not yet answered"              *)
(*   batches/machine.go 342-352  Begin  (check.Pre starting == nil)        *)
(*   batches/machine.go 359-370  Prefetch (check.Pre starting == nil)      *)
(*   batches/gate.go 134-152     nextAlternative (check.Pre starting nil)  *)
(*   batches/machine.go 376-405  Granted (check.Pre starting != nil,       *)
(*                               applies m.starting, clears it)            *)
(*   batches/machine.go 411-428  Refused (the same)                        *)
(*   batches/machine.go 519-556  Promote (does not touch starting)         *)
(*   batches/machine.go 610-634  teardown (starting = nil)                 *)
(*   internal/state/apply.go 160-165 and 222-241: applyBatchEffects        *)
(*                               answers every Start the batch machine     *)
(*                               returns, in the same input, by            *)
(*                               m.start, which calls Granted or Refused;  *)
(*                               the answer's effects are run next         *)
(*   internal/state/machine.go 146, 185 Begin and Prefetch apply the       *)
(*                               effects the same way; Promote (193-203)   *)
(*                               is a separate input                       *)
(*                                                                         *)
(* A Start is answered in the input that asked for it, so no other input   *)
(* (Promote included) runs while one is unanswered. This module checks     *)
(* what that rests on: Inline = TRUE answers each Start in the input that  *)
(* emits it (the coordinator); Inline = FALSE leaves the answer to a later *)
(* input of the caller (the batches.Machine's documented API in isolation, *)
(* machine.go 62-82, which a caller that releases its lock between the     *)
(* Start and the answer would use).                                        *)
(*                                                                         *)
(* Constants:                                                              *)
(*   Inline         TRUE: the Go coordinator. FALSE: the answer is a later *)
(*                  input.                                                 *)
(*   PromoteClears  FALSE: the Go. TRUE: Promote also clears starting.     *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Inline, PromoteClears, MaxGen, MaxReq

NoSt == [kind |-> "none", gen |-> 0]

VARIABLES
    m,    \* the batches.Machine: run, gen, tk, atk, pre, starting, rq, nx, hist
    ask   \* the Starts the caller was given and has not answered

vars == <<m, ask>>

M0 == [run |-> FALSE, gen |-> 0, tk |-> 0, atk |-> 0, pre |-> 0, st |-> NoSt,
       rq |-> {}, nx |-> 0,
       hist |-> [panic |-> FALSE, stale |-> FALSE, promoted |-> FALSE, promAlt |-> FALSE]]

Init == m = M0 /\ ask = {}

\* In English: "Release the requests in R from the request table."
Rel(x, R) == [x EXCEPT !.rq = @ \ R]

\* In English: "A check.Pre failed: the Go would panic here. The model records
\* it and leaves the machine as it was."
Panic(x) == [x EXCEPT !.hist.panic = TRUE]

\* In English: "Machine.Begin (machine.go 342-352): a batch begins and asks
\* for its request. check.Pre: the previous start was answered."
BeginM(x) ==
    IF x.st # NoSt THEN Panic(x)
    ELSE [x EXCEPT !.run = TRUE, !.gen = @ + 1,
                   !.st = [kind |-> "primary", gen |-> x.gen + 1]]

\* In English: "Machine.Prefetch (machine.go 359-370): ask for the next range
\* behind the batch."
PrefetchM(x) ==
    IF x.st # NoSt THEN Panic(x)
    ELSE [x EXCEPT !.st = [kind |-> "prefetch", gen |-> x.gen]]

\* In English: "nextAlternative (gate.go 134-152): ask for an alternative
\* request for the batch."
AltM(x) ==
    IF x.st # NoSt THEN Panic(x)
    ELSE [x EXCEPT !.st = [kind |-> "alternative", gen |-> x.gen]]

\* In English: "Machine.Granted (machine.go 376-405): the table began the
\* request. The machine applies the start it holds, whichever batch asked.
\* The model flags an answer applied to a batch other than the one that
\* asked (stale)."
\* Literally: the new ticket is bound as the primary's, the alternative's or
\* the pre-queued one by the kind of m.starting; starting is cleared.
GrantM(x, f) ==
    IF x.st = NoSt THEN Panic(x)
    ELSE LET k == x.nx + 1
             y == [x EXCEPT !.rq = @ \cup {k}, !.nx = k, !.st = NoSt,
                            !.hist.stale = @ \/ f.gen # x.gen]
         IN IF x.st.kind = "primary" THEN [y EXCEPT !.tk = k]
            ELSE IF x.st.kind = "alternative"
                    THEN IF x.tk = 0 THEN Panic(x) ELSE [y EXCEPT !.atk = k]
                    ELSE [y EXCEPT !.pre = k]

\* In English: "Machine.Refused (machine.go 411-428): the table would not
\* begin the request. A refused batch is torn down."
RefuseM(x, f) ==
    IF x.st = NoSt THEN Panic(x)
    ELSE LET y == [x EXCEPT !.st = NoSt, !.hist.stale = @ \/ f.gen # x.gen]
         IN IF x.st.kind = "primary"
               THEN [Rel(y, {y.tk, y.atk, y.pre} \ {0}) EXCEPT
                       !.run = FALSE, !.tk = 0, !.atk = 0, !.pre = 0]
               ELSE y

\* In English: "Machine.Promote (machine.go 519-556), the promoting branch:
\* the pre-queued request becomes the batch. The alternative's request is
\* released, the old primary's ended; m.starting is left alone (or cleared,
\* with PromoteClears)."
PromoteM(x) ==
    [Rel(x, {x.tk, x.atk} \ {0}) EXCEPT
        !.gen = @ + 1, !.tk = x.pre, !.atk = 0, !.pre = 0, !.run = TRUE,
        !.st = IF PromoteClears THEN NoSt ELSE @,
        !.hist.promoted = TRUE,
        !.hist.promAlt = @ \/ x.atk # 0]

\* In English: "Machine.teardown (machine.go 610-634)."
TearM(x) ==
    [Rel(x, {x.tk, x.atk, x.pre} \ {0}) EXCEPT
        !.run = FALSE, !.tk = 0, !.atk = 0, !.pre = 0, !.st = NoSt]

\* In English: "The input emits a Start. Inline: the coordinator answers it
\* before the input returns, by the table's grant or refusal. Otherwise the
\* caller owes the answer."
Emit(x) ==
    IF x.st = NoSt \/ x.hist.panic THEN
        /\ m' = x
        /\ UNCHANGED ask
    ELSE IF Inline THEN
        /\ \/ m' = GrantM(x, x.st)
           \/ m' = RefuseM(x, x.st)
        /\ UNCHANGED ask
    ELSE
        /\ m' = x
        /\ ask' = ask \cup {x.st}

\* In English: "A caller that is not answering a Start asks for the next. The
\* guard (ask = {}) keeps the checks of a Start emitted over an unanswered one,
\* and of a teardown over one, out of the way: they depend on Inline in the
\* same way and are not the lead. Promote has no such guard, as in the Go."
Idle == ask = {}
Begin == Idle /\ m.gen < MaxGen /\ ~m.run /\ Emit(BeginM(m))
Prefetch == Idle /\ m.run /\ m.pre = 0 /\ Emit(PrefetchM(m))
Alt == Idle /\ m.run /\ m.tk # 0 /\ m.atk = 0 /\ Emit(AltM(m))
Promote == m.gen < MaxGen /\ m.run /\ m.pre # 0 /\ m' = PromoteM(m) /\ UNCHANGED ask
Teardown == Idle /\ m.run /\ m' = TearM(m) /\ UNCHANGED ask

\* In English: "The caller answers a Start it was given, in a later input."
SplitAnswer ==
    /\ ~Inline
    /\ \E f \in ask :
          /\ ask' = ask \ {f}
          /\ \/ m' = GrantM(m, f)
             \/ m' = RefuseM(m, f)

\* In English: "The model rests when it has issued MaxReq requests or begun
\* MaxGen batches: its bounds, not a behaviour of the code. It is enabled only
\* then, so any other state without a successor is still reported as a
\* deadlock."
Spent == (m.nx >= MaxReq \/ m.gen >= MaxGen) /\ UNCHANGED vars

Next == Spent \/ Begin \/ Prefetch \/ Alt \/ Promote \/ Teardown \/ SplitAnswer

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Invariants

\* In English: "m.starting is nil between inputs: the machine is never left
\* awaiting an answer. This is the coordinator's contract (apply.go 160-165)."
StartingNil == m.st = NoSt

\* In English: "An answer is applied only to the batch that asked: Granted
\* and Refused never bind a request to, or tear down, a batch begun after
\* the Start was emitted."
AnswerCurrent == ~m.hist.stale

\* In English: "No check.Pre of the machine fails: a Start is not emitted
\* while another awaits its answer, and an answer finds a start awaiting it."
NoPrecondPanic == ~m.hist.panic

\* In English: "Witness, not a rule: a promotion that releases a live
\* alternative request is reachable. A config that checks this fails, which
\* shows the promotion is explored."
NoPromotionOverAlt == ~m.hist.promAlt

=============================================================================
