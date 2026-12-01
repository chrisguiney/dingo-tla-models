------------------------- MODULE LedgerStateForkCandidates -------------------------
(***************************************************************************)
(* Fork-candidate concurrency: today's shape against the take window      *)
(* (M-FORKCONC).                                                           *)
(*                                                                         *)
(* Only the fork candidate's own life is modelled: the request rules, the  *)
(* range's terminal event, the hand-off to a validation goroutine, the     *)
(* switch under the intake lock with its stale guard, and the environment *)
(* steps that touch a candidate (a ledger tip move, a generation move, a   *)
(* reset, the network-ingest hold, a connection close). LedgerStateIntake  *)
(* models the rest of the intake state and has one fork worker, once; it   *)
(* cannot show two validations at once, which is the question here.        *)
(*                                                                         *)
(* Base (Mode = "base"), from 9c3aae104, ledger/fork_candidate.go:          *)
(*  [R]  startForkCandidateValidation (112-205), under CS and BF: an       *)
(*       in-flight candidate with the same tip makes the request a no-op   *)
(*       (138-141); a path on the same connection that extends it replaces *)
(*       its tail (146-151); otherwise it is discarded (151) and the new   *)
(*       one starts. It never refuses.                                     *)
(*  [D]  handleForkCandidateBlockfetchEventLocked (225-270): at BatchDone   *)
(*       ls.forkCandidate is cleared (246) and, if complete, a validation   *)
(*       goroutine is spawned (startForkCandidateWorkerLocked 272-287), all *)
(*       under BF: there is no window between fetched and spawned.         *)
(*  [S]  finishForkCandidate (289-385): validation with no lock, then CS,  *)
(*       the tip check (309) and the guard under RB (316-320: tip and      *)
(*       generation), the install and the drain on the candidate's         *)
(*       connection; on a dead connection the queue is dropped and a resync *)
(*       requested (341-356). Each spawned goroutine runs this on its own:  *)
(*       validations are concurrent, switches are serialized by CS.         *)
(*  [X]  resetChainsyncResyncState (chainsync.go:4192) and the close        *)
(*       handler (chainsync.go:1558-1561) discard ls.forkCandidate: the     *)
(*       in-flight one only. A spawned goroutine is untouched.              *)
(*                                                                         *)
(* Take (Mode = "take"): the range's terminal event parks the candidate in *)
(* fetch; the fork loop takes it (TakeCandidate) and frees the slot there.  *)
(* What a request does while a fetched candidate waits is Window:          *)
(*  "inflight" option (i): the fetched candidate is treated as base treats *)
(*             an in-flight one (no-op, tail, or discarded and replaced);  *)
(*  "slots"    option (ii): requested and fetched are separate; the base   *)
(*             rules apply to the requested slot only; fetched candidates  *)
(*             wait in a FIFO for the loop;                                *)
(*  "refuse"   the refactor head (fc9852c09, fork_candidate.go:101): a     *)
(*             request is refused while a fetched one waits; the error is  *)
(*             turned into a resync by the header site (chainsync.go       *)
(*             6908-6915, unchanged from base);                            *)
(*  "none"     the committed pull model (M-FORKPULL): accepted only when   *)
(*             nothing is requested or fetched, refused (and resynced)     *)
(*             otherwise.                                                  *)
(* Validators: "many", the loop spawns a goroutine per taken candidate     *)
(* (errgroup), as base does; "one", one fork.Switcher whose Next takes,    *)
(* validates and switches before the next take (OneSwitchAtATime).         *)
(* FetchedDiscard: a reset or the candidate's connection closing also      *)
(* drops a fetched candidate nobody has taken (the refactor head and the   *)
(* committed pull do); FALSE leaves it, as base leaves a spawned worker.   *)
(*                                                                         *)
(* Abstractions: a candidate is its id, connection, tip, tail, and the     *)
(* ledger tip and generation it was requested at; tips are a, a2 (extends  *)
(* a) and b. Validation always succeeds (it reads nothing modelled, and a  *)
(* failure is the same drop in every mode). The checks before CS          *)
(* (generation, 290 and 306) are folded into the CS step: the ledger only  *)
(* moves forward, so a candidate stale before CS is stale at CS. The      *)
(* switch is one CS step (Intake's FkBody, same drift). RequestRange       *)
(* errors and the candidate timer are the failed terminal event.           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Conns,           \* connections
    MaxReq,          \* candidate requests that start a fetch, in all
    Env,             \* environment steps allowed once each, a subset of
                     \* {"tip", "gen", "reset", "hold", "close"}
    Mode,            \* "base" or "take"
    Window,          \* take: "inflight", "slots", "refuse" or "none"
    Validators,      \* take: "many" or "one"
    FetchedDiscard,  \* take: a reset or close drops an untaken candidate
    Guard,           \* "full" (tip and generation) or "nogen" (mutation)
    RecheckHold,     \* fix (F-C7): the switch re-checks the hold under CS
    CandChecksLive   \* fix (F-C8): the switch drops a closed connection's

None == "none"
Tips == {"a", "a2", "b"}
\* a2's path starts with a's: a request for a2 extends an in-flight a.
Extends(t, u) == t = "a2" /\ u = "a"
\* In English: "No candidate" (a record, so TLC can compare it with one).
NoCand == [id |-> 0, x |-> None, t |-> None, tl |-> None, lt |-> 0, g |-> 0]
IsBase == Mode = "base"
OneSlot == Window \in {"inflight", "refuse", "none"}

VARIABLES
    live,    \* per connection: open (connmanager)
    held,    \* networkHold.held
    hph,     \* hold phase: none, flag (set before CS), disc (discard ran)
    tv, gv,  \* ledger tip version and snapshot generation
    rq,      \* the requested (in-flight) candidate, or NoCand
    fe,      \* take: fetched candidates nobody has taken (FIFO)
    wk,      \* candidates being validated (spawned or taken), not switched
    k,       \* candidates requested so far (their ids)
    sw,      \* observable: switches made, in order
    rs,      \* observable: resyncs requested on the fork path
    ran,     \* environment steps used
    fl       \* history flags the invariants read

vars == <<live, held, hph, tv, gv, rq, fe, wk, k, sw, rs, ran, fl>>

Range(s) == {s[i] : i \in DOMAIN s}

NoFl == [staleSw |-> FALSE, actClosed |-> FALSE, dispDisc |-> FALSE,
         lostReq |-> FALSE, lostReset |-> FALSE, overwrite |-> FALSE,
         overtake |-> FALSE, replace |-> FALSE, tail |-> FALSE]

Init ==
    /\ live = [x \in Conns |-> TRUE]
    /\ held = FALSE /\ hph = "none"
    /\ tv = 0 /\ gv = 0
    /\ rq = NoCand /\ fe = <<>> /\ wk = {}
    /\ k = 0 /\ sw = <<>> /\ rs = {} /\ ran = {}
    /\ fl = NoFl

-----------------------------------------------------------------------------
\* [R] a request for tip t on live connection x, from the header site
\* under CS (no request while the hold is up: S1 checks it at 416).

\* In English: "The candidate the base rules compare a request with: the
\* in-flight one; with option (i), also a fetched one nobody has taken."
Cur == IF rq # NoCand THEN rq
       ELSE IF Window = "inflight" /\ fe # <<>> THEN Head(fe) ELSE NoCand

\* In English: "The request is refused: the refactor while a fetched
\* candidate waits; the committed pull while anything is requested or
\* fetched."
Refused ==
    /\ ~IsBase
    /\ \/ Window = "refuse" /\ fe # <<>>
       \/ Window = "none" /\ (rq # NoCand \/ fe # <<>>)

Req(x, t) ==
    /\ live[x] /\ ~held
    /\ IF Refused
       THEN /\ rs' = rs \cup {[x |-> x, why |-> "refused"]}
            /\ UNCHANGED <<rq, fe, k, fl>>
       ELSE LET c == Cur IN
            IF c # NoCand /\ c.t = t
            THEN UNCHANGED <<rq, fe, k, rs, fl>>          \* same tip: no-op
            ELSE IF c # NoCand /\ c.x = x /\ Extends(t, c.t)
            THEN /\ c.tl # t                             \* tail replaced
                 /\ IF rq # NoCand
                    THEN /\ rq' = [rq EXCEPT !.tl = t] /\ UNCHANGED fe
                    ELSE /\ fe' = [fe EXCEPT ![1].tl = t] /\ UNCHANGED rq
                 /\ fl' = [fl EXCEPT !.tail = TRUE]
                 /\ UNCHANGED <<k, rs>>
            ELSE /\ k < MaxReq
                 /\ rq' = [id |-> k + 1, x |-> x, t |-> t, tl |-> None,
                           lt |-> tv, g |-> gv]
                 /\ k' = k + 1
                 /\ fe' = IF rq = NoCand /\ c # NoCand THEN Tail(fe) ELSE fe
                 /\ fl' = [fl EXCEPT !.replace = @ \/ rq # NoCand,
                                     !.lostReq = @ \/ (rq = NoCand /\ c # NoCand)]
                 /\ UNCHANGED rs
    /\ UNCHANGED <<live, held, hph, tv, gv, wk, sw, ran>>

\* [D] the range's terminal event: incomplete, failed or timed out, the
\* candidate is gone; complete, base spawns its validation goroutine in the
\* same BF hold, take parks it for the loop (Park, take.go:96: one slot
\* except with option (ii)).
Done ==
    /\ rq # NoCand
    /\ rq' = NoCand
    /\ \/ UNCHANGED <<fe, wk, fl>>
       \/ /\ IsBase
          /\ wk' = wk \cup {rq}
          /\ UNCHANGED <<fe, fl>>
       \/ /\ ~IsBase
          /\ fe' = IF OneSlot THEN <<rq>> ELSE Append(fe, rq)
          /\ fl' = [fl EXCEPT !.overwrite = @ \/ (OneSlot /\ fe # <<>>)]
          /\ UNCHANGED wk
    /\ UNCHANGED <<live, held, hph, tv, gv, k, sw, rs, ran>>

\* The fork loop takes the oldest fetched candidate (TakeCandidate frees its
\* slot) and hands it to a validation goroutine; one Switcher takes only
\* when it has no candidate.
Take ==
    /\ ~IsBase /\ fe # <<>>
    /\ Validators = "many" \/ wk = {}
    /\ wk' = wk \cup {Head(fe)}
    /\ fe' = Tail(fe)
    /\ UNCHANGED <<live, held, hph, tv, gv, rq, k, sw, rs, ran, fl>>

\* [S] the validated candidate c's switch, one CS step: dropped by a fix,
\* by the tip check, or by the guard (tip and, unless "nogen", generation);
\* otherwise the ledger moves to it (the tip version advances, which makes
\* every other pending candidate stale), and it drains on c.x: a dispatch
\* on a live connection, a resync on a dead one.
Switch(c) ==
    /\ wk' = wk \ {c}
    /\ LET skip == \/ CandChecksLive /\ ~live[c.x]
                   \/ RecheckHold /\ held
                   \/ c.lt # tv
                   \/ Guard = "full" /\ c.g # gv
       IN IF skip
          THEN UNCHANGED <<tv, sw, rs, fl>>
          ELSE /\ tv' = tv + 1
               /\ sw' = Append(sw, [id |-> c.id, t |-> c.t, tl |-> c.tl])
               /\ rs' = IF live[c.x] THEN rs
                        ELSE rs \cup {[x |-> c.x, why |-> "drain"]}
               /\ fl' = [fl EXCEPT
                          !.staleSw = @ \/ c.g # gv,
                          !.dispDisc = @ \/ (live[c.x] /\ hph = "disc"),
                          !.actClosed = @ \/ ~live[c.x],
                          !.overtake = @ \/ \E d \in wk \cup Range(fe) : d.id < c.id]
    /\ UNCHANGED <<live, held, hph, gv, rq, fe, k, ran>>

-----------------------------------------------------------------------------
\* Environment, each step at most once.

Once(e) == e \in Env /\ e \notin ran /\ ran' = ran \cup {e}

\* In English: "Drop untaken fetched candidates matching P (take, with
\* FetchedDiscard), recording that a fetched candidate was lost."
DropFetched(P(_)) ==
    LET keep == SelectSeq(fe, LAMBDA c : ~P(c)) IN
    /\ fe' = IF ~IsBase /\ FetchedDiscard THEN keep ELSE fe
    /\ fl' = [fl EXCEPT !.lostReset = @ \/ (~IsBase /\ FetchedDiscard /\ keep # fe)]

\* The ledger tip moves (forged sibling, applied peer rollback).
TipMove ==
    /\ Once("tip") /\ tv' = tv + 1
    /\ UNCHANGED <<live, held, hph, gv, rq, fe, wk, k, sw, rs, fl>>

\* A new snapshot generation at the same tip point (epoch transition).
GenMove ==
    /\ Once("gen") /\ gv' = gv + 1
    /\ UNCHANGED <<live, held, hph, tv, rq, fe, wk, k, sw, rs, fl>>

\* [X] a reset that moves neither tip nor generation (admission
\* invalidation, Mithril-boundary rejection, the rollback-loop break,
\* recovery).
Reset ==
    /\ Once("reset") /\ rq' = NoCand
    /\ DropFetched(LAMBDA c : TRUE)
    /\ UNCHANGED <<live, held, hph, tv, gv, wk, k, sw, rs>>

\* [S12] HoldNetworkIngest: the flag before CS, then the discard (a reset).
HoldFlag ==
    /\ Once("hold") /\ held' = TRUE /\ hph' = "flag"
    /\ UNCHANGED <<live, tv, gv, rq, fe, wk, k, sw, rs, fl>>
HoldDiscard ==
    /\ hph = "flag" /\ hph' = "disc" /\ rq' = NoCand
    /\ DropFetched(LAMBDA c : TRUE)
    /\ UNCHANGED <<live, held, tv, gv, wk, k, sw, rs, ran>>

\* [X] connection x closes and its close handler runs.
Close(x) ==
    /\ live[x] /\ Once("close")
    /\ live' = [live EXCEPT ![x] = FALSE]
    /\ rq' = IF rq.x = x THEN NoCand ELSE rq
    /\ DropFetched(LAMBDA c : c.x = x)
    /\ UNCHANGED <<held, hph, tv, gv, wk, k, sw, rs>>

-----------------------------------------------------------------------------
\* In English: "Nothing is requested, fetched or being validated."
Quiet == rq = NoCand /\ fe = <<>> /\ wk = {}

Next ==
    \/ \E x \in Conns, t \in Tips : Req(x, t)
    \/ Done \/ Take \/ \E c \in wk : Switch(c)
    \/ TipMove \/ GenMove \/ Reset \/ HoldFlag \/ HoldDiscard
    \/ \E x \in Conns : Close(x)
    \/ (Quiet /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ rq = NoCand \/ rq.id \in 1..MaxReq
    /\ Len(fe) <= MaxReq /\ Cardinality(wk) <= MaxReq
    /\ k \in 0..MaxReq

\* In English: "No switch to a candidate whose ledger generation moved
\* since it was requested (a moved tip is caught by the tip check)."
NoStaleSwitch == ~fl.staleSw

\* In English: "F-C7: no dispatch after the hold's discard ran."
HoldDrains == ~fl.dispDisc

\* In English: "F-C8: the switch never acts for a closed connection."
NoActionAfterClose == ~fl.actClosed

\* In English: "CandidateNotLost, restated for base's shape: a candidate
\* whose bodies all arrived is validated (and switched to or dropped by the
\* stale guard). No request discards it, and neither does a reset or a
\* close (base's resets and closes reach only the in-flight candidate)."
NotLostToRequest == ~fl.lostReq
NotLostToReset == ~fl.lostReset

\* In English: "One fetched slot is never overwritten (take.go:101's
\* check.Pre(s.fetched == nil) in Park)."
ParkIntoEmpty == ~fl.overwrite

\* Behaviours of base that the one-Switcher pull removes. Each fails in
\* base (a witness that base has it) and holds in the committed pull.
\* In English: "No candidate is switched while an earlier-fetched one is
\* still waiting or being validated."
NoOvertake == ~fl.overtake
\* In English: "At most one candidate is being validated."
OneSwitchAtATime == Cardinality(wk) <= 1
\* In English: "No request replaces an in-flight candidate."
NoReplace == ~fl.replace
\* In English: "No request extends a candidate with a tail."
NoTail == ~fl.tail
\* In English: "No request is refused."
NoRefusal == \A r \in rs : r.why # "refused"
=============================================================================
