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
(*                                                                         *)
(* The code (dingo ledgerstate-refactor c86ed268f) is option (ii) with     *)
(* "many" and FetchedDiscard FALSE (TakeSlots): Park appends to a FIFO     *)
(* (batches/take.go:99-107); runForkLoop takes the oldest and runs         *)
(* fork.Switcher.Switch on an errgroup goroutine of its own                *)
(* (fork_switch.go:103-129); DiscardCandidate drops the requested slot     *)
(* only (batches/forget.go:143-163). Validations run concurrently. Each    *)
(* switch then takes CS for its whole body (switchForkCandidate,           *)
(* fork_candidate.go:250-334): the tip check (259), the rollback with its  *)
(* preflight (262-281; rollbackMutex, state.go:5354-5365: tip and          *)
(* generation re-checked under the chain's barrier right before the        *)
(* truncation), the install (282) and the drain (329). So the switches     *)
(* are serialised from the tip check to the end of the install, and the    *)
(* preflight and the rollback are one rollbackMutex hold.                  *)
(*                                                                         *)
(* Shutdown (Env "shut"; DESIGN-fetch-queue.md 35.21): LedgerState.Close   *)
(* stores closed (state.go:3419; under rollbackMutex in 35.21 #1, so not   *)
(* inside a preflight-and-rollback hold), discards the requested slot and  *)
(* closes the pump (3428), which drops the untaken fetched candidates and  *)
(* makes TakeCandidate refuse; a terminal event after closed parks         *)
(* nothing (fork_candidate.go:240). Shutdown says where a switch refuses   *)
(* once closed: "none" (the code: nowhere), "check" (35.21 #1: the         *)
(* preflight; Install never refuses, 35.21 #2), "install" (mutation: at    *)
(* Install). PumpCloseWaits: "none" (the code: Pump.Close right after the  *)
(* store), "cs" (35.21 #4's premise: Close waits for intake, the CS lock,  *)
(* to be free before Pump.Close).                                          *)
(*                                                                         *)
(* The refactor head's Close (dingo ledgerstate-refactor b721cba87,        *)
(* ledger/state.go:3471): markClosed stores closed under rollbackMutex     *)
(* (4511), Seal (3507) drops the candidate and the untaken forks and       *)
(* wakes the fork loop, and forkLoopWG.Wait (3654) runs on a goroutine     *)
(* CONCURRENTLY with Client.Close (3665: blockfetch/client.go:458), which  *)
(* stops the batch loop, quiesces the runs in progress and the deadline    *)
(* driver, and last applies Machine.Close (state/machine.go:438); from     *)
(* then on Machine.Install returns ErrClosed (247; client.go:394), so a    *)
(* switch past its preflight that has not reached Install yet leaves the   *)
(* chain at the ancestor (fork_candidate.go:83-160, outcome                *)
(* install_failed). Seal alone does not refuse Install (a switch that      *)
(* passed its preflight still installs), so NoInstallAfterPumpClose is     *)
(* not a property of this shape. ClientClose says what Client.Close waits  *)
(* for before Machine.Close: "none" (the model before the refactor head:   *)
(* no Client.Close), "free" (the code: nothing), "loop" (fix A:            *)
(* forkLoopWG joined first; covers the switches runForkLoop started),      *)
(* "cs" (fix B: CS taken and released once after closed is stored; covers  *)
(* every switch), "track" (fix C: the fork-validation tracker,             *)
(* fork.Validations, drained; covers every switch, as switchFork Starts    *)
(* it). Outside is the set of candidate ids whose switch runs outside the  *)
(* fork loop (TestForkSwitchRacesClose, fork_close_test.go:70-115; no      *)
(* production caller): the join of the loop does not cover them.           *)
(* FetchedDiscard: a reset or the candidate's connection closing also      *)
(* drops a fetched candidate nobody has taken (the refactor head and the   *)
(* committed pull do); FALSE leaves it, as base leaves a spawned worker.   *)
(*                                                                         *)
(* Abstractions: a candidate is its id, connection, tip, tail, and the     *)
(* ledger tip and generation it was requested at; tips are a, a2 (extends  *)
(* a) and b. Validation always succeeds (it reads nothing modelled, and a  *)
(* failure is the same drop in every mode). The checks before CS          *)
(* (Switch's generation reads, switcher.go:98 and 111, and validation's    *)
(* tip read, fork_candidate.go:409) are folded into the tip check under   *)
(* CS: the ledger only moves forward, so a candidate stale before CS is   *)
(* stale at CS. The switch is three steps: Enter (validation done, CS     *)
(* taken, the tip check), Rollback (the preflight and the rollback, one   *)
(* rollbackMutex hold; the tip moves to the ancestor) and Install (the    *)
(* install and the drain; the tip moves to the fork's; CS released).       *)
(* A tip move (TipMove) is any chain change, including block-fetch adds,  *)
(* which take no CS, so it may land inside a switch. The steps the code   *)
(* runs under CS (a request at the header site, a reset, the hold's        *)
(* discard, a close handler) wait while a switch holds CS. SwitchLock      *)
(* "none" (mutation) drops CS from the switch. RequestRange errors and the *)
(* candidate timer are the failed terminal event.                          *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Conns,           \* connections
    MaxReq,          \* candidate requests that start a fetch, in all
    Env,             \* environment steps allowed once each, a subset of
                     \* {"tip", "gen", "reset", "hold", "close", "shut"}
    Mode,            \* "base" or "take"
    Window,          \* take: "inflight", "slots", "refuse", "none", or
                     \* "oneslot" (mutation: "slots" with one fetched slot)
    Validators,      \* take: "many" or "one"
    FetchedDiscard,  \* take: a reset or close drops an untaken candidate
    Guard,           \* "full" (tip and generation) or "nogen" (mutation)
    RecheckHold,     \* fix (F-C7): the switch re-checks the hold under CS
    CandChecksLive,  \* fix (F-C8): the switch drops a closed connection's
    SwitchLock,      \* "cs" (the code) or "none" (mutation: no CS)
    Shutdown,        \* "none", "check" or "install" (header)
    PumpCloseWaits,  \* "none" or "cs" (header)
    ClientClose,     \* "none", "free", "loop", "cs" or "track" (header)
    Outside          \* ids of candidates switched outside the fork loop

None == "none"
Tips == {"a", "a2", "b"}
\* a2's path starts with a's: a request for a2 extends an in-flight a.
Extends(t, u) == t = "a2" /\ u = "a"
\* In English: "No candidate" (a record, so TLC can compare it with one).
NoCand == [id |-> 0, x |-> None, t |-> None, tl |-> None, lt |-> 0, g |-> 0]
IsBase == Mode = "base"
OneSlot == Window \in {"inflight", "refuse", "none", "oneslot"}
Locked == SwitchLock = "cs"
Ids == 1..MaxReq

VARIABLES
    live,    \* per connection: open (connmanager)
    held,    \* networkHold.held
    hph,     \* hold phase: none, flag (set before CS), disc (discard ran)
    tv, gv,  \* ledger tip version and snapshot generation
    rq,      \* the requested (in-flight) candidate, or NoCand
    fe,      \* take: fetched candidates nobody has taken (FIFO)
    wk,      \* candidates being validated or switched (spawned or taken)
    at,      \* per candidate id: where its switch is (see Enter)
    cs,      \* the id of the switch holding CS, 0 when none does
    closed,  \* LedgerState.closed (Env "shut")
    pcl,     \* the pump is closed (Pump.Close ran)
    k,       \* candidates requested so far (their ids)
    sw,      \* observable: switches made, in order
    rs,      \* observable: resyncs requested on the fork path
    ran,     \* environment steps used
    fl       \* history flags the invariants read

vars == <<live, held, hph, tv, gv, rq, fe, wk, at, cs, closed, pcl, k, sw, rs,
          ran, fl>>

Range(s) == {s[i] : i \in DOMAIN s}

NoFl == [staleSw |-> FALSE, actClosed |-> FALSE, dispDisc |-> FALSE,
         lostReq |-> FALSE, lostReset |-> FALSE, overwrite |-> FALSE,
         overtake |-> FALSE, replace |-> FALSE, tail |-> FALSE,
         rbIntl |-> FALSE, rbClose |-> FALSE, rbDrop |-> FALSE,
         instLate |-> FALSE, instPump |-> FALSE,
         cc |-> FALSE, ccUnder |-> FALSE]

Init ==
    /\ live = [x \in Conns |-> TRUE]
    /\ held = FALSE /\ hph = "none"
    /\ tv = 0 /\ gv = 0
    /\ rq = NoCand /\ fe = <<>> /\ wk = {}
    /\ at = [i \in Ids |-> "val"] /\ cs = 0
    /\ closed = FALSE /\ pcl = FALSE
    /\ k = 0 /\ sw = <<>> /\ rs = {} /\ ran = {}
    /\ fl = NoFl

\* In English: "CS is free: a step the code runs under CS may start." With
\* SwitchLock "none" no switch takes CS, so this is always true.
CsFree == cs = 0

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
    /\ live[x] /\ ~held /\ CsFree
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
    /\ UNCHANGED <<live, held, hph, tv, gv, wk, at, cs, closed, pcl, sw, ran>>

\* [D] the range's terminal event: incomplete, failed or timed out, the
\* candidate is gone; complete, base spawns its validation goroutine in the
\* same BF hold, take parks it for the loop (Park, take.go:99-107: appended
\* to the FIFO with option (ii); one slot otherwise). Once closed nothing
\* is parked (fork_candidate.go:240).
\* In English for overwrite: "the park did not queue the candidate behind
\* every waiting one" (with one slot: the slot was not empty).
Done ==
    /\ rq # NoCand
    /\ rq' = NoCand
    /\ \/ UNCHANGED <<fe, wk, fl>>
       \/ /\ IsBase /\ ~closed
          /\ wk' = wk \cup {rq}
          /\ UNCHANGED <<fe, fl>>
       \/ /\ ~IsBase /\ ~closed
          /\ fe' = IF OneSlot THEN <<rq>> ELSE Append(fe, rq)
          /\ fl' = [fl EXCEPT !.overwrite = @ \/ fe' # Append(fe, rq)]
          /\ UNCHANGED wk
    /\ UNCHANGED <<live, held, hph, tv, gv, at, cs, closed, pcl, k, sw, rs, ran>>

\* The fork loop takes the oldest fetched candidate (TakeCandidate frees its
\* slot) and hands it to a validation goroutine; one Switcher takes only
\* when it has no candidate. A closed pump refuses the take.
Take ==
    /\ ~IsBase /\ fe # <<>> /\ ~pcl
    /\ Validators = "many" \/ wk = {}
    /\ wk' = wk \cup {Head(fe)}
    /\ fe' = Tail(fe)
    /\ UNCHANGED <<live, held, hph, tv, gv, rq, at, cs, closed, pcl, k, sw, rs,
                   ran, fl>>

\* [S] the switch of validated candidate c, in three steps.
\* at[c.id]: "val" validating (no lock); "pre" past the tip check, holding
\* CS; "inst" rolled back, holding CS until its install ends; "late" the
\* same, rolled back with closed already set and nothing refusing on it.

\* In English: "Install is refused: with Shutdown "install" (mutation) once
\* closed is set; with ClientClose once Machine.Close ran (state/machine.go
\* 247, ErrClosed), and the refusal is an error, not a wait." Literally: the
\* mutation's test, or fl.cc, which ShutClient sets.
Refuses == (Shutdown = "install" /\ closed) \/ fl.cc

\* In English: "c's switch leaves: CS released, c gone."
Leave(c) ==
    /\ wk' = wk \ {c}
    /\ at' = [at EXCEPT ![c.id] = "val"]
    /\ cs' = 0

\* Enter: validation done; CS taken; dropped by a fix or the tip check
\* (fork_candidate.go:259).
Enter(c) ==
    /\ at[c.id] = "val" /\ CsFree
    /\ LET skip == \/ CandChecksLive /\ ~live[c.x]
                   \/ RecheckHold /\ held
                   \/ c.lt # tv
       IN IF skip
          THEN /\ wk' = wk \ {c} /\ UNCHANGED <<at, cs>>
          ELSE /\ at' = [at EXCEPT ![c.id] = "pre"]
               /\ cs' = IF Locked THEN c.id ELSE 0
               /\ UNCHANGED wk
    /\ UNCHANGED <<live, held, hph, tv, gv, rq, fe, closed, pcl, k, sw, rs, ran,
                   fl>>

\* Rollback: the preflight under rollbackMutex (tip and, unless "nogen",
\* generation; closed with "check"), then the rollback to the ancestor:
\* the tip moves, which makes every other pending candidate stale.
\* Close's store of closed is a step of its own, so it never falls inside
\* this hold (35.21 #1).
Rollback(c) ==
    /\ at[c.id] = "pre"
    /\ LET stale == \/ c.lt # tv
                    \/ Guard = "full" /\ c.g # gv
                    \/ Shutdown = "check" /\ closed
       IN IF stale
          THEN /\ Leave(c) /\ UNCHANGED <<tv, fl>>
          ELSE /\ tv' = tv + 1
               /\ at' = [at EXCEPT ![c.id] = IF closed THEN "late" ELSE "inst"]
               /\ fl' = [fl EXCEPT
                          !.staleSw = @ \/ c.g # gv,
                          !.rbClose = @ \/ closed,
                          !.rbIntl = @ \/ \E d \in wk \ {c} : at[d.id] \in {"inst", "late"}]
               /\ UNCHANGED <<wk, cs>>
    /\ UNCHANGED <<live, held, hph, gv, rq, fe, closed, pcl, k, sw, rs, ran>>

\* Install: the fork's blocks are queued and flushed (the tip moves to the
\* fork's), and the tail drains on c.x: a dispatch on a live connection, a
\* resync on a dead one. With "install" (mutation) it refuses once closed,
\* leaving the chain rolled back without the fork.
Install(c) ==
    /\ at[c.id] \in {"inst", "late"}
    /\ Leave(c)
    /\ IF Refuses
       THEN /\ fl' = [fl EXCEPT !.rbDrop = TRUE]
            /\ UNCHANGED <<tv, sw, rs>>
       ELSE /\ tv' = tv + 1
            /\ sw' = Append(sw, [id |-> c.id, t |-> c.t, tl |-> c.tl])
            /\ rs' = IF live[c.x] THEN rs
                     ELSE rs \cup {[x |-> c.x, why |-> "drain"]}
            /\ fl' = [fl EXCEPT
                       !.dispDisc = @ \/ (live[c.x] /\ hph = "disc"),
                       !.actClosed = @ \/ ~live[c.x],
                       !.instLate = @ \/ at[c.id] = "late",
                       !.instPump = @ \/ pcl,
                       !.overtake = @ \/ \E d \in (wk \ {c}) \cup Range(fe) : d.id < c.id]
    /\ UNCHANGED <<live, held, hph, gv, rq, fe, closed, pcl, k, ran>>

-----------------------------------------------------------------------------
\* Environment, each step at most once.

Once(e) == e \in Env /\ e \notin ran /\ ran' = ran \cup {e}

\* In English: "Drop untaken fetched candidates matching P (take, with
\* FetchedDiscard), recording that a fetched candidate was lost."
DropFetched(P(_)) ==
    LET keep == SelectSeq(fe, LAMBDA c : ~P(c)) IN
    /\ fe' = IF ~IsBase /\ FetchedDiscard THEN keep ELSE fe
    /\ fl' = [fl EXCEPT !.lostReset = @ \/ (~IsBase /\ FetchedDiscard /\ keep # fe)]

Env0 == <<at, cs, closed, pcl>>

\* The chain tip moves (forged sibling, applied peer rollback, a block-fetch
\* add): no CS, so it may land between a switch's tip check and preflight.
TipMove ==
    /\ Once("tip") /\ tv' = tv + 1
    /\ UNCHANGED <<live, held, hph, gv, rq, fe, wk, Env0, k, sw, rs, fl>>

\* A new snapshot generation at the same tip point (epoch transition).
GenMove ==
    /\ Once("gen") /\ gv' = gv + 1
    /\ UNCHANGED <<live, held, hph, tv, rq, fe, wk, Env0, k, sw, rs, fl>>

\* [X] a reset under CS that moves neither tip nor generation (admission
\* invalidation, Mithril-boundary rejection, the rollback-loop break,
\* recovery).
Reset ==
    /\ Once("reset") /\ CsFree /\ rq' = NoCand
    /\ DropFetched(LAMBDA c : TRUE)
    /\ UNCHANGED <<live, held, hph, tv, gv, wk, Env0, k, sw, rs>>

\* [S12] HoldNetworkIngest: the flag before CS, then the discard (a reset,
\* under CS).
HoldFlag ==
    /\ Once("hold") /\ held' = TRUE /\ hph' = "flag"
    /\ UNCHANGED <<live, tv, gv, rq, fe, wk, Env0, k, sw, rs, fl>>
HoldDiscard ==
    /\ hph = "flag" /\ CsFree /\ hph' = "disc" /\ rq' = NoCand
    /\ DropFetched(LAMBDA c : TRUE)
    /\ UNCHANGED <<live, held, tv, gv, wk, Env0, k, sw, rs, ran>>

\* [X] connection x closes and its close handler runs under CS.
Close(x) ==
    /\ live[x] /\ CsFree /\ Once("close")
    /\ live' = [live EXCEPT ![x] = FALSE]
    /\ rq' = IF rq.x = x THEN NoCand ELSE rq
    /\ DropFetched(LAMBDA c : c.x = x)
    /\ UNCHANGED <<held, hph, tv, gv, wk, Env0, k, sw, rs>>

\* LedgerState.Close: closed stored (under rollbackMutex with "check": no
\* preflight-and-rollback hold is open, as Rollback is one step), the
\* requested slot discarded, the untaken candidates dropped.
ShutStore ==
    /\ Once("shut") /\ closed' = TRUE
    /\ rq' = NoCand /\ fe' = <<>>
    /\ UNCHANGED <<live, held, hph, tv, gv, wk, at, cs, pcl, k, sw, rs, fl>>

\* Pump.Close: at once ("none", the code), or once no switch holds CS
\* ("cs"; with SwitchLock "none", once none is past its tip check).
ShutPump ==
    /\ closed /\ ~pcl
    /\ PumpCloseWaits = "cs" =>
          CsFree /\ \A c \in wk : at[c.id] = "val"
    /\ pcl' = TRUE
    /\ UNCHANGED <<live, held, hph, tv, gv, rq, fe, wk, at, cs, closed, k, sw,
                   rs, ran, fl>>

\* In English: "Client.Close may reach Machine.Close: what it waits for
\* before that is ClientClose (see the header)." Literally: a CASE on the
\* constant; "loop" waits for every switch the fork loop started to return
\* (wk holds the in-loop ones and those in Outside), "cs" for CS to be free
\* and no switch to be past its tip check, "track" for wk to be empty.
ClientIdle ==
    CASE ClientClose = "free" -> TRUE
      [] ClientClose = "loop" -> \A c \in wk : c.id \in Outside
      [] ClientClose = "cs" -> CsFree /\ \A c \in wk : at[c.id] = "val"
      [] ClientClose = "track" -> wk = {}
      [] OTHER -> FALSE

\* Client.Close's last step (client.go:458-476, Machine.Close), after Seal
\* woke the loop (pcl) and closed was stored. ccUnder records a switch that
\* is rolled back and has not installed yet: its Install is refused.
ShutClient ==
    /\ ClientClose # "none" /\ closed /\ pcl /\ ~fl.cc /\ ClientIdle
    /\ fl' = [fl EXCEPT !.cc = TRUE,
                        !.ccUnder = \E c \in wk : at[c.id] \in {"inst", "late"}]
    /\ UNCHANGED <<live, held, hph, tv, gv, rq, fe, wk, at, cs, closed, pcl, k,
                   sw, rs, ran>>

-----------------------------------------------------------------------------
\* In English: "Nothing is requested, fetched or being switched."
Quiet == rq = NoCand /\ fe = <<>> /\ wk = {}

Next ==
    \/ \E x \in Conns, t \in Tips : Req(x, t)
    \/ Done \/ Take
    \/ \E c \in wk : Enter(c) \/ Rollback(c) \/ Install(c)
    \/ TipMove \/ GenMove \/ Reset \/ HoldFlag \/ HoldDiscard
    \/ \E x \in Conns : Close(x)
    \/ ShutStore \/ ShutPump \/ ShutClient
    \/ (Quiet /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ rq = NoCand \/ rq.id \in Ids
    /\ Len(fe) <= MaxReq /\ Cardinality(wk) <= MaxReq
    /\ k \in 0..MaxReq
    /\ at \in [Ids -> {"val", "pre", "inst", "late"}]
    /\ cs \in 0..MaxReq
    /\ \A i \in Ids : at[i] # "val" => \E c \in wk : c.id = i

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

\* In English: "Park queues the candidate behind every one still waiting:
\* none is overwritten or reordered (take.go:99-107 appends to the FIFO;
\* in a one-slot window, the slot was empty)."
ParkIntoEmpty == ~fl.overwrite
\* In English: "At most one fetched candidate waits (the one-slot shape the
\* FIFO replaced; not a property of the code)."
OneFetched == Len(fe) <= 1

\* What the code guarantees for concurrent switches. Validations overlap;
\* CS, held from the tip check to the end of the install, serialises the
\* rest.
\* In English: "At most one switch is past its tip check and before the
\* end of its install."
SwitchesSerial == Cardinality({c \in wk : at[c.id] # "val"}) <= 1
\* In English: "No switch rolls the chain back while another switch is
\* between its rollback and its install."
NoInterleavedRollback == ~fl.rbIntl

\* 35.21 at shutdown, as LedgerStateBlockFetch states them, with the switches
\* concurrent.
\* In English: "No switch rolls the chain back once closed is set."
NoRollbackAfterClosed == ~fl.rbClose
\* In English: "No switch rolls back and then drops its fork: the chain never
\* rests at the ancestor for a switch that passed its preflight." Literally:
\* no Install is refused after a Rollback, whoever refuses (the mutation's
\* test at Install, or Client.Close, ClientClose).
RollbackInstalls == ~fl.rbDrop
\* In English: "No switch whose preflight ran once closed was set installs."
NoInstallAfterClosedCheck == ~fl.instLate
\* In English: "35.21 #4's premise: no install after Pump.Close."
NoInstallAfterPumpClose == ~fl.instPump
\* In English: "Client.Close does not reach Machine.Close while a switch
\* sits between its rollback and its install."
NoCloseUnderSwitch == ~fl.ccUnder
\* Reachability probe (its Bug configs must fail it): "Machine.Close never
\* follows a switch that installed." It holds nowhere a switch can finish
\* before Client.Close; failing shows the passing configs do reach a switch
\* that installs and then a Client.Close, so their invariants are not vacuous.
ClientCloseAfterSwitch == ~(fl.cc /\ sw # <<>>)

\* Behaviours of base that the one-Switcher pull removes. Each fails in
\* base (a witness that base has it) and holds in the committed pull.
\* Option (ii) with a goroutine per candidate, the code, keeps every one
\* (TakeSlotsOvertakeBug, TakeSlotsConcurrentBug, TakeSlotsTailBug).
\* In English: "No candidate is switched while an earlier-fetched one is
\* still waiting or being validated."
NoOvertake == ~fl.overtake
\* In English: "At most one candidate is being validated or switched (the
\* serial fork loop)."
OneSwitchAtATime == Cardinality(wk) <= 1
\* In English: "No request replaces an in-flight candidate."
NoReplace == ~fl.replace
\* In English: "No request extends a candidate with a tail."
NoTail == ~fl.tail
\* In English: "No request is refused."
NoRefusal == \A r \in rs : r.why # "refused"
=============================================================================
