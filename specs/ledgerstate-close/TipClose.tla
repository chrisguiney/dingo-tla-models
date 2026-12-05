----------------------------- MODULE TipClose -----------------------------
(***************************************************************************)
(* The lifecycle of Dingo's tip shell (ledger/internal/tip): what Close    *)
(* refuses, what it waits for, and when the ledger's closed flag is        *)
(* stored. Two shapes, chosen by the constant Shape:                       *)
(*                                                                         *)
(*   Shape = "seal"   the code at dingo ledgerstate-writer ecf30968c.      *)
(*     LedgerState.Close (ledger/state.go 3442) calls markClosed           *)
(*     (ledger/tip_turns.go 109-120): StartTurn(Boundary, Close), Seal,    *)
(*     closed.Store(true), turn.End. Seal (tip/shell.go 188-196,           *)
(*     turns/machine.go 262-271) only sets a flag; the flag refuses a      *)
(*     Boundary request of kind ForkSwitch and nothing else                *)
(*     (turns/machine.go 176). The shell has no Close: nothing waits for   *)
(*     its handles. Close then stops the pipeline and joins the apply loop *)
(*     (state.go 3522-3607).                                               *)
(*                                                                         *)
(*   Shape = "close"  the proposed single tip.Shell.Close(ctx) of Q24      *)
(*     (development-guidelines 0.10.0 / 0.11.0): one input refuses every   *)
(*     later top-level turn request and every queued ticket (ErrClosed),   *)
(*     then waits until no turn is held, then refuses new transitions,     *)
(*     publications and pins and every parked writer, then waits for the   *)
(*     open ones; it returns with no handle outstanding. The facade stores *)
(*     closed after it returns, then closes the other components. A        *)
(*     transition a rollback must leave open (d3cc63596: the nonce repair  *)
(*     failed, state.go ~5101 at 771d2e7df) is ended by a Poison input     *)
(*     that turns it into permanent machine state (fenced).                *)
(*                                                                         *)
(*   Q24b, the user's rulings on the first pass (the close shape with the  *)
(*     features below in Mut; Go re-read at dingo ledgerstate-writer       *)
(*     8c87b0061, where the lines cited here hold unchanged):              *)
(*     Ordered     LedgerState.Close is one ordered sequence: stop the     *)
(*                 rollback sources and join them, stop the apply loop and *)
(*                 the turnless transitions and join them (their in-flight *)
(*                 write turns finish and publish), then tip.Close, then   *)
(*                 store closed. Without it: the first pass's order        *)
(*                 (tip.Close first, the producers run on until refused).  *)
(*     OneInput    tip.Close is one machine input: refuse every new        *)
(*                 request (turns and handles), every queued ticket and    *)
(*                 every parked writer; then wait until idle. Without it:  *)
(*                 two inputs (refuse turns; once no turn is held, refuse  *)
(*                 handles).                                               *)
(*     Deadline    Close's one deadline (ctx) is armed at its first step   *)
(*                 and may end at any later time; tip.Close's waits end    *)
(*                 with an error naming what is outstanding.               *)
(*     Lane        a chunk holding the write turn may block on a full      *)
(*                 ordered lane (F-W5) whose subscriber never drains       *)
(*                 (laneStuck); it abandons the publish once the deadline  *)
(*                 ends (mutation IgnoreCtx: it does not).                 *)
(*     MachineFence  the failed nonce repair calls Shell.Fence() (machine  *)
(*                 state) and then Transition.End(); without it, the       *)
(*                 first pass's Transition.Fence() (one input). Mutation   *)
(*                 EndThenFence swaps the two calls.                       *)
(*                                                                         *)
(* Goroutines (each is a process, one step per shell input or local step): *)
(*   apply   the apply loop: Chunks chunks, each Request(Write, Chunk)     *)
(*           (tip_commit.go 37-91), commit inside the turn, End, then      *)
(*           StartPublish (state.go 2596-2611) and End.                    *)
(*   rb      one rollback (PeerRewind, Reconcile, ...): StartTurn(Boundary)*)
(*           (tip_turns.go 126-140), the validation transition (state.go   *)
(*           4872 at 771d2e7df), the write turn inside the boundary        *)
(*           (Turn.StartWrite), the truncation commit, then the nonce      *)
(*           repair, the publication and the transition's End (state.go    *)
(*           5219-5225 at 771d2e7df), End of the boundary.                 *)
(*   fork    a fork switch: reads closed (fork_candidate.go 111), then     *)
(*           StartTurn(Boundary, ForkSwitch) (state.go 5467-5474).         *)
(*   hdr     header admission: StartPin (tip/shell.go 198-213), End.       *)
(*   val     a turnless validation transition (tip_transition.go 18-27).   *)
(*   closer  LedgerState.Close.                                            *)
(*                                                                         *)
(* Abstracted: the shell's leaf mutex (each input is one atomic step, as   *)
(* in LedgerWrite); the Commit handle (it lives inside the write turn, and *)
(* Leave is refused while it is open, so a wait for the turn is a wait for *)
(* the commit); the chain, the durable tip and every lock that is not a    *)
(* turn; the downstream components' own Close (one join step); the        *)
(* context deadline unless Deadline is on (without it Close's waits are    *)
(* unbounded, so a wait that never ends shows up as a deadlock).           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Shape,   \* "seal" (ecf30968c) or "close" (Q24)
    Mut,     \* mutations of the close shape, see ASSUME
    Chunks,  \* chunks the apply loop attempts (0 = no apply loop)
    RbOn,    \* TRUE: one rollback may run
    ForkOn,  \* TRUE: one fork switch may run
    PinOn,   \* TRUE: one header admission takes a pin
    ValOn,   \* TRUE: one turnless validation transition runs
    Keep     \* TRUE: the rollback's nonce repair may fail (d3cc63596)

ASSUME Shape \in {"seal", "close"}
ASSUME Chunks \in 0..2
ASSUME {RbOn, ForkOn, PinOn, ValOn, Keep} \subseteq BOOLEAN
\* The mutations (each a single change to the close shape):
\*   CloseNoWait       Close returns without waiting for held handles
\*   CloseKeepsQueue   Close refuses later requests but not queued tickets
\*   RefuseSwitchOnly  Close refuses only a ForkSwitch request (today's rule)
\*   ClosedEarly       the facade stores closed before tip.Close drains
\*   CloseInTurn       the facade holds a Close boundary turn around
\*                     tip.Close, which waits for every turn (P10's shape)
\*   CloseInTurnExempt as CloseInTurn, but Close does not wait for the
\*                     caller's own Close turn
\*   KeepOpen          the failed nonce repair leaves its transition open
\*                     (the code at d3cc63596) instead of Poison
\*   IgnoreCtx         a write holder blocked on the lane does not observe
\*                     the ended deadline (needs Lane)
\*   EndThenFence      the failed repair ends its transition before it
\*                     fences (needs MachineFence)
\* and the Q24b features of the header (Ordered, OneInput, Deadline, Lane,
\* MachineFence), which are switches, not mutations.
ASSUME Mut \subseteq {"CloseNoWait", "CloseKeepsQueue", "RefuseSwitchOnly",
                      "ClosedEarly", "CloseInTurn", "CloseInTurnExempt",
                      "KeepOpen", "IgnoreCtx", "EndThenFence",
                      "Ordered", "OneInput", "Deadline", "Lane",
                      "MachineFence"}
ASSUME Shape = "seal" => Mut = {}
ASSUME "IgnoreCtx" \in Mut => "Lane" \in Mut
ASSUME "EndThenFence" \in Mut => "MachineFence" \in Mut
\* The first pass's facade-turn mutations predate the ordered sequence.
ASSUME "Ordered" \in Mut => Mut \cap {"CloseInTurn", "CloseInTurnExempt",
                                      "ClosedEarly"} = {}

VARIABLES
    pc,        \* process -> its label
    bHold,     \* the boundary turn's holder, or "none"
    wHold,     \* the write turn's holder, or "none"
    bq,        \* processes queued for the boundary turn, oldest first
    wq,        \* processes queued for the write turn, oldest first
    within,    \* processes whose write ticket names a held boundary
    park,      \* writers (transition or publication) parked, oldest first
    trans,     \* processes holding an open transition
    pubw,      \* the process whose publication is admitted, or "none"
    pins,      \* processes holding a pin
    fenced,    \* close shape: a Poison input fenced validation for good
    refT,      \* the shell refuses turn requests (seal: sealed)
    refH,      \* close shape: the shell refuses new non-turn handles
    shellDone, \* the shell's shutdown call returned (seal: markClosed)
    closed,    \* the facade's closed flag (ls.closed)
    stopApply, \* seal shape: Close stopped the pipeline and the loop
    n,         \* chunks the apply loop has finished
    lateReq,   \* processes whose pending ticket was requested after refT
    okLate,    \* no non-rollback request made after refT was granted
    okQueued,  \* no ticket queued before refT was granted after it
    okWork,    \* no rollback request made after refT was granted
    ctxDone,   \* Deadline: Close's deadline has ended
    laneStuck, \* Lane: the ordered lane's subscriber never drains
    closeErr,  \* tip.Close returned an error (work outstanding at deadline)
    unrep      \* the rollback's nonce repair failed: the published tip
               \* must not be read as current until restart

vars == <<pc, bHold, wHold, bq, wq, within, park, trans, pubw, pins, fenced,
          refT, refH, shellDone, closed, stopApply, n, lateReq, okLate,
          okQueued, okWork, ctxDone, laneStuck, closeErr, unrep>>

\* In English: "Variables only the Q24b steps change: the deadline, the lane,
\* tip.Close's error and the failed repair."
\* Literally: "the tuple of those four."
QVars == <<ctxDone, laneStuck, closeErr, unrep>>

\* In English: "The goroutines of the model."
\* Literally: "the set of the six process names."
Procs == {"apply", "rb", "fork", "hdr", "val", "closer"}

\* In English: "The processes that close nothing: every one but the closer."
\* Literally: "Procs without closer."
Producers == Procs \ {"closer"}

\* In English: "The labels a process ends at: done, refused (a call returned
\* the closed error and the goroutine stopped quietly), or refusedq (its
\* queued ticket was refused by Close; a separate label only so a probe can
\* see that this happened)."
\* Literally: "the set of done, refused and refusedq."
Ends == {"done", "refused", "refusedq"}

\* In English: "The rollback processes: their boundary grant starts a
\* rollback."
\* Literally: "the set of rb and fork."
Rollbacks == {"rb", "fork"}

\* In English: "Mutation m is on."
\* Literally: "m is an element of Mut."
M(m) == m \in Mut

\* In English: "The close shape with the facade holding its own Close turn
\* around tip.Close (either mutation)."
\* Literally: "CloseInTurn or CloseInTurnExempt is on."
InTurn == M("CloseInTurn") \/ M("CloseInTurnExempt")

\* In English: "Ordered Close has begun: the rollback sources (rb, fork) are
\* told to stop and start nothing new (the facade refuses a new rollback;
\* Go removes the chain-sync subscriptions and waits for their handlers,
\* state.go 3666-3693 at 8c87b0061, and waits for fork switches, 3627)."
\* Literally: "Ordered is on and the closer has left c_idle."
Stopping == M("Ordered") /\ pc["closer"] # "c_idle"

\* In English: "Ordered Close has joined the rollback sources and cancelled the
\* apply loop and the turnless transitions (Go: processBlocksCancel, state.go
\* 3572, today after markClosed). The order between the two groups matters
\* only to the tips, which TipClose does not have: LedgerWrite shows it
\* (MachineCloseApplyFirstBug)."
\* Literally: "Ordered and the closer is past c_idle and c_stop."
ApplyStopping == M("Ordered") /\ pc["closer"] \notin {"c_idle", "c_stop"}

\* In English: "No turn is held or queued and no writer is parked, admitted
\* or publishing: what tip.Close would otherwise have to wait for. Pins are
\* not counted: header admission is not a producer."
\* Literally: "both holders none, both queues and park empty, trans empty,
\*   pubw none."
TurnsIdle ==
    /\ bHold = "none" /\ wHold = "none" /\ bq = <<>> /\ wq = <<>>
    /\ park = <<>> /\ trans = {} /\ pubw = "none"

\* In English: "The shell refuses process p's top-level turn request now.
\* Seal shape: only the fork switch, once sealed (turns/machine.go 176).
\* Close shape: every request once Close has run (RefuseSwitchOnly keeps
\* today's rule). The closer's own request comes before refT is set."
\* Literally: "refT, and p is fork or (close shape and not RefuseSwitchOnly)."
Refuses(p) ==
    /\ refT
    /\ \/ p = "fork"
       \/ Shape = "close" /\ ~M("RefuseSwitchOnly")

\* In English: "Remove x from the sequence s."
\* Literally: "the elements of s other than x, in order. SelectSeq(s, Test)
\* keeps the elements for which Test is true."
Drop(s, x) == LET T(e) == e # x IN SelectSeq(s, T)

\* In English: "The set of elements of a sequence."
\* Literally: "the set of s[i] for i in the domain of s."
Elems(s) == {s[i] : i \in DOMAIN s}

\* In English: "Process p moves to label l."
\* Literally: "pc next is pc with p mapped to l."
Goto(p, l) == pc' = [pc EXCEPT ![p] = l]

\* In English: "Record a grant of a top-level request by p; late says the
\* request was made after the refusal. If the refusal has run, a ticket
\* requested before it breaks okQueued, one requested after it breaks
\* okWork (a rollback) or okLate (other work). Before the refusal nothing is
\* recorded. A rollback's write turn inside its own boundary is not
\* top-level and is not recorded."
\* Literally: "if refT and p is not closer: when late, okWork next is false
\*   for a rollback and okLate next false otherwise; when not late, okQueued
\*   next false. Otherwise all three unchanged."
Record(p, late) ==
    IF refT /\ p # "closer"
    THEN IF late
         THEN /\ okWork' = (okWork /\ p \notin Rollbacks)
              /\ okLate' = (okLate /\ p \in Rollbacks)
              /\ UNCHANGED okQueued
         ELSE /\ okQueued' = FALSE
              /\ UNCHANGED <<okLate, okWork>>
    ELSE UNCHANGED <<okLate, okQueued, okWork>>

\* In English: "Variables a turn request or grant does not change."
\* Literally: "the tuple of the handle and lifecycle variables."
TurnFrame == <<within, park, trans, pubw, pins, fenced, refT, refH,
               shellDone, closed, stopApply, n, ctxDone, laneStuck, closeErr,
               unrep>>

\* In English: "Process p requests the boundary turn (top-level) and moves to
\* lq while queued or lh when granted at once; a refused request moves it to
\* refused. A free turn with no queue is granted in the same input
\* (turns/machine.go 287-291)."
\* Literally: "if Refuses(p): p goes to refused. Else if the boundary is free
\*   and nobody is queued: bHold next is p, p goes to lh, Record(p, refT). Else p
\*   joins bq and goes to lq, and lateReq records p if refT."
ReqB(p, lq, lh) ==
    IF Refuses(p)
    THEN /\ Goto(p, "refused")
         /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued, okWork>>
    ELSE IF bHold = "none" /\ bq = <<>>
    THEN /\ bHold' = p /\ Goto(p, lh)
         /\ lateReq' = IF refT THEN lateReq \cup {p} ELSE lateReq \ {p}
         /\ Record(p, refT)
         /\ UNCHANGED <<wHold, bq, wq>>
    ELSE /\ bq' = Append(bq, p) /\ Goto(p, lq)
         /\ lateReq' = IF refT THEN lateReq \cup {p} ELSE lateReq \ {p}
         /\ UNCHANGED <<bHold, wHold, wq, okLate, okQueued, okWork>>

\* In English: "The same for a top-level write request (Request(Write,
\* Chunk))."
\* Literally: "ReqB with wHold and wq in place of bHold and bq."
ReqW(p, lq, lh) ==
    IF Refuses(p)
    THEN /\ Goto(p, "refused")
         /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued, okWork>>
    ELSE IF wHold = "none" /\ wq = <<>>
    THEN /\ wHold' = p /\ Goto(p, lh)
         /\ lateReq' = IF refT THEN lateReq \cup {p} ELSE lateReq \ {p}
         /\ Record(p, refT)
         /\ UNCHANGED <<bHold, bq, wq>>
    ELSE /\ wq' = Append(wq, p) /\ Goto(p, lq)
         /\ lateReq' = IF refT THEN lateReq \cup {p} ELSE lateReq \ {p}
         /\ UNCHANGED <<bHold, wHold, bq, okLate, okQueued, okWork>>

\* In English: "The boundary turn is granted to p, the oldest ticket, when it
\* is free (Leave grants the head, turns/machine.go 241-245)."
\* Literally: "p is at lq, the boundary is free and p heads bq; bHold next is
\*   p, bq loses its head, p goes to lh, Record(p, p in lateReq)."
GrantB(p, lq, lh) ==
    /\ pc[p] = lq /\ bHold = "none" /\ bq # <<>> /\ Head(bq) = p
    /\ bHold' = p /\ bq' = Tail(bq) /\ Goto(p, lh)
    /\ Record(p, p \in lateReq)
    /\ UNCHANGED <<wHold, wq, lateReq>> /\ UNCHANGED TurnFrame

\* In English: "The write turn is granted to p, the oldest ticket. A ticket
\* inside a boundary (within) is not top-level and is not recorded."
\* Literally: "p is at lq, the write turn is free and p heads wq; wHold next
\*   is p, wq loses its head, p goes to lh; Record(p, p in lateReq) unless
\*   p is within."
GrantW(p, lq, lh) ==
    /\ pc[p] = lq /\ wHold = "none" /\ wq # <<>> /\ Head(wq) = p
    /\ wHold' = p /\ wq' = Tail(wq) /\ Goto(p, lh)
    /\ IF p \in within THEN UNCHANGED <<okLate, okQueued, okWork>>
                       ELSE Record(p, p \in lateReq)
    /\ UNCHANGED <<bHold, bq, lateReq>> /\ UNCHANGED TurnFrame

\* In English: "A writer (StartTransition or StartPublish) is admitted at once
\* when no pin is held, nobody is publishing and no earlier writer is parked
\* (tip/shell.go 215-260)."
\* Literally: "pins is empty, pubw is none and park is empty."
WriterFree == pins = {} /\ pubw = "none" /\ park = <<>>

\* In English: "The parked writer p is admitted: it heads the queue, no pin is
\* held and nobody is publishing."
\* Literally: "park is non-empty, its head is p, pins is empty, pubw is none."
WriterNext(p) == park # <<>> /\ Head(park) = p /\ pins = {} /\ pubw = "none"

\* In English: "Variables a writer step leaves alone."
\* Literally: "the tuple of the turn and lifecycle variables."
WrFrame == <<bHold, wHold, bq, wq, within, fenced, refT, refH, shellDone,
             closed, stopApply, n, lateReq, okLate, okQueued, okWork, ctxDone,
             laneStuck, closeErr, unrep>>

---------------------------------------------------------------------------
(* The apply loop.                                                         *)

\* In English: "The apply loop at rest: it stops when Close stopped it (seal
\* shape) or its chunks are done; otherwise the next chunk requests the write
\* turn (tip_commit.go 45). Ordered Close: once its context is cancelled
\* (ApplyStopping) the loop starts no chunk and returns."
\* Literally: "apply is at a_idle; if stopApply, n = Chunks or ApplyStopping
\*   it goes to done; else ReqW(apply, a_wq, a_w)."
ApplyNext ==
    /\ pc["apply"] = "a_idle"
    /\ IF stopApply \/ n = Chunks \/ ApplyStopping
       THEN /\ Goto("apply", "done")
            /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued,
                           okWork>>
       ELSE ReqW("apply", "a_wq", "a_w")
    /\ UNCHANGED TurnFrame

\* In English: "The chunk's queued write ticket is granted."
\* Literally: "GrantW(apply, a_wq, a_w)."
ApplyGrant == GrantW("apply", "a_wq", "a_w")

\* In English: "The chunk commits inside the write turn (StartCommit ..
\* EndCommit, tip_commit.go 64) and ends the turn. With Lane the post-commit
\* steps, still inside the turn, publish the transaction events on the
\* ordered lane first (a_lane)."
\* Literally: "apply is at a_w; with Lane apply goes to a_lane; else wHold
\*   next is none and apply goes to a_pub."
ApplyCommit ==
    /\ pc["apply"] = "a_w"
    /\ IF M("Lane")
       THEN Goto("apply", "a_lane") /\ UNCHANGED wHold
       ELSE wHold' = "none" /\ Goto("apply", "a_pub")
    /\ UNCHANGED <<bHold, bq, wq, lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED TurnFrame

\* In English: "Lane: the chunk's ledger.tx events go out on the ordered lane
\* while it holds the write turn (PublishOrderedContext, block_event.go
\* 471-479 at 8c87b0061). A lane whose subscriber drains lets it go on; a
\* stuck lane blocks it until Close's deadline ends, when it abandons the
\* events (the publish context ends) and goes on to leave the turn and
\* publish the snapshot. IgnoreCtx: it never abandons."
\* Literally: "apply is at a_lane; the lane is not stuck, or ctxDone and not
\*   IgnoreCtx; wHold next is none; apply goes to a_pub."
ApplyLane ==
    /\ pc["apply"] = "a_lane"
    /\ ~laneStuck \/ (ctxDone /\ ~M("IgnoreCtx"))
    /\ wHold' = "none" /\ Goto("apply", "a_pub")
    /\ UNCHANGED <<bHold, bq, wq, lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED TurnFrame

\* In English: "After the turn the chunk publishes (startPublication,
\* state.go 2596): refused once the shell refuses handles (the loop stops
\* quietly), admitted at once, or parked."
\* Literally: "apply is at a_pub; if refH it goes to refused; if WriterFree
\*   pubw next is apply and it goes to a_p; else it joins park at a_pw."
ApplyPub ==
    /\ pc["apply"] = "a_pub"
    /\ CASE refH -> Goto("apply", "refused") /\ UNCHANGED <<park, pubw>>
         [] WriterFree -> pubw' = "apply" /\ Goto("apply", "a_p")
                          /\ UNCHANGED park
         [] OTHER -> park' = Append(park, "apply") /\ Goto("apply", "a_pw")
                     /\ UNCHANGED pubw
    /\ UNCHANGED <<trans, pins>> /\ UNCHANGED WrFrame

\* In English: "The parked publication is admitted."
\* Literally: "apply is at a_pw and WriterNext(apply); park loses its head,
\*   pubw next is apply, apply goes to a_p."
ApplyPubGrant ==
    /\ pc["apply"] = "a_pw" /\ WriterNext("apply")
    /\ park' = Tail(park) /\ pubw' = "apply" /\ Goto("apply", "a_p")
    /\ UNCHANGED <<trans, pins>> /\ UNCHANGED WrFrame

\* In English: "The snapshots are stored and the publication ends
\* (Publication.End); the chunk is finished."
\* Literally: "apply is at a_p; pubw next is none, n next is n + 1, apply
\*   goes to a_idle."
ApplyPubEnd ==
    /\ pc["apply"] = "a_p"
    /\ pubw' = "none" /\ n' = n + 1 /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pins, fenced,
                   refT, refH, shellDone, closed, stopApply, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "Any step of the apply loop."
\* Literally: "one of the apply actions."
Apply == ApplyNext \/ ApplyGrant \/ ApplyCommit \/ ApplyLane \/ ApplyPub
         \/ ApplyPubGrant \/ ApplyPubEnd

---------------------------------------------------------------------------
(* The rollback.                                                           *)

\* In English: "The rollback requests the boundary turn
\* (withRollbackBoundary, tip_turns.go 131: an uncancellable wait). Once
\* ordered Close is Stopping it does not start."
\* Literally: "rb is at r_idle; if Stopping it goes to done, else ReqB(rb,
\*   r_bq, r_b)."
RbReq ==
    /\ pc["rb"] = "r_idle"
    /\ IF Stopping
       THEN /\ Goto("rb", "done")
            /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued,
                           okWork>>
       ELSE ReqB("rb", "r_bq", "r_b")
    /\ UNCHANGED TurnFrame

\* In English: "The rollback is granted the boundary turn."
\* Literally: "GrantB(rb, r_bq, r_b)."
RbGrantB == GrantB("rb", "r_bq", "r_b")

\* In English: "Inside the boundary the rollback opens the validation
\* transition (state.go 4872 at 771d2e7df). The machine refuses it once it
\* refuses handles (refH), turn or no turn; with two inputs refH is set only
\* once no turn is held, so a holder never meets it, but one input in the
\* first pass's order refuses it mid-rollback (RollbackWhole)."
\* Literally: "rb is at r_b; if refH it goes to refused; if WriterFree, trans
\*   next has rb and rb goes to r_t; else rb joins park at r_tw."
RbTrans ==
    /\ pc["rb"] = "r_b"
    /\ CASE refH -> Goto("rb", "refused") /\ UNCHANGED <<park, trans>>
         [] WriterFree -> trans' = trans \cup {"rb"} /\ Goto("rb", "r_t")
                          /\ UNCHANGED park
         [] OTHER -> park' = Append(park, "rb") /\ Goto("rb", "r_tw")
                     /\ UNCHANGED trans
    /\ UNCHANGED <<pubw, pins>> /\ UNCHANGED WrFrame

\* In English: "The parked transition is admitted."
\* Literally: "rb is at r_tw and WriterNext(rb); park loses its head, trans
\*   next has rb, rb goes to r_t."
RbTransGrant ==
    /\ pc["rb"] = "r_tw" /\ WriterNext("rb")
    /\ park' = Tail(park) /\ trans' = trans \cup {"rb"} /\ Goto("rb", "r_t")
    /\ UNCHANGED <<pubw, pins>> /\ UNCHANGED WrFrame

\* In English: "The rollback asks for the write turn inside its boundary
\* (Turn.StartWrite, RequestWithin): not top-level, so not refused and not
\* recorded."
\* Literally: "rb is at r_t; within next has rb; if the write turn is free and
\*   nobody queued, wHold next is rb and rb goes to r_w, else rb joins wq at
\*   r_wq."
RbReqW ==
    /\ pc["rb"] = "r_t"
    /\ within' = within \cup {"rb"}
    /\ IF wHold = "none" /\ wq = <<>>
       THEN wHold' = "rb" /\ Goto("rb", "r_w") /\ UNCHANGED wq
       ELSE wq' = Append(wq, "rb") /\ Goto("rb", "r_wq") /\ UNCHANGED wHold
    /\ UNCHANGED <<bHold, bq, park, trans, pubw, pins, fenced, refT, refH,
                   shellDone, closed, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "The rollback's write turn is granted."
\* Literally: "GrantW(rb, r_wq, r_w)."
RbGrantW == GrantW("rb", "r_wq", "r_w")

\* In English: "The truncation commits inside the write turn, which is then
\* left."
\* Literally: "rb is at r_w; wHold next is none, within loses rb, rb goes to
\*   r_x."
RbCommit ==
    /\ pc["rb"] = "r_w"
    /\ wHold' = "none" /\ within' = within \ {"rb"} /\ Goto("rb", "r_x")
    /\ UNCHANGED <<bHold, bq, wq, park, trans, pubw, pins, fenced, refT, refH,
                   shellDone, closed, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "The nonce repair (reconstructTruncateGapBlockNonces). On
\* success the rollback goes on to publish. With Keep it may fail; then the
\* published snapshot no longer matches durable state and validation must
\* stay fenced until restart. The code (d3cc63596) leaves the transition
\* open for good (KeepOpen, and the seal shape); the close shape ends it with
\* Poison, which sets the shell's fenced state instead. Either way the
\* rollback then leaves its boundary."
\* Q24b MachineFence: the fence is machine state set by its own input
\* (Shell.Fence()), and the transition then ends normally
\* (Transition.End()): two steps, fence first (r_fend). EndThenFence swaps
\* them (r_fset). Every failed repair sets unrep."
\* Literally: "rb is at r_x; either it goes to r_pub, or (Keep) unrep next is
\*   true and: seal or KeepOpen, trans unchanged, rb at r_lb; MachineFence,
\*   fenced next true and rb at r_fend (EndThenFence: trans loses rb and rb
\*   at r_fset); otherwise trans loses rb, fenced next true, rb at r_lb
\*   (Poison, the first pass's Transition.Fence())."
RbRepair ==
    /\ pc["rb"] = "r_x"
    /\ \/ /\ Goto("rb", "r_pub") /\ UNCHANGED <<trans, fenced, unrep>>
       \/ /\ Keep
          /\ unrep' = TRUE
          /\ CASE Shape = "seal" \/ M("KeepOpen") ->
                    Goto("rb", "r_lb") /\ UNCHANGED <<trans, fenced>>
               [] M("EndThenFence") ->
                    /\ Goto("rb", "r_fset") /\ trans' = trans \ {"rb"}
                    /\ UNCHANGED fenced
               [] M("MachineFence") ->
                    Goto("rb", "r_fend") /\ fenced' = TRUE /\ UNCHANGED trans
               [] OTHER ->
                    /\ Goto("rb", "r_lb") /\ trans' = trans \ {"rb"}
                    /\ fenced' = TRUE
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, pubw, pins, refT, refH,
                   shellDone, closed, stopApply, n, lateReq, okLate, okQueued,
                   okWork, ctxDone, laneStuck, closeErr>>

\* In English: "MachineFence: after Shell.Fence() the rollback ends its
\* transition (Transition.End()); validation stays fenced by machine state."
\* Literally: "rb is at r_fend; trans loses rb; rb goes to r_lb."
RbFenceEnd ==
    /\ pc["rb"] = "r_fend"
    /\ trans' = trans \ {"rb"} /\ Goto("rb", "r_lb")
    /\ UNCHANGED <<park, pubw, pins>> /\ UNCHANGED WrFrame

\* In English: "EndThenFence: the fence comes after the transition ended;
\* between the two a header pin can be granted against the un-repaired
\* published tip."
\* Literally: "rb is at r_fset; fenced next true; rb goes to r_lb."
RbFenceSet ==
    /\ pc["rb"] = "r_fset"
    /\ fenced' = TRUE /\ Goto("rb", "r_lb")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   refT, refH, shellDone, closed, stopApply, n, lateReq,
                   okLate, okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "The rollback publishes the restored tip (state.go 5219):
\* refused once the machine refuses handles (as RbTrans), admitted or
\* parked."
\* Literally: "rb is at r_pub; if refH it goes to refused; if WriterFree pubw
\*   next is rb and rb goes to r_p, else rb joins park at r_pw."
RbPub ==
    /\ pc["rb"] = "r_pub"
    /\ CASE refH -> Goto("rb", "refused") /\ UNCHANGED <<park, pubw>>
         [] WriterFree -> pubw' = "rb" /\ Goto("rb", "r_p") /\ UNCHANGED park
         [] OTHER -> park' = Append(park, "rb") /\ Goto("rb", "r_pw")
                     /\ UNCHANGED pubw
    /\ UNCHANGED <<trans, pins>> /\ UNCHANGED WrFrame

\* In English: "The rollback's parked publication is admitted."
\* Literally: "rb is at r_pw and WriterNext(rb); park loses its head, pubw
\*   next is rb, rb goes to r_p."
RbPubGrant ==
    /\ pc["rb"] = "r_pw" /\ WriterNext("rb")
    /\ park' = Tail(park) /\ pubw' = "rb" /\ Goto("rb", "r_p")
    /\ UNCHANGED <<trans, pins>> /\ UNCHANGED WrFrame

\* In English: "The publication ends, then the validation transition
\* (finishValidationTransition, state.go 5225). Two shell inputs with only
\* the rollback's own steps between them; folded into one."
\* Literally: "rb is at r_p; pubw next is none, trans loses rb, rb goes to
\*   r_lb."
RbPubEnd ==
    /\ pc["rb"] = "r_p"
    /\ pubw' = "none" /\ trans' = trans \ {"rb"} /\ Goto("rb", "r_lb")
    /\ UNCHANGED <<park, pins>> /\ UNCHANGED WrFrame

\* In English: "The rollback ends its boundary turn; the oldest waiter is
\* granted by its own grant step."
\* Literally: "rb is at r_lb; bHold next is none, rb goes to done."
RbLeave ==
    /\ pc["rb"] = "r_lb"
    /\ bHold' = "none" /\ Goto("rb", "done")
    /\ UNCHANGED <<wHold, bq, wq, lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED TurnFrame

\* In English: "Any step of the rollback."
\* Literally: "one of the rollback actions."
Rb == RbReq \/ RbGrantB \/ RbTrans \/ RbTransGrant \/ RbReqW \/ RbGrantW
      \/ RbCommit \/ RbRepair \/ RbFenceEnd \/ RbFenceSet \/ RbPub
      \/ RbPubGrant \/ RbPubEnd \/ RbLeave

---------------------------------------------------------------------------
(* The fork switch, header admission, the turnless validation transition. *)

\* In English: "The fork switch reads closed first (fork_candidate.go 111)
\* and gives up when it is set; otherwise it requests the boundary turn as
\* ForkSwitch. Once ordered Close is Stopping the fork loop starts no
\* switch."
\* Literally: "fork is at f_pre; if Stopping it goes to done; if closed to
\*   refused; else ReqB(fork, f_bq, f_b)."
ForkReq ==
    /\ pc["fork"] = "f_pre"
    /\ IF Stopping
       THEN /\ Goto("fork", "done")
            /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued,
                           okWork>>
       ELSE IF closed
       THEN /\ Goto("fork", "refused")
            /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued,
                           okWork>>
       ELSE ReqB("fork", "f_bq", "f_b")
    /\ UNCHANGED TurnFrame

\* In English: "The fork switch is granted the boundary turn."
\* Literally: "GrantB(fork, f_bq, f_b)."
ForkGrant == GrantB("fork", "f_bq", "f_b")

\* In English: "The switch's rollback runs inside the boundary and ends it.
\* Its write turn, transition and publication are the rollback's (rb) and
\* are not repeated here."
\* Literally: "fork is at f_b; bHold next is none, fork goes to done."
ForkLeave ==
    /\ pc["fork"] = "f_b"
    /\ bHold' = "none" /\ Goto("fork", "done")
    /\ UNCHANGED <<wHold, bq, wq, lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED TurnFrame

\* In English: "Header admission asks for a pin (StartPin, never waits): it
\* is refused while a transition is open, a writer is parked or publishing,
\* validation is fenced, or (close shape) the shell refuses handles."
\* Literally: "hdr is at h_idle; if none of those holds, pins next has hdr
\*   and hdr goes to h_p; else hdr goes to done."
HdrPin ==
    /\ pc["hdr"] = "h_idle"
    /\ IF trans = {} /\ WriterFree /\ ~fenced /\ ~refH
       THEN pins' = pins \cup {"hdr"} /\ Goto("hdr", "h_p")
       ELSE Goto("hdr", "done") /\ UNCHANGED pins
    /\ UNCHANGED <<park, trans, pubw>> /\ UNCHANGED WrFrame

\* In English: "The pin ends (Pin.End)."
\* Literally: "hdr is at h_p; pins loses hdr, hdr goes to done."
HdrEnd ==
    /\ pc["hdr"] = "h_p"
    /\ pins' = pins \ {"hdr"} /\ Goto("hdr", "done")
    /\ UNCHANGED <<park, trans, pubw>> /\ UNCHANGED WrFrame

\* In English: "A turnless validation transition starts (StartTransition):
\* refused once the shell refuses handles (close shape; today it cannot be
\* refused), admitted at once, or parked. Its callers run on the apply loop
\* and the rollbacks (mid_epoch_era.go 199, state.go 8882, 9469), so ordered
\* Close stops it with the apply loop (ApplyStopping: it does not start)."
\* Literally: "val is at v_idle; if ApplyStopping it goes to done; if refH to
\*   refused; if WriterFree trans next has val and it goes to v_t; else it
\*   joins park at v_tw."
ValStart ==
    /\ pc["val"] = "v_idle"
    /\ CASE ApplyStopping -> Goto("val", "done") /\ UNCHANGED <<park, trans>>
         [] refH -> Goto("val", "refused") /\ UNCHANGED <<park, trans>>
         [] WriterFree -> trans' = trans \cup {"val"} /\ Goto("val", "v_t")
                          /\ UNCHANGED park
         [] OTHER -> park' = Append(park, "val") /\ Goto("val", "v_tw")
                     /\ UNCHANGED trans
    /\ UNCHANGED <<pubw, pins>> /\ UNCHANGED WrFrame

\* In English: "The parked validation transition is admitted."
\* Literally: "val is at v_tw and WriterNext(val); park loses its head, trans
\*   next has val, val goes to v_t."
ValGrant ==
    /\ pc["val"] = "v_tw" /\ WriterNext("val")
    /\ park' = Tail(park) /\ trans' = trans \cup {"val"} /\ Goto("val", "v_t")
    /\ UNCHANGED <<pubw, pins>> /\ UNCHANGED WrFrame

\* In English: "The validation transition ends."
\* Literally: "val is at v_t; trans loses val, val goes to done."
ValEnd ==
    /\ pc["val"] = "v_t"
    /\ trans' = trans \ {"val"} /\ Goto("val", "done")
    /\ UNCHANGED <<park, pubw, pins>> /\ UNCHANGED WrFrame

---------------------------------------------------------------------------
(* Close, seal shape (ecf30968c).                                          *)

\* In English: "markClosed requests the boundary turn as Close
\* (tip_turns.go 110, uncancellable)."
\* Literally: "seal shape, closer is at c_idle; ReqB(closer, c_bq, c_held)."
SealReq ==
    /\ Shape = "seal" /\ pc["closer"] = "c_idle"
    /\ ReqB("closer", "c_bq", "c_held")
    /\ UNCHANGED TurnFrame

\* In English: "markClosed's turn is granted."
\* Literally: "seal shape and GrantB(closer, c_bq, c_held)."
CloserGrant == Shape = "seal" /\ GrantB("closer", "c_bq", "c_held")

\* In English: "Seal and the store of closed, inside the turn (tip_turns.go
\* 115-117). Two calls with nothing between them that a turn holder could
\* observe; folded into one step."
\* Literally: "seal shape, closer is at c_held; refT and closed next are
\*   true; closer goes to c_end."
SealStore ==
    /\ Shape = "seal" /\ pc["closer"] = "c_held"
    /\ refT' = TRUE /\ closed' = TRUE /\ Goto("closer", "c_end")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refH, shellDone, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "markClosed ends its turn and returns: the shell's only
\* shutdown call is over, whatever else is held or queued."
\* Literally: "seal shape, closer is at c_end; bHold next is none, shellDone
\*   next is true, closer goes to c_down."
SealEnd ==
    /\ Shape = "seal" /\ pc["closer"] = "c_end"
    /\ bHold' = "none" /\ shellDone' = TRUE /\ Goto("closer", "c_down")
    /\ UNCHANGED <<wHold, bq, wq, within, park, trans, pubw, pins, fenced,
                   refT, refH, closed, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "The rest of Close stops the pipeline and the apply loop
\* (state.go 3522-3607): the loop stops at its next rest."
\* Literally: "seal shape, closer is at c_down; stopApply next is true;
\*   closer goes to c_join."
SealStop ==
    /\ Shape = "seal" /\ pc["closer"] = "c_down"
    /\ stopApply' = TRUE /\ Goto("closer", "c_join")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, shellDone, closed, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

---------------------------------------------------------------------------
(* Close, close shape (Q24).                                               *)

\* In English: "The close shape's first step. Normally tip.Close starts at
\* once (c_ref). ClosedEarly stores closed first; CloseInTurn(Exempt) first
\* takes a Close boundary turn for the facade, as P10 proposed."
\* Literally: "close shape, closer is at c_idle; under InTurn ReqB(closer,
\*   c_bq, c_ref); else closer goes to c_ref, closed next true under
\*   ClosedEarly."
CloseStart ==
    /\ Shape = "close" /\ ~M("Ordered") /\ pc["closer"] = "c_idle"
    /\ IF InTurn
       THEN /\ ReqB("closer", "c_bq", "c_ref")
            /\ UNCHANGED closed
       ELSE /\ Goto("closer", "c_ref")
            /\ closed' = (closed \/ M("ClosedEarly"))
            /\ UNCHANGED <<bHold, wHold, bq, wq, lateReq, okLate, okQueued,
                           okWork>>
    /\ UNCHANGED <<within, park, trans, pubw, pins, fenced, refT, refH,
                   shellDone, stopApply, n>>
    /\ UNCHANGED QVars

\* In English: "Under InTurn the facade's Close turn is granted."
\* Literally: "close shape and GrantB(closer, c_bq, c_ref)."
CloseGrant == Shape = "close" /\ GrantB("closer", "c_bq", "c_ref")

\* In English: "tip.Close's refusal, one input: every later top-level turn
\* request is refused (refT), and every queued ticket is refused now, in
\* queue order (their waiters return ErrClosed and stop). A write ticket
\* inside a held boundary is kept: its boundary's holder must finish.
\* CloseKeepsQueue refuses only later requests. OneInput (Q24b, the user's
\* ruling 4): the same input also refuses new transitions, publications and
\* pins (refH) and every parked writer, and the closer goes straight to its
\* wait for idle (c_hand); there is no second input. Go: one
\* state.Machine.Close input in place of CloseTurns and CloseHandles; the
\* stage stays visible in the View (Closing, and the counts of holders,
\* waiters, writers, transitions and pins)."
\* Literally: "close shape, closer is at c_ref; refT next true; unless
\*   CloseKeepsQueue, each process queued for a turn (not within) goes to
\*   refusedq and leaves its queue; under OneInput refH next true and each
\*   parked process goes to refused with park emptied; closer goes to c_hand
\*   under OneInput, else c_turns."
CloseRefuse ==
    /\ Shape = "close" /\ pc["closer"] = "c_ref"
    /\ refT' = TRUE
    /\ LET nxt == IF M("OneInput") THEN "c_hand" ELSE "c_turns"
           parked == IF M("OneInput") THEN Elems(park) ELSE {}
           out == IF M("CloseKeepsQueue") THEN {}
                  ELSE (Elems(bq) \cup (Elems(wq) \ within)) \ {"closer"}
           Keep2(e) == e \in within \/ e = "closer"
       IN /\ IF M("CloseKeepsQueue")
             THEN UNCHANGED <<bq, wq>>
             ELSE /\ bq' = SelectSeq(bq, Keep2)
                  /\ wq' = SelectSeq(wq, Keep2)
          /\ pc' = [p \in Procs |-> IF p \in out THEN "refusedq"
                                    ELSE IF p \in parked THEN "refused"
                                    ELSE IF p = "closer" THEN nxt
                                    ELSE pc[p]]
          /\ refH' = (refH \/ M("OneInput"))
          /\ park' = IF M("OneInput") THEN <<>> ELSE park
    /\ UNCHANGED <<bHold, wHold, within, trans, pubw, pins, fenced,
                   shellDone, closed, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "tip.Close waits until no turn is held (a held turn's work,
\* a commit and the rollback inside a boundary, runs to its end), then
\* refuses new transitions, publications and pins (refH) and every parked
\* writer. Under CloseInTurn it also waits for the facade's own turn (it
\* never ends); CloseInTurnExempt skips it; CloseNoWait does not wait. With
\* Deadline the wait also ends when the deadline has (ctxDone)."
\* Literally: "close shape, closer at c_turns; unless CloseNoWait, the write
\*   turn is free and the boundary is free (or held by the closer under
\*   CloseInTurnExempt); refH next true; every parked process goes to
\*   refused and park empties; closer goes to c_hand."
CloseDrainTurns ==
    /\ Shape = "close" /\ pc["closer"] = "c_turns"
    /\ \/ M("CloseNoWait")
       \/ ctxDone
       \/ /\ wHold = "none" /\ wq = <<>>
          /\ \/ bHold = "none"
             \/ bHold = "closer" /\ M("CloseInTurnExempt")
    /\ refH' = TRUE
    /\ park' = <<>>
    /\ pc' = [p \in Procs |-> IF p \in Elems(park) THEN "refused"
                              ELSE IF p = "closer" THEN "c_hand" ELSE pc[p]]
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, trans, pubw, pins, fenced,
                   refT, shellDone, closed, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "tip.Close waits for the open transitions, the admitted
\* publication and the pins to end (under OneInput also for the held turns,
\* the wait CloseDrainTurns does with two inputs), then returns. A fenced
\* machine has no open handle for the failed repair. CloseNoWait returns at
\* once. With Deadline it also returns when the deadline has ended, with an
\* error (closeErr) if anything is still outstanding; the error names it."
\* Literally: "close shape, closer at c_hand; CloseNoWait, ctxDone, or
\*   (trans and pins empty, pubw none, and under OneInput both turns free);
\*   shellDone next true; closeErr next is ctxDone with something still
\*   held; closer goes to c_store."
CloseReturn ==
    /\ Shape = "close" /\ pc["closer"] = "c_hand"
    /\ \/ M("CloseNoWait")
       \/ ctxDone
       \/ trans = {} /\ pins = {} /\ pubw = "none"
          /\ (M("OneInput") => wHold = "none" /\ bHold = "none")
    /\ shellDone' = TRUE /\ Goto("closer", "c_store")
    /\ closeErr' = (ctxDone /\ ~(trans = {} /\ pins = {} /\ pubw = "none"
                                 /\ wHold = "none" /\ bHold = "none"))
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, closed, stopApply, n, lateReq, okLate,
                   okQueued, okWork, ctxDone, laneStuck, unrep>>

\* In English: "The facade stores closed after tip.Close returned; under
\* InTurn it then ends its own Close turn."
\* Literally: "close shape, closer at c_store; closed next true; bHold next
\*   none under InTurn; closer goes to c_join."
CloseStore ==
    /\ Shape = "close" /\ pc["closer"] = "c_store"
    /\ closed' = TRUE
    /\ bHold' = IF InTurn THEN "none" ELSE bHold
    /\ Goto("closer", "c_join")
    /\ UNCHANGED <<wHold, bq, wq, within, park, trans, pubw, pins, fenced,
                   refT, refH, shellDone, stopApply, n, lateReq, okLate,
                   okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "Ordered Close, step 1: LedgerState.Close computes its one
\* deadline (armed from here on: DeadlineFire) and tells the rollback
\* sources to stop (Stopping). Work already started runs on."
\* Literally: "close shape, Ordered, closer at c_idle; closer goes to c_stop."
CloseStop ==
    /\ Shape = "close" /\ M("Ordered") /\ pc["closer"] = "c_idle"
    /\ Goto("closer", "c_stop")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, shellDone, closed, stopApply, n,
                   lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "Ordered Close, step 2: join the rollback sources (rb, fork:
\* their boundary turns, write turns inside them, transitions and
\* publications finish); then cancel the apply loop and the turnless
\* transitions (ApplyStopping)."
\* Literally: "closer at c_stop, rb and fork ended; closer goes to c_apply."
CloseRollbacks ==
    /\ Shape = "close" /\ M("Ordered") /\ pc["closer"] = "c_stop"
    /\ \A p \in {"rb", "fork"} : pc[p] \in Ends
    /\ Goto("closer", "c_apply")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, shellDone, closed, stopApply, n,
                   lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "Ordered Close, step 3: join the apply loop and the turnless
\* transitions; a chunk in its write turn finishes, commits and publishes
\* (or, blocked on the lane, abandons the events once the deadline ends).
\* Then tip.Close runs (c_ref). The join is a plain wait (a wait group):
\* it ends only when the producers return, which is why they must observe
\* the deadline."
\* Literally: "closer at c_apply, apply and val ended; closer goes to c_ref."
CloseProducers ==
    /\ Shape = "close" /\ M("Ordered") /\ pc["closer"] = "c_apply"
    /\ \A p \in {"apply", "val"} : pc[p] \in Ends
    /\ Goto("closer", "c_ref")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, shellDone, closed, stopApply, n,
                   lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "The deadline ends (a timer, armed once Close has begun,
\* fires at a time of its own: not modelled as wall-clock time)."
\* Literally: "Deadline, the closer has left c_idle and ctxDone is false;
\*   ctxDone next true."
DeadlineFire ==
    /\ M("Deadline") /\ pc["closer"] # "c_idle" /\ ~ctxDone
    /\ ctxDone' = TRUE
    /\ UNCHANGED <<pc, bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, shellDone, closed, stopApply, n,
                   lateReq, okLate, okQueued, okWork, laneStuck, closeErr,
                   unrep>>

\* In English: "The ordered Close of the other components (apply loop, fork
\* loop, jobs, clock) joins every producer: one step once all have ended."
\* Literally: "closer at c_join and every producer at an end label; closer
\*   goes to done."
CloseJoin ==
    /\ pc["closer"] = "c_join"
    /\ \A p \in Producers : pc[p] \in Ends
    /\ Goto("closer", "done")
    /\ UNCHANGED <<bHold, wHold, bq, wq, within, park, trans, pubw, pins,
                   fenced, refT, refH, shellDone, closed, stopApply, n,
                   lateReq, okLate, okQueued, okWork>>
    /\ UNCHANGED QVars

\* In English: "Any step of Close."
\* Literally: "one of the closer's actions."
Closer == SealReq \/ CloserGrant \/ SealStore \/ SealEnd \/ SealStop
          \/ CloseStart \/ CloseGrant \/ CloseRefuse \/ CloseDrainTurns
          \/ CloseReturn \/ CloseStore \/ CloseJoin
          \/ CloseStop \/ CloseRollbacks \/ CloseProducers

---------------------------------------------------------------------------

\* In English: "Every process has ended."
\* Literally: "for all p in Procs, pc[p] is in Ends."
Terminated == \A p \in Procs : pc[p] \in Ends

\* In English: "Each process's steps, so fairness can be stated per
\* goroutine."
\* Literally: "a function from process to its action."
Step(p) ==
    CASE p = "apply" -> Apply
      [] p = "rb" -> Rb
      [] p = "fork" -> ForkReq \/ ForkGrant \/ ForkLeave
      [] p = "hdr" -> HdrPin \/ HdrEnd
      [] p = "val" -> ValStart \/ ValGrant \/ ValEnd
      [] p = "closer" -> Closer

\* In English: "The first state: nothing held or queued, every enabled
\* process at its first label, the others ended. Under Lane the lane's
\* subscriber either drains or never does (two initial states)."
\* Literally: "each variable equals its initial value; pc maps each process
\*   to its start label when its constant enables it, else done; laneStuck
\*   is any boolean under Lane, else FALSE."
Init ==
    /\ pc = [p \in Procs |->
               CASE p = "apply" -> IF Chunks > 0 THEN "a_idle" ELSE "done"
                 [] p = "rb" -> IF RbOn THEN "r_idle" ELSE "done"
                 [] p = "fork" -> IF ForkOn THEN "f_pre" ELSE "done"
                 [] p = "hdr" -> IF PinOn THEN "h_idle" ELSE "done"
                 [] p = "val" -> IF ValOn THEN "v_idle" ELSE "done"
                 [] p = "closer" -> "c_idle"]
    /\ bHold = "none" /\ wHold = "none" /\ bq = <<>> /\ wq = <<>>
    /\ within = {} /\ park = <<>> /\ trans = {} /\ pubw = "none"
    /\ pins = {} /\ fenced = FALSE /\ refT = FALSE /\ refH = FALSE
    /\ shellDone = FALSE /\ closed = FALSE /\ stopApply = FALSE /\ n = 0
    /\ lateReq = {} /\ okLate = TRUE /\ okQueued = TRUE /\ okWork = TRUE
    /\ ctxDone = FALSE /\ closeErr = FALSE /\ unrep = FALSE
    /\ laneStuck \in (IF M("Lane") THEN BOOLEAN ELSE {FALSE})

\* In English: "A step of some process, the deadline ending, or, once every
\* process has ended, nothing (the run is over; this is not a deadlock)."
\* Literally: "some process p takes Step(p), or DeadlineFire, or Terminated
\*   and no variable changes."
Next ==
    \/ \E p \in Procs : Step(p)
    \/ DeadlineFire
    \/ Terminated /\ UNCHANGED vars

\* In English: "The safety specification."
\* Literally: "Init, then always Next or a stutter. [A]_v means A or v
\* unchanged."
Spec == Init /\ [][Next]_vars

\* In English: "With every goroutine weakly fair: one that can keep stepping
\* eventually does; and an armed deadline eventually ends."
\* Literally: "Spec and, for each p, WF_vars(Step(p)), and
\*   WF_vars(DeadlineFire)."
FairSpec == Spec /\ (\A p \in Procs : WF_vars(Step(p)))
            /\ WF_vars(DeadlineFire)

---------------------------------------------------------------------------
(* Properties.                                                             *)

\* In English: "Every variable has a value of its intended kind."
\* Literally: "bHold and wHold are processes or none; bq, wq, park are
\*   sequences of processes; trans, pins, within, lateReq are sets of them;
\*   the flags are booleans; n is in 0..Chunks."
TypeOK ==
    /\ bHold \in Procs \cup {"none"} /\ wHold \in Procs \cup {"none"}
    /\ pubw \in Procs \cup {"none"}
    /\ bq \in Seq(Procs) /\ wq \in Seq(Procs) /\ park \in Seq(Procs)
    /\ trans \subseteq Procs /\ pins \subseteq Procs
    /\ within \subseteq Procs /\ lateReq \subseteq Procs
    /\ {fenced, refT, refH, shellDone, closed, stopApply, okLate, okQueued,
        okWork, ctxDone, laneStuck, closeErr, unrep} \subseteq BOOLEAN
    /\ n \in 0..Chunks

\* In English: "The handles the shell has handed out and not seen ended: held
\* and queued turn tickets, parked writers, open transitions, the admitted
\* publication and pins."
\* Literally: "the union of the holders, the queued processes, the parked
\*   writers, trans, pubw and pins, without none."
Outstanding ==
    (({bHold, wHold, pubw} \cup Elems(bq) \cup Elems(wq) \cup Elems(park)
      \cup trans \cup pins)) \ {"none"}

\* In English: "Once the shell's shutdown call has returned without an error,
\* no handle is outstanding, and none is handed out later
\* (development-guidelines 0.11.0: no handle outlives its shell's Close).
\* A Close whose deadline ended returns an error naming what is still
\* outstanding (closeErr; never set without Deadline)."
\* Literally: "shellDone and not closeErr implies Outstanding is empty."
NoHandleAfterClose == shellDone /\ ~closeErr => Outstanding = {}

\* In English: "No top-level turn request made after the refusal, other than
\* a rollback's, is granted (case a: a chunk admitted after Seal)."
\* Literally: "okLate."
NoLateGrant == okLate

\* In English: "No ticket queued before the refusal is granted after it
\* (case b; P10 open question 2)."
\* Literally: "okQueued."
QueuedRefused == okQueued

\* In English: "No rollback requested after the refusal starts: its
\* boundary request is never granted (case c; the P10 rule 3.5,
\* NoWorkAfterClose)."
\* Literally: "okWork."
NoWorkAfterClose == okWork

\* In English: "closed changes only while no process but the closer holds
\* the boundary turn: a rollback (or a rollover's commit callback, F-J1)
\* never sees it change inside its turn."
\* Literally: "always, closed next differs from closed only when bHold is
\*   none or the closer."
ClosedStable == [][closed' # closed => bHold \in {"none", "closer"}]_vars

\* In English: "A chunk that committed is published: its publication is never
\* refused. This is TipClose's form of LedgerWrite's ConvergedTip (TipClose
\* has no tips): a refused publication leaves the durable tip ahead of the
\* published one after Close. The first pass's order fails it (a chunk that
\* left its write turn after the drain); the ordered Close publishes before
\* tip.Close refuses anything."
\* Literally: "always, apply never steps from a_pub to refused."
NoLostPublish == [][~(pc["apply"] = "a_pub" /\ pc'["apply"] = "refused")]_vars

\* In English: "A rollback that was granted its boundary runs whole: none of
\* its later requests (transition, publication) is refused. One input in
\* the first pass's order refuses them; that is why the first pass needed a
\* second input."
\* Literally: "always, rb steps to refused only from r_idle."
RollbackWhole ==
    [][pc'["rb"] = "refused" /\ pc["rb"] # "refused" => pc["rb"] = "r_idle"]_vars

\* In English: "tip.Close's refusal finds nothing in flight: no turn held or
\* queued, no writer parked, admitted or publishing. Then the second input of
\* the two-input shape would fire at once, so one input and two are the
\* same; the ordered Close guarantees it (pins aside)."
\* Literally: "always, the step that sets refT starts in TurnsIdle."
CloseFindsIdle == [][(~refT /\ refT' /\ Shape = "close") => TurnsIdle]_vars

\* In English: "After a failed nonce repair no header pin is granted: the
\* published tip is not the repaired one, and validation must stay fenced
\* until restart. A pin held from before cannot exist: the repair runs while
\* the rollback holds its transition, and no pin is granted then."
\* Literally: "unrep implies pins is empty."
NoPinUnrepaired == unrep => pins = {}

\* In English: "Probe: a chunk blocked on a stuck lane never abandons (fails
\* when the deadline path is reached)."
\* Literally: "always, apply does not step from a_lane while laneStuck."
NeverAbandons == [][~(pc["apply"] = "a_lane" /\ laneStuck
                      /\ pc'["apply"] # "a_lane")]_vars

\* In English: "Probe: validation is never fenced (fails when the Poison path
\* is reached)."
\* Literally: "not fenced."
NeverFenced == ~fenced

\* In English: "Probe: Close never refuses a queued ticket."
\* Literally: "no process is at refusedq."
NeverQueuedRefused == \A p \in Procs : pc[p] # "refusedq"

\* In English: "Close returns."
\* Literally: "eventually the closer is done."
CloseReturns == <>(pc["closer"] = "done")

\* In English: "Every goroutine returns: no waiter hangs after Close."
\* Literally: "eventually Terminated."
AllReturn == <>Terminated

=============================================================================
