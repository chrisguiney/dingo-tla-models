--------------------------- MODULE RollbackGlue ---------------------------
(***************************************************************************)
(* How one chain-sync client connection's MsgRollForward and              *)
(* MsgRollBackward reach Dingo's chain selector, and whether the           *)
(* selector's view of the peer ends on the peer's chain.                   *)
(*                                                                         *)
(* Reference:                                                              *)
(*   [R1] ouroboros-consensus 136122cc666c                                 *)
(*        MiniProtocol/ChainSync/Client.hs 1518-1570 rollForward: the      *)
(*        header is validated and the candidate fragment is set            *)
(*        (setCandidate, 1555-1557) in the client's own thread before the *)
(*        next message is read; 1572-1668 rollBackward: the candidate is   *)
(*        rolled back (attemptRollback, 2129-2132, AF.rollback) and set    *)
(*        (1660-1663) in the same thread. Rolls are applied to the         *)
(*        candidate in message order, and the candidate is the only view   *)
(*        of the peer: no later step re-applies an older header to it.    *)
(*   No Agda rule: docs/agda-spec covers the chain head and nonces, not    *)
(*   chain-sync candidates.                                                *)
(*                                                                         *)
(* Dingo (origin/main 592485599):                                          *)
(*   [D1] ouroboros/chainsync.go chainsyncClientRollBackward 1967-2065:    *)
(*        ChainsyncObservePeerRollback (2027) handles the rollback only    *)
(*        in Genesis mode (node_chainsync_recycler.go 103-117); in Praos   *)
(*        mode it is published (2031-2037) to the selector's               *)
(*        PeerRollbackEventType subscription, then PublishBlocking hands   *)
(*        it to the ledger (2052-2064).                                    *)
(*   [D2] chainselection/selector.go 811-817: that subscription is one     *)
(*        dispatch goroutine over a Block-policy buffer of                 *)
(*        DefaultSubscriberBuffer (event/event.go 46: 1024).               *)
(*   [D3] chainselection/selector.go HandlePeerRollbackEvent 4922-5009,    *)
(*        applyRollbackToTrackedPeer 5031-5053: under cs.mutex, every      *)
(*        staged candidate of the connection is deleted and the tracked    *)
(*        frontier is set to the rollback point (peer_tip.go ApplyRollback *)
(*        227-237).                                                        *)
(*   [D4] ouroboros/chainsync.go 2946-2981, node_chainsync_recycler.go     *)
(*        38-56, selector.go PreparePeerTipAdmissionDisposition            *)
(*        1210-1338: each roll-forward is staged under cs.mutex on the     *)
(*        callback goroutine, then handed to the ledger (PublishBlocking). *)
(*   [D5] ledger/state.go 3336-3345: the ledger's chain-sync subscription  *)
(*        is one dispatch goroutine over a Block-policy buffer; after      *)
(*        admitting a header it calls PeerTipAdmission (ledger/chainsync.go*)
(*        4809-4865, after its own lock is released), which commits the    *)
(*        candidate (selector.go commitPeerTipAdmission 1825-2018): a      *)
(*        staged candidate is promoted with every older one; an unstaged   *)
(*        one with an id above committedPeerTips falls back to             *)
(*        updatePeerTipObservedLinkedDisposition and becomes the frontier. *)
(*                                                                         *)
(* Goroutines: the callback (one per connection, reads the peer's messages *)
(* in order), the selector's rollback dispatch goroutine, and the ledger's *)
(* chain-sync dispatch goroutine. Each selector critical section is one    *)
(* step: none of them blocks while holding cs.mutex, so the lock is not a  *)
(* variable. The two buffers are bounded FIFOs with blocking send, the     *)
(* contract the event-bus model checks (PrefixDelivery, Block policy).     *)
(*                                                                         *)
(* Abstracted: plausibility, far-tip claims and header verification (every *)
(* header is plausible and admitted), the ledger's own chain, Genesis      *)
(* corroboration, connection close. Buffers are 1-2, not 1024: the race    *)
(* needs only that a buffer and a second goroutine exist.                  *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxMsgs,          \* how many messages the peer sends
    BusCap,           \* capacity of the selector's rollback subscription
    LedgerCap,        \* capacity of the ledger's chain-sync subscription
    RollbackPath,     \* "async": Dingo Praos [D1]; "sync": in the callback
    RetireOnRollback  \* TRUE: a rollback retires the ids it deletes (fix)

ASSUME RollbackPath \in {"async", "sync"}
ASSUME RetireOnRollback \in BOOLEAN

VARIABLES
    peer,         \* the peer's chain as delivered so far: a sequence of ids
    nextBlock,    \* the next fresh block id
    msgs,         \* messages the callback has read
    cb,           \* callback: "idle", "rbBus", "rbLedger", "rfLedger", "done"
    cbEv,         \* the event the callback is about to hand on
    rbSeq,        \* rollbacks the callback has read
    nextAdm,      \* the next admission id (chainsyncAdmissionSequence)
    bus,          \* the selector's rollback buffer [D2]
    disp,         \* selector dispatch goroutine: "idle" or "handle"
    dispEv,       \* the rollback it is handling
    ledgerQ,      \* the ledger's chain-sync buffer [D5]
    led,          \* ledger dispatch goroutine: "idle" or "commit"
    ledEv,        \* the header it is committing
    committed,    \* the selector's tracked frontier of the peer, as a chain
    committedId,  \* committedPeerTips for the connection
    pending,      \* staged candidates: [id, chain, rb]
    droppedLive   \* a rollback deleted a candidate staged after it

vars == <<peer, nextBlock, msgs, cb, cbEv, rbSeq, nextAdm, bus, disp,
          dispEv, ledgerQ, led, ledEv, committed, committedId, pending,
          droppedLive>>

\* In English: "The larger of a and b."
\* Literally: "Max(a, b) is defined as: if a is at least b then a, else b."
Max(a, b) == IF a >= b THEN a ELSE b

\* In English: "The largest admission id among the staged candidates, or 0."
\* Literally: "MaxPendingId is defined as: if pending is empty then 0, else
\*   the id of the pending element i such that every pending element j has
\*   an id no larger." CHOOSE x \in S : P picks one x in S with P; here the
\*   largest id is unique, so the choice is not arbitrary.
MaxPendingId ==
    IF pending = <<>> THEN 0
    ELSE LET i == CHOOSE i \in 1..Len(pending) :
                     \A j \in 1..Len(pending) : pending[j].id <= pending[i].id
         IN pending[i].id

\* In English: "The selector applies a rollback to the point chain pt, whose
\* rollback number is s [D3]: it deletes every staged candidate, noting
\* whether one of them was staged after this rollback was read, sets the
\* tracked frontier to the point and, with the fix, retires the deleted ids
\* so a late ledger commit of one of them is a no-op."
\* Literally: "SelectorRollback(pt, s) is defined as: droppedLive next is
\*   droppedLive or there is a pending index i whose candidate's rb is at
\*   least s; pending next is empty; committed next is pt; committedId next
\*   is the larger of committedId and MaxPendingId if RetireOnRollback,
\*   else unchanged."
SelectorRollback(pt, s) ==
    /\ droppedLive' = (droppedLive \/ \E i \in 1..Len(pending) : pending[i].rb >= s)
    /\ pending' = <<>>
    /\ committed' = pt
    /\ committedId' = IF RetireOnRollback THEN Max(committedId, MaxPendingId)
                                         ELSE committedId

\* In English: "Nothing sent, nothing tracked."
\* Literally: "Init is defined as: every sequence is empty, every counter
\*   is at its start, every goroutine is idle and droppedLive is FALSE."
Init ==
    /\ peer = <<>>
    /\ nextBlock = 1
    /\ msgs = 0
    /\ cb = "idle"
    /\ cbEv = [kind |-> "none"]
    /\ rbSeq = 0
    /\ nextAdm = 1
    /\ bus = <<>>
    /\ disp = "idle"
    /\ dispEv = [kind |-> "none"]
    /\ ledgerQ = <<>>
    /\ led = "idle"
    /\ ledEv = [kind |-> "none"]
    /\ committed = <<>>
    /\ committedId = 0
    /\ pending = <<>>
    /\ droppedLive = FALSE

\* ---------------------------------------------------------------- callback

\* In English: "The callback reads MsgRollForward of a fresh block on the
\* peer's chain and stages it under the selector lock [D4], then goes on to
\* hand the header to the ledger."
\* Literally: "RecvForward is defined as: cb is idle and msgs is below
\*   MaxMsgs; with c the peer's chain plus nextBlock: peer next is c,
\*   nextBlock and msgs and nextAdm go up by one, pending next has a new
\*   candidate [id nextAdm, chain c, rb rbSeq] appended, cb next is
\*   "rfLedger" and cbEv next is the header event; the rest is unchanged."
RecvForward ==
    /\ cb = "idle"
    /\ msgs < MaxMsgs
    /\ LET c == Append(peer, nextBlock) IN
        /\ peer' = c
        /\ pending' = Append(pending, [id |-> nextAdm, chain |-> c, rb |-> rbSeq])
        /\ cbEv' = [kind |-> "hdr", id |-> nextAdm, chain |-> c]
    /\ nextBlock' = nextBlock + 1
    /\ msgs' = msgs + 1
    /\ nextAdm' = nextAdm + 1
    /\ cb' = "rfLedger"
    /\ UNCHANGED <<rbSeq, bus, disp, dispEv, ledgerQ, led, ledEv, committed,
                   committedId, droppedLive>>

\* In English: "The callback reads MsgRollBackward to a point on the peer's
\* chain (its prefix of length k). In Praos mode [D1] it goes on to publish
\* it to the selector; on the sync path it applies it to the selector now,
\* under the lock, as Genesis mode does."
\* Literally: "RecvBackward is defined as: cb is idle and msgs is below
\*   MaxMsgs, and there is a k from 0 to the peer chain's length such that,
\*   with pt the first k blocks: peer next is pt, rbSeq goes up by one, the
\*   event is a rollback to pt numbered rbSeq + 1; if RollbackPath is
\*   "async" then cb next is "rbBus" and the selector is unchanged, else the
\*   selector applies it now and cb next is "rbLedger"."
RecvBackward ==
    /\ cb = "idle"
    /\ msgs < MaxMsgs
    /\ \E k \in 0..Len(peer) :
        LET pt == SubSeq(peer, 1, k)
            ev == [kind |-> "rb", pt |-> pt, s |-> rbSeq + 1]
        IN
        /\ peer' = pt
        /\ cbEv' = ev
        /\ IF RollbackPath = "async"
              THEN /\ cb' = "rbBus"
                   /\ UNCHANGED <<committed, committedId, pending, droppedLive>>
              ELSE /\ cb' = "rbLedger"
                   /\ SelectorRollback(pt, ev.s)
    /\ msgs' = msgs + 1
    /\ rbSeq' = rbSeq + 1
    /\ UNCHANGED <<nextBlock, nextAdm, bus, disp, dispEv, ledgerQ, led, ledEv>>

\* In English: "Publish: the rollback enters the selector's buffer, waiting
\* while it is full (Block policy) [D1, D2]."
\* Literally: "RbBus is defined as: cb is "rbBus" and bus is shorter than
\*   BusCap; bus next has cbEv appended and cb next is "rbLedger"."
RbBus ==
    /\ cb = "rbBus"
    /\ Len(bus) < BusCap
    /\ bus' = Append(bus, cbEv)
    /\ cb' = "rbLedger"
    /\ UNCHANGED <<peer, nextBlock, msgs, cbEv, rbSeq, nextAdm, disp, dispEv,
                   ledgerQ, led, ledEv, committed, committedId, pending,
                   droppedLive>>

\* In English: "PublishBlocking: the rollback or header enters the ledger's
\* buffer, waiting while it is full; then the callback reads the next
\* message."
\* Literally: "ToLedger is defined as: cb is "rbLedger" or "rfLedger" and
\*   ledgerQ is shorter than LedgerCap; ledgerQ next has cbEv appended and
\*   cb next is idle."
ToLedger ==
    /\ cb \in {"rbLedger", "rfLedger"}
    /\ Len(ledgerQ) < LedgerCap
    /\ ledgerQ' = Append(ledgerQ, cbEv)
    /\ cb' = "idle"
    /\ UNCHANGED <<peer, nextBlock, msgs, cbEv, rbSeq, nextAdm, bus, disp,
                   dispEv, led, ledEv, committed, committedId, pending,
                   droppedLive>>

\* In English: "The peer has sent everything."
\* Literally: "CbFinish is defined as: cb is idle and msgs equals MaxMsgs;
\*   cb next is "done"."
CbFinish ==
    /\ cb = "idle"
    /\ msgs = MaxMsgs
    /\ cb' = "done"
    /\ UNCHANGED <<peer, nextBlock, msgs, cbEv, rbSeq, nextAdm, bus, disp,
                   dispEv, ledgerQ, led, ledEv, committed, committedId,
                   pending, droppedLive>>

\* ------------------------------------------- selector rollback dispatcher

\* In English: "The dispatch goroutine takes the oldest buffered rollback."
\* Literally: "DispRecv is defined as: disp is idle and bus is not empty;
\*   dispEv next is the head of bus, bus next is its tail, disp next is
\*   "handle"."
DispRecv ==
    /\ disp = "idle"
    /\ bus # <<>>
    /\ dispEv' = Head(bus)
    /\ bus' = Tail(bus)
    /\ disp' = "handle"
    /\ UNCHANGED <<peer, nextBlock, msgs, cb, cbEv, rbSeq, nextAdm, ledgerQ,
                   led, ledEv, committed, committedId, pending, droppedLive>>

\* In English: "HandlePeerRollbackEvent applies it under the lock [D3]."
\* Literally: "DispHandle is defined as: disp is "handle"; the selector
\*   applies dispEv's rollback; disp next is idle."
DispHandle ==
    /\ disp = "handle"
    /\ SelectorRollback(dispEv.pt, dispEv.s)
    /\ disp' = "idle"
    /\ UNCHANGED <<peer, nextBlock, msgs, cb, cbEv, rbSeq, nextAdm, bus,
                   dispEv, ledgerQ, led, ledEv>>

\* ------------------------------------------------------------------ ledger

\* In English: "The ledger takes the oldest chain-sync event. A rollback
\* touches only the ledger's own chain (not modelled); an admitted header
\* goes on to be committed to the selector after the ledger's lock is
\* released [D5]."
\* Literally: "LedRecv is defined as: led is idle and ledgerQ is not empty;
\*   ledgerQ next is its tail; if its head is a header then led next is
\*   "commit" and ledEv next is that header, else both are unchanged."
LedRecv ==
    /\ led = "idle"
    /\ ledgerQ # <<>>
    /\ ledgerQ' = Tail(ledgerQ)
    /\ IF Head(ledgerQ).kind = "hdr"
          THEN /\ led' = "commit"
               /\ ledEv' = Head(ledgerQ)
          ELSE UNCHANGED <<led, ledEv>>
    /\ UNCHANGED <<peer, nextBlock, msgs, cb, cbEv, rbSeq, nextAdm, bus, disp,
                   dispEv, committed, committedId, pending, droppedLive>>

\* In English: "commitPeerTipAdmission [D5]: an id at or below
\* committedPeerTips is already resolved; a staged candidate is promoted
\* along with every older one; an unstaged one becomes the frontier through
\* the observed-update fallback."
\* Literally: "LedCommit is defined as: led is "commit"; with e the header:
\*   if e's id is at most committedId nothing changes; else if some pending
\*   index i has e's id, committed next is that candidate's chain,
\*   committedId next is e's id and pending next is what follows i; else
\*   committed next is e's chain and committedId next is e's id, pending
\*   unchanged. led next is idle."
LedCommit ==
    /\ led = "commit"
    /\ LET e == ledEv IN
        IF e.id <= committedId
           THEN UNCHANGED <<committed, committedId, pending>>
        ELSE IF \E i \in 1..Len(pending) : pending[i].id = e.id
           THEN LET i == CHOOSE i \in 1..Len(pending) : pending[i].id = e.id IN
                /\ committed' = pending[i].chain
                /\ committedId' = e.id
                /\ pending' = SubSeq(pending, i + 1, Len(pending))
           ELSE /\ committed' = e.chain
                /\ committedId' = e.id
                /\ UNCHANGED pending
    /\ led' = "idle"
    /\ UNCHANGED <<peer, nextBlock, msgs, cb, cbEv, rbSeq, nextAdm, bus, disp,
                   dispEv, ledgerQ, ledEv, droppedLive>>

\* ------------------------------------------------------------------- whole

\* In English: "Every goroutine has finished and every buffer is empty."
\* Literally: "Quiescent is defined as: cb is "done", bus and ledgerQ are
\*   empty, and disp and led are idle."
Quiescent ==
    /\ cb = "done"
    /\ bus = <<>>
    /\ ledgerQ = <<>>
    /\ disp = "idle"
    /\ led = "idle"

\* In English: "The run has ended: stutter, so the end is not a deadlock.
\* Enabled only when nothing is left to run, so it hides no blocked step."
\* Literally: "Terminated is defined as: Quiescent and nothing changes."
Terminated == Quiescent /\ UNCHANGED vars

Next ==
    \/ RecvForward \/ RecvBackward \/ RbBus \/ ToLedger \/ CbFinish
    \/ DispRecv \/ DispHandle
    \/ LedRecv \/ LedCommit
    \/ Terminated

\* In English: "The steps of each goroutine."
\* Literally: "CbStep is the disjunction of the callback's actions;
\*   DispStep and LedStep likewise for the two dispatch goroutines."
CbStep == RecvForward \/ RecvBackward \/ RbBus \/ ToLedger \/ CbFinish
DispStep == DispRecv \/ DispHandle
LedStep == LedRecv \/ LedCommit

Spec == Init /\ [][Next]_vars

\* In English: "Each goroutine that can keep stepping eventually does."
\* Literally: "FairSpec is Spec, and weak fairness on CbStep, DispStep and
\*   LedStep." WF_vars(A) says: if A stays enabled, A eventually happens.
FairSpec == Spec /\ WF_vars(CbStep) /\ WF_vars(DispStep) /\ WF_vars(LedStep)

\* ------------------------------------------------------------- properties

\* In English: "A rollback never deletes a candidate the callback staged
\* after reading it: such a candidate extends the post-rollback chain [R1]."
\* Literally: "NoLiveCandidateDropped is defined as: droppedLive is FALSE."
NoLiveCandidateDropped == ~droppedLive

\* In English: "Once everything has run, the selector tracks the peer at
\* the tip of the peer's chain, as the reference candidate is [R1]."
\* Literally: "ConvergedView is defined as: Quiescent implies committed
\*   equals peer and nothing is staged."
ConvergedView == Quiescent => (committed = peer /\ pending = <<>>)

\* In English: "Every run ends with everything run."
\* Literally: "Terminates is defined as: eventually Quiescent."
Terminates == <>Quiescent

=============================================================================
