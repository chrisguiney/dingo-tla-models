---------------------------- MODULE AntiFlapPin ----------------------------
(***************************************************************************)
(* Dingo's anti-flap pin at the tip: two live peers serve the same chain, *)
(* one delivers each new block a moment before the other, and the node    *)
(* applies blocks from its active connection only. Does the active        *)
(* connection move away from a peer that is delivering every block on     *)
(* time? And does it still move away from a peer that stops delivering?   *)
(*                                                                         *)
(* Reference:                                                              *)
(*   [R1] ouroboros-consensus ec239d57f618 Storage/ChainDB/Impl/          *)
(*        ChainSel.hs chainSelection: the node adopts a strictly preferred *)
(*        candidate; it has no active connection to keep or hand over.    *)
(*   [R2] ouroboros-network 5f356486ab3e ouroboros-network/lib/Ouroboros/ *)
(*        Network/BlockFetch/Decision.hs fetchDecisions 251-311,          *)
(*        prioritisePeerChains 731-805, filterNotAlreadyInFlightWithOther- *)
(*        Peers 660-662: at the tip (FetchModeDeadline) every peer whose  *)
(*        candidate is plausible is asked for the missing blocks, ordered *)
(*        by chain preference then GSV; nothing is pinned. UNSOURCED: the *)
(*        pin and its stall escape are Dingo's own (DRIFT D26), so the    *)
(*        model asks only that the escape fires for a failing incumbent   *)
(*        and not for a quiet chain.                                      *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                         *)
(*   [D1] chainselection/selector.go evaluateBestPeerLocked: a challenger *)
(*        that is strictly preferred, against a selectable incumbent,     *)
(*        takes over only if pinIncumbentDuringCatchUpLocked releases.    *)
(*   [D2] selector.go pinIncumbentDuringCatchUpLocked: releases when      *)
(*        localTipStalledLocked or the challenger leads by more than      *)
(*        catchUpPinHeadMargin (2), each gated by SwitchBackCooldown      *)
(*        (2 s) per connection and globally.                              *)
(*   [D3] selector.go localTipStalledLocked: stalled when                 *)
(*        localTipProgressAt is catchUpPinStallTimeout (20 s) old.        *)
(*   [D4] selector.go SetLocalTip: the only writer of localTipProgressAt; *)
(*        set when the tip's block number passes localTipProgressBlock.   *)
(*   [D5] internal/chainsyncrecycler/recycler.go observeLocalTip: the     *)
(*        only steady-state caller of SetLocalTip, once per tick;         *)
(*        node_chainsync_recycler.go sets the tick to                     *)
(*        min(max(StallTimeout/2, 10 s), 30 s), 30 s by default.          *)
(*   [D6] selector.go evaluationLoop: EvaluateAndSwitch every             *)
(*        EvaluationInterval (10 s), and after each delivered header.     *)
(*   [D7] selector.go bestKnownBlockNumber, genesis_corroboration.go      *)
(*        frontierTrustedLocked: in Genesis mode a frontier is trusted    *)
(*        only when another live, eligible, non-stale peer delivered the  *)
(*        same point; in Praos mode every eligible, non-stale frontier    *)
(*        is.                                                             *)
(*   [D8] selector.go observeLocalProgressLocked: fix/chainselection-flap *)
(*        0e34ecb2f restarts the clock while no TRUSTED frontier [D7] is  *)
(*        past the applied tip; 6867e5e5b while no live, eligible,        *)
(*        non-stale peer has DELIVERED a header past it                   *)
(*        (deliveredFrontierPastLocked).                                  *)
(*                                                                         *)
(* Time is in abstract units; the defaults keep Dingo's ratios: a stall   *)
(* timeout of 4 (20 s), a sample every 6 (30 s), an evaluation every 2    *)
(* (10 s).                                                                *)
(*                                                                         *)
(* Not modelled: forks (both peers serve one chain), the per-connection   *)
(* debounce (two peers, so the global cooldown covers it), the mandatory  *)
(* release of a closed, stale or ineligible incumbent, Genesis mode       *)
(* beyond what the stall clock reads [D7] (a lone challenger is taken to  *)
(* be selectable, as with MinCorroboratingPeers 0), the near-tip          *)
(* blockfetch shadow, and rollbacks.                                      *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Peers,         \* the connections, {1, 2}
    MaxBlocks,     \* blocks the network produces in total
    Margin,        \* catchUpPinHeadMargin [D2]
    StallTimeout,  \* catchUpPinStallTimeout [D3]
    SampleEvery,   \* the recycler tick that calls SetLocalTip [D5]
    EvalEvery,     \* the evaluation loop's interval [D6]
    Cooldown,      \* SwitchBackCooldown [D2]
    Lag,           \* a live peer delivers a block within Lag of its slot
    ProduceBy,     \* the last time a block may be produced
    MaxTime,       \* the time the model stops at
    LiveClock,     \* FALSE: Dingo [D4, D5], the progress clock moves only
                   \* when the tick samples the applied tip; TRUE: each
                   \* evaluation reads the applied tip itself
    CaughtUpStamp, \* FALSE: Dingo; TRUE: the fix, an evaluation that finds
                   \* nothing delivered beyond the applied tip restarts
                   \* the stall clock (nothing to apply is not a stall)
    TrustedStamp,  \* with CaughtUpStamp: TRUE, 0e34ecb2f, the restart
                   \* compares the trusted frontier [D7]; FALSE, 6867e5e5b,
                   \* the delivered frontier [D8]
    Genesis,       \* TRUE: Genesis mode, a frontier is trusted only when
                   \* another peer delivered it too [D7]
    Escape,        \* TRUE: Dingo; FALSE: a mutation without the stall
                   \* escape
    MayDie         \* TRUE: one peer may stop delivering, still connected

VARIABLES
    now,       \* the wall clock
    produced,  \* blocks the network has produced
    prodAt,    \* [1..MaxBlocks -> the time each block was produced]
    dlv,       \* [Peers -> the highest block each peer has delivered]
    dead,      \* [Peers -> BOOLEAN]: the peer stopped delivering
    local,     \* the applied tip's block number
    best,      \* the active connection (bestPeerConn)
    progAt,    \* localTipProgressAt [D4]
    progBlock, \* localTipProgressBlock [D4]: the applied tip as last seen
    lastSw,    \* lastDiscretionarySwitchAt [D2]
    pending    \* an evaluation is due (a delivery or the loop's tick)

\* Literally: "vars is the tuple of all eleven variables."
vars == <<now, produced, prodAt, dlv, dead, local, best, progAt, progBlock,
          lastSw, pending>>

\* In English: "Every variable holds a value of the expected kind."
\* Literally: "each variable lies in its range; prodAt maps every block
\*   index to a time; dlv and dead map every peer to a block number and a
\*   Boolean."
TypeOK ==
    /\ now \in 0..MaxTime
    /\ produced \in 0..MaxBlocks
    /\ prodAt \in [1..MaxBlocks -> 0..MaxTime]
    /\ dlv \in [Peers -> 0..MaxBlocks]
    /\ dead \in [Peers -> BOOLEAN]
    /\ local \in 0..MaxBlocks
    /\ best \in Peers
    /\ progAt \in 0..MaxTime
    /\ progBlock \in 0..MaxBlocks
    /\ lastSw \in 0..MaxTime
    /\ pending \in BOOLEAN

\* In English: "The highest block any peer has delivered: the selector's
\* best known block."
\* Literally: "Frontier is the dlv[p] that no other dlv[q] exceeds."
Frontier == CHOOSE m \in {dlv[p] : p \in Peers} :
                \A q \in Peers : dlv[q] <= m

\* In English: "The highest frontier the selector trusts [D7]: in Praos
\* mode every delivered one; in Genesis mode only one that another peer
\* has delivered too, so a lone leader's headers are not counted."
\* Literally: "without Genesis, Frontier; with it, the largest positive
\*   dlv[p] that some other peer's dlv[q] reaches, or 0 if none does."
TrustedFrontier ==
    IF ~Genesis THEN Frontier
    ELSE LET T == {dlv[p] : p \in {x \in Peers :
                       dlv[x] > 0 /\ \E q \in Peers \ {x} : dlv[q] >= dlv[x]}}
         IN CHOOSE m \in T \cup {0} : \A t \in T : t <= m

\* In English: "The frontier the caught-up restart compares with the
\* applied tip [D8]."
\* Literally: "TrustedFrontier with TrustedStamp, else Frontier."
StampFrontier == IF TrustedStamp THEN TrustedFrontier ELSE Frontier

\* In English: "The node starts caught up at block 0 with the stall clock
\* just set (SetLocalTip at startup), following either peer."
\* Literally: "now, produced, local, progAt, progBlock and lastSw are 0;
\*   no block has a time; no peer delivered or died; best is some peer;
\*   nothing is pending."
Init ==
    /\ now = 0
    /\ produced = 0
    /\ prodAt = [b \in 1..MaxBlocks |-> 0]
    /\ dlv = [p \in Peers |-> 0]
    /\ dead = [p \in Peers |-> FALSE]
    /\ local = 0
    /\ best \in Peers
    /\ progAt = 0
    /\ progBlock = 0
    /\ lastSw = 0
    /\ pending = FALSE

\* In English: "The network produces the next block, at most one per
\* time unit, until ProduceBy."
\* Literally: "fewer than MaxBlocks exist, now is at most ProduceBy and
\*   the previous block, if there is one, is older than now; produced goes up by
\*   one and the new block's time is now."
Produce ==
    /\ produced < MaxBlocks
    /\ now <= ProduceBy
    /\ IF produced = 0 THEN TRUE ELSE prodAt[produced] < now
    /\ produced' = produced + 1
    /\ prodAt' = [prodAt EXCEPT ![produced + 1] = now]
    /\ UNCHANGED <<now, dlv, dead, local, best, progAt, progBlock, lastSw,
                   pending>>

\* In English: "A live peer delivers the next block's header; the callback
\* asks for an evaluation [D6]."
\* Literally: "p has not died and has a produced block left to deliver;
\*   dlv[p] goes up by one and pending becomes TRUE."
Deliver(p) ==
    /\ ~dead[p]
    /\ dlv[p] < produced
    /\ dlv' = [dlv EXCEPT ![p] = dlv[p] + 1]
    /\ pending' = TRUE
    /\ UNCHANGED <<now, produced, prodAt, dead, local, best, progAt,
                   progBlock, lastSw>>

\* In English: "A peer stops delivering but stays connected, so its entry
\* stays selectable; at most one peer does."
\* Literally: "MayDie holds and no peer has died; dead[p] becomes TRUE."
Die(p) ==
    /\ MayDie
    /\ \A q \in Peers : ~dead[q]
    /\ dead' = [dead EXCEPT ![p] = TRUE]
    /\ UNCHANGED <<now, produced, prodAt, dlv, local, best, progAt,
                   progBlock, lastSw, pending>>

\* In English: "The ledger applies the next block, fetched from the
\* active connection."
\* Literally: "the active peer delivered past local; local goes up by
\*   one."
Apply ==
    /\ local < dlv[best]
    /\ local' = local + 1
    /\ UNCHANGED <<now, produced, prodAt, dlv, dead, best, progAt,
                   progBlock, lastSw, pending>>

\* In English: "One evaluation [D1]: first the progress clock is brought
\* up to date (from the applied tip itself with LiveClock, and restarted
\* when nothing is waiting to be applied with CaughtUpStamp), then a
\* strictly preferred challenger takes over if the pin releases [D2]."
\* Literally: "seen is local with LiveClock, else progBlock; pa is now if
\*   LiveClock and local passed progBlock, else progAt; pa2 is now if
\*   CaughtUpStamp and StampFrontier is at most seen, else pa; stalled is
\*   whether now - pa2 is at least StallTimeout. If some other peer c
\*   delivered more than best, the cooldown has passed, and either Escape
\*   and stalled or c leads by more than Margin, best becomes c and lastSw
\*   now; otherwise both stay. progAt becomes pa2, progBlock seen, pending
\*   FALSE."
Evaluate ==
    /\ pending
    /\ LET seen == IF LiveClock THEN local ELSE progBlock
           pa == IF LiveClock /\ local > progBlock THEN now ELSE progAt
           pa2 == IF CaughtUpStamp /\ StampFrontier <= seen THEN now ELSE pa
           stalled == now >= pa2 + StallTimeout
           Takes(c) ==
               /\ c # best
               /\ dlv[c] > dlv[best]
               /\ now >= lastSw + Cooldown
               /\ \/ Escape /\ stalled
                  \/ dlv[c] > dlv[best] + Margin
       IN /\ \/ \E c \in Peers :
                    /\ Takes(c)
                    /\ best' = c
                    /\ lastSw' = now
             \/ /\ \A c \in Peers : ~Takes(c)
                /\ UNCHANGED <<best, lastSw>>
          /\ progAt' = pa2
          /\ progBlock' = seen
    /\ pending' = FALSE
    /\ UNCHANGED <<now, produced, prodAt, dlv, dead, local>>

\* In English: "A live peer that has not delivered a block Lag after its
\* production holds time back: live peers are on time by definition."
\* Literally: "for every peer p that has not died and every produced
\*   block b, b's production time plus Lag is past now, or p delivered
\*   b."
LivePeersOnTime ==
    \A p \in Peers : \A b \in 1..produced :
        dead[p] \/ dlv[p] >= b \/ prodAt[b] + Lag > now

\* In English: "Time advances once every due evaluation ran, every
\* fetchable block is applied, and live peers are on time. On a recycler
\* tick SetLocalTip samples the applied tip [D4, D5]; on a loop tick an
\* evaluation becomes due [D6]."
\* Literally: "now is below MaxTime, nothing is pending, local has caught
\*   up with the active peer, LivePeersOnTime holds; now goes up by one;
\*   if the new now is a multiple of SampleEvery, progAt becomes the new
\*   now when local passed progBlock, and progBlock becomes local; pending
\*   becomes TRUE when the new now is a multiple of EvalEvery."
Tick ==
    /\ now < MaxTime
    /\ ~pending
    /\ local >= dlv[best]
    /\ LivePeersOnTime
    /\ now' = now + 1
    /\ IF (now + 1) % SampleEvery = 0
          THEN /\ progAt' = IF local > progBlock THEN now + 1 ELSE progAt
               /\ progBlock' = local
          ELSE UNCHANGED <<progAt, progBlock>>
    /\ pending' = ((now + 1) % EvalEvery = 0)
    /\ UNCHANGED <<produced, prodAt, dlv, dead, local, best, lastSw>>

\* In English: "The model stops at MaxTime."
\* Literally: "now is MaxTime and nothing changes."
Done == now = MaxTime /\ UNCHANGED vars

\* Literally: "Next is any of the actions above."
Next ==
    \/ Produce
    \/ \E p \in Peers : Deliver(p) \/ Die(p)
    \/ Apply
    \/ Evaluate
    \/ Tick
    \/ Done

\* In English: "Deliveries, applies, evaluations and the clock are never
\* postponed forever; production and death are optional."
\* Literally: "Init, then Next steps, with weak fairness for each
\*   Deliver(p), Apply, Evaluate and Tick."
Spec == Init /\ [][Next]_vars
        /\ \A p \in Peers : WF_vars(Deliver(p))
        /\ WF_vars(Apply) /\ WF_vars(Evaluate) /\ WF_vars(Tick)

(***************************************************************************)
(* Properties                                                              *)
(***************************************************************************)

\* In English: "The active connection never leaves a peer that is still
\* delivering every block on time: a challenger's one-block head start
\* on a quiet chain is not a stall."
\* Literally: "in every step that changes best, the old best had died."
NoSwitchFromLiveIncumbent ==
    [][best' # best => dead[best]]_<<best>>

\* In English: "Every produced block is eventually applied for good, so
\* the node never stays pinned to a peer that stopped delivering."
\* Literally: "eventually, always, local equals produced."
AllApplied == <>[](local = produced)
=============================================================================
