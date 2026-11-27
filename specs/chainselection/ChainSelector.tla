--------------------------- MODULE ChainSelector ---------------------------
(***************************************************************************)
(* Dingo's chain selector: which connected peer the node follows, as      *)
(* peers deliver headers, connections close, several goroutines decide    *)
(* under the selector lock and publish their decisions after releasing     *)
(* it, and the node repoints its active chain-sync connection.             *)
(*                                                                         *)
(* Reference (what the selection must respect):                           *)
(*   [R1] ouroboros-consensus ec239d57f618 Protocol/Praos/Common.hs        *)
(*        comparePraos 186-224: the longer chain wins; at equal length     *)
(*        the lower VRF wins when the tiebreaker is armed; otherwise the   *)
(*        chains are equal. Block/SupportsProtocol.hs preferCandidate:    *)
(*        switch only to a strictly preferred candidate.                   *)
(*   [R2] ouroboros-consensus ec239d57f618 Storage/ChainDB/Impl/          *)
(*        ChainSel.hs chainSelection: candidates intersect the current     *)
(*        chain within k blocks (the volatile DB); MiniProtocol/ChainSync/ *)
(*        Client.hs ForkTooDeep: a peer whose chain forks deeper than k    *)
(*        is disconnected, so its candidate never reaches selection.       *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                         *)
(*   [D1] chainselection/selector.go evaluateBestPeerLocked: scan the      *)
(*        selectable tracked peers (map order), keep the incumbent when    *)
(*        CompareTips says equal or it still wins comparePeerTips.         *)
(*   [D2] selector.go isPeerSelectableWithBestKnownBlockLocked: live,     *)
(*        not more than k blocks behind the local tip, not more than k    *)
(*        blocks behind bestKnownBlockNumber. In Praos mode               *)
(*        frontierTrustedLocked does not ask whether the connection is    *)
(*        live, so a dead tracked peer's frontier still counts            *)
(*        (FrontierLive = FALSE; the fix asks it).                        *)
(*   [D3] selector.go updatePeerTipObservedLinkedDisposition and          *)
(*        HandlePeerRollbackEvent: ConnectionLive is checked before       *)
(*        cs.mutex is taken; under the lock a missing entry is created.   *)
(*        The roll-forward path evaluates only when the peer now beats    *)
(*        the best (or there is none); a rollback always evaluates.       *)
(*   [D4] selector.go removePeer (ConnectionClosedEvent, node.go): delete *)
(*        the entry; if it was the best, select again over the rest with  *)
(*        no incumbent and publish a switch, or stage selected-none.      *)
(*        cleanupStalePeers removes an entry idle for twice               *)
(*        StaleTipThreshold.                                               *)
(*   [D5] selector.go publishSelection: decisions are made under          *)
(*        cs.mutex and published after it is released, so two deciders   *)
(*        may publish in the reverse of decision order. Switch and        *)
(*        selected-none events travel in separate ordered lanes.          *)
(*   [D6] node_chainsync_recycler.go handleChainSwitchEvent: ignore a     *)
(*        switch unless GetBestPeer still names its target, then          *)
(*        TrySetClientConnId (fails for a closed connection);             *)
(*        handleChainSelectedNoneEvent clears only while GetBestPeer is   *)
(*        nil. A closed connection's chain-sync state is removed, which   *)
(*        clears it as the active connection.                             *)
(*   [D7] ledger/chainsync.go tryResolveForkPinned: the ledger adopts a   *)
(*        fork only when it beats the local tip (comparePraos ABetter);   *)
(*        chain/chain.go refuses a rollback deeper than k.                *)
(*                                                                         *)
(* Not modelled: Genesis mode (density, corroboration, the Limit on       *)
(* Eagerness), the anti-flap incumbent pin, eligibility and priority,     *)
(* tip plausibility, eviction at capacity, the transport-only allowance   *)
(* (every peer here advertises its own tip, the case where it does not    *)
(* apply), and the ledger's own pipeline handoff on a switch.             *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Peers,        \* connections, as numbers; the lower number is the
                  \* lower connection ID, which wins a tie between two
                  \* peers on the same block
    Labels,       \* block labels, as numbers; a chain is a sequence of
                  \* them, and a tip's label is its VRF output (lower wins)
    MaxLen,       \* the longest chain any peer may deliver
    InitLen,      \* the node's chain at the start: InitLen blocks of the
                  \* lowest label
    K,            \* the security parameter, in blocks
    Armed,        \* TRUE when the equal-length VRF tiebreaker applies
    MaxSteps,     \* header deliveries and adoptions in total
    MaxCloses,    \* connections that may close
    RecheckLive,  \* FALSE: Dingo [D3]; TRUE: the fix, a new entry made
                  \* for a connection that closed meanwhile is removed
    FrontierLive, \* FALSE: Dingo [D2]; TRUE: the fix, a closed peer's
                  \* frontier is not the best known block
    NodeRecheck,  \* TRUE as in Dingo [D6]; FALSE is a mutation
    KeepOnEqual,  \* TRUE as in Dingo [D1]; FALSE is a mutation
    LedgerKBound  \* TRUE as in Dingo [D7]; FALSE is a mutation

\* In English: "Values that stand for 'no peer', 'no chain' and 'no
\* event'. TLC compares only values of one kind, so each has the shape of
\* the values it stands beside: a number, a sequence, a record."
\* Literally: "NoPeer is 0; None is the sequence holding 0 (0 is no
\*   label); NoEvt is the record with kind "noevt" and to 0."
NoPeer == 0
None == <<0>>
NoEvt == [kind |-> "noevt", to |-> 0]

\* In English: "The evaluation loop and the close handler, numbered apart
\* from the peers."
\* Literally: "Loop is 100 and Closer is 101."
Loop == 100
Closer == 101

\* In English: "Every goroutine that can decide: each peer's chain-sync
\* callback, the selector's evaluation loop, and the close handler."
\* Literally: "Deciders is defined as Peers joined with the set holding
\*   Loop and Closer."
Deciders == Peers \cup {Loop, Closer}

\* In English: "Every chain of at most MaxLen blocks."
\* Literally: "Chains is defined as the union, over every n from 0 to
\*   MaxLen, of the functions from 1..n to Labels."
\* ([1..n -> S] is the set of all sequences of length n over S.)
Chains == UNION {[1..n -> Labels] : n \in 0..MaxLen}

\* In English: "The node's starting chain: InitLen blocks, each with the
\* lowest label."
\* Literally: "InitLocal is defined as the sequence of length InitLen
\*   whose every element is the smallest label."
InitLocal ==
    [i \in 1..InitLen |-> CHOOSE l \in Labels : \A m \in Labels : l <= m]

\* In English: "The length of the longest common prefix of a and b."
\* Literally: "LCP(a, b) is defined as the largest n from 0 to the shorter
\*   length such that the first n elements of a and b are equal."
LCP(a, b) ==
    LET m == IF Len(a) <= Len(b) THEN Len(a) ELSE Len(b)
    IN CHOOSE n \in 0..m :
         /\ SubSeq(a, 1, n) = SubSeq(b, 1, n)
         /\ \A j \in 0..m : SubSeq(a, 1, j) = SubSeq(b, 1, j) => j <= n

\* In English: "How many blocks of a must be rolled back to adopt b."
\* Literally: "Depth(a, b) is defined as the length of a minus LCP(a, b)."
Depth(a, b) == Len(a) - LCP(a, b)

\* In English: "a is b with blocks added (or b itself)."
\* Literally: "Extends(a, b) is defined as: a is at least as long as b and
\*   the first Len(b) elements of a are b."
Extends(a, b) == Len(a) >= Len(b) /\ SubSeq(a, 1, Len(b)) = b

\* In English: "The Praos order of two chains [R1]: "A" when a is
\* preferred, "B" when b is, "Eq" when neither is."
\* Literally: "ChainCmp(a, b) is defined as: if a is longer, "A"; if b is
\*   longer, "B"; if the tiebreaker is armed, both are non-empty and their
\*   last labels' VRFs differ, the one with the lower VRF; otherwise "Eq"."
ChainCmp(a, b) ==
    IF Len(a) > Len(b) THEN "A"
    ELSE IF Len(b) > Len(a) THEN "B"
    ELSE IF Armed /\ Len(a) > 0
            /\ a[Len(a)] # b[Len(b)]
         THEN IF a[Len(a)] < b[Len(b)] THEN "A" ELSE "B"
    ELSE "Eq"

VARIABLES
    local,      \* the node's adopted chain (the ledger's)
    cand,       \* [Peers -> Chains \cup {None}]: what each peer delivered
    live,       \* connections the connection manager still holds
    tracked,    \* [Peers -> Chains \cup {None}]: the selector's peerTips
    best,       \* the selector's bestPeerConn
    upd,        \* [Peers -> state of that peer's update call]:
                \* "idle", "checked" (ConnectionLive said yes, lock not
                \* yet taken), "recheck" (the fix), "eval"
    updTip,     \* [Peers -> the chain the update carries]
    updEval,    \* [Peers -> BOOLEAN]: the update asked for an evaluation
    updRb,      \* [Peers -> BOOLEAN]: the update is a rollback
    out,        \* [Deciders -> event decided, not yet published]
    closedQ,    \* ConnectionClosedEvents not yet handled
    nodeQ,      \* switch events not yet handled by the node
    noneQ,      \* selected-none events not yet handled by the node
    nodeActive, \* the node's active chain-sync connection
    evaluated,  \* a full evaluation ran since the last relevant change
    steps,      \* deliveries and adoptions so far
    closes,     \* closes so far
    maxRb       \* the deepest rollback the ledger has made

\* Literally: "vars is defined as the tuple of all the variables."
vars == <<local, cand, live, tracked, best, upd, updTip, updEval, updRb,
          out, closedQ, nodeQ, noneQ, nodeActive, evaluated, steps, closes,
          maxRb>>

\* In English: "The shape of every variable."
\* Literally: "TypeOK is defined as: each variable lies in its set."
TypeOK ==
    /\ local \in Chains
    /\ cand \in [Peers -> Chains \cup {None}]
    /\ live \subseteq Peers
    /\ tracked \in [Peers -> Chains \cup {None}]
    /\ best \in Peers \cup {NoPeer}
    /\ upd \in [Peers -> {"idle", "checked", "recheck", "eval"}]
    /\ out \in [Deciders -> {NoEvt} \cup [kind : {"switch", "none"},
                                          to : Peers \cup {NoPeer}]]
    /\ updTip \in [Peers -> Chains \cup {None}]
    /\ nodeActive \in Peers \cup {NoPeer}
    /\ evaluated \in BOOLEAN

(***************************************************************************)
(* Selection, as functions of a peerTips map t and a live set lv, so the   *)
(* same rule can be applied to the state before or after a change.         *)
(***************************************************************************)

\* In English: "The highest block number any tracked peer delivered
\* [D2]; liveness is asked only with FrontierLive."
\* Literally: "BestKnown(t, lv) is defined as the largest Len(t[p]) over
\*   the peers p with an entry (and in lv, with FrontierLive), or 0 when
\*   none has one."
BestKnown(t, lv) ==
    LET ls == {Len(t[p]) : p \in {q \in Peers :
                                    t[q] # None /\ (FrontierLive => q \in lv)}}
    IN IF ls = {} THEN 0 ELSE CHOOSE n \in ls : \A m \in ls : m <= n

\* In English: "The peers the selector may select [D2]: tracked, live,
\* within k blocks of the local tip and of the best known frontier."
\* Literally: "Sel(t, lv) is defined as the peers p such that t[p] is a
\*   chain, p is in lv, Len(t[p]) + K is at least Len(local), and
\*   Len(t[p]) + K is at least BestKnown(t, lv)."
Sel(t, lv) ==
    {p \in Peers :
        /\ t[p] # None
        /\ p \in lv
        /\ Len(t[p]) + K >= Len(local)
        /\ Len(t[p]) + K >= BestKnown(t, lv)}

\* In English: "comparePeerTips in Praos mode: the chain order, and for
\* two peers on the same block the connection order (the lower number wins)."
\* Literally: "PeerCmp(t, p, q) is defined as ChainCmp of their chains
\*   unless that is "Eq" and the chains are the same, in which case "A"
\*   when p ranks lower than q and "B" otherwise."
PeerCmp(t, p, q) ==
    LET c == ChainCmp(t[p], t[q])
    IN IF c = "Eq" /\ t[p] = t[q]
       THEN IF p < q THEN "A" ELSE "B"
       ELSE c

\* In English: "Every order in which a map can be iterated over S."
\* Literally: "Orders(S) is defined as the sequences of length |S| over S
\*   with no element repeated."
Orders(S) ==
    {o \in [1..Cardinality(S) -> S] :
        \A i, j \in 1..Cardinality(S) : i # j => o[i] # o[j]}

\* In English: "The scan in selectBestChainWithBestKnownBlockLocked: walk
\* the peers in order, replacing the running best only by a peer that
\* beats it."
\* Literally: "Scan(t, o, b) is defined as b when o is empty; otherwise
\*   Scan of the tail of o, starting from the head of o if it beats b,
\*   else from b."
RECURSIVE Scan(_, _, _)
Scan(t, o, b) ==
    IF o = <<>> THEN b
    ELSE Scan(t, Tail(o), IF PeerCmp(t, Head(o), b) = "A" THEN Head(o) ELSE b)

\* In English: "Every peer the scan can return, over every map order;
\* NoPeer when nothing is selectable."
\* Literally: "ScanResults(t, lv) is defined as {NoPeer} if Sel is empty,
\*   else the set of Scan results over every order of Sel."
ScanResults(t, lv) ==
    IF Sel(t, lv) = {} THEN {NoPeer}
    ELSE {Scan(t, Tail(o), Head(o)) : o \in Orders(Sel(t, lv))}

\* In English: "The incumbent rule of evaluateBestPeerLocked [D1]: a
\* selectable incumbent stays when the challenger's chain is only equal
\* to its own, or when it still wins the peer comparison."
\* Literally: "Keep(t, lv, prev, nb) is defined as prev if prev is
\*   selectable, differs from nb, and either (KeepOnEqual and the chains
\*   compare "Eq") or prev beats nb; otherwise nb."
Keep(t, lv, prev, nb) ==
    IF /\ prev \in Sel(t, lv)
       /\ nb # NoPeer
       /\ prev # nb
       /\ \/ KeepOnEqual /\ ChainCmp(t[nb], t[prev]) = "Eq"
          \/ PeerCmp(t, prev, nb) = "A"
    THEN prev ELSE nb

\* In English: "The event a decision from prev to nb publishes: a switch
\* when it names a new peer, selected-none when it drops one."
\* Literally: "EventFor(prev, nb) is defined as: if nb is NoPeer, a none
\*   event when prev is a peer, else no event; if nb differs from prev, a
\*   switch to nb; otherwise no event."
EventFor(prev, nb) ==
    IF nb = NoPeer
    THEN IF prev # NoPeer THEN [kind |-> "none", to |-> NoPeer] ELSE NoEvt
    ELSE IF nb # prev THEN [kind |-> "switch", to |-> nb] ELSE NoEvt

(***************************************************************************)
(* Actions.                                                                *)
(***************************************************************************)

\* In English: "Nothing is tracked or selected; every connection is open."
\* Literally: "Init is defined as: local is InitLocal, no peer has a chain
\*   or an entry, every peer is live, nothing is selected or in flight."
Init ==
    /\ local = InitLocal
    /\ cand = [p \in Peers |-> None]
    /\ live = Peers
    /\ tracked = [p \in Peers |-> None]
    /\ best = NoPeer
    /\ upd = [p \in Peers |-> "idle"]
    /\ updTip = [p \in Peers |-> None]
    /\ updEval = [p \in Peers |-> FALSE]
    /\ updRb = [p \in Peers |-> FALSE]
    /\ out = [d \in Deciders |-> NoEvt]
    /\ closedQ = <<>>
    /\ nodeQ = <<>>
    /\ noneQ = <<>>
    /\ nodeActive = NoPeer
    /\ evaluated = TRUE
    /\ steps = 0
    /\ closes = 0
    /\ maxRb = 0

\* In English: "A live peer's callback delivers a new chain (a roll
\* forward, or a rollback and roll forward) and passes the
\* ConnectionLive check outside the lock [D3]. One callback at a time per
\* connection: the previous one has returned and published."
\* Literally: "Deliver(p, c) is defined as: p is live, its update is idle,
\*   it has nothing to publish, c differs from what it delivered, and
\*   steps is below MaxSteps; cand[p] becomes c, the update is "checked"
\*   carrying c, it is a rollback unless c extends what p had delivered,
\*   and steps goes up by one."
Deliver(p, c) ==
    /\ p \in live /\ upd[p] = "idle" /\ out[p] = NoEvt
    /\ c # cand[p] /\ steps < MaxSteps
    /\ cand' = [cand EXCEPT ![p] = c]
    /\ upd' = [upd EXCEPT ![p] = "checked"]
    /\ updTip' = [updTip EXCEPT ![p] = c]
    /\ updRb' = [updRb EXCEPT ![p] = cand[p] # None /\ ~Extends(c, cand[p])]
    /\ steps' = steps + 1
    /\ UNCHANGED <<local, live, tracked, best, updEval, out, closedQ, nodeQ,
                   noneQ, nodeActive, evaluated, closes, maxRb>>

\* In English: "Under the lock the update stores the chain, creating the
\* entry if there is none, and decides whether to evaluate [D3]."
\* Literally: "Apply(p) is defined as: the update is "checked"; tracked[p]
\*   becomes its chain; it will evaluate when it is a rollback, nothing is
\*   selected, or p now beats the best; with the fix, a newly made entry
\*   goes to "recheck" first."
Apply(p) ==
    LET t == [tracked EXCEPT ![p] = updTip[p]]
        isNew == tracked[p] = None
        want == updRb[p] \/ best = NoPeer \/ PeerCmp(t, p, best) = "A"
    IN /\ upd[p] = "checked"
       /\ tracked' = t
       /\ updEval' = [updEval EXCEPT ![p] = want]
       /\ upd' = [upd EXCEPT ![p] =
                    IF RecheckLive /\ isNew THEN "recheck"
                    ELSE IF want THEN "eval" ELSE "idle"]
       /\ evaluated' = FALSE
       /\ UNCHANGED <<local, cand, live, best, updTip, updRb, out, closedQ,
                      nodeQ, noneQ, nodeActive, steps, closes, maxRb>>

\* In English: "removePeer under the lock [D4]: delete the entry; if it
\* was the best, select again over the rest (no incumbent), and set the
\* decider d's event."
\* Literally: "RemoveLocked(p, d) is defined as: tracked[p] becomes None;
\*   if best is p, best becomes some scan result over the rest and out[d]
\*   the event for that change, else both are unchanged; evaluated
\*   becomes TRUE after a reselection and FALSE otherwise."
RemoveLocked(p, d) ==
    LET t == [tracked EXCEPT ![p] = None]
    IN /\ tracked' = t
       /\ IF best = p
          THEN \E nb \in ScanResults(t, live) :
                 /\ best' = nb
                 /\ out' = [out EXCEPT ![d] = EventFor(p, nb)]
                 /\ evaluated' = TRUE
          ELSE /\ UNCHANGED <<best, out>>
               /\ evaluated' = FALSE

\* In English: "The fix: after the locked section, a callback that made a
\* new entry asks ConnectionLive again and removes the entry if the
\* connection closed meanwhile."
\* Literally: "Recheck(p) is defined as: the update is "recheck"; if p is
\*   not live, RemoveLocked(p, p) and the update is idle; otherwise the
\*   update goes on to "eval" or "idle" as Apply decided."
Recheck(p) ==
    /\ upd[p] = "recheck"
    /\ IF p \notin live
       THEN /\ RemoveLocked(p, p)
            /\ upd' = [upd EXCEPT ![p] = "idle"]
       ELSE /\ upd' = [upd EXCEPT ![p] = IF updEval[p] THEN "eval" ELSE "idle"]
            /\ UNCHANGED <<tracked, best, out, evaluated>>
    /\ UNCHANGED <<local, cand, live, updTip, updEval, updRb, closedQ, nodeQ,
                   noneQ, nodeActive, steps, closes, maxRb>>

\* In English: "evaluateBestPeerLocked for decider d [D1]: pick a scan
\* result, apply the incumbent rule, record the event to publish."
\* Literally: "Decide(d) is defined as: there is a scan result nb such
\*   that best becomes Keep(...nb) and out[d] the event from the old best
\*   to the new one; evaluated becomes TRUE."
Decide(d) ==
    \E nb \in ScanResults(tracked, live) :
        LET nb2 == Keep(tracked, live, best, nb)
        IN /\ best' = nb2
           /\ out' = [out EXCEPT ![d] = EventFor(best, nb2)]
           /\ evaluated' = TRUE

\* In English: "The update's own evaluateAndSwitch."
\* Literally: "Eval(p) is defined as: the update is "eval"; Decide(p) and
\*   the update becomes idle."
Eval(p) ==
    /\ upd[p] = "eval"
    /\ Decide(p)
    /\ upd' = [upd EXCEPT ![p] = "idle"]
    /\ UNCHANGED <<local, cand, live, tracked, updTip, updEval, updRb,
                   closedQ, nodeQ, noneQ, nodeActive, steps, closes, maxRb>>

\* In English: "The evaluation loop's tick or trigger."
\* Literally: "LoopEval is defined as: the loop has nothing to publish;
\*   Decide(Loop)."
LoopEval ==
    /\ out[Loop] = NoEvt
    /\ Decide(Loop)
    /\ UNCHANGED <<local, cand, live, tracked, upd, updTip, updEval, updRb,
                   closedQ, nodeQ, noneQ, nodeActive, steps, closes, maxRb>>

\* In English: "A decider publishes its event after releasing the lock
\* [D5]: switches and selected-none go to separate ordered lanes."
\* Literally: "Publish(d) is defined as: out[d] is an event; it is
\*   appended to nodeQ if a switch, to noneQ if none; out[d] is cleared."
Publish(d) ==
    /\ out[d] # NoEvt
    /\ IF out[d].kind = "switch"
       THEN /\ nodeQ' = Append(nodeQ, out[d].to)
            /\ UNCHANGED noneQ
       ELSE /\ noneQ' = Append(noneQ, out[d].to)
            /\ UNCHANGED nodeQ
    /\ out' = [out EXCEPT ![d] = NoEvt]
    /\ UNCHANGED <<local, cand, live, tracked, best, upd, updTip, updEval,
                   updRb, closedQ, nodeActive, evaluated, steps, closes,
                   maxRb>>

\* In English: "A connection closes: the manager forgets it, the node's
\* chain-sync state drops it as active, and a ConnectionClosedEvent is
\* queued [D6]."
\* Literally: "Close(p) is defined as: p is live and closes is below
\*   MaxCloses; p leaves live, is appended to closedQ, nodeActive is
\*   cleared if it was p, closes goes up by one, evaluated is FALSE."
Close(p) ==
    /\ p \in live /\ closes < MaxCloses
    /\ live' = live \ {p}
    /\ closedQ' = Append(closedQ, p)
    /\ nodeActive' = IF nodeActive = p THEN NoPeer ELSE nodeActive
    /\ closes' = closes + 1
    /\ evaluated' = FALSE
    /\ UNCHANGED <<local, cand, tracked, best, upd, updTip, updEval, updRb,
                   out, nodeQ, noneQ, steps, maxRb>>

\* In English: "The close handler calls RemovePeer [D4]."
\* Literally: "RemovePeer is defined as: the closer has nothing to publish
\*   and closedQ is not empty; RemoveLocked of its head, by the closer;
\*   the head is dropped."
RemovePeer ==
    /\ out[Closer] = NoEvt /\ closedQ # <<>>
    /\ RemoveLocked(Head(closedQ), Closer)
    /\ closedQ' = Tail(closedQ)
    /\ UNCHANGED <<local, cand, live, upd, updTip, updEval, updRb, nodeQ,
                   noneQ, nodeActive, steps, closes, maxRb>>

\* In English: "cleanupStalePeers removes an entry for a closed
\* connection whose close was already handled, once it has gone stale
\* [D4]; time is not modelled, so this may happen at any later step."
\* Literally: "StaleSweep(p) is defined as: the loop has nothing to
\*   publish, p has an entry, is not live, its close is not queued, and
\*   no update of p is in flight; RemoveLocked(p, Loop)."
StaleSweep(p) ==
    /\ out[Loop] = NoEvt
    /\ tracked[p] # None /\ p \notin live
    /\ \A i \in 1..Len(closedQ) : closedQ[i] # p
    /\ upd[p] = "idle"
    /\ RemoveLocked(p, Loop)
    /\ UNCHANGED <<local, cand, live, upd, updTip, updEval, updRb, closedQ,
                   nodeQ, noneQ, nodeActive, steps, closes, maxRb>>

\* In English: "The node handles the next switch: only if the selector
\* still names that peer (with NodeRecheck), and only if the connection
\* is still there [D6]."
\* Literally: "NodeSwitch is defined as: nodeQ is not empty; with e its
\*   head, nodeActive becomes e if (not NodeRecheck or best is e) and e
\*   is live, else is unchanged; the head is dropped."
NodeSwitch ==
    /\ nodeQ # <<>>
    /\ LET e == Head(nodeQ)
       IN nodeActive' = IF (~NodeRecheck \/ best = e) /\ e \in live
                        THEN e ELSE nodeActive
    /\ nodeQ' = Tail(nodeQ)
    /\ UNCHANGED <<local, cand, live, tracked, best, upd, updTip, updEval,
                   updRb, out, closedQ, noneQ, evaluated, steps, closes,
                   maxRb>>

\* In English: "The node handles a selected-none event: it clears the
\* active connection only while the selector still has no best [D6]."
\* Literally: "NodeNone is defined as: noneQ is not empty; nodeActive
\*   becomes NoPeer if best is NoPeer, else is unchanged; the head is
\*   dropped."
NodeNone ==
    /\ noneQ # <<>>
    /\ nodeActive' = IF best = NoPeer THEN NoPeer ELSE nodeActive
    /\ noneQ' = Tail(noneQ)
    /\ UNCHANGED <<local, cand, live, tracked, best, upd, updTip, updEval,
                   updRb, out, closedQ, nodeQ, evaluated, steps, closes,
                   maxRb>>

\* In English: "The ledger adopts a live peer's delivered chain when it
\* is strictly preferred to the local one and the rollback is within k
\* [D7]."
\* Literally: "Adopt(p) is defined as: p is live, has delivered a chain
\*   strictly preferred to local, the rollback depth is at most K (with
\*   LedgerKBound), and steps is below MaxSteps; local becomes it, maxRb
\*   records the deepest rollback, evaluated is FALSE."
Adopt(p) ==
    /\ p \in live /\ cand[p] # None /\ steps < MaxSteps
    /\ ChainCmp(cand[p], local) = "A"
    /\ LedgerKBound => Depth(local, cand[p]) <= K
    /\ local' = cand[p]
    /\ maxRb' = IF Depth(local, cand[p]) > maxRb
                THEN Depth(local, cand[p]) ELSE maxRb
    /\ steps' = steps + 1
    /\ evaluated' = FALSE
    /\ UNCHANGED <<cand, live, tracked, best, upd, updTip, updEval, updRb,
                   out, closedQ, nodeQ, noneQ, nodeActive, closes>>

\* Literally: "Next is defined as: some action above happens."
Next ==
    \/ \E p \in Peers, c \in Chains : Deliver(p, c)
    \/ \E p \in Peers : Apply(p) \/ Recheck(p) \/ Eval(p) \/ Close(p)
                        \/ StaleSweep(p) \/ Adopt(p)
    \/ LoopEval
    \/ \E d \in Deciders : Publish(d)
    \/ RemovePeer
    \/ NodeSwitch
    \/ NodeNone

Spec == Init /\ [][Next]_vars

(***************************************************************************)
(* Properties.                                                             *)
(***************************************************************************)

\* In English: "No work is in flight: every callback returned, every
\* decision published and handled, every close handled, and a full
\* evaluation ran after the last change. The evaluation ticker always
\* brings the selector back here."
\* Literally: "Quiet is defined as: every update is idle, every decider
\*   has nothing to publish, closedQ, nodeQ and noneQ are empty, and
\*   evaluated is TRUE."
Quiet ==
    /\ \A p \in Peers : upd[p] = "idle"
    /\ \A d \in Deciders : out[d] = NoEvt
    /\ closedQ = <<>> /\ nodeQ = <<>> /\ noneQ = <<>>
    /\ evaluated

\* In English: "The selected peer always has an entry."
\* Literally: "BestTracked is defined as: if best is a peer, tracked[best]
\*   is a chain."
BestTracked == best # NoPeer => tracked[best] # None

\* In English: "Once a connection's close has been handled and no
\* callback of it is in flight, the selector does not track it."
\* Literally: "NoResurrection is defined as: for every peer p with an
\*   entry, p is live, or its close is still queued, or an update of p is
\*   still running."
NoResurrection ==
    \A p \in Peers :
        tracked[p] # None =>
            \/ p \in live
            \/ \E i \in 1..Len(closedQ) : closedQ[i] = p
            \/ upd[p] # "idle"

\* In English: "When nothing is in flight, the selector does not report
\* no selection while a live peer it tracks is within k blocks of the
\* local tip."
\* Literally: "NoStallWhileLive is defined as: if Quiet and best is
\*   NoPeer, every live peer has no entry or one more than K blocks
\*   behind local."
NoStallWhileLive ==
    (Quiet /\ best = NoPeer) =>
        \A p \in live : tracked[p] = None \/ Len(tracked[p]) + K < Len(local)

\* In English: "A decision never reports no selection while a live peer
\* the selector tracks is within k blocks of the local tip, whatever is
\* still in flight: a selected-none clears the node's active connection,
\* and in Praos mode removing a peer that is not the best does not decide
\* again."
\* Literally: "NoStallAfterDecision is defined as: if evaluated and best
\*   is NoPeer, every live peer has no entry or one more than K blocks
\*   behind local."
NoStallAfterDecision ==
    (evaluated /\ best = NoPeer) =>
        \A p \in live : tracked[p] = None \/ Len(tracked[p]) + K < Len(local)

\* In English: "When nothing is in flight, the selected peer's chain is
\* maximal under the Praos order among the selectable peers [R1]."
\* Literally: "SelectedMaximal is defined as: if Quiet, then best is
\*   NoPeer exactly when Sel is empty, and no selectable peer's chain is
\*   preferred to best's."
SelectedMaximal ==
    Quiet =>
        /\ (best = NoPeer) = (Sel(tracked, live) = {})
        /\ best # NoPeer =>
             /\ best \in Sel(tracked, live)
             /\ \A q \in Sel(tracked, live) :
                    ChainCmp(tracked[q], tracked[best]) # "A"

\* In English: "When nothing is in flight, the node follows the peer the
\* selector chose."
\* Literally: "NodeConverged is defined as: if Quiet, nodeActive is best."
NodeConverged == Quiet => nodeActive = best

\* In English: "The ledger never rolls back more than k blocks [R2]."
\* Literally: "AdoptWithinK is defined as: maxRb is at most K."
AdoptWithinK == maxRb <= K

\* In English: "A probe of [R2]: the selected peer's chain forks from the
\* local chain at most k blocks deep. Dingo filters by block number only,
\* so this is expected to fail (DRIFT D25)."
\* Literally: "SelectedWithinK is defined as: if best is a peer,
\*   Depth(local, tracked[best]) is at most K."
SelectedWithinK == best # NoPeer => Depth(local, tracked[best]) <= K

\* In English: "A step that moves the selection away from a selectable
\* incumbent moves it to a strictly preferred chain [R1]: equal chains
\* never switch."
\* Literally: "NoSwitchOnEqual is defined as: always, for every step,
\*   if best is selectable before the step and best changes to a peer,
\*   that peer's chain is preferred to the old best's."
\* ([][A]_v is "every step either satisfies A or leaves v unchanged".)
NoSwitchOnEqual ==
    [][ (best \in Sel(tracked, live) /\ best' # best /\ best' # NoPeer)
          => ChainCmp(tracked[best'], tracked[best]) = "A" ]_<<best, tracked, live>>

=============================================================================
