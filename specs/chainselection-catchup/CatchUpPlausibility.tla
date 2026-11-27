------------------------ MODULE CatchUpPlausibility ------------------------
(***************************************************************************)
(* Dingo's peer-tip plausibility bound while the node catches up: one     *)
(* honest connection delivers the honest chain, the node's stored chain   *)
(* runs ahead of its applied ledger tip, and the connection may be        *)
(* re-intersected at the node's own chain. Does the bound ever refuse a   *)
(* header of the honest chain?                                            *)
(*                                                                         *)
(* Reference (what the bound must respect):                               *)
(*   [R1] ouroboros-consensus ec239d57f618 MiniProtocol/ChainSync/        *)
(*        Client.hs 1925-1935: a header past what the node can check yet  *)
(*        (time translation, the forecast horizon) makes the client wait  *)
(*        for its own ledger, "as our peer is not responsible for this    *)
(*        waiting time". The reference has no height-plausibility bound; *)
(*        an honest peer is never disconnected for being ahead of a       *)
(*        node that lags. UNSOURCED: the bound itself is Dingo's own      *)
(*        defence, so the model asks only that it never refuses a header *)
(*        of the honest chain.                                            *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                         *)
(*   [D1] chainselection/selector.go                                      *)
(*        checkPeerTipPlausibleWithClaimsTrackedLocked: a header is       *)
(*        refused past reference + K, where the reference of a tracked   *)
(*        peer is its own recorded frontier (peerTipReferenceLocked). If *)
(*        the reference is at or below the applied tip, or more than K   *)
(*        above it, the bound relaxes to applied + 2K; past that only a  *)
(*        far-tip run of more than K connected headers accepts it         *)
(*        (corroborateFarTipClaimWithLocked).                             *)
(*   [D2] selector.go PreparePeerTipAdmissionDisposition: a header the    *)
(*        bound accepts but past applied + 2K is staged pending; it is    *)
(*        not the peer's recorded frontier, so not its reference.        *)
(*   [D3] chainselection/catchup_band.go catchUpBandHoldLocked: the       *)
(*        callback waits (up to 60 s, ouroboros.go                         *)
(*        defaultCatchUpBandWaitTimeout) while the header is past         *)
(*        applied + 2K but within the reference + K the bound accepts.    *)
(*   [D4] chainselection/peer_tip.go ApplyRollback: a rollback point      *)
(*        outside the peer's retained K + 1 delivered headers keeps the   *)
(*        point with block number 0, which is then the reference.        *)
(*   [D5] ledger/state.go IntersectPoints: a re-intersect offers the      *)
(*        primary chain from its stored block tip (chain/chain.go         *)
(*        Chain.IntersectPoints, currentTip), which may lead the applied  *)
(*        tip by any distance (primaryChainTipAtOrAheadOfLedgerTip).      *)
(*        chainTip models that tip; QueueMax bounds its lead only to keep *)
(*        the state space finite.                                         *)
(*                                                                         *)
(* Not modelled: other peers (Case 2 references, corroboration by another *)
(* connection), the advertised-tip bound before the first applied block, *)
(* Genesis mode, eviction and the claim table's capacity.                 *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    K,            \* the security parameter, in blocks
    QueueMax,     \* how far the node's stored chain may lead its applied
                  \* tip [D5]; unbounded in Dingo, above 2K here
    MaxH,         \* the honest chain's length (its tip block number)
    MaxRollbacks, \* re-intersects in total
    RecoverHeight,\* FALSE: Dingo [D4]; TRUE: the fix, a rollback point on
                  \* the node's own chain keeps its block number
    BandTimeout   \* FALSE: the band wait [D3] always outlasts the ledger;
                  \* TRUE: a wait may expire while the ledger is stalled

VARIABLES
    local,     \* the applied ledger tip's block number
    chainTip,  \* the node's stored chain tip's block number
    cursor,    \* the last header the connection delivered, or its
               \* intersection after a rollback
    ref,       \* the connection's recorded reference (0 when unknown)
    hist,      \* block numbers of the retained delivered headers
    run,       \* the connection's far-tip run length
    rollbacks, \* re-intersects so far
    refused    \* TRUE once a header of the honest chain was refused

\* In English: "Every variable, for stuttering steps."
\* Literally: "vars is the tuple of all eight variables."
vars == <<local, chainTip, cursor, ref, hist, run, rollbacks, refused>>

\* In English: "The applied tip plus twice K: the catch-up ceiling [D1]."
\* Literally: "Ceiling is defined as local plus 2 times K."
Ceiling == local + 2 * K

\* In English: "Every variable holds a value of the expected kind."
\* Literally: "local, chainTip, cursor, ref and run are numbers in their
\*   ranges; hist is a subset of 0..MaxH; refused is a Boolean."
TypeOK ==
    /\ local \in 0..MaxH
    /\ chainTip \in 0..MaxH
    /\ cursor \in 0..MaxH
    /\ ref \in 0..MaxH
    /\ hist \subseteq 0..MaxH
    /\ run \in 0..(K + 1)
    /\ rollbacks \in 0..MaxRollbacks
    /\ refused \in BOOLEAN

\* In English: "Nothing applied, queued or delivered yet."
\* Literally: "every number is 0, hist is empty, refused is FALSE."
Init ==
    /\ local = 0
    /\ chainTip = 0
    /\ cursor = 0
    /\ ref = 0
    /\ hist = {}
    /\ run = 0
    /\ rollbacks = 0
    /\ refused = FALSE

\* In English: "The ledger applies the next block, if the stored chain
\* holds one."
\* Literally: "local is below chainTip; local goes up by one."
ApplyBlock ==
    /\ local < chainTip
    /\ local' = local + 1
    /\ UNCHANGED <<chainTip, cursor, ref, hist, run, rollbacks, refused>>

\* In English: "Another peer extends the node's stored chain, at most
\* QueueMax ahead of the applied tip [D5]."
\* Literally: "chainTip is below MaxH and below local plus QueueMax;
\*   chainTip goes up by one."
QueueHeader ==
    /\ chainTip < MaxH
    /\ chainTip < local + QueueMax
    /\ chainTip' = chainTip + 1
    /\ UNCHANGED <<local, cursor, ref, hist, run, rollbacks, refused>>

\* In English: "The band wait [D3] holds header h: it is past the catch-up
\* ceiling, within the reference + K the bound accepts, and the reference
\* is not inside (local, local + K] (inside it the hold ceiling is the
\* smaller of reference + K and the catch-up ceiling)."
\* Literally: "Held(h) is defined as: if ref is in local+1..local+K then
\*   h is greater than the minimum of ref+K and Ceiling; otherwise h is
\*   greater than Ceiling and at most ref + K."
Held(h) ==
    IF ref > local /\ ref <= local + K
    THEN h > IF ref + K < Ceiling THEN ref + K ELSE Ceiling
    ELSE h > Ceiling /\ h <= ref + K

\* In English: "Record h as the connection's frontier: it is the
\* reference, joins the retained history (the newest K + 1), and ends any
\* far-tip run."
\* Literally: "ref becomes h; hist becomes the members of hist below h,
\*   plus h, that are within K of h; run becomes 0."
Record(h) ==
    /\ ref' = h
    /\ hist' = {x \in hist \cup {h} : x <= h /\ x + K >= h}
    /\ run' = 0

\* In English: "The connection delivers the next honest header h. The
\* band wait may hold it until the ledger moves (unless the wait expires,
\* BandTimeout). Then [D1]/[D2]: within reference + K it is recorded, or
\* staged pending past the ceiling; past reference + K with a stale or
\* far reference the ceiling applies, and past the ceiling the far-tip run
\* accepts it after more than K headers and refuses it before."
\* Literally: "h is cursor + 1 and at most MaxH; h is not held, or
\*   BandTimeout is TRUE; cursor becomes h; then the cases below."
Deliver ==
    LET h == cursor + 1
        peerOK == h <= ref + K
        relax == ref <= local \/ ref > local + K
    IN
    /\ h <= MaxH
    /\ ~Held(h) \/ BandTimeout
    /\ cursor' = h
    /\ rollbacks' = rollbacks
    /\ CASE peerOK /\ h <= Ceiling ->
              /\ Record(h)
              /\ UNCHANGED <<local, chainTip, refused>>
         [] peerOK ->
              \* staged pending [D2]: not the reference
              UNCHANGED <<local, chainTip, ref, hist, run, refused>>
         [] relax /\ h <= Ceiling ->
              /\ Record(h)
              /\ UNCHANGED <<local, chainTip, refused>>
         [] relax /\ run + 1 > K ->
              \* the far-tip run accepts the connection's own chain
              /\ Record(h)
              /\ UNCHANGED <<local, chainTip, refused>>
         [] relax ->
              /\ run' = run + 1
              /\ refused' = TRUE
              /\ UNCHANGED <<local, chainTip, ref, hist>>
         [] OTHER ->
              /\ refused' = TRUE
              /\ UNCHANGED <<local, chainTip, ref, hist, run>>

\* In English: "The connection is re-intersected at the node's own chain
\* [D5]: at its stored tip, or at the applied tip. The peer rolls back
\* there [D4]. A point in the retained history restores its block number;
\* otherwise Dingo keeps 0 and the fix keeps the point's block number on
\* the node's chain."
\* Literally: "fewer than MaxRollbacks so far; for some p in {chainTip,
\*   local}: cursor becomes p; if p is in hist, ref becomes p and hist
\*   keeps the members up to p; otherwise hist empties and ref becomes p
\*   when RecoverHeight, else 0."
Reintersect ==
    /\ rollbacks < MaxRollbacks
    /\ \E p \in {chainTip, local} :
         /\ cursor' = p
         /\ IF p \in hist
            THEN /\ ref' = p
                 /\ hist' = {x \in hist : x <= p}
            ELSE /\ ref' = IF RecoverHeight THEN p ELSE 0
                 /\ hist' = {}
    /\ rollbacks' = rollbacks + 1
    /\ UNCHANGED <<local, chainTip, run, refused>>

\* In English: "Any one of the four steps."
\* Literally: "Next is ApplyBlock or QueueHeader or Deliver or
\*   Reintersect."
Next == ApplyBlock \/ QueueHeader \/ Deliver \/ Reintersect

\* In English: "Start in Init; every step is a Next step or changes
\* nothing."
\* Literally: "Spec is Init and always [Next]_vars."
Spec == Init /\ [][Next]_vars

\* In English: "No header of the honest chain is ever refused."
\* Literally: "refused is FALSE."
HonestNotRefused == ~refused

\* In English: "Probe: the stored chain leads the applied tip by more
\* than the catch-up ceiling allows (expected to be reachable)."
\* Literally: "chainTip is at most local + 2K."
ProbeLeadWithinCeiling == chainTip <= Ceiling
=============================================================================
