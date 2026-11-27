------------------------- MODULE PeerGovEstablished -------------------------
(***************************************************************************)
(* Dingo's peer governor: known peers against the established target.      *)
(*                                                                         *)
(* Dingo (origin/main a64a9c245), peergov/:                                *)
(*   discover   AddPeer (peers.go) and addLedgerPeerContext                *)
(*              (ledger_discovery.go) add a cold entry and start a dial    *)
(*              for it at once, whatever the number of established peers. *)
(*   start      Start calls startOutboundConnections (connections.go),    *)
(*              which dials every peer the governor holds.                 *)
(*   limit      reconcile calls enforceStateLimit (reconcile.go) for warm  *)
(*              peers: over TargetNumberOfEstablishedPeers it closes the   *)
(*              connection of a non-topology peer and removes the entry    *)
(*              from p.peers, with no deny entry.                          *)
(*                                                                         *)
(* Reference: ouroboros-network 5f356486ab3e, PeerSelection/Governor/      *)
(* EstablishedPeers.hs 241-330 (belowTargetOther: cold peers are promoted *)
(* only while established peers are below the target) and 644-720         *)
(* (aboveTargetOther: an excess is demoted, the connection closed, the     *)
(* peer stays known); Governor/KnownPeers.hs 482-553 (an established peer  *)
(* is never forgotten).                                                    *)
(*                                                                         *)
(* Fix (Dingo fix/peergov-demote-excess-warm): 193d0c670 gates the dials  *)
(* of discovery and Start on the target and demotes the excess; a9261a915 *)
(* adds fillEstablishedDeficitLocked (recovery.go), run at the end of     *)
(* redialDisconnectedPeersLocked on every reconcile: it dials ranked cold  *)
(* gossip and ledger peers until established peers plus dials in flight   *)
(* reach the target.                                                       *)
(*                                                                         *)
(* One address per name in Addrs; Topo are topology peers, which Dingo     *)
(* always dials and never removes for the limit. Peers in Held are known   *)
(* when the governor starts. A discovery round may offer any address, as   *)
(* peer sharing and the ledger round do on every cycle. Up to MaxLosses    *)
(* established connections go away (the remote closes and the close       *)
(* handler's own reconnect does not bring it back); the entry stays cold.  *)
(* A topology peer is reconnected (redialCandidatesLocked). A dial checks  *)
(* the gate and connects in one step: Dingo counts dials in flight, which  *)
(* closes the gap between the check and the connection.                    *)
(*                                                                         *)
(* Not modelled: the emergency redial (zero upstreams or a hot deficit,    *)
(* three per reconcile, ungated), hot and warm as separate states, and    *)
(* the fill's skips (denied, chainsync-demoted, below-threshold peers).    *)
(*                                                                         *)
(* Constants:                                                              *)
(*   DialGate         the fix: a non-topology peer is dialled on discovery *)
(*                    or at Start only while established peers are below  *)
(*                    Target (Dingo: dialled at any count)                 *)
(*   DemoteKeepsKnown the fix: the limit makes an excess peer cold and     *)
(*                    keeps its entry (Dingo: removes it)                  *)
(*   Fill             the review fix: reconcile dials known cold           *)
(*                    non-topology peers while established peers are below *)
(*                    Target (193d0c670: nothing does)                     *)
(*   FillOvershoot    mutation: the fill dials one peer past the target,   *)
(*                    as it would if it did not count dials in flight      *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Addrs,            \* the peer addresses
    Topo,             \* the topology peers among them
    Held,             \* the peers known when the governor starts
    Target,           \* TargetNumberOfEstablishedPeers
    MaxDials,         \* bound on dials per address (state constraint)
    MaxLosses,        \* bound on established connections going away
    DialGate,         \* the fix: dial a non-topology peer only below Target
    DemoteKeepsKnown, \* the fix: the limit demotes to cold instead of removing
    Fill,             \* the review fix: reconcile fills a deficit from cold
    FillOvershoot     \* mutation: the fill also dials at the target

VARIABLES
    st,       \* per address: "unknown" (no entry), "cold", "warm"
    pending,  \* addresses whose discovery or Start dial has not run
    dials,    \* per address: how many times it has been dialled
    ever,     \* addresses that have had an entry
    overDial, \* history: a non-topology peer was dialled at or above Target
    losses,   \* how many established connections have gone away
    redials,  \* how many dials were of a non-topology address dialled before
    held      \* history: peers the gate held back and nothing has dialled since

vars == <<st, pending, dials, ever, overDial, losses, redials, held>>

\* In English: "The number of established (warm) peers."
\* Literally: "Est is defined as the number of addresses whose state is
\*   "warm"."
Est == Cardinality({a \in Addrs : st[a] = "warm"})

\* In English: "A known non-topology peer with no connection: what the
\* fill may dial."
\* Literally: "Eligible is defined as: there exists an address a not in
\*   Topo whose state is "cold"."
Eligible == \E a \in Addrs \ Topo : st[a] = "cold"

\* In English: "Held peers are known; Start queues a dial for each."
\* Literally: "Init is defined as: st maps each address in Held to "cold"
\*   and every other to "unknown", pending is Held, dials maps every
\*   address to 0, ever is Held, overDial is FALSE, losses and redials
\*   are 0, and held is empty."
Init ==
    /\ st = [a \in Addrs |-> IF a \in Held THEN "cold" ELSE "unknown"]
    /\ pending = Held
    /\ dials = [a \in Addrs |-> 0]
    /\ ever = Held
    /\ overDial = FALSE
    /\ losses = 0
    /\ redials = 0
    /\ held = {}

\* In English: "Dial a and connect: a becomes warm, any queued dial for it
\* is spent, it is no longer held back, and a dial of a non-topology peer
\* at or above the target, or of one dialled before, is recorded."
\* Literally: "Dial(a) is defined as: st' is st with a set to "warm",
\*   pending' and held' are pending and held without a, dials' is dials
\*   with a's count plus 1,
\*   overDial' is overDial or (a is not in Topo and Est is at least
\*   Target), and redials' is redials plus 1 if a is not in Topo and
\*   dials[a] is above 0, else redials."
Dial(a) ==
    /\ st' = [st EXCEPT ![a] = "warm"]
    /\ pending' = pending \ {a}
    /\ held' = held \ {a}
    /\ dials' = [dials EXCEPT ![a] = @ + 1]
    /\ overDial' = (overDial \/ (a \notin Topo /\ Est >= Target))
    /\ redials' = IF a \notin Topo /\ dials[a] > 0 THEN redials + 1
                  ELSE redials

\* In English: "A round offers an address with no entry: it becomes known
\* and a dial is queued for it (AddPeer, addLedgerPeerContext)."
\* Literally: "Discover(a) is defined as: a's state is "unknown", a is
\*   not in Topo, st' sets a to "cold", ever' and pending' add a, and the
\*   other variables are unchanged."
Discover(a) ==
    /\ st[a] = "unknown"
    /\ a \notin Topo
    /\ st' = [st EXCEPT ![a] = "cold"]
    /\ ever' = ever \cup {a}
    /\ pending' = pending \cup {a}
    /\ UNCHANGED <<dials, overDial, losses, redials, held>>

\* In English: "The queued dial runs: Dingo dials whatever the count; the
\* gate dials a non-topology peer only below the target."
\* Literally: "DialPending(a) is defined as: a is in pending, a's state is
\*   "cold", DialGate is FALSE or a is in Topo or Est is below Target, a
\*   is dialled, and ever and losses are unchanged."
DialPending(a) ==
    /\ a \in pending
    /\ st[a] = "cold"
    /\ ~DialGate \/ a \in Topo \/ Est < Target
    /\ Dial(a)
    /\ UNCHANGED <<ever, losses>>

\* In English: "The gate holds a queued dial back: the peer stays cold and
\* known, and nothing queues a dial for it again."
\* Literally: "HoldBack(a) is defined as: DialGate is TRUE, a is in
\*   pending and not in Topo, a's state is "cold", Est is at least Target,
\*   pending' is pending without a, held' adds a, and the other variables
\*   are unchanged."
HoldBack(a) ==
    /\ DialGate
    /\ a \in pending
    /\ a \notin Topo
    /\ st[a] = "cold"
    /\ Est >= Target
    /\ pending' = pending \ {a}
    /\ held' = held \cup {a}
    /\ UNCHANGED <<st, dials, ever, overDial, losses, redials>>

\* In English: "Reference: below the target, a known cold peer is promoted
\* (fillEstablishedDeficitLocked, one dial per step). Dingo's deficit counts
\* dials in flight; the model's dial connects in the same step."
\* Literally: "FillDeficit(a) is defined as: Fill is TRUE, a is not in
\*   Topo, a's state is "cold", Est is below Target (at most Target if
\*   FillOvershoot), a is dialled, and ever and losses are unchanged."
FillDeficit(a) ==
    /\ Fill
    /\ a \notin Topo
    /\ st[a] = "cold"
    /\ Est < Target \/ (FillOvershoot /\ Est = Target)
    /\ Dial(a)
    /\ UNCHANGED <<ever, losses>>

\* In English: "An established connection goes away and the peer stays
\* known and cold."
\* Literally: "Lose(a) is defined as: losses is below MaxLosses, a's state
\*   is "warm", st' sets a to "cold", losses' is losses plus 1, and the
\*   other variables are unchanged."
Lose(a) ==
    /\ losses < MaxLosses
    /\ st[a] = "warm"
    /\ st' = [st EXCEPT ![a] = "cold"]
    /\ losses' = losses + 1
    /\ UNCHANGED <<pending, dials, ever, overDial, redials, held>>

\* In English: "A topology peer whose connection went away is dialled
\* again, whatever the count."
\* Literally: "Reconnect(a) is defined as: a is in Topo and not in
\*   pending, a's state is "cold", a is dialled, and ever and losses are
\*   unchanged."
Reconnect(a) ==
    /\ a \in Topo
    /\ a \notin pending
    /\ st[a] = "cold"
    /\ Dial(a)
    /\ UNCHANGED <<ever, losses>>

\* In English: "Over the target, reconcile closes a non-topology peer: Dingo
\* removes its entry, the reference demotes it to cold."
\* Literally: "EnforceLimit(a) is defined as: Est is above Target, a's
\*   state is "warm", a is not in Topo, st' sets a to "cold" if
\*   DemoteKeepsKnown and to "unknown" otherwise, and the other variables
\*   are unchanged."
EnforceLimit(a) ==
    /\ Est > Target
    /\ st[a] = "warm"
    /\ a \notin Topo
    /\ st' = [st EXCEPT ![a] = IF DemoteKeepsKnown THEN "cold" ELSE "unknown"]
    /\ UNCHANGED <<pending, dials, ever, overDial, losses, redials, held>>

\* In English: "Some address takes one of the steps above."
\* Literally: "Next is defined as: there exists an address a for which one
\*   of the actions holds."
Next ==
    \E a \in Addrs :
        \/ Discover(a)
        \/ DialPending(a)
        \/ HoldBack(a)
        \/ FillDeficit(a)
        \/ Lose(a)
        \/ Reconnect(a)
        \/ EnforceLimit(a)

\* In English: "The governor's own steps keep running: a queued dial runs
\* or is held back, reconcile fills and limits, topology peers reconnect.
\* Discovery and connection losses need never happen."
\* Literally: "Spec is defined as: Init holds, every step is a Next step
\*   or leaves vars unchanged, and for every address a, DialPending(a),
\*   HoldBack(a), FillDeficit(a), Reconnect(a) and EnforceLimit(a) are
\*   weakly fair."
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A a \in Addrs :
        /\ WF_vars(DialPending(a)) /\ WF_vars(HoldBack(a))
        /\ WF_vars(FillDeficit(a)) /\ WF_vars(Reconnect(a))
        /\ WF_vars(EnforceLimit(a))

\* In English: "No address is dialled more than MaxDials times."
\* Literally: "DialBound is defined as: for all addresses a, dials[a] is
\*   at most MaxDials."
DialBound == \A a \in Addrs : dials[a] <= MaxDials

\* In English: "Every variable stays in its range."
\* Literally: "TypeOK is defined as: st maps addresses to the three
\*   states, pending and ever are sets of addresses, dials maps addresses
\*   to naturals, overDial is a boolean, losses is in 0..MaxLosses,
\*   redials is a natural and held is a set of addresses."
TypeOK ==
    /\ st \in [Addrs -> {"unknown", "cold", "warm"}]
    /\ pending \subseteq Addrs
    /\ dials \in [Addrs -> Nat]
    /\ ever \subseteq Addrs
    /\ overDial \in BOOLEAN
    /\ losses \in 0..MaxLosses
    /\ redials \in Nat
    /\ held \subseteq Addrs

\* In English: "A non-topology peer is dialled again only to replace a
\* connection that went away: the limit and discovery never cycle a peer
\* through a removal and a second dial."
\* Literally: "NoRedial is defined as: redials is at most losses."
NoRedial == redials <= losses

\* In English: "No non-topology peer is dialled while established peers are
\* at the target or above."
NoDialAtTarget == ~overDial

\* In English: "A peer that was known stays known: the limit demotes, it
\* does not forget."
\* Literally: "KnownKept is defined as: for all addresses a in ever,
\*   st[a] does not equal "unknown"."
KnownKept == \A a \in ever : st[a] /= "unknown"

\* In English: "Below the target with a known cold peer to dial, the
\* governor eventually reaches the target or dials every such peer."
\* Literally: "Refills is defined as: whenever Est is below Target and
\*   Eligible holds, then or later Est is at least Target or Eligible
\*   does not hold."
Refills == (Est < Target /\ Eligible) ~> (Est >= Target \/ ~Eligible)

\* In English: "Below the target, a peer the gate held back is eventually
\* dialled, unless the target is reached first."
\* Literally: "HeldDialled is defined as: whenever Est is below Target
\*   and some address in held is "cold", then or later Est is at least
\*   Target or no address in held is "cold"."
HeldDialled ==
    (Est < Target /\ \E a \in held : st[a] = "cold")
        ~> (Est >= Target \/ \A a \in held : st[a] /= "cold")
=============================================================================
