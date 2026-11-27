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
(* One address per name in Addrs; Topo are topology peers, which Dingo     *)
(* always dials and never removes for the limit. Peers in Held are known   *)
(* when the governor starts. A discovery round may offer any address, as   *)
(* peer sharing and the ledger round do on every cycle. The model has no   *)
(* network closes, so a second dial of an address can only follow a        *)
(* removal by the limit.                                                   *)
(*                                                                         *)
(* Constants:                                                              *)
(*   DialGate         the fix: a non-topology peer is dialled only while   *)
(*                    established peers are below Target (Dingo: dialled   *)
(*                    when discovered or at Start, any count)              *)
(*   DemoteKeepsKnown the fix: the limit makes an excess peer cold and     *)
(*                    keeps its entry (Dingo: removes it)                  *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Addrs,            \* the peer addresses
    Topo,             \* the topology peers among them
    Held,             \* the peers known when the governor starts
    Target,           \* TargetNumberOfEstablishedPeers
    MaxDials,         \* bound on dials per address (state constraint)
    DialGate,         \* the fix: dial a non-topology peer only below Target
    DemoteKeepsKnown  \* the fix: the limit demotes to cold instead of removing

VARIABLES
    st,       \* per address: "unknown" (no entry), "cold", "warm"
    pending,  \* addresses whose dial-at-once trigger has not run (Dingo)
    dials,    \* per address: how many times it has been dialled
    ever,     \* addresses that have had an entry
    overDial  \* history: a non-topology peer was dialled at or above Target

vars == <<st, pending, dials, ever, overDial>>

\* Literally: "Est is defined as the number of addresses whose state is
\*   "warm"."
Est == Cardinality({a \in Addrs : st[a] = "warm"})

\* In English: "Held peers are known and, in Dingo, dialled at Start."
Init ==
    /\ st = [a \in Addrs |-> IF a \in Held THEN "cold" ELSE "unknown"]
    /\ pending = IF DialGate THEN {} ELSE Held
    /\ dials = [a \in Addrs |-> 0]
    /\ ever = Held
    /\ overDial = FALSE

Dial(a) ==
    /\ st' = [st EXCEPT ![a] = "warm"]
    /\ dials' = [dials EXCEPT ![a] = @ + 1]
    /\ overDial' = (overDial \/ (a \notin Topo /\ Est >= Target))

\* In English: "A round offers an address with no entry: it becomes known
\* and, in Dingo, is dialled at once."
Discover(a) ==
    /\ st[a] = "unknown"
    /\ a \notin Topo
    /\ st' = [st EXCEPT ![a] = "cold"]
    /\ ever' = ever \cup {a}
    /\ pending' = IF DialGate THEN pending ELSE pending \cup {a}
    /\ UNCHANGED <<dials, overDial>>

\* In English: "Dingo: the dial a discovery or Start started runs."
DialPending(a) ==
    /\ ~DialGate
    /\ a \in pending
    /\ st[a] = "cold"
    /\ pending' = pending \ {a}
    /\ Dial(a)
    /\ UNCHANGED ever

\* In English: "Reference: a cold peer is promoted while established peers
\* are below the target; topology peers are always promoted."
Promote(a) ==
    /\ DialGate
    /\ st[a] = "cold"
    /\ a \in Topo \/ Est < Target
    /\ Dial(a)
    /\ UNCHANGED <<pending, ever>>

\* In English: "Over the target, reconcile closes a non-topology peer: Dingo
\* removes its entry, the reference demotes it to cold."
EnforceLimit(a) ==
    /\ Est > Target
    /\ st[a] = "warm"
    /\ a \notin Topo
    /\ st' = [st EXCEPT ![a] = IF DemoteKeepsKnown THEN "cold" ELSE "unknown"]
    /\ UNCHANGED <<pending, dials, ever, overDial>>

Next ==
    \E a \in Addrs :
        \/ Discover(a)
        \/ DialPending(a)
        \/ Promote(a)
        \/ EnforceLimit(a)

Spec == Init /\ [][Next]_vars

DialBound == \A a \in Addrs : dials[a] <= MaxDials

TypeOK ==
    /\ st \in [Addrs -> {"unknown", "cold", "warm"}]
    /\ pending \subseteq Addrs
    /\ dials \in [Addrs -> Nat]
    /\ ever \subseteq Addrs
    /\ overDial \in BOOLEAN

\* In English: "A peer the limit removed is not dialled again: with no
\* network close in the model, every address is dialled at most once."
\* Literally: "NoRedial is defined as: for all addresses a, dials[a] is at
\*   most 1."
NoRedial == \A a \in Addrs : dials[a] <= 1

\* In English: "No non-topology peer is dialled while established peers are
\* at the target or above."
NoDialAtTarget == ~overDial

\* In English: "A peer that was known stays known: the limit demotes, it
\* does not forget."
\* Literally: "KnownKept is defined as: for all addresses a in ever,
\*   st[a] does not equal "unknown"."
KnownKept == \A a \in ever : st[a] /= "unknown"
=============================================================================
