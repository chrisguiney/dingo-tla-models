# Peer governor in Dingo

How Dingo's peer governor (`peergov/`) dials, records and drops connections
to its peers, and how close events reach it. Connection add, replace and
remove inside the connection manager are the
[connection manager model](../connmanager-lifecycle/README.md)'s; this model
starts where the manager hands a connection or a close to the governor.

Dingo source (origin/main `f4e9f6fb8`, gOuroboros v0.220.4):
`peergov/connections.go` (`spawnOutboundConnectionLocked`,
`createOutboundConnection`, `handleConnectionClosedEvent`,
`handleInboundConnectionEvent`), `peergov/reconcile.go` (`reconcile`,
`enforceStateLimit`), `peergov/churn.go` (`gossipChurn`),
`peergov/recovery.go` (`redialDisconnectedPeersLocked`),
`peergov/peergov.go` (`Start`), `event/event.go` (subscriber policies),
`connmanager/connection_manager.go` (the watcher's remove and publish).

Reference: ouroboros-network `5f356486ab3e`,
`ouroboros-network/lib/Ouroboros/Network/PeerSelection/Governor/Types.hs`
1358-1433 (`assertPeerSelectionState`: `inProgressPromoteCold` is a subset
of the cold peers, the in-progress sets are disjoint),
`Governor/EstablishedPeers.hs` 241-330 (`belowTargetOther`: a peer in
`inProgressPromoteCold` is not picked again; cold peers are promoted only
while established peers are below target), `Governor/KnownPeers.hs` 482-553
(`aboveTarget`: never forgets an established peer or one being promoted).

## `PeerGovDial.tla`: one address, its entry and its dial workers

The entry is a `*Peer`; removing and re-adding the address makes a new one
(a new generation). A worker reserves an entry with `Reconnecting` and dials
with `p.mu` released.

| Constant | Meaning |
| --- | --- |
| `ForgetInFlight` | an entry whose worker runs may be forgotten (Dingo TRUE, reference FALSE) |
| `WorkerIdentity` | the fix: a worker stops once the entry at its address is not the one it reserved, closing what it dialled |
| `FailureIdentity` | the fix: a failed dial is charged (backoff, removal of a never-connected peer, deny entry) only to the entry the worker reserved |
| `AttachKeepsClient` | the fix: a dial never overwrites a connection the entry already holds |
| `AttachChecksLive` | the fix: the attach records only a connection the manager still holds, and dials again otherwise |
| `Inbound` | the remote may open a duplex connection, which replaces the held one |
| `CloseMakesCold` | the close handler makes the entry cold (FALSE is a mutation) |

| Config | Result |
| --- | --- |
| `PeerGovDialDeadAttachBug.cfg` | main: **fails** `HeldIsLive`: the connection closes after the dial and before the attach takes `p.mu`; its close event finds no entry and is dropped; the attach records the dead connection |
| `PeerGovDialDingoBug.cfg` | main, live check on: **fails** `NoOrphanConn`: an entry forgotten mid-dial is re-added with its own worker; the old worker follows the new entry, both attach, one connection is left open with no entry |
| `PeerGovDialStaleWorkerBug.cfg` | main: **fails** `OneWorker` |
| `PeerGovDialFixed.cfg` | the four fixes, Dingo still forgetting in flight: passes `HotHasConn`, `HeldIsLive`, `NoOrphanConn`, `NoForeignDrop` |
| `PeerGovDialStaleFailureBug.cfg` | the fixes without `FailureIdentity`: **fails** `NoForeignDrop`: a worker whose entry was forgotten and re-added fails its dial and removes the new, never-connected entry |
| `PeerGovDialFixedForgetBug.cfg` | the fixes: **fails** `OneWorker`: a worker already dialling when its entry is forgotten overlaps the new worker until its attach discards the result (drift D35, kept) |
| `PeerGovDialReference.cfg` | reference forgetting rule plus the live check: passes every invariant including `OneWorker` |
| `PeerGovDialInboundBug.cfg` | the fixes with duplex inbound: **fails** `NoOrphanConn`: a duplex inbound replaces the held outbound, which stays open untracked (drift D35, kept) |
| `PeerGovDialFixedInbound.cfg` | the fixes with duplex inbound: passes `HotHasConn`, `HeldIsLive` |
| `PeerGovDialKeepStateBug.cfg` | mutation: **fails** `HotHasConn` |

## `PeerGovCloseLane.tla`: close events and the governor lock

| Constant | Meaning |
| --- | --- |
| `Policy` | `"detach"`: the subscription Dingo main uses; `"block"`: the fix |
| `JoinedClose` | gOuroboros `Close` waits for running callbacks (7cd17437; FALSE for v0.220.4) |
| `CloseUnlocked` | a governor pass closes connections with `p.mu` released |

| Config | Result |
| --- | --- |
| `PeerGovCloseLaneDingoBug.cfg` | main: **fails** `HeldIsLive`: closes pile up while a pass holds `p.mu`, the publisher gives up and the governor is unsubscribed for good |
| `PeerGovCloseLaneFixed.cfg` | blocking subscription, v0.220.4: passes, no deadlock |
| `PeerGovCloseLaneJoinedBug.cfg` | blocking subscription, 7cd17437: **deadlock**: churn calls `Close` under `p.mu`, `Close` waits for the connection's callback, the callback waits for `p.mu` |
| `PeerGovCloseLaneFixedJoined.cfg` | both fixes, 7cd17437: passes |
| `PeerGovCloseLaneJoinedDetachBug.cfg` | main's detaching subscription, 7cd17437: **deadlock**: the lock-order deadlock does not depend on the subscription policy |
| `PeerGovCloseLaneUnlockedDetach.cfg` | the close-outside-lock fix alone, detaching subscription, 7cd17437: no deadlock (`HeldIsLive` not checked: the detach still loses closes) |

## `PeerGovEstablished.tla`: known peers against the established target

Dingo origin/main `a64a9c245`: `peergov/peers.go` `AddPeer`,
`peergov/ledger_discovery.go` `addLedgerPeerContext`,
`peergov/connections.go` `startOutboundConnections`,
`peergov/reconcile.go` `enforceStateLimit`. Reference: ouroboros-network
`5f356486ab3e` `Governor/EstablishedPeers.hs` 241-330 and 644-720,
`Governor/KnownPeers.hs` 482-553. One topology peer, two others. Up to
`MaxLosses` established connections go away and stay cold (the close
handler's own reconnect is taken to fail); a topology peer is reconnected.
A dial checks the gate and connects in one step, which stands for Dingo
counting dials in flight.

| Constant | Meaning |
| --- | --- |
| `DialGate` | the fix: a non-topology peer is dialled only while established peers are below `Target` (Dingo: dialled when discovered or at `Start`, at any count) |
| `DemoteKeepsKnown` | the fix: the limit makes an excess peer cold and keeps its entry (Dingo: removes it, no deny entry) |
| `Fill` | the review fix (`a9261a915`): reconcile dials known cold gossip and ledger peers while established peers are below `Target` (`193d0c670`: nothing does) |
| `FillOvershoot` | mutation: the fill dials one peer past the target, as it would without counting dials in flight |
| `MaxLosses` | how many established connections may go away |

`NoRedial` allows one non-topology redial per lost connection: a peer is
dialled again only to replace a connection that went away. `Refills`: below
the target with a cold non-topology peer known, the governor reaches the
target or dials every such peer. `HeldDialled`: the same for a peer the gate
held back.

| Config | Result |
| --- | --- |
| `PeerGovEstablishedDingoBug.cfg` | main: **fails** `NoRedial`: the peer dialled at `Start` is removed by the limit, discovery offers it again and it is dialled a second time |
| `PeerGovEstablishedGateOnlyBug.cfg` | gate only: **fails** `KnownKept`: a topology dial pushes established peers over the target and the limit forgets a peer |
| `PeerGovEstablishedDemoteOnlyBug.cfg` | demotion only: **fails** `NoDialAtTarget`: discovery and `Start` still dial past the target |
| `PeerGovEstablishedNoFillBug.cfg` | `193d0c670` (gate and demotion, no fill), target 2: **fails** `HeldDialled`: `t` and `g1` established, `g2` discovered and held back, two connections go away, `t` reconnects; established stays at 1 and `g2` is never dialled (`Refills` fails the same way for the peers that went away) |
| `PeerGovEstablishedFixed.cfg` | `a9261a915`, target 1, two losses: passes `NoRedial`, `NoDialAtTarget`, `KnownKept`, `Refills`, `HeldDialled` |
| `PeerGovEstablishedFixedTarget2.cfg` | `a9261a915`, target 2, two losses: passes the same |
| `PeerGovEstablishedFillOvershootBug.cfg` | mutation: **fails** `NoRedial` with no loss: the fill dials `g2` at the target, the limit demotes `g1`, the fill dials `g1` again; the fill and the limit cycle a peer |

Fixed on Dingo `fix/peergov-demote-excess-warm`: non-topology peers are dialled
on discovery and at `Start` only below the target (established peers plus
dials in flight), and the warm limit demotes to cold and keeps the peer
(`193d0c670`); reconcile fills an established deficit from known cold
gossip and ledger peers (`a9261a915`, `fillEstablishedDeficitLocked`, at the
end of `redialDisconnectedPeersLocked`). The fill keeps `NoRedial` only
because its deficit counts dials in flight (`FillOvershootBug`).
Tests `TestAddPeer_DialsOnlyBelowEstablishedTarget`,
`TestAddLedgerPeer_DialsOnlyBelowEstablishedTarget`,
`TestStartOutboundConnections_DialsOnlyBelowEstablishedTarget` (`DialGate`),
`TestEnforcePeerLimits_DemotesExcessWarmAndKeepsPeerKnown`
(`DemoteKeepsKnown`, `NoRedial`) and
`TestReconcile_DialsKnownColdPeerBelowEstablishedTarget` (`Fill`,
`HeldDialled`). Not modelled: the emergency redial of cold gossip and ledger
peers (`redialCandidatesLocked`), the close handler's reconnect of gossip
peers, the fill's skips (denied, chainsync-demoted, below-threshold peers)
and ranking, the hot limit (still removes excess hot peers), and the warm
limit counting only warm peers where the reference counts warm and hot.

## Result

Defects in Dingo main, fixed on Dingo `fix/peergov-dial-and-close-events`
(`257f5fbec`, `afabcf8bf`, `59a36d834`):

- DC11: the outbound attach records a connection that already closed
  (`DeadAttachBug`); and a dial worker follows a replacement entry and
  overwrites its connection (`DingoBug`, `StaleWorkerBug`); and that worker's
  failed dial backs off, or removes and denies, the replacement entry
  (`StaleFailureBug`). Fixed in `createOutboundConnection`; tests
  `TestCreateOutboundConnection_DoesNotRecordConnectionClosedBeforeAttach`
  (`HeldIsLive`),
  `TestCreateOutboundConnection_StaleWorkerDoesNotReplaceNewEntry`
  (`NoOrphanConn`),
  `TestCreateOutboundConnection_StaleWorkerFailureLeavesNewEntry`
  (`NoForeignDrop`) and
  `TestCreateOutboundConnection_KeepsClientConnectionRecordedDuringDial`
  (`AttachKeepsClient`).
- DC12: the close subscription detaches under backpressure (`CloseLane
  DingoBug`). Fixed in `Start`; test
  `TestConnectionClosedEventsSurviveGovernorLockBacklog` (`HeldIsLive`).
- D36 / DC15: connections closed under `p.mu` deadlock once gOuroboros
  `Close` joins callbacks (`CloseLaneJoinedBug`, `CloseLaneJoinedDetachBug`).
  Fixed on Dingo `fix/peergov-close-outside-lock` (`8daa4e4ae`):
  `gossipChurn`, `reconcile`, `enforceStateLimit` and `LoadTopologyConfig`
  queue the connections under `p.mu` and close them after unlocking
  (`CloseLaneFixedJoined`, `CloseLaneUnlockedDetach`). Test
  `TestGovernorPassesCloseConnectionsOutsideLock` (no deadlock; `Close` not
  entered with `p.mu` held). The model releases `p.mu` per close and
  re-takes it; the code closes the whole batch after the pass, which holds
  the lock for less.

- D34: discovery and `Start` dial every peer at once and the established
  limit forgets its excess (`EstablishedDingoBug`, `EstablishedGateOnlyBug`,
  `EstablishedDemoteOnlyBug`); with the gate alone a held-back peer is never
  dialled once established peers fall below the target
  (`EstablishedNoFillBug`). Fixed on Dingo `fix/peergov-demote-excess-warm`
  (`193d0c670`, `a9261a915`).
