# Chain selection in Dingo

Which connected peer Dingo's chain selector follows, as peers deliver headers
(roll forward or roll back), connections close, several goroutines decide
under the selector lock and publish after releasing it, and the node
repoints its active chain-sync connection. The chain order itself
(`comparePraos`, the opcert and VRF tiebreak, the Genesis density rule) is
modelled in the gOuroboros models repository (`specs/consensus`
`ChainSelection.tla`, `specs/consensus-genesis` `GenesisDensity.tla`); this
model uses only its outcome, length then VRF.

Dingo source (origin/main `f4e9f6fb8`): `chainselection/selector.go`
(`evaluateBestPeerLocked`, `selectBestChainWithBestKnownBlockLocked`,
`isPeerSelectableWithBestKnownBlockLocked`, `bestKnownBlockNumber`,
`updatePeerTipObservedLinkedDisposition`, `HandlePeerRollbackEvent`,
`removePeer`, `cleanupStalePeers`, `publishSelection`),
`chainselection/genesis_corroboration.go` (`frontierTrustedLocked`),
`node_chainsync_recycler.go` (`handleChainSwitchEvent`,
`handleChainSelectedNoneEvent`), `node.go` (the `ConnectionClosedEvent`
subscription), `connmanager/connection_manager.go` (a connection is forgotten
before its close is published), `ledger/chainsync.go` (`tryResolveForkPinned`)
and `chain/chain.go` (the k bound on rollback).
Reference: ouroboros-consensus `ec239d57f618` `Protocol/Praos/Common.hs`
`comparePraos` 186-224, `Block/SupportsProtocol.hs` `preferCandidate`,
`Storage/ChainDB/Impl/ChainSel.hs` `chainSelection`,
`MiniProtocol/ChainSync/Client.hs` `ForkTooDeep`.

## What Dingo does

The selector keeps one entry per peer (`peerTips`) and a best peer. A peer is
selectable when its connection is live, its delivered frontier is not more
than k blocks behind the local tip, and not more than k blocks behind
`bestKnownBlockNumber`, the highest frontier of any tracked peer. In Praos
mode that maximum does not ask whether a peer's connection is live.
Selection scans the selectable peers in map order and keeps the incumbent
when the challenger's chain is only equal or the incumbent still wins.

A chain-sync callback checks `ConnectionLive` before it takes the selector
lock, then updates the peer's entry, creating it if it is missing. A close is
published after the connection manager forgets the connection, and its
handler calls `RemovePeer`. If the close and its `RemovePeer` fall between
the callback's check and its lock, the callback creates the entry again for
a closed connection. Nothing removes it until `cleanupStalePeers` finds it
idle for twice `StaleTipThreshold` (about four minutes by default), and for
the first half of that its frontier is the best known block, so every live
peer more than k blocks behind it is unselectable.

Decisions are published after the lock is released, so two deciders can
publish in the reverse of decision order. The node's switch handler applies
a switch only while `GetBestPeer` still names its target, which makes the
active connection converge.

## The model

`ChainSelector.tla`: peers deliver chains over labels `{1, 2}` (a tip's
label is its VRF output); a peer's update is three steps, the liveness check,
the locked update and its own evaluation, then a publish. The evaluation loop
decides at any time; a close queues a `RemovePeer`; the stale sweep may run
at any later step for a closed connection already removed. The node handles
switch and selected-none events from separate lanes. The ledger adopts a live
peer's chain when it is strictly preferred and the rollback is within k.
Not modelled: Genesis mode, the anti-flap pin and switch cooldown,
eligibility and priority, plausibility, eviction, the transport-only
allowance (every peer advertises its own tip), the ledger's pipeline handoff.

| Constant | Meaning |
| --- | --- |
| `RecheckLive` | `FALSE`: Dingo main; `TRUE`: the fix, a callback that created an entry asks `ConnectionLive` again after the lock and removes it |
| `NodeRecheck` | `TRUE` as in Dingo; `FALSE` is a mutation without the `GetBestPeer` recheck |
| `KeepOnEqual` | `TRUE` as in Dingo; `FALSE` is a mutation that switches on an equal chain |
| `LedgerKBound` | `TRUE` as in Dingo; `FALSE` is a mutation of the ledger without the k bound |
| `MaxSteps`, `MaxCloses` | deliveries and adoptions in total; connections that may close |

`Quiet` is a state with no callback, decision, close or event in flight and a
full evaluation since the last change; the evaluation ticker always returns
the selector to one.

| Property | Meaning |
| --- | --- |
| `BestTracked` | the selected peer has an entry |
| `NoResurrection` | once a close was handled and no callback of it runs, the connection is not tracked |
| `NoStallWhileLive` | quiet with no selection only if no live tracked peer is within k of the local tip |
| `SelectedMaximal` | quiet, the selected chain is maximal under the Praos order among the selectable peers |
| `NodeConverged` | quiet, the node's active connection is the selected peer |
| `AdoptWithinK` | the ledger never rolls back more than k blocks |
| `NoSwitchOnEqual` | a step leaves a selectable incumbent only for a strictly preferred chain |
| `SelectedWithinK` | probe: the selected peer's chain forks at most k deep (DRIFT D25) |

| Config | Result |
| --- | --- |
| `ChainSelectorDingoBug.cfg` | **fails** `NoResurrection`, 3,568 distinct states: a callback passes the liveness check, the connection closes and is removed, the callback creates the entry again |
| `ChainSelectorStallBug.cfg` | **fails** `NoStallWhileLive`, 224,436 distinct states: peer 1 one block behind the local tip, the closed peer 2's re-created three-block frontier makes it unselectable, the selector reports none |
| `ChainSelectorDingo.cfg` | passes every other property, 6,967,504 distinct states |
| `ChainSelectorFixed.cfg` | passes every property, 10,582,125 distinct states |
| `ChainSelectorNodeNoRecheckBug.cfg` | **fails** `NodeConverged` (mutation): without the recheck, reversed publications leave the node on a superseded peer |
| `ChainSelectorSwitchOnEqualBug.cfg` | **fails** `NoSwitchOnEqual` (mutation) |
| `ChainSelectorLedgerNoKBug.cfg` | **fails** `AdoptWithinK` (mutation) |
| `ChainSelectorProbeDeepForkBug.cfg` | **fails** `SelectedWithinK` (probe, DRIFT D25): the selector filters by block number, not fork depth |

Run them with `make chainselection`.

## Dingo tests

On `fix/chainselection-closed-peer-entry` (`ce24c9626`) in Dingo,
`chainselection/selector_removal_race_test.go`:
`TestUpdatePeerTipRacingRemovePeerLeavesNoEntry` and
`TestHandlePeerRollbackRacingRemovePeerLeavesNoEntry` (`NoResurrection`, the
close and `RemovePeer` run inside the callback's liveness probe),
`TestRemovedPeerFrontierDoesNotStallSelection` (`NoStallWhileLive`),
`TestChainSelectorAllowedTransitions` (the allowed decisions,
`NoSwitchOnEqual`), `TestChainSelectorConcurrentRemovalQuiesces`
(`NoResurrection` and `BestTracked` under `-race`). The first three and the
last fail without the fix.

Not found by this model: the anti-flap pin and the switch cooldown keep an
incumbent a longer chain has passed (DRIFT D26); the concurrency test cannot
assert maximality for that reason.
