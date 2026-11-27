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
peer more than k blocks behind it is unselectable. The same holds, briefly,
for any closed peer between the connection manager forgetting it and its
`RemovePeer`: a decision in that gap reports no selection, and in Praos mode
the `RemovePeer` of a peer that is no longer the best does not decide again.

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
allowance (every peer advertises its own tip), the ledger's pipeline handoff,
and admission staging (`PreparePeerTipAdmissionDisposition` stages a
candidate after the same liveness check outside the lock; the Dingo fix
rechecks it too, covered by a Dingo test only).

| Constant | Meaning |
| --- | --- |
| `RecheckLive` | `FALSE`: Dingo main; `TRUE`: the fix, a callback that created an entry asks `ConnectionLive` again after the lock and removes it |
| `FrontierLive` | `FALSE`: Dingo main; `TRUE`: the fix, `frontierTrustedLocked` asks `ConnectionLive` in Praos mode too, so a closed peer's frontier is not the best known block |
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
| `NoStallAfterDecision` | a decision reports no selection only if no live tracked peer is within k of the local tip, whatever is still in flight |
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
| `ChainSelectorGapStallBug.cfg` | **fails** `NoStallAfterDecision` with the recheck alone, 13,836 distinct states: peer 2's three-block frontier is tracked, peer 2 closes, the loop decides before its `RemovePeer` and reports none while peer 1 is one block behind the local tip |
| `ChainSelectorFixed.cfg` | passes every property, 9,639,421 distinct states |
| `ChainSelectorNodeNoRecheckBug.cfg` | **fails** `NodeConverged` (mutation): without the recheck, reversed publications leave the node on a superseded peer |
| `ChainSelectorSwitchOnEqualBug.cfg` | **fails** `NoSwitchOnEqual` (mutation) |
| `ChainSelectorLedgerNoKBug.cfg` | **fails** `AdoptWithinK` (mutation) |
| `ChainSelectorProbeDeepForkBug.cfg` | **fails** `SelectedWithinK` (probe, DRIFT D25): the selector filters by block number, not fork depth |

Run them with `make chainselection`.

## Dingo tests

On `fix/chainselection-closed-peer-entry` (`1b920249a`) in Dingo,
`chainselection/selector_removal_race_test.go`:
`TestUpdatePeerTipRacingRemovePeerLeavesNoEntry` and
`TestHandlePeerRollbackRacingRemovePeerLeavesNoEntry` (`NoResurrection`, the
close and `RemovePeer` run inside the callback's liveness probe),
`TestRemovedPeerFrontierDoesNotStallSelection` (`NoStallWhileLive`),
`TestClosedPeerFrontierBeforeRemovalDoesNotStallSelection`
(`NoStallAfterDecision`, a closed peer not yet removed),
`TestPreparePeerTipAdmissionRacingRemovePeerLeavesNoCandidate` (the staging
member of the class, not modelled),
`TestChainSelectorAllowedTransitions` (the allowed decisions,
`NoSwitchOnEqual`), `TestChainSelectorConcurrentRemovalQuiesces`
(`NoResurrection` and `BestTracked` under `-race`; half the peers close
midway, forgotten first and then removed, as the connection manager does).
The two `LeavesNoEntry` tests and `LeavesNoCandidate` fail without the
recheck, the `BeforeRemoval` test without `FrontierLive`,
`RemovedPeerFrontier` without both, and the concurrency test without the
recheck in about one run in ten.

Not found by this model: the anti-flap pin and the switch cooldown keep an
incumbent a longer chain has passed (DRIFT D26); the concurrency test cannot
assert maximality for that reason. The pin's stall escape is modelled
separately below. The ledger's `handleChainSwitchEvent`
hands the header pipeline to the event's target without the node's
`GetBestPeer` recheck, so reversed publications can leave the ledger's
blockfetch source on a superseded live peer until the next switch; the
pipeline handoff is not modelled.

## The anti-flap pin's stall escape

`AntiFlapPin.tla`: two connected peers serve one chain; the network produces
up to two blocks; a live peer delivers each within `Lag` of its slot, one may
stop delivering while staying connected; the ledger applies from the active
connection only. Time is in units with Dingo's ratios: stall timeout 4
(`catchUpPinStallTimeout`, 20 s), `SetLocalTip` sample every 6 (the recycler
tick, 30 s by default), evaluation every 2 (`EvaluationInterval`, 10 s) and
after each delivery. A strictly preferred challenger takes over when the
global cooldown has passed and the escape is open or it leads by more than
`Margin`.

Dingo source (origin/main `f4e9f6fb8`): `chainselection/selector.go`
(`evaluateBestPeerLocked`, `pinIncumbentDuringCatchUpLocked`,
`localTipStalledLocked`, `SetLocalTip`, `evaluationLoop`),
`internal/chainsyncrecycler/recycler.go` (`observeLocalTip`),
`node_chainsync_recycler.go` (the tick). Reference: ouroboros-consensus
`ec239d57f618` `Storage/ChainDB/Impl/ChainSel.hs` `chainSelection`;
ouroboros-network `5f356486ab3e`
`ouroboros-network/lib/Ouroboros/Network/BlockFetch/Decision.hs`
`fetchDecisions` 251-311, `prioritisePeerChains` 731-805: no active
connection; at the tip every plausible peer is asked for missing blocks.

| Constant | Meaning |
| --- | --- |
| `LiveClock` | `FALSE`: Dingo, the progress clock moves only when the recycler tick calls `SetLocalTip`; `TRUE`: each evaluation reads the applied tip |
| `CaughtUpStamp` | `FALSE`: Dingo; `TRUE`: the fix, an evaluation with no frontier past the applied tip restarts the clock |
| `TrustedStamp` | with `CaughtUpStamp`: `TRUE`, `0e34ecb2f`, the restart compares the trusted frontier (`bestKnownBlockNumber`); `FALSE`, `6867e5e5b`, the delivered one (`deliveredFrontierPastLocked`) |
| `Genesis` | Genesis mode: a frontier is trusted only when another peer delivered it too (`frontierTrustedLocked`); a lone challenger is still selectable, as with `MinCorroboratingPeers` 0 |
| `Escape` | `TRUE` as in Dingo; `FALSE` is a mutation without the stall escape |
| `MayDie` | one peer may stop delivering, still connected |

| Property | Meaning |
| --- | --- |
| `NoSwitchFromLiveIncumbent` | the active connection only leaves a peer that stopped delivering |
| `AllApplied` | eventually every produced block is applied for good |

| Config | Result |
| --- | --- |
| `AntiFlapPinDingoBug.cfg` | **fails** `NoSwitchFromLiveIncumbent`, 897 distinct states: no block for 4 units, peer 2 delivers block 1 first, the escape is open and peer 2 takes over from the on-time peer 1 |
| `AntiFlapPinLiveClockBug.cfg` | **fails** `NoSwitchFromLiveIncumbent` with the live read alone: a quiet chain still looks stalled |
| `AntiFlapPinSampledStampBug.cfg` | **fails** `NoSwitchFromLiveIncumbent` with the caught-up restart alone: block 1 applied after the sample still looks pending |
| `AntiFlapPinDingo.cfg` | passes `AllApplied`, 28,330 distinct states: Dingo leaves a silent incumbent |
| `AntiFlapPinFixed.cfg` | passes both properties in Genesis mode, 32,760 distinct states: `6867e5e5b` |
| `AntiFlapPinTrustedStampBug.cfg` | **fails** `AllApplied`, 29,972 distinct states: `0e34ecb2f` in Genesis mode; peer 1 (active) goes silent, peer 2 delivers blocks 1 and 2 that nobody corroborates, the trusted frontier stays 0, the clock restarts at every evaluation and peer 1 stays pinned |
| `AntiFlapPinTrustedStampPraos.cfg` | passes both properties, 32,760 distinct states: `0e34ecb2f` in Praos mode, where the trusted frontier is the delivered one |
| `AntiFlapPinNoEscapeBug.cfg` | **fails** `AllApplied` (mutation): without the escape a silent incumbent keeps the active connection |

Two blocks and a margin of 2 keep the margin escape shut, which stands for
Dingo's same-chain case (`sameCanonicalChain`: both peers advertise one tip);
with more blocks than `Margin + 1` the model's margin escape would release the
pin in `TrustedStampBug` too.

Dingo tests, on `fix/chainselection-flap` (`0e34ecb2f`, `6867e5e5b`),
`chainselection/selector_pin_clock_test.go`:
`TestPinHoldsWhenNextBlockFollowsQuietChain` (`NoSwitchFromLiveIncumbent`,
the quiet chain), `TestPinStallClockFollowsAppliedTipBetweenSamples`
(`NoSwitchFromLiveIncumbent`, the live read),
`TestPinStallEscapeAfterQuietChainStillReleasesSilentIncumbent`
(`AllApplied`). All three fail on `f4e9f6fb8`; the third because the escape
opened 20 s after the last sample rather than 20 s after the challenger got
ahead. `TestPinStallEscapeReleasesForUncorroboratedGenesisChallenger`
(`AllApplied`, `TrustedStampBug`) fails at `0e34ecb2f` and passes at
`6867e5e5b`.
