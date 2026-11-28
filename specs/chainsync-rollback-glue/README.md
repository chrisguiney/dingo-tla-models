# Chain-sync rollback glue in Dingo

How one chain-sync client connection's `MsgRollForward` and
`MsgRollBackward` reach Dingo's chain selector, through which goroutines,
and whether the selector's view of the peer ends where the peer's chain
does.

Dingo source (origin/main `592485599`): `ouroboros/chainsync.go`
(`chainsyncClientRollBackward` 1967-2065, the roll-forward staging
2946-2981 and `resolvePeerTip` and `PeerTipAdmission` 3257-3300), `node_chainsync_recycler.go`
(`chainsyncObservePeerTip` 38-56, `chainsyncResolvePeerTip` 78-91,
`chainsyncObservePeerRollback` 103-117), `chainselection/selector.go`
(subscription 811-817, `PreparePeerTipAdmissionDisposition` 1210,
`commitPeerTipAdmission` 1825, `HandlePeerRollbackEvent` 4922,
`applyRollbackToTrackedPeer` 5031), `chainselection/peer_tip.go`
(`ApplyRollback` 227), `ledger/state.go` (`subscribeChainsyncEvents`
3336), `ledger/chainsync.go` (`queuePeerTipAdmission` 4855).
Reference: ouroboros-consensus `136122cc666c`
[`MiniProtocol/ChainSync/Client.hs`](https://github.com/IntersectMBO/ouroboros-consensus/blob/136122cc666c80583cd88bf6d065c7ce41a56ea1/ouroboros-consensus/src/ouroboros-consensus/Ouroboros/Consensus/MiniProtocol/ChainSync/Client.hs#L1518-L1668)
1518-1570 (`rollForward`, `setCandidate` at 1555-1557) and 1572-1668
(`rollBackward`, `setCandidate` at 1660-1663; `attemptRollback`
[2129-2132](https://github.com/IntersectMBO/ouroboros-consensus/blob/136122cc666c80583cd88bf6d065c7ce41a56ea1/ouroboros-consensus/src/ouroboros-consensus/Ouroboros/Consensus/MiniProtocol/ChainSync/Client.hs#L2129-L2132)).
The Agda spec (`docs/agda-spec/src`) has no rule for chain-sync candidates;
it covers the chain head and nonces.

## What Dingo does

Three goroutines touch the selector's view of one connection:

| Goroutine | Steps |
| --- | --- |
| chain-sync callback (one per connection) | roll-forward: stage a candidate under `cs.mutex` (`PreparePeerTipAdmissionDisposition`), then `PublishBlocking` the header to the ledger; roll-backward: in Genesis mode apply it to the selector under `cs.mutex`, in Praos mode `Publish` it to the selector's `PeerRollbackEventType` subscription; then `PublishBlocking` it to the ledger |
| selector rollback dispatcher (Block policy, buffer 1024) | `HandlePeerRollbackEvent`: under `cs.mutex`, delete every staged candidate of the connection and set its tracked frontier to the rollback point |
| ledger chain-sync dispatcher (Block policy) | admit the header, then after its own lock `PeerTipAdmission(true)` commits the candidate: a staged one is promoted with every older one; an unstaged one whose id is above `committedPeerTips` falls back to an observed update and becomes the frontier |

In the reference, the client thread applies both rolls to the candidate
fragment in message order, and nothing else writes it.

## The model

`RollbackGlue.tla` has one connection. The callback reads up to `MaxMsgs`
messages; each is a roll forward of a fresh block or a roll back to any
point on the peer's chain, the intersection rollback included. Both
buffers are bounded FIFOs with blocking send, the contract the
[`event-bus`](../event-bus/README.md) model checks (`PrefixDelivery` on the
Block policy). Each selector critical section is one step: none blocks
while holding `cs.mutex`. Plausibility, far-tip claims, verification and
the ledger's own chain are abstracted: every header is plausible and
admitted.

| Constant | Meaning |
| --- | --- |
| `RollbackPath` | `"async"`: Praos mode on main; `"sync"`: applied in the callback (Genesis mode on main, and the fix) |
| `RetireOnRollback` | `TRUE`: a rollback marks the ids it deletes as resolved (the fix) |
| `BusCap`, `LedgerCap` | buffer capacities (1024 in Dingo; the race needs only that a buffer exists) |
| `MaxMsgs` | messages the peer sends |

| Property | Meaning |
| --- | --- |
| `NoLiveCandidateDropped` | a rollback never deletes a candidate staged after it was read |
| `ConvergedView` | once everything has run, the tracked frontier is the peer's tip and nothing is staged |
| `Terminates` | every run ends (liveness, `FairSpec`) |
| deadlock check | on; `Terminated` stutters only once every goroutine is idle and every buffer empty |

| Config | Dingo | Result |
| --- | --- | --- |
| `RollbackGlueDingoBug.cfg` | Praos, main | **fails** `NoLiveCandidateDropped` (397 distinct states): the callback publishes the rollback, stages the next header; the dispatcher then deletes it |
| `RollbackGlueDingoViewBug.cfg` | Praos, main | **fails** `ConvergedView` (1,041): rollback to the intersection published, the next two headers staged and the first committed by the ledger, then the dispatcher sets the frontier back to the intersection |
| `RollbackGlueSyncOnlyBug.cfg` | Genesis mode on main (sync path, no retirement) | **fails** `ConvergedView` (247): the ledger, behind the callback, commits a header the rollback abandoned; it is no longer staged, so the fallback makes it the frontier |
| `RollbackGlueRetireOnlyBug.cfg` | mutation: retirement kept on the async path | **fails** `ConvergedView` (972): the late rollback retires the ids of headers staged after it |
| `RollbackGlueFixed.cfg` | fix: sync path and retirement | passes, 1,984 distinct states |
| `RollbackGlueFixedLarge.cfg` | the same, larger | passes, 17,417 distinct states |
| `RollbackGlueFixedLive.cfg` | the fix, `Terminates` | passes, 203 distinct states |

## Three-way table

| Behaviour | Reference (consensus) | Dingo main | Fix |
| --- | --- | --- | --- |
| Rollback to the candidate | in the client thread, before the next message (`Client.hs` 1660-1663) | Genesis: in the callback; Praos: on the selector's event-bus goroutine, any time later | in the callback in both modes |
| A rolled-back header later | gone; nothing re-applies it | the ledger's late commit of it falls back to an observed update and makes it the frontier | its id is retired at rollback; the late commit is a no-op |
| Agda | no rule | | |

## Result

DC17 is present on origin/main `592485599` and is wider than stated: on
every new connection the first message after `MsgFindIntersect` is
`MsgRollBackward`, so in Praos mode the registration-from-rollback can land
after the first headers are staged or committed and set the frontier back
to the intersection until the next header. A second facet holds in Genesis
mode too: a header queued to the ledger before a rollback is committed
after it through the unstaged fallback.

Go: Dingo branch `fix/chainsync-rollback-order` (`9f2b6be5f`).
`TestChainsyncPeerRollbackPrecedesLaterRollForwardInPraos` (root package)
drives the node hooks in the callback's order and delivers any rollback
the hook left to the event bus after the next header is committed
(`DingoViewBug`); `TestPeerRollbackRetiresCandidatesStagedBeforeIt`
(`chainselection`, tracked and untracked peer) commits a header staged
before a rollback after it (`SyncOnlyBug`). Both fail on main and pass with
the fix: `chainsyncObservePeerRollback` handles the rollback in every mode,
and `retirePendingPeerTipsLocked` raises `committedPeerTips` to the deleted
candidates' ids. `TestChainsyncObservePeerTipAsyncOutsideGenesis` asserted
the old async rollback outside Genesis and now asserts it is handled.

Not modelled: several connections (the bug is per connection), plausibility
rejection, `pendingPeerTipAdmissionLimit` truncation, connection close and
`deletePeerLocked` (which drops `committedPeerTips`), Genesis
corroboration and eagerness.
