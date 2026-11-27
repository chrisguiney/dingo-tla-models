# Chain-sync server tip in Dingo

Which tip Dingo's chain-sync server reports with each message, and what a
reference pipelining client does with it while Dingo's ledger lags its
primary chain.

Dingo source (origin/main `bc5956337`): `ouroboros/chainsync.go`
(`chainsyncServerFindIntersect` 1310, `refreshTip` 1406,
`chainsyncServerAheadOfLedger` 1420, `chainsyncServerRequestNext` 1494,
`chainsyncServerAwaitNext` 1628, `chainsyncServerServeAwaited` 1823).
Reference: ouroboros-consensus `136122cc666c`
`ouroboros-consensus/src/ouroboros-consensus/Ouroboros/Consensus/MiniProtocol/ChainSync/Server.hs`
75, 89, 106-166 (every roll and intersect reply carries
`ChainDB.getCurrentTip`), `.../Storage/ChainDB/API.hs` 538-541
(`getCurrentTip` is the head of `getCurrentChain`), 330-338 ("All blocks in
the current chain fragment ... are valid") and 193-195 (the ChainDB selects
only valid chains); ouroboros-network `5f356486ab3e`
`ouroboros-network/protocols/lib/Ouroboros/Network/Protocol/ChainSync/PipelineDecision.hs`
103-136 (`pipelineDecisionMax`).

## What Dingo reports

| Message | Tip | Source |
| --- | --- | --- |
| `MsgIntersectFound`, `MsgIntersectNotFound` | `LedgerState.Tip()` | applied ledger tip |
| `MsgRollBackward` (initial, after an intersection) | `LedgerState.Tip()` | applied ledger tip |
| `MsgRollForward`, `MsgRollBackward` (iterator) | `refreshTip`: `LedgerState.Tip()`, raised to the block sent if above it | applied ledger tip |
| `MsgAwaitReply` | none (the message has no tip) | |

The primary chain admits blocks before the ledger validates them, so the
applied tip trails the chain tip during catch-up, a startup replay of chain
blocks ahead of the ledger tip, and while a block waits for its endorser
block closure. A roll forward to a block the ledger has not applied is held
behind `MsgAwaitReply` on node-to-node and node-to-client connections alike,
so every block served is at or below the applied tip and the raise in
`refreshTip` fires only if the applied tip moves back after that check.

The reference reports the tip of its current chain, all of whose blocks are
validated. Dingo's applied ledger tip is that tip; its primary chain tip is
not, because it can name blocks the ledger has not validated.

## The model

`ChainSyncServerTip.tla` has one connection and one linear chain. Chain
selection appends blocks; the ledger applies the next block or rejects it,
which discards it and every block after it. The server answers a request
only with an applied block. The client follows `pipelineDecisionMax`.

| Constant | Meaning |
| --- | --- |
| `TipSource` | `"applied"`: Dingo main; `"chain"`: the primary chain tip, the proposed change; `"served"`: the block just sent (mutation) |
| `W` | the client's pipelining limit |
| `MaxH`, `MaxId` | bounds on chain length and on blocks ever made |

| Property | Meaning |
| --- | --- |
| `TipCoversServed` | every roll's tip is at or above its block |
| `TipOnValidChain` | no roll names as the tip a block the ledger rejected, or a descendant |
| `TipIsValidatedTip` | every roll reports the applied tip at sending, the reference's `getCurrentTip` |
| `TipIsChainTip` | every roll reports the primary chain tip (probe only) |
| `KeepsWindow` | a client below the window that knows of applied blocks it has not asked for pipelines another request |
| `CatchesUp` | every applied block reaches the client |

| Config | `TipSource` | Result |
| --- | --- | --- |
| `ChainSyncServerTipDingo.cfg` | applied | passes all but the probe, 1,225 distinct states |
| `ChainSyncServerTipChainBug.cfg` | chain | **fails** `TipOnValidChain`: the tip names a block the ledger then rejects |
| `ChainSyncServerTipChainWindow.cfg` | chain | passes `KeepsWindow`, `CatchesUp`: the chain tip buys no throughput, since only applied blocks are served |
| `ChainSyncServerTipServedBug.cfg` | served | **fails** `KeepsWindow`: an unpipelined request while applied blocks wait |
| `ChainSyncServerTipDingoChainTipBug.cfg` | applied | **fails** `TipIsChainTip` (probe): Dingo's tip trails the chain tip while the ledger lags, as the reference's does for blocks it has not validated |

## Result

Dingo main matches the reference. Reporting the primary chain tip would name
blocks the server cannot serve yet and may never serve; a client behind the
applied tip already keeps a full window, and one at it waits for the ledger
whichever tip is reported. A Dingo selector reading such a peer's tip would
also see a lagging peer as current. No Dingo change; Dingo
`test/chainsync-server-validated-tip` pins the contract with
`ouroboros/chainsync_server_tip_test.go`
`TestChainsyncServerReportsAppliedTipWhileLedgerLags` (the `Dingo` config;
it fails when the tip sources are switched to the primary chain tip, the
`ChainBug` config) and restates the `refreshTip` comment.

Not modelled: forks. If the primary chain rolls back before the ledger does
(the serve tests stage it that way; whether production can was not checked),
a `MsgRollBackward` carries an applied tip on the abandoned branch until the
ledger rolls back, where the reference reports the new chain's tip.
