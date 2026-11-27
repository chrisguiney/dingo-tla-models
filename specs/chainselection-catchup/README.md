# Chain selection: the plausibility bound while catching up

Whether Dingo's peer-tip plausibility bound refuses a header of the honest
chain while the node catches up: one honest connection delivers the chain,
the node's stored chain runs ahead of its applied ledger tip, and the
connection may be re-intersected at the node's own chain.

Dingo source (origin/main `f4e9f6fb8`): `chainselection/selector.go`
(`checkPeerTipPlausibleWithClaimsTrackedLocked`, `peerTipReferenceLocked`,
`corroborateFarTipClaimWithLocked`, `PreparePeerTipAdmissionDisposition`,
`HandlePeerRollbackEvent`, `applyRollbackToTrackedPeer`),
`chainselection/catchup_band.go` (`catchUpBandHoldLocked`),
`chainselection/peer_tip.go` (`ApplyRollback`), `ledger/state.go`
(`IntersectPoints`, `primaryChainTipAtOrAheadOfLedgerTip`), `chain/chain.go`
(`IntersectPoints`),
`ouroboros/chainsync.go` (`awaitCatchUpBand`, `chainsyncClientRollBackward`).
Reference: ouroboros-consensus `ec239d57f618`
`MiniProtocol/ChainSync/Client.hs` 1925-1935: a header the node cannot check
yet makes the client wait for its own ledger; the reference has no height
plausibility bound and never disconnects an honest peer for being ahead.

## What Dingo does

A tracked peer's header is refused past its reference + K, the reference
being its own recorded frontier. With the reference at or below the applied
tip, or more than K above it, the bound relaxes to the catch-up ceiling,
applied + 2K; past that, only a far-tip run of more than K connected headers
from the connection accepts it, and every header before that is logged as
"rejecting implausible peer tip" and counted. A header the bound accepts but
past the ceiling is staged pending and is not the reference. The chain-sync
callback waits (up to 60 s) while a header is past the ceiling but within
reference + K, so normally the stream never meets the refusal.

`ApplyRollback` restores a rollback point's block number from the peer's
last K + 1 delivered headers. A point outside them keeps block number 0, and
that zero is the reference. A re-intersect offers the primary chain from its
stored block tip (`IntersectPoints`), which may lead the applied tip by any
distance while blocks are fetched faster than the ledger applies them: the point is beyond any
header the connection recorded, the reference reads 0, the band wait does
not hold the next header (0 + K is below it), and the bound refuses it. The
live relay log shows exactly this shape: `reference_block=0`,
`advertised_reference_block` equal to the peer's own claimed tip (Case 1,
its own entry), observed frontier about 470 blocks past the applied tip with
K = 108, refused by `local + 2K`.

A refusal is not a disconnect here: the first refused header records a
far-tip claim, so admission answers pending, the header is not fed to the
ledger, and after more than K such headers the run accepts the connection's
own chain and marks it lone (excluded from other peers' references, removed
if it later breaks the chain). When the claim table is full the refusal is a
rejection, which closes the connection. `OnPeerTipRejected` only counts.

## The model

`CatchUpPlausibility.tla`: the applied tip, the node's stored chain tip (at
most `QueueMax` ahead), one connection's cursor, reference, retained history
and far-tip run. Steps: apply a block, queue a header from another peer,
deliver the next honest header (band wait, then the bound), re-intersect at
the stored tip or the applied tip.

| Constant | Meaning |
| --- | --- |
| `RecoverHeight` | `FALSE`: Dingo main; `TRUE`: the fix, the re-intersect point keeps its block number on the node's chain |
| `BandTimeout` | `FALSE`: the band wait outlasts the ledger; `TRUE`: a wait expires while the ledger is stalled |
| `QueueMax` | how far the stored chain may lead the applied tip; unbounded in Dingo, above 2K here |
| `K`, `MaxH`, `MaxRollbacks` | the security parameter, chain length, re-intersects |

| Property | Meaning |
| --- | --- |
| `HonestNotRefused` | no header of the honest chain is refused |
| `ProbeLeadWithinCeiling` | probe: the stored chain never leads the applied tip by more than 2K |

| Config | Result |
| --- | --- |
| `CatchUpPlausibilityDingoBug.cfg` | **fails** `HonestNotRefused`, 737 distinct states: the stored chain reaches the ceiling, the connection is re-intersected there, the point is outside its history, the next header is refused |
| `CatchUpPlausibilityNoReintersect.cfg` | passes, 659 distinct states: without a re-intersect the band wait holds every header past the ceiling |
| `CatchUpPlausibilityFixed.cfg` | passes, 4,763 distinct states |
| `CatchUpPlausibilityBandTimeoutBug.cfg` | **fails** `HonestNotRefused` (probe, DRIFT D41): with the fix, an expired band wait on a stalled ledger stages headers that are not the reference, and K of them later the next is refused |
| `CatchUpPlausibilityLeadProbeBug.cfg` | **fails** `ProbeLeadWithinCeiling` (probe): the stored chain can lead by more than 2K |

Run them with `make chainselection-catchup`.

## Dingo tests

On `fix/chainselection-catchup-ceiling` in Dingo,
`chainselection/catchup_rollback_test.go`:
`TestReintersectBeyondCatchUpCeilingIsNotRefused` (`HonestNotRefused`: the
band wait holds the next header, admission stages it pending, nothing is
refused; fails without the fix at the band-hold assertion),
`TestRollbackOffLocalChainBeyondCeilingStaysRefused` (a point the node's
chain does not hold keeps an unknown block number and the refusal stands),
`TestRollbackWithinDeliveredHistoryKeepsRecordedBlock` (the history path is
unchanged). `chain/header_range_bytes_test.go` `TestQueuedHeaderBlockNumber`
covers the queued-header lookup;
`ledger/crossfork_splice_test.go`
`TestPrimaryChainPointBlockNumberResolvesStoredBlocks` covers the stored-block
lookup a re-intersect point takes.

Not modelled: other peers (Case 2 references, corroboration by another
connection), the advertised bound before the first applied block, Genesis
mode, the claim table's capacity, and the ordering of the asynchronous
Praos rollback event against later synchronous roll-forward admissions
(CONCURRENCY DC17).
