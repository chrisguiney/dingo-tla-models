# Dingo pull requests and the models behind them

Local only. Never referenced from anything published.

| Dingo PR | Branch | Model | Configs |
| --- | --- | --- | --- |
| (unpublished) | `integration/gouroboros-model-2` `b86b031fb` | `txsubmission-client` | `TxSubmissionLocalStop*` |
| dingo#6774 | `fix/txsubmission-blocking-stop-msgdone` | `txsubmission-client` | `TxSubmissionLocalStop*` (`MetricBug` for the metric outcome) |
| dingo#6782 | `fix/txsize-shelley-framing` | `txsize-framing` | `TxSizeFraming*` |
| dingo#6775 | `fix/csj-held-dynamo-recycle` | `chainsync-jumping` | `CsjDynamoStall*` |
| dingo#6655 | `fix/badgerutxo-reward-txn-budget` `da1b0d82b` | `badgerutxo-chunked-apply` | `ChunkedApply*` |
| dingo #6805 | `fix/indexer-direct-deposit-order` | `indexer-fact-copy-order` | `FactCopy*` |
| dingo #6806 | `fix/badgerutxo-slotless-reward-txn` `e98d005da` | `badgerutxo-chunked-apply` | `ChunkedApplyWipe*` |
| dingo #6806 | `fix/badgerutxo-slotless-reward-txn` | `badgerutxo-chunked-apply` | `ChunkedApplyPrune*` (the crash's real batch: the epoch rollover nonce prune) |
| (unpublished) | `fix/indexer-wal-long-reader` | `sqlite-wal-reset` | `WalReset*` |
| (unpublished) | `fix/bark-blocked-send-flake` | `bark-blocked-send-wait` | `BlockedSendWait*` |
| (unpublished) | `fix/connection-teardown-client-state` `322b032e1` | `connmanager-lifecycle` | `ConnLifecycle*` |
| (unpublished) | `fix/chainsync-client-owner-takeover` `ebc3c2f3b` | `connmanager-lifecycle` | `ConnLifecycleTakeover*`, `ConnLifecycleReplaceBug`, `ConnLifecycle*Owner*`, `ConnLifecycleRefuseBug`, `ConnLifecycle*Wait*` |
| (unpublished) | `fix/badgerutxo-apply-txn-limit` `3a8ac3b04` | `badgerutxo-split-point` | `SplitPoint*` |
| (unpublished) | `fix/chainsync-reintersect` `90b5869c5` | `chainsync-server-intersect` | `ChainSyncServerIntersect*` |
| (unpublished) | `test/chainsync-server-validated-tip` | `chainsync-server-tip` | `ChainSyncServerTip*` |
| (unpublished) | `fix/chainsync-reintersect-peer-silence` `b431ca676` | `chainsync-reintersect-watchdog` | `ReintersectWatchdog*` |
| (unpublished) | `fix/blockfetch-shadow-busy-peer` (`2c39f650a`) | `blockfetch-client` | `BlockfetchClient*` |
| (unpublished) | `test/dingo-node-lifecycle` | `node-lifecycle` | `NodeLifecycle*` |
| (unpublished) | `test/dingo-mempool` | `mempool-relay` | `MempoolRelay*`, `MempoolLockOrder*` |
| (unpublished) | `fix/dmq-feeder-cursor` (`64ea5e19d`) | `dmq-local-feeder` | `DmqLocalFeeder*` |
| (unpublished) | `test/dingo-dmq` (`7b8c0c975`) | `dmq-pool-relay` | `DmqPoolRelay*`, `DmqIngressOrder*` |
| (unpublished) | `fix/chainselection-closed-peer-entry` `ce24c9626` | `chainselection` | `ChainSelector*` |
| (unpublished) | `fix/blockfetch-prefetch-latch` `b2491694d` | `blockfetch-client` | `BlockfetchPipelineLatch*`, `BlockfetchPipelineFixed` |
| (unpublished) | `fix/blockfetch-dispatch-recheck` `0ec0692ae` | `blockfetch-client` | `BlockfetchPipelineOverwriteBug`, `BlockfetchPipelineFixed` |
| (unpublished) | `test/dingo-event-bus` `0b2d6aa6a`, `d1e2891d3` | `event-bus` | `EventBus*` |
| (unpublished) | `test/dingo-peergov` (`257f5fbec`, `afabcf8bf`) | `peergov` | `PeerGovDial*`, `PeerGovCloseLane*` |
| (unpublished) | `fix/peergov-close-outside-lock` `8daa4e4ae` | `peergov` | `PeerGovCloseLaneJoined*`, `PeerGovCloseLaneUnlockedDetach` |
| (unpublished) | `fix/peergov-demote-excess-warm` `193d0c670` | `peergov` | `PeerGovEstablished*` |
| (unpublished) | `fix/peergov-demote-excess-warm` `a9261a915` | `peergov` | `PeerGovEstablishedNoFillBug`, `PeerGovEstablishedFillOvershootBug`, `PeerGovEstablishedFixed*` |
| (unpublished) | `fix/chainselection-catchup-ceiling` `2317e902a` | `chainselection-catchup` | `CatchUpPlausibility*` |
| (unpublished) | `fix/chainselection-flap` `0e34ecb2f` | `chainselection` | `AntiFlapPin*` |
| (unpublished) | `fix/chainselection-flap` `6867e5e5b` | `chainselection` | `AntiFlapPinFixed`, `AntiFlapPinTrustedStamp*` |
| (unpublished) | `fix/chainsync-rollback-order` `9f2b6be5f` | `chainsync-rollback-glue` | `RollbackGlue*` |
