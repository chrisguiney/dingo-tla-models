# Coverage

Which parts of Dingo are modelled. A part that only calls into gOuroboros is
covered by the gOuroboros models repository and listed here as "upstream".

| Dingo area | Status | Model |
| --- | --- | --- |
| Tx-submission client (`ouroboros/txsubmission.go`) local stop | modelled | `txsubmission-client` |
| Chain-sync jumping dynamo stall check (`ouroboros/chainsync_jumping.go` `csjCheckDynamoStall`) | modelled | `chainsync-jumping` |
| Metadata migration lock (`database/plugin/metadata/sqlstore/migrations/lock_file_unix.go`) | modelled | `metadata-migration-lock` |
| Transaction size measure (`internal/txsize/txsize.go` `FromCBOR`), Shelley-family framing | modelled | `txsize-framing` |
| Live UTxO store chunked batch apply, reward epoch wipe and failure-mark rewind (`database/ledgerdb/badgerutxo/chunk.go` `applyChunked`, `reward.go` `wipeRewardEpochLimited`, `recovery.go` `PointBefore`) | modelled | `badgerutxo-chunked-apply` |
| Live UTxO store, one block too big for a Badger transaction: split apply and the pending rollback over it (`database/ledgerdb/badgerutxo/chunk.go` `splitUnit`, `journal.go` `rollback`, `recovery.go` `JournalPoints`) | modelled | `badgerutxo-split-point` |
| Chain-sync client and jumping, the rest (`ouroboros/chainsync.go`, `chainsync/`) | gap | |
| Block-fetch client, event attribution to the batch: primary wait, near-tip shadow, release by ID, close (`ledger/chainsync.go` `startQueuedBlockfetchLockedWithWaitSignal`, `blockfetchEventCurrent`, `handleEventBlockfetchBatchDone`, `handleConnectionClosedEvent`) | modelled | `blockfetch-client` |
| Block-fetch client, deep catch-up pipelined request, promotion, discard latch, same-connection fork restart, IDs bound after the first event, concurrent dispatchers (`ledger/chainsync_blockfetch_pipeline.go`, `restartQueuedBlockfetchAfterForkLocked`, `startQueuedBlockfetchFromEventLocked`) | modelled | `blockfetch-client` (`BlockfetchPipeline`) |
| Mempool relay consumer cursor against removal, eviction and revalidation, its wait for an admission against cancel and stop, and the lock order of the mempool paths and the ledger commit lock (`mempool/consumer.go`, `mempool/mempool.go`). Ledger validity, byte budgets, the body cache slot wait and DAG order: gap | modelled | `mempool-relay` |
| Chain selection, Praos mode: which peer is followed as peers deliver, roll back, close and are removed, decisions published out of order, the node's switch handlers, the ledger's k bound on adoption (`chainselection/selector.go`, `node_chainsync_recycler.go`). Genesis mode, the anti-flap pin and switch cooldown, eligibility, plausibility and eviction: gap | modelled | `chainselection` |
| Connection manager add, replace and remove, close cleanup against a running chain-sync server callback, server client state ownership when two connections share a ConnectionId (Windows named pipes) (`chainsync/chainsync.go` `AddClient`, `connmanager/connection_manager.go`, `node.go` `handleConnManagerClosedOwner`, `ouroboros/chainsync.go`) | modelled | `connmanager-lifecycle` |
| Peer governor: dial worker reservation and attach, close and inbound handling, churn and limit removal, close-event subscription, `p.mu` against connection `Close` (`peergov/connections.go`, `reconcile.go`, `churn.go`, `recovery.go`, `peergov.go` `Start`). Targets and quotas, scoring, valency, bootstrap and ledger discovery: gap | modelled | `peergov` |
| Chain-sync server re-intersection on one connection, `MsgFindIntersect` again or after `MsgDone` (`ouroboros/chainsync.go` `chainsyncServerFindIntersect`, `chainsync/chainsync.go` `AddClient`) | modelled | `chainsync-server-intersect` |
| Chain-sync server reported tip while the ledger lags the primary chain, against a pipelining client (`ouroboros/chainsync.go` `refreshTip`, `chainsyncServerAheadOfLedger`, `chainsyncServerFindIntersect`) | modelled | `chainsync-server-tip` |
| Chain-sync client in-place re-intersect watchdog over the drain of outstanding replies (`ouroboros/chainsync.go` `reintersectWithWatchdog`, `startChainsyncReintersect`) | modelled | `chainsync-reintersect-watchdog` |
| Node lifecycle: startup rollback, shutdown gate and `Stop` racing `Run` (`node.go` `Run`, `cleanupFailedStartup`, `node_shutdown.go` `Stop`, `shutdown`, `connmanager` `Start`); shutdown deadlines and drain confirmation not modelled; `networkingCoreMu` against callbacks during the Genesis disconnect hooks and live Restore/Truncate (`NetworkingCoreClose`) | modelled | `node-lifecycle` |
| DMQ pool admission and expiry, the peer cursor, announcement and serving filters, the certificate counter record order (`dmq/mempool.go`, `dmq/peer_sync.go`, `dmq/stack.go`); the local notification feeder's cursor (`dmq/stack.go`). Pacing, byte bounds, peer manager, dialing and topology: gap | modelled | `dmq-pool-relay`, `dmq-local-feeder` |
| Event bus delivery: Publish, PublishOrdered, PublishAsync, SubscribeFunc dispatch, Detach and Block backpressure, Unsubscribe and UnsubscribeAndWait, Stop and Close, re-entrant handlers; the ledger's connection-closed subscription (`event/event.go`, `event/ordered.go`, `ledger/state.go`). Restart after Stop, PublishBlocking, remote subscribers, caller-read channels and cross-type order: gap | modelled | `event-bus` |
| Protocols, ledger, consensus as implemented by gOuroboros | upstream | gouroboros-tla-models |
| IndexerDB fact copy order (`internal/indexer/facts.go`, `writer.go`) for a segment that registers and credits an account | modelled | `indexer-fact-copy-order` |
| IndexerDB SQLite WAL reset (`database/plugin/metadata/sqlite/shared_sqlstore.go` `checkpointWALWith`, `database/plugin/metadata/sqlstore/store.go` `runCheckpoint`) against the catch-up writer and a planner-statistics pass | modelled | `sqlite-wal-reset` |
| Event Service stream shutdown wait in tests (`bark/event.go` `sendGuard`, `bark/event_test.go` `waitActive`) under scheduler starvation | modelled | `bark-blocked-send-wait` |
