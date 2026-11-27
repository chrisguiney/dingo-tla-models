# Concurrency inventory

Dingo's goroutines, locks and channels that interact with gOuroboros callbacks,
and the hazards found in them. gOuroboros's own inventory lives in the
gOuroboros models repository's CONCURRENCY.md.

| Id | Hazard | Status | Model |
| --- | --- | --- | --- |
| DC1 | `Close` now joins running callbacks; a callback that waits on cleanup run only after `Close` returns deadlocks it | fixed on the integration branch | `txsubmission-client` `JoinBug` |
| DC2 | Near-tip shadow block-fetch request sent to a connection still answering an older request; its answers, in order, are taken for the new batch | fixed on `fix/blockfetch-shadow-busy-peer` | `blockfetch-client` `DingoBug` |
| DC3 | `shutdown` reads `n.cancel` unsynchronised while `Run` writes it; a `Stop` that reads nil leaves `Run` started and uncancelled | fixed on `test/dingo-node-lifecycle` | `node-lifecycle` `StopHangBug` |
| DC4 | A failed `ConnectionManager.Start` leaves earlier listeners accepting after the startup rollback | fixed on `test/dingo-node-lifecycle` | `node-lifecycle` `DingoBug` |
| DC5 | A chain-sync callback checks `ConnectionLive` before the selector lock; a close and its `RemovePeer` in between leave the callback to re-create the closed connection's entry, whose frontier then counts in `bestKnownBlockNumber` and holds live peers unselectable until the stale sweep | fixed on `fix/chainselection-closed-peer-entry` | `chainselection` `DingoBug`, `StallBug` |
| DC6 | Selection decisions are published after `cs.mutex` is released, so two deciders can publish in the reverse of decision order (switch and selected-none also travel separate lanes); the node's handlers converge only because they recheck `GetBestPeer`. The ledger's own switch handler does not recheck and is not modelled | no defect in the node; ledger not modelled | `chainselection` `NodeNoRecheckBug` (mutation) |
