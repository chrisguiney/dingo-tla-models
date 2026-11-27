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
| DC7 | DMQ local notification feeder names its pool cursor by the connection ID's string, which a Unix socket's reused descriptor repeats; a connection accepted before the closed one's feeder returns inherits its cursor (backlog skipped), and that feeder's exit deletes the new one's cursor | fixed on `fix/dmq-feeder-cursor` (`64ea5e19d`) | `dmq-local-feeder` `DingoBug`, `DingoRepeatBug` |
| DC8 | DMQ feeder treats every `AddMessage` error as a full queue; a message the queue already took is refused for good, so the feeder holds it and delivers nothing after it until it expires | latent: reachable only through DC7 | `dmq-local-feeder` `DingoRepeatBug` (`NoRepeatOffer`) |
