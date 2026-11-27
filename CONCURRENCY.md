# Concurrency inventory

Dingo's goroutines, locks and channels that interact with gOuroboros callbacks,
and the hazards found in them. gOuroboros's own inventory lives in the
gOuroboros models repository's CONCURRENCY.md.

| Id | Hazard | Status | Model |
| --- | --- | --- | --- |
| DC1 | `Close` now joins running callbacks; a callback that waits on cleanup run only after `Close` returns deadlocks it | fixed on the integration branch | `txsubmission-client` `JoinBug` |
| DC2 | `shutdown` reads `n.cancel` unsynchronised while `Run` writes it; a `Stop` that reads nil leaves `Run` started and uncancelled | fixed on `test/dingo-node-lifecycle` | `node-lifecycle` `StopHangBug` |
| DC3 | A failed `ConnectionManager.Start` leaves earlier listeners accepting after the startup rollback | fixed on `test/dingo-node-lifecycle` | `node-lifecycle` `DingoBug` |
