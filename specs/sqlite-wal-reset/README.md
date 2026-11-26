# sqlite-wal-reset

The write-ahead log of the IndexerDB's SQLite database. A catch-up writer
runs one write transaction after another, a checkpoint ticker copies the log
into the database file (PASSIVE) and then tries to reset it (TRUNCATE, with a
busy timeout of 0), and a planner-statistics pass (ANALYZE) holds the single
write connection for minutes. The rule is that the log stays bounded: the
frames appended between two ticks, one commit a queued tick waits out, and one
frame per statistics pass.

Live observation behind the model: every TRUNCATE tick reported
`checkpointed == wal_frames` and busy, for as long as the node caught up. No
goroutine held a row set or a transaction open across ticks: the holders were
the writer's transaction and the ANALYZE connection. A reader holding an old
snapshot would instead leave PASSIVE short of the log (`ReaderBug`).

| Config | Expected |
| --- | --- |
| `WalResetDingoBug` | fails `WalBounded`: a saturated writer holds the write lock at every tick, so TRUNCATE never runs and the log only grows |
| `WalResetAnalyzeBug` | fails `WalBounded`: with gaps between transactions and one statistics pass, a tick can still land while the lock is held |
| `WalResetReaderBug` | fails `WalBounded` as a probe: a snapshot that never ends blocks any reset; PASSIVE would stay short of the log |
| `WalResetFixed` | passes: the tick queues for the write connection ahead of the writer's next transaction, so the lock is free when it runs |
| `WalResetFixedGaps` | passes: the same with a writer that leaves gaps |

Mutation check: removing the queue priority (the writer and the statistics
pass may take the connection ahead of a queued tick) makes `WalResetFixed`
fail `WalBounded`.

Idealisation: the model grants the write connection to a queued tick before
any new writer (`waiting`). Go's `database/sql` hands a released connection to
a randomly chosen waiter, so the real guarantee is that the tick is granted
after a few transactions with probability 1, not after one.
