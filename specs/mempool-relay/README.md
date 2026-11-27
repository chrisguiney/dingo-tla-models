# Mempool relay cursor and lock order in Dingo

Dingo's mempool (`mempool/`) and the per-connection consumers that
tx-submission clients read it with (`ouroboros/txsubmission.go`). The
protocol is modelled in the gOuroboros models repository; the client's local
stop is `txsubmission-client` here. This model covers what those leave out:
the consumer's cursor against every change to the pool, the wait for a new
transaction, and the order of the locks involved.

Dingo source: `mempool/consumer.go`, `mempool/mempool.go` at `f4e9f6fb8`.
Reference: ouroboros-network `5f356486ab3e`, `TxSubmission/Outbound.hs`
123-232 and `TxSubmission/Mempool/Reader.hs` 53-56.

## `MempoolRelay.tla`

The reference gives each admission a ticket that only grows and keeps the
last ticket announced as the cursor, so a removal never moves it. Dingo keeps
the pool as a slice and the cursor as an index that each deletion path moves:
a removal before it decrements it, eviction of the k oldest subtracts k
(clamped at 0), a revalidation swap sets it to the survivors before it. The
model carries the reference's ticket cursor as a ghost and checks that the
index passes exactly the entries whose ticket it has passed.

A consumer with nothing to read subscribes for `AddTransaction` events while
it still holds the pool read lock, then waits for an event, its own cancel
(`RemoveConsumer`) or the mempool's stop. Admissions commit under the write
lock and publish after releasing it.

Invariants: `WithinCapacity`, `CursorInRange`, `PoolInTicketOrder`,
`CursorMatchesTickets` (nothing skipped, nothing read twice),
`NoRepeatAnnounce`, `OfferedDistinct` (no id twice in the peer's
unacknowledged window), `NoLostWakeup`; deadlock checking covers a wait that
nothing can end.

| Config | Change from Dingo | States | Result |
| --- | --- | --- | --- |
| `MempoolRelay.cfg` | none; the connection may close | 7,089,115 | passes |
| `MempoolRelayNoClose.cfg` | none; only the mempool stop ends a wait | 3,015,895 | passes |
| `MempoolRelayRemoveShiftBug.cfg` | a removal at the cursor also moves it | | **fails** `TypeOK` (cursor below 0) |
| `MempoolRelayEvictBug.cfg` | eviction leaves the cursor | | **fails** `CursorMatchesTickets` |
| `MempoolRelayRebuildKeepBug.cfg` | the swap keeps the index | | **fails** `CursorMatchesTickets` |
| `MempoolRelayRebuildSnapshotBug.cfg` | the swap translates the cursor read at the snapshot | | **fails** `CursorMatchesTickets` |
| `MempoolRelaySkipOfferedBug.cfg` | a re-admitted id still unacknowledged is offered again | | **fails** `OfferedDistinct` |
| `MempoolRelayLostWakeupBug.cfg` | subscribe after releasing the read lock | | **fails** `NoLostWakeup` |
| `MempoolRelayStopWedgeBug.cfg` | the wait ignores the stop, no cleanup cancels it | | **deadlock** |

Dingo at `f4e9f6fb8` is correct on all of these; every Bug config is a
mutation that shows its invariant has teeth.

Not modelled: ledger validity (a revalidation drops a freely chosen set),
byte budgets, the per-consumer body cache and its slot wait, and the DAG
order. The window bound stands in for the cache limit.

## `MempoolLockOrder.tla`

Each path is one goroutine taking its locks in order. The pool lock and the
ledger's `txValidationCommitMutex` are `sync.RWMutex`: once a writer has
called `Lock`, a new `RLock` waits, so two readers can deadlock through a
pending writer. The paths are NextTx, an admission or revalidation commit
(under the ledger read lock), removal, Stop's teardown, acknowledgement and
`RemoveConsumer`, `AddConsumer`, `refreshCapacity` and a ledger snapshot
publication.

| Config | Change from Dingo | States | Result |
| --- | --- | --- | --- |
| `MempoolLockOrder.cfg` | none | 830,331 | passes |
| `MempoolLockOrderAckIdxBug.cfg` | `AcknowledgeOffered` takes `nextTxIdxMu` under `cacheMutex` | | **deadlock** |
| `MempoolLockOrderCapacityUnderPoolBug.cfg` | `CapacityFunc` read under the pool read lock | | **deadlock** (through a pending ledger writer) |

The order is mutation, ledger read, pool, consumers, then `nextTxIdxMu`
before `cacheMutex` before `relayCacheMutex`; the ledger never calls into the
mempool while it holds its own locks.

## Dingo tests

`mempool/relay_cursor_test.go` on `test/dingo-mempool`:

- `TestRelayCursorMatchesTicketOrder`: random walks of admission, NextTx,
  removal, eviction and revalidation, FIFO and DAG, against a ticket oracle
  (`CursorMatchesTickets`, `NoRepeatAnnounce`).
- `TestRelayRebuildTranslatesCursorReadAtCommit`: the consumer advances while
  a revalidation validates (`RebuildSnapshotBug`'s interleaving).
- `TestRelayBlockingNextTxSeesAdmissionDuringSubscribe`: an admission
  committed right after the subscription (`NoLostWakeup`).
- `TestRelayBlockingNextTxReleased`: stop and `RemoveConsumer` end the wait
  (`StopWedgeBug`).
- `TestMempoolLockPathsFinish`: every lock path concurrently, then Stop under
  a waiting consumer (`MempoolLockOrder`).
- Existing `TestMempoolConsumer_ResurfacedHashNotDuplicateOffered` covers
  `OfferedDistinct`.

Mutating Dingo's removal shift, eviction shift, swap translation, or the
wait's stop case each fails one of these tests.
