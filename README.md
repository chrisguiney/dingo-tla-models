# Dingo TLA+ models

Formal models of [Dingo](https://github.com/blinklabs-io/dingo), the Go
Cardano node. They cover what Dingo adds on top of gOuroboros. The protocols,
ledger rules and consensus that gOuroboros implements are modelled in the
sibling repository, `gouroboros-tla-models`; a model here refers to those
rather than repeating them.

**You do not need to know TLA+ to start here.** Read the gOuroboros models
repository's README and its "Reading a formula literally" section first; this
repository uses the same conventions.

## Quick start

```sh
make install     # download Java + TLA+ tools into .tools/ (or symlink the gOuroboros copy)
make hello       # check a tiny model; ends with "No error has been found."
make check       # check every config expected to pass
make models      # check every config, Bug ones expected to fail
```

## Models

### Node-to-node protocols as Dingo drives them

- [Tx-submission client](specs/txsubmission-client/README.md): what Dingo's
  mempool wait answers when its own node stops.
- [Chain-sync server intersection](specs/chainsync-server-intersect/README.md):
  where the server serves from after a second `MsgFindIntersect` or one
  after `MsgDone`.
- [Chain-sync server tip](specs/chainsync-server-tip/README.md): the tip
  the server reports while its ledger lags its chain, against a pipelining
  client.
- [Chain selection](specs/chainselection/README.md): which peer the chain
  selector follows as peers deliver, roll back and close, with decisions
  published out of order and the node's switch handlers.
- [Chain selection while catching up](specs/chainselection-catchup/README.md):
  whether the peer-tip plausibility bound refuses an honest header when the
  header chain leads the applied tip and a connection is re-intersected.
- [Mempool relay](specs/mempool-relay/README.md): the relay consumer's
  cursor against every change to the pool, its wait for a new transaction,
  and the order of the mempool's locks.
- [DMQ local notification feeder](specs/dmq-local-feeder/README.md): the
  pool cursor each local connection's feeder reads, across a reused socket
  descriptor.
- [DMQ pool and relay](specs/dmq-pool-relay/README.md): admission, expiry,
  the peer's cursor and announcements, and the order of the duplicate test,
  the certificate counter record and the insert.
- [Chain-sync re-intersect watchdog](specs/chainsync-reintersect-watchdog/README.md):
  what the watchdog on an in-place re-intersect bounds while the client
  drains the replies it already requested.
- [Block-fetch client](specs/blockfetch-client/README.md): which request's
  blocks and BatchDone the ledger accepts into a batch, with a near-tip
  shadow peer, abandoned batches and closes; and the deep catch-up
  pipeline: the pre-queued request, its promotion, the discard latch, the
  fork restart and two goroutines that start batches.

### Peer governance

- [Peer governor](specs/peergov/README.md): the outbound dial worker and
  what it records on a peer entry that was replaced or whose connection
  already closed, how close events reach the governor, the governor
  lock against a `Close` that waits for callbacks, and known peers against
  the established target.

### Node lifecycle

- [Event bus](specs/event-bus/README.md): what a subscriber receives and in
  what order, after Unsubscribe and after Stop or Close, under backpressure,
  and which consumers rely on what it does not promise.

- [Node lifecycle](specs/node-lifecycle/README.md): what a failed startup
  leaves running, what `Stop` racing `Run` leaves behind, and what
  `networkingCoreMu` does to callbacks while the Genesis disconnect hooks or a
  live Restore close connections.

### Storage

- [Chunked apply](specs/badgerutxo-chunked-apply/README.md): a ledger batch
  too big for one Badger transaction, under crash and replay.
- [Split point](specs/badgerutxo-split-point/README.md): one block too big
  for one Badger transaction, applied and rolled back in parts.

### Ledger

- [Tip shell lifecycle](specs/ledgerstate-close/README.md): what the tip
  shell's single `Close(ctx)` refuses and waits for, when `closed` is stored,
  and the kept-open validation transition (Q24); `LedgerState.Close` as one
  ordered sequence, producers first under one deadline (Q24b).
- [Ledger write path](specs/ledgerstate-write/README.md): block-apply
  chunks, the two rollback paths and background writers against
  `transactionEventMutex` and the database pool; post-commit order, event
  order, tip publication and readers; today's code and the LedgerState
  refactor's single writer.

## Tracking

- [DRIFT.md](DRIFT.md): differences between Dingo and the reference, each
  with the spec or reference citation.
- [PRS.md](PRS.md): the Dingo pull requests each model is responsible for.
- [COVERAGE.md](COVERAGE.md): which parts of Dingo are modelled.
