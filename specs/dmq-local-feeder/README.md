# DMQ local notification feeder in Dingo

Dingo's DMQ stack (`dmq/stack.go`) starts a feeder goroutine for every local
connection. The feeder reads the message pool through a cursor of its own and
hands each message to the connection's notification server queue. The
protocol and the server queue are gOuroboros's, modelled in the gOuroboros
models repository (`specs/dmq`, `LocalMessageNotification.tla`); this model
covers how Dingo names and releases the cursor.

Dingo source: `dmq/stack.go` `handleInbound`, `handleClosed`, `feed`;
`dmq/mempool.go` `NextForPeer`, `RemovePeer`; `connmanager/unix.go` at
`f4e9f6fb8`. gOuroboros v0.220.4
`protocol/localmessagenotification/server.go` `AddMessage`.

## `DmqLocalFeeder.tla`

The cursor is named by a string. A pool read under a name it does not know
creates a cursor at the head of the pool; the feeder deletes the cursor with
its name when it returns, which is after the connection's close callback has
cancelled it and it next waits. Dingo named the cursor by the connection ID's
string. For a Unix socket that is the socket path and `unix@<fd>`, the
accepted descriptor's number, which the kernel hands to the next accept once
the old socket is closed. The connection manager's maps compare the address
values, which differ per connection, so only the string collides.

Connections open one after another, the next only once the previous has
closed. A cancelled feeder can still be in its drain loop, which does not look
at the cancel. The server queue refuses, for good, a message it has already
queued or delivered, and the feeder then holds that message and offers it
again at every wake.

Invariants: `NoMissed` (an open connection whose feeder has caught up has been
handed every message in the pool), `NoRepeatOffer` (no feeder offers its
connection a message that connection already took), `CursorsReleased` (no
cursor outlives every feeder that reads it).

| Config | Cursor name | States | Result |
| --- | --- | --- | --- |
| `DmqLocalFeederDingoBug.cfg` | the connection ID's string, descriptor reused | | **fails** `NoMissed`: the new connection reads the closed one's cursor and skips the backlog |
| `DmqLocalFeederDingoRepeatBug.cfg` | the same, `NoRepeatOffer` alone | | **fails**: the old feeder deletes the cursor the new one reads, which restarts at the head and offers a message its queue already took |
| `DmqLocalFeederDistinctFd.cfg` | the connection ID's string, no reuse | 875 | passes |
| `DmqLocalFeederFixed.cfg` | numbered per feeder, descriptor reused | 875 | passes |
| `DmqLocalFeederNoReleaseBug.cfg` | numbered, the exit leaves the cursor (mutation) | | **fails** `CursorsReleased` |

The fix (`fix/dmq-feeder-cursor`) prefixes the name with a per-stack feeder
number. Its test parks every feeder at its first wait, closes one consumer,
opens the next on the same descriptor, and checks the new one is handed the
whole pool; it fails 10 of 10 runs without the fix.

A refused message held for good (`NoRepeatOffer`) is reachable only through
the collision: with one cursor per feeder, no feeder reads a message twice.
The feeder still treats every `AddMessage` error as a full queue (`CONCURRENCY.md`
DC8).

Not modelled: message expiry, the queue size bound and its backoff, and the
bus delivery of the inbound event (the connection manager compares address
values, so a late event finds no connection).
