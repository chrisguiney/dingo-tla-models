# DMQ message pool, admission and relay in Dingo

Dingo's DMQ message pool (`dmq/mempool.go`) between its sources, a local
client and a node-to-node peer, and that peer pulling back from it
(`dmq/peer_sync.go`). The message-submission protocol, message validity and
what a node does with received messages are gOuroboros's, modelled in the
gOuroboros models repository (`specs/dmq`: `MessageSubmission.tla`,
`MessageValidity.tla`, `MessageIngress.tla`); this directory covers Dingo's
orchestration of them.

Dingo source: `dmq/mempool.go`, `dmq/peer_sync.go`, `dmq/peer_idset.go`,
`dmq/stack.go` at `f4e9f6fb8`. gOuroboros v0.220.4
`protocol/common/authentication.go`.

## `DmqPoolRelay.tla`

Each source admits in two steps, as `Add` does: checks without the pool lock
(expiry, the authenticator, an early duplicate test), then an insert under the
write lock that checks expiry, duplicate and capacity again. The pool keeps
entries in arrival order with a sequence number that only grows; a sweep
removes the expired ones and compacts the slice. The peer's cursor is the last
sequence number it was given. An expired entry, or one whose id the peer
announced (remembered in a set that forgets the oldest past its bound), is
passed over unannounced; a body is served only while held and unexpired.

Invariants: `StoredAtMostOnce`, `OnlyAuthentic`, `NeverStale` (nothing expired
announced or served), `PoolBounded`, `CursorExact` (nothing returned twice,
nothing skipped across a sweep), and `NotEchoed` (nothing the peer announced
is announced back).

| Config | Change from Dingo | States | Result |
| --- | --- | --- | --- |
| `DmqPoolRelay.cfg` | none; the remembered set holds every message | 11,863 | passes |
| `DmqPoolRelayEchoProbeBug.cfg` | none; a remembered set of one id | | **fails** `NotEchoed` (probe) |
| `DmqPoolRelayNoRecheckBug.cfg` | no re-check under the lock | | **fails** `StoredAtMostOnce` |
| `DmqPoolRelayNoAuthBug.cfg` | no authenticator | | **fails** `OnlyAuthentic` |
| `DmqPoolRelayAnnounceExpiredBug.cfg` | an expired held entry is announced | | **fails** `NeverStale` |
| `DmqPoolRelayServeExpiredBug.cfg` | an expired held body is served | | **fails** `NeverStale` |
| `DmqPoolRelayCursorIndexBug.cfg` | the cursor is a slice position | | **fails** `CursorExact` |

Dingo is correct on all of these; each Bug config but the probe is a mutation
showing its invariant has teeth. The probe is not a defect: the reference's
tx-submission outbound keeps no record of where an entry came from, so an id
announced back is allowed (`DRIFT.md` D30). Go tests on `test/dingo-dmq`:
`TestMessageMempool_CursorExactAcrossExpirySweep` (fails with a position
cursor) and `TestMessageMempool_ConcurrentAddStoresOnce` (fails 20 of 20
without the re-check); existing tests cover announcing and authentication.

Not modelled: the per-pool announcement spacing, byte bounds, message
validity itself, and expiry precision (both modelled upstream).

## `DmqIngressOrder.tla`

The order of the duplicate test, the authenticator's counter check and record,
and the pool insert, for one stake pool with counters 1 and 2. The reference
drops a held message as a duplicate before validating, validates, adds, and
records the counter only for an accepted message, in one transaction. Dingo's
local submission calls `VerifyMessage`, which records the counter at once,
with no duplicate test first; a peer's reply tests `Has`, prepares, commits
(recording) and adds as separate steps.

Invariants: `DuplicateNeverInvalid` (a held message is never refused as
invalid), `RecordOnlyAdmitted` (with no admission half done, the recorded
counter is one a held message carried).

| Config | Mode | States | Result |
| --- | --- | --- | --- |
| `DmqIngressOrderReference.cfg` | reference, room for both | 69 | passes |
| `DmqIngressOrderReferenceFull.cfg` | reference, room for one | 61 | passes |
| `DmqIngressOrderDingoDupBug.cfg` | Dingo, room for both | | **fails** `DuplicateNeverInvalid` |
| `DmqIngressOrderDingoRecordBug.cfg` | Dingo, room for one | | **fails** `RecordOnlyAdmitted` |
| `DmqIngressOrderDingoDupFixed.cfg` | Dingo with the duplicate fix, room for both | 452 | passes |
| `DmqIngressOrderDingoDupFixedRecordBug.cfg` | Dingo with the duplicate fix, room for one | | **fails** `RecordOnlyAdmitted` |

Both are drift (`DRIFT.md` D28, D29). D28: a held message resubmitted after
its pool's counter moved on was refused as invalid (a local client got the
wrong reason; a peer whose `Has` ran before the message arrived was cut off).
Branch `fix/dmq-feeder-cursor` (`9d82f2ef4`) fixes it: a local submission
tests `Has` before `VerifyMessage`, and a failed authentication tests `Has`
again and drops a held message as a duplicate (`Mode = "fixed"`). D29 is not
fixed: a counter recorded for a message a full pool then refused makes an
older certificate's messages invalid although none of the newer one's was
kept.
