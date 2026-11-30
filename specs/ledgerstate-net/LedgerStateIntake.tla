-------------------------- MODULE LedgerStateIntake --------------------------
(***************************************************************************)
(* The state chainsyncMutex (CS) guards in Dingo's LedgerState, and every *)
(* goroutine that takes CS, as the intake-core phase will move them into   *)
(* intake. LedgerStateNet.tla checks the header/fetch locks, timers and    *)
(* the resync bus; this module checks the per-connection state: header     *)
(* sessions, deferred opening rollbacks, buffered headers, header history, *)
(* mismatch and rollback counts, resync coalescing, fresh-cursor records,  *)
(* lastActiveConnId, the network-ingest hold, and the fetch fields CS      *)
(* handlers touch (pipeline owner, selected peer, running batch, fork      *)
(* candidate). It also records the lock pairs every site creates, so the   *)
(* combined order graph (with the known edges of the other ledgerstate     *)
(* models) can be checked for a cycle through CS.                          *)
(*                                                                         *)
(* Each CS critical section is one step: nothing inside it waits on       *)
(* anything this module models (the blocking call-outs under CS are       *)
(* LedgerStateNet's subject). What interleaves is the order in which the  *)
(* goroutines get CS, the steps they take before it (the hold flag, the   *)
(* resync handler's hold check, the coalesce clear on close) and the      *)
(* block-fetch goroutine, which changes intake state without CS (F-C3).   *)
(*                                                                         *)
(* No Cardano reference: Dingo's own handler state (UNSOURCED); every rule *)
(* is read from 9c3aae104, ledger/ unless named:                          *)
(*  [S1]  chainsync.go:363 handleEventChainsync: closed connection 385-398,*)
(*        SessionReopened 400-414, hold 416, rollback 438-444, header 445. *)
(*  [S2]  chainsync.go:1387 handleChainSwitchEvent.                        *)
(*  [S3]  chainsync.go:1534 handleConnectionClosedEvent (coalesce cleared  *)
(*        at 1539, before CS at 1551).                                     *)
(*  [S4]  chainsync.go:1606 handleEventChainsyncAwaitReply.               *)
(*  [S5]  chainsync.go:3374 replay goroutine (owner read 3406, F-C2).     *)
(*  [S6]  chainsync.go:4656 RecoverAfterLocalRollback, from the ouroboros  *)
(*        resync handler (ouroboros/chainsync.go:4168 hold check first).  *)
(*  [S7]  chainsync.go:4828 invalidateChainsyncHeaderAdmission, from the   *)
(*        PeerTipAdmission wrapper (5185-5207) run by a pending flush.    *)
(*  [S8]  chainsync.go:5761 flushQueuedHeadersForHorizonWait (gouroboros   *)
(*        chain-sync client goroutine).                                    *)
(*  [S9]  fork_candidate.go:289 finishForkCandidate (worker, started 283). *)
(*  [S10] replay_recovery.go:2243 rejectRecoveryAtMithrilBoundary (apply   *)
(*        loop or ApplyTrustedBatch under externalIngestState.applyMu).    *)
(*  [S11] local_sibling.go:147 AdoptLocalForgedSibling (forge loop).       *)
(*  [S12] network_hold.go:57 HoldNetworkIngest / 101 release, CS at 146    *)
(*        under networkHoldState.mu; the flag is set at 71 before CS.      *)
(*  [S13] queued_blockfetch_flush.go:133 flush timer callback.             *)
(*  [BF]  the block-fetch subscriber: BatchDone follow-ups without CS     *)
(*        (replay start 11793, requestChainsyncResync 11780).              *)
(*  [RS]  resetChainsyncResyncState chainsync.go:4170: rollback history,  *)
(*        mismatches, selection, every buffer, queue, fork candidate,     *)
(*        batch. Not header history, sessions or fresh-cursor records.    *)
(*                                                                         *)
(* Target (intake-core): intake owns CS and the CS-only fields; fetch.Queue*)
(* owns the pipeline owner, selection, batch and fork candidate; the      *)
(* rollback-history, buffer, mismatch and coalesce maps keep their leaf   *)
(* locks because fetch reaches them without CS. Workers are owned and     *)
(* joined (LedgerStateNet's subject). CS is an unexported field of       *)
(* intake: no exported Lock/Unlock/TryLock and no sync.Locker. In the     *)
(* target every "takes CS" step below is an intake method (a named       *)
(* operation, or Do(func(s state)) with one closure per hold) called by  *)
(* the goroutine shown; the lock positions are those of today. The state  *)
(* transitions are the same actions in both modes, so the observable sequences are equal by        *)
(* construction; the modes differ only in the lock pairs recorded and the *)
(* order rule LockOrder applies to them.                                  *)
(*                                                                         *)
(* Fork candidate hand-off (DESIGN-fetch-queue.md section 23), with Inbox: *)
(* fetch.Queue submits a fetch.ForkCandidate into the one-slot inbox of   *)
(* fork.Switcher (Submit, never blocking, check.Pre slot empty), and only *)
(* while Switcher.Idle(): Submit clears Idle and the switcher sets it     *)
(* again when the candidate is finished (Install or Drop in P4d), so no   *)
(* second candidate is submitted meanwhile ("handed off"). The switcher's *)
(* Next(ctx) step receives, then runs [S9] under CS. Shutdown: the        *)
(* context is cancelled, fetch.Queue's closing Next step sets closed      *)
(* under the fetch lock so no Submit follows, the switcher's loop ends on *)
(* the context and its caller joins it. Today                             *)
(* (Inbox = "none") the queue spawns a goroutine per finished candidate    *)
(* (fork_candidate.go:245, 283).                                           *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Peers,            \* connections (SYMMETRY); each opens live, closes once
    MaxEv,            \* chain-sync events the peers may publish in all
    MaxSw,            \* chain-switch events
    MaxClose,         \* connections that may close
    Once,             \* goroutines that may run their CS section once
    Mode,             \* "current" or "target"
    RecheckHold,      \* fix: S6 and S9 re-check the hold under CS
    CandChecksLive,   \* fix: S9 drops a candidate whose connection closed
    ForgetOnClose,    \* TRUE as in Dingo; FALSE drops S3's session cleanup
    DeferStreaming,   \* mutation: defer an opening rollback while streaming
    TrackEdges,       \* record the lock order graph (LockOrder needs it)
    TrackLastAct,     \* record lastActiveConnId (only NoResidue reads it)
    Inbox             \* "none": a goroutine per candidate (today);
                      \* "handoff": the consumer-owned inbox with the
                      \* handed-off state; "nohandoff": the inbox without it
                      \* (mutation)

None == "none"
IsTarget == Mode = "target"

\* In English: "The goroutines: the chain-sync, chain-switch,
\* connection-closed and await-reply subscribers; the replay goroutine; the
\* resync handler; the fork-candidate worker; the Mithril coordinator
\* (hold); the flush timer callback; the gouroboros client in the horizon
\* wait; the apply loop at the Mithril boundary; the forge loop."
\* Literally: "Procs is the set of those twelve names."
Procs == {"cs", "sw", "cc", "aw", "rp", "rs", "fk", "nh", "fl", "hz", "ap", "fg"}

VARIABLES
    pc, arg, csh,      \* goroutine positions, scratch, CS holder
    live, done,        \* connmanager liveness; S3 has run for the connection
    evq, ccq, rsq,     \* chain-sync events, close events, resync events
    sess, orb,         \* chainsyncHeaderSessions, chainsyncOpeningRollbacks
    buf, hist, mm,     \* buffered headers (BH), header history (PH), HM
    rbc, coal,         \* rollbackCounts (RH, per connection), resyncCoalesce
    fresh, lastAct,    \* freshCursorPeers, lastActiveConnId
    q, owner, sel,     \* queued header count, headerPipelineConnId, selected
    batch, fc,         \* activeBlockfetchConnId of a running batch, candidate
    held, hph,         \* networkHold.held; hold phase none / flag / disc
    css, n,            \* chainsyncState (written under ls); counters
    edges, fl,         \* lock pairs seen; history flags
    ib                 \* the fork inbox: slot, candidate phase, candidates
                       \* fetched, context cancelled, fetch closed

vars == <<pc, arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
          rbc, coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph, css,
          n, edges, fl, ib>>

InboxOn == Inbox # "none"
Handoff == Inbox \in {"handoff", "unlocked"}

-----------------------------------------------------------------------------
\* Lock pairs. Names: NH networkHoldState.mu, AP externalIngestState.applyMu,
\* CS, RB rollbackMutex, GA gather, LS ledger RWMutex, G generation pin, BF
\* fetch, W writer, CH chain locks (batchCommitMutex, Chain.mutex), SEL
\* ChainSelector.mutex, PG PeerGovernor.mu, CST chainsync.State locks, CONN
\* connmanager, leaves BH PH HM RH RC FL RDY FN, and two call-outs: BUS (a
\* blocking EventBus publish) and NET (a network RequestRange).

Rank(l) == CASE l \in {"NH", "AP"} -> 0 [] l = "CS" -> 1 [] l = "RB" -> 2
             [] l = "GA" -> 3 [] l = "LS" -> 4 [] l = "G" -> 5 [] l = "BF" -> 6
             [] l = "W" -> 7 [] l = "CH" -> 8 [] l = "SEL" -> 9
             [] l \in {"PG", "CST", "CONN"} -> 10 [] l \in {"BUS", "NET"} -> 12
             [] OTHER -> 11
Leaves == {"BH", "PH", "HM", "RH", "RC", "FL", "RDY", "FN"}

P(a, S) == {<<a, b>> : b \in S}

\* In English: "The pairs each site creates. Today and target differ where
\* an earlier phase removes a pair: the history lock released before the
\* fork nonce cache (intake-fetch), the epoch cache read under the pin and
\* the fetch-held ls reads (intake-fetch-c, header-nonce, rollback)."
\* Literally: "Hist is PH -> FN today, else nothing; Rb is the peer
\* rollback's pairs (state.go:5513-5650, F-C1 publish under CS and RB);
\* SiteE(s) is the pair set of site s."
Hist == IF IsTarget THEN {} ELSE {<<"PH", "FN">>, <<"BH", "PH">>}
LsUnderBF == IF IsTarget THEN {} ELSE {<<"BF", "LS">>}
Rb == P("CS", {"RB", "BUS"}) \cup P("RB", {"GA", "BF", "W", "LS", "CH", "BUS"})
      \cup P("GA", {"BF", "W"}) \cup P("BF", {"W", "CH"}) \cup P("W", {"CH", "LS"})
      \cup LsUnderBF
Hdr == P("CS", {"BF", "BH", "G", "HM", "RH", "RC", "FL", "CST", "CONN", "LS", "NET"})
       \cup {<<"G", "BF">>, <<"G", "CH">>} \cup Hist
       \cup (IF IsTarget THEN {<<"CS", "PH">>, <<"CS", "FN">>}
             ELSE {<<"G", "LS">>, <<"CS", "PH">>})
Reset == P("CS", {"BF", "HM", "RH"}) \cup P("BF", {"BH", "FL", "RDY"})
SiteE(s) ==
    CASE s = "hdr" -> Hdr
      [] s = "rb" -> Rb \cup Reset
      [] s = "sw" -> P("CS", {"BF", "CST", "SEL", "CONN"}) \cup {<<"SEL", "PG">>}
                     \cup P("BF", {"BH"}) \cup LsUnderBF
      [] s = "cc" -> P("CS", {"BF", "CST", "CONN"}) \cup P("BF", {"BH", "PH", "HM", "CH"})
                     \cup Hist
      [] s = "aw" -> P("CS", {"BF", "CST", "CONN", "NET"}) \cup P("BF", {"FL", "RDY"})
      [] s = "rp" -> Hdr \cup {<<"CS", "BF">>}
      [] s = "rs" -> P("CS", {"LS", "BF", "NET", "G"}) \cup Reset \cup {<<"G", "BF">>}
      [] s = "inv" -> P("CS", {"PH", "BH", "RC"}) \cup Reset \cup Hist
      [] s = "hz" -> P("CS", {"BF", "NET", "CONN"})
      [] s = "fk" -> Rb \cup Reset \cup P("CS", {"BF", "G"}) \cup LsUnderBF
      [] s = "ap" -> {<<"AP", "CS">>} \cup Reset
      [] s = "fg" -> Rb \cup P("CS", {"CH"})
      [] s = "nh" -> {<<"NH", "CS">>, <<"NH", "BUS">>} \cup Reset
      [] s = "fl" -> P("CS", {"BF", "CONN"}) \cup P("BF", {"FL"})
      [] s = "bf" -> P("BF", {"BH", "HM", "RH", "RC", "PH", "CH"}) \cup LsUnderBF
      [] OTHER -> {}

\* In English: "Pairs no CS goroutine makes but the other ledgerstate models
\* and the lock audit found: publish (ls -> G write), the pin across fetch
\* and into the selector (F-C4: one way only), recovery holding fetch
\* across the writer (F-R1/F-R2), block apply reading ls under the writer,
\* the chain add under fetch, and intent recovery under the chain barrier
\* (F-R3)."
Known == {<<"LS", "G">>, <<"G", "BF">>, <<"G", "SEL">>, <<"BF", "W">>,
          <<"W", "LS">>, <<"BF", "CH">>, <<"CH", "LS">>, <<"CH", "CH">>}
         \cup LsUnderBF

\* In English: "Target pairs the refactor keeps on purpose (allowances):
\* the network call and the F-C1 publish under intake, the hold's flush
\* under its mutex, the writer reading ls on rollback and apply, and the
\* chain barrier's re-entry (F-R3)."
Allow == {<<"CS", "NET">>, <<"CS", "BUS">>, <<"RB", "BUS">>, <<"NH", "BUS">>,
          <<"W", "LS">>, <<"RB", "LS">>, <<"CH", "CH">>, <<"CH", "LS">>}

-----------------------------------------------------------------------------
NoFl == [admDisc |-> FALSE, dispDisc |-> FALSE, admFlag |-> FALSE,
         actClosed |-> FALSE, freshDup |-> FALSE, submitFull |-> FALSE,
         submitClosed |-> FALSE]

Init ==
    /\ pc = [p \in Procs |-> "idle"]
    /\ arg = [p \in Procs |-> None]
    /\ csh = None
    /\ live = [x \in Peers |-> TRUE]
    /\ done = [x \in Peers |-> FALSE]
    /\ evq = <<>> /\ ccq = <<>> /\ rsq = <<>>
    /\ sess = [x \in Peers |-> FALSE] /\ orb = [x \in Peers |-> FALSE]
    /\ buf = [x \in Peers |-> FALSE] /\ hist = [x \in Peers |-> FALSE]
    /\ mm = [x \in Peers |-> FALSE] /\ rbc = [x \in Peers |-> 0]
    /\ coal = [x \in Peers |-> FALSE] /\ fresh = [x \in Peers |-> FALSE]
    /\ lastAct = None
    /\ q = 0 /\ owner = None /\ sel = None /\ batch = None /\ fc = None
    /\ held = FALSE /\ hph = "none"
    /\ css = "sync"
    /\ n = [ev |-> 0, sw |-> 0, ran |-> {}]
    /\ edges = {}
    /\ fl = NoFl
    /\ ib = [slot |-> None, ph |-> "idle", k |-> 0, stop |-> FALSE,
             fq |-> FALSE]

AddE(s) == IF TrackEdges THEN edges \cup SiteE(s) ELSE edges

\* In English: "The state that a reset ([RS]) clears."
\* Literally: "AfterReset is the tuple of buf, mm, rbc, q, owner, sel,
\* batch and fc after the reset."
ResetBuf == [x \in Peers |-> FALSE]
ResetMm == [x \in Peers |-> FALSE]
ResetRbc == [x \in Peers |-> 0]

\* In English: "Starting a batch on connection y (startQueuedBlockfetch...):
\* records a dispatch made while the hold's discard has run, or for a
\* connection whose close was already processed."
Disp(ff, y) == [ff EXCEPT !.dispDisc = @ \/ hph = "disc",
                          !.actClosed = @ \/ done[y]]

\* In English: "Admitting headers (queue grows): records an admission after
\* the hold's discard, and one with the hold flag up at all."
Adm(ff) == [ff EXCEPT !.admDisc = @ \/ hph = "disc", !.admFlag = @ \/ held]

\* In English: "A resync request for x (requestChainsyncResync 3077): its
\* buffer is dropped, its mismatch count reset, and a coalescing window
\* opened."
Rs(x) == /\ buf' = [buf EXCEPT ![x] = FALSE]
         /\ mm' = [mm EXCEPT ![x] = FALSE]
         /\ coal' = [coal EXCEPT ![x] = TRUE]

\* In English: "p, at "w", takes CS when it is free."
TakeCS(p) ==
    /\ pc[p] = "w" /\ csh = None
    /\ csh' = p /\ pc' = [pc EXCEPT ![p] = "b"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, ib>>

\* In English: "End of a CS section: release CS and go idle."
Rel(p) == /\ csh' = None /\ pc' = [pc EXCEPT ![p] = "idle"]

-----------------------------------------------------------------------------
\* Environment: peers publish events, connections close.

\* In English: "Live connection x's chain-sync client publishes a header,
\* a rollback or a re-intersect (SessionReopened)."
Emit(x, k) ==
    /\ live[x] /\ n.ev < MaxEv /\ Len(evq) < 2
    /\ evq' = Append(evq, [x |-> x, k |-> k])
    /\ n' = [n EXCEPT !.ev = @ + 1]
    /\ UNCHANGED <<pc, arg, csh, live, done, ccq, rsq, sess, orb, buf, hist, mm,
                   rbc, coal, fresh, lastAct, q, owner, sel, batch, fc, held,
                   hph, css, edges, fl, ib>>

\* In English: "Connection x closes: connmanager marks it dead, then the
\* node publishes ledger.conn_closed."
CloseConn(x) ==
    /\ live[x] /\ Cardinality({y \in Peers : ~live[y]}) < MaxClose
    /\ live' = [live EXCEPT ![x] = FALSE]
    /\ ccq' = Append(ccq, x)
    /\ UNCHANGED <<pc, arg, csh, done, evq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, ib>>

-----------------------------------------------------------------------------
\* [S1] the chain-sync subscriber

CsTake ==
    /\ pc["cs"] = "idle" /\ evq # <<>>
    /\ arg' = [arg EXCEPT !["cs"] = Head(evq)]
    /\ evq' = Tail(evq)
    /\ pc' = [pc EXCEPT !["cs"] = "w"]
    /\ UNCHANGED <<csh, live, done, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, ib>>

\* In English: "An event from a connection that is no longer live: its
\* buffer, pipeline ownership, header history and session go (385-398)."
CsClosed(x) ==
    /\ buf' = [buf EXCEPT ![x] = FALSE]
    /\ q' = IF owner = x THEN 0 ELSE q
    /\ owner' = IF owner = x THEN None ELSE owner
    /\ hist' = [hist EXCEPT ![x] = FALSE]
    /\ sess' = [sess EXCEPT ![x] = FALSE] /\ orb' = [orb EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<mm, rbc, coal, fresh, lastAct, sel, batch, fc, css, fl, rsq, ib>>

\* In English: "SessionReopened (400-414): forget the session, clear the
\* coalescing window, drop buffered headers and the mismatch count."
CsReopen(x) ==
    /\ sess' = [sess EXCEPT ![x] = FALSE] /\ orb' = [orb EXCEPT ![x] = FALSE]
    /\ coal' = [coal EXCEPT ![x] = FALSE]
    /\ buf' = [buf EXCEPT ![x] = FALSE] /\ mm' = [mm EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<hist, rbc, fresh, lastAct, q, owner, sel, batch, fc, css, fl, rsq, ib>>

\* In English: "A rollback (438-444, chainsync_opening_rollback.go): before
\* the session's first header it may be deferred (the point is on our
\* chain behind the tip); otherwise the rollback count for (x, point) goes
\* up (recordRollback 3590, at most two remembered); at two, unless the
\* rollback is appliable or on a forged slot, it is skipped: reset and a
\* rollback-loop resync (processChainsyncRollback 40-55). An applied
\* rollback clears the header queue and may move the ledger tip, which
\* publishes LocalLedgerRollback (F-C1, LedgerStateNet)."
CsRollback(x) ==
    \/ /\ ~sess[x] \/ DeferStreaming
       /\ orb' = [orb EXCEPT ![x] = TRUE]
       /\ UNCHANGED <<sess, buf, hist, mm, rbc, coal, fresh, lastAct, q, owner,
                      sel, batch, fc, css, fl, rsq, ib>>
    \/ /\ orb' = [orb EXCEPT ![x] = FALSE]
       /\ LET c == IF rbc[x] < 2 THEN rbc[x] + 1 ELSE 2 IN
          \/ /\ c = 2   \* skipped: loop broken
             /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
             /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None
             /\ fc' = None /\ css' = "sync"
             /\ coal' = [coal EXCEPT ![x] = TRUE]
             /\ UNCHANGED <<sess, hist, fresh, lastAct, fl, rsq, ib>>
          \/ /\ rbc' = [rbc EXCEPT ![x] = c]
             /\ q' = 0 /\ owner' = None /\ css' = "rb"
             /\ \/ rsq' = rsq   \* ledger tip not moved
                \/ /\ Len(rsq) < 1 /\ rsq' = Append(rsq, "L")
             /\ UNCHANGED <<sess, buf, hist, mm, coal, fresh, lastAct, sel, batch,
                            fc, fl, ib>>

\* In English: "A header (445): its session starts (resolveOpening... 144,
\* dropping any deferred rollback), detectConnectionSwitch records the
\* active connection (1682-1735), a fresh-cursor record for x is satisfied,
\* then admission: buffered if another connection owns the pipeline and it
\* does not fit; else queued with x the owner and recorded in x's history;
\* or a mismatch (queue cleared, resync for x). A queued header may start a
\* batch on x."
CsHeader(x) ==
    /\ sess' = [sess EXCEPT ![x] = TRUE]
    /\ orb' = [orb EXCEPT ![x] = FALSE]
    \* The active connection is abstracted to the sender. It is log-only:
    \* no step reads it, only NoResidue, so configs that do not check
    \* NoResidue leave it unset rather than split states on it.
    /\ lastAct' = IF TrackLastAct THEN x ELSE lastAct
    /\ fresh' = [fresh EXCEPT ![x] = FALSE]
    /\ \/ /\ owner \notin {None, x}
          /\ buf' = [buf EXCEPT ![x] = TRUE]
          /\ UNCHANGED <<hist, mm, coal, q, owner, sel, batch, fl, ib>>
       \/ /\ hist' = [hist EXCEPT ![x] = TRUE]
          /\ owner' = x /\ q' = IF q < 2 THEN q + 1 ELSE 2
          /\ \/ /\ UNCHANGED <<sel, batch, ib>> /\ fl' = Adm(fl)
             \/ /\ batch = None
                /\ batch' = x /\ sel' = x /\ fl' = Disp(Adm(fl), x)
          /\ UNCHANGED <<buf, mm, coal, ib>>
       \/ /\ hist' = [hist EXCEPT ![x] = TRUE]
          /\ q' = 0 /\ owner' = None /\ Rs(x)
          /\ UNCHANGED <<sel, batch, fl, ib>>
    /\ UNCHANGED <<rbc, fc, css, rsq, ib>>

CsBody ==
    /\ pc["cs"] = "b"
    /\ LET e == arg["cs"]
           x == e.x
       IN CASE ~live[x] -> CsClosed(x)
            [] e.k = "reopen" -> CsReopen(x)
            [] held -> UNCHANGED <<sess, orb, buf, hist, mm, rbc, coal, fresh,
                                   lastAct, q, owner, sel, batch, fc, css, fl, rsq, ib>>
            [] e.k = "rb" -> CsRollback(x)
            [] OTHER -> CsHeader(x)
    /\ edges' = AddE(IF arg["cs"].k = "rb" THEN "rb" ELSE "hdr")
    \* A header admitted under a pin that later turns stale invalidates
    \* itself from the flush after the unlock [S7].
    /\ \/ Rel("cs")
       \/ /\ arg["cs"].k = "hdr" /\ live[arg["cs"].x] /\ "inv" \notin n.ran
          /\ csh' = None /\ pc' = [pc EXCEPT !["cs"] = "iw"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, held, hph, n, ib>>

\* [S7] invalidateChainsyncHeaderAdmission (4828): drops x's history,
\* resets the pipeline and requests a resync for x.
CsInvWait ==
    /\ pc["cs"] = "iw" /\ csh = None
    /\ csh' = "cs" /\ pc' = [pc EXCEPT !["cs"] = "ib"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, ib>>
CsInv ==
    /\ pc["cs"] = "ib"
    /\ LET x == arg["cs"].x IN
       /\ hist' = [hist EXCEPT ![x] = FALSE]
       /\ buf' = [ResetBuf EXCEPT ![x] = FALSE]
       /\ mm' = ResetMm /\ rbc' = ResetRbc
       /\ coal' = [coal EXCEPT ![x] = TRUE]
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ n' = [n EXCEPT !.ran = @ \cup {"inv"}]
    /\ edges' = AddE("inv")
    /\ Rel("cs")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, fresh, lastAct,
                   held, hph, css, fl, ib>>

-----------------------------------------------------------------------------
\* [S2] chain switch to y

SwStart(y) ==
    /\ pc["sw"] = "idle" /\ n.sw < MaxSw
    /\ arg' = [arg EXCEPT !["sw"] = y] /\ n' = [n EXCEPT !.sw = @ + 1]
    /\ pc' = [pc EXCEPT !["sw"] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, edges, fl, ib>>

\* In English: "Under CS and BF: nothing while held (1410); a target that
\* is not live is replaced by a live active connection, else the switch is
\* ignored (1415-1434); the pipeline is handed to y (1889: a stale owner's
\* fragment dropped and y replayed, or the stale owner released); a peer
\* ahead with nothing queued or buffered gets one fresh-cursor resync,
\* unless one is outstanding for it (2024, markFreshCursorRequestedLocked
\* 2152); otherwise y's buffer is replayed."
SwBody ==
    /\ pc["sw"] = "b"
    /\ \E a \in Peers \cup {None} :
       LET y == IF live[arg["sw"]] THEN arg["sw"] ELSE a IN
       IF held \/ y = None \/ ~live[y]
       THEN /\ UNCHANGED <<buf, mm, coal, fresh, q, owner, sel, fl, arg, ib>>
            /\ pc' = [pc EXCEPT !["sw"] = "idle"]
       ELSE LET drop == owner \notin {None, y} /\ batch = None /\ q > 0 /\ buf[y]
                q1 == IF drop \/ ~live[arg["sw"]] THEN 0 ELSE q
                o1 == IF owner \notin {None, y} THEN None ELSE owner
                rep == buf[y] /\ q1 = 0 /\ o1 = None
            IN /\ sel' = y /\ q' = q1 /\ owner' = o1
               /\ \/ /\ q1 = 0 /\ ~buf[y]   \* peer ahead: fresh cursor
                     /\ fl' = [fl EXCEPT !.freshDup = @ \/ fresh[y]]
                     /\ IF fresh[y] THEN UNCHANGED <<buf, mm, coal, fresh, ib>>
                        ELSE /\ Rs(y) /\ fresh' = [fresh EXCEPT ![y] = TRUE]
                     /\ UNCHANGED arg
                     /\ pc' = [pc EXCEPT !["sw"] = "idle"]
                  \/ /\ UNCHANGED <<buf, mm, coal, fresh, fl, ib>>
                     /\ IF rep /\ pc["rp"] = "idle"
                        THEN /\ arg' = [arg EXCEPT !["rp"] = y]
                             /\ pc' = [pc EXCEPT !["rp"] = "w", !["sw"] = "idle"]
                        ELSE /\ UNCHANGED arg
                             /\ pc' = [pc EXCEPT !["sw"] = "idle"]
    /\ edges' = AddE("sw")
    /\ csh' = None
    /\ UNCHANGED <<live, done, evq, ccq, rsq, sess, orb, hist, rbc, lastAct, batch,
                   fc, held, hph, css, n, ib>>

-----------------------------------------------------------------------------
\* [S3] connection closed

CcTake ==
    /\ pc["cc"] = "idle" /\ ccq # <<>>
    /\ arg' = [arg EXCEPT !["cc"] = Head(ccq)]
    /\ ccq' = Tail(ccq)
    /\ coal' = [coal EXCEPT ![Head(ccq)] = FALSE]   \* 1539, before CS
    /\ pc' = [pc EXCEPT !["cc"] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, rsq, sess, orb, buf, hist, mm, rbc,
                   fresh, lastAct, q, owner, sel, batch, fc, held, hph, css, n,
                   edges, fl, ib>>

\* In English: "Under CS and BF (1551-1604): release x's requests and a
\* batch on x, its fork candidate, its selection, its buffer, history,
\* mismatch count and session; drop the queue if x owned the pipeline."
CcBody ==
    /\ pc["cc"] = "b"
    /\ LET x == arg["cc"] IN
       /\ done' = [done EXCEPT ![x] = TRUE]
       /\ batch' = IF batch = x THEN None ELSE batch
       /\ fc' = IF fc = x THEN None ELSE fc
       /\ sel' = IF sel = x THEN None ELSE sel
       /\ buf' = [buf EXCEPT ![x] = FALSE]
       /\ hist' = [hist EXCEPT ![x] = FALSE]
       /\ mm' = [mm EXCEPT ![x] = FALSE]
       /\ sess' = IF ForgetOnClose THEN [sess EXCEPT ![x] = FALSE] ELSE sess
       /\ orb' = IF ForgetOnClose THEN [orb EXCEPT ![x] = FALSE] ELSE orb
       /\ q' = IF owner = x THEN 0 ELSE q
       /\ owner' = IF owner = x THEN None ELSE owner
    /\ edges' = AddE("cc")
    /\ Rel("cc")
    /\ UNCHANGED <<arg, live, evq, ccq, rsq, rbc, coal, fresh, lastAct, held, hph,
                   css, n, fl, ib>>

-----------------------------------------------------------------------------
\* Once-only CS sections: [S4] await reply, [S8] horizon flush, [S13]
\* flush timer, [S10] Mithril-boundary rejection, [S11] forged sibling.

OnceStart(p) ==
    /\ p \in Once /\ p \notin n.ran /\ pc[p] = "idle"
    /\ \E y \in Peers :
         /\ (p \in {"aw", "hz"} => live[y])   \* published by y's own client
         /\ arg' = [arg EXCEPT ![p] = y]
    /\ n' = [n EXCEPT !.ran = @ \cup {p}]
    /\ pc' = [pc EXCEPT ![p] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, edges, fl, ib>>

\* In English: "Dispatch the queued headers to a live connection when no
\* batch runs: await reply on the active connection y (1619-1650); the
\* horizon flush on the pipeline owner or y (5768-5797); the flush timer on
\* the active connection or the owner (138-170). None checks the hold."
DispBody(p) ==
    /\ pc[p] = "b" /\ p \in {"aw", "hz", "fl"}
    /\ \E a \in Peers \cup {None} :
       LET y == CASE p = "aw" -> IF a = arg[p] THEN arg[p] ELSE None
                  [] p = "hz" -> IF owner # None THEN owner ELSE arg[p]
                  [] OTHER -> IF a # None THEN a ELSE owner
       IN IF y # None /\ live[y] /\ batch = None /\ q > 0
          THEN /\ batch' = y /\ sel' = y /\ fl' = Disp(fl, y)
          ELSE UNCHANGED <<batch, sel, fl, ib>>
    /\ edges' = AddE(p)
    /\ Rel(p)
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, fc, held, hph, css, n, ib>>

\* In English: "[S10] resetChainsyncResyncState and chainsyncState back to
\* syncing (2243-2246); [S11] a rollback to the forged block's parent and
\* the local block added (local_sibling.go:245-252); the queue is dropped."
ApBody ==
    /\ pc["ap"] = "b"
    /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ css' = "sync"
    /\ edges' = AddE("ap")
    /\ Rel("ap")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, held, hph, n, fl, ib>>
FgBody ==
    /\ pc["fg"] = "b"
    /\ q' = 0 /\ owner' = None /\ css' = "rb"
    /\ \/ rsq' = rsq
       \/ /\ Len(rsq) < 1 /\ rsq' = Append(rsq, "L")
    /\ edges' = AddE("fg")
    /\ Rel("fg")
    /\ UNCHANGED <<arg, live, done, evq, ccq, sess, orb, buf, hist, mm, rbc, coal,
                   fresh, lastAct, sel, batch, fc, held, hph, n, fl, ib>>

-----------------------------------------------------------------------------
\* [S5] replay of y's buffer: no hold check, no liveness check; the owner
\* read is F-C2 (LedgerStateNet).

RpBody ==
    /\ pc["rp"] = "b"
    /\ LET y == arg["rp"] IN
       IF owner = None /\ q = 0 /\ buf[y]
       THEN /\ buf' = [buf EXCEPT ![y] = FALSE]
            /\ hist' = [hist EXCEPT ![y] = TRUE]
            /\ owner' = y /\ q' = 1
            /\ fl' = Adm(fl)
       ELSE UNCHANGED <<buf, hist, owner, q, fl, ib>>
    /\ edges' = AddE("rp")
    /\ Rel("rp")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, mm, rbc, coal, fresh,
                   lastAct, sel, batch, fc, held, hph, css, n, ib>>

-----------------------------------------------------------------------------
\* [S6] the resync handler for LocalLedgerRollback: checks the hold before
\* it calls RecoverAfterLocalRollback, which then waits for CS.

RsTake ==
    /\ pc["rs"] = "idle" /\ rsq # <<>>
    /\ rsq' = Tail(rsq)
    /\ pc' = [pc EXCEPT !["rs"] = IF held THEN "idle" ELSE "w"]
    /\ UNCHANGED <<arg, csh, live, done, evq, ccq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, ib>>

\* In English: "Under CS: reset ([RS]), then replay header history of some
\* connection y that has any (recoverPeerHeaderHistoryFromPointLocked 4541)
\* into the queue and start a batch on it (4716-4760). With RecheckHold the
\* hold is checked again under CS first."
RsBody ==
    /\ pc["rs"] = "b"
    /\ IF RecheckHold /\ held
       THEN UNCHANGED <<buf, mm, rbc, q, owner, sel, batch, fc, fl, ib>>
       ELSE /\ mm' = ResetMm /\ rbc' = ResetRbc /\ fc' = None
            /\ buf' = ResetBuf /\ owner' = None
            /\ \/ /\ q' = 0 /\ sel' = None /\ batch' = None /\ UNCHANGED fl
               \/ \E y \in Peers :
                    /\ hist[y]
                    /\ q' = 1 /\ batch' = y /\ sel' = y
                    /\ fl' = Disp(Adm(fl), y)
    /\ edges' = AddE("rs")
    /\ Rel("rs")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, held, hph, css, n, ib>>

-----------------------------------------------------------------------------
\* [S9] fork candidate: the block-fetch side records a candidate for live
\* x and, once its blocks arrived, starts the worker (283), which re-checks
\* only the generation and the chain tip (289-321), not the connection or
\* ls.forkCandidate.

FkStart(x) ==
    /\ ~InboxOn /\ "fk" \in Once /\ "fk" \notin n.ran /\ pc["fk"] = "idle"
    /\ live[x] /\ fc = None
    /\ fc' = x /\ arg' = [arg EXCEPT !["fk"] = x]
    /\ n' = [n EXCEPT !.ran = @ \cup {"fk"}]
    /\ pc' = [pc EXCEPT !["fk"] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, held, hph, css,
                   edges, fl, ib>>

\* In English: "Under CS: roll back to the ancestor, install the candidate,
\* clear rollback and mismatch history (359-361), queue the tail and drain
\* it on x (ensureBlockfetchDrainingQueuedHeaders 7484). On a connection
\* already closed the request fails: the queue is dropped and x gets a
\* resync request (7523-7524), which leaves a coalescing window for x.
\* With the inbox, finishing is the report back (Install, or Drop for a
\* candidate it rejects): it ends the handed-off state, so fetch may
\* fetch the next candidate."
FkBody ==
    /\ pc["fk"] = "b"
    /\ LET x == arg["fk"]
           skip == (CandChecksLive /\ ~live[x]) \/ (RecheckHold /\ held)
       IN IF skip
          THEN UNCHANGED <<buf, mm, rbc, coal, q, owner, sel, batch, fc, css, fl, rsq>>
          ELSE /\ mm' = ResetMm /\ rbc' = ResetRbc /\ fc' = None /\ css' = "rb"
               /\ owner' = None
               /\ \/ rsq' = rsq
                  \/ /\ Len(rsq) < 1 /\ rsq' = Append(rsq, "L")
               /\ IF live[x] /\ batch = None
                  THEN /\ q' = 1 /\ batch' = x /\ sel' = x
                       /\ fl' = Disp(Adm(fl), x)
                       /\ UNCHANGED <<buf, coal>>
                  ELSE /\ q' = 0 /\ UNCHANGED <<sel, batch>>
                       /\ buf' = [buf EXCEPT ![x] = FALSE]
                       /\ coal' = [coal EXCEPT ![x] = TRUE]
                       /\ fl' = [fl EXCEPT !.actClosed = @ \/ done[x],
                                           !.dispDisc = @ \/ hph = "disc"]
    /\ ib' = IF Handoff THEN [ib EXCEPT !.ph = "idle"] ELSE ib
    /\ edges' = AddE("fk")
    /\ Rel("fk")
    /\ UNCHANGED <<arg, live, done, evq, ccq, sess, orb, hist, fresh, lastAct,
                   held, hph, n>>

-----------------------------------------------------------------------------
\* The fork candidate hand-off through the consumer-owned inbox (Inbox #
\* "none"; DESIGN-fetch-queue.md section 23). Two candidates may be fetched
\* in all. fetch's steps here are each one fetch hold; the submit's hold is
\* split at its stopped(ctx) check so the closing step can be placed
\* against it.

Others == <<pc, arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
            rbc, coal, fresh, lastAct, q, owner, sel, batch, held, hph, css,
            n, edges>>

\* In English: "FetchCandidate for live x (fork_candidate.go:85): refused
\* while a candidate is in progress or handed off (at most one runs) and
\* once the queue is closed."
FkFetch(x) ==
    /\ InboxOn /\ ib.ph = "idle" /\ ib.k < 2 /\ ~ib.fq /\ live[x]
    /\ fc' = x
    /\ ib' = [ib EXCEPT !.ph = "fetch", !.k = @ + 1]
    /\ UNCHANGED <<Others, fl>>

\* In English: "The candidate's blocks have arrived (RangeDone): the hold
\* starts with stopped(ctx); a closed queue, or a candidate a close or
\* reset discarded, submits nothing."
FkDone ==
    /\ InboxOn /\ ib.ph = "fetch"
    /\ ib' = [ib EXCEPT !.ph = IF ib.fq \/ fc = None THEN "idle" ELSE "submit"]
    /\ UNCHANGED <<Others, fc, fl>>

\* In English: "Still in that hold: Switcher.Submit. It never blocks; it
\* is made only into an empty slot (SubmitIntoEmpty: a full slot is
\* recorded and the candidate lost). With the handed-off state (Idle()
\* false until the switcher finishes the candidate) fetch submits nothing
\* more; without it (mutation) fetch is free to fetch another at once."
FkSubmit ==
    /\ ib.ph = "submit"
    /\ ib' = [ib EXCEPT !.slot = IF @ = None THEN fc ELSE @,
                        !.ph = IF Handoff /\ fc # None THEN "handed" ELSE "idle"]
    /\ fl' = [fl EXCEPT !.submitFull = @ \/ (fc # None /\ ib.slot # None),
                        !.submitClosed = @ \/ ib.fq]
    /\ UNCHANGED <<Others, fc>>

\* In English: "The switcher's Next(ctx) step receives the candidate from
\* its unexported slot and goes for CS [S9]."
FkRecv ==
    /\ InboxOn /\ pc["fk"] = "idle" /\ ib.slot # None
    /\ arg' = [arg EXCEPT !["fk"] = ib.slot]
    /\ ib' = [ib EXCEPT !.slot = None]
    /\ pc' = [pc EXCEPT !["fk"] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
                   rbc, coal, fresh, lastAct, q, owner, sel, batch, held, hph,
                   css, n, edges, fc, fl>>

\* In English: "Shutdown: the ledger cancels the context both Next loops
\* share; fetch.Queue's step that observes it sets closed under the fetch
\* lock, so it waits for a Submit's hold to end (with Inbox = "unlocked",
\* a mutation, it does not); the switcher's Next returns ErrClosed (a
\* select with the slot, so either may win) and the ledger's group joins
\* both loops. The slot is never closed."
FkCancel ==
    /\ InboxOn /\ ~ib.stop
    /\ ib' = [ib EXCEPT !.stop = TRUE]
    /\ UNCHANGED <<Others, fc, fl>>
FqExit ==
    /\ ib.stop /\ ~ib.fq /\ (Inbox = "unlocked" \/ ib.ph # "submit")
    /\ ib' = [ib EXCEPT !.fq = TRUE]
    /\ UNCHANGED <<Others, fc, fl>>
FkExit ==
    /\ InboxOn /\ pc["fk"] = "idle" /\ ib.stop
    /\ pc' = [pc EXCEPT !["fk"] = "exit"]
    /\ UNCHANGED <<arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
                   rbc, coal, fresh, lastAct, q, owner, sel, batch, held, hph,
                   css, n, edges, fc, fl, ib>>

-----------------------------------------------------------------------------
\* [S12] the Mithril coordinator's network-ingest hold

\* In English: "HoldNetworkIngest sets the flag (71) before it waits for
\* CS (146); the release waits for CS and clears it there (116)."
NhFlag ==
    /\ "nh" \in Once /\ "nh" \notin n.ran /\ pc["nh"] = "idle"
    /\ held' = TRUE /\ hph' = "flag"
    /\ n' = [n EXCEPT !.ran = @ \cup {"nh"}]
    /\ pc' = [pc EXCEPT !["nh"] = "w"]
    /\ UNCHANGED <<arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
                   rbc, coal, fresh, lastAct, q, owner, sel, batch, fc, css,
                   edges, fl, ib>>
NhDiscard ==
    /\ pc["nh"] = "b"
    /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ hph' = "disc"
    /\ edges' = AddE("nh")
    /\ csh' = None /\ pc' = [pc EXCEPT !["nh"] = "rw"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, held, css, n, fl, ib>>
NhRelWait ==
    /\ pc["nh"] = "rw" /\ csh = None
    /\ csh' = "nh" /\ pc' = [pc EXCEPT !["nh"] = "rb"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, ib>>
NhRelease ==
    /\ pc["nh"] = "rb"
    /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ held' = FALSE /\ hph' = "none" /\ css' = "sync"
    /\ Rel("nh")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, n, edges, fl, ib>>

-----------------------------------------------------------------------------
\* [BF] the block-fetch subscriber, without CS: a batch ends (BatchDone or
\* teardown), then a replay of a buffered connection, a resync request for
\* the batch's connection, or a continuation that keeps the queue.

BfDone ==
    /\ batch # None
    /\ LET x == batch IN
       /\ batch' = None
       /\ \/ /\ q' = 0 /\ owner' = None
             /\ \E y \in Peers :
                  /\ buf[y] /\ pc["rp"] = "idle"
                  /\ arg' = [arg EXCEPT !["rp"] = y]
                  /\ pc' = [pc EXCEPT !["rp"] = "w"]
             /\ UNCHANGED <<buf, mm, coal, ib>>
          \/ /\ q' = 0 /\ owner' = None /\ Rs(x)
             /\ UNCHANGED <<pc, arg, ib>>
          \/ /\ UNCHANGED <<q, owner, buf, mm, coal, pc, arg, ib>>
    /\ edges' = AddE("bf")
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, hist, rbc, fresh,
                   lastAct, sel, fc, held, hph, css, n, fl, ib>>

-----------------------------------------------------------------------------
Bodies ==
    \/ CsBody \/ CsInvWait \/ CsInv \/ SwBody \/ CcBody \/ RpBody \/ RsBody
    \/ FkBody \/ NhDiscard \/ NhRelWait \/ NhRelease \/ ApBody \/ FgBody
    \/ \E p \in {"aw", "hz", "fl"} : DispBody(p)

\* In English: "Every goroutine is idle (or the fork worker has exited):
\* only then may nothing happen, so TLC still reports a goroutine stuck
\* anywhere else as a deadlock."
Quiet == \A p \in Procs : pc[p] \in {"idle", "exit"}

Next ==
    \/ \E p \in Procs : TakeCS(p)
    \/ Bodies
    \/ CsTake \/ CcTake \/ RsTake \/ NhFlag \/ BfDone
    \/ FkDone \/ FkSubmit \/ FkRecv \/ FkCancel \/ FqExit \/ FkExit
    \/ \E y \in Peers : SwStart(y) \/ FkStart(y) \/ FkFetch(y)
    \/ \E p \in {"aw", "hz", "fl", "ap", "fg"} : OnceStart(p)
    \/ \E x \in Peers : \/ CloseConn(x)
                        \/ \E k \in {"hdr", "rb", "reopen"} : Emit(x, k)
    \/ (Quiet /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* Properties

TypeOK ==
    /\ csh \in Procs \cup {None}
    /\ q \in 0..2
    /\ \A x \in Peers : rbc[x] \in 0..2
    /\ owner \in Peers \cup {None} /\ batch \in Peers \cup {None}

\* In English: "I2: a connection never has both a header session and a
\* deferred opening rollback: an opening rollback is deferred only before
\* the session's first header, and that header settles it."
SessionExclusive == \A x \in Peers : ~(sess[x] /\ orb[x])

\* In English: "I3: once its close was handled, a connection has no
\* session, deferred rollback, buffered headers, header history, mismatch
\* count, selection, running batch, fork candidate or pipeline ownership."
ClosedClean ==
    \A x \in Peers : done[x] =>
        /\ ~sess[x] /\ ~orb[x] /\ ~buf[x] /\ ~hist[x] /\ ~mm[x]
        /\ owner # x /\ sel # x /\ batch # x /\ fc # x

\* In English: "Probe: nothing at all remains of a closed connection. Fails
\* today by design: the coalescing window can be reopened after S3's early
\* clear, lastActiveConnId keeps naming it (log only), its rollback counts
\* age out by time, fresh-cursor records are kept by remote address."
NoResidue ==
    \A x \in Peers : done[x] => ~coal[x] /\ lastAct # x /\ rbc[x] = 0 /\ ~fresh[x]

\* In English: "No goroutine acts for a connection after its close was
\* handled (no batch start, no resync request) [F-C8]."
NoActionAfterClose == ~fl.actClosed

\* In English: "I5: while network ingest is held and its discard has run,
\* no header is admitted and no batch starts [F-C7]."
HoldDrains == ~fl.admDisc /\ ~fl.dispDisc

\* In English: "Probe: no header is admitted while the hold flag is up.
\* This is the check.Pre(!NetworkIngestHeld()) the audit proposed for
\* header admission; it fails on a legal path (the replay goroutine, and
\* any admission between the flag and the discard)."
NoAdmitWhileFlagged == ~fl.admFlag

\* In English: "I9: a fresh-cursor resync is never requested again for a
\* peer whose earlier request has not been answered by a header."
FreshOnce == ~fl.freshDup

\* In English: "Switcher.Submit is only ever made into an empty slot:
\* the check.Pre in Submit never fires."
SubmitIntoEmpty == ~fl.submitFull

\* In English: "No candidate is submitted after fetch.Queue's closing step set
\* closed."
NoSubmitAfterClosed == ~fl.submitClosed

\* In English: "The order graph: today CS, RB, NH and AP are on no cycle of
\* this module's pairs joined with the known ones (the known cycle among
\* LS, G, BF, W and CH is F-N1/F-R1..R3); in the target every pair not
\* allowed goes outward-in by rank, no leaf wraps a lock, and no lock is
\* held across a blocking call-out except the allowances."
RECURSIVE TC(_)
TC(R) == LET R2 == R \cup UNION {{<<a[1], b[2]>> : b \in {e \in R : e[1] = a[2]}} : a \in R}
         IN IF R2 = R THEN R ELSE TC(R2)

\* The pairs are fixed per site, so the order rule is checked once over the
\* pairs of every site (a constant TLC evaluates at start-up); the
\* invariant also checks that each step records only pairs of that set.
\* Each site's action is reachable in the other configs.
Sites == {"hdr", "rb", "sw", "cc", "aw", "rp", "rs", "inv", "hz", "fk", "ap", "fg",
          "nh", "fl", "bf"}
AllPairs == UNION {SiteE(s) : s \in Sites}
OrderOK ==
    IF IsTarget
    THEN \A e \in AllPairs \ Allow :
            /\ Rank(e[1]) < Rank(e[2])
            /\ e[1] \notin Leaves
    ELSE \A e \in TC(AllPairs \cup Known) :
            e[1] = e[2] => e[1] \notin {"CS", "RB", "NH", "AP"}
LockOrder == OrderOK /\ edges \subseteq AllPairs

Sym == Permutations(Peers)
=============================================================================
