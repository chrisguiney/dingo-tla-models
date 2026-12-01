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
(* Fork candidate hand-off as a pull (M5; DESIGN-fetch-queue.md 29.4,    *)
(* DESIGN-intake.md 29 and 47.4), with Fork # "none": the candidate is a  *)
(* fetch variable with three phases, none, requested and fetched, all     *)
(* under the fetch lock. FetchCandidate is accepted only in none; the     *)
(* range's terminal event moves requested to fetched (complete) or none   *)
(* (incomplete, failed or timed out); fork.Switcher's Next takes it with  *)
(* fetch.TakeCandidate, which sets the phase back to none at the take as  *)
(* fork_candidate.go:226 does today, and then runs [S9] (Pipeline's       *)
(* SwitchFork) under CS. One Switcher, so two candidates are never        *)
(* validated at once. The two unlocked generation reads before CS         *)
(* (fork_candidate.go:260, 279) are dropped (decision R3); the tip check  *)
(* under CS and the rollback guard under RB (297: tip and generation)     *)
(* stay. The Switcher's wait and its close are LedgerStateNet's subject   *)
(* ([Q4]). Today (Fork = "none") the queue spawns a goroutine per         *)
(* finished candidate (fork_candidate.go:245, 283) and the model does not *)
(* track the generation.                                                  *)
(*                                                                         *)
(* The code (dingo ledgerstate-refactor c86ed268f) is Fork = "slots":     *)
(* option (ii) of LedgerStateForkCandidates. A request is always accepted *)
(* into the requested slot (replacing, and so discarding, one in flight;  *)
(* fork_candidate.go:112-129; the same-tip no-op and the tail change no   *)
(* state here); the terminal event appends a complete candidate to a FIFO *)
(* of fetched ones (batches/take.go:99-107); a reset or a close discards  *)
(* the requested slot only (batches/forget.go:143-163); the fork loop     *)
(* takes the oldest and switches it on an errgroup goroutine of its own   *)
(* (fork_switch.go:103-129), so two switches validate at once and         *)
(* serialise only at CS, which the switch holds from its tip check to the *)
(* end of its install (switchForkCandidate, fork_candidate.go:250-334).   *)
(* Two candidates are requested in all, so two switch goroutines (fk,     *)
(* fk2) cover every overlap.                                              *)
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
    Fork              \* "none": a goroutine per candidate (base); "pull":
                      \* fetch.TakeCandidate and one fork.Switcher (M5);
                      \* "slots": the code, a FIFO of fetched candidates and
                      \* a switch goroutine per taken one (header);
                      \* mutations of "pull": "overwrite" (FetchCandidate
                      \* accepted while a fetched candidate waits),
                      \* "twotakers" (two Switcher loops), "guardnogen" (the
                      \* rollback guard re-checks the tip, not the
                      \* generation)

None == "none"
IsTarget == Mode = "target"
Pull == Fork # "none"
Slots == Fork = "slots"
GuardGen == Fork # "guardnogen"

\* In English: "The goroutines: the chain-sync, chain-switch,
\* connection-closed and await-reply subscribers; the replay goroutine; the
\* resync handler; the fork-candidate worker; the Mithril coordinator
\* (hold); the flush timer callback; the gouroboros client in the horizon
\* wait; the apply loop at the Mithril boundary; the forge loop. With
\* Fork = "twotakers" a second Switcher loop, fk2."
\* Literally: "Procs is the set of those twelve names and Takers, the
\* Switcher loops."
Takers == IF Fork \in {"twotakers", "slots"} THEN {"fk", "fk2"} ELSE {"fk"}
Procs == {"cs", "sw", "cc", "aw", "rp", "rs", "fk", "nh", "fl", "hz", "ap", "fg"}
         \cup Takers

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
    cand                 \* the pulled candidate (Fork # "none"): its phase in
                       \* fetch, how stale it is, candidates requested, how
                       \* stale each Switcher's taken candidate is, and
                       \* ("slots") the fetched FIFO: connection, staleness

vars == <<pc, arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
          rbc, coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph, css,
          n, edges, fl, cand>>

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
         actClosed |-> FALSE, freshDup |-> FALSE, staleSw |-> FALSE]

Init ==
    /\ pc = [p \in Procs |-> "idle"]
    \* cs's scratch is an event record from its first take on; it starts as
    \* one too, so liveness checking never compares a string with a record.
    /\ arg = [p \in Procs |-> IF p = "cs" THEN [x |-> None, k |-> None] ELSE None]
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
    /\ cand = [ph |-> "none", st |-> "ok", k |-> 0, ts |-> [p \in Takers |-> "ok"],
               fe |-> <<>>]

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

\* In English: "How stale a candidate is against the ledger it was
\* requested at: "ok"; "gen", the snapshot generation moved with the tip
\* point unchanged (an epoch transition, or a rollback re-applied to the
\* same point); "tip", the tip moved (the generation with it)."
Worse(a, b) == IF "tip" \in {a, b} THEN "tip"
               ELSE IF "gen" \in {a, b} THEN "gen" ELSE "ok"

\* In English: "The ledger moved (s is "gen" or "tip"): the candidate in
\* fetch, if any, and every taken one not yet switched to are that stale.
\* A no-op unless Fork # "none", so today's configs keep their states."
Moved(cv, s) ==
    IF ~Pull THEN cv
    ELSE [cv EXCEPT !.st = IF cv.ph = "none" THEN "ok" ELSE Worse(@, s),
                    !.ts = [p \in Takers |->
                              IF pc[p] \in {"w", "b"} THEN Worse(@[p], s) ELSE @[p]],
                    !.fe = [i \in DOMAIN cv.fe |->
                              [cv.fe[i] EXCEPT !.st = Worse(@, s)]]]

\* In English: "A reset or the candidate's connection closing discards the
\* candidate in fetch (ls.fetch.Fork = nil today): the phase is none. A
\* taken candidate is not in fetch and is not touched; with "slots" no
\* fetched one is either (DiscardCandidate drops the requested slot)."
Discard(cv) == IF ~Pull THEN cv ELSE [cv EXCEPT !.ph = "none", !.st = "ok"]

\* In English: "p, at "w", takes CS when it is free."
TakeCS(p) ==
    /\ pc[p] = "w" /\ csh = None
    /\ csh' = p /\ pc' = [pc EXCEPT ![p] = "b"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, cand>>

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
                   hph, css, edges, fl, cand>>

\* In English: "Connection x closes: connmanager marks it dead, then the
\* node publishes ledger.conn_closed."
CloseConn(x) ==
    /\ live[x] /\ Cardinality({y \in Peers : ~live[y]}) < MaxClose
    /\ live' = [live EXCEPT ![x] = FALSE]
    /\ ccq' = Append(ccq, x)
    /\ UNCHANGED <<pc, arg, csh, done, evq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, cand>>

-----------------------------------------------------------------------------
\* [S1] the chain-sync subscriber

CsTake ==
    /\ pc["cs"] = "idle" /\ evq # <<>>
    /\ arg' = [arg EXCEPT !["cs"] = Head(evq)]
    /\ evq' = Tail(evq)
    /\ pc' = [pc EXCEPT !["cs"] = "w"]
    /\ UNCHANGED <<csh, live, done, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, cand>>

\* In English: "An event from a connection that is no longer live: its
\* buffer, pipeline ownership, header history and session go (385-398)."
CsClosed(x) ==
    /\ buf' = [buf EXCEPT ![x] = FALSE]
    /\ q' = IF owner = x THEN 0 ELSE q
    /\ owner' = IF owner = x THEN None ELSE owner
    /\ hist' = [hist EXCEPT ![x] = FALSE]
    /\ sess' = [sess EXCEPT ![x] = FALSE] /\ orb' = [orb EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<mm, rbc, coal, fresh, lastAct, sel, batch, fc, css, fl, rsq, cand>>

\* In English: "SessionReopened (400-414): forget the session, clear the
\* coalescing window, drop buffered headers and the mismatch count."
CsReopen(x) ==
    /\ sess' = [sess EXCEPT ![x] = FALSE] /\ orb' = [orb EXCEPT ![x] = FALSE]
    /\ coal' = [coal EXCEPT ![x] = FALSE]
    /\ buf' = [buf EXCEPT ![x] = FALSE] /\ mm' = [mm EXCEPT ![x] = FALSE]
    /\ UNCHANGED <<hist, rbc, fresh, lastAct, q, owner, sel, batch, fc, css, fl, rsq, cand>>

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
                      sel, batch, fc, css, fl, rsq, cand>>
    \/ /\ orb' = [orb EXCEPT ![x] = FALSE]
       /\ LET c == IF rbc[x] < 2 THEN rbc[x] + 1 ELSE 2 IN
          \/ /\ c = 2   \* skipped: loop broken
             /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
             /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None
             /\ fc' = None /\ css' = "sync"
             /\ coal' = [coal EXCEPT ![x] = TRUE]
             /\ cand' = Discard(cand)
             /\ UNCHANGED <<sess, hist, fresh, lastAct, fl, rsq>>
          \/ /\ rbc' = [rbc EXCEPT ![x] = c]
             /\ q' = 0 /\ owner' = None /\ css' = "rb"
             /\ \/ rsq' = rsq /\ UNCHANGED cand   \* ledger tip not moved
                \/ /\ Len(rsq) < 1 /\ rsq' = Append(rsq, "L")
                   /\ cand' = Moved(cand, "tip")
             /\ UNCHANGED <<sess, buf, hist, mm, coal, fresh, lastAct, sel, batch,
                            fc, fl>>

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
          /\ UNCHANGED <<hist, mm, coal, q, owner, sel, batch, fl, cand>>
       \/ /\ hist' = [hist EXCEPT ![x] = TRUE]
          /\ owner' = x /\ q' = IF q < 2 THEN q + 1 ELSE 2
          /\ \/ /\ UNCHANGED <<sel, batch, cand>> /\ fl' = Adm(fl)
             \/ /\ batch = None
                /\ batch' = x /\ sel' = x /\ fl' = Disp(Adm(fl), x)
          /\ UNCHANGED <<buf, mm, coal, cand>>
       \/ /\ hist' = [hist EXCEPT ![x] = TRUE]
          /\ q' = 0 /\ owner' = None /\ Rs(x)
          /\ UNCHANGED <<sel, batch, fl, cand>>
    /\ UNCHANGED <<rbc, fc, css, rsq, cand>>

CsBody ==
    /\ pc["cs"] = "b"
    /\ LET e == arg["cs"]
           x == e.x
       IN CASE ~live[x] -> CsClosed(x)
            [] e.k = "reopen" -> CsReopen(x)
            [] held -> UNCHANGED <<sess, orb, buf, hist, mm, rbc, coal, fresh,
                                   lastAct, q, owner, sel, batch, fc, css, fl, rsq, cand>>
            [] e.k = "rb" -> CsRollback(x)
            [] OTHER -> CsHeader(x)
    /\ edges' = AddE(IF arg["cs"].k = "rb" THEN "rb" ELSE "hdr")
    \* A header admitted under a pin that later turns stale invalidates
    \* itself from the flush after the unlock [S7].
    /\ \/ Rel("cs")
       \/ /\ arg["cs"].k = "hdr" /\ live[arg["cs"].x] /\ "inv" \notin n.ran
          /\ csh' = None /\ pc' = [pc EXCEPT !["cs"] = "iw"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, held, hph, n>>

\* [S7] invalidateChainsyncHeaderAdmission (4828): drops x's history,
\* resets the pipeline and requests a resync for x.
CsInvWait ==
    /\ pc["cs"] = "iw" /\ csh = None
    /\ csh' = "cs" /\ pc' = [pc EXCEPT !["cs"] = "cand"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, cand>>
CsInv ==
    /\ pc["cs"] = "cand"
    /\ LET x == arg["cs"].x IN
       /\ hist' = [hist EXCEPT ![x] = FALSE]
       /\ buf' = [ResetBuf EXCEPT ![x] = FALSE]
       /\ mm' = ResetMm /\ rbc' = ResetRbc
       /\ coal' = [coal EXCEPT ![x] = TRUE]
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ cand' = Discard(cand)
    /\ n' = [n EXCEPT !.ran = @ \cup {"inv"}]
    /\ edges' = AddE("inv")
    /\ Rel("cs")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, fresh, lastAct,
                   held, hph, css, fl>>

-----------------------------------------------------------------------------
\* [S2] chain switch to y

SwStart(y) ==
    /\ pc["sw"] = "idle" /\ n.sw < MaxSw
    /\ arg' = [arg EXCEPT !["sw"] = y] /\ n' = [n EXCEPT !.sw = @ + 1]
    /\ pc' = [pc EXCEPT !["sw"] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, edges, fl, cand>>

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
       THEN /\ UNCHANGED <<buf, mm, coal, fresh, q, owner, sel, fl, arg, cand>>
            /\ pc' = [pc EXCEPT !["sw"] = "idle"]
       ELSE LET drop == owner \notin {None, y} /\ batch = None /\ q > 0 /\ buf[y]
                q1 == IF drop \/ ~live[arg["sw"]] THEN 0 ELSE q
                o1 == IF owner \notin {None, y} THEN None ELSE owner
                rep == buf[y] /\ q1 = 0 /\ o1 = None
            IN /\ sel' = y /\ q' = q1 /\ owner' = o1
               /\ \/ /\ q1 = 0 /\ ~buf[y]   \* peer ahead: fresh cursor
                     /\ fl' = [fl EXCEPT !.freshDup = @ \/ fresh[y]]
                     /\ IF fresh[y] THEN UNCHANGED <<buf, mm, coal, fresh, cand>>
                        ELSE /\ Rs(y) /\ fresh' = [fresh EXCEPT ![y] = TRUE]
                     /\ UNCHANGED arg
                     /\ pc' = [pc EXCEPT !["sw"] = "idle"]
                  \/ /\ UNCHANGED <<buf, mm, coal, fresh, fl, cand>>
                     /\ IF rep /\ pc["rp"] = "idle"
                        THEN /\ arg' = [arg EXCEPT !["rp"] = y]
                             /\ pc' = [pc EXCEPT !["rp"] = "w", !["sw"] = "idle"]
                        ELSE /\ UNCHANGED arg
                             /\ pc' = [pc EXCEPT !["sw"] = "idle"]
    /\ edges' = AddE("sw")
    /\ csh' = None
    /\ UNCHANGED <<live, done, evq, ccq, rsq, sess, orb, hist, rbc, lastAct, batch,
                   fc, held, hph, css, n, cand>>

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
                   edges, fl, cand>>

\* In English: "Under CS and BF (1551-1604): release x's requests and a
\* batch on x, its fork candidate, its selection, its buffer, history,
\* mismatch count and session; drop the queue if x owned the pipeline."
CcBody ==
    /\ pc["cc"] = "b"
    /\ LET x == arg["cc"] IN
       /\ done' = [done EXCEPT ![x] = TRUE]
       /\ batch' = IF batch = x THEN None ELSE batch
       /\ fc' = IF fc = x THEN None ELSE fc
       /\ cand' = IF fc = x THEN Discard(cand) ELSE cand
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
                   css, n, fl>>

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
                   css, edges, fl, cand>>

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
          ELSE UNCHANGED <<batch, sel, fl, cand>>
    /\ edges' = AddE(p)
    /\ Rel(p)
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, fc, held, hph, css, n, cand>>

\* In English: "[S10] resetChainsyncResyncState and chainsyncState back to
\* syncing (2243-2246); [S11] a rollback to the forged block's parent and
\* the local block added (local_sibling.go:245-252); the queue is dropped."
ApBody ==
    /\ pc["ap"] = "b"
    /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ cand' = Discard(cand)
    /\ css' = "sync"
    /\ edges' = AddE("ap")
    /\ Rel("ap")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, held, hph, n, fl>>
FgBody ==
    /\ pc["fg"] = "b"
    /\ q' = 0 /\ owner' = None /\ css' = "rb"
    /\ \/ rsq' = rsq
       \/ /\ Len(rsq) < 1 /\ rsq' = Append(rsq, "L")
    /\ cand' = Moved(cand, "tip")   \* the tip is now the local block
    /\ edges' = AddE("fg")
    /\ Rel("fg")
    /\ UNCHANGED <<arg, live, done, evq, ccq, sess, orb, buf, hist, mm, rbc, coal,
                   fresh, lastAct, sel, batch, fc, held, hph, n, fl>>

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
       ELSE UNCHANGED <<buf, hist, owner, q, fl, cand>>
    /\ edges' = AddE("rp")
    /\ Rel("rp")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, mm, rbc, coal, fresh,
                   lastAct, sel, batch, fc, held, hph, css, n, cand>>

-----------------------------------------------------------------------------
\* [S6] the resync handler for LocalLedgerRollback: checks the hold before
\* it calls RecoverAfterLocalRollback, which then waits for CS.

RsTake ==
    /\ pc["rs"] = "idle" /\ rsq # <<>>
    /\ rsq' = Tail(rsq)
    /\ pc' = [pc EXCEPT !["rs"] = IF held THEN "idle" ELSE "w"]
    /\ UNCHANGED <<arg, csh, live, done, evq, ccq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, cand>>

\* In English: "Under CS: reset ([RS]), then replay header history of some
\* connection y that has any (recoverPeerHeaderHistoryFromPointLocked 4541)
\* into the queue and start a batch on it (4716-4760). With RecheckHold the
\* hold is checked again under CS first."
RsBody ==
    /\ pc["rs"] = "b"
    /\ IF RecheckHold /\ held
       THEN UNCHANGED <<buf, mm, rbc, q, owner, sel, batch, fc, fl, cand>>
       ELSE /\ mm' = ResetMm /\ rbc' = ResetRbc /\ fc' = None
            /\ cand' = Discard(cand)
            /\ buf' = ResetBuf /\ owner' = None
            /\ \/ /\ q' = 0 /\ sel' = None /\ batch' = None /\ UNCHANGED fl
               \/ \E y \in Peers :
                    /\ hist[y]
                    /\ q' = 1 /\ batch' = y /\ sel' = y
                    /\ fl' = Disp(Adm(fl), y)
    /\ edges' = AddE("rs")
    /\ Rel("rs")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, held, hph, css, n>>

-----------------------------------------------------------------------------
\* [S9] fork candidate. Today (Fork = "none") the block-fetch side records
\* a candidate for live x and, once its blocks arrived, starts the worker
\* (283), which re-checks only the generation and the chain tip (289-321),
\* not the connection or ls.forkCandidate. With the pull the Switcher loop
\* p takes it (TkTake below) and runs the same body.

FkStart(x) ==
    /\ ~Pull /\ "fk" \in Once /\ "fk" \notin n.ran /\ pc["fk"] = "idle"
    /\ live[x] /\ fc = None
    /\ fc' = x /\ arg' = [arg EXCEPT !["fk"] = x]
    /\ n' = [n EXCEPT !.ran = @ \cup {"fk"}]
    /\ pc' = [pc EXCEPT !["fk"] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, held, hph, css,
                   edges, fl, cand>>

\* In English: "Under CS: roll back to the ancestor, install the candidate,
\* clear rollback and mismatch history (359-361), queue the tail and drain
\* it on x (ensureBlockfetchDrainingQueuedHeaders 7484). On a connection
\* already closed the request fails: the queue is dropped and x gets a
\* resync request (7523-7524), which leaves a coalescing window for x.
\* With the pull, a candidate the ledger moved past is dropped first: the
\* tip check under CS and the rollback guard under RB catch a moved tip,
\* only the guard's generation re-check catches a moved generation (the
\* tip, the guard and the switch are one CS step here, so the window
\* between them is not modelled). The switch moves the tip, and its reset
\* discards any candidate requested since the take."
\* Literally: "FkBody(p): p holds CS at "b"; x is its candidate; it is
\* skipped by the fixes or, with the pull, when stale; otherwise the
\* switch, recording a switch to a stale candidate."
FkBody(p) ==
    /\ pc[p] = "b"
    /\ LET x == arg[p]
           ts == cand.ts[p]
           stale == ts = "tip" \/ (GuardGen /\ ts = "gen")
           skip == (CandChecksLive /\ ~live[x]) \/ (RecheckHold /\ held) \/ stale
           f0 == [fl EXCEPT !.staleSw = @ \/ ts # "ok"]
       IN IF skip
          THEN /\ UNCHANGED <<buf, mm, rbc, coal, q, owner, sel, batch, fc, css, fl, rsq>>
               /\ cand' = [cand EXCEPT !.ts[p] = "ok"]
          ELSE /\ mm' = ResetMm /\ rbc' = ResetRbc /\ fc' = None /\ css' = "rb"
               /\ owner' = None
               /\ cand' = [Moved(Discard(cand), "tip") EXCEPT !.ts[p] = "ok"]
               /\ \/ rsq' = rsq
                  \/ /\ Len(rsq) < 1 /\ rsq' = Append(rsq, "L")
               /\ IF live[x] /\ batch = None
                  THEN /\ q' = 1 /\ batch' = x /\ sel' = x
                       /\ fl' = Disp(Adm(f0), x)
                       /\ UNCHANGED <<buf, coal>>
                  ELSE /\ q' = 0 /\ UNCHANGED <<sel, batch>>
                       /\ buf' = [buf EXCEPT ![x] = FALSE]
                       /\ coal' = [coal EXCEPT ![x] = TRUE]
                       /\ fl' = [f0 EXCEPT !.actClosed = @ \/ done[x],
                                           !.dispDisc = @ \/ hph = "disc"]
    /\ arg' = IF Pull THEN [arg EXCEPT ![p] = None] ELSE arg
    /\ edges' = AddE("fk")
    /\ Rel(p)
    /\ UNCHANGED <<live, done, evq, ccq, sess, orb, hist, fresh, lastAct,
                   held, hph, n>>

-----------------------------------------------------------------------------
\* The pull (Fork # "none"; DESIGN-fetch-queue.md 29.4). Each fetch step
\* is one fetch hold. Two candidates may be requested in all. The
\* Switcher's wait in TakeCandidate, and its wake at close, are
\* LedgerStateNet's ([Q4]); here a take is enabled once a candidate is
\* fetched.

Others == <<pc, arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm,
            rbc, coal, fresh, lastAct, q, owner, sel, batch, held, hph, css,
            n, edges>>

\* In English: "FetchCandidate for live x (fork_candidate.go:85, from the
\* header site under CS): accepted only while the phase is none, which
\* moves to requested. With "overwrite" (mutation) it is also accepted
\* while a fetched candidate waits, which loses that one."
FkFetch(x) ==
    /\ Pull /\ cand.k < 2 /\ live[x]
    /\ \/ cand.ph = "none"
       \/ Fork = "overwrite" /\ cand.ph = "fetched"
       \/ Slots
    /\ fc' = x
    /\ cand' = [cand EXCEPT !.ph = "req", !.st = "ok", !.k = @ + 1]
    /\ UNCHANGED <<Others, fl>>

\* In English: "The candidate range's terminal event (RangeDone): complete
\* and without error, the phase becomes fetched and candidateFetched is
\* broadcast; incomplete, failed or timed out, it goes straight back to
\* none (fork_candidate.go:227-243; the candidate timer is stopped at the
\* terminal event, 223-225, so a fetched candidate has no timeout)."
FkDone ==
    /\ Pull /\ cand.ph = "req"
    /\ \/ /\ ~Slots
          /\ cand' = [cand EXCEPT !.ph = "fetched"]
          /\ UNCHANGED fc
       \/ /\ Slots
          /\ cand' = [cand EXCEPT !.ph = "none", !.st = "ok",
                                  !.fe = Append(@, [x |-> fc, st |-> cand.st])]
          /\ fc' = None
       \/ /\ cand' = Discard(cand)
          /\ fc' = None
    /\ UNCHANGED <<Others, fl>>

\* In English: "Switcher.Next: TakeCandidate returns the fetched candidate
\* and the phase is none again (fork_candidate.go:226); the Switcher then
\* validates it with no lock held (not modelled: it reads nothing here)
\* and goes for CS, Pipeline.SwitchFork [S9]. No generation is read before
\* CS (decision R3)."
TkTake(p) ==
    /\ Pull /\ pc[p] = "idle"
    /\ \/ /\ ~Slots /\ cand.ph = "fetched"
          /\ arg' = [arg EXCEPT ![p] = fc]
          /\ fc' = None
          /\ cand' = [cand EXCEPT !.ph = "none", !.st = "ok", !.ts[p] = cand.st]
       \/ /\ Slots /\ cand.fe # <<>>
          /\ arg' = [arg EXCEPT ![p] = Head(cand.fe).x]
          /\ cand' = [cand EXCEPT !.fe = Tail(@), !.ts[p] = Head(cand.fe).st]
          /\ UNCHANGED fc
    /\ pc' = [pc EXCEPT ![p] = "w"]
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, held, hph, css,
                   n, edges, fl>>

\* In English: "The ledger publishes a new snapshot generation with the tip
\* point unchanged (an epoch transition, or a rollback re-applied to the
\* same point; the apply loop, no CS). Once, and only while a candidate is
\* in fetch or taken."
GenMove ==
    /\ Pull /\ "gen" \notin n.ran
    /\ cand.ph # "none" \/ cand.fe # <<>> \/ \E p \in Takers : pc[p] \in {"w", "b"}
    /\ n' = [n EXCEPT !.ran = @ \cup {"gen"}]
    /\ cand' = Moved(cand, "gen")
    /\ UNCHANGED <<pc, arg, csh, live, done, evq, ccq, rsq, sess, orb, buf, hist,
                   mm, rbc, coal, fresh, lastAct, q, owner, sel, batch, fc, held,
                   hph, css, edges, fl>>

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
                   edges, fl, cand>>
NhDiscard ==
    /\ pc["nh"] = "b"
    /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ cand' = Discard(cand)
    /\ hph' = "disc"
    /\ edges' = AddE("nh")
    /\ csh' = None /\ pc' = [pc EXCEPT !["nh"] = "rw"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, held, css, n, fl>>
NhRelWait ==
    /\ pc["nh"] = "rw" /\ csh = None
    /\ csh' = "nh" /\ pc' = [pc EXCEPT !["nh"] = "rb"]
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, buf, hist, mm, rbc,
                   coal, fresh, lastAct, q, owner, sel, batch, fc, held, hph,
                   css, n, edges, fl, cand>>
NhRelease ==
    /\ pc["nh"] = "rb"
    /\ buf' = ResetBuf /\ mm' = ResetMm /\ rbc' = ResetRbc
    /\ q' = 0 /\ owner' = None /\ sel' = None /\ batch' = None /\ fc' = None
    /\ cand' = Discard(cand)
    /\ held' = FALSE /\ hph' = "none" /\ css' = "sync"
    /\ Rel("nh")
    /\ UNCHANGED <<arg, live, done, evq, ccq, rsq, sess, orb, hist, coal, fresh,
                   lastAct, n, edges, fl>>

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
             /\ UNCHANGED <<buf, mm, coal, cand>>
          \/ /\ q' = 0 /\ owner' = None /\ Rs(x)
             /\ UNCHANGED <<pc, arg, cand>>
          \/ /\ UNCHANGED <<q, owner, buf, mm, coal, pc, arg, cand>>
    /\ edges' = AddE("bf")
    /\ UNCHANGED <<csh, live, done, evq, ccq, rsq, sess, orb, hist, rbc, fresh,
                   lastAct, sel, fc, held, hph, css, n, fl, cand>>

-----------------------------------------------------------------------------
Bodies ==
    \/ CsBody \/ CsInvWait \/ CsInv \/ SwBody \/ CcBody \/ RpBody \/ RsBody
    \/ (\E p \in Takers : FkBody(p)) \/ NhDiscard \/ NhRelWait \/ NhRelease \/ ApBody \/ FgBody
    \/ \E p \in {"aw", "hz", "fl"} : DispBody(p)

\* In English: "Every goroutine is idle: only then may nothing happen, so
\* TLC still reports a goroutine stuck anywhere else as a deadlock."
Quiet == \A p \in Procs : pc[p] = "idle"

Next ==
    \/ \E p \in Procs : TakeCS(p)
    \/ Bodies
    \/ CsTake \/ CcTake \/ RsTake \/ NhFlag \/ BfDone
    \/ FkDone \/ GenMove \/ \E p \in Takers : TkTake(p)
    \/ \E y \in Peers : SwStart(y) \/ FkStart(y) \/ FkFetch(y)
    \/ \E p \in {"aw", "hz", "fl", "ap", "fg"} : OnceStart(p)
    \/ \E x \in Peers : \/ CloseConn(x)
                        \/ \E k \in {"hdr", "rb", "reopen"} : Emit(x, k)
    \/ (Quiet /\ UNCHANGED vars)

Spec == Init /\ [][Next]_vars

\* In English: "Weak fairness on every step that is not a stutter. Every
\* environment action is bounded, so this only rules out stopping while
\* some goroutine can still move."
LiveSpec == Spec /\ WF_vars(Next)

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

\* In English: "M5: a fetched candidate leaves fetch only by being taken,
\* by a reset, by its connection closing (each sets the phase to none;
\* a fetched candidate has no timeout) or not at all: no step moves a
\* fetched candidate to requested or replaces it."
\* Literally: "always, a step that starts in fetched ends in fetched with
\* the same connection, or in none."
CandidateNotLost ==
    [][cand.ph = "fetched" => \/ cand'.ph = "fetched" /\ fc' = fc
                            \/ cand'.ph = "none"]_<<cand, fc>>

\* In English: "M5: at most one candidate is between TakeCandidate and the
\* end of Switcher.Next (taken, waiting for or holding CS). The serial
\* fork loop; the code ("slots") does not have it."
OneSwitchAtATime == Cardinality({p \in Takers : pc[p] \in {"w", "b"}}) <= 1

\* In English: "What the code guarantees: at most one switch holds CS, from
\* its tip check to the end of its install. Validations overlap. (Here the
\* switch is one CS step, so this follows from TakeCS; the teeth are in
\* LedgerStateForkCandidates, TakeSlotsNoLockBug.)"
SwitchesSerial == Cardinality({p \in Takers : pc[p] = "b"}) <= 1

\* In English: "With "slots": a fetched candidate leaves the FIFO only by
\* being taken, oldest first; no request, reset or close drops or
\* reorders one (NotLostToRequest, NotLostToReset)."
\* Literally: "always, the FIFO's connections are unchanged, lose their
\* head, or gain one at the end."
FeX(f) == [i \in DOMAIN f |-> f[i].x]
FetchedKept ==
    [][\/ FeX(cand'.fe) = FeX(cand.fe)
       \/ cand.fe # <<>> /\ FeX(cand'.fe) = Tail(FeX(cand.fe))
       \/ \E y \in Peers : FeX(cand'.fe) = Append(FeX(cand.fe), y)]_cand

\* In English: "M5: no switch to a candidate the ledger moved past since it
\* was requested (tip or generation): the stale-switch property the
\* dropped early generation checks lean on the guard for."
NoStaleSwitch == ~fl.staleSw

\* In English: "M5 liveness: a fetched candidate is taken or discarded;
\* with "slots", the FIFO empties."
FetchedEventuallyTaken ==
    [](cand.ph = "fetched" \/ cand.fe # <<>> =>
         <>(cand.ph # "fetched" /\ cand.fe = <<>>))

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
