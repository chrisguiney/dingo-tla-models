------------------------- MODULE TruncateCallbacks -------------------------
(***************************************************************************)
(* The database's own transaction callbacks on a rollback truncation, and  *)
(* the question DESIGN-tip-machine.md decision 9 leaves open (Q5,          *)
(* MachineDbFirst): do all of the database's callbacks run before the      *)
(* ledger's post-commit steps, or interleaved with them in registration    *)
(* order, and does any property tell the two apart?                        *)
(*                                                                         *)
(* LedgerWrite.tla's database callbacks carry no state, so any order of    *)
(* them passes vacuously. This module gives them the state their real      *)
(* effects touch. It is a separate, small module because the effects touch *)
(* none of LedgerWrite's variables; the ledger's two steps that matter     *)
(* here (sets, txEvents) are the same steps, in the same order.            *)
(*                                                                         *)
(* Dingo 9963ede29 (paths repo-relative):                                  *)
(*  [T1] database/truncate.go 255-279: the Leios certification markers are *)
(*       deleted in the transaction; AfterCommit rolls the Leios pins back *)
(*       (LeiosDB commits on its own).                                     *)
(*  [T2] database/retained_bound.go 94-111: retainedBlockRemoved marks the *)
(*       bound unknown now and again AfterCommit; refresh 62-92 stores a   *)
(*       scan result unless a removal at or below it ran during the scan.  *)
(*  [T3] database/utxo.go 1930-1946: noteUtxoRollback marks the as-of      *)
(*       reads that started below the rolled-back slot now and OnFinish.   *)
(*  [T4] database/txn.go 227-243, 580-598: a serialized block transaction  *)
(*       holds blockInventoryMu from before it opens until OnFinish.       *)
(*  [T5] database/txn.go 930-975, 1062-1110: AfterCommit callbacks run in  *)
(*       registration order after the commit; OnFinish callbacks run after *)
(*       the transaction is finished.                                      *)
(*  [T6] database/blob_orphan.go 55-72: the orphan counter increments      *)
(*       AfterCommit (a counter nothing reads; kept as a step with no      *)
(*       state, so it is not claimed to be modelled).                      *)
(*  Ledger steps: sets applies the staged live-set change; txEvents        *)
(*  enqueues the Undo event and blocks while the ordered lane is full      *)
(*  (LedgerWrite.tla StepEffect).                                          *)
(*                                                                         *)
(* Order = "any": the registration order is any permutation of the five    *)
(* AfterCommit callbacks (the ledger's keeping sets before txEvents). The  *)
(* code registers the database's callbacks when the database operation     *)
(* runs, inside the ledger's transaction body, so which side registers     *)
(* first depends on the call path; "any" covers every path.                *)
(* Order = "dbfirst": the database's AfterCommit callbacks, then the       *)
(* ledger's (the reshape: Commit returns, the shell then runs the steps).  *)
(*                                                                         *)
(* Not modelled: a crash between the commit and the callbacks (the Leios   *)
(* pin walk reconciles it), the metadata/blob store split, panics in       *)
(* callbacks, more than one transaction.                                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Order,    \* "any" | "dbfirst"
    Mut,      \* mutations: "DropLeios", "DropRetainedAfter", "DropFinishMark"
    Blocks    \* N: the chain has blocks 1..Blocks

VARIABLES
    tpc,      \* the transaction's step: open, commit, drain, finish, done
    cbs,      \* AfterCommit callbacks in registration order
    ci,       \* callbacks run so far
    dur,      \* durable chain length (blocks 1..dur)
    cut,      \* the rollback target: the transaction keeps blocks 1..cut
    bl,       \* blocks whose bodies the blob store holds
    lp,       \* Leios pins held (one per block)
    rbk, rbs, \* retained bound: known, slot
    scn, rem, rmin, \* refresh in progress, a removal during it, its lowest slot
    rpc, rv,  \* refresher: step and the value its scan read
    rdpc, rdd, rda, \* as-of read: step, disturbed, active at the commit
    inv,      \* blockInventoryMu held by the transaction
    live,     \* the in-memory live set: blocks
    lane,     \* the ordered lane: events queued (capacity 1)
    evs,      \* Undo events enqueued, in order
    seen,     \* what the txEvents step saw of the Leios pins: pins above dur
    act       \* the step taken, for trace export (write-only: see vw)

vars == <<tpc, cbs, ci, dur, cut, bl, lp, rbk, rbs, scn, rem, rmin, rpc, rv,
          rdpc, rdd, rda, inv, live, lane, evs, seen, act>>

\* In English: everything but act. act is written by every step and read by
\* nothing, so a VIEW without it merges only states that behave identically.
\* Literally: the tuple of every variable except act.
vw == <<tpc, cbs, ci, dur, cut, bl, lp, rbk, rbs, scn, rem, rmin, rpc, rv,
        rdpc, rdd, rda, inv, live, lane, evs, seen>>

Has(m) == m \in Mut
All == 1..Blocks

\* In English: the AfterCommit callbacks. leios, retainedAfter and orphans are
\* the database's; sets and events are the ledger's.
\* Literally: five names.
DbCbs == {"leios", "retainedAfter", "orphans"}
LedgerCbs == <<"sets", "events">>
Callbacks == DbCbs \cup {"sets", "events"}

\* In English: every ordering of a set of callbacks, as sequences.
\* Literally: the sequences that use each element once.
Perms(S) == {q \in [1..Cardinality(S) -> S] :
               \A x \in S : \E i \in DOMAIN q : q[i] = x}

\* In English: the registration orders to explore. "any": every order that
\* keeps the ledger's sets before events. "dbfirst": the database's callbacks
\* first, in any order among themselves, then the ledger's.
\* Literally: any is the permutations in which sets precedes events; dbfirst
\* concatenates a permutation of DbCbs with <<"sets", "events">>.
Orders ==
    IF Order = "any"
      THEN {q \in Perms(Callbacks) :
              \E i, j \in DOMAIN q : q[i] = "sets" /\ q[j] = "events" /\ i < j}
      ELSE {d \o LedgerCbs : d \in Perms(DbCbs)}

Init ==
    /\ tpc = "open"
    /\ cbs \in Orders
    /\ ci = 0
    /\ dur = Blocks /\ cut \in 0..(Blocks - 1)
    /\ bl = All /\ lp = All
    /\ rbk = TRUE /\ rbs = 1
    /\ scn = FALSE /\ rem = FALSE /\ rmin = 0
    /\ rpc = "idle" /\ rv = 0
    /\ rdpc = "idle" /\ rdd = FALSE /\ rda = FALSE
    /\ inv = FALSE
    /\ live = All
    /\ lane = 1                      \* the lane starts full: an earlier event waits
    /\ evs = <<>> /\ seen = {}
    /\ act = [init |-> TRUE]

\* ---- the transaction ----

\* In English: the serialized transaction takes the inventory gate, then its
\* body marks the as-of reads and the retained bound now ([T2] [T3] [T4]).
\* Literally: the gate is free; inv is held; reads above cut are disturbed;
\* the bound is unknown if the removed range reaches it; a running scan
\* records the removal.
TOpen ==
    /\ tpc = "open" /\ ~inv
    /\ inv' = TRUE
    /\ rdd' = (rdd \/ rdpc = "active")   \* the read is as of the tip, above cut
    /\ IF rbk /\ cut + 1 <= rbs THEN rbk' = FALSE ELSE UNCHANGED rbk
    /\ IF scn /\ (~rem \/ cut + 1 < rmin) THEN /\ rem' = TRUE /\ rmin' = cut + 1
       ELSE UNCHANGED <<rem, rmin>>
    /\ tpc' = "commit"
    /\ UNCHANGED <<cbs, ci, dur, cut, bl, lp, rbs, scn, rpc, rv, rdpc, rda, live,
                   lane, evs, seen>>

\* In English: the commit makes the truncation durable; the blob bodies go
\* with it. The as-of reads active now will see a rolled-back store.
\* Literally: dur is cut, the blob store drops blocks above cut, reads active
\* now are remembered.
TCommit ==
    /\ tpc = "commit"
    /\ dur' = cut /\ bl' = 1..cut
    /\ rda' = (rdpc = "active")
    /\ tpc' = "drain"
    /\ UNCHANGED <<cbs, ci, cut, lp, rbk, rbs, scn, rem, rmin, rpc, rv, rdpc,
                   rdd, inv, live, lane, evs, seen>>

\* In English: the AfterCommit callbacks run one at a time in registration
\* order ([T5]); each one's effect is its own.
\* Literally: callback cbs[ci+1] runs.
Cb == cbs[ci + 1]
TDrain ==
    /\ tpc = "drain"
    /\ IF ci = Len(cbs) THEN /\ tpc' = "finish" /\ UNCHANGED <<ci, cbs>>
       ELSE /\ ci' = ci + 1 /\ UNCHANGED <<tpc, cbs>>
    /\ IF ci = Len(cbs) THEN UNCHANGED <<lp, rbk, rbs, rem, rmin, scn, live, lane,
                                         evs, seen>>
       ELSE
         /\ \/ /\ Cb = "leios"
               /\ lp' = IF Has("DropLeios") THEN lp ELSE lp \cap (1..cut)
               /\ UNCHANGED <<rbk, rbs, rem, rmin, scn, live, lane, evs, seen>>
            \/ /\ Cb = "retainedAfter"
               /\ IF Has("DropRetainedAfter") THEN UNCHANGED <<rbk, rem, rmin>>
                  ELSE /\ rbk' = IF rbk /\ cut + 1 <= rbs THEN FALSE ELSE rbk
                       /\ IF scn /\ (~rem \/ cut + 1 < rmin)
                            THEN /\ rem' = TRUE /\ rmin' = cut + 1
                            ELSE UNCHANGED <<rem, rmin>>
               /\ UNCHANGED <<lp, rbs, scn, live, lane, evs, seen>>
            \/ /\ Cb = "orphans"
               /\ UNCHANGED <<lp, rbk, rbs, rem, rmin, scn, live, lane, evs, seen>>
            \/ /\ Cb = "sets"
               /\ live' = live \cap (1..cut)
               /\ UNCHANGED <<lp, rbk, rbs, rem, rmin, scn, lane, evs, seen>>
            \/ /\ Cb = "events"
               /\ lane = 0                   \* blocks while the lane is full
               /\ lane' = 1
               /\ evs' = Append(evs, cut)
               /\ seen' = lp \ (1..dur)      \* pins above the durable chain still held
               /\ UNCHANGED <<lp, rbk, rbs, rem, rmin, scn, live>>
    /\ UNCHANGED <<dur, cut, bl, rpc, rv, rdpc, rdd, rda, inv>>

\* In English: OnFinish callbacks: the second as-of mark and the gate release
\* ([T3] [T4]).
\* Literally: reads active now (or active at the commit) with atSlot above cut
\* are disturbed; inv is released.
TFinish ==
    /\ tpc = "finish"
    /\ rdd' = (rdd \/ (~Has("DropFinishMark") /\ rdpc = "active"))
    /\ inv' = FALSE
    /\ tpc' = "done"
    /\ UNCHANGED <<cbs, ci, dur, cut, bl, lp, rbk, rbs, scn, rem, rmin, rpc, rv,
                   rdpc, rda, live, lane, evs, seen>>

\* ---- the ordered-lane subscriber ----
SubDrain ==
    /\ lane = 1
    /\ lane' = 0
    /\ UNCHANGED <<tpc, cbs, ci, dur, cut, bl, lp, rbk, rbs, scn, rem, rmin, rpc,
                   rv, rdpc, rdd, rda, inv, live, evs, seen>>

\* ---- the retained-bound refresh: scan, then store ([T2]) ----
RScan ==
    /\ rpc = "idle"
    /\ scn' = TRUE /\ rem' = FALSE
    /\ rv' = IF bl = {} THEN 0 ELSE CHOOSE b \in bl : \A c \in bl : b <= c
    /\ rpc' = "scanned"
    /\ UNCHANGED <<tpc, cbs, ci, dur, cut, bl, lp, rbk, rbs, rmin, rdpc, rdd, rda,
                   inv, live, lane, evs, seen>>

RStore ==
    /\ rpc = "scanned"
    /\ scn' = FALSE
    /\ IF rv # 0 /\ ~(rem /\ rmin <= rv)
         THEN /\ rbk' = TRUE /\ rbs' = rv
         ELSE /\ rbk' = FALSE /\ rbs' = 0
    /\ rpc' = "done"
    /\ UNCHANGED <<tpc, cbs, ci, dur, cut, bl, lp, rem, rmin, rv, rdpc, rdd, rda,
                   inv, live, lane, evs, seen>>

\* ---- an as-of UTxO read that starts below the rolled-back slot ([T3]) ----
RdStart ==
    /\ rdpc = "idle" /\ rdpc' = "active"
    /\ UNCHANGED <<tpc, cbs, ci, dur, cut, bl, lp, rbk, rbs, scn, rem, rmin, rpc,
                   rv, rdd, rda, inv, live, lane, evs, seen>>
RdEnd ==
    /\ rdpc = "active" /\ rdpc' = "ended"
    /\ UNCHANGED <<tpc, cbs, ci, dur, cut, bl, lp, rbk, rbs, scn, rem, rmin, rpc,
                   rv, rdd, rda, inv, live, lane, evs, seen>>

Terminated ==
    /\ tpc = "done" /\ rpc \in {"idle", "done"} /\ rdpc \in {"idle", "ended"}
    /\ UNCHANGED vars

\* In English: the step taken, for trace export: a step of the database
\* transaction (perform), of the lane's subscriber, of the retained-bound
\* refresher or of an as-of read (shell). The module has no coordinator.
\* Literally: a record with the step's name and, for a callback, which one.
Fair5 ==
    \/ TOpen /\ act' = [perform |-> "Open"]
    \/ TCommit /\ act' = [perform |-> "Commit"]
    \/ TDrain /\ act' = [perform |-> "Callback",
                         cb |-> IF ci < Len(cbs) THEN Cb ELSE "none"]
    \/ TFinish /\ act' = [perform |-> "Finish"]
    \/ SubDrain /\ act' = [shell |-> "LaneTake", by |-> "sub"]

Next ==
    \/ Fair5
    \/ RScan /\ act' = [shell |-> "Scan", by |-> "refresh"]
    \/ RStore /\ act' = [shell |-> "Store", by |-> "refresh"]
    \/ RdStart /\ act' = [env |-> "ReadStart"]
    \/ RdEnd /\ act' = [env |-> "ReadEnd"]
    \/ Terminated

Spec == Init /\ [][Next]_vars

\* ---------------------------- properties ----------------------------

TypeOK ==
    /\ tpc \in {"open", "commit", "drain", "finish", "done"}
    /\ lp \subseteq All /\ bl \subseteq All /\ live \subseteq All
    /\ lane \in 0..1

\* In English: when the transaction is done, no Leios pin is held above the
\* durable chain: the AfterCommit rollback ran.
\* Literally: tpc is done implies lp is within 1..dur.
PinsFollowChain == tpc = "done" => lp \subseteq 1..dur

\* In English: when the transaction is done, the retained bound, if known,
\* names a block the blob store still holds. The first mark (in the body) is
\* not enough: a refresh that scanned before the commit stores a block the
\* commit then removes; the AfterCommit mark is what clears it.
\* Literally: done implies known bound slot is in bl.
RetainedSound == tpc = "done" => (rbk => rbs \in bl)

\* In English: an as-of read (as of the tip, so above the rolled-back slot)
\* that was active at the commit and is still running when the transaction is
\* done has been flagged. The mark in the body misses a read that starts after
\* it; the OnFinish mark catches it.
\* Literally: done, active at the commit and still active implies disturbed.
ReadsFlagged == (tpc = "done" /\ rda /\ rdpc = "active") => rdd

\* In English: probe, not a rule. The txEvents step enqueued the Undo event
\* while a Leios pin above the durable chain was still held (the event can
\* reach a subscriber before the pin rollback). Fails when the database's
\* callback is not before the ledger's step.
\* Literally: seen (pins above dur at the event) is empty.
EventSeesRolledBackPins == seen = {}

\* In English: probe, not a rule. The transaction holds the block-inventory
\* gate while its txEvents step waits for room on the lane: a lock held across
\* a blocking publish (the F-W5 shape).
\* Literally: no state has the gate held, the drain at txEvents and the lane full.
GateNotHeldAcrossPublish ==
    ~(inv /\ tpc = "drain" /\ ci < Len(cbs) /\ Cb = "events" /\ lane = 1)

\* In English (liveness): the transaction finishes.
\* Literally: eventually done.
TxnFinishes == <>(tpc = "done")

FairSpec == Spec /\ WF_vars(Fair5)
=============================================================================
