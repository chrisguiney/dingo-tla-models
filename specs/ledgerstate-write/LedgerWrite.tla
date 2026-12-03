---------------------------- MODULE LedgerWrite ----------------------------
(***************************************************************************)
(* The ledger write path of Dingo: how block-apply chunks, rollbacks and   *)
(* background jobs reach the database, in what order their post-commit     *)
(* steps and events run, and what tip readers see. One spec, three shapes: *)
(* Mode = "current" is the code at ad15becff (the refactor tip, P4 done);  *)
(* Mode = "target" with Plan = "owner" is P6 as the user decided it (the   *)
(* writer owns the mutex, the pool and the post-commit list; other        *)
(* writers keep their own transactions); Plan = "single" is the plan's     *)
(* single writer (every background job and the peer's ledger truncation    *)
(* also go through the writer). Base 9c3aae104 of the first version of     *)
(* this model: see DRIFT.md (W1..W7) for what moved.                       *)
(*                                                                         *)
(* Dingo (base 9c3aae104):                                                 *)
(*   [D1] ledger/state.go submitBlockApplyDBTxn 729-767: under             *)
(*        transactionEventMutex, check the in-memory tip and the block,    *)
(*        then submitDBTxnOperation (376-394), which waits for a           *)
(*        DatabaseWorkerPool worker (state.go 175-360; 5 workers, queue    *)
(*        50). In the worker the transaction re-checks the durable tip     *)
(*        (GetTip), runs the chunk body and commits.                       *)
(*   [D2] database/txn.go Commit 1231-1391: writeRetreatingTip, blob       *)
(*        commit, BlobStore.Sync and the metadata commit only when the     *)
(*        transaction holds a metadata store (a ledger-role database has   *)
(*        none since 82f0aff46, so a ledger commit is one Badger commit),  *)
(*        then the AfterCommit callbacks in registration order             *)
(*        (dispatchAfterCommit 945-960), on the committing goroutine,      *)
(*        before Commit returns.                                           *)
(*   [D3] ledger/state.go 10057-10123: after submitBlockApplyDBTxn         *)
(*        returns (mutex released) the chunk goroutine takes ls.Lock,      *)
(*        sets currentTip and calls publishSnapshotsLocked (2737-2770:     *)
(*        consensus pointer, then tip pointer, one generation), then       *)
(*        publishes the tip event with no lock held.                       *)
(*   [D4] ledger/state.go rollbackChainAndStateDeferredDepthIf 5585-5703:  *)
(*        the peer-driven rollback (called with chainsyncMutex held)       *)
(*        takes blockPipelineGatherMutex for the rest of the function,     *)
(*        then chainsyncBlockfetchMutex and transactionEventMutex around   *)
(*        the chain truncation, whose preflight emits the undo events of   *)
(*        the committed blocks above the point; it releases both and only  *)
(*        then rolls the ledger back (rollbackWithBlocks, 4596 ->          *)
(*        rollbackWithBlocksAndIntentOptions 4692-5330): read currentTip,  *)
(*        return if it is the point, take rewardPrecomputeWriteMu to bump  *)
(*        the job fences (4848-4871), SubmitAsyncDBTxn the truncation      *)
(*        (4942), then ls.Lock, currentTip, publishSnapshotsLocked (5161-  *)
(*        5259). No transactionEventMutex around this second half.         *)
(*   [D5] ledger/block_event.go rollbackAppliedStateWithUndo 993-1027,     *)
(*        state.go processChainIteratorRollback 5840-5905 and the          *)
(*        reconciliation rollbacks 12706-12720, 12842-13010: the applied-  *)
(*        state rollback holds transactionEventMutex across the read, the  *)
(*        fence bump, the truncation transaction, the undo events          *)
(*        (emitted after the commit, 4957-4959) and the publish.           *)
(*   [D6] Background writers open their own write transaction on their own *)
(*        goroutine, not through the pool and not under                    *)
(*        transactionEventMutex: reward precompute                         *)
(*        (reward_precompute_schedule.go 356-358) and ratification         *)
(*        (ratification_deferred.go 199-206) hold rewardPrecomputeWriteMu  *)
(*        across theirs; credit compaction (reward_credit_compaction.go    *)
(*        161) holds nothing.                                              *)
(*   [D7] AfterCommit registration order in a chunk transaction: deferred  *)
(*        header marker deletes (chainsync.go 1085, during the block       *)
(*        step), the live-set batch apply (utxo_set.go 490, at the first   *)
(*        staging call: state.go 9945 or delta.go 341), then the           *)
(*        transaction events of each block (delta.go 425, block order;     *)
(*        each publishes ledger.tx then ledger.utxo on ordered lanes,      *)
(*        block_event.go 425-474). Marker deletes are blob-only            *)
(*        transactions of their own and are left out here.                 *)
(*   [D8] ledger/state.go 2203-2242, 7021, 7141: the chain reader gathers  *)
(*        a batch under blockPipelineGatherMutex's read side; blocks       *)
(*        gathered before a rollback takes its write side are applied      *)
(*        afterwards (the documented window at 5395-5410).                 *)
(*                                                                         *)
(*   [D9] (ad15becff) ledger/state.go 1776-1780, 4402-4410, 5386:          *)
(*        rollbackMutex ("rbm") serializes every rollback path (peer,      *)
(*        iterator, reconciliation, recovery); it existed at 9c3aae104 but *)
(*        the first version of this model left it out.                     *)
(*   [D10] (ad15becff) ledger/state.go 2076-2086, 5504-5508;               *)
(*        replay_recovery.go 1118-1133, 1290-1305; fetch_deps.go 266-310:  *)
(*        blockInsertMutex ("ins") replaces chainsyncBlockfetchMutex in the*)
(*        peer rollback and both recovery rewinds: rbm -> fence Begin ->   *)
(*        [gather] -> ins -> transactionEventMutex. Every chain insert     *)
(*        takes ins alone, with the pump's lock released and no pin held.  *)
(*   [D11] (ad15becff) the generation fence (ledger/internal/tip/fence.go; *)
(*        state.go 15219, 2564): Begin is the fence's write side, taken    *)
(*        and dropped, before every durable transition; Publish holds it   *)
(*        exclusively around the two snapshot stores; both wait for every  *)
(*        shared holder (a header pin). A pin holder (header admission:    *)
(*        intake -> pin -> fetch) must never wait for a lock a Begin or    *)
(*        Publish waiter holds. Modelled as the lock "pin" (read side) and *)
(*        the guard Free("pin") (write side, rank "gf").                   *)
(*   [D12] (ad15becff) database/txn.go 1235-1275, 930-1100: Commit        *)
(*        drains OnFinish callbacks ("finish") first, then the AfterCommit *)
(*        callbacks in registration order, on the committing goroutine.    *)
(*                                                                         *)
(* Plan (target): ~/Write path.md "After" and ~/Code rules.md "Locks":     *)
(* one writer owns the serialization mutex and is the only submitter       *)
(* path; post-commit steps are an ordered list on the job; tip.Store       *)
(* Publish is the only publisher; readers use the atomic snapshot.         *)
(*                                                                         *)
(* Goroutines: the chunk-apply goroutine ("apply"), the peer-driven        *)
(* rollback ("peer"), the applied-state rollback ("recov"), background     *)
(* submitters (Submitters), pool workers (Workers), tip readers (Readers), *)
(* the chain ("ext", blocks arrive), the ordered-lane subscriber ("sub")   *)
(* and Close ("closer"). Locks: chainsyncMutex ("intake"),                 *)
(* blockPipelineGatherMutex ("gather"), chainsyncBlockfetchMutex           *)
(* ("fetch"), transactionEventMutex / the writer mutex ("tem"), the        *)
(* embedded RWMutex ("ls", RLock readers in rlocks), rewardPrecomputeWriteMu*)
(* ("fence"), rollbackMutex ("rbm"), blockInsertMutex ("ins") and the      *)
(* generation pin ("pin", held by header admission "hdr").                 *)
(*                                                                         *)
(* Abstracted: one block per chunk; a block's slot is its height; the      *)
(* epoch rollover, Leios closures, deferred header markers and the live    *)
(* set's own store are not modelled (the rollover is a writer job of the   *)
(* chunk goroutine like a chunk without a tip check); the chain iterator's *)
(* own rollback is a heal step that republishes the durable tip; Badger    *)
(* write conflicts are not modelled (no two modelled writers write the     *)
(* same key unguarded); the pool queue never fills (5 workers, queue 50,   *)
(* at most one job per submitter).                                         *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets, TLC

CONSTANTS
    Mode,             \* "current" (ad15becff) or "target" (P6)
    Plan,             \* target only: "owner" (ownership only) or "single"
    PeerKind,         \* "peer" (chain-sync rollback) or "replay" (recovery)
    Pin,              \* TRUE: a header admission holds the generation pin
    IntentPending,    \* TRUE: the rollback's preflight finishes an intent
    Mut,              \* set of mutation names, see ASSUME below
    PeerRollback,     \* TRUE: the peer-driven rollback [D4] may run once
    AppliedRollback,  \* TRUE: the applied-state rollback [D5] may run once
    Submitters,       \* background writers [D6] (symmetric)
    Workers,          \* pool workers (symmetric)
    Readers,          \* tip readers
    ReaderMode,       \* "rlock": embedded RWMutex; "atomic": snapshots
    MaxBlocks,        \* blocks the chain receives in all
    MaxJobs,          \* jobs per background submitter
    BatchMax,         \* blocks the reader gathers at once
    LaneCap           \* ordered-lane capacity

ASSUME Mode \in {"current", "target"}
ASSUME Plan \in {"owner", "single"}
ASSUME PeerKind \in {"peer", "replay"}
ASSUME Mut \subseteq {"PublishBeforeCommit", "PostOrderSwapped",
                      "EventsBeforeCommit", "PostAfterRelease",
                      "BypassWriter", "FenceOutsideWriter",
                      "PublishInWriter", "NoReentry", "ReentryUnlocks",
                      "StepSkipped", "MarkersLast", "FetchNotIns",
                      "InsertNoLock", "InsertUnderWriter",
                      "InsInsideWriter", "PinTakesIns"}
ASSUME ReaderMode \in {"rlock", "atomic"}

\* In English: "The goroutines with a fixed name."
\* Literally: "Named is the set of these six strings."
Named == {"apply", "peer", "recov", "ext", "sub", "closer", "hdr"}

\* In English: "Every goroutine of the model."
\* Literally: "Procs is the union of Named, Submitters, Workers, Readers."
Procs == Named \cup Submitters \cup Workers \cup Readers

\* In English: "The locks, and their place in the plan's lock order
\* (outermost first); "db" is waiting for a pool worker, which sits just
\* inside the writer mutex."
\* Literally: "Locks is the set of six names; Rank maps each lock name,
\* and db, to a number."
Locks == {"intake", "rbm", "gather", "pin", "ins", "fetch", "tem", "ls",
          "fence"}
\* In English: "The rank of each lock in the plan's order; "db" is waiting
\*   for a pool worker, just inside the writer."
\* Literally: "a record from lock names, and db, to numbers."
Rank == [intake |-> 10, rbm |-> 12, gather |-> 15, pin |-> 17, ins |-> 18,
         fetch |-> 20, tem |-> 30, db |-> 35, ls |-> 50, gf |-> 55,
         fence |-> 60]

\* In English: "A worker with no job."
\* Literally: "the record with kind none."
NoJob == [kind |-> "none"]

VARIABLES
    pc,        \* goroutine -> step label
    chain,     \* the primary chain: a sequence of block ids by height
    nextId,    \* the next fresh block id
    dur,       \* the durable ledger: blocks the ledger has committed
    cur,       \* LedgerState.currentTip, as the block sequence it ends
    gen,       \* snapshotGenerationCounter
    csnap,     \* generation of the published consensus snapshot
    tsnap,     \* published tip snapshot: [gen, tip]
    pubSet,    \* every tip ever fully published
    owner,     \* lock -> holding goroutine or "none"
    rlocks,    \* readers holding the embedded RWMutex's read side
    queue,     \* the pool's task queue
    res,       \* goroutine -> result of its last submitted job
    out,       \* goroutine -> what its truncation job left: [tip, removed]
    wjob,      \* worker -> job it runs
    wi,        \* worker -> post-commit steps it has run for the job
    wcom,      \* worker -> its job has committed
    wset,      \* worker -> the live-set change its commit staged: [add, del]
    open,      \* goroutines with an open write transaction
    lane,      \* ledger.tx ordered lane (Apply/Undo events)
    evHist,    \* every event ever enqueued on the lane, in order
    applyLog,  \* blocks in the order their chunks committed
    setHas,    \* blocks in the in-memory live set
    batch,     \* blocks the reader gathered, not yet applied
    snap,      \* the apply goroutine's tip snapshot for its chunk
    cand,      \* the block of the current chunk
    rbP,       \* the rollback point of "peer"/"recov" (a height)
    rbTip,     \* the chain prefix the peer rollback truncated to
    undoQ,     \* goroutine -> undo events it still has to emit
    sj,        \* submitter -> jobs it has finished
    rres,      \* reader -> the tip it last read
    rcg,       \* reader -> consensus generation it loaded
    closed,    \* the pool is shut down
    okDurable, \* every publish so far named the durable tip
    okMono,    \* no publish lowered the block number except a rollback
    okChunk,   \* every chunk publish named a committed block
    okPost,    \* post-commit steps ran in the fixed order
    okPostCom, \* post-commit steps ran only after their commit
    okSets,    \* the live set held a block before its Apply event
    okExcl     \* no rollback acted inside a chunk's check..post window

\* In English: "Every variable, for stuttering steps."
\* Literally: "the tuple of all variables."
vars == <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
          rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
          applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres,
          rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom, okSets,
          okExcl>>

-----------------------------------------------------------------------------
(* Helpers *)

\* In English: "The smaller of a and b."
\* Literally: "if a is at most b then a else b."
Min(a, b) == IF a <= b THEN a ELSE b

\* In English: "s is a prefix of t."
\* Literally: "the length of s is at most t's, and t's first Len(s)
\*   elements are s." SubSeq(t, m, n) is t's elements m through n.
IsPrefix(s, t) == Len(s) <= Len(t) /\ SubSeq(t, 1, Len(s)) = s

\* In English: "The length of the longest common prefix of s and t."
\* Literally: "the n from 0 to the shorter length such that the first n
\*   elements agree and either n is the shorter length or the next
\*   elements differ."
Common(s, t) ==
    CHOOSE n \in 0..Min(Len(s), Len(t)) :
        /\ SubSeq(s, 1, n) = SubSeq(t, 1, n)
        /\ (n = Min(Len(s), Len(t)) \/ s[n + 1] # t[n + 1])

\* In English: "The set of blocks in a sequence."
\* Literally: "the set of s[i] for every index i of s."
Range(s) == {s[i] : i \in 1..Len(s)}

\* In English: "Undo events for the blocks of s above height p, tip first."
\* Literally: "a sequence of Len(s) - p undo records whose i-th names
\*   s[Len(s) + 1 - i], or the empty sequence when s is not above p."
UndoAbove(s, p) ==
    IF Len(s) <= p THEN <<>>
    ELSE [i \in 1..(Len(s) - p) |-> [k |-> "undo", b |-> s[Len(s) + 1 - i]]]

\* In English: "The goroutine is target-shaped: in the target, and not
\* mutated to bypass the writer."
\* Literally: "Mode is target."
Target == Mode = "target"

\* In English: "The plan's single writer: background jobs and the peer's
\* ledger truncation also go through the writer."
\* Literally: "Mode is target and Plan is single."
Single == Target /\ Plan = "single"

\* In English: "The user's P6 decision: the writer owns the mutex, the pool
\* and the post-commit list; other writers keep their own transactions."
\* Literally: "Mode is target and Plan is owner."
Owner == Target /\ Plan = "owner"

\* In English: "The fix (not the refactor): publication happens inside the
\* writer mutex, and the peer rollback keeps the mutex from its chain
\* truncation through its tip read, truncation and publish."
\* Literally: "PublishInWriter is a mutation."
Fix == "PublishInWriter" \in Mut

\* In English: "The post-commit steps each kind of job must run, in order
\* [D7]: a chunk applies the live set, then publishes its events; a
\* truncation applies the live set; a background job settles its fence and
\* queues compaction."
\* Literally: "Canon(k) is <<sets, txEvents>> for a chunk, <<sets>> for a
\*   truncation, <<settle, compaction>> otherwise."
Canon(k) == CASE k = "chunk" -> <<"finish", "markers", "sets", "txEvents">>
              [] k = "trunc" -> <<"finish", "sets">>
              [] OTHER       -> <<"finish", "settle", "compaction">>

\* In English: "The list a job actually carries: the canonical one, except
\* for the order mutation."
\* Literally: "if k is chunk and PostOrderSwapped is a mutation then
\*   <<txEvents, sets>> else Canon(k)."
Steps(k) ==
    CASE k = "chunk" /\ "PostOrderSwapped" \in Mut
           -> <<"finish", "markers", "txEvents", "sets">>
      [] k = "chunk" /\ "MarkersLast" \in Mut
           -> <<"finish", "sets", "txEvents", "markers">>
      [] k = "chunk" /\ "StepSkipped" \in Mut
           -> SubSeq(Canon(k), 1, Len(Canon(k)) - 1)
      [] OTHER -> Canon(k)

\* In English: "The locks a goroutine holds."
\* Literally: "the set of locks l whose owner is p."
Holds(p) == {l \in Locks : owner[l] = p}

\* In English: "Lock l is free."
\* Literally: "the owner of l is none."
Free(l) == owner[l] = "none"

\* In English: "Goroutine p takes lock l, which is free."
\* Literally: "l is free and owner next is owner with l mapped to p."
Take(p, l) == Free(l) /\ owner' = [owner EXCEPT ![l] = p]

\* In English: "Goroutine p releases the set of locks L."
\* Literally: "owner next maps each l in L to none, the rest unchanged."
Release(L) == owner' = [l \in Locks |-> IF l \in L THEN "none" ELSE owner[l]]

\* In English: "The steps at which the apply goroutine has passed its tip
\* check and not yet finished its chunk's post-commit steps."
\* Literally: "the set of the two strings a_submit and a_wait."
InFlight == {"a_submit", "a_wait"}

\* In English: "A rollback acts now: if the apply goroutine is inside its
\* check..post window, remember that the exclusion broke."
\* Literally: "okExcl next is okExcl and the apply goroutine's step is not
\*   in InFlight."
NoteRollbackAct == okExcl' = (okExcl /\ pc["apply"] \notin InFlight)

\* In English: "The replay-recovery rewind runs on the apply goroutine, so
\* the apply goroutine does nothing else while it runs."
\* Literally: "PeerKind is replay and peer is neither idle nor done."
ReplayBusy == PeerKind = "replay" /\ pc["peer"] \notin {"p_idle", "done"}

\* In English: "Where the rollback goes once it holds its locks: to finish a
\* pending rollback intent first, or straight to its undo events."
\* Literally: "p_intent if IntentPending, else p_undo."
AfterLocks == IF IntentPending THEN "p_intent" ELSE "p_undo"

\* In English: "The first of the two locks the rollback takes before its
\* chain truncation: blockInsertMutex, then the writer mutex; reversed under
\* the InsInsideWriter mutation."
\* Literally: "p_lockW under InsInsideWriter, else p_lockF."
FirstLock == IF "InsInsideWriter" \in Mut THEN "p_lockW" ELSE "p_lockF"

-----------------------------------------------------------------------------
(* Publication [D3], tip.Store.Publish in the target *)

\* In English: "Goroutine p starts publishing tip t for cause c: it takes
\* the embedded lock's write side (no reader holds the read side), sets
\* currentTip and stores the consensus snapshot of a new generation. Checks:
\* the tip is durable, and the block number does not fall except through a
\* rollback."
\* Literally: "ls is free and rlocks is empty; owner next maps ls to p; cur
\*   next is t; gen and csnap next are gen + 1; okDurable next is okDurable
\*   and t = dur; okMono next is okMono and (t is at least as long as the
\*   published tip or c is rollback)."
Pub1(p, t, c) ==
    /\ Free("ls") /\ rlocks = {}
    /\ owner' = [owner EXCEPT !["ls"] = p]
    /\ cur' = t
    /\ gen' = gen + 1
    /\ csnap' = gen + 1
    /\ okDurable' = (okDurable /\ t = dur)
    /\ okMono' = (okMono /\ (Len(t) >= Len(tsnap.tip) \/ c = "rollback"))

\* In English: "The second store: the tip snapshot of the same generation,
\* under the generation fence's write side (so no header pin is held); then
\* the publication is complete."
\* Literally: "no pin is held; tsnap next is [gen |-> csnap, tip |-> cur];
\*   pubSet next adds cur."
Pub2 ==
    /\ Free("pin")
    /\ tsnap' = [gen |-> csnap, tip |-> cur]
    /\ pubSet' = pubSet \cup {cur}

-----------------------------------------------------------------------------
\* In English: "Nothing has happened: an empty chain and ledger, every
\*   goroutine at its first step, every lock free, every check still
\*   holding."
\* Literally: "each variable equals the value listed for it."
Init ==
    /\ pc = [p \in Procs |->
               CASE p = "apply"  -> "a_idle"
                 [] p = "peer"   -> IF PeerRollback THEN "p_idle" ELSE "done"
                 [] p = "recov"  -> IF AppliedRollback THEN "q_idle" ELSE "done"
                 [] p = "ext"    -> "x_idle"
                 [] p = "sub"    -> "u_idle"
                 [] p = "closer" -> "c_idle"
                 [] p = "hdr"    -> IF Pin THEN "h_idle" ELSE "done"
                 [] p \in Submitters -> "s_idle"
                 [] p \in Workers    -> "w_idle"
                 [] OTHER            -> "rd_idle"]
    /\ chain = <<>>
    /\ nextId = 1
    /\ dur = <<>>
    /\ cur = <<>>
    /\ gen = 0
    /\ csnap = 0
    /\ tsnap = [gen |-> 0, tip |-> <<>>]
    /\ pubSet = {<<>>}
    /\ owner = [l \in Locks |-> "none"]
    /\ rlocks = {}
    /\ queue = <<>>
    /\ res = [p \in Procs |-> "none"]
    /\ out = [p \in Procs |-> [tip |-> <<>>, removed |-> <<>>]]
    /\ wjob = [w \in Workers |-> NoJob]
    /\ wi = [w \in Workers |-> 0]
    /\ wcom = [w \in Workers |-> FALSE]
    /\ wset = [w \in Workers |-> [add |-> {}, del |-> {}]]
    /\ open = {}
    /\ lane = <<>>
    /\ evHist = <<>>
    /\ applyLog = <<>>
    /\ setHas = {}
    /\ batch = <<>>
    /\ snap = <<>>
    /\ cand = 0
    /\ rbP = [p \in {"peer", "recov"} |-> 0]
    /\ rbTip = <<>>
    /\ undoQ = [p \in {"apply", "peer", "recov"} |-> <<>>]
    /\ sj = [s \in Submitters |-> 0]
    /\ rres = [r \in Readers |-> <<>>]
    /\ rcg = [r \in Readers |-> 0]
    /\ closed = FALSE
    /\ okDurable = TRUE
    /\ okMono = TRUE
    /\ okChunk = TRUE
    /\ okPost = TRUE
    /\ okPostCom = TRUE
    /\ okSets = TRUE
    /\ okExcl = TRUE

\* In English: "Move goroutine p to step l."
\* Literally: "pc next is pc with p mapped to l."
Goto(p, l) == pc' = [pc EXCEPT ![p] = l]

-----------------------------------------------------------------------------
(* The chain: blocks arrive (block fetch adds them to the primary chain). *)

\* In English: "A new block arrives on the primary chain."
\* Literally: "ext is idle, nextId is at most MaxBlocks, chain next appends
\*   nextId, nextId next is one more; nothing else changes."
ExtAdd ==
    /\ pc["ext"] = "x_idle"
    /\ nextId <= MaxBlocks
    /\ "InsertUnderWriter" \notin Mut
    /\ "InsertNoLock" \in Mut \/ Free("ins")
    /\ chain' = Append(chain, nextId)
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<pc, dur, cur, gen, csnap, tsnap, pubSet, owner, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "Mutation: the chain insert is a writer job, so it takes the
\* writer mutex first and blockInsertMutex under it (the order the transitional
\* chainInserter would have if the writer owned the insert)."
\* Literally: "ext is idle with blocks left and takes tem; it goes to
\*   x_lockI."
ExtLockW ==
    /\ pc["ext"] = "x_idle"
    /\ nextId <= MaxBlocks
    /\ "InsertUnderWriter" \in Mut
    /\ Take("ext", "tem")
    /\ Goto("ext", "x_lockI")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "Under that mutation: then blockInsertMutex."
\* Literally: "ext is at x_lockI and takes ins; it goes to x_add."
ExtLockI ==
    /\ pc["ext"] = "x_lockI"
    /\ Take("ext", "ins")
    /\ Goto("ext", "x_add")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "Under that mutation: add the block and release both."
\* Literally: "ext is at x_add; chain next appends nextId; ext releases tem
\*   and ins and goes idle."
ExtAddU ==
    /\ pc["ext"] = "x_add"
    /\ chain' = Append(chain, nextId)
    /\ nextId' = nextId + 1
    /\ Release({"tem", "ins"} \cap Holds("ext"))
    /\ Goto("ext", "x_idle")
    /\ UNCHANGED <<dur, cur, gen, csnap, tsnap, pubSet, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "Every block has arrived."
\* Literally: "ext is idle and nextId exceeds MaxBlocks; ext goes to done."
ExtDone ==
    /\ pc["ext"] = "x_idle"
    /\ nextId > MaxBlocks
    /\ Goto("ext", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, batch, snap, cand, rbP, rbTip,
                   undoQ, sj, rres, rcg, closed, okDurable, okMono, okChunk,
                   okPost, okPostCom, okSets, okExcl>>

-----------------------------------------------------------------------------
(* The chunk-apply goroutine [D1] [D3] [D8] *)

\* In English: "The variables most apply steps leave alone."
\* Literally: "a tuple of variables."
ApplyVars == <<chain, nextId, dur, gen, csnap, tsnap, pubSet, rlocks, queue,
               out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
               setHas, rbP, rbTip, undoQ, sj, rres, rcg, closed, okDurable,
               okMono, okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "The reader gathers the blocks after the tip, unless a
\* rollback holds the gather lock's write side [D8]."
\* Literally: "apply is idle, cur is dur and a prefix of chain and the
\*   chain is longer, the batch is empty and gather is free; batch next is
\*   the chain blocks after cur, at most BatchMax of them."
ApplyGather ==
    /\ pc["apply"] = "a_idle"
    /\ cur = dur /\ IsPrefix(cur, chain) /\ Len(chain) > Len(cur)
    /\ batch = <<>>
    /\ Free("gather")
    /\ batch' = SubSeq(chain, Len(cur) + 1,
                       Min(Len(cur) + BatchMax, Len(chain)))
    /\ UNCHANGED <<pc, chain, nextId, dur, cur, gen, csnap, tsnap, pubSet,
                   owner, rlocks, queue, res, out, wjob, wi, wcom, wset, open,
                   lane, evHist, applyLog, setHas, snap, cand, rbP, rbTip,
                   undoQ, sj, rres, rcg, closed, okDurable, okMono, okChunk,
                   okPost, okPostCom, okSets, okExcl>>

\* In English: "Start a chunk with the next gathered block: copy the tip."
\* Literally: "apply is idle with a non-empty batch and cur equal to dur;
\*   snap next is cur, cand next is the batch head, batch next its tail;
\*   apply goes to a_begin."
ApplyStart ==
    /\ pc["apply"] = "a_idle"
    /\ batch # <<>>
    /\ cur = dur
    /\ snap' = cur
    /\ cand' = Head(batch)
    /\ batch' = Tail(batch)
    /\ Goto("apply", "a_begin")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Begin the durable transition (fence.Begin, state.go 15219):
\* the generation fence's write side is taken and dropped at once, which
\* waits for a header pin to be released."
\* Literally: "apply is at a_begin and no pin is held; apply goes to a_lockW."
ApplyBegin ==
    /\ pc["apply"] = "a_begin"
    /\ Free("pin")
    /\ Goto("apply", "a_lockW")
    /\ UNCHANGED <<cur, batch, snap, cand, res, owner>> /\ UNCHANGED ApplyVars

\* In English: "Take transactionEventMutex (the writer mutex)."
\* Literally: "apply is at a_lockW and takes tem; it goes to a_check."
ApplyLockW ==
    /\ pc["apply"] = "a_lockW"
    /\ Take("apply", "tem")
    /\ Goto("apply", "a_check")
    /\ UNCHANGED <<cur, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "The tip check [D1]: the in-memory tip and the durable tip
\* are still the snapshot and the block is still on the chain; otherwise the
\* chunk is stale, the batch is dropped and the pipeline restarts."
\* Literally: "apply is at a_check; if cur and dur are snap and cand is on
\*   the chain, go to a_prepub under the mutation, else a_submit; otherwise
\*   release tem, empty the batch and go to a_idle."
ApplyCheck ==
    /\ pc["apply"] = "a_check"
    /\ IF cur = snap /\ dur = snap /\ cand \in Range(chain)
       THEN /\ Goto("apply", IF "PublishBeforeCommit" \in Mut
                             THEN "a_prepub" ELSE "a_submit")
            /\ UNCHANGED <<owner, batch>>
       ELSE /\ Release({"tem"})
            /\ batch' = <<>>
            /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<cur, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Mutation: publish the chunk's tip before it commits."
\* Literally: "apply is at a_prepub, ls is free and no reader holds it;
\*   with t the snapshot extended by cand, cur, gen, csnap, tsnap and pubSet
\*   record a full publication of t, and the checks are updated; apply goes
\*   to a_submit."
ApplyPrePub ==
    /\ pc["apply"] = "a_prepub"
    /\ Free("ls") /\ rlocks = {}
    /\ LET t == Append(snap, cand) IN
       /\ cur' = t
       /\ gen' = gen + 1
       /\ csnap' = gen + 1
       /\ tsnap' = [gen |-> gen + 1, tip |-> t]
       /\ pubSet' = pubSet \cup {t}
       /\ okDurable' = (okDurable /\ t = dur)
       /\ okMono' = (okMono /\ Len(t) >= Len(tsnap.tip))
    /\ okChunk' = (okChunk /\ cand \in Range(applyLog))
    /\ Goto("apply", "a_submit")
    /\ UNCHANGED <<chain, nextId, dur, owner, rlocks, queue, res, out, wjob,
                   wi, wcom, wset, open, lane, evHist, applyLog, setHas, batch,
                   snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "Submit the chunk job to the pool and wait for it."
\* Literally: "apply is at a_submit; queue next appends a chunk job for
\*   cand on snap; apply goes to a_wait."
ApplySubmit ==
    /\ pc["apply"] = "a_submit"
    /\ queue' = Append(queue, [kind |-> "chunk", own |-> "apply",
                               blk |-> cand, base |-> snap, fence |-> FALSE])
    /\ Goto("apply", "a_wait")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, undoQ, sj,
                   rres, rcg, closed, okDurable, okMono, okChunk, okPost,
                   okPostCom, okSets, okExcl>>

\* In English: "The result arrives. Stale: release the mutex and restart.
\* Committed: release the mutex (in the fix, keep it until published) and
\* go publish."
\* Literally: "apply is at a_wait and its result is set; the result is
\*   cleared; if stale, release tem, empty the batch and go idle; else
\*   release tem unless PublishInWriter, and go to a_pub1 (or idle when the
\*   tip was published before the commit)."
ApplyResult ==
    /\ pc["apply"] = "a_wait"
    /\ res["apply"] # "none"
    /\ res' = [res EXCEPT !["apply"] = "none"]
    /\ IF res["apply"] = "stale"
       THEN /\ Release({"tem"}) /\ batch' = <<>> /\ Goto("apply", "a_idle")
       ELSE /\ IF "PublishInWriter" \in Mut THEN UNCHANGED owner
                                             ELSE Release({"tem"})
            /\ UNCHANGED batch
            /\ Goto("apply", IF "PublishBeforeCommit" \in Mut
                             THEN "a_idle" ELSE "a_pub1")
    /\ UNCHANGED <<cur, snap, cand>> /\ UNCHANGED ApplyVars

\* In English: "Publish the chunk's tip [D3]: ls.Lock, currentTip, the
\* consensus pointer."
\* Literally: "apply is at a_pub1; Pub1 of snap extended by cand, cause
\*   apply; okChunk next requires cand in applyLog; apply goes to a_pub2."
ApplyPub1 ==
    /\ pc["apply"] = "a_pub1"
    /\ Pub1("apply", Append(snap, cand), "apply")
    /\ okChunk' = (okChunk /\ cand \in Range(applyLog))
    /\ Goto("apply", "a_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okPost, okPostCom, okSets, okExcl>>

\* In English: "The tip pointer; unlock (and in the fix the writer mutex);
\* the tip event is then published with no lock held."
\* Literally: "apply is at a_pub2; Pub2; release ls and tem where held;
\*   apply goes idle."
ApplyPub2 ==
    /\ pc["apply"] = "a_pub2"
    /\ Pub2
    /\ Release({"ls", "tem", "rbm"} \cap Holds("apply"))
    /\ Goto("apply", "a_idle")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, rlocks, queue, res,
                   out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
                   setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "The in-memory tip is not the durable one, or the durable
\* ledger is not on the chain (a rollback raced this goroutine): the chain
\* iterator's rollback (processChainIteratorRollback, state.go 5840-5905)
\* takes the mutex, rolls the ledger back to its common ancestor with the
\* chain, emits undo events for the durable blocks it removes (read from
\* the durable tip), and publishes. The pipeline restart that precedes it
\* is abstracted."
\* Literally: "apply is idle, cur differs from dur or dur is not a prefix
\*   of chain, the gather lock is free (the iterator reads the chain under
\*   it); apply takes tem, drops its batch and goes to a_heal."
ApplyHeal ==
    /\ pc["apply"] = "a_idle"
    /\ cur # dur \/ ~IsPrefix(dur, chain)
    /\ Free("gather")
    /\ Free("rbm") /\ Free("tem")
    /\ owner' = [owner EXCEPT !["rbm"] = "apply", !["tem"] = "apply"]
    /\ batch' = <<>>
    /\ Goto("apply", "a_heal")
    /\ UNCHANGED <<cur, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Truncate the durable ledger to its common ancestor with the
\* chain, and queue the undo events of what it removed."
\* Literally: "with n the common prefix length of dur and chain, dur next
\*   is its first n blocks and the undo queue of apply is the undo events
\*   of dur above n."
ApplyHealTrunc ==
    /\ pc["apply"] = "a_heal"
    /\ LET n == Common(dur, chain) IN
       /\ dur' = SubSeq(dur, 1, n)
       /\ undoQ' = [undoQ EXCEPT !["apply"] = UndoAbove(dur, n)]
       /\ setHas' = setHas \ Range(SubSeq(dur, n + 1, Len(dur)))
    /\ Goto("apply", "a_healU")
    /\ UNCHANGED <<chain, nextId, cur, gen, csnap, tsnap, pubSet, owner, rlocks,
                   queue, res, out, wjob, wi, wcom, wset, open, lane, evHist,
                   applyLog, batch, snap, cand, rbP, rbTip, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Emit the undo events, mutex held, then publish."
\* Literally: "if the undo queue of apply is not empty and the lane has
\*   room, move its head to the lane and to evHist; otherwise go to
\*   a_heal1."
ApplyHealUndo ==
    /\ pc["apply"] = "a_healU"
    /\ IF undoQ["apply"] # <<>>
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, Head(undoQ["apply"]))
            /\ evHist' = Append(evHist, Head(undoQ["apply"]))
            /\ undoQ' = [undoQ EXCEPT !["apply"] = Tail(undoQ["apply"])]
            /\ UNCHANGED pc
       ELSE /\ Goto("apply", "a_heal1")
            /\ UNCHANGED <<lane, evHist, undoQ>>
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
                   rlocks, queue, res, out, wjob, wi, wcom, wset, open,
                   applyLog, setHas, batch, snap, cand, rbP, rbTip, sj, rres,
                   rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Publish the durable tip as a rollback."
\* Literally: "Pub1 of dur by apply for cause rollback; go to a_pub2."
ApplyHeal1 ==
    /\ pc["apply"] = "a_heal1"
    /\ Pub1("apply", dur, "rollback")
    /\ Goto("apply", "a_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "Nothing left to apply and nothing else will change the
\* chain or the ledger: the goroutine ends (Close cancels it)."
\* Literally: "apply is idle, cur is dur, the batch is empty, the chain is
\*   cur, and ext, peer and recov are done; apply goes to done."
ApplyDone ==
    /\ pc["apply"] = "a_idle"
    /\ cur = dur /\ batch = <<>> /\ chain = cur
    /\ pc["ext"] = "done" /\ pc["peer"] = "done" /\ pc["recov"] = "done"
    /\ Goto("apply", "done")
    /\ UNCHANGED <<cur, owner, batch, snap, cand, res>> /\ UNCHANGED ApplyVars

\* In English: "Any step of the apply goroutine."
\* Literally: "the disjunction of its actions."
Apply == ~ReplayBusy /\
         (ApplyGather \/ ApplyStart \/ ApplyBegin \/ ApplyLockW \/ ApplyCheck
          \/ ApplyPrePub \/ ApplySubmit \/ ApplyResult \/ ApplyPub1
          \/ ApplyPub2 \/ ApplyHeal \/ ApplyHealTrunc \/ ApplyHealUndo
          \/ ApplyHeal1 \/ ApplyDone)

-----------------------------------------------------------------------------
(* The peer-driven rollback [D4] *)

\* In English: "The variables most peer steps leave alone."
\* Literally: "a tuple of variables."
PeerVars == <<nextId, dur, gen, csnap, tsnap, pubSet, rlocks, out, wjob, wi,
              wcom, wset, open, applyLog, setHas, batch, snap, cand, sj, rres,
              rcg, closed, okDurable, okMono, okChunk, okPost, okPostCom,
              okSets>>

\* In English: "A rollback to height p below the chain tip. A chain-sync
\* rollback (PeerKind peer) is reached with chainsyncMutex held; it takes
\* rollbackMutex. A replay-recovery rewind (PeerKind replay) runs on the
\* apply goroutine, which must be idle, and takes rollbackMutex only. Or no
\* rollback happens."
\* Literally: "peer is idle; either the chain is not empty, some p below
\*   its length becomes rbP of peer, rbm is free and becomes peer's, and
\*   for a chain-sync rollback intake is free and becomes peer's too, for a
\*   recovery the apply goroutine is idle; peer goes to p_begin; or it goes
\*   to done."
PeerStart ==
    /\ pc["peer"] = "p_idle"
    /\ \/ /\ Len(chain) >= 1
          /\ \E p \in 0..(Len(chain) - 1) :
                rbP' = [rbP EXCEPT !["peer"] = p]
          /\ Free("rbm")
          /\ IF PeerKind = "peer"
             THEN /\ Free("intake")
                  /\ owner' = [owner EXCEPT !["intake"] = "peer",
                                            !["rbm"] = "peer"]
             ELSE /\ pc["apply"] = "a_idle"
                  /\ owner' = [owner EXCEPT !["rbm"] = "peer"]
          /\ Goto("peer", "p_begin")
       \/ /\ Goto("peer", "done") /\ UNCHANGED <<owner, rbP>>
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Begin the durable transition (the generation fence's write
\* side, taken and dropped: it waits for a header pin to be released)."
\* Literally: "peer is at p_begin and no pin is held; a chain-sync rollback
\*   goes to p_gather, a recovery to its first lock."
PeerBegin ==
    /\ pc["peer"] = "p_begin"
    /\ Free("pin")
    /\ Goto("peer", IF PeerKind = "peer" THEN "p_gather" ELSE FirstLock)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, owner>>
    /\ UNCHANGED PeerVars

\* In English: "Take blockPipelineGatherMutex's write side for the rest of
\* the rollback (a chain-sync rollback only)."
\* Literally: "peer is at p_gather and takes gather; it goes to its first
\*   lock."
PeerGather ==
    /\ pc["peer"] = "p_gather"
    /\ Take("peer", "gather")
    /\ Goto("peer", FirstLock)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Take blockInsertMutex (state.go 5504, replay_recovery.go 1118
\* and 1290), which excludes every chain insert; under FetchNotIns,
\* chainsyncBlockfetchMutex instead, as at 9c3aae104."
\* Literally: "peer is at p_lockF and takes ins (fetch under the mutation);
\*   it goes to p_lockW, or to AfterLocks under InsInsideWriter."
PeerLockF ==
    /\ pc["peer"] = "p_lockF"
    /\ Take("peer", IF "FetchNotIns" \in Mut THEN "fetch" ELSE "ins")
    /\ Goto("peer", IF "InsInsideWriter" \in Mut THEN AfterLocks ELSE "p_lockW")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Take transactionEventMutex; the preflight reads the
\* committed blocks above the point to undo."
\* Literally: "peer is at p_lockW and takes tem; its undo queue becomes the
\*   undo events of dur above rbP; it goes to AfterLocks, or to p_lockF
\*   under InsInsideWriter."
PeerLockW ==
    /\ pc["peer"] = "p_lockW"
    /\ Take("peer", "tem")
    /\ undoQ' = [undoQ EXCEPT !["peer"] = UndoAbove(dur, rbP["peer"])]
    /\ Goto("peer", IF "InsInsideWriter" \in Mut THEN "p_lockF" ELSE AfterLocks)
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "The preflight finishes a pending rollback intent first
\* (recoverRollbackIntentLocked, rollback_intent.go 475-552), which runs a
\* ledger rollback of its own: it waits for ls and the fence's write side
\* while holding what the caller holds. Only the wait is modelled."
\* Literally: "peer is at p_intent; ls is free with no read holder and no
\*   pin is held; peer goes to p_undo."
PeerIntent ==
    /\ pc["peer"] = "p_intent"
    /\ Free("ls") /\ rlocks = {} /\ Free("pin")
    /\ Goto("peer", "p_undo")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl, owner>>
    /\ UNCHANGED PeerVars

\* In English: "Emit each undo event on the ordered lane (blocking while it
\* is full), then truncate the chain and release both mutexes."
\* Literally: "peer is at p_undo; if its undo queue is not empty and the
\*   lane has room, the head moves to the lane and evHist; otherwise chain
\*   and rbTip next are the first rbP blocks, fetch and tem (only fetch in
\*   the fix) are released and peer goes to p_read. Either way okExcl notes a
\*   rollback act."
PeerUndo ==
    /\ pc["peer"] = "p_undo"
    /\ IF undoQ["peer"] # <<>>
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, Head(undoQ["peer"]))
            /\ evHist' = Append(evHist, Head(undoQ["peer"]))
            /\ undoQ' = [undoQ EXCEPT !["peer"] = Tail(undoQ["peer"])]
            /\ NoteRollbackAct
            /\ UNCHANGED <<chain, rbTip, owner, pc>>
       ELSE /\ chain' = SubSeq(chain, 1, rbP["peer"])
            /\ rbTip' = SubSeq(chain, 1, rbP["peer"])
            /\ Release((IF Fix THEN {"ins", "fetch"}
                                 ELSE {"ins", "fetch", "tem"})
                       \cap Holds("peer"))
            /\ NoteRollbackAct
            /\ Goto("peer", "p_read")
            /\ UNCHANGED <<lane, evHist, undoQ>>
    /\ UNCHANGED <<cur, queue, res, rbP>>
    /\ UNCHANGED PeerVars

\* In English: "Read currentTip: if it is the point, the ledger is done;
\* otherwise take rewardPrecomputeWriteMu briefly to bump the fences."
\* Literally: "peer is at p_read; if cur is rbTip, release every lock and
\*   go to done; otherwise fence is free and peer goes to p_lockW2 in the
\*   target (not in the fix), else p_sub."
PeerRead ==
    /\ pc["peer"] = "p_read"
    /\ IF cur = rbTip
       THEN /\ Release(Holds("peer")) /\ Goto("peer", "done")
       ELSE /\ Free("fence")
            /\ Goto("peer", IF Single /\ ~Fix THEN "p_lockW2" ELSE "p_sub")
            /\ UNCHANGED owner
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Target: the truncation is a writer job."
\* Literally: "peer is at p_lockW2 and takes tem; it goes to p_sub."
PeerLockW2 ==
    /\ pc["peer"] = "p_lockW2"
    /\ Take("peer", "tem")
    /\ Goto("peer", "p_sub")
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Submit the truncation to the pool and wait."
\* Literally: "peer is at p_sub; queue next appends a truncation job to
\*   rbP; peer goes to p_wait."
PeerSub ==
    /\ pc["peer"] = "p_sub"
    /\ queue' = Append(queue, [kind |-> "trunc", own |-> "peer",
                               tgt |-> rbP["peer"], fence |-> FALSE])
    /\ Goto("peer", "p_wait")
    /\ UNCHANGED <<chain, cur, owner, res, lane, evHist, rbP, rbTip, undoQ,
                   okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "The truncation committed; release the writer mutex (target)
\* unless the fix publishes under it."
\* Literally: "peer is at p_wait with its result set; the result is
\*   cleared; tem is released if held, unless PublishInWriter; peer goes to
\*   p_pub1."
PeerResult ==
    /\ pc["peer"] = "p_wait"
    /\ res["peer"] # "none"
    /\ res' = [res EXCEPT !["peer"] = "none"]
    /\ IF "PublishInWriter" \in Mut THEN UNCHANGED owner
                                    ELSE Release({"tem"} \cap Holds("peer"))
    /\ Goto("peer", "p_pub1")
    /\ UNCHANGED <<chain, cur, queue, lane, evHist, rbP, rbTip, undoQ, okExcl>>
    /\ UNCHANGED PeerVars

\* In English: "Publish the truncation's tip [D4]."
\* Literally: "peer is at p_pub1; Pub1 of its truncation's tip, cause
\*   rollback; peer goes to p_pub2."
PeerPub1 ==
    /\ pc["peer"] = "p_pub1"
    /\ Pub1("peer", out["peer"].tip, "rollback")
    /\ Goto("peer", "p_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "Finish publishing and release every lock."
\* Literally: "peer is at p_pub2; Pub2; release every lock peer holds; peer
\*   goes to done."
PeerPub2 ==
    /\ pc["peer"] = "p_pub2"
    /\ Pub2
    /\ Release(Holds("peer"))
    /\ Goto("peer", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, rlocks, queue, res,
                   out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
                   setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Any step of the peer rollback."
\* Literally: "the disjunction of its actions."
Peer == PeerStart \/ PeerBegin \/ PeerGather \/ PeerLockF \/ PeerLockW
        \/ PeerIntent \/ PeerUndo \/ PeerRead
        \/ PeerLockW2 \/ PeerSub \/ PeerResult \/ PeerPub1 \/ PeerPub2

-----------------------------------------------------------------------------
(* The applied-state rollback [D5]: the mutex is held throughout. *)

\* In English: "The variables most reconciliation steps leave alone."
\* Literally: "a tuple of variables."
RecovVars == <<nextId, dur, gen, csnap, tsnap, pubSet, rlocks, out,
               wjob, wi, wcom, wset, open, applyLog, setHas, batch, snap, cand,
               rbTip, sj, rres, rcg, closed, okDurable, okMono, okChunk,
               okPost, okPostCom, okSets>>

\* In English: "Reconciliation picks an ancestor at height p and takes
\* rollbackMutex (withRollbackBoundary, state.go 12332)."
\* Literally: "either dur is not empty, some p below its length becomes
\*   rbP of recov, rbm is free and becomes recov's, and recov goes to
\*   q_begin; or recov does not run."
RecovStart ==
    /\ pc["recov"] = "q_idle"
    /\ \/ /\ Len(dur) >= 1
          /\ \E p \in 0..(Len(dur) - 1) : rbP' = [rbP EXCEPT !["recov"] = p]
          /\ Take("recov", "rbm")
          /\ Goto("recov", "q_begin")
       \/ /\ Goto("recov", "done") /\ UNCHANGED <<owner, rbP>>
    /\ UNCHANGED <<chain, cur, queue, res, lane, evHist, undoQ, okExcl>>
    /\ UNCHANGED RecovVars

\* In English: "Begin the durable transition: wait for a header pin."
\* Literally: "recov is at q_begin and no pin is held; recov goes to
\*   q_lock."
RecovBegin ==
    /\ pc["recov"] = "q_begin"
    /\ Free("pin")
    /\ Goto("recov", "q_lock")
    /\ UNCHANGED <<cur, owner, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Take the gather lock and then transactionEventMutex [D5]."
\* Literally: "recov is at q_lock; gather and tem are free and become
\*   recov's; recov goes to q_view."
RecovLock ==
    /\ pc["recov"] = "q_lock"
    /\ Free("gather") /\ Free("tem")
    /\ owner' = [owner EXCEPT !["gather"] = "recov", !["tem"] = "recov"]
    /\ Goto("recov", "q_view")
    /\ UNCHANGED <<cur, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Under the mutex, read currentTip and build the undo list
\* from the applied blocks above the ancestor up to that tip's height
\* (reconciliationUndoBlocks, block_event.go 882-930), then rewind the
\* primary chain to the ancestor."
\* Literally: "undoQ of recov next is the undo events of the first
\*   Min(Len(cur), Len(dur)) blocks of dur above rbP; chain next is its
\*   first rbP blocks."
RecovView ==
    /\ pc["recov"] = "q_view"
    /\ undoQ' = [undoQ EXCEPT !["recov"] =
                    UndoAbove(SubSeq(dur, 1, Min(Len(cur), Len(dur))),
                              rbP["recov"])]
    /\ chain' = SubSeq(chain, 1, Min(rbP["recov"], Len(chain)))
    /\ NoteRollbackAct
    /\ Goto("recov", "q_fence")
    /\ UNCHANGED <<cur, owner, queue, res, lane, evHist, rbP>>
    /\ UNCHANGED RecovVars

\* In English: "Bump the job fences under rewardPrecomputeWriteMu, with the
\*   writer mutex held (order: writer, then the job's leaf lock)."
\* Literally: "recov is at q_fence and fence is free; recov goes to q_sub."
RecovFence ==
    /\ pc["recov"] = "q_fence"
    /\ Free("fence")
    /\ Goto("recov", "q_sub")
    /\ UNCHANGED <<cur, owner, queue, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Submit the truncation; the mutex is already held (the
\* current code marks the context; the target writer must run a job for a
\* holder without taking its mutex again)."
\* Literally: "recov is at q_sub; queue next appends a truncation job to
\*   rbP of recov; recov goes to q_wait. Under NoReentry the writer takes
\*   its mutex again, which recov already holds."
RecovSub ==
    /\ pc["recov"] = "q_sub"
    /\ "NoReentry" \in Mut => Free("tem")
    /\ queue' = Append(queue, [kind |-> "trunc", own |-> "recov",
                               tgt |-> rbP["recov"], fence |-> FALSE])
    /\ Goto("recov", "q_wait")
    /\ UNCHANGED <<cur, owner, res, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "The truncation committed."
\* Literally: "recov is at q_wait with its result set; the result is
\*   cleared; recov goes to q_undo."
RecovResult ==
    /\ pc["recov"] = "q_wait"
    /\ res["recov"] # "none"
    /\ res' = [res EXCEPT !["recov"] = "none"]
    /\ Goto("recov", "q_undo")
    /\ IF "ReentryUnlocks" \in Mut THEN Release({"tem"})
                                     ELSE UNCHANGED owner
    /\ UNCHANGED <<cur, queue, lane, evHist, rbP, undoQ, okExcl>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Emit the undo events after the commit, mutex held."
\* Literally: "recov is at q_undo; if its undo queue is not empty and the
\*   lane has room, the head moves to the lane and evHist; otherwise recov
\*   goes to q_pub1."
RecovUndo ==
    /\ pc["recov"] = "q_undo"
    /\ IF undoQ["recov"] # <<>>
       THEN /\ Len(lane) < LaneCap
            /\ lane' = Append(lane, Head(undoQ["recov"]))
            /\ evHist' = Append(evHist, Head(undoQ["recov"]))
            /\ undoQ' = [undoQ EXCEPT !["recov"] = Tail(undoQ["recov"])]
            /\ NoteRollbackAct
            /\ UNCHANGED pc
       ELSE /\ Goto("recov", "q_pub1")
            /\ UNCHANGED <<lane, evHist, undoQ, okExcl>>
    /\ UNCHANGED <<cur, owner, queue, res, rbP>>
    /\ UNCHANGED <<chain, RecovVars>>

\* In English: "Publish the truncation's tip, mutex held."
\* Literally: "recov is at q_pub1; Pub1 of its truncation's tip, cause
\*   rollback; recov goes to q_pub2."
RecovPub1 ==
    /\ pc["recov"] = "q_pub1"
    /\ Pub1("recov", out["recov"].tip, "rollback")
    /\ Goto("recov", "q_pub2")
    /\ UNCHANGED <<chain, nextId, dur, tsnap, pubSet, rlocks, queue, res, out,
                   wjob, wi, wcom, wset, open, lane, evHist, applyLog, setHas,
                   batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed,
                   okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "Finish publishing; release gather, tem and ls."
\* Literally: "recov is at q_pub2; Pub2; release every lock recov holds;
\*   recov goes to done."
RecovPub2 ==
    /\ pc["recov"] = "q_pub2"
    /\ Pub2
    /\ Release(Holds("recov"))
    /\ Goto("recov", "done")
    /\ UNCHANGED <<chain, nextId, dur, cur, gen, csnap, rlocks, queue, res,
                   out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
                   setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
                   closed, okDurable, okMono, okChunk, okPost, okPostCom,
                   okSets, okExcl>>

\* In English: "Any step of the reconciliation rollback."
\* Literally: "the disjunction of its actions."
Recov == RecovStart \/ RecovBegin \/ RecovLock \/ RecovView \/ RecovFence
         \/ RecovSub \/ RecovResult
         \/ RecovUndo
         \/ RecovPub1 \/ RecovPub2

-----------------------------------------------------------------------------
(* Background submitters [D6] *)

\* In English: "The variables background submitter steps leave alone."
\* Literally: "a tuple of variables."
SubVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks, out,
             wjob, wi, wcom, wset, lane, evHist, applyLog, setHas, batch,
             snap, cand, rbP, rbTip, undoQ, rres, rcg, closed, okDurable,
             okMono, okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "Does submitter s open its transaction itself (the current
\* code, or the bypass mutation)?"
\* Literally: "Mode is not the single writer and FenceOutsideWriter is not a
\*   mutation, or BypassWriter is a mutation." In the owner plan a
\*   background job keeps its own transaction; FenceOutsideWriter models
\*   routing it through the writer while it holds the fence lock.
Direct == (~Single /\ "FenceOutsideWriter" \notin Mut)
          \/ "BypassWriter" \in Mut

\* In English: "A background submitter starts its next job, or ends after
\*   MaxJobs."
\* Literally: "s is idle; if fewer than MaxJobs are done, go to s_fence
\*   when direct or under FenceOutsideWriter, else s_lockW; otherwise go to
\*   done."
SubStart(s) ==
    /\ pc[s] = "s_idle"
    /\ IF sj[s] < MaxJobs
       THEN Goto(s, IF Direct \/ "FenceOutsideWriter" \in Mut
                    THEN "s_fence" ELSE "s_lockW")
       ELSE Goto(s, "done")
    /\ UNCHANGED <<owner, queue, res, open, sj>> /\ UNCHANGED SubVars

\* In English: "Take rewardPrecomputeWriteMu."
\* Literally: "s is at s_fence and takes fence; it goes to s_open when
\*   direct, else s_lockW."
SubFence(s) ==
    /\ pc[s] = "s_fence"
    /\ Take(s, "fence")
    /\ Goto(s, IF Direct THEN "s_open" ELSE "s_lockW")
    /\ UNCHANGED <<queue, res, open, sj>> /\ UNCHANGED SubVars

\* In English: "Current: open a write transaction on this goroutine."
\* Literally: "s is at s_open; open next adds s; s goes to s_commit."
SubOpen(s) ==
    /\ pc[s] = "s_open"
    /\ open' = open \cup {s}
    /\ Goto(s, "s_commit")
    /\ UNCHANGED <<owner, queue, res, sj>> /\ UNCHANGED SubVars

\* In English: "Commit; the post-commit steps (settle, queue compaction)
\* touch nothing modelled; release the lock."
\* Literally: "s is at s_commit; open next removes s; fence is released;
\*   its job count rises by one; s goes idle."
SubCommit(s) ==
    /\ pc[s] = "s_commit"
    /\ open' = open \ {s}
    /\ Release({"fence"})
    /\ sj' = [sj EXCEPT ![s] = sj[s] + 1]
    /\ Goto(s, "s_idle")
    /\ UNCHANGED <<queue, res>> /\ UNCHANGED SubVars

\* In English: "Target: take the writer mutex, submit the job."
\* Literally: "s is at s_lockW and takes tem; it goes to s_sub."
SubLockW(s) ==
    /\ pc[s] = "s_lockW"
    /\ Take(s, "tem")
    /\ Goto(s, "s_sub")
    /\ UNCHANGED <<queue, res, open, sj>> /\ UNCHANGED SubVars

\* In English: "Submit the job; it takes the fence lock inside unless s
\*   already holds it."
\* Literally: "s is at s_sub; queue next appends a background job whose
\*   fence flag says whether s does not hold fence; s goes to s_wait."
SubSub(s) ==
    /\ pc[s] = "s_sub"
    /\ queue' = Append(queue, [kind |-> "bg", own |-> s,
                               fence |-> owner["fence"] # s])
    /\ Goto(s, "s_wait")
    /\ UNCHANGED <<owner, res, open, sj>> /\ UNCHANGED SubVars

\* In English: "The job is done: release every lock and count it."
\* Literally: "s is at s_wait with its result set; the result is cleared;
\*   every lock s holds is released; its job count rises; s goes idle."
SubResult(s) ==
    /\ pc[s] = "s_wait"
    /\ res[s] # "none"
    /\ res' = [res EXCEPT ![s] = "none"]
    /\ Release(Holds(s))
    /\ sj' = [sj EXCEPT ![s] = sj[s] + 1]
    /\ Goto(s, "s_idle")
    /\ UNCHANGED <<queue, open>> /\ UNCHANGED SubVars

\* In English: "Any step of background submitter s."
\* Literally: "the disjunction of its actions."
Sub(s) == SubStart(s) \/ SubFence(s) \/ SubOpen(s) \/ SubCommit(s)
          \/ SubLockW(s) \/ SubSub(s) \/ SubResult(s)

-----------------------------------------------------------------------------
(* Pool workers [D1] [D2] *)

\* In English: "The variables worker steps leave alone."
\* Literally: "a tuple of variables."
WorkVars == <<chain, nextId, cur, gen, csnap, tsnap, pubSet, rlocks, batch,
              snap, cand, rbP, rbTip, undoQ, sj, rres, rcg, closed, okDurable,
              okMono, okChunk>>

\* In English: "Is job j valid at its commit: a chunk whose base is the
\* durable tip and whose block extends it on the chain (the in-transaction
\* GetTip check and the prev-hash check)?"
\* Literally: "dur is the job's base, and the base extended by its block is
\*   a prefix of chain."
ChunkValid(j) == dur = j.base /\ IsPrefix(Append(j.base, j.blk), chain)

\* In English: "An idle worker takes the next job from the queue."
\* Literally: "w is idle and the queue is not empty; w's job next is the
\*   head, the queue its tail, its step count 0 and commit flag FALSE; w goes
\*   to w_open."
WorkTake(w) ==
    /\ pc[w] = "w_idle"
    /\ queue # <<>>
    /\ wjob' = [wjob EXCEPT ![w] = Head(queue)]
    /\ queue' = Tail(queue)
    /\ wi' = [wi EXCEPT ![w] = 0]
    /\ wcom' = [wcom EXCEPT ![w] = FALSE]
    /\ Goto(w, "w_open")
    /\ UNCHANGED <<dur, owner, res, out, wset, open, lane, evHist, applyLog,
                   setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>

\* In English: "Begin the read-write transaction; a target background job
\* takes its fence lock inside the job."
\* Literally: "w is at w_open; open next adds the job's owner; w goes to
\*   w_fence for a fenced job, to w_post for a chunk under
\*   EventsBeforeCommit, else to w_commit."
WorkOpen(w) ==
    /\ pc[w] = "w_open"
    /\ open' = open \cup {wjob[w].own}
    /\ Goto(w, CASE wjob[w].fence -> "w_fence"
                 [] wjob[w].kind = "chunk" /\ "EventsBeforeCommit" \in Mut
                       -> "w_post"
                 [] OTHER -> "w_commit")
    /\ UNCHANGED <<dur, owner, queue, res, out, wjob, wi, wcom, wset, lane,
                   evHist, applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>

\* In English: "Take the fence lock inside the job (target background
\*   job)."
\* Literally: "w is at w_fence and takes fence; it goes to w_commit."
WorkFence(w) ==
    /\ pc[w] = "w_fence"
    /\ Take(w, "fence")
    /\ Goto(w, "w_commit")
    /\ UNCHANGED <<dur, queue, res, out, wjob, wi, wcom, wset, open, lane,
                   evHist, applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>

\* In English: "Run the body and commit. A stale chunk rolls back and
\* reports it. A truncation drops the durable blocks above its point and
\* reports what is left and what it removed."
\* Literally: "w is at w_commit; by the job's kind: a chunk that is not
\*   valid closes its transaction, reports stale and frees the worker; a
\*   valid chunk appends its block to dur and applyLog and stages its block
\*   for the live set; a truncation keeps dur's first tgt blocks, stages the
\*   removed ones for deletion and reports the rest; any other job only
\*   commits. Every commit closes the transaction and sets the commit flag; a
\*   truncation's commit is a rollback act for okExcl."
WorkCommit(w) ==
    /\ pc[w] = "w_commit"
    /\ LET j == wjob[w] IN
       CASE j.kind = "chunk" /\ ~ChunkValid(j) ->
              /\ open' = open \ {j.own}
              /\ res' = [res EXCEPT ![j.own] = "stale"]
              /\ wjob' = [wjob EXCEPT ![w] = NoJob]
              /\ Goto(w, "w_idle")
              /\ UNCHANGED <<dur, out, wcom, wset, applyLog>>
         [] j.kind = "chunk" ->
              /\ dur' = Append(dur, j.blk)
              /\ applyLog' = Append(applyLog, j.blk)
              /\ wset' = [wset EXCEPT ![w] = [add |-> {j.blk}, del |-> {}]]
              /\ open' = open \ {j.own}
              /\ wcom' = [wcom EXCEPT ![w] = TRUE]
              /\ res' = IF "PostAfterRelease" \in Mut
                        THEN [res EXCEPT ![j.own] = "ok"] ELSE res
              /\ Goto(w, IF wi[w] = Len(Steps(j.kind)) THEN "w_res"
                         ELSE "w_post")
              /\ UNCHANGED wjob /\ UNCHANGED out
         [] j.kind = "trunc" ->
              /\ LET keep == SubSeq(dur, 1, Min(j.tgt, Len(dur))) IN
                 /\ dur' = keep
                 /\ wset' = [wset EXCEPT ![w] =
                              [add |-> {},
                               del |->
                                 Range(SubSeq(dur, Len(keep) + 1, Len(dur)))]]
                 /\ out' = [out EXCEPT ![j.own] =
                              [tip |-> keep,
                               removed |-> IF Len(dur) > j.tgt
                                           THEN SubSeq(dur, j.tgt + 1, Len(dur))
                                           ELSE <<>>]]
              /\ open' = open \ {j.own}
              /\ wcom' = [wcom EXCEPT ![w] = TRUE]
              /\ Goto(w, "w_post")
              /\ UNCHANGED wjob /\ UNCHANGED <<res, applyLog>>
         [] OTHER ->
              /\ open' = open \ {j.own}
              /\ wcom' = [wcom EXCEPT ![w] = TRUE]
              /\ Goto(w, "w_post")
              /\ UNCHANGED wjob /\ UNCHANGED <<dur, res, out, wset, applyLog>>
    /\ UNCHANGED <<owner, queue, wi, lane, evHist, setHas, okPost,
                   okPostCom, okSets>>
    /\ UNCHANGED WorkVars
    /\ IF wjob[w].kind = "trunc" THEN NoteRollbackAct ELSE UNCHANGED okExcl

\* In English: "Run the next post-commit step in list order [D2]: sets
\* applies the batch to the live set; txEvents enqueues the Apply event
\* (blocking while the lane is full). Checks: the step is the canonical one
\* at its position, the commit happened, and the live set holds the block
\* when its event is enqueued."
\* Literally: "w is at w_post; with step the next of the job's steps:
\*   txEvents needs room on the lane and appends the Apply event to lane and
\*   evHist, checking the block is in setHas; sets applies the staged change
\*   to setHas; okPost checks the step against Canon, okPostCom that the job
\*   committed; the step count rises; w stays at w_post until the last step,
\*   then goes to w_res, or to w_commit when it has not committed yet."
WorkPost(w) ==
    /\ pc[w] = "w_post"
    /\ LET j    == wjob[w]
           step == Steps(j.kind)[wi[w] + 1]
           last == wi[w] + 1 = Len(Steps(j.kind))
       IN
       /\ IF step = "txEvents"
          THEN /\ Len(lane) < LaneCap
               /\ lane' = Append(lane, [k |-> "apply", b |-> j.blk])
               /\ evHist' = Append(evHist, [k |-> "apply", b |-> j.blk])
               /\ okSets' = (okSets /\ j.blk \in setHas)
               /\ UNCHANGED setHas
          ELSE /\ setHas' = IF step = "sets"
                             THEN (setHas \ wset[w].del) \cup wset[w].add
                             ELSE setHas
               /\ UNCHANGED <<lane, evHist, okSets>>
       /\ okPost' = (okPost /\ step = Canon(j.kind)[wi[w] + 1])
       /\ okPostCom' = (okPostCom /\ wcom[w])
       /\ wi' = [wi EXCEPT ![w] = wi[w] + 1]
       /\ Goto(w, IF ~last THEN "w_post"
                  ELSE IF wcom[w] THEN "w_res" ELSE "w_commit")
    /\ UNCHANGED <<dur, owner, queue, res, out, wjob, wcom, wset, open,
                   applyLog>>
    /\ UNCHANGED <<WorkVars, okExcl>>

\* In English: "Deliver the result to the waiting submitter and release a
\* fence lock taken inside the job."
\* Literally: "w is at w_res; the owner's result becomes ok (already set
\*   under PostAfterRelease for a chunk); every lock w holds is released; w's
\*   job becomes NoJob; w goes idle."
WorkResult(w) ==
    /\ pc[w] = "w_res"
    /\ res' = IF wjob[w].kind = "chunk" /\ "PostAfterRelease" \in Mut
              THEN res ELSE [res EXCEPT ![wjob[w].own] = "ok"]
    /\ Release(Holds(w))
    /\ wjob' = [wjob EXCEPT ![w] = NoJob]
    /\ Goto(w, "w_idle")
    /\ UNCHANGED <<dur, queue, out, wi, wcom, wset, open, lane, evHist,
                   applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>

\* In English: "After Shutdown closes the queue, an idle worker exits."
\* Literally: "w is idle, the pool is closed and the queue is empty; w goes
\*   to done."
WorkExit(w) ==
    /\ pc[w] = "w_idle"
    /\ closed /\ queue = <<>>
    /\ Goto(w, "done")
    /\ UNCHANGED <<dur, owner, queue, res, out, wjob, wi, wcom, wset, open,
                   lane, evHist, applyLog, setHas, okPost, okPostCom, okSets>>
    /\ UNCHANGED <<WorkVars, okExcl>>

\* In English: "Any step of worker w."
\* Literally: "the disjunction of its actions."
Work(w) == WorkTake(w) \/ WorkOpen(w) \/ WorkFence(w) \/ WorkCommit(w)
           \/ WorkPost(w) \/ WorkResult(w) \/ WorkExit(w)

-----------------------------------------------------------------------------
(* Header admission: chainsyncMutex, the generation pin, then the inner lock *)

\* In English: "The variables header-admission steps leave alone."
\* Literally: "a tuple of variables."
HdrVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, rlocks, queue,
             res, out, wjob, wi, wcom, wset, open, lane, evHist, applyLog,
             setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, rres, rcg,
             closed, okDurable, okMono, okChunk, okPost, okPostCom, okSets,
             okExcl>>

\* In English: "Header admission takes chainsyncMutex."
\* Literally: "hdr is idle and takes intake; it goes to h_pin."
HdrStart ==
    /\ pc["hdr"] = "h_idle"
    /\ Take("hdr", "intake")
    /\ Goto("hdr", "h_pin")
    /\ UNCHANGED HdrVars

\* In English: "Take the generation pin (the fence's shared side,
\* chainsync.go: a header crypto-verification pin)."
\* Literally: "hdr is at h_pin and takes pin; it goes to h_inner."
HdrPin ==
    /\ pc["hdr"] = "h_pin"
    /\ Take("hdr", "pin")
    /\ Goto("hdr", "h_inner")
    /\ UNCHANGED HdrVars

\* In English: "Under the pin, take chainsyncBlockfetchMutex (or, under
\* PinTakesIns, blockInsertMutex)."
\* Literally: "hdr is at h_inner and takes fetch (ins under the mutation);
\*   it goes to h_end."
HdrInner ==
    /\ pc["hdr"] = "h_inner"
    /\ Take("hdr", IF "PinTakesIns" \in Mut THEN "ins" ELSE "fetch")
    /\ Goto("hdr", "h_end")
    /\ UNCHANGED HdrVars

\* In English: "Admit the header and release everything."
\* Literally: "hdr is at h_end; it releases every lock it holds and ends."
HdrEnd ==
    /\ pc["hdr"] = "h_end"
    /\ Release(Holds("hdr"))
    /\ Goto("hdr", "done")
    /\ UNCHANGED HdrVars

\* In English: "Any step of header admission."
\* Literally: "the disjunction of its actions."
Hdr == HdrStart \/ HdrPin \/ HdrInner \/ HdrEnd

-----------------------------------------------------------------------------
(* Tip readers, the ordered-lane subscriber and Close *)

\* In English: "The variables reader, subscriber and Close steps leave
\*   alone."
\* Literally: "a tuple of variables."
OtherVars == <<chain, nextId, dur, cur, gen, csnap, tsnap, pubSet, owner,
               queue, res, out, wjob, wi, wcom, wset, open, evHist, applyLog,
               setHas, batch, snap, cand, rbP, rbTip, undoQ, sj, okDurable,
               okMono, okChunk, okPost, okPostCom, okSets, okExcl>>

\* In English: "An RLock reader reads currentTip under the read side; an
\* atomic reader (loadStateSnapshots) loads the consensus generation, then
\* the tip snapshot, and retries until the generations match."
\* Literally: "r is idle; in rlock mode ls is free, r joins rlocks and rres
\*   of r is cur; in atomic mode rcg of r is csnap; r goes to rd_end."
ReadStart(r) ==
    /\ pc[r] = "rd_idle"
    /\ IF ReaderMode = "rlock"
       THEN /\ Free("ls")
            /\ rlocks' = rlocks \cup {r}
            /\ rres' = [rres EXCEPT ![r] = cur]
            /\ UNCHANGED rcg
       ELSE /\ rcg' = [rcg EXCEPT ![r] = csnap]
            /\ UNCHANGED <<rlocks, rres>>
    /\ Goto(r, "rd_end")
    /\ UNCHANGED <<lane, closed>> /\ UNCHANGED OtherVars

\* In English: "The reader finishes: the RLock reader releases the read
\*   side; the atomic reader keeps the tip snapshot only when its generation
\*   matches the one it loaded."
\* Literally: "r is at rd_end; in rlock mode r leaves rlocks; in atomic
\*   mode, if tsnap's generation is rcg of r then rres of r is tsnap's tip; r
\*   goes idle."
ReadEnd(r) ==
    /\ pc[r] = "rd_end"
    /\ IF ReaderMode = "rlock"
       THEN /\ rlocks' = rlocks \ {r} /\ Goto(r, "rd_idle")
            /\ UNCHANGED <<rres, rcg>>
       ELSE /\ UNCHANGED <<rlocks, rcg>>
            /\ IF tsnap.gen = rcg[r]
               THEN /\ rres' = [rres EXCEPT ![r] = tsnap.tip]
                    /\ Goto(r, "rd_idle")
               ELSE /\ UNCHANGED rres
                    /\ Goto(r, "rd_idle")
    /\ UNCHANGED <<lane, closed>> /\ UNCHANGED OtherVars

\* In English: "The subscriber consumes the lane's head."
\* Literally: "sub is idle and the lane is not empty; lane next is its
\*   tail."
SubscriberTake ==
    /\ pc["sub"] = "u_idle"
    /\ lane # <<>>
    /\ lane' = Tail(lane)
    /\ UNCHANGED <<pc, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars

\* In English: "The goroutines that submit work are done."
\* Literally: "apply, peer and recov are done, and so is every submitter."
WritersDone ==
    /\ pc["apply"] = "done" /\ pc["peer"] = "done" /\ pc["recov"] = "done"
    /\ \A s \in Submitters : pc[s] = "done"

\* In English: "The subscriber ends once the lane is empty and nothing can
\*   publish."
\* Literally: "sub is idle, the lane is empty, WritersDone holds and every
\*   worker is done; sub goes to done."
SubscriberDone ==
    /\ pc["sub"] = "u_idle"
    /\ lane = <<>> /\ WritersDone /\ \A w \in Workers : pc[w] = "done"
    /\ Goto("sub", "done")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars

\* In English: "Close: once every writer has returned, shut the pool down
\* (no new task), then wait for every worker to exit."
\* Literally: "closer is idle and WritersDone holds; closed next is TRUE;
\*   closer goes to c_wait."
CloseShut ==
    /\ pc["closer"] = "c_idle"
    /\ WritersDone
    /\ closed' = TRUE
    /\ Goto("closer", "c_wait")
    /\ UNCHANGED <<lane, rlocks, rres, rcg>> /\ UNCHANGED OtherVars

\* In English: "Close returns once every worker has exited."
\* Literally: "closer is at c_wait and every worker is done; closer goes to
\*   done."
CloseJoin ==
    /\ pc["closer"] = "c_wait"
    /\ \A w \in Workers : pc[w] = "done"
    /\ Goto("closer", "done")
    /\ UNCHANGED <<lane, rlocks, rres, rcg, closed>> /\ UNCHANGED OtherVars

-----------------------------------------------------------------------------
\* In English: "Every goroutine but the readers has ended, and every reader
\* is between reads."
\* Literally: "every goroutine but the readers is at done and every reader
\*   is at rd_idle."
Terminated ==
    /\ \A p \in Procs \ Readers : pc[p] = "done"
    /\ \A r \in Readers : pc[r] = "rd_idle"

\* In English: "Some goroutine takes a step, or everything has ended and
\*   the state stutters."
\* Literally: "the disjunction of every action, and Terminated with vars
\*   unchanged."
Next ==
    \/ ExtAdd \/ ExtLockW \/ ExtLockI \/ ExtAddU \/ ExtDone \/ Apply \/ Peer
    \/ Recov \/ Hdr
    \/ \E s \in Submitters : Sub(s)
    \/ \E w \in Workers : Work(w)
    \/ \E r \in Readers : ReadStart(r) \/ ReadEnd(r)
    \/ SubscriberTake \/ SubscriberDone \/ CloseShut \/ CloseJoin
    \/ (Terminated /\ UNCHANGED vars)

\* In English: "Start in Init; every step is a Next step or changes
\*   nothing."
\* Literally: "Init and always [Next] over vars."
Spec == Init /\ [][Next]_vars

\* In English: "Every goroutine but the readers keeps taking an enabled
\* step (weak fairness); readers are not required to run."
\* Literally: "Spec, and weak fairness for the chain, apply, peer, recov,
\*   each submitter, each worker, the subscriber and Close."
FairSpec == Spec /\ WF_vars(ExtAdd \/ ExtLockW \/ ExtLockI \/ ExtAddU
                           \/ ExtDone)
            /\ WF_vars(Hdr) /\ WF_vars(Apply)
            /\ WF_vars(Peer) /\ WF_vars(Recov)
            /\ \A s \in Submitters : WF_vars(Sub(s))
            /\ \A w \in Workers : WF_vars(Work(w))
            /\ WF_vars(SubscriberTake \/ SubscriberDone)
            /\ WF_vars(CloseShut \/ CloseJoin)

-----------------------------------------------------------------------------
(* Properties *)

\* In English: "Submitters are interchangeable, and so are workers: TLC
\* checks one state of each family of renamed states."
\* Literally: "Perms is the set of permutations of Submitters together with
\*   those of Workers." Permutations(S) is every one-to-one map of S onto
\*   itself (module TLC).
Perms == Permutations(Submitters) \cup Permutations(Workers)

\* In English: "Locks are held by goroutines, open transactions belong to
\*   goroutines, the lane holds at most LaneCap events."
\* Literally: "every lock's owner is a goroutine or none; open is a subset
\*   of Procs; the lane's length is at most LaneCap."
TypeOK ==
    /\ \A l \in Locks : owner[l] \in Procs \cup {"none"}
    /\ open \subseteq Procs
    /\ Len(lane) <= LaneCap

\* In English: "At most one write transaction is open: the single writer."
\* Literally: "open has at most one element."
SingleWriter == Cardinality(open) <= 1

\* In English: "Block-apply and applied-state rollback transactions never
\* overlap."
\* Literally: "open contains not both apply and recov."
ApplyRecovExclusive == ~({"apply", "recov"} \subseteq open)

\* In English: "No rollback commits a truncation or emits an undo event
\* between a chunk's passed tip check and the end of its post-commit
\* steps."
\* Literally: "okExcl is TRUE."
RollbackExcluded == okExcl

\* In English: "Post-commit steps ran in each job's fixed order."
\* Literally: "okPost is TRUE."
PostOrder == okPost
\* In English: "Post-commit steps ran only after their commit."
\* Literally: "okPostCom is TRUE."
PostAfterCommit == okPostCom
\* In English: "The live set held each block before its Apply event."
\* Literally: "okSets is TRUE."
SetsBeforeEvents == okSets

\* In English: "Per block, the lane alternates Apply and Undo, starting with
\* Apply: no Undo of a block whose Apply was not published, no Apply twice."
\* Literally: "for every index i of evHist, with a and u the numbers of
\*   Apply and Undo events of the same block before i: an Apply has a = u,
\*   an Undo has a = u + 1."
CountBefore(i, kind, b) ==
    Cardinality({j \in 1..(i - 1) : evHist[j].k = kind /\ evHist[j].b = b})
\* In English: "Per block, the lane alternates Apply and Undo, starting
\*   with Apply."
\* Literally: "for every index i of evHist, with a and u the numbers of
\*   Apply and Undo events of the same block before i: an Apply has a = u, an
\*   Undo has a = u + 1."
EventsAlternate ==
    \A i \in 1..Len(evHist) :
        LET e == evHist[i]
            a == CountBefore(i, "apply", e.b)
            u == CountBefore(i, "undo", e.b)
        IN IF e.k = "apply" THEN a = u ELSE a = u + 1

\* In English: "Apply events are enqueued in the order their chunks
\* committed."
\* Literally: "the sequence of the blocks of Apply events in evHist is a
\*   prefix of applyLog."
IsApply(e) == e.k = "apply"
\* In English: "The blocks of the Apply events, in lane order."
\* Literally: "with a the subsequence of evHist whose events are Apply
\*   events, the sequence of their blocks."
ApplySeq == LET a == SelectSeq(evHist, IsApply) IN [i \in 1..Len(a) |-> a[i].b]
\* In English: "Apply events are enqueued in the order their chunks
\*   committed."
\* Literally: "ApplySeq is a prefix of applyLog."
ApplyInCommitOrder == IsPrefix(ApplySeq, applyLog)

\* In English: "Every publish named the durable tip at that moment."
\* Literally: "okDurable is TRUE."
PublishedIsDurable == okDurable

\* In English: "A chunk publishes only a block that committed."
\* Literally: "okChunk is TRUE."
ChunkPublishCommitted == okChunk

\* In English: "The published block number never decreases except through
\* a rollback (tip.Store.Publish's post-condition)."
\* Literally: "okMono is TRUE."
PublishMonotone == okMono

\* In English: "Whenever the embedded lock is free, currentTip is the
\* published tip snapshot and both snapshots carry one generation: an RLock
\* read and an atomic read see the same value."
\* Literally: "if ls is free then cur is tsnap's tip and csnap is tsnap's
\*   generation."
FieldMatchesSnapshot ==
    Free("ls") => (cur = tsnap.tip /\ csnap = tsnap.gen)

\* In English: "Every tip a reader read was fully published."
\* Literally: "for every reader r, rres of r is in pubSet."
ReadersSeePublished == \A r \in Readers : rres[r] \in pubSet

\* In English: "A goroutine waiting for a lock, or for a pool worker, holds
\* only locks earlier in the plan's order."
\* Literally: "by p's step: tem at the writer-lock steps and at an idle
\*   apply that must heal, db at the steps waiting for a result, ls at the
\*   publish steps, fetch at p_lockF, fence at the fence steps, none
\*   otherwise."
Wants(p) ==
    CASE pc[p] \in {"a_lockW", "p_lockW", "p_lockW2", "s_lockW", "q_lock",
                    "x_lockW"} -> "tem"
      [] pc[p] = "a_idle" /\ (cur # dur \/ ~IsPrefix(dur, chain)) -> "tem"
      [] pc[p] = "q_sub" /\ "NoReentry" \in Mut              -> "tem"
      [] pc[p] \in {"a_wait", "p_wait", "q_wait", "s_wait"}    -> "db"
      [] pc[p] \in {"a_pub1", "a_prepub", "a_heal1", "p_pub1",
                    "q_pub1", "p_intent"}                      -> "ls"
      [] pc[p] \in {"a_begin", "p_begin", "q_begin", "a_pub2", "p_pub2",
                    "q_pub2"}                                  -> "gf"
      [] pc[p] = "p_lockF" /\ "FetchNotIns" \in Mut           -> "fetch"
      [] pc[p] = "x_lockI"
         \/ (pc[p] = "p_lockF" /\ "FetchNotIns" \notin Mut)    -> "ins"
      [] pc[p] = "p_gather"                                    -> "gather"
      [] pc[p] = "h_idle"                                      -> "intake"
      [] pc[p] = "h_pin"                                       -> "pin"
      [] pc[p] = "h_inner" /\ "PinTakesIns" \in Mut           -> "ins"
      [] pc[p] = "h_inner"                                     -> "fetch"
      [] pc[p] \in {"p_read", "q_fence", "s_fence", "w_fence"} -> "fence"
      [] OTHER                                                 -> "none"
\* In English: "A goroutine waiting for a lock, or for a pool worker, holds
\*   only locks earlier in the plan's order."
\* Literally: "for every goroutine p that wants something, every lock p
\*   holds has a smaller rank than what it wants."
LockOrder ==
    \A p \in Procs : Wants(p) # "none" =>
        \A l \in Holds(p) : Rank[l] < Rank[Wants(p)]

\* In English: "No goroutine blocks on a full ordered lane while it, or the
\* submitter waiting for its job, holds a lock."
\* Literally: "the lane is full and p is at an undo step with undo events
\*   left, or p is a worker about to run its txEvents step."
BlockedOnLane(p) ==
    /\ Len(lane) = LaneCap
    /\ \/ pc[p] = "p_undo" /\ undoQ["peer"] # <<>>
       \/ pc[p] = "q_undo" /\ undoQ["recov"] # <<>>
       \/ pc[p] = "a_healU" /\ undoQ["apply"] # <<>>
       \/ p \in Workers /\ pc[p] = "w_post"
          /\ Steps(wjob[p].kind)[wi[p] + 1] = "txEvents"
\* In English: "No goroutine blocks on a full ordered lane while it, or the
\*   submitter waiting for its job, holds a lock."
\* Literally: "for every goroutine p blocked on the lane: p holds no lock
\*   and, if p is a worker, neither does its job's owner."
NoLockAcrossBlockingPublish ==
    \A p \in Procs : BlockedOnLane(p) =>
        /\ Holds(p) = {}
        /\ p \in Workers => Holds(wjob[p].own) = {}

\* In English: "The locks a header-admission goroutine holding the generation
\* pin may wait for: chainsyncBlockfetchMutex, and blockInsertMutex under the
\* PinTakesIns mutation."
\* Literally: "{fetch}, plus ins under PinTakesIns."
PinWants == IF "PinTakesIns" \in Mut THEN {"fetch", "ins"} ELSE {"fetch"}

\* In English: "Nobody waits for ls or the fence's write side (a durable
\* transition's begin, a publication) while holding a lock that a pin holder
\* may wait for: the pin holder would never release the pin."
\* Literally: "for every goroutine p waiting for ls or gf, p holds none of
\*   PinWants."
PinSafe ==
    \A p \in Procs : Wants(p) \in {"ls", "gf"} => Holds(p) \cap PinWants = {}

\* In English: "The writer never waits for its own mutex: a caller that
\* already holds it runs its job re-entrantly."
\* Literally: "no goroutine wants tem while owning it."
NoSelfWait == \A p \in Procs : ~(Wants(p) = "tem" /\ owner["tem"] = p)

\* In English: "A re-entrant job's return does not release the mutex its
\* caller still holds: the applied-state rollback holds the writer mutex
\* from its read to its publish."
\* Literally: "while recov is past its truncation job and before its
\*   publish ends, recov holds tem."
ReentryKeepsLock ==
    pc["recov"] \in {"q_undo", "q_pub1", "q_pub2"} => owner["tem"] = "recov"

\* In English: "Every post-commit step list ran to its end before the job
\* reported its result."
\* Literally: "a worker about to deliver its result has run every step of
\*   the canonical list."
StepsComplete ==
    \A w \in Workers :
        pc[w] = "w_res" => wi[w] = Len(Canon(wjob[w].kind))

\* In English: "No transaction's Apply event reached the lane before the
\* transaction committed."
\* Literally: "every Apply event in evHist names a block in applyLog."
EventsAfterCommit ==
    \A i \in 1..Len(evHist) :
        evHist[i].k = "apply" => evHist[i].b \in Range(applyLog)

\* In English: "No chain insert ran while a rollback held blockInsertMutex
\* (an action property: every step that adds a block finds ins free)."
\* Literally: "always, a step that changes nextId starts with ins free or
\*   held by the insert itself (the InsertUnderWriter mutation)."
InsertExcluded ==
    [][nextId' # nextId => owner["ins"] \in {"none", "ext"}]_vars

\* In English: "Once everything has run, the published tip is the durable
\* tip."
\* Literally: "Terminated implies tsnap's tip is dur."
ConvergedTip == Terminated => tsnap.tip = dur

\* In English: "Once everything has run, the subscriber's view of the lane
\* (blocks with more Applies than Undos) is the durable ledger."
\* Literally: "Terminated implies: the set of applied blocks b whose Apply
\*   count in evHist exceeds their Undo count equals the set of dur's
\*   blocks."
ConvergedEvents ==
    Terminated =>
        {b \in Range(applyLog) :
            CountBefore(Len(evHist) + 1, "apply", b)
              > CountBefore(Len(evHist) + 1, "undo", b)} = Range(dur)

\* In English: "Every submitted job completes and Close joins every worker."
\* Literally: "eventually always: the queue is empty and every worker has
\*   no job."
JobsComplete == <>[](queue = <<>> /\ \A w \in Workers : wjob[w] = NoJob)
\* In English: "The header admission completes: it is not deadlocked with a
\* rollback over the pin and the locks beneath it."
\* Literally: "eventually hdr is at done."
HdrAdmits == <>(pc["hdr"] = "done")
\* In English: "Close returns."
\* Literally: "eventually closer is at done."
CloseJoins == <>(pc["closer"] = "done")
=============================================================================
