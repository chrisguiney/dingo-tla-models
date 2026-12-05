# Glossary

Plain-language definitions, with a Go comparison where one helps.

**Action**
: One kind of step the system can take, such as `SendPing`. Written as
  conditions on the current state plus a description of the next state.
  Roughly a function that may or may not be allowed to run right now.

**Agency** (Ouroboros term)
: Which side of a mini-protocol is allowed to send the next message. In each
  state exactly one side has agency, or neither does (the done state).

**Behavior**
: One complete run of the system: a sequence of states from the initial state
  onwards. TLC checks every behavior.

**Candidate (chain-sync)** (Cardano term)
: The chain a peer is believed to be on, built from its `MsgRollForward` and
  `MsgRollBackward` messages. Dingo stages each delivered header as a
  candidate in chain selection and commits it once the ledger admits the
  header. See [model `chainsync-rollback-glue`](../specs/chainsync-rollback-glue/README.md).

**Config file (`.cfg`)**
: Tells TLC which spec to check, which invariants to test, and what values to
  use for constants.

**Counterexample / error trace**
: The sequence of states TLC prints when a rule breaks. The shortest path to
  the bug. Our raw material for Go tests.

**Data race** (Go term)
: Two goroutines access one variable, at least one writing, with nothing
  ordering the accesses. Go's race detector (`go test -race`) reports it. A
  model shows one as a read that can happen while a write is in progress; see
  [model `keepalive`](../specs/keepalive/README.md).

**Deadlock**
: A state where no action is possible but the system has not finished. TLC
  reports it by default.

**Cumulative stake distribution** (Cardano term)
: The stake distribution laid end to end: pools in ID order, each owning an
  interval as wide as its stake. A uniform sample then lands in a pool's
  interval with probability equal to its stake share. See
  [model `consensus-tachys`](../specs/consensus-tachys/README.md).

**Discard latch** (Dingo term)
: A connection and a count of abandoned block-fetch requests on it. While
  set, the ledger drops that connection's blocks, and each BatchDone counts
  it down, so late answers to a torn-down batch are not taken for the next.

**Distinct states**
: How many different states TLC found. A measure of model size, and of how
  many situations a test suite should think about.

**`ENABLED A`**
: True when action `A` could happen right now. The keep-alive model uses it
  to say "a timeout fires only when nothing else can happen".

**`[f EXCEPT ![k] = v]`**
: A copy of function `f` with key `k` changed to `v`. Inside, `@` means the
  old value of `f[k]`. Like copying a Go map and setting one key. For a
  record, `[r EXCEPT !.f = v]` changes field `f`, and `!.f[k]` one key of
  a function-valued field.

**Epoch nonce** (Cardano term)
: The random value every VRF check in an epoch uses. Each block folds its VRF
  output into an evolving nonce; a candidate copy stops following it a window
  of slots before the epoch ends, and the next epoch's nonce is made from that
  candidate. See [model `consensus-nonce`](../specs/consensus-nonce/README.md).

**Fairness**
: An assumption that a step which keeps being possible eventually happens.
  Needed for liveness checks. You will not need it for a while.

**Function (`[x \in S |-> e]`)**
: A mapping from every element of `S` to a value, like a Go map whose keys
  are fixed. `view[r]` looks one up. `[Roles -> States]` is the set of all
  such functions, used in type checks.

**Generation** (gOuroboros)
: A counter the protocol engine bumps on every state change. Comparing the
  generation when a message started arriving with the generation when it is
  admitted tells the engine whether the state moved in between.

**Guard**
: The conditions in an action that mention only current (unprimed)
  variables. The action can only happen when they are true.

**Invariant**
: A rule that must hold in every reachable state. The TLA+ version of an
  assertion that runs after every step of every possible run.

**`CASE`, `CHOOSE`**
: `CASE a -> x [] b -> y` is a switch statement. `CHOOSE t \in S : P(t)`
  picks an element of `S` satisfying `P`; use it only when exactly one does.

**Eventually always (`<>[]P`)**
: From some state on, P holds in every later state. A liveness property:
  "every block is eventually applied for good" is `<>[](local = produced)`.

**Modulo (`a % b`)**
: The remainder of `a` divided by `b`, from the `Naturals` module. `(now + 1)
  % 6 = 0` reads "the new time is a multiple of 6": a periodic tick.

**Leads to (`P ~> Q`)**
: Whenever P holds, Q holds then or at some later state. A liveness
  property: "every request is eventually answered" is `Asked ~> Answered`.

**Liveness**
: A property that something good **eventually** happens ("every ping is
  eventually answered"). Contrast with safety. Checked with `PROPERTY` in a
  config file.

**Model checking**
: Automatically exploring every reachable state of a model and checking rules
  in each. What TLC does.

**Module**
: One `.tla` file. Its name must match the file name.

**PlusCal**
: A pseudocode-style language that is translated into TLA+. Some people find
  it friendlier for algorithms. We write plain TLA+ here because protocol
  state machines map onto it directly.

**`PrintT(x)` and `ASSUME`**
: `PrintT` prints `x` and is always true. `ASSUME P` asks TLC to check `P`
  about the constants before doing anything else. Together they print tables
  from a model (`KeepAliveTable.tla`).

**`PROPERTY` (in a `.cfg`)**
: Checks a formula about whole behaviors, such as `[][P]_vars` ("every step
  satisfies `P`"), rather than about single states like `INVARIANT` does.

**Pipelining** (Ouroboros term)
: Sending further requests before the replies to earlier ones arrive, up to
  a limit, so one round trip carries several. The chain-sync client decides
  how many from its own tip and the tip the server reports.

**Prefetch** (Dingo term)
: Deep in catch-up, a second block-fetch range request sent on the active
  batch's connection before that batch finishes, so the peer always has the
  next range; promoted to the active batch when the current one completes.

**Primed variable (`x'`)**
: The value of `x` in the **next** state. `x' = x + 1` means "after this step,
  x is one bigger".

**Public leader schedule** (Ouroboros Tachys)
: A schedule anyone can compute that names exactly one pool for every slot,
  replacing Praos's private VRF lottery. See
  [model `consensus-tachys`](../specs/consensus-tachys/README.md).

**Quiet state**
: A state in which no goroutine is part-way through its work and no event
  is waiting to be handled. Some properties are only asked of quiet states,
  because in between the system is allowed to be inconsistent for a moment.

**`[1..n -> S]`**
: The set of all functions from 1..n to S, which in TLA+ are the sequences
  of length n over S.

**`RECURSIVE F(_)`**
: Declares an operator that calls itself, like a recursive Go function.
  Model `consensus-tachys`'s `Sum` adds up a set this way.

**Record (`[a |-> x, b |-> y]`)**
: A value with named fields, like a Go struct. `m.a` reads a field. The
  keep-alive model's messages are records with `type`, `cookie`, and
  `oversized` fields.

**Safety**
: A property that something bad **never** happens. Invariants are safety
  properties.

**SANY**
: The TLA+ parser. `bin/sany` checks syntax without running anything.

**Sequence (`<<a, b>>`)**
: An ordered list, used for inboxes. `Append(s, x)` adds to the end,
  `Head(s)` is the first element, `Tail(s)` is the rest, `Len(s)` the length,
  `<<>>` the empty one. Also used for tuples. Needs `EXTENDS Sequences`.
  `s \o t` joins two sequences, like `append(s, t...)` in Go.
  `SelectSeq(s, LAMBDA e : P)` keeps the elements for which `P` holds, in
  order, like a Go filter loop; `LAMBDA e : P` is an unnamed operator.
  `SubSeq(s, m, n)` is elements `m..n`, like `s[m-1:n]` in Go.

**Shadow fetch** (Dingo term)
: Near tip, Dingo sends the same block range to a second peer and takes
  whichever answers first; the other answer is discarded.
  `s \o t` joins two sequences, like `append(s, t...)` in Go. `s[i]` is the
  i-th element (from 1), and `SubSeq(s, m, n)` the elements m to n, like
  `s[m-1:n]` in Go; `SubSeq(s, 1, Len(s) - 1)` pops the last one.
  `SelectSeq(s, Test)` keeps, in order, the elements for which `Test` is
  TRUE, like a filter loop in Go; `LAMBDA e : ...` writes `Test` inline.

**`SUBSET S`**
: The set of all subsets of S. `\E D \in SUBSET S : A(D)` tries `A` with
  every subset, which is how a model lets the environment pick any set.

**Detach and Block policies** (Dingo term)
: What Dingo's event bus does with a subscriber whose buffer stays full.
  Detach (the default) closes and unsubscribes it after the delivery
  timeout, for good; Block keeps the publisher waiting until the subscriber
  drains, unsubscribes or the bus stops. See `specs/event-bus`.

**Pull loop, `Next(ctx)`** (Dingo design term)
: A background job written as a method that waits for one unit of work and
  returns it (`Next(ctx)`), called in a loop by a goroutine its caller owns
  and joins. Requests go into a pending slot under the component's own lock;
  `Next` returns an error once `ctx` is cancelled, which ends the loop. See
  `specs/ledgerstate-hdr` (`HdrEra`, `Mode = "pull"`).

**Watchdog goroutine** (Dingo design term)
: The block-fetch timeout as one long-lived goroutine owned by the fetch
  queue, instead of a `time.AfterFunc` callback per arm. It waits until the
  armed deadline passes, the deadline is re-armed or its context is
  cancelled, then runs the timeout handler under the fetch lock. The queue's
  `Close` cancels it and joins it after releasing the fetch lock: the handler
  may be waiting for that lock, so joining while holding it never returns.
  See `specs/ledgerstate-net` (`CloseStep = "dog"`).

**Connection recycle** (Dingo term)
: Asking the connection manager to close and reopen a peer connection
  (`ConnectionRecycleRequestedEvent`). The block-fetch timeout uses it on a
  range request still blocked in `RequestRange`: closing the connection is
  the only thing that makes that call return.

**Claim** (Dingo design term)
: One side's hold on a peer connection in the block-fetch request table:
  the batch side or the fork-candidate side. A candidate's claim takes a
  connection from the batch (the batch's claim *lapses* and its requests
  are released); a batch's claim waits until the candidate's claim and
  requests are gone. A request may begin only under a claim that is still
  current. See `specs/ledgerstate-net` (`LedgerStateBlockFetch.tla`).

**Takeover window** (Dingo design term)
: The time between a candidate's claim lapsing a batch and the batch's
  owner noticing. Today the candidate tears the batch down in its own lock
  hold, so there is no window; with separate locks the batch's owner tears
  it down at its next step (`reconcile`), or when the lapse wakes its
  stall goroutine. Callers that read the batch's state meanwhile see it
  still running.

**Seal** (Dingo design term)
: A flag set at the start of shutdown that stops new background work
  (continuations) without joining anything; the joins come last. Splitting
  "stop starting" from "wait for what runs" lets a goroutine that can still
  unblock others (the stall goroutine recycling a blocked request) outlive
  them.

**Owed value** (`Outcome`, Dingo design term)
: Work a call leaves for its caller to do after the caller releases its
  outermost lock: callbacks to run and events to publish. Returned as a
  value instead of being queued on a shared list, so it is settled exactly
  once and never under the lock.

**Writer preference** (Go term)
: Once a goroutine has called `Lock` on a `sync.RWMutex`, new `RLock` calls
  wait until that writer has had its turn. Two goroutines that each hold a
  read lock can then deadlock through a third one's pending `Lock`.

**Spec / specification**
: A TLA+ description of a system. Also the name we give the top-level formula,
  `Spec == Init /\ [][Next]_vars`.

**State**
: One value for every variable at one moment.

**State space explosion**
: The number of states grows very fast as constants grow. Keep constants as
  small as still shows the behavior you care about.

**Stuttering**
: A step where nothing changes. TLA+ always allows it; that is what the
  `[...]_vars` in `Spec` means.

**Table model**
: A model whose only state is one abstract input, such as a protocol
  version and an encoding shape. TLC checks every input once against an
  invariant that names the reference's rule, so the model is a decision
  table checked by machine. Used for codec rules, in `specs/cbor-codec` and
  `specs/ledger-codec`.

**TLC**
: The TLA+ model checker. `bin/tlc`.

**`UNCHANGED x`**
: Shorthand for `x' = x`. Every action must say what happens to every
  variable.

**`DOMAIN f`**
: The set of keys of a function or the indices of a sequence, like ranging
  over a map's keys in Go. `\E i \in DOMAIN lane : lane[i] = c` asks whether
  `c` is somewhere in the sequence `lane`.

**`S \subseteq T`**
: Every element of `S` is also in `T`.

**`CASE ... [] OTHER -> ...`**
: `OTHER` is the `default:` branch of a `CASE`.

**`CHECK_DEADLOCK FALSE`** (config)
: Tells TLC not to report a state with no next step as an error. Used when
  the model bounds its resources (connection ids, generations) and simply
  runs out of them.

**Symmetry (`SYMMETRY Perms`, `Permutations(S)`)** (config, module TLC)
: Tells TLC that renaming the elements of a set of model values (two
  interchangeable workers, say) gives an equivalent state, so it checks one
  state per family of renamings. `Permutations(S)` is every one-to-one map of
  `S` onto itself. Not allowed with liveness properties.

**`VIEW vw`** (config)
: Tells TLC which part of a state to fingerprint. Two states whose views are
  equal count as one, so a `VIEW` that leaves out a variable nothing reads
  (`act`) merges only states that behave the same. Used with `act`; it can
  hide a bug if the dropped part is ever read, so each config that sets one
  says why it is safe.

**`act`** (variable)
: A variable every action sets to a record naming the step it took, for the
  trace exporter (`scripts/model-traces.py`). `{input: ...}` is an input of
  the Go coordinator, `{perform: ...}` an effect the shell carried out,
  `{shell: ...}` and `{env: ...}` the rest. No action or property reads it.

**Refinement**
: One spec refines another when every behaviour of the first, seen through
  a mapping of its variables onto the second's, is a behaviour of the second
  (each step is a step of the second, or leaves the mapped variables
  unchanged). Like a subtype: anything the second promises, the first
  keeps.

**Action property (`[][A]_vars`)** (config `PROPERTY`)
: A rule about steps rather than states: "every step satisfies `A`". TLC
  checks it on every transition, so a violation is reported with the trace up
  to the offending step, like an invariant. Used for "a chain insert only
  happens while `blockInsertMutex` is free".

**Generation pin** (Dingo)
: The shared side of the publication fence, held by header admission while it
  waits for the block-fetch lock. A durable transition's `Begin` and a
  snapshot publication take the fence's write side and wait for every pin to
  be released, so nothing that a pin holder waits for may be held by a
  goroutine waiting for the fence's write side.

**Re-entrant job** (Dingo)
: A writer job run by a caller that already holds the writer mutex: the
  writer runs it without taking the mutex again, and the job's return leaves
  the mutex with its caller. A writer that locked again would wait on itself.

**Reachability probe** (`Probe` constant, `ProbeUnreached` invariant)
: A config that asks whether a named state can occur instead of whether a rule
  holds. The invariant says the state never holds, so TLC finding a violation
  means the state is reachable and its counterexample is the sequence of
  inputs that reaches it. A probe that passes shows the state is not reachable.
  The `*Bug.cfg` suffix marks the first kind.

**Nested bracket** (Dingo)
: The reward guard's rollback bracket (active count and generation raised on
  entry, lowered on exit) opened a second time by the same goroutine inside
  its own, when the tip-floor check after the first truncation rolls back
  again. Nothing else makes two brackets overlap, since one mutex serializes
  every rollback. The count then reaches two and the generation is even while
  a rollback is active.

**Enqueue on the owner** (Go design term)
: A commit callback or rollback hands work to a goroutine that its owner
  started and will join, by setting a flag or putting a task in a slot, and
  never starts a goroutine of its own. The send must not block while the caller
  holds a lock the owner's job needs, or the two wait for each other.

**Conflict abort** (`ConflictAbort`, Dingo)
: Badger fails one of two overlapping write transactions on the same rows at
  commit. The jobs model stands for it by letting a rollback's truncation
  commit while the epoch boundary's transaction is open; the boundary's
  transaction then fails and the block goroutine redoes the boundary.

**Published snapshot, `Publish(snapshot)`** (Dingo design term, `tip.Store`)
: The immutable record readers load: the tip, the tip's nonce, the epoch, era,
  protocol parameters, epoch cache and hard-fork transition as of one writer
  step. The single writer builds it whole and replaces the pointer in one
  call. A *partial snapshot* has some of those fields from another step (a
  test that sets only the tip, an apply published in two calls, a reader that
  takes the tip and the epoch from two loads). See `specs/ledgerstate-hdr`
  (`HdrStore`: `PubConsistent`, `PubNonceSound`, `ReaderConsistent`).

**Stale copy** (Dingo, block fetch)
: A fetched block whose request is no longer the batch's by the time its
  header verification returns. Its verification may already have written a
  deferred-header marker, so settling it must not discard a marker that
  another copy of the same block holds. See `specs/ledgerstate-hdr`
  (`HdrMarkers`, `Mut = {"Stale"}`).

**Rollover under the boundary** (`Rollover` feature, `ApplyStartRo`, `RolloverExcludesRollback`)
: The epoch rollover is a chunk with no block that holds the boundary turn from
  its admission to the end of its publication, so no rollback runs in between
  (`ledger/state.go` `withRollbackBoundary`). The gate checks that its base is
  still on the chain before it commits (`RolloverOnChain`). See
  `specs/ledgerstate-write` (`MachineRollover`).

**Sealed flag** (`Sealed`, `SealExcludesSwitch`)
: Close's `markClosed` stores a flag under the boundary turn; the fork switch's
  preflight refuses when it is set. The model has no variable for it: it reads
  the flag off the closer's step, which never goes back. See
  `specs/ledgerstate-write` (`MachineSeal`).

**Derived variable** (`RoTrack`)
: A variable whose next value is a function of the processes' steps and is set
  in one conjunct of `Next`, so no other action has to mention it. The
  rollover's state `ro` is one; it keeps the other actions' frames unchanged.

**Broadcast wake** (`Wake = "broadcast"`)
: How Go's `tip.Shell` wakes parked callers: the step that grants only changes
  the machine; a separate step swaps the shared channel for a fresh one and
  closes the old one; a waiter, in one lock hold, asks the machine whether it
  is granted and, if not, takes the current channel. The model keeps the
  channel as a per-waiter state (`open`, `closed`) and a count of swaps still
  owed (`specs/ledgerstate-leaf`, `specs/ledgerstate-write`).

**Lost wake**
: A waiter asleep on a channel that nothing will close, although what it waits
  for already happened. `NoLostWake` states that it is unreachable.

**Parent rule** (`ParentRule`)
: The write turn's admission rule in Go's `turns.Machine.RequestWithin`: a
  rollback's write request must name the boundary ticket that is held now (the
  same ticket, not one of the same kind), and the boundary cannot be left while
  a write that names it is held or queued. The model reads a ticket's identity
  as the goroutine that holds it (`specs/ledgerstate-write`, `WriteInsideBoundary`).

**Stale parent**
: A write request that names a boundary ticket that has ended while another
  boundary is held. A check that only asks "is some boundary held" lets it run
  inside the wrong boundary; the identity check refuses it.
**Send order** (`SendOrder`, `Sending`, `EventToItsRequest`)
: A block-fetch peer answers a connection's requests in the order they were
  sent. The coordinator cannot read that order off the begin order, because a
  step's effects are performed by the caller that stepped it, after its
  unlock. The design records it: the shell steps `Sending(ticket)` just before
  `RequestRange`, the requests machine gives the ticket the connection's next
  send sequence, and the shell calls `RequestRange` on a connection in that
  sequence (a per-connection turn, passed on when the call returns). An event
  whose request ID is unknown goes to the unbound request with the least
  sequence. See `specs/ledgerstate-net` (`ReleasedEndedEarly`, `SendFreeBug`).

**Send turn as machine state** (`SendOrder = "machine"`, `Called`, `MayCall`, `TurnNotLost`)
: The send order's turn moved from the shell into `requests.Machine`. For each
  connection the machine keeps `issued` (sends recorded), `next` (the number
  whose call may be made), `returned` (numbers above `next` that came back
  ahead of an earlier one) and the line (deleted when the connection is
  forgotten). The sender steps `Called(conn, n)` right after `RequestRange`
  returns, or for a send it never made; `next` moves past every consecutive
  returned number. `MayCall(conn, n)` (the line is gone, or `next = n`) is the
  view a waiting send reads, in the same lock hold as the shell's one change
  signal; it then waits on that signal (or its context). A step that changes the
  view swaps the signal under the lock and the old one is closed after the
  unlock, which wakes the waiters. See `specs/ledgerstate-net` (`Target`,
  `SendSplitReadBug`, `SendNeverMadeBug`).

**Never-made send**
: A `SendRange` whose caller's context ended (or whose shell closed) while it
  waited for its turn, so `RequestRange` was never called. It ends as a failed
  send and must still pass its turn, after its failure is applied: passed
  earlier, the peer's answer to the next send goes to the request that was never
  sent (`SendNeverEarlyBug`); not passed, every send behind it waits for ever
  (`SendNeverMadeBug`).

**Unbound request**
: A request whose `RequestRange` has not returned its ID to the coordinator
  (`Sent` not applied yet). The machine cannot match an event to it by ID, so
  it attributes the event by order. A released request that is still unbound
  stays a candidate until its own event is handled.

**Abandon** (`AbandonLate`, `AbandonOnlyWhileQueued`)
: A waiting turn request leaves the queue before it is granted
  (`turns.Machine.Abandon`; `ErrNotQueued` once granted). Dingo never abandons.
  The earlier model did, in states where the grant had already been made.

**Intent user** (`IntentUser`, `IntentHoldsBoundary`)
: A caller of the rollback-intent body (`rollback_intent.go`): it takes the
  boundary turn, then the write turn, both of kind `Intent`, and names no
  rollback's boundary.

**Refused submit** (`PoolRefuses`, `closed = "refused"`)
: A database operation submitted after `DatabaseWorkerPool.Shutdown`: the pool
  answers an error result. The goroutine that submitted it ends; the run was
  cut short by Close, so the convergence properties do not apply to it.

**Awaiting R9**
: A property about a post-commit step (event, set apply, publish ordering)
  that still runs from the database's `AfterCommit` or `OnFinish` callbacks in
  the code the model is pinned to. The refactor moves those steps to the tip
  commit in its R9 step; the property stays, the pin moves.

**`LET d == e IN body`**
: A local definition: `d` means `e` inside `body` only, like a local variable
  that is never reassigned. `LET T(x) == ... IN SelectSeq(s, T)` defines a
  test for `SelectSeq` on the spot.

**`WF_vars(A)`** (weak fairness)
: "If `A` stays enabled forever, it eventually happens." Put on each goroutine
  that must make progress, so a liveness property cannot fail only because
  that goroutine stopped taking steps.

**Handle** (tip shell)
: A value a `Start` method hands out and its owner ends with `End`: a turn
  ticket, a `Commit`, a `Transition`, a `Publication`, a `Pin`. Outstanding
  while handed out and not ended; a queued ticket and a parked writer count.
  development-guidelines 0.11.0: none is outstanding when the shell's `Close`
  returns (`NoHandleAfterClose`).

**Refusal** (tip shell `Close`; `refT`, `refH`, `Sealed` under `Close`)
: The shell's answer `ErrClosed` to a `Start` call after `Close` began, and to
  a ticket or parked writer still waiting when it began. Turn requests are
  refused at once; transitions, publications and pins once no turn is held
  (a rollback in its boundary still needs them). Under Q24b's one input
  (`OneInput`) everything is refused at once; that is sound because the
  producers were joined before (`CloseFindsIdle`).

**Fenced** (`fenced`, `Poison`, Go `Transition.Fence`)
: Permanent state of the tip shell after a rollback's nonce repair failed:
  the validation transition is ended, and no pin is granted again until
  restart. Replaces a transition left open for good, which `Close` would
  wait for forever.
  Two forms: `Transition.Fence()` (one input that ends the handle and sets
  the state) and `Shell.Fence()` followed by `Transition.End()`
  (`MachineFence`: the state belongs to the machine, the handle ends as
  usual; the fence must come first).

**Producers first** (`Ordered`, `Stopping`, `ApplyStopping`; Q24b)
: The close order of `LedgerState.Close`: stop and join everything that
  requests turns (the rollback sources, then the apply loop, which heals
  their stale publishes), so their write turns finish and publish, and only
  then let the tip shell refuse anything. Like closing a server's listeners
  and draining its handlers before closing the database they write to.

**Deadline** (`Deadline`, `ctxDone`, `DeadlineFire`; Q24b)
: The one `context` deadline `Close` computes and passes down. Modelled as a
  flag a timer sets at some point after Close began. A holder blocked on
  something only the deadline can end (a full ordered lane) must observe it
  and give up; a wait that cannot observe it can hang Close
  (`TipCloseOrderedIgnoreCtxBug`).
