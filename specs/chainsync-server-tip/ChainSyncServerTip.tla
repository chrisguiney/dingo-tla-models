------------------------- MODULE ChainSyncServerTip -------------------------
(***************************************************************************)
(* The tip Dingo's chain-sync server reports with each roll, and what a    *)
(* pipelining client does with it.                                         *)
(*                                                                         *)
(* Reference:                                                              *)
(*   [R1] ouroboros-consensus 136122cc666c                                 *)
(*        MiniProtocol/ChainSync/Server.hs 75, 89, 106-166: every          *)
(*        MsgRollForward, MsgRollBackward, MsgIntersectFound and           *)
(*        MsgIntersectNotFound carries ChainDB.getCurrentTip, read when    *)
(*        the message is sent.                                             *)
(*   [R2] ouroboros-consensus 136122cc666c Storage/ChainDB/API.hs 538-541: *)
(*        getCurrentTip is the head of getCurrentChain; 330-338: "All      *)
(*        blocks in the current chain fragment ... are valid"; 193-195:    *)
(*        the ChainDB only selects valid chains. The reported tip is the   *)
(*        tip of the validated selected chain.                             *)
(*   [R3] ouroboros-network 5f356486ab3e ChainSync/PipelineDecision.hs     *)
(*        103-136 pipelineDecisionMax: with nothing outstanding the client *)
(*        sends one unpipelined request when its tip equals the server's   *)
(*        reported tip, else pipelines; with n outstanding it collects     *)
(*        when cli + n >= srvTip or n >= omax, else pipelines.             *)
(*                                                                         *)
(* Dingo (origin/main bc5956337):                                          *)
(*   [D1] ouroboros/chainsync.go chainsyncServerRequestNext (1494): a      *)
(*        node-to-node or node-to-client roll forward the ledger has not   *)
(*        applied is held behind MsgAwaitReply (chainsyncServerAheadOf-    *)
(*        Ledger 1420) and served by chainsyncServerAwaitNext (1628) once  *)
(*        the ledger applies it. Dingo's primary chain admits blocks       *)
(*        before the ledger validates them (ARCHITECTURE.md "Block         *)
(*        ingestion and ledger execution"), so the applied ledger tip is   *)
(*        Dingo's tip of the validated selected chain.                     *)
(*   [D2] ouroboros/chainsync.go refreshTip (1406): the tip sent with a    *)
(*        roll is LedgerState.Tip(), the applied tip, raised to the block  *)
(*        being sent if that is above it. FindIntersect (1323), the        *)
(*        initial rollback (1512) use LedgerState.Tip() directly.          *)
(*                                                                         *)
(* One connection, one linear chain. The ledger applies the chain in      *)
(* order or rejects its next block, which discards it and everything      *)
(* after it. The client requests blocks by the reference pipelining rule. *)
(* Requests reach the server at once; replies are in flight in order.     *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    MaxH,      \* the most blocks the chain holds
    MaxId,     \* the most blocks ever made (bounds rejections)
    W,         \* the client's pipelining limit, omax in [R3]
    TipSource  \* "applied": Dingo [D2]; "chain": the primary chain tip,
               \* applied or not; "served": the block just sent

\* In English: "The larger of a and b."
\* Literally: "Max(a, b) is defined as: if a is at least b then a, else b."
Max(a, b) == IF a >= b THEN a ELSE b

VARIABLES
    chain,      \* the primary chain: a sequence of block ids, height i is
                \* chain[i]
    applied,    \* how many blocks of chain the ledger has applied
    nextId,     \* the id the next new block gets
    discarded,  \* ids of blocks the ledger rejected, and their descendants
    pos,        \* the height of the last block the server sent
    req,        \* requests the server has received and not answered
    resp,       \* rolls in flight: [h, tip, app, len], the block's height,
                \* the reported tip's height, and the applied height and
                \* chain length when it was sent
    cli,        \* the client's tip: the height of the last block it took
    n,          \* the client's outstanding requests
    srvTip,     \* the tip the last taken roll reported
    lastApp,    \* the applied height when the last taken roll was sent
    advertised  \* ids of every block any roll named as the tip

\* Literally: "vars is defined as the tuple of all twelve variables."
vars == <<chain, applied, nextId, discarded, pos, req, resp, cli, n,
          srvTip, lastApp, advertised>>

\* In English: "The tip a roll sent now reports, for the block at height h."
\* Literally: "TipFor(h) is defined as: in the case TipSource equals
\*   "applied", the larger of applied and h; in the case "chain", the
\*   length of chain; in the case "served", h."
TipFor(h) ==
    CASE TipSource = "applied" -> Max(applied, h)
      [] TipSource = "chain"   -> Len(chain)
      [] TipSource = "served"  -> h

\* In English: "The reference client's next step [R3]."
\* Literally: "Decision(k, c, s) is defined as: if k equals 0 then (if c
\*   equals s then "request" else "pipeline"); else if c + k is at least s
\*   or k is at least W then "collect", else "pipeline"."
Decision(k, c, s) ==
    IF k = 0 THEN IF c = s THEN "request" ELSE "pipeline"
    ELSE IF c + k >= s \/ k >= W THEN "collect" ELSE "pipeline"

\* In English: "An empty chain, nothing sent, the client at origin."
\* Literally: "Init is defined as: chain is the empty sequence, applied is
\*   0, nextId is 1, discarded is the empty set, pos is 0, req is 0, resp
\*   is the empty sequence, cli is 0, n is 0, srvTip is 0, lastApp is 0,
\*   and advertised is the empty set."
Init ==
    /\ chain = <<>>
    /\ applied = 0
    /\ nextId = 1
    /\ discarded = {}
    /\ pos = 0
    /\ req = 0
    /\ resp = <<>>
    /\ cli = 0
    /\ n = 0
    /\ srvTip = 0
    /\ lastApp = 0
    /\ advertised = {}

\* In English: "Chain selection adds a new block to the primary chain,
\* before the ledger has checked it [D1]."
\* Literally: "Grow is defined as: nextId is at most MaxId and the length
\*   of chain is less than MaxH; chain in the next state is chain with
\*   nextId appended, nextId in the next state is nextId + 1, and the other
\*   variables are unchanged."
Grow ==
    /\ nextId <= MaxId /\ Len(chain) < MaxH
    /\ chain' = Append(chain, nextId)
    /\ nextId' = nextId + 1
    /\ UNCHANGED <<applied, discarded, pos, req, resp, cli, n, srvTip,
                   lastApp, advertised>>

\* In English: "The ledger applies the next block."
\* Literally: "Apply is defined as: applied is less than the length of
\*   chain; applied in the next state is applied + 1, and the other
\*   variables are unchanged."
Apply ==
    /\ applied < Len(chain)
    /\ applied' = applied + 1
    /\ UNCHANGED <<chain, nextId, discarded, pos, req, resp, cli, n, srvTip,
                   lastApp, advertised>>

\* In English: "The ledger rejects the next block: it and every block after
\* it leave the chain."
\* `SubSeq(s, 1, k)` is the first k elements of s, like s[:k] in Go.
\* Literally: "Reject is defined as: applied is less than the length of
\*   chain; chain in the next state is the first applied elements of
\*   chain, discarded in the next state is discarded together with the set
\*   of chain[i] for i from applied + 1 to the length of chain, and the
\*   other variables are unchanged."
Reject ==
    /\ applied < Len(chain)
    /\ chain' = SubSeq(chain, 1, applied)
    /\ discarded' = discarded \cup {chain[i] : i \in (applied + 1)..Len(chain)}
    /\ UNCHANGED <<applied, nextId, pos, req, resp, cli, n, srvTip, lastApp,
                   advertised>>

\* In English: "The server answers a request with the next block, only once
\* the ledger has applied it [D1], reporting TipFor [D2]."
\* Literally: "Serve is defined as: req is greater than 0 and pos is less
\*   than applied; pos in the next state is pos + 1, req in the next state
\*   is req - 1, resp in the next state is resp with the record h pos + 1,
\*   tip TipFor(pos + 1), app applied and len the length of chain
\*   appended, advertised in the next state is advertised with
\*   chain[TipFor(pos + 1)] added, and the other variables are unchanged."
Serve ==
    /\ req > 0 /\ pos < applied
    /\ LET h == pos + 1
           t == TipFor(h)
       IN /\ resp' = Append(resp, [h |-> h, tip |-> t, app |-> applied,
                                   len |-> Len(chain)])
          /\ advertised' = advertised \cup {chain[t]}
    /\ pos' = pos + 1
    /\ req' = req - 1
    /\ UNCHANGED <<chain, applied, nextId, discarded, cli, n, srvTip,
                   lastApp>>

\* In English: "The client sends a request, pipelined or not [R3]."
\* Literally: "Send is defined as: Decision(n, cli, srvTip) is "request" or
\*   "pipeline"; n in the next state is n + 1, req in the next state is
\*   req + 1, and the other variables are unchanged."
Send ==
    /\ Decision(n, cli, srvTip) \in {"request", "pipeline"}
    /\ n' = n + 1
    /\ req' = req + 1
    /\ UNCHANGED <<chain, applied, nextId, discarded, pos, resp, cli,
                   srvTip, lastApp, advertised>>

\* In English: "The client takes the next roll and the tip it reports. An
\* unpipelined request is taken the same way: after it n is 1 and cli + 1
\* is at least srvTip, so the decision is "collect"."
\* `Head(s)` is s[1]; `Tail(s)` is s without its first element.
\* Literally: "Collect is defined as: n is greater than 0 and resp is not
\*   empty, and Decision(n, cli, srvTip) is "collect"; cli in
\*   the next state is Head(resp).h, srvTip is Head(resp).tip, lastApp is
\*   Head(resp).app, n is n - 1, resp is Tail(resp), and the other
\*   variables are unchanged."
Collect ==
    /\ n > 0 /\ resp /= <<>>
    /\ Decision(n, cli, srvTip) = "collect"
    /\ cli' = Head(resp).h
    /\ srvTip' = Head(resp).tip
    /\ lastApp' = Head(resp).app
    /\ n' = n - 1
    /\ resp' = Tail(resp)
    /\ UNCHANGED <<chain, applied, nextId, discarded, pos, req, advertised>>

\* In English: "Nothing left to make or apply: not a deadlock, the bounds
\* stop the chain."
\* Literally: "Idle is defined as: applied equals the length of chain, and
\*   nextId is greater than MaxId or the length of chain equals MaxH; and
\*   all variables are unchanged."
Idle ==
    /\ applied = Len(chain)
    /\ nextId > MaxId \/ Len(chain) = MaxH
    /\ UNCHANGED vars

\* Literally: "Next is defined as: Grow, or Apply, or Reject, or Serve, or
\*   Send, or Collect, or Idle."
Next == Grow \/ Apply \/ Reject \/ Serve \/ Send \/ Collect \/ Idle

\* In English: "The ledger keeps applying, the server keeps answering and
\* the client keeps asking and taking. Growing and rejecting need not
\* happen."
\* `WF_vars(A)`: an action that stays enabled is eventually taken.
\* Literally: "Fairness is defined as: weak fairness of Apply, Serve, Send
\*   and Collect."
Fairness ==
    /\ WF_vars(Apply) /\ WF_vars(Serve) /\ WF_vars(Send) /\ WF_vars(Collect)

\* Literally: "Spec is defined as: Init, and always [Next] on vars, and
\*   Fairness."
Spec == Init /\ [][Next]_vars /\ Fairness

-----------------------------------------------------------------------------
(* Properties *)

\* In English: "Every roll's tip is at or above the block it carries."
\* Literally: "TipCoversServed is defined as: for every i in the domain of
\*   resp, resp[i].tip is at least resp[i].h."
TipCoversServed == \A i \in DOMAIN resp : resp[i].tip >= resp[i].h

\* In English: "No roll names as the tip a block the ledger rejected, or a
\* descendant of one [R2]: the tip is on the valid chain."
\* Literally: "TipOnValidChain is defined as: advertised and discarded have
\*   no element in common."
TipOnValidChain == advertised \cap discarded = {}

\* In English: "Every roll reports the validated tip as of its sending,
\* the reference's getCurrentTip [R1][R2]."
\* Literally: "TipIsValidatedTip is defined as: srvTip equals lastApp, and
\*   for every i in the domain of resp, resp[i].tip equals resp[i].app."
TipIsValidatedTip ==
    /\ srvTip = lastApp
    /\ \A i \in DOMAIN resp : resp[i].tip = resp[i].app

\* In English: "Every roll reports the primary chain's tip. A probe: Dingo
\* fails it whenever its ledger lags its chain, which is the behaviour the
\* reference's validated tip also has."
\* Literally: "TipIsChainTip is defined as: for every i in the domain of
\*   resp, resp[i].tip equals resp[i].len."
TipIsChainTip == \A i \in DOMAIN resp : resp[i].tip = resp[i].len

\* In English: "A client below the window that knows of validated blocks it
\* has not asked for pipelines another request [R3]: the reported tip does
\* not hold it to one block per round trip."
\* Literally: "KeepsWindow is defined as: if n is less than W and cli + n
\*   is less than lastApp then Decision(n, cli, srvTip) equals "pipeline"."
KeepsWindow ==
    (n < W /\ cli + n < lastApp) => Decision(n, cli, srvTip) = "pipeline"

\* In English: "Every block the ledger applies reaches the client."
\* `P ~> Q` (leads to): whenever P holds, Q holds then or later.
\* Literally: "CatchesUp is defined as: for every k in 1 to MaxH, applied
\*   at least k leads to cli at least k."
CatchesUp == \A k \in 1..MaxH : (applied >= k) ~> (cli >= k)
=============================================================================
