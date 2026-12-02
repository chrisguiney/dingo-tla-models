--------------------- MODULE LedgerStateBlocksRefinement ---------------------
(***************************************************************************)
(* Base's observable steps (DESIGN-fetch-queue.md 35.11): what an observer *)
(* of the ledger sees, the requests outstanding per connection and their  *)
(* owner, the connections a batch runs on, the requested candidate, the   *)
(* forks parked, the blocks on the chain, the queued range, the recycles  *)
(* and resyncs requested. ObsNext lists base's observable steps, each one *)
(* BF hold of LedgerStateBlocks; the Base config checks that base takes no *)
(* other. LedgerStateBlockFetchRefinement restates ObsNext over the       *)
(* state-machine cut's variables and checks the cut against it.           *)
(***************************************************************************)
EXTENDS LedgerStateBlocks

\* In English: "The outstanding requests an observer sees: the table's
\* batch requests and the requested candidate's."
\* Literally: "AOut is the set of [c, "B"] for each B request, with
\* [cq.rq.c, "C"] added if a candidate is requested."
AOut == {[c |-> r.c, o |-> "B"] : r \in {s \in tbl.rq : s.o = "B"}}
        \cup (IF cq.rq # NoQ THEN {[c |-> cq.rq.c, o |-> "C"]} ELSE {})

\* In English: "The connections a batch runs on."
\* Literally: "ABon is pm.c and pm.sh when on, else empty."
ABon == IF pm.on THEN {pm.c} \cup (IF pm.sh # None THEN {pm.sh} ELSE {}) ELSE {}

\* In English: "The requested candidate's connection, or None."
\* Literally: "AReq is cq.rq.c (None when no candidate is requested)."
AReq == cq.rq.c

\* In English: "The B and C parts of an outstanding set."
\* Literally: "OfB(S) and OfC(S) are the elements of S owned by B and C."
OfB(S) == {e \in S : e.o = "B"}
OfC(S) == {e \in S : e.o = "C"}

\* In English: "Base's observable steps:
\*  Hdr    a range is queued;
\*  Begin  a batch begins on x, or its shadow on y, where nothing is
\*         outstanding [B1];
\*  Take   a candidate is requested on x: the one in flight is replaced,
\*         a batch using x is torn down with all its requests, and the
\*         candidate is outstanding on x, in one hold [B4];
\*  Shrink batch requests end and the batch stops on some connections,
\*         blocks reach the chain, the range drains, a recycle and a
\*         resync may be requested; in the same hold the candidate may
\*         end (a fork may park), be discarded, or a fork be taken."
\* Literally: "ObsNext is the disjunction of those cases, each with every
\* other observed value unchanged."
Others == <<cq.fe, ar.n, pm.hq, env.nrc, env.rsy>>
ObsNext ==
    LET B0 == OfB(AOut) B1 == OfB(AOut') C0 == OfC(AOut) C1 == OfC(AOut')
        bo == ABon bo1 == ABon'
    IN
    \/ /\ pm.hq = 0 /\ pm'.hq = 1
       /\ AOut' = AOut /\ bo1 = bo /\ AReq' = AReq
       /\ <<cq'.fe, ar'.n, env'.nrc, env'.rsy>> = <<cq.fe, ar.n, env.nrc, env.rsy>>
    \/ \E x \in Conns :
         /\ ~\E e \in AOut : e.c = x
         /\ AOut' = AOut \cup {[c |-> x, o |-> "B"]}
         /\ \/ bo = {} /\ bo1 = {x}
            \/ bo # {} /\ bo1 = bo \cup {x}
         /\ AReq' = AReq /\ Others' = Others
    \/ \E x \in Conns :
         LET gone == IF x \in bo THEN B0 ELSE {e \in B0 : e.c = x} IN
         /\ AReq' = x
         /\ AOut' = (B0 \ gone) \cup {[c |-> x, o |-> "C"]}
         /\ bo1 = IF x \in bo THEN {} ELSE bo
         /\ Others' = Others
    \/ /\ B1 \subseteq B0 /\ bo1 \subseteq bo
       /\ \/ C1 = C0 /\ AReq' = AReq /\ cq'.fe \in {cq.fe, cq.fe - 1}
          \/ C1 = {} /\ AReq' = None
       /\ ar'.n >= ar.n
       /\ pm'.hq \in {pm.hq, 0}
       /\ env'.nrc \in {env.nrc, env.nrc + 1}
       /\ env'.rsy \in {env.rsy, env.rsy + 1}

obs == <<AOut, ABon, AReq, Others>>

\* In English: "Base's observations change only by ObsNext."
\* Literally: "BaseRefined: always, a step satisfies ObsNext or leaves obs
\* unchanged."
BaseRefined == [][ObsNext]_obs

\* In English: "The base shape of the observation: a batch request is
\* outstanding only on a connection the batch runs on, and nothing else is
\* outstanding on a connection a candidate is requested on."
\* Literally: "ObsInv: every B entry of AOut is on a connection in ABon, and
\* on the requested candidate's connection every entry is C."
ObsInv ==
    /\ \A e \in OfB(AOut) : e.c \in ABon
    /\ AReq # None => \A e \in AOut : e.c = AReq => e.o = "C"
=============================================================================
