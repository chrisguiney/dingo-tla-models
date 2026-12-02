--------------------- MODULE LedgerStateBlocksRefinement ---------------------
(***************************************************************************)
(* The blocks/ target against base (DESIGN-fetch-queue.md 35.11): what an  *)
(* observer of the ledger sees, the requests outstanding per connection   *)
(* and their owner, the connections a batch runs on, the requested        *)
(* candidate, the forks parked, the blocks on the chain, the queued       *)
(* range, the recycles and resyncs requested, must change only as base    *)
(* changes it. ObsNext lists base's observable steps: each is one BF hold  *)
(* of LedgerStateBlocks in base mode, and the Base config checks that base *)
(* takes no other. The target's extra steps must leave the observation    *)
(* unchanged (stutter) or be one of them.                                  *)
(*                                                                         *)
(* The mapping hides the takeover window: a batch whose claim a candidate  *)
(* took is not running, and its requests are not outstanding, from the    *)
(* candidate's claim on (base tears it down in that hold); the requested   *)
(* candidate is outstanding from its claim (base begins it in that hold).  *)
(* GaugeRefined drops the first half: the batch counts as running until    *)
(* the pump itself tears it down, as the batch-in-flight gauge and the     *)
(* capacity reading see it. 35.30 #3 is a named difference: a candidate   *)
(* taking the alternative's connection drops only the alternative (Take   *)
(* on pm.sh keeps the batch on its primary), where base tears it down.    *)
(***************************************************************************)
EXTENDS LedgerStateBlocks

\* In English: "The outstanding requests an observer sees: the table's
\* batch requests, without a lapsed batch's (hidden: base released them in
\* the candidate's hold), a lapsed alternative's, or a losing primary kept
\* reserved after a promotion (35.29: hidden from the promotion on, as if
\* the batch's completion had ended it), and the requested candidate's."
\* Literally: "AOut is the set of [c, o] for each such B request, with
\* [cq.rq.c, "C"] added if a candidate is requested."
HideLapsed(r) == \/ Lapsed(tbl, pm) /\ r.id \in {pm.tk, pm.shk}
                 \/ AltLapsed(tbl, pm) /\ r.id = pm.shk
                 \/ r.rs
AOut == {[c |-> r.c, o |-> "B"] : r \in {s \in tbl.rq : s.o = "B" /\ ~HideLapsed(s)}}
        \cup (IF cq.rq # NoQ THEN {[c |-> cq.rq.c, o |-> "C"]} ELSE {})

\* In English: "The connections a batch runs on: none while its claim has
\* lapsed (ABon), or as the pump's own state says (AGauge)."
\* Literally: "BatchConns is pm.c and pm.sh when on; ABon is it unless
\* Lapsed, without a lapsed alternative's; AGauge is it."
BatchConns == IF pm.on THEN {pm.c} \cup (IF pm.sh # None THEN {pm.sh} ELSE {}) ELSE {}
ABon == IF Lapsed(tbl, pm) THEN {}
        ELSE IF AltLapsed(tbl, pm) THEN BatchConns \ {pm.sh} ELSE BatchConns
AGauge == BatchConns

\* In English: "The requested candidate's connection, or None."
\* Literally: "AReq is cq.rq.c (None when no candidate is requested)."
AReq == cq.rq.c

\* In English: "The B and C parts of an outstanding set."
\* Literally: "OfB(S) and OfC(S) are the elements of S owned by B and C."
OfB(S) == {e \in S : e.o = "B"}
OfC(S) == {e \in S : e.o = "C"}

\* In English: "Base's observable steps, given the batch-connections
\* observation Bon (ABon or AGauge):
\*  Hdr    a range is queued;
\*  Begin  a batch begins on x, or its shadow on y, where nothing is
\*         outstanding [B1];
\*  Take   a candidate is requested on x: the one in flight is replaced,
\*         a batch using x is torn down with all its requests, and the
\*         candidate is outstanding on x, in one hold [B4]; in the target
\*         with AltLapse # "batch", on the alternative's x only the
\*         alternative goes (35.30 #3, a difference from base);
\*  Shrink batch requests end and the batch stops on some connections,
\*         blocks reach the chain, the range drains, a recycle and a
\*         resync may be requested; in the same hold the candidate may
\*         end (a fork may park), be discarded, or a fork be taken."
\* Literally: "ObsNext(Bon) is the disjunction of those cases, each with
\* every other observed value unchanged."
Others == <<cq.fe, ar.n, pm.hq, env.nrc, env.rsy>>
ObsNext(Bon(_)) ==
    LET B0 == OfB(AOut) B1 == OfB(AOut') C0 == OfC(AOut) C1 == OfC(AOut')
        bo == Bon(FALSE) bo1 == Bon(TRUE)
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
    \/ /\ IsTarget /\ AltLapse # "batch" /\ pm.on /\ pm.sh \in bo /\ pm.sh # pm.c
       /\ LET x == pm.sh IN
          /\ AReq' = x
          /\ AOut' = {e \in B0 : e.c # x} \cup {[c |-> x, o |-> "C"]}
          /\ bo1 = bo \ {x}
          /\ Others' = Others
    \/ /\ B1 \subseteq B0 /\ bo1 \subseteq bo
       /\ \/ C1 = C0 /\ AReq' = AReq /\ cq'.fe \in {cq.fe, cq.fe - 1}
          \/ C1 = {} /\ AReq' = None
       /\ ar'.n >= ar.n
       /\ pm'.hq \in {pm.hq, 0}
       /\ env'.nrc \in {env.nrc, env.nrc + 1}
       /\ env'.rsy \in {env.rsy, env.rsy + 1}

\* In English: "Bon as a function of which state, the current or the next."
\* Literally: "BonMapped(p) is ABon' if p else ABon; BonGauge likewise."
BonMapped(p) == IF p THEN ABon' ELSE ABon
BonGauge(p) == IF p THEN AGauge' ELSE AGauge

obs == <<AOut, ABon, AReq, Others>>
gobs == <<AOut, AGauge, AReq, Others>>

\* In English: "The target's observations change only as base's do, with
\* the takeover window hidden."
\* Literally: "BaseRefined: always, a step satisfies ObsNext(BonMapped) or
\* leaves obs unchanged."
BaseRefined == [][ObsNext(BonMapped)]_obs

\* In English: "The same with the batch-in-flight gauge as the pump sees
\* it: fails on the takeover window (35.10 difference 1)."
\* Literally: "GaugeRefined: the same with BonGauge and gobs."
GaugeRefined == [][ObsNext(BonGauge)]_gobs

\* In English: "The base shape of the observation: a batch request is
\* outstanding only on a connection the batch runs on, and nothing else is
\* outstanding on a connection a candidate is requested on."
\* Literally: "ObsInv: every B entry of AOut is on a connection in ABon, and
\* on the requested candidate's connection every entry is C."
ObsInv ==
    /\ \A e \in OfB(AOut) : e.c \in ABon
    /\ AReq # None => \A e \in AOut : e.c = AReq => e.o = "C"

\* In English: "A capacity caller reads what base would: the reading says
\* idle exactly when no batch runs (mapped) and none continues. Fails on
\* the takeover window (35.10 differences 1 and 8)."
\* Literally: "ReadMatchesBase: if P is free, the reading says idle exactly
\* when ABon is empty and no continuation is pending."
ReadMatchesBase == hold = None => (Rd.i <=> (ABon = {} /\ ~pm.cont))
=============================================================================
