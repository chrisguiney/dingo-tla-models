------------------- MODULE LedgerStateBlockFetchRefinement -------------------
(***************************************************************************)
(* The state-machine cut (LedgerStateBlockFetch) against base: the same    *)
(* observation and the same base steps as LedgerStateBlocksRefinement     *)
(* (ObsNext is that module's, restated over this spec's variables; base's *)
(* Base config checks base takes no other observable step). The cut's     *)
(* steps, its coordinator inputs and each performed effect, must leave the *)
(* observation unchanged or be one of base's steps.                        *)
(*                                                                         *)
(* No takeover window to hide: a candidate's claim lapses the batch inside *)
(* the claim's own step. Hidden as before: a reserved losing primary       *)
(* (35.29). Named difference as before: a candidate taking the             *)
(* alternative's connection drops only the alternative (35.30 #3).        *)
(* Effects performed after the step (the chain insert, a recycle, a       *)
(* resync) are observed when performed: each is one of base's Shrink       *)
(* steps with nothing else moving.                                         *)
(***************************************************************************)
EXTENDS LedgerStateBlockFetch

\* In English: "The outstanding requests an observer sees: the batch's,
\* without a reserved losing primary, and the requested candidate."
AOut == {[c |-> r.c, o |-> "B"] : r \in {s \in rq.out : s.o = "B" /\ ~s.rs}}
        \cup (IF cd.rq # NoQ THEN {[c |-> cd.rq.c, o |-> "C"]} ELSE {})

\* In English: "The connections a batch runs on."
ABon == IF bt.on THEN {bt.c} \cup (IF bt.sh # None THEN {bt.sh} ELSE {}) ELSE {}
AReq == cd.rq.c

OfB(S) == {e \in S : e.o = "B"}
OfC(S) == {e \in S : e.o = "C"}

\* In English: "Base's observable steps (LedgerStateBlocksRefinement
\* ObsNext): Hdr, Begin, Take, the 35.30 #3 Take on the alternative, and
\* Shrink."
Others == <<cd.fe, ch.n, bt.hq, env.nrc, env.rsy>>
ObsNext ==
    LET B0 == OfB(AOut) B1 == OfB(AOut') C0 == OfC(AOut) C1 == OfC(AOut')
        bo == ABon bo1 == ABon'
    IN
    \/ /\ bt.hq = 0 /\ bt'.hq = 1
       /\ AOut' = AOut /\ bo1 = bo /\ AReq' = AReq
       /\ <<cd'.fe, ch'.n, env'.nrc, env'.rsy>> = <<cd.fe, ch.n, env.nrc, env.rsy>>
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
    \/ /\ AltLapse # "batch" /\ bt.on /\ bt.sh \in bo /\ bt.sh # bt.c
       /\ LET x == bt.sh IN
          /\ AReq' = x
          /\ AOut' = {e \in B0 : e.c # x} \cup {[c |-> x, o |-> "C"]}
          /\ bo1 = bo \ {x}
          /\ Others' = Others
    \/ /\ B1 \subseteq B0 /\ bo1 \subseteq bo
       /\ \/ C1 = C0 /\ AReq' = AReq /\ cd'.fe \in {cd.fe, cd.fe - 1}
          \/ C1 = {} /\ AReq' = None
       /\ ch'.n >= ch.n
       /\ bt'.hq \in {bt.hq, 0}
       /\ env'.nrc \in {env.nrc, env.nrc + 1}
       /\ env'.rsy \in {env.rsy, env.rsy + 1}

obs == <<AOut, ABon, AReq, Others>>

\* In English: "The cut's observations change only as base's do."
BaseRefined == [][ObsNext]_obs

\* In English: "The base shape of the observation."
ObsInv ==
    /\ \A e \in OfB(AOut) : e.c \in ABon
    /\ AReq # None => \A e \in AOut : e.c = AReq => e.o = "C"

\* In English: "A capacity caller reads what base would once no publish is
\* pending: idle exactly when no batch runs and none continues. With the
\* takeover window gone this no longer fails (LedgerStateBlocks
\* TargetCapReadBug)."
ReadMatchesBase == ~PubPending => (Rd.i <=> (ABon = {} /\ ~bt.cont))
=============================================================================
