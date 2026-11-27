--------------------------- MODULE DmqIngressOrder ---------------------------
(***************************************************************************)
(* The order in which Dingo's DMQ stack dedups, authenticates, records a  *)
(* pool's operational certificate counter, and admits a message, against   *)
(* the reference's single atomic step.                                     *)
(*                                                                         *)
(* The authenticator remembers the highest certificate counter it has      *)
(* recorded for each stake pool and refuses a message whose counter is     *)
(* lower, as invalid [G1]. How it checks is gOuroboros's (modelled there:  *)
(* MessageValidity, MessageIngress); this model takes one stake pool and   *)
(* asks only about the order of Dingo's calls.                             *)
(*                                                                         *)
(* The reference's mempool writer, for each received batch, drops a       *)
(* message already in the mempool as a duplicate before validating it,     *)
(* validates the rest, adds the valid ones, and a refused message records  *)
(* nothing; it does this in one transaction [R1][R2].                      *)
(*                                                                         *)
(* Dingo, for a local submission [D1]: the checks before authentication,  *)
(* then VerifyMessage, which records the counter at once [G1], then Add,   *)
(* which may refuse a duplicate or a full pool. For a peer's reply [D2]:  *)
(* the checks, a duplicate test with Has, PrepareMessages against a copy   *)
(* of the counters, its commit, which re-checks and records, then Add;    *)
(* these are separate steps and other admissions run between them.        *)
(*                                                                         *)
(* Messages 1 and 2 are the pool's, with counters 1 and 2. A refusal as    *)
(* invalid from a peer's reply ends that peer's connection [D2].           *)
(*                                                                         *)
(* Dingo with the duplicate fix [D3]: a local submission tests Has before  *)
(* VerifyMessage, and each worker whose authentication fails tests Has     *)
(* again, as a step of its own, and finishes as a duplicate if the pool    *)
(* now holds its message. The counter is still recorded before Add.        *)
(*                                                                         *)
(* Constants:                                                              *)
(*   Mode     "dingo", "fixed" or "reference"                              *)
(*   MaxPool  messages the pool holds at most                              *)
(*                                                                         *)
(* Sources. dmq-node and ouroboros-network as cited by the gOuroboros     *)
(* models' MessageIngress (specs/dmq/README.md, Part 6):                   *)
(*   [R1] ouroboros-network Mempool/Simple.hs 183-245: duplicates dropped *)
(*        before validation, valid ones added.                             *)
(*   [R2] dmq-node Validate.hs validateSig: the counter is recorded only   *)
(*        when the message is accepted.                                    *)
(* gOuroboros v0.220.4:                                                    *)
(*   [G1] protocol/common/authentication.go VerifyMessage 217-230 (via    *)
(*        verifyKESPeriodRotation 650-674, which records at once),         *)
(*        PrepareMessages 235-300 (commit re-checks then records).        *)
(* Dingo f4e9f6fb8:                                                        *)
(*   [D1] dmq/stack.go admit 461-469, addToPool 523-537.                   *)
(*   [D2] dmq/peer_sync.go acceptFromPeer 387-432.                         *)
(* Dingo fix/dmq-feeder-cursor 9d82f2ef4:                                  *)
(*   [D3] dmq/stack.go admit 467-478, heldOr 480-494; dmq/peer_sync.go     *)
(*        acceptFromPeer 387-456.                                          *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS Mode, MaxPool

\* In English: "Two messages of one stake pool; each id is its counter."
\* Literally: "Msgs is defined as the set holding 1 and 2."
Msgs == {1, 2}

\* In English: "The two workers: a local submission and a peer's reply."
\* Literally: "Workers is defined as the set holding "local" and "peer"."
Workers == {"local", "peer"}

VARIABLES
    pool,        \* the ids held
    ever,        \* ghost: every id ever held
    seen,        \* the counter the authenticator has recorded (0: none)
    w,           \* each worker: [st, m]
    dupInvalid,  \* ghost: a message the pool held was refused as invalid
    cut          \* ghost: the peer's connection ended

\* Literally: "vars is defined as the tuple of all six variables."
vars == <<pool, ever, seen, w, dupInvalid, cut>>

\* In English: "The larger of two numbers."
\* Literally: "Max(a, b) is defined as a if a >= b, else b."
Max(a, b) == IF a >= b THEN a ELSE b

\* In English: "The highest counter among messages ever held (0: none)."
\* Literally: "MaxEver is defined as 0 if ever is empty, else the m in ever
\*   that is at least every element of ever."
MaxEver == IF ever = {} THEN 0 ELSE CHOOSE m \in ever : \A n \in ever : m >= n

\* In English: "Every variable holds a value of the right kind."
\* Literally: "TypeOK is defined as: pool and ever are subsets of Msgs, seen
\*   is 0, 1 or 2, each worker is a record of a phase and an id or 0, and
\*   the flags are booleans."
TypeOK ==
    /\ pool \subseteq Msgs /\ ever \subseteq Msgs
    /\ seen \in 0..2
    /\ w \in [Workers -> [st : {"idle", "deduped", "verified", "failed",
                                "done"},
                          m : Msgs \cup {0}]]
    /\ dupInvalid \in BOOLEAN /\ cut \in BOOLEAN

\* Literally: "Init is defined as: the pool is empty, nothing recorded,
\*   both workers idle, and both flags FALSE."
Init ==
    /\ pool = {} /\ ever = {} /\ seen = 0
    /\ w = [x \in Workers |-> [st |-> "idle", m |-> 0]]
    /\ dupInvalid = FALSE /\ cut = FALSE

\* In English: "Worker x finishes; its message was refused as invalid.
\* For the peer that ends the connection."
\* Literally: "Invalid(x, m) is defined as: x becomes done, dupInvalid is
\*   set if m is in the pool, and cut is set if x is the peer."
Invalid(x, m) ==
    /\ w' = [w EXCEPT ![x] = [st |-> "done", m |-> m]]
    /\ dupInvalid' = (dupInvalid \/ m \in pool)
    /\ cut' = (cut \/ x = "peer")

\* In English: "Worker x finishes with nothing recorded as invalid."
\* Literally: "Finish(x, m) is defined as: x becomes done, and both flags
\*   are unchanged."
Finish(x, m) ==
    /\ w' = [w EXCEPT ![x] = [st |-> "done", m |-> m]]
    /\ UNCHANGED <<dupInvalid, cut>>

\* In English: "Worker x's authentication of m failed. Dingo refuses it as
\* invalid at once; with the fix, x first tests Has again [D3]."
\* Literally: "AuthFailed(x, m) is defined as: if Mode is "fixed", x moves
\*   to "failed" with m and both flags are unchanged, else Invalid(x, m)."
AuthFailed(x, m) ==
    IF Mode = "fixed"
       THEN /\ w' = [w EXCEPT ![x] = [st |-> "failed", m |-> m]]
            /\ UNCHANGED <<dupInvalid, cut>>
       ELSE Invalid(x, m)

\* In English: "With the fix, a worker whose authentication failed finishes
\* as a duplicate if the pool now holds its message, else as invalid [D3]."
\* Literally: "Recheck(x) is defined as: x is "failed" with m; if m is in
\*   the pool x finishes, else Invalid(x, m); the pool, ever and seen are
\*   unchanged."
Recheck(x) ==
    /\ Mode = "fixed" /\ w[x].st = "failed"
    /\ LET m == w[x].m IN
       IF m \in pool THEN Finish(x, m) ELSE Invalid(x, m)
    /\ UNCHANGED <<pool, ever, seen>>

\* In English: "Admit m if it is not held and there is room."
\* Literally: "AddPool(m) is defined as: if m is not in the pool and the
\*   pool is below MaxPool, the pool and ever gain m; else both are
\*   unchanged."
AddPool(m) ==
    IF m \notin pool /\ Cardinality(pool) < MaxPool
       THEN pool' = pool \cup {m} /\ ever' = ever \cup {m}
       ELSE UNCHANGED <<pool, ever>>
-----------------------------------------------------------------------------
(* The reference: one atomic step per message [R1][R2]. *)

\* In English: "Worker x receives m: a held one is a duplicate; a counter
\* below the recorded one is invalid; otherwise m is admitted if there is
\* room, and the counter is recorded only if it was."
\* Literally: "RefStep(x, m) is defined as: x is idle, and if m is in the
\*   pool x finishes; else if m < seen x finishes as invalid; else AddPool(m)
\*   and seen becomes Max(seen, m) when m was admitted, and x finishes."
RefStep(x, m) ==
    /\ Mode = "reference" /\ w[x].st = "idle"
    /\ IF m \in pool
          THEN Finish(x, m) /\ UNCHANGED <<pool, ever, seen>>
       ELSE IF m < seen
          THEN Invalid(x, m) /\ UNCHANGED <<pool, ever, seen>>
       ELSE /\ AddPool(m)
            /\ seen' = IF Cardinality(pool) < MaxPool THEN Max(seen, m)
                       ELSE seen
            /\ Finish(x, m)
-----------------------------------------------------------------------------
(* Dingo, a local submission [D1]. *)

\* In English: "With the fix, a held message is dropped before
\* authentication [D3]."
\* Literally: "LocalHas(m) is defined as: Mode is "fixed" and the local
\*   worker is idle; if m is in the pool it finishes, else it moves to
\*   "deduped" with m."
LocalHas(m) ==
    /\ Mode = "fixed" /\ w["local"].st = "idle"
    /\ IF m \in pool
          THEN Finish("local", m)
          ELSE /\ w' = [w EXCEPT !["local"] =
                          [st |-> "deduped", m |-> m]]
               /\ UNCHANGED <<dupInvalid, cut>>
    /\ UNCHANGED <<pool, ever, seen>>

\* In English: "VerifyMessage: a counter below the recorded one fails, else
\* the counter is recorded at once [G1]. Dingo tests no duplicate first
\* [D1]; with the fix it runs after LocalHas [D3]."
\* Literally: "LocalVerify(m) is defined as: the local worker is idle (Mode
\*   "dingo") or "deduped" with m (Mode "fixed"); if m < seen
\*   AuthFailed("local", m), else seen becomes Max(seen, m) and it moves to
\*   "verified" with m."
LocalVerify(m) ==
    /\ \/ Mode = "dingo" /\ w["local"].st = "idle"
       \/ Mode = "fixed" /\ w["local"] = [st |-> "deduped", m |-> m]
    /\ IF m < seen
          THEN AuthFailed("local", m) /\ UNCHANGED <<pool, ever, seen>>
          ELSE /\ seen' = Max(seen, m)
               /\ w' = [w EXCEPT !["local"] =
                          [st |-> "verified", m |-> m]]
               /\ UNCHANGED <<pool, ever, dupInvalid, cut>>

\* In English: "addToPool: Add admits it, or refuses a duplicate or a full
\* pool; the recorded counter stays either way [D1]."
\* Literally: "LocalAdd is defined as: the local worker is "verified" with
\*   m, AddPool(m), and it finishes, and seen is unchanged."
LocalAdd ==
    /\ Mode \in {"dingo", "fixed"} /\ w["local"].st = "verified"
    /\ AddPool(w["local"].m)
    /\ Finish("local", w["local"].m)
    /\ UNCHANGED seen
-----------------------------------------------------------------------------
(* Dingo, a peer's reply of one message [D2]. *)

\* In English: "Has: a held message is dropped before authentication [D2]."
\* Literally: "PeerHas(m) is defined as: the peer worker is idle; if m is in
\*   the pool it finishes, else it moves to "deduped" with m."
PeerHas(m) ==
    /\ Mode \in {"dingo", "fixed"} /\ w["peer"].st = "idle"
    /\ IF m \in pool
          THEN Finish("peer", m)
          ELSE /\ w' = [w EXCEPT !["peer"] =
                          [st |-> "deduped", m |-> m]]
               /\ UNCHANGED <<dupInvalid, cut>>
    /\ UNCHANGED <<pool, ever, seen>>

\* In English: "PrepareMessages checks m against a copy of the counters
\* [G1]."
\* Literally: "PeerPrepare is defined as: the peer worker is "deduped" with
\*   m; if m < seen AuthFailed("peer", m), else it moves to "verified"."
PeerPrepare ==
    /\ Mode \in {"dingo", "fixed"} /\ w["peer"].st = "deduped"
    /\ LET m == w["peer"].m IN
       IF m < seen
          THEN AuthFailed("peer", m)
          ELSE /\ w' = [w EXCEPT !["peer"] =
                          [st |-> "verified", m |-> m]]
               /\ UNCHANGED <<dupInvalid, cut>>
    /\ UNCHANGED <<pool, ever, seen>>

\* In English: "The commit re-checks against the counters recorded since,
\* records m's, and then Add admits or refuses it [G1][D2]."
\* Literally: "PeerCommit is defined as: the peer worker is "verified" with
\*   m; if m < seen AuthFailed("peer", m); else seen becomes Max(seen, m),
\*   AddPool(m), and it finishes."
PeerCommit ==
    /\ Mode \in {"dingo", "fixed"} /\ w["peer"].st = "verified"
    /\ LET m == w["peer"].m IN
       IF m < seen
          THEN AuthFailed("peer", m) /\ UNCHANGED <<pool, ever, seen>>
          ELSE /\ seen' = Max(seen, m)
               /\ AddPool(m)
               /\ Finish("peer", m)
-----------------------------------------------------------------------------
\* In English: "A finished worker may take another message."
\* Literally: "Reset(x) is defined as: x is done and the peer's connection
\*   is up if x is the peer, and x becomes idle."
Reset(x) ==
    /\ w[x].st = "done" /\ ~(x = "peer" /\ cut)
    /\ w' = [w EXCEPT ![x] = [st |-> "idle", m |-> 0]]
    /\ UNCHANGED <<pool, ever, seen, dupInvalid, cut>>

\* In English: "The pool loses a message (it expired)."
\* Literally: "Expire(m) is defined as: m is in the pool, and the pool in
\*   the next state is without m, and the rest is unchanged."
Expire(m) ==
    /\ m \in pool
    /\ pool' = pool \ {m}
    /\ UNCHANGED <<ever, seen, w, dupInvalid, cut>>

\* Literally: "Next is defined as: some step of any mode, a recheck, a
\*   reset, an expiry, or nothing changes."
Next ==
    \/ \E x \in Workers, m \in Msgs : RefStep(x, m)
    \/ \E m \in Msgs : LocalHas(m) \/ LocalVerify(m) \/ PeerHas(m)
    \/ \E m \in Msgs : Expire(m)
    \/ LocalAdd \/ PeerPrepare \/ PeerCommit
    \/ \E x \in Workers : Recheck(x) \/ Reset(x)
    \/ UNCHANGED vars

\* Literally: "Spec is defined as: Init holds, and every step is a Next
\*   step or leaves vars unchanged."
Spec == Init /\ [][Next]_vars
-----------------------------------------------------------------------------
(* Invariants. *)

\* In English: "A message the pool holds is never refused as invalid: it is
\* a duplicate, and a peer that relays it is not cut off for it."
\* Literally: "DuplicateNeverInvalid is defined as: dupInvalid is FALSE."
DuplicateNeverInvalid == ~dupInvalid

\* In English: "Once no admission is half done, the recorded counter is one
\* some held message carried: a refused message records nothing."
\* Literally: "RecordOnlyAdmitted is defined as: if no worker is
\*   "verified", seen is at most MaxEver."
RecordOnlyAdmitted ==
    (\A x \in Workers : w[x].st # "verified") => seen <= MaxEver
=============================================================================
