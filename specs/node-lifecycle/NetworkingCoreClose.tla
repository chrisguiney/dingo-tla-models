------------------------- MODULE NetworkingCoreClose -------------------------
(***************************************************************************)
(* What networkingCoreMu does to a connection's callbacks while Dingo      *)
(* closes connections: the Genesis disconnect hooks, called from inside a  *)
(* chain-sync callback, and a live Restore or Truncate.                    *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8, gOuroboros v0.220.4):                     *)
(*   cb       a chain-sync client callback of connection c. AwaitReply     *)
(*            calls SetPeerIdling, which runs EvaluateAndSwitch            *)
(*            (chainselection/gsm.go 667-689); that reports a historic     *)
(*            peer through OnHistoricityDisconnect (gsm.go 479-496) and a  *)
(*            sparser one through OnGenesisDensityDisconnect (selector.go  *)
(*            4741-4780), both synchronously and outside the selector      *)
(*            lock. A rollback in Genesis mode reaches EvaluateAndSwitch   *)
(*            the same way (node_chainsync_recycler.go 103-117).           *)
(*   hook     onHistoricityDisconnect (node_genesis_state.go 232-254) and  *)
(*            onGenesisDensityDisconnect (metrics_chainselection.go        *)
(*            239-286) take networkingCoreMu, deny the peer, look the      *)
(*            connection up and Close it with the lock held. The target    *)
(*            is any connection; the historicity hook usually reports the  *)
(*            connection whose own AwaitReply ran it.                      *)
(*   restore  Restore and Truncate hold networkingCoreMu for the whole     *)
(*            operation (node_lifecycle.go 1575, 2300); their quiesce      *)
(*            stops the connection manager, which closes every connection  *)
(*            (node_lifecycle.go 507, connmanager Stop).                   *)
(*                                                                         *)
(* gOuroboros: JoinedClose is TRUE when Connection.Close waits for the     *)
(* connection's running callbacks (7cd17437, with a Context that is not    *)
(* the callback's own; the hooks have none to pass), FALSE for v0.220.4.   *)
(* Either way Close stops new callbacks from starting at once.             *)
(*                                                                         *)
(* Constants:                                                              *)
(*   N          number of connections                                      *)
(*   Mode       "locked": Dingo, the hook closes with the lock held;       *)
(*              "unlocked": the hook releases the lock, then closes on     *)
(*              the callback (the peer governor's fix applied here);       *)
(*              "handoff": the fix: the hook queues the disconnect for a   *)
(*              node-owned worker and returns; the worker takes the lock,  *)
(*              denies, looks up, releases and closes                      *)
(*   JoinedClose as above                                                  *)
(*   WithRestore whether a Restore or Truncate runs; FALSE isolates the    *)
(*              hooks                                                      *)
(*                                                                         *)
(* Each callback runs the hook at most once and the node runs at most one  *)
(* Restore, so every behaviour is finite; the deadlock check is the        *)
(* property: every run ends with no callback running and nothing queued.   *)
(*                                                                         *)
(* Reference: UNSOURCED. ouroboros-network demotes peers through governor  *)
(* jobs outside its STM state (Governor/ActivePeers.hs), so no callback    *)
(* there waits for a lock a closer holds.                                  *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS N, Mode, JoinedClose, WithRestore

Conns == 1..N

VARIABLES
    conn,     \* per connection: "open", "closing" (Close started), "closed"
    cb,       \* per connection's callback: "idle", "want" (in the hook,
              \* waiting for networkingCoreMu, or about to queue), "in"
              \* (holds it), "closing" (in Close of its target), "done"
    target,   \* per connection: the connection its hook disconnects
    lock,     \* networkingCoreMu: "none", "cb", "restore", "worker"
    restore,  \* "idle", "stopping" (holds the lock, connManager.Stop
              \* running), "done"
    queue,    \* connections queued for the worker
    worker,   \* "idle", "locked", "closing"
    wvictim   \* the connection the worker is closing, or 0

vars == <<conn, cb, target, lock, restore, queue, worker, wvictim>>

Running == {"want", "in", "closing"}

\* In English: "Close of t may return: with JoinedClose only once no callback
\* of t is running. A callback closing its own connection is one of them."
CloseMayReturn(t) == JoinedClose => cb[t] \notin Running

Init ==
    /\ conn = [c \in Conns |-> "open"]
    /\ cb = [c \in Conns |-> "idle"]
    /\ target = [c \in Conns |-> c]
    /\ lock = "none"
    /\ restore = "idle"
    /\ queue = {}
    /\ worker = "idle"
    /\ wvictim = 0

-----------------------------------------------------------------------------
(* A chain-sync callback of c whose evaluation reports peer t *)

\* In English: "A callback of open connection c starts and enters a hook
\* that will disconnect t."
CbStart(c, t) ==
    /\ conn[c] = "open" /\ cb[c] = "idle"
    /\ cb' = [cb EXCEPT ![c] = "want"]
    /\ target' = [target EXCEPT ![c] = t]
    /\ UNCHANGED <<conn, lock, restore, queue, worker, wvictim>>

\* In English: "The fix: the hook queues t for the worker and the callback
\* returns without waiting for anything."
CbQueue(c) ==
    /\ Mode = "handoff" /\ cb[c] = "want"
    /\ queue' = queue \cup {target[c]}
    /\ cb' = [cb EXCEPT ![c] = "done"]
    /\ UNCHANGED <<conn, target, lock, restore, worker, wvictim>>

\* In English: "The hook takes networkingCoreMu."
CbLock(c) ==
    /\ Mode # "handoff" /\ cb[c] = "want" /\ lock = "none"
    /\ cb' = [cb EXCEPT ![c] = "in"]
    /\ lock' = "cb"
    /\ UNCHANGED <<conn, target, restore, queue, worker, wvictim>>

\* In English: "The hook calls Close on t: t stops starting callbacks. Dingo
\* keeps the lock; the "unlocked" design releases it first."
CbClose(c) ==
    /\ cb[c] = "in"
    /\ conn' = [conn EXCEPT ![target[c]] =
                  IF @ = "open" THEN "closing" ELSE @]
    /\ cb' = [cb EXCEPT ![c] = "closing"]
    /\ lock' = IF Mode = "unlocked" THEN "none" ELSE lock
    /\ UNCHANGED <<target, restore, queue, worker, wvictim>>

\* In English: "Close returns; the hook releases the lock if it still holds
\* it and the callback returns."
CbCloseDone(c) ==
    /\ cb[c] = "closing"
    /\ CloseMayReturn(target[c])
    /\ conn' = [conn EXCEPT ![target[c]] = "closed"]
    /\ cb' = [cb EXCEPT ![c] = "done"]
    /\ lock' = IF Mode = "locked" THEN "none" ELSE lock
    /\ UNCHANGED <<target, restore, queue, worker, wvictim>>

-----------------------------------------------------------------------------
(* Restore or Truncate *)

\* In English: "Restore takes networkingCoreMu and the connection manager's
\* Stop closes every connection."
RestoreStop ==
    /\ WithRestore /\ restore = "idle" /\ lock = "none"
    /\ restore' = "stopping"
    /\ lock' = "restore"
    /\ conn' = [c \in Conns |-> IF conn[c] = "open" THEN "closing" ELSE conn[c]]
    /\ UNCHANGED <<cb, target, queue, worker, wvictim>>

\* In English: "Stop returns once every Close has; Restore rebuilds and
\* releases the lock."
RestoreDone ==
    /\ restore = "stopping"
    /\ \A c \in Conns : CloseMayReturn(c)
    /\ conn' = [c \in Conns |-> "closed"]
    /\ restore' = "done"
    /\ lock' = "none"
    /\ UNCHANGED <<cb, target, queue, worker, wvictim>>

-----------------------------------------------------------------------------
(* The node-owned disconnect worker (the fix) *)

\* In English: "The worker takes networkingCoreMu for a queued peer: it
\* denies the peer and looks its connection up."
WorkerLock(t) ==
    /\ worker = "idle" /\ t \in queue /\ lock = "none"
    /\ queue' = queue \ {t}
    /\ worker' = "locked"
    /\ wvictim' = t
    /\ lock' = "worker"
    /\ UNCHANGED <<conn, cb, target, restore>>

\* In English: "The worker releases the lock and calls Close."
WorkerClose ==
    /\ worker = "locked"
    /\ conn' = [conn EXCEPT ![wvictim] = IF @ = "open" THEN "closing" ELSE @]
    /\ worker' = "closing"
    /\ lock' = "none"
    /\ UNCHANGED <<cb, target, restore, queue, wvictim>>

\* In English: "Close returns to the worker."
WorkerCloseDone ==
    /\ worker = "closing"
    /\ CloseMayReturn(wvictim)
    /\ conn' = [conn EXCEPT ![wvictim] = "closed"]
    /\ worker' = "idle"
    /\ wvictim' = 0
    /\ UNCHANGED <<cb, target, lock, restore, queue>>

-----------------------------------------------------------------------------

\* In English: "Nothing is left to do."
Quiet ==
    /\ \A c \in Conns : cb[c] \notin Running
    /\ restore # "stopping" /\ queue = {} /\ worker = "idle"
    /\ lock = "none"

Next ==
    \/ \E c, t \in Conns : CbStart(c, t)
    \/ \E c \in Conns : CbQueue(c) \/ CbLock(c) \/ CbClose(c) \/ CbCloseDone(c)
    \/ RestoreStop \/ RestoreDone
    \/ \E t \in Conns : WorkerLock(t)
    \/ WorkerClose \/ WorkerCloseDone
    \/ Quiet /\ UNCHANGED vars

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------

TypeOK ==
    /\ conn \in [Conns -> {"open", "closing", "closed"}]
    /\ cb \in [Conns -> {"idle", "want", "in", "closing", "done"}]
    /\ target \in [Conns -> Conns]
    /\ lock \in {"none", "cb", "restore", "worker"}
    /\ restore \in {"idle", "stopping", "done"}
    /\ queue \subseteq Conns
    /\ worker \in {"idle", "locked", "closing"}
    /\ wvictim \in Conns \cup {0}
=============================================================================
