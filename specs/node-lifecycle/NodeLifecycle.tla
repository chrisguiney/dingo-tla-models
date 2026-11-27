---------------------------- MODULE NodeLifecycle ----------------------------
(***************************************************************************)
(* How Dingo's Node starts its components, unwinds a failed startup, and   *)
(* shuts down, when Stop can arrive at any point of Run.                   *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8):                                          *)
(*   Run      node.go Run: takes startupLifecycleMu, sets n.ctx and        *)
(*            n.cancel, then starts components in order. Each component    *)
(*            pushes its stop onto the `started` stack. A failing step     *)
(*            returns; the deferred cleanupFailedStartup cancels n.ctx,    *)
(*            runs the stack last-in first-out, and only then releases     *)
(*            startupLifecycleMu. A startup that completes releases the    *)
(*            gate and waits for n.ctx to end (waitForShutdown).           *)
(*   Stop     node_shutdown.go Stop/shutdown: marks shutdownRunning under  *)
(*            shutdownMu, calls n.cancel if it is set, takes               *)
(*            startupLifecycleMu (lockMutexContext), stops the connection  *)
(*            manager (phase 2), closes the ledger state and the database  *)
(*            (phase 3), and marks shutdownDone. A later Stop returns the  *)
(*            first result.                                                *)
(*   the command layer (internal/node/node.go) runs Run in a goroutine and *)
(*            calls Stop on a signal, a remote stop, or a Run error, so    *)
(*            Stop can come before Run takes its gate, during startup,     *)
(*            during the rollback, or after Run returned.                  *)
(*                                                                         *)
(* Three components stand for the rest. "db" is the database (and the      *)
(* storage plugins), "ledger" the ledger state, whose workers use the      *)
(* database, and "cm" the connection manager, whose accept loops hand      *)
(* inbound connections to handlers that use the ledger and the database.   *)
(* ConnectionManager.Start (connmanager/connection_manager.go Start,       *)
(* listener.go startListeners) opens the listeners one at a time, each     *)
(* with its own accept loop goroutine, and returns the first error         *)
(* without closing the listeners it already opened; its Stop closes every  *)
(* listener it tracks, and is a no-op on a manager that never started.     *)
(* Every other component's Start returns its error before it launches a    *)
(* goroutine, so one step stands for it. The event bus, plugin host and    *)
(* API servers follow the same stack discipline and are not modelled.     *)
(*                                                                         *)
(* No Cardano reference governs a node's own lifecycle: every rule here is *)
(* UNSOURCED and asks only that a stopped component is not used and a      *)
(* started one is stopped.                                                 *)
(*                                                                         *)
(* Constants:                                                              *)
(*   RegisterBeforeStart  Run pushes the connection manager's stop before  *)
(*                        calling its Start (the fix); FALSE is main,      *)
(*                        which pushes it only after Start succeeded.      *)
(*   RunChecksStop        Run, under shutdownMu, refuses to start once     *)
(*                        Stop has begun, in the same critical section     *)
(*                        that sets n.cancel (the fix); FALSE is main.     *)
(*   StopTakesGate        shutdown takes startupLifecycleMu (main); FALSE  *)
(*                        is a mutation.                                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS RegisterBeforeStart, RunChecksStop, StopTakesGate

\* In English: "The components that stand for the node's."
\* Literally: "Comps is defined as the set of "db", "ledger" and "cm"."
Comps == {"db", "ledger", "cm"}

\* In English: "The connection manager's two listeners."
\* Literally: "Listeners is defined as the set of 1 and 2."
Listeners == {1, 2}

VARIABLES
    run,       \* where Run is: "idle", "ctx", "db", "ledger", "cm1",
               \* "cm2", "serving", "rollback", "failed" or "returned"
    stopPc,    \* where Stop is: "idle", "cancel", "gate", "cm", "ledger",
               \* "db" or "done"
    gate,      \* startupLifecycleMu's holder: "free", "run" or "stop"
    shut,      \* "none", "running" (shutdownRunning) or "done"
    cancelSet, \* n.cancel has been assigned
    canceled,  \* n.ctx has been cancelled
    st,        \* each component: "none", "started" or "stopped"
    lis,       \* each listener: "none", "open" (its accept loop runs) or
               \* "closed"
    stack      \* Run's `started` stack of stops, last pushed at the end

\* Literally: "vars is defined as the tuple of all nine variables."
vars == <<run, stopPc, gate, shut, cancelSet, canceled, st, lis, stack>>

\* In English: "Every variable holds a value of the right kind."
\* Literally: "TypeOK is defined as: run is one of its ten places, stopPc
\*   one of its seven, gate one of its three holders, shut one of its three
\*   values, cancelSet and canceled are booleans, st maps each component to
\*   one of three states, lis maps each listener to one of three states,
\*   and stack is a sequence of components."
TypeOK ==
    /\ run \in {"idle", "ctx", "db", "ledger", "cm1", "cm2", "serving",
                "rollback", "failed", "returned"}
    /\ stopPc \in {"idle", "cancel", "gate", "cm", "ledger", "db", "done"}
    /\ gate \in {"free", "run", "stop"}
    /\ shut \in {"none", "running", "done"}
    /\ cancelSet \in BOOLEAN /\ canceled \in BOOLEAN
    /\ st \in [Comps -> {"none", "started", "stopped"}]
    /\ lis \in [Listeners -> {"none", "open", "closed"}]
    /\ stack \in Seq(Comps)

\* In English: "Nothing has started and nobody has called Run or Stop."
\* Literally: "Init is defined as: run and stopPc are "idle", gate is
\*   "free", shut is "none", cancelSet and canceled are FALSE, every
\*   component is "none", every listener is "none" and stack is empty."
Init ==
    /\ run = "idle" /\ stopPc = "idle" /\ gate = "free" /\ shut = "none"
    /\ cancelSet = FALSE /\ canceled = FALSE
    /\ st = [c \in Comps |-> "none"]
    /\ lis = [l \in Listeners |-> "none"]
    /\ stack = <<>>

\* In English: "The component states after c's stop runs. A component that
\* never started is left as it is; stopping the connection manager closes
\* every listener it opened, started or not."
\* Literally: "StopSt(c) is defined as: st with c set to "stopped" if c is
\*   "started", else st unchanged."
StopSt(c) == IF st[c] = "started" THEN [st EXCEPT ![c] = "stopped"] ELSE st

\* Literally: "StopLis(c) is defined as: if c is "cm", every listener that
\*   is "open" becomes "closed" and the others keep their state; else lis
\*   unchanged."
StopLis(c) ==
    IF c = "cm"
    THEN [l \in Listeners |-> IF lis[l] = "open" THEN "closed" ELSE lis[l]]
    ELSE lis

----------------------------------------------------------------------------
(* Run                                                                     *)

\* In English: "Run takes startupLifecycleMu, its first statement."
\* Literally: "RunEnter is defined as: run is "idle" and gate is "free";
\*   gate becomes "run" and run becomes "ctx"; the rest unchanged."
RunEnter ==
    /\ run = "idle" /\ gate = "free"
    /\ gate' = "run" /\ run' = "ctx"
    /\ UNCHANGED <<stopPc, shut, cancelSet, canceled, st, lis, stack>>

\* In English: "Run sets n.ctx and n.cancel. With the fix it first looks,
\* under shutdownMu, whether Stop has begun, and if so starts nothing and
\* unwinds its (empty) stack."
\* Literally: "RunCtx is defined as: run is "ctx"; if RunChecksStop is TRUE
\*   and shut is not "none", run becomes "rollback"; otherwise cancelSet
\*   becomes TRUE and run becomes "db"; the rest unchanged."
RunCtx ==
    /\ run = "ctx"
    /\ IF RunChecksStop /\ shut # "none"
       THEN run' = "rollback" /\ UNCHANGED cancelSet
       ELSE run' = "db" /\ cancelSet' = TRUE
    /\ UNCHANGED <<stopPc, gate, shut, canceled, st, lis, stack>>

\* In English: "Run starts the database or the ledger state and pushes its
\* stop. Any step may fail instead, as it may once n.ctx is cancelled. The
\* database cannot start once shutdown has stopped the plugin host (phase
\* 3, here the "db" stop): Run resolves its consensus and storage plugins
\* first, and a stopped host refuses them."
\* Literally: "RunStep(c, next) is defined as: run is c; either (if c is
\*   "db" then stopPc is not "done") and c becomes "started", stack gets c
\*   appended and run becomes next, or run becomes "rollback"; the rest
\*   unchanged."
RunStep(c, next) ==
    /\ run = c
    /\ \/ /\ c = "db" => stopPc # "done"
          /\ st' = [st EXCEPT ![c] = "started"]
          /\ stack' = Append(stack, c)
          /\ run' = next
       \/ /\ run' = "rollback"
          /\ UNCHANGED <<st, stack>>
    /\ UNCHANGED <<stopPc, gate, shut, cancelSet, canceled, lis>>

\* In English: "ConnectionManager.Start opens the first listener and
\* starts its accept loop, or fails to bind it. With the fix the stop was
\* pushed before Start was called."
\* Literally: "RunCm1 is defined as: run is "cm1"; stack gets "cm"
\*   appended if RegisterBeforeStart, else is unchanged; either listener 1
\*   becomes "open" and run becomes "cm2", or run becomes "rollback"; the
\*   rest unchanged."
RunCm1 ==
    /\ run = "cm1"
    /\ stack' = IF RegisterBeforeStart THEN Append(stack, "cm") ELSE stack
    /\ \/ lis' = [lis EXCEPT ![1] = "open"] /\ run' = "cm2"
       \/ run' = "rollback" /\ UNCHANGED lis
    /\ UNCHANGED <<stopPc, gate, shut, cancelSet, canceled, st>>

\* In English: "Start opens the second listener, or fails to bind it and
\* returns the error with the first still open. On success the manager is
\* started, main pushes its stop now, and startup is complete: Run
\* releases the gate and waits for n.ctx to end."
\* Literally: "RunCm2 is defined as: run is "cm2"; either listener 2
\*   becomes "open", cm becomes "started", stack gets "cm" appended unless
\*   RegisterBeforeStart, gate becomes "free" and run becomes "serving";
\*   or run becomes "rollback" and those are unchanged; the rest
\*   unchanged."
RunCm2 ==
    /\ run = "cm2"
    /\ \/ /\ lis' = [lis EXCEPT ![2] = "open"]
          /\ st' = [st EXCEPT !["cm"] = "started"]
          /\ stack' = IF RegisterBeforeStart THEN stack
                      ELSE Append(stack, "cm")
          /\ gate' = "free"
          /\ run' = "serving"
       \/ /\ run' = "rollback"
          /\ UNCHANGED <<lis, st, stack, gate>>
    /\ UNCHANGED <<stopPc, shut, cancelSet, canceled>>

\* In English: "A started node's Run returns once n.ctx is cancelled."
\* Literally: "RunReturn is defined as: run is "serving" and canceled is
\*   TRUE; run becomes "returned"; the rest unchanged."
RunReturn ==
    /\ run = "serving" /\ canceled
    /\ run' = "returned"
    /\ UNCHANGED <<stopPc, gate, shut, cancelSet, canceled, st, lis, stack>>

\* In English: "cleanupFailedStartup cancels n.ctx and runs the last
\* stop pushed; with the stack empty it releases the gate and Run returns
\* its error."
\* Literally: "RunRollback is defined as: run is "rollback"; canceled
\*   becomes TRUE if cancelSet, else unchanged; if stack is empty, gate
\*   becomes "free" and run becomes "failed"; otherwise, with c the last
\*   element of stack, st becomes StopSt(c), lis becomes StopLis(c) and
\*   stack loses its last element; the rest unchanged."
RunRollback ==
    /\ run = "rollback"
    /\ canceled' = (canceled \/ cancelSet)
    /\ IF stack = <<>>
       THEN /\ gate' = "free" /\ run' = "failed"
            /\ UNCHANGED <<st, lis, stack>>
       ELSE LET c == stack[Len(stack)]
            IN /\ st' = StopSt(c)
               /\ lis' = StopLis(c)
               \* SubSeq(s, 1, n) is s's first n elements: a pop.
               /\ stack' = SubSeq(stack, 1, Len(stack) - 1)
               /\ UNCHANGED <<gate, run>>
    /\ UNCHANGED <<stopPc, shut, cancelSet>>

----------------------------------------------------------------------------
(* Stop                                                                    *)

\* In English: "Stop marks shutdownRunning under shutdownMu."
\* Literally: "StopBegin is defined as: stopPc is "idle"; shut becomes
\*   "running" and stopPc becomes "cancel"; the rest unchanged."
StopBegin ==
    /\ stopPc = "idle"
    /\ shut' = "running" /\ stopPc' = "cancel"
    /\ UNCHANGED <<run, gate, cancelSet, canceled, st, lis, stack>>

\* In English: "shutdown calls n.cancel if Run has set it."
\* Literally: "StopCancel is defined as: stopPc is "cancel"; canceled
\*   becomes TRUE if cancelSet, else unchanged; stopPc becomes "gate"; the
\*   rest unchanged."
StopCancel ==
    /\ stopPc = "cancel"
    /\ canceled' = (canceled \/ cancelSet)
    /\ stopPc' = "gate"
    /\ UNCHANGED <<run, gate, shut, cancelSet, st, lis, stack>>

\* In English: "shutdown takes startupLifecycleMu (main), or goes on
\* without it (the mutation)."
\* Literally: "StopGate is defined as: stopPc is "gate"; if StopTakesGate,
\*   gate is "free" and becomes "stop", else gate is unchanged; stopPc
\*   becomes "cm"; the rest unchanged."
StopGate ==
    /\ stopPc = "gate"
    /\ IF StopTakesGate THEN gate = "free" /\ gate' = "stop"
                        ELSE UNCHANGED gate
    /\ stopPc' = "cm"
    /\ UNCHANGED <<run, shut, cancelSet, canceled, st, lis, stack>>

\* In English: "shutdown stops component c (whatever its state; a stop of
\* a stopped or never started component does nothing) and moves on."
\* Literally: "StopComp(c, next) is defined as: stopPc is c; st becomes
\*   StopSt(c), lis becomes StopLis(c) and stopPc becomes next; the rest
\*   unchanged."
StopComp(c, next) ==
    /\ stopPc = c
    /\ st' = StopSt(c) /\ lis' = StopLis(c)
    /\ stopPc' = next
    /\ UNCHANGED <<run, gate, shut, cancelSet, canceled, stack>>

\* In English: "shutdown releases the gate and marks shutdownDone."
\* Literally: "StopEnd is defined as: stopPc is "done" and shut is
\*   "running"; gate becomes "free" if StopTakesGate, else is unchanged;
\*   shut becomes "done"; the rest unchanged."
StopEnd ==
    /\ stopPc = "done" /\ shut = "running"
    /\ gate' = IF StopTakesGate THEN "free" ELSE gate
    /\ shut' = "done"
    /\ UNCHANGED <<run, stopPc, cancelSet, canceled, st, lis, stack>>

\* In English: "Run has returned and Stop has finished: nothing more
\* happens. TLC treats this as the end, not a deadlock."
\* Literally: "Finished is defined as: run is "failed" or "returned", and
\*   shut is "done"; every variable is unchanged."
Finished ==
    /\ run \in {"failed", "returned"} /\ shut = "done"
    /\ UNCHANGED vars

\* Literally: "Next is defined as: one of the actions above happens."
Next ==
    \/ RunEnter \/ RunCtx \/ RunCm1 \/ RunCm2 \/ RunReturn \/ RunRollback
    \/ RunStep("db", "ledger") \/ RunStep("ledger", "cm1")
    \/ StopBegin \/ StopCancel \/ StopGate \/ StopEnd
    \/ StopComp("cm", "ledger") \/ StopComp("ledger", "db")
    \/ StopComp("db", "done")
    \/ Finished

\* Literally: "Spec is defined as: Init holds, and every step is a Next
\*   step or leaves vars unchanged."
Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
(* Properties                                                              *)

\* In English: "Nothing uses a stopped component: a running ledger
\* worker's database is not closed, and an accept loop whose handlers can
\* still run (n.ctx not cancelled) has neither its ledger nor its database
\* closed under it."
\* Literally: "NoUseAfterClose is defined as: if ledger is "started" then
\*   db is not "stopped"; and if some listener is "open" and canceled is
\*   FALSE, then neither ledger nor db is "stopped"."
NoUseAfterClose ==
    /\ st["ledger"] = "started" => st["db"] # "stopped"
    /\ (\E l \in Listeners : lis[l] = "open") /\ ~canceled
        => st["ledger"] # "stopped" /\ st["db"] # "stopped"

\* In English: "The startup rollback and shutdown never stop components at
\* the same time."
\* Literally: "NoConcurrentTeardown is defined as: not both run is
\*   "rollback" and stopPc is one of "cm", "ledger", "db"."
NoConcurrentTeardown ==
    ~(run = "rollback" /\ stopPc \in {"cm", "ledger", "db"})

\* In English: "Once Run has returned its startup error, everything it
\* started is stopped: no component runs and no listener accepts."
\* Literally: "RollbackComplete is defined as: if run is "failed", then
\*   for every component c, c is not "started", and for every listener l,
\*   l is not "open"."
RollbackComplete ==
    run = "failed" =>
        /\ \A c \in Comps : st[c] # "started"
        /\ \A l \in Listeners : lis[l] # "open"

\* In English: "Once Stop has finished, nothing runs, and nothing starts
\* later."
\* Literally: "NothingAfterStop is defined as: if shut is "done", then
\*   for every component c, c is not "started", and for every listener l,
\*   l is not "open"."
NothingAfterStop ==
    shut = "done" =>
        /\ \A c \in Comps : st[c] # "started"
        /\ \A l \in Listeners : lis[l] # "open"

=============================================================================
