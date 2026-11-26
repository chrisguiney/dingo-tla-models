---------------------------- MODULE ConnLifecycle ----------------------------
(***************************************************************************)
(* How Dingo's connection manager tracks gOuroboros connections, and what  *)
(* a protocol callback still running at teardown can leave behind.         *)
(*                                                                         *)
(* Two gOuroboros connections share one ConnectionId (a reconnect, or      *)
(* source-port reuse), so the second one added replaces the first.         *)
(*                                                                         *)
(* Dingo (origin/main 64ce2e26c, gOuroboros v0.220.4):                     *)
(*   Add      connmanager/connection_manager.go                            *)
(*            addConnectionImplWithAdmission: on a ConnectionId collision  *)
(*            it deletes the old entry, Closes the old connection and      *)
(*            calls ConnClosedOwnerFunc for it (errConnectionReplaced);    *)
(*            then it stores the new entry and starts its watcher.         *)
(*   watcher  the goroutine that addConnectionImplWithAdmission starts: it *)
(*            receives one value from conn.ErrorChan() (an error, or the   *)
(*            close of the Connection-owned channel), closes info.done,    *)
(*            then RemoveConnection, which deletes the entry only if it    *)
(*            still holds this connection, and, if it did, calls           *)
(*            ConnClosedOwnerFunc.                                         *)
(*   cleanup  ConnClosedOwnerFunc is node.go handleConnManagerClosedOwner, *)
(*            which calls chainsync.State.RemoveClientOwner(connId, the    *)
(*            connection's chain-sync Server): it deletes the client state *)
(*            for connId only when that Server owns it.                    *)
(*   cb       a chain-sync server callback (ouroboros/chainsync.go         *)
(*            chainsyncServerFindIntersect, chainsyncServerRequestNext):   *)
(*            State.AddClient(connId, point, Server) returns the existing  *)
(*            state for connId, taking it over for Server, or creates one  *)
(*            holding a live chain iterator.                               *)
(*                                                                         *)
(* gOuroboros, summarised from gouroboros-tla-models                       *)
(* specs/connection/ConnectionLifecycle.tla:                               *)
(*   - a connection ends quietly (Close, a clean peer EOF): doneChan       *)
(*     closes, and its owned ErrorChan closes when shutdown is done;       *)
(*   - or with an error: the error is queued on ErrorChan and doneChan     *)
(*     closes. Constant DoneFirst: TRUE when doneChan closes first (the    *)
(*     gOuroboros fix, DoneBeforeError), FALSE for v0.220.4 and 7cd17437,  *)
(*     where the error is sent first;                                      *)
(*   - constant JoinedClose: TRUE when shutdown, and so Close and the      *)
(*     ErrorChan close, waits for running callbacks (7cd17437), FALSE for  *)
(*     v0.220.4.                                                           *)
(*   - a callback's ConnectionDoneChan is the connection's doneChan.       *)
(*                                                                         *)
(* The fixed design, constants WatcherCloses and Recheck:                  *)
(*   WatcherCloses  the watcher Closes the connection before               *)
(*                  RemoveConnection, so the cleanup runs after doneChan   *)
(*                  has closed, whichever gOuroboros order applies;        *)
(*   Recheck        a callback that registered client state checks its     *)
(*                  ConnectionDoneChan afterwards, and undoes the          *)
(*                  registration if it is closed.                          *)
(* Either the cleanup runs after the registration and removes it, or the   *)
(* callback's check runs after doneChan closed and removes it itself.      *)
(*                                                                         *)
(* Client state ownership, constant AddMode (chainsync/chainsync.go):     *)
(*   "takeover"  Dingo main: AddClient returns the existing state for the  *)
(*               ConnectionId and records the caller's Server as its       *)
(*               owner, whichever connection created it;                   *)
(*   "owner"     the fix: a caller whose ConnectionDoneChan is closed is   *)
(*               refused; state another Server owns is replaced by fresh   *)
(*               state if that owner's connection is done, and refused     *)
(*               otherwise;                                                *)
(*   "replace"   a mutation: a different owner always gets fresh state,    *)
(*               dropping the other's.                                     *)
(* Constant SocketReuse: the second connection opens only after the first  *)
(* was added and its doneChan closed. A ConnectionId is the socket's local *)
(* and remote address: the kernel accepts a TCP 4-tuple again, and hands a *)
(* unix socket's fd number ("unix@<fd>", connmanager/unix.go) to a new     *)
(* accept, only once the old socket is closed, and gOuroboros v0.220.4     *)
(* closes it in the muxer's shutdown, after doneChan closed and without    *)
(* waiting for running callbacks.                                          *)
(*                                                                         *)
(* No Cardano reference: this is Dingo's own bookkeeping. UNSOURCED: no  *)
(* reference rule was read for it; NoStaleClientState asks that no         *)
(* per-connection state outlive the connection's cleanup, NoForeignState   *)
(* that no connection is served state another created, and                 *)
(* NoLiveStateDropped that no connection removes a live one's state.       *)
(*                                                                         *)
(* Symbols are explained in gouroboros-tla-models                          *)
(* specs/keepalive/KeepAlive.tla's header.                                 *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    DoneFirst,      \* gOuroboros closes doneChan before delivering the error
    JoinedClose,    \* gOuroboros shutdown waits for running callbacks
    WatcherCloses,  \* the fix: the watcher Closes before RemoveConnection
    Recheck,        \* the fix: a callback rechecks ConnectionDoneChan
    IdentityCheck,  \* RemoveConnection deletes only its own entry (FALSE: a mutation)
    AddMode,        \* AddClient on another owner's state: "takeover", "owner", "replace"
    SocketReuse     \* the second connection opens only after the first is done

\* Literally: "Conns is defined as the set containing 1 and 2."
Conns == {1, 2}
\* Literally: "None is defined as 0."
None == 0

VARIABLES
    phase,     \* per connection: "live", "erring" (error queued, doneChan
               \* still open), "closing" (doneChan closed), "shut" (shutdown done)
    errQ,      \* per connection: TRUE once an error is queued on ErrorChan
    cb,        \* per connection: its callback: "idle", "running", "added"
    cbUsed,    \* per connection: TRUE once its one callback has started
    watcher,   \* per connection: "none" (not added), "wait", "close",
               \* "closeWait", "remove", "notify", "done"
    notified,  \* per connection: how many times the cleanup ran for it
    table,     \* which connection the manager holds for the ConnectionId
    state,     \* which connection's chain-sync Server owns the client state
    creator,   \* which connection's callback created that state (its cursor
               \* and chain iterator)
    dropped    \* TRUE once a connection removed or replaced state created by
               \* another connection whose doneChan was still open

\* Literally: "cstate is defined as the tuple of state, creator and dropped."
cstate == <<state, creator, dropped>>

\* Literally: "vars is defined as the tuple of all ten variables."
vars == <<phase, errQ, cb, cbUsed, watcher, notified, table, cstate>>

\* In English: "Both connections are set up and running; neither is added to
\* the manager; no client state exists."
\* Literally: "Init is defined as: phase maps every connection to "live",
\*   errQ to FALSE, cb to "idle", cbUsed to FALSE, watcher to "none" and
\*   notified to 0; and table, state and creator equal None, and dropped
\*   equals FALSE."
Init ==
    /\ phase = [c \in Conns |-> "live"]
    /\ errQ = [c \in Conns |-> FALSE]
    /\ cb = [c \in Conns |-> "idle"]
    /\ cbUsed = [c \in Conns |-> FALSE]
    /\ watcher = [c \in Conns |-> "none"]
    /\ notified = [c \in Conns |-> 0]
    /\ table = None
    /\ state = None
    /\ creator = None
    /\ dropped = FALSE

\* In English: "doneChan of c is closed."
\* Literally: "Done(c) is defined as: phase[c] is a member of the set
\*   containing "closing" and "shut"."
Done(c) == phase[c] \in {"closing", "shut"}

\* In English: "RemoveClientOwner(connId, c's Server): delete the client
\* state if c's Server owns it. If c had taken over state another, still
\* open, connection created, that connection's state is gone."
\* Literally: "Cleanup(c) is defined as: if state equals c then state and
\*   creator in the next state equal None, and dropped in the next state
\*   equals (dropped, or creator does not equal c and not Done(creator));
\*   else state, creator and dropped are unchanged."
Cleanup(c) ==
    IF state = c
        THEN /\ state' = None /\ creator' = None
             /\ dropped' = (dropped \/ (creator /= c /\ ~Done(creator)))
        ELSE UNCHANGED cstate

\* In English: "Under SocketReuse the second connection exists only once the
\* first was added and its doneChan closed (its socket is then closed)."
\* Literally: "Opened(c) is defined as: if SocketReuse and c equals 2 then
\*   watcher[1] does not equal "none" and Done(1)."
Opened(c) == (SocketReuse /\ c = 2) => (watcher[1] /= "none" /\ Done(1))

-----------------------------------------------------------------------------
(* gOuroboros *)

\* In English: "c is closed quietly: Close (from anywhere) or a peer EOF
\* with every protocol idle. doneChan closes; no error is queued."
\* Literally: "QuietClose(c) is defined as: phase[c] equals "live", and phase
\*   in the next state is phase with c mapped to "closing", and the other
\*   variables are unchanged."
QuietClose(c) ==
    /\ phase[c] = "live"
    /\ phase' = [phase EXCEPT ![c] = "closing"]
    /\ UNCHANGED <<errQ, cb, cbUsed, watcher, notified, table, cstate>>

\* In English: "c fails with an error (a peer EOF while a reply is owed, a
\* protocol violation). With DoneFirst, doneChan closes and the error is
\* queued in one step; otherwise the error is queued first."
\* Literally: "ErrorClose(c) is defined as: phase[c] equals "live", and errQ
\*   in the next state is errQ with c mapped to TRUE, and phase in the next
\*   state is phase with c mapped to (if DoneFirst then "closing" else
\*   "erring"), and the other variables are unchanged."
ErrorClose(c) ==
    /\ phase[c] = "live"
    /\ errQ' = [errQ EXCEPT ![c] = TRUE]
    /\ phase' = [phase EXCEPT ![c] = IF DoneFirst THEN "closing" ELSE "erring"]
    /\ UNCHANGED <<cb, cbUsed, watcher, notified, table, cstate>>

\* In English: "Without DoneFirst: the forwarder's requestClose after it
\* sent the error."
\* Literally: "ErrorDone(c) is defined as: phase[c] equals "erring", and
\*   phase in the next state is phase with c mapped to "closing", and the
\*   other variables are unchanged."
ErrorDone(c) ==
    /\ phase[c] = "erring"
    /\ phase' = [phase EXCEPT ![c] = "closing"]
    /\ UNCHANGED <<errQ, cb, cbUsed, watcher, notified, table, cstate>>

\* In English: "Shutdown finishes, and the owned ErrorChan closes; with
\* JoinedClose only once c's callback has returned."
\* Literally: "Shutdown(c) is defined as: phase[c] equals "closing", and
\*   (JoinedClose implies cb[c] equals "idle"), and phase in the next state is
\*   phase with c mapped to "shut", and the other variables are unchanged."
Shutdown(c) ==
    /\ phase[c] = "closing"
    /\ JoinedClose => cb[c] = "idle"
    /\ phase' = [phase EXCEPT ![c] = "shut"]
    /\ UNCHANGED <<errQ, cb, cbUsed, watcher, notified, table, cstate>>

\* In English: "A chain-sync server callback of c starts, while c runs."
\* Literally: "CbStart(c) is defined as: Opened(c), and phase[c] equals
\*   "live", and cbUsed[c] is not true, and cb in the next state is cb with c mapped to "running",
\*   and cbUsed in the next state is cbUsed with c mapped to TRUE, and the
\*   other variables are unchanged."
CbStart(c) ==
    /\ Opened(c) /\ phase[c] = "live" /\ ~cbUsed[c]
    /\ cb' = [cb EXCEPT ![c] = "running"]
    /\ cbUsed' = [cbUsed EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<phase, errQ, watcher, notified, table, cstate>>

\* In English: "c's callback creates fresh client state: its own cursor and
\* chain iterator, owned by c's Server."
\* Literally: "Fresh(c) is defined as: state and creator in the next state
\*   equal c."
Fresh(c) == state' = c /\ creator' = c

\* In English: "The callback calls AddClient. With no state it creates
\* fresh state; its own state is returned. State another Server owns is,
\* by AddMode: taken over as it is ("takeover", Dingo main); replaced by
\* fresh state ("replace", and "owner" when that owner's connection is
\* done). Under "owner" a caller whose doneChan is closed, or that meets a
\* live owner's state, is refused: the callback returns an error and
\* registers nothing."
\* Literally: "CbAdd(c) is defined as: cb[c] equals "running", and if
\*   AddMode equals "owner" and (Done(c) or (state is neither None nor c and
\*   not Done(state))) then cb in the next state maps c to "idle" and
\*   cstate is unchanged; else cb in the next state maps c to "added", and
\*   if state equals None then Fresh(c) and dropped is unchanged, else if
\*   state equals c then cstate is unchanged, else if AddMode equals
\*   "takeover" then state in the next state equals c and creator and
\*   dropped are unchanged, else Fresh(c) and dropped in the next state
\*   equals (dropped or not Done(creator)); and the other variables are
\*   unchanged."
CbAdd(c) ==
    /\ cb[c] = "running"
    /\ IF AddMode = "owner"
          /\ (Done(c) \/ (state /= None /\ state /= c /\ ~Done(state)))
           THEN /\ cb' = [cb EXCEPT ![c] = "idle"]
                /\ UNCHANGED cstate
           ELSE /\ cb' = [cb EXCEPT ![c] = "added"]
                /\ IF state = None
                       THEN Fresh(c) /\ UNCHANGED dropped
                   ELSE IF state = c
                       THEN UNCHANGED cstate
                   ELSE IF AddMode = "takeover"
                       THEN state' = c /\ UNCHANGED <<creator, dropped>>
                   ELSE Fresh(c) /\ dropped' = (dropped \/ ~Done(creator))
    /\ UNCHANGED <<phase, errQ, cbUsed, watcher, notified, table>>

\* In English: "The callback returns. With Recheck, a callback that
\* registered state first checks its ConnectionDoneChan, and undoes the
\* registration if the connection is shutting down. A callback that has not
\* registered may also return early once its connection is shutting down."
\* Literally: "CbEnd(c) is defined as: (cb[c] equals "added" and (if Recheck
\*   and Done(c) then Cleanup(c) else state is unchanged)) or (cb[c] equals
\*   "running" and phase[c] does not equal "live" and state is unchanged);
\*   and cb in the next state is cb with c mapped to "idle", and the other
\*   variables are unchanged."
CbEnd(c) ==
    /\ \/ cb[c] = "added"
          /\ IF Recheck /\ Done(c) THEN Cleanup(c) ELSE UNCHANGED cstate
       \/ cb[c] = "running" /\ phase[c] /= "live" /\ UNCHANGED cstate
    /\ cb' = [cb EXCEPT ![c] = "idle"]
    /\ UNCHANGED <<phase, errQ, cbUsed, watcher, notified, table>>

-----------------------------------------------------------------------------
(* Dingo's connection manager *)

\* In English: "AddConnection(c). If the manager holds another connection e
\* for the ConnectionId, it deletes e's entry, Closes e (which returns once
\* e's shutdown is done, and with JoinedClose once e's callback returned)
\* and runs the cleanup for e. Then it stores c and starts c's watcher."
\* Literally: "Add(c) is defined as: watcher[c] equals "none" and Opened(c),
\*   and if table
\*   equals None then phase, notified and state are unchanged, else, with e
\*   defined as table: (JoinedClose implies cb[e] equals "idle"), and phase
\*   in the next state is phase with e mapped to "shut", and notified in the
\*   next state is notified with e's count increased by 1, and Cleanup(e);
\*   and table in the next state equals c, and watcher in the next state is
\*   watcher with c mapped to "wait", and errQ, cb and cbUsed are
\*   unchanged.""
Add(c) ==
    /\ watcher[c] = "none" /\ Opened(c)
    /\ IF table = None
           THEN UNCHANGED <<phase, notified, cstate>>
           ELSE LET e == table IN
                /\ JoinedClose => cb[e] = "idle"
                /\ phase' = [phase EXCEPT ![e] = "shut"]
                /\ notified' = [notified EXCEPT ![e] = @ + 1]
                /\ Cleanup(e)
    /\ table' = c
    /\ watcher' = [watcher EXCEPT ![c] = "wait"]
    /\ UNCHANGED <<errQ, cb, cbUsed>>

\* In English: "The watcher's receive returns: an error is queued, or the
\* owned ErrorChan closed at the end of shutdown. It closes info.done."
\* Literally: "Watch(c) is defined as: watcher[c] equals "wait", and (errQ[c]
\*   or phase[c] equals "shut"), and watcher in the next state is watcher
\*   with c mapped to (if WatcherCloses then "close" else "remove"), and the
\*   other variables are unchanged."
Watch(c) ==
    /\ watcher[c] = "wait"
    /\ errQ[c] \/ phase[c] = "shut"
    /\ watcher' = [watcher EXCEPT ![c] = IF WatcherCloses THEN "close" ELSE "remove"]
    /\ UNCHANGED <<phase, errQ, cb, cbUsed, notified, table, cstate>>

\* In English: "The fix: the watcher calls Close, which closes doneChan."
\* Literally: "WatchClose(c) is defined as: watcher[c] equals "close", and
\*   phase in the next state is phase with c mapped to (if phase[c] is a
\*   member of the set containing "live" and "erring" then "closing" else
\*   phase[c]), and watcher in the next state is watcher with c mapped to
\*   "closeWait", and the other variables are unchanged."
WatchClose(c) ==
    /\ watcher[c] = "close"
    /\ phase' = [phase EXCEPT ![c] =
                    IF @ \in {"live", "erring"} THEN "closing" ELSE @]
    /\ watcher' = [watcher EXCEPT ![c] = "closeWait"]
    /\ UNCHANGED <<errQ, cb, cbUsed, notified, table, cstate>>

\* In English: "Close returns once shutdown is done."
\* Literally: "WatchCloseWait(c) is defined as: watcher[c] equals
\*   "closeWait", and phase[c] equals "shut", and watcher in the next state is
\*   watcher with c mapped to "remove", and the other variables are
\*   unchanged."
WatchCloseWait(c) ==
    /\ watcher[c] = "closeWait" /\ phase[c] = "shut"
    /\ watcher' = [watcher EXCEPT ![c] = "remove"]
    /\ UNCHANGED <<phase, errQ, cb, cbUsed, notified, table, cstate>>

\* In English: "RemoveConnection: delete the entry if it still holds c (or,
\* under the mutation, whatever it holds); the cleanup follows only if an
\* entry was deleted."
\* Literally: "Remove(c) is defined as: watcher[c] equals "remove", and if
\*   (IdentityCheck and table equals c) or (not IdentityCheck and table does
\*   not equal None) then table in the next state equals None and watcher in
\*   the next state is watcher with c mapped to "notify", else table is
\*   unchanged and watcher in the next state is watcher with c mapped to
\*   "done"; and the other variables are unchanged."
Remove(c) ==
    /\ watcher[c] = "remove"
    /\ IF (IdentityCheck /\ table = c) \/ (~IdentityCheck /\ table /= None)
           THEN table' = None /\ watcher' = [watcher EXCEPT ![c] = "notify"]
           ELSE UNCHANGED table /\ watcher' = [watcher EXCEPT ![c] = "done"]
    /\ UNCHANGED <<phase, errQ, cb, cbUsed, notified, cstate>>

\* In English: "ConnClosedOwnerFunc for c: the cleanup."
\* Literally: "Notify(c) is defined as: watcher[c] equals "notify", and
\*   notified in the next state is notified with c's count increased by 1, and
\*   Cleanup(c), and watcher in the next state is watcher with c mapped to
\*   "done", and the other variables are unchanged."
Notify(c) ==
    /\ watcher[c] = "notify"
    /\ notified' = [notified EXCEPT ![c] = @ + 1]
    /\ Cleanup(c)
    /\ watcher' = [watcher EXCEPT ![c] = "done"]
    /\ UNCHANGED <<phase, errQ, cb, cbUsed, table>>

\* In English: "Nothing is left to do."
\* Literally: "Finished is defined as: for every connection c, watcher[c]
\*   equals "done" and cb[c] equals "idle", and all variables are unchanged."
Finished ==
    /\ \A c \in Conns : watcher[c] = "done" /\ cb[c] = "idle"
    /\ UNCHANGED vars

\* In English: "The steps the code takes by itself, which must keep
\* happening, for connection c."
\* Literally: "Internal(c) is defined as: ErrorDone(c) or Shutdown(c) or
\*   CbEnd(c) or Watch(c) or WatchClose(c) or WatchCloseWait(c) or Remove(c)
\*   or Notify(c)."
Internal(c) ==
    \/ ErrorDone(c) \/ Shutdown(c) \/ CbEnd(c) \/ Watch(c) \/ WatchClose(c)
    \/ WatchCloseWait(c) \/ Remove(c) \/ Notify(c)

\* Literally: "Next is defined as: there exists a connection c such that
\*   Internal(c) or QuietClose(c) or ErrorClose(c) or CbStart(c) or CbAdd(c)
\*   or Add(c); or Finished."
Next ==
    \/ \E c \in Conns :
          Internal(c) \/ QuietClose(c) \/ ErrorClose(c) \/ CbStart(c)
          \/ CbAdd(c) \/ Add(c)
    \/ Finished

\* In English: "Every internal step that stays possible eventually happens,
\* and every connection is added to the manager and eventually closed."
\* Literally: "Spec is defined as: Init, and always [Next] on vars, and for
\*   every connection c weak fairness on vars of Internal(c), of Add(c) and of
\*   QuietClose(c)."
Spec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Conns :
          WF_vars(Internal(c)) /\ WF_vars(Add(c)) /\ WF_vars(QuietClose(c))

-----------------------------------------------------------------------------
(* Properties *)

\* In English: "The cleanup runs at most once for each connection."
\* Literally: "CleanedOnce is defined as: for every connection c, notified[c]
\*   is at most 1."
CleanedOnce == \A c \in Conns : notified[c] <= 1

\* In English: "Once a connection's cleanup has run and its callback has
\* returned, no client state belongs to it (no chain iterator is leaked)."
\* Literally: "NoStaleClientState is defined as: for every connection c, if
\*   notified[c] is at least 1 and cb[c] equals "idle" then state does not
\*   equal c."
NoStaleClientState ==
    \A c \in Conns : notified[c] >= 1 /\ cb[c] = "idle" => state /= c

\* In English: "The manager never holds a connection whose cleanup ran."
\* Literally: "NoCleanedEntry is defined as: table equals None or
\*   notified[table] equals 0."
NoCleanedEntry == table = None \/ notified[table] = 0

\* In English: "Client state is owned by the connection whose callback
\* created it: no connection is served another's cursor and iterator."
\* Literally: "NoForeignState is defined as: if state does not equal None
\*   then creator equals state."
NoForeignState == state /= None => creator = state

\* In English: "No connection removes or replaces the client state of
\* another connection that is still open."
\* Literally: "NoLiveStateDropped is defined as: dropped is not true."
NoLiveStateDropped == ~dropped

\* In English: "Every connection added is eventually cleaned up, exactly
\* once (the eviction counts)."
\* Literally: "EveryConnCleaned is defined as: for every connection c,
\*   watcher[c] does not equal "none" leads to notified[c] equals 1."
EveryConnCleaned ==
    \A c \in Conns : (watcher[c] /= "none") ~> (notified[c] = 1)
=============================================================================
