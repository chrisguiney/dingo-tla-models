---------------------------- MODULE ConnLifecycle ----------------------------
(***************************************************************************)
(* How Dingo's connection manager tracks gOuroboros connections, and what  *)
(* a protocol callback still running at teardown can leave behind.         *)
(*                                                                         *)
(* Two gOuroboros connections share one ConnectionId when their local and  *)
(* remote addresses compare equal, and the second one added replaces the   *)
(* first. ConnectionId holds the two net.Addr values; TCP and unix sockets *)
(* put pointers there, a *net.TCPAddr or a *net.UnixAddr, so every         *)
(* connection gets a distinct ConnectionId whatever its port or fd number. *)
(* A Windows named pipe (go-winio v0.6.4 pipe.go: pipeAddress is a string  *)
(* type, and LocalAddr and RemoteAddr both return the pipe path) compares  *)
(* by value: every client of Dingo's local named-pipe listener has the     *)
(* same ConnectionId.                                                      *)
(*                                                                         *)
(* Dingo (origin/main bc5956337, gOuroboros v0.220.4):                     *)
(*   Add      connmanager/connection_manager.go                            *)
(*            addConnectionImplWithAdmission, after the new connection's   *)
(*            handshake: on a ConnectionId collision between two           *)
(*            connections of the same direction (two named-pipe clients)   *)
(*            it deletes the old entry and, with its lock released,        *)
(*            Closes the old connection (doneChan closes first; Close      *)
(*            returns once shutdown is done) and calls ConnClosedOwnerFunc *)
(*            for it (errConnectionReplaced); then it stores the new entry *)
(*            and starts its watcher. That is the eviction: the manager    *)
(*            closes one connection of a colliding pair, the one added     *)
(*            first. (An inbound node-to-node connection that collides     *)
(*            with an outbound one is closed instead and never added; that *)
(*            branch is node-to-node only and not modelled.)               *)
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
(*            State.AddClient registers the connection's client state, a   *)
(*            cursor and a live chain iterator, or returns the existing    *)
(*            state for connId; AddMode below. A callback that returns an  *)
(*            error tears its connection down.                             *)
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
(*   "takeover"  Dingo main (bc5956337): AddClient returns the existing    *)
(*               state for the ConnectionId and records the caller's       *)
(*               Server as its owner, whichever connection created it;     *)
(*   "owner"     the fix as first written: a caller whose                  *)
(*               ConnectionDoneChan is closed is refused; state another    *)
(*               Server owns is replaced by fresh state if that owner's    *)
(*               connection is done, and refused otherwise. Refusing an    *)
(*               open caller fails its callback, which tears down a        *)
(*               connection the manager may be about to keep;              *)
(*   "wait"      the fix (fix/chainsync-client-owner-takeover ebc3c2f3b):  *)
(*               AddClient(connId, point, Server, ConnectionDoneChan)      *)
(*               refuses a caller whose doneChan is closed, replaces the   *)
(*               state of an owner whose doneChan is closed, and while     *)
(*               that owner is open waits for its doneChan or the          *)
(*               caller's own, then tries again. The eviction closes one   *)
(*               of the two, so the wait ends;                             *)
(*   "waitOther" a mutation: the wait watches the owner's doneChan only;   *)
(*   "replace"   a mutation: a different owner always gets fresh state,    *)
(*               dropping the other's.                                     *)
(* Constant Sequential: the second connection opens only after the first   *)
(* was added and its doneChan closed: a local client that reconnects on    *)
(* the named pipe. FALSE lets two pipe clients run at once.                *)
(*                                                                         *)
(* No Cardano reference: this is Dingo's own bookkeeping. UNSOURCED: no  *)
(* reference rule was read for it; NoStaleClientState asks that no         *)
(* per-connection state outlive the connection's cleanup, NoForeignState   *)
(* that no connection is served state another created,                    *)
(* NoLiveStateDropped that no connection removes a live one's state,       *)
(* NoKeptConnRefused that the chain-sync server never tears down the       *)
(* connection the manager keeps, and CallbacksReturn that no callback      *)
(* waits forever.                                                          *)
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
    AddMode,        \* AddClient on another owner's state: "takeover", "owner",
                    \* "wait", "waitOther", "replace"
    Sequential      \* the second connection opens only after the first is done

\* Literally: "Conns is defined as the set containing 1 and 2."
Conns == {1, 2}
\* Literally: "None is defined as 0."
None == 0
\* In English: "The other connection of the pair."
\* Literally: "Other(c) is defined as 3 minus c."
Other(c) == 3 - c

VARIABLES
    phase,     \* per connection: "live", "erring" (error queued, doneChan
               \* still open), "closing" (doneChan closed), "shut" (shutdown done)
    errQ,      \* per connection: TRUE once an error is queued on ErrorChan
    cb,        \* per connection: its callback: "idle", "running",
               \* "waiting" (blocked in AddClient), "added"
    waitOn,    \* per connection: whose doneChan a waiting callback watches
    cbUsed,    \* per connection: TRUE once its one callback has started
    watcher,   \* per connection: "none" (not added), "evict" (Add is
               \* closing the other connection), "wait", "close",
               \* "closeWait", "remove", "notify", "done"
    notified,  \* per connection: how many times the cleanup ran for it
    table,     \* which connection the manager holds for the ConnectionId
    state,     \* which connection's chain-sync Server owns the client state
    creator,   \* which connection's callback created that state (its cursor
               \* and chain iterator)
    dropped,   \* TRUE once a connection removed or replaced state created by
               \* another connection whose doneChan was still open
    refused,   \* per connection: TRUE once AddClient refused its callback
               \* while its doneChan was open
    evicted    \* per connection: TRUE once the manager evicted it for the
               \* other connection

\* Literally: "cstate is defined as the tuple of state, creator and dropped."
cstate == <<state, creator, dropped>>

\* Literally: "cbvars is defined as the tuple of cb, waitOn and cbUsed."
cbvars == <<cb, waitOn, cbUsed>>

\* Literally: "rvars is defined as the tuple of refused and evicted."
rvars == <<refused, evicted>>

\* Literally: "vars is defined as the tuple of all thirteen variables."
vars == <<phase, errQ, cbvars, watcher, notified, table, cstate, rvars>>

\* In English: "Both connections are set up and running; neither is added to
\* the manager; no client state exists."
\* Literally: "Init is defined as: phase maps every connection to "live",
\*   errQ to FALSE, cb to "idle", waitOn to None, cbUsed to FALSE, watcher
\*   to "none", notified to 0, and refused and evicted to FALSE; and
\*   table, state and
\*   creator equal None, and dropped equals FALSE."
Init ==
    /\ phase = [c \in Conns |-> "live"]
    /\ errQ = [c \in Conns |-> FALSE]
    /\ cb = [c \in Conns |-> "idle"]
    /\ waitOn = [c \in Conns |-> None]
    /\ cbUsed = [c \in Conns |-> FALSE]
    /\ watcher = [c \in Conns |-> "none"]
    /\ notified = [c \in Conns |-> 0]
    /\ table = None
    /\ state = None
    /\ creator = None
    /\ dropped = FALSE
    /\ refused = [c \in Conns |-> FALSE]
    /\ evicted = [c \in Conns |-> FALSE]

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

\* In English: "Under Sequential the second connection exists only once the
\* first was added and its doneChan closed: the client reconnects."
\* Literally: "Opened(c) is defined as: if Sequential and c equals 2 then
\*   watcher[1] does not equal "none" and Done(1)."
Opened(c) == (Sequential /\ c = 2) => (watcher[1] /= "none" /\ Done(1))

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
    /\ UNCHANGED <<errQ, cbvars, watcher, notified, table, cstate, rvars>>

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
    /\ UNCHANGED <<cbvars, watcher, notified, table, cstate, rvars>>

\* In English: "Without DoneFirst: the forwarder's requestClose after it
\* sent the error."
\* Literally: "ErrorDone(c) is defined as: phase[c] equals "erring", and
\*   phase in the next state is phase with c mapped to "closing", and the
\*   other variables are unchanged."
ErrorDone(c) ==
    /\ phase[c] = "erring"
    /\ phase' = [phase EXCEPT ![c] = "closing"]
    /\ UNCHANGED <<errQ, cbvars, watcher, notified, table, cstate, rvars>>

\* In English: "Shutdown finishes, and the owned ErrorChan closes; with
\* JoinedClose only once c's callback has returned."
\* Literally: "Shutdown(c) is defined as: phase[c] equals "closing", and
\*   (JoinedClose implies cb[c] equals "idle"), and phase in the next state is
\*   phase with c mapped to "shut", and the other variables are unchanged."
Shutdown(c) ==
    /\ phase[c] = "closing"
    /\ JoinedClose => cb[c] = "idle"
    /\ phase' = [phase EXCEPT ![c] = "shut"]
    /\ UNCHANGED <<errQ, cbvars, watcher, notified, table, cstate, rvars>>

\* In English: "A chain-sync server callback of c starts, while c runs."
\* Literally: "CbStart(c) is defined as: Opened(c), and phase[c] equals
\*   "live", and cbUsed[c] is not true, and cb in the next state is cb with
\*   c mapped to "running", and cbUsed in the next state is cbUsed with c
\*   mapped to TRUE, and the other variables are unchanged."
CbStart(c) ==
    /\ Opened(c) /\ phase[c] = "live" /\ ~cbUsed[c]
    /\ cb' = [cb EXCEPT ![c] = "running"]
    /\ cbUsed' = [cbUsed EXCEPT ![c] = TRUE]
    /\ UNCHANGED <<phase, errQ, waitOn, watcher, notified, table, cstate, rvars>>

\* In English: "c's callback creates fresh client state: its own cursor and
\* chain iterator, owned by c's Server."
\* Literally: "Fresh(c) is defined as: state and creator in the next state
\*   equal c."
Fresh(c) == state' = c /\ creator' = c

\* In English: "State another Server owns and that owner's doneChan is
\* open."
\* Literally: "LiveOther(c) is defined as: state is neither None nor c, and
\*   not Done(state)."
LiveOther(c) == state /= None /\ state /= c /\ ~Done(state)

\* In English: "AddClient refuses c's callback, which returns an error. If
\* c was still open, the error tears c down."
\* Literally: "Refuse(c) is defined as: cb in the next state maps c to
\*   "idle", and if Done(c) then errQ, phase and refused are unchanged,
\*   else refused in the next state maps c to TRUE, errQ in the next state
\*   maps c to TRUE, and phase in the next state maps c to (if phase[c]
\*   equals "live" then (if DoneFirst then "closing" else "erring") else
\*   phase[c]); and cstate and evicted are unchanged."
Refuse(c) ==
    /\ cb' = [cb EXCEPT ![c] = "idle"]
    /\ IF Done(c)
           THEN UNCHANGED <<errQ, phase, rvars>>
           ELSE /\ refused' = [refused EXCEPT ![c] = TRUE]
                /\ errQ' = [errQ EXCEPT ![c] = TRUE]
                /\ phase' = [phase EXCEPT ![c] =
                       IF @ = "live"
                           THEN IF DoneFirst THEN "closing" ELSE "erring"
                           ELSE @]
    /\ UNCHANGED <<cstate, evicted>>

\* In English: "The callback calls AddClient. With no state it creates
\* fresh state; its own state is returned. State another Server owns is,
\* by AddMode: taken over as it is ("takeover", Dingo main); replaced by
\* fresh state ("replace"; "owner", "wait" and "waitOther" when that
\* owner's doneChan is closed). Under "owner", "wait" and "waitOther" a
\* caller whose doneChan is closed is refused. State of an open owner is
\* refused under "owner", and waited for under "wait" and "waitOther"."
\* Literally: "CbAdd(c) is defined as: cb[c] equals "running", and: if
\*   AddMode is not "takeover" or "replace" and Done(c) then Refuse(c);
\*   else if AddMode equals "owner" and LiveOther(c) then Refuse(c); else
\*   if AddMode is "wait" or "waitOther" and LiveOther(c) then cb in the
\*   next state maps c to "waiting", waitOn in the next state maps c to
\*   state, and cstate is unchanged; else cb in the next state maps c to
\*   "added", and if state equals None then Fresh(c) and dropped is
\*   unchanged, else if state equals c then cstate is unchanged, else if
\*   AddMode equals "takeover" then state in the next state equals c and
\*   creator and dropped are unchanged, else Fresh(c) and dropped in the
\*   next state equals (dropped or not Done(creator)); and the other
\*   variables are unchanged."
CbAdd(c) ==
    /\ cb[c] = "running"
    /\ IF AddMode \notin {"takeover", "replace"} /\ Done(c)
           THEN Refuse(c) /\ UNCHANGED waitOn
       ELSE IF AddMode = "owner" /\ LiveOther(c)
           THEN Refuse(c) /\ UNCHANGED waitOn
       ELSE IF AddMode \in {"wait", "waitOther"} /\ LiveOther(c)
           THEN /\ cb' = [cb EXCEPT ![c] = "waiting"]
                /\ waitOn' = [waitOn EXCEPT ![c] = state]
                /\ UNCHANGED <<cstate, errQ, phase, rvars>>
       ELSE /\ cb' = [cb EXCEPT ![c] = "added"]
            /\ IF state = None
                   THEN Fresh(c) /\ UNCHANGED dropped
               ELSE IF state = c
                   THEN UNCHANGED cstate
               ELSE IF AddMode = "takeover"
                   THEN state' = c /\ UNCHANGED <<creator, dropped>>
               ELSE Fresh(c) /\ dropped' = (dropped \/ ~Done(creator))
            /\ UNCHANGED <<waitOn, errQ, phase, rvars>>
    /\ UNCHANGED <<cbUsed, watcher, notified, table>>

\* In English: "A waiting AddClient wakes when the owner's doneChan closes,
\* or ("wait" only) its own caller's, and tries again."
\* Literally: "CbWake(c) is defined as: cb[c] equals "waiting", and
\*   (Done(waitOn[c]) or (AddMode equals "wait" and Done(c))), and cb in the
\*   next state maps c to "running", waitOn in the next state maps c to
\*   None, and the other variables are unchanged."
CbWake(c) ==
    /\ cb[c] = "waiting"
    /\ Done(waitOn[c]) \/ (AddMode = "wait" /\ Done(c))
    /\ cb' = [cb EXCEPT ![c] = "running"]
    /\ waitOn' = [waitOn EXCEPT ![c] = None]
    /\ UNCHANGED <<phase, errQ, cbUsed, watcher, notified, table, cstate, rvars>>

\* In English: "The callback returns. With Recheck, a callback that
\* registered state first checks its ConnectionDoneChan, and undoes the
\* registration if the connection is shutting down. A callback that has not
\* reached AddClient may also return early once its connection is shutting
\* down."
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
    /\ UNCHANGED <<phase, errQ, waitOn, cbUsed, watcher, notified, table, rvars>>

-----------------------------------------------------------------------------
(* Dingo's connection manager *)

\* In English: "AddConnection(c). With no entry for the ConnectionId it
\* stores c and starts c's watcher. If the manager holds the other
\* connection e, the eviction begins: it deletes e's entry and Closes e,
\* which closes e's doneChan at once."
\* Literally: "Add(c) is defined as: watcher[c] equals "none" and Opened(c),
\*   and if table equals None then table in the next state equals c,
\*   watcher in the next state maps c to "wait", and phase is unchanged;
\*   else table in the next state equals None, watcher in the next state
\*   maps c to "evict", evicted in the next state maps the other
\*   connection to TRUE, and phase in the next state maps the other
\*   connection to "closing" if it was "live" or "erring" (unchanged
\*   otherwise); and the other variables are unchanged."
Add(c) ==
    /\ watcher[c] = "none" /\ Opened(c)
    /\ IF table = None
           THEN /\ table' = c
                /\ watcher' = [watcher EXCEPT ![c] = "wait"]
                /\ UNCHANGED <<phase, evicted>>
           ELSE /\ table' = None
                /\ evicted' = [evicted EXCEPT ![Other(c)] = TRUE]
                /\ watcher' = [watcher EXCEPT ![c] = "evict"]
                /\ phase' = [phase EXCEPT ![Other(c)] =
                                IF @ \in {"live", "erring"} THEN "closing" ELSE @]
    /\ UNCHANGED <<errQ, cbvars, notified, cstate, refused>>

\* In English: "The eviction ends: Close of the other connection e returned
\* (its shutdown is done, and with JoinedClose its callback returned); the
\* manager runs the cleanup for e, then stores c and starts c's watcher."
\* Literally: "Evicted(c) is defined as: watcher[c] equals "evict", and
\*   phase[Other(c)] equals "shut", and notified in the next state is
\*   notified with Other(c)'s count increased by 1, and Cleanup(Other(c)),
\*   and table in the next state equals c, and watcher in the next state
\*   maps c to "wait", and the other variables are unchanged."
Evicted(c) ==
    /\ watcher[c] = "evict" /\ phase[Other(c)] = "shut"
    /\ notified' = [notified EXCEPT ![Other(c)] = @ + 1]
    /\ Cleanup(Other(c))
    /\ table' = c
    /\ watcher' = [watcher EXCEPT ![c] = "wait"]
    /\ UNCHANGED <<phase, errQ, cbvars, rvars>>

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
    /\ UNCHANGED <<phase, errQ, cbvars, notified, table, cstate, rvars>>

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
    /\ UNCHANGED <<errQ, cbvars, notified, table, cstate, rvars>>

\* In English: "Close returns once shutdown is done."
\* Literally: "WatchCloseWait(c) is defined as: watcher[c] equals
\*   "closeWait", and phase[c] equals "shut", and watcher in the next state is
\*   watcher with c mapped to "remove", and the other variables are
\*   unchanged."
WatchCloseWait(c) ==
    /\ watcher[c] = "closeWait" /\ phase[c] = "shut"
    /\ watcher' = [watcher EXCEPT ![c] = "remove"]
    /\ UNCHANGED <<phase, errQ, cbvars, notified, table, cstate, rvars>>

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
    /\ UNCHANGED <<phase, errQ, cbvars, notified, cstate, rvars>>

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
    /\ UNCHANGED <<phase, errQ, cbvars, table, rvars>>

\* In English: "Nothing is left to do."
\* Literally: "Finished is defined as: for every connection c, watcher[c]
\*   equals "done" and cb[c] equals "idle", and all variables are unchanged."
Finished ==
    /\ \A c \in Conns : watcher[c] = "done" /\ cb[c] = "idle"
    /\ UNCHANGED vars

\* In English: "The steps the code takes by itself, which must keep
\* happening, for connection c."
\* Literally: "Internal(c) is defined as: ErrorDone(c) or Shutdown(c) or
\*   CbAdd(c) or CbWake(c) or CbEnd(c) or Watch(c) or WatchClose(c) or
\*   WatchCloseWait(c) or Remove(c) or Notify(c) or Evicted(c)."
Internal(c) ==
    \/ ErrorDone(c) \/ Shutdown(c) \/ CbAdd(c) \/ CbWake(c) \/ CbEnd(c)
    \/ Watch(c) \/ WatchClose(c) \/ WatchCloseWait(c) \/ Remove(c)
    \/ Notify(c) \/ Evicted(c)

\* Literally: "Next is defined as: there exists a connection c such that
\*   Internal(c) or QuietClose(c) or ErrorClose(c) or CbStart(c) or Add(c);
\*   or Finished."
Next ==
    \/ \E c \in Conns :
          Internal(c) \/ QuietClose(c) \/ ErrorClose(c) \/ CbStart(c)
          \/ Add(c)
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

\* In English: "As Spec, but a connection is never bound to close by
\* itself: a local client may stay connected for good. Only the manager's
\* eviction ends one of two colliding connections."
\* Literally: "EvictionSpec is defined as: Init, and always [Next] on vars,
\*   and for every connection c weak fairness on vars of Internal(c) and of
\*   Add(c)."
EvictionSpec ==
    /\ Init /\ [][Next]_vars
    /\ \A c \in Conns : WF_vars(Internal(c)) /\ WF_vars(Add(c))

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

\* In English: "AddClient never refuses, while it is open, the connection
\* the manager keeps when it evicts the other: the chain-sync server does
\* not tear down the survivor of a ConnectionId collision, which would
\* leave the client with neither connection."
\* Literally: "NoKeptConnRefused is defined as: for every connection c, not
\*   (refused[c] and evicted[Other(c)])."
NoKeptConnRefused == \A c \in Conns : ~(refused[c] /\ evicted[Other(c)])

\* In English: "Every callback that starts returns: none waits forever in
\* AddClient."
\* Literally: "CallbacksReturn is defined as: for every connection c,
\*   cb[c] does not equal "idle" leads to cb[c] equals "idle"."
CallbacksReturn == \A c \in Conns : (cb[c] /= "idle") ~> (cb[c] = "idle")
=============================================================================
