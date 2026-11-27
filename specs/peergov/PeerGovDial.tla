----------------------------- MODULE PeerGovDial -----------------------------
(***************************************************************************)
(* Dingo's peer governor: one peer address, the entry the governor keeps   *)
(* for it, the outbound dial worker it reserves for that entry, and the    *)
(* connections the dials and the remote open.                              *)
(*                                                                         *)
(* Dingo (origin/main f4e9f6fb8, gOuroboros v0.220.4), peergov/:           *)
(*   entry    p.peers holds at most one *Peer per normalized address. The  *)
(*            entry is a pointer: removing the address and adding it again *)
(*            (AddPeer, addLedgerPeerContext) makes a new *Peer, which the *)
(*            model calls a new generation.                                *)
(*   recon    Peer.Reconnecting: spawnOutboundConnectionLocked sets it on  *)
(*            the entry before starting the worker, and does not start one *)
(*            while it is set (connections.go 229-249).                    *)
(*   worker   createOutboundConnection(peer, reserved=true)                *)
(*            (connections.go 251-734). Each loop iteration, under p.mu,   *)
(*            looks the address up again (peerIndexByAddress) and goes on  *)
(*            with whatever entry it finds there; it stops if the address  *)
(*            is gone or that entry already has a client-capable           *)
(*            connection. It dials with p.mu released. On success it looks *)
(*            the address up again and attachOutboundConnLocked records    *)
(*            the connection on the entry found, overwriting               *)
(*            Peer.Connection, and the entry becomes warm. Its deferred    *)
(*            cleanup clears Reconnecting only on the entry it reserved.   *)
(*   forget   an entry removed from p.peers. enforceStateLimit             *)
(*            (reconcile.go 633-781) removes cold peers over               *)
(*            TargetNumberOfKnownPeers and warm peers over                 *)
(*            TargetNumberOfEstablishedPeers (closing their connection),   *)
(*            reconcile.go 152-185 removes a peer over                     *)
(*            MaxReconnectFailureThreshold; none of them looks at          *)
(*            Reconnecting.                                                *)
(*   handle   handleConnectionClosedEvent (connections.go 979-1189): the   *)
(*            entry whose Connection has the closed ConnectionId drops it, *)
(*            becomes cold, and a worker is spawned unless one is reserved.*)
(*   inbound  handleInboundConnectionEvent (connections.go 780-959): a     *)
(*            duplex inbound connection replaces the entry's Connection,   *)
(*            client-capable or not, and the entry becomes warm.           *)
(*   promote  reconcile.go 270-452 and SetPeerHotByConnId (peers.go        *)
(*            1053-1070) make a warm peer with a client connection hot;    *)
(*            reconcile.go 76-104 demotes a hot one to warm.               *)
(*   churn    gossipChurn (churn.go 25-229) demotes a hot peer to cold and *)
(*            closes its connection.                                       *)
(*   redial   redialDisconnectedPeersLocked (recovery.go 183-197) spawns a *)
(*            worker for an entry with no connection and none reserved.    *)
(*                                                                         *)
(* Reference (ouroboros-network 5f356486ab3e,                              *)
(* ouroboros-network/lib/Ouroboros/Network/PeerSelection/):                *)
(*   Governor/Types.hs 1424-1433: inProgressPromoteCold is a subset of     *)
(*   the cold peers; a peer being promoted is in it until the job ends.    *)
(*   Governor/EstablishedPeers.hs 315-319: a peer already in               *)
(*   inProgressPromoteCold is never picked again.                          *)
(*   Governor/KnownPeers.hs 545-553: the peers a known-peers excess may    *)
(*   forget exclude established peers and inProgressPromoteCold.           *)
(* So the reference never runs two promotions of one address, and never    *)
(* forgets a peer whose promotion is in flight.                            *)
(*                                                                         *)
(* Constants:                                                              *)
(*   ForgetInFlight     an entry with a reserved worker may be forgotten   *)
(*                      (Dingo: TRUE; the reference: FALSE)                *)
(*   WorkerIdentity     the fix: the worker stops, and closes a connection *)
(*                      it dialled, once the entry at its address is not   *)
(*                      the one it reserved                                *)
(*   FailureIdentity    the fix: a failed dial is charged only to the      *)
(*                      entry the worker reserved. Dingo main charges the  *)
(*                      entry it finds at the address: backoff, and for a  *)
(*                      never-connected discovered peer removal plus a     *)
(*                      deny entry (connections.go 652-735)                *)
(*   AttachKeepsClient  the fix: a dial that completes while the entry     *)
(*                      already holds a connection closes the new one      *)
(*                      instead of overwriting the held one                *)
(*   AttachChecksLive   the fix: under p.mu, the attach first checks that  *)
(*                      the connection manager still holds the connection  *)
(*                      (GetConnectionById), as the inbound handler does;  *)
(*                      a connection already removed is not recorded, and  *)
(*                      the worker dials again. The manager's watcher      *)
(*                      removes the connection before it publishes the     *)
(*                      close event, so either the check sees it gone or   *)
(*                      the event's handler runs after the attach          *)
(*   Inbound            the remote may also open a duplex connection       *)
(*   CloseMakesCold     the close handler makes the entry cold (FALSE: a   *)
(*                      mutation that only drops the connection)           *)
(*                                                                         *)
(* Connection ids are bounded by MaxConn, generations by MaxGen, live      *)
(* workers by MaxWorkers; a dial or a spawn waits when none is left.       *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    MaxGen,             \* how many times the address may be added
    MaxConn,            \* how many connections may be opened in all
    MaxWorkers,         \* how many dial workers may run at once
    ForgetInFlight,     \* an entry with a reserved worker may be forgotten
    WorkerIdentity,     \* the fix: a worker follows only the entry it reserved
    FailureIdentity,    \* the fix: a failed dial drops only the worker's own entry
    AttachKeepsClient,  \* the fix: a dial never overwrites a held connection
    AttachChecksLive,   \* the fix: a dial records only a connection still open
    Inbound,            \* the remote may open a duplex connection
    CloseMakesCold      \* the close handler makes the entry cold (FALSE: a mutation)

\* Literally: "None is defined as 0."
None == 0
\* Literally: "Gens is defined as the set of numbers from 1 to MaxGen."
Gens == 1..MaxGen
\* Literally: "ConnIds is defined as the set of numbers from 1 to MaxConn."
ConnIds == 1..MaxConn
\* Literally: "Workers is defined as the set of numbers from 1 to MaxWorkers."
Workers == 1..MaxWorkers

VARIABLES
    entry,     \* generation of the address's entry in p.peers, None if absent
    gen,       \* how many generations have been created
    recon,     \* per generation: its entry's Reconnecting flag
    pstate,    \* the entry's state: "cold", "warm", "hot"
    pconn,     \* the connection the entry holds (Peer.Connection), or None
    wpc,       \* per worker: "none" (free), "loop", "dial", "attach"
    wgen,      \* per worker: the generation it reserved
    wconn,     \* per worker: the connection its dial opened, or None
    conn,      \* per connection id: "unused", "open", "closed"
    lane,      \* closed connections whose close event the handler has not run
    ever,      \* per generation: the entry has held a connection (EverConnected)
    foreignDrop \* history: a worker's failed dial removed an entry it did not reserve

\* Literally: "wvars is defined as the tuple of wpc, wgen and wconn."
wvars == <<wpc, wgen, wconn>>
\* Literally: "pvars is defined as the tuple of entry, gen, recon, pstate
\*   and pconn."
pvars == <<entry, gen, recon, pstate, pconn>>
\* Literally: "vars is defined as the tuple of every variable."
vars == <<pvars, wvars, conn, lane, ever, foreignDrop>>

\* In English: "The address is not known yet; nothing runs."
\* Literally: "Init is defined as: entry equals None, gen equals 0, recon
\*   maps every generation to FALSE, pstate equals "cold", pconn equals
\*   None, wpc maps every worker to "none", wgen and wconn map every worker
\*   to None, conn maps every id to "unused", and lane is the empty
\*   sequence, ever maps every generation to FALSE, and foreignDrop is
\*   FALSE."
Init ==
    /\ entry = None
    /\ gen = 0
    /\ recon = [g \in Gens |-> FALSE]
    /\ pstate = "cold"
    /\ pconn = None
    /\ wpc = [w \in Workers |-> "none"]
    /\ wgen = [w \in Workers |-> None]
    /\ wconn = [w \in Workers |-> None]
    /\ conn = [c \in ConnIds |-> "unused"]
    /\ lane = <<>>
    /\ ever = [g \in Gens |-> FALSE]
    /\ foreignDrop = FALSE

\* In English: "A worker slot is free."
\* Literally: "FreeWorker is defined as: there exists a worker w such that
\*   wpc[w] equals "none"."
FreeWorker == \E w \in Workers : wpc[w] = "none"

\* In English: "The lowest free worker slot."
\* Literally: "NewWorker is defined as the w in Workers with wpc[w] equal to
\*   "none" such that no smaller worker is free."
NewWorker ==
    CHOOSE w \in Workers :
        wpc[w] = "none" /\ \A v \in Workers : (v < w => wpc[v] /= "none")

\* In English: "The lowest unused connection id, if any is left."
\* Literally: "FreeConn is defined as: there exists a c with conn[c] equal
\*   to "unused"; NewConn is the smallest such c."
FreeConn == \E c \in ConnIds : conn[c] = "unused"
NewConn ==
    CHOOSE c \in ConnIds :
        conn[c] = "unused" /\ \A d \in ConnIds : (d < c => conn[d] /= "unused")

\* In English: "spawnOutboundConnectionLocked for generation g: reserve the
\* entry and start a worker in a free slot."
\* Literally: "Spawn(g) is defined as: with w equal to NewWorker, recon in
\*   the next state is recon with g mapped to TRUE, wpc with w mapped to
\*   "loop", wgen with w mapped to g, wconn with w mapped to None."
Spawn(g) ==
    LET w == NewWorker IN
    /\ recon' = [recon EXCEPT ![g] = TRUE]
    /\ wpc' = [wpc EXCEPT ![w] = "loop"]
    /\ wgen' = [wgen EXCEPT ![w] = g]
    /\ wconn' = [wconn EXCEPT ![w] = None]

\* In English: "The worker's deferred cleanup: free its slot, and clear
\* Reconnecting only if its reserved entry is still the address's entry."
\* Literally: "Exit(w) is defined as: wpc in the next state is wpc with w
\*   mapped to "none", wconn with w mapped to None, and recon in the next
\*   state is recon with wgen[w] mapped to FALSE if entry equals wgen[w],
\*   else recon is unchanged."
Exit(w) ==
    /\ wpc' = [wpc EXCEPT ![w] = "none"]
    /\ wconn' = [wconn EXCEPT ![w] = None]
    /\ recon' = IF entry = wgen[w] THEN [recon EXCEPT ![wgen[w]] = FALSE]
                                   ELSE recon

\* In English: "Close connection c from this side: it becomes closed and
\* its close event joins the handler's queue."
\* Literally: "CloseConn(c) is defined as: conn in the next state is conn
\*   with c mapped to "closed", and lane in the next state is lane with c
\*   appended."
CloseConn(c) ==
    /\ conn' = [conn EXCEPT ![c] = "closed"]
    /\ lane' = Append(lane, c)

\* In English: "The worker has lost the entry it reserved: the address is
\* gone, or (with the fix) it holds a newer entry."
\* Literally: "Lost(w) is defined as: entry equals None, or WorkerIdentity
\*   and entry does not equal wgen[w]."
Lost(w) == entry = None \/ (WorkerIdentity /\ entry /= wgen[w])

-----------------------------------------------------------------------------
(* The governor *)

\* In English: "AddPeer (peer sharing, ledger discovery) adds the address as
\* a new cold entry and spawns its dial worker."
\* Literally: "Discover is defined as: entry equals None, gen is less than
\*   MaxGen, and FreeWorker; entry and gen in the next state equal gen + 1,
\*   pstate equals "cold", pconn equals None, Spawn(gen + 1), and conn and
\*   lane are unchanged."
Discover ==
    /\ entry = None /\ gen < MaxGen /\ FreeWorker
    /\ entry' = gen + 1
    /\ gen' = gen + 1
    /\ pstate' = "cold"
    /\ pconn' = None
    /\ Spawn(gen + 1)
    /\ UNCHANGED <<conn, lane>>

\* In English: "A cold entry with no connection is removed (known-peer
\* limit, repeated failures). Dingo does so even while its worker runs."
\* Literally: "ForgetCold is defined as: entry does not equal None, pstate
\*   equals "cold", pconn equals None, and (ForgetInFlight or recon[entry]
\*   is FALSE); entry in the next state equals None, and the other
\*   variables are unchanged."
ForgetCold ==
    /\ entry /= None /\ pstate = "cold" /\ pconn = None
    /\ ForgetInFlight \/ ~recon[entry]
    /\ entry' = None
    /\ UNCHANGED <<gen, recon, pstate, pconn, wvars, conn, lane>>

\* In English: "A warm entry over the established-peer limit is removed and
\* its connection closed."
\* Literally: "ForgetWarm is defined as: entry does not equal None, pstate
\*   equals "warm", pconn does not equal None, and conn[pconn] equals
\*   "open"; entry in the next state equals None, pconn equals None,
\*   CloseConn(pconn), and the other variables are unchanged."
ForgetWarm ==
    /\ entry /= None /\ pstate = "warm" /\ pconn /= None
    /\ conn[pconn] = "open"
    /\ entry' = None
    /\ pconn' = None
    /\ CloseConn(pconn)
    /\ UNCHANGED <<gen, recon, pstate, wvars>>

\* In English: "Reconcile or SetPeerHotByConnId promotes a warm entry that
\* holds a connection to hot."
\* Literally: "Promote is defined as: entry does not equal None, pstate
\*   equals "warm", and pconn does not equal None; pstate in the next state
\*   equals "hot", and the other variables are unchanged."
Promote ==
    /\ entry /= None /\ pstate = "warm" /\ pconn /= None
    /\ pstate' = "hot"
    /\ UNCHANGED <<entry, gen, recon, pconn, wvars, conn, lane>>

\* In English: "Reconcile demotes a hot entry to warm (inactivity)."
\* Literally: "Demote is defined as: entry does not equal None and pstate
\*   equals "hot"; pstate in the next state equals "warm", and the other
\*   variables are unchanged."
Demote ==
    /\ entry /= None /\ pstate = "hot"
    /\ pstate' = "warm"
    /\ UNCHANGED <<entry, gen, recon, pconn, wvars, conn, lane>>

\* In English: "Gossip churn demotes a hot entry to cold and closes its
\* connection. The close event finds no entry holding it, so it spawns no
\* worker."
\* Literally: "Churn is defined as: entry does not equal None, pstate
\*   equals "hot", pconn does not equal None, and conn[pconn] equals
\*   "open"; pstate in the next state equals "cold", pconn equals None,
\*   CloseConn(pconn), and the other variables are unchanged."
Churn ==
    /\ entry /= None /\ pstate = "hot" /\ pconn /= None
    /\ conn[pconn] = "open"
    /\ pstate' = "cold"
    /\ pconn' = None
    /\ CloseConn(pconn)
    /\ UNCHANGED <<entry, gen, recon, wvars>>

\* In English: "Reconcile's redial: an entry with no connection and no
\* reserved worker gets one."
\* Literally: "Redial is defined as: entry does not equal None, pconn
\*   equals None, recon[entry] is FALSE, and FreeWorker; Spawn(entry), and
\*   the other variables are unchanged."
Redial ==
    /\ entry /= None /\ pconn = None /\ ~recon[entry] /\ FreeWorker
    /\ Spawn(entry)
    /\ UNCHANGED <<entry, gen, pstate, pconn, conn, lane>>

\* In English: "handleConnectionClosedEvent for the oldest queued close: the
\* entry holding that connection drops it, becomes cold and, unless it has
\* a reserved worker, spawns one. A close of a connection no entry holds is
\* ignored."
\* Literally: "Handle is defined as: lane is not empty; with c equal to
\*   Head(lane): if entry does not equal None and pconn equals c, then
\*   pconn in the next state equals None, pstate equals "cold" (if
\*   CloseMakesCold, else unchanged), and if
\*   recon[entry] is FALSE then FreeWorker and Spawn(entry), else recon
\*   and the worker variables are unchanged; otherwise the entry variables
\*   and workers are unchanged; and in either case lane in the next state
\*   equals Tail(lane), and the other variables are unchanged."
Handle ==
    /\ lane /= <<>>
    /\ LET c == Head(lane) IN
       IF entry /= None /\ pconn = c
         THEN /\ pconn' = None
              /\ pstate' = IF CloseMakesCold THEN "cold" ELSE pstate
              /\ IF ~recon[entry]
                   THEN FreeWorker /\ Spawn(entry)
                   ELSE UNCHANGED <<recon, wvars>>
         ELSE UNCHANGED <<pstate, pconn, recon, wvars>>
    /\ lane' = Tail(lane)
    /\ UNCHANGED <<entry, gen, conn>>

-----------------------------------------------------------------------------
(* The remote and the network *)

\* In English: "An open connection fails or the remote closes it."
\* Literally: "RemoteClose(c) is defined as: conn[c] equals "open", and
\*   CloseConn(c), and the other variables are unchanged."
RemoteClose(c) ==
    /\ conn[c] = "open"
    /\ CloseConn(c)
    /\ UNCHANGED <<pvars, wvars>>

\* In English: "The remote dials in with a duplex connection: it replaces
\* the entry's connection, and the entry becomes warm (a hot one too)."
\* Literally: "InboundArrive is defined as: Inbound, entry does not equal
\*   None, and FreeConn; with c equal to NewConn, conn in the next state is
\*   conn with c mapped to "open", pconn equals c, pstate equals "warm",
\*   and the other variables are unchanged."
InboundArrive ==
    /\ Inbound /\ entry /= None /\ FreeConn
    /\ LET c == NewConn IN
       /\ conn' = [conn EXCEPT ![c] = "open"]
       /\ pconn' = c
    /\ pstate' = "warm"
    /\ UNCHANGED <<entry, gen, recon, wvars, lane>>

-----------------------------------------------------------------------------
(* The dial worker *)

\* In English: "The top of the worker's loop, under p.mu: stop if it lost
\* its entry or the entry already holds a connection; otherwise dial."
\* Literally: "WLoop(w) is defined as: wpc[w] equals "loop"; if Lost(w) or
\*   pconn does not equal None, then Exit(w); else wpc in the next state is
\*   wpc with w mapped to "dial", and recon and wconn are unchanged; and
\*   the other variables are unchanged."
WLoop(w) ==
    /\ wpc[w] = "loop"
    /\ IF Lost(w) \/ pconn /= None
         THEN Exit(w)
         ELSE /\ wpc' = [wpc EXCEPT ![w] = "dial"]
              /\ UNCHANGED <<recon, wconn>>
    /\ UNCHANGED <<entry, gen, pstate, pconn, wgen, conn, lane>>

\* In English: "The dial succeeds: a new outbound connection is open."
\* Literally: "WDialOk(w) is defined as: wpc[w] equals "dial" and FreeConn;
\*   with c equal to NewConn, conn in the next state is conn with c mapped
\*   to "open", wconn is wconn with w mapped to c, wpc is wpc with w mapped
\*   to "attach", and the other variables are unchanged."
WDialOk(w) ==
    /\ wpc[w] = "dial" /\ FreeConn
    /\ LET c == NewConn IN
       /\ conn' = [conn EXCEPT ![c] = "open"]
       /\ wconn' = [wconn EXCEPT ![w] = c]
    /\ wpc' = [wpc EXCEPT ![w] = "attach"]
    /\ UNCHANGED <<pvars, wgen, lane>>

\* In English: "The dial fails: back off and loop."
\* Literally: "WDialFail(w) is defined as: wpc[w] equals "dial"; wpc in the
\*   next state is wpc with w mapped to "loop", and the other variables are
\*   unchanged."
WDialFail(w) ==
    /\ wpc[w] = "dial"
    /\ wpc' = [wpc EXCEPT ![w] = "loop"]
    /\ UNCHANGED <<pvars, wgen, wconn, conn, lane>>

\* In English: "The dial fails and the worker drops the never-connected
\* entry at the address (shouldDropNeverConnectedPeerAfterDialFailureLocked
\* removes it and denies the address). Dingo main drops whatever entry it
\* finds there; with FailureIdentity only the one the worker reserved."
\* Literally: "WDialFailDrop(w) is defined as: wpc[w] equals "dial", entry
\*   does not equal None, ever[entry] is FALSE, and (FailureIdentity is
\*   FALSE or entry equals wgen[w]); entry in the next state equals None,
\*   foreignDrop is TRUE if foreignDrop or entry does not equal wgen[w],
\*   Exit(w), and the other variables are unchanged."
WDialFailDrop(w) ==
    /\ wpc[w] = "dial"
    /\ entry /= None /\ ~ever[entry]
    /\ ~FailureIdentity \/ entry = wgen[w]
    /\ entry' = None
    /\ foreignDrop' = (foreignDrop \/ entry /= wgen[w])
    /\ Exit(w)
    /\ UNCHANGED <<gen, pstate, pconn, wgen, conn, lane>>

\* In English: "After the dial, under p.mu: close the connection if the
\* worker lost its entry or (with the fix) the entry already holds one.
\* With AttachChecksLive, a connection that already closed is not recorded
\* and the worker loops to dial again. Otherwise record it on the entry,
\* overwriting what it held, and make the entry warm. Dingo main records a
\* connection whose close event the handler already ignored, because no
\* entry held it then."
\* Literally: "WAttach(w) is defined as: wpc[w] equals "attach"; with c
\*   equal to wconn[w]: if Lost(w) or (AttachKeepsClient and pconn does not
\*   equal None) then CloseConn(c) (only if c is still open), Exit(w), and
\*   pconn and pstate are unchanged; else if AttachChecksLive and conn[c]
\*   does not equal "open" then wpc in the next state is wpc with w mapped
\*   to "loop", wconn with w mapped to None, and the rest unchanged; else
\*   pconn in the next state equals c, pstate equals "warm", Exit(w), and
\*   conn and lane are unchanged; and entry, gen and wgen are unchanged."
WAttach(w) ==
    /\ wpc[w] = "attach"
    /\ LET c == wconn[w] IN
       CASE Lost(w) \/ (AttachKeepsClient /\ pconn /= None) ->
              /\ IF conn[c] = "open" THEN CloseConn(c)
                                     ELSE UNCHANGED <<conn, lane>>
              /\ Exit(w)
              /\ UNCHANGED <<pconn, pstate>>
         [] AttachChecksLive /\ conn[c] /= "open" ->
              /\ wpc' = [wpc EXCEPT ![w] = "loop"]
              /\ wconn' = [wconn EXCEPT ![w] = None]
              /\ UNCHANGED <<recon, pconn, pstate, conn, lane>>
         [] OTHER ->
              /\ pconn' = c
              /\ pstate' = "warm"
              /\ Exit(w)
              /\ UNCHANGED <<conn, lane>>
    /\ UNCHANGED <<entry, gen, wgen>>

-----------------------------------------------------------------------------

\* Literally: "Step is defined as: one of the governor's actions, or for
\*   some worker w one of its actions, or for some connection id c
\*   RemoteClose(c), or InboundArrive."
Step ==
    \/ Discover \/ ForgetCold \/ ForgetWarm \/ Promote \/ Demote
    \/ Churn \/ Redial \/ Handle \/ InboundArrive
    \/ \E w \in Workers : WLoop(w) \/ WDialOk(w) \/ WDialFail(w) \/ WAttach(w)
    \/ \E c \in ConnIds : RemoteClose(c)

\* In English: "An entry that holds a connection after a step has been
\* connected (attach and inbound arrival set EverConnected)."
\* Literally: "EverStep is defined as: ever in the next state is ever with
\*   entry' mapped to TRUE if entry' does not equal None and pconn' does
\*   not equal None, else ever is unchanged."
EverStep ==
    ever' = IF entry' /= None /\ pconn' /= None
              THEN [ever EXCEPT ![entry'] = TRUE] ELSE ever

\* Literally: "Next is defined as: Step with EverStep and foreignDrop
\*   unchanged, or for some worker w WDialFailDrop(w) with ever unchanged."
Next ==
    \/ Step /\ EverStep /\ UNCHANGED foreignDrop
    \/ \E w \in Workers : WDialFailDrop(w) /\ UNCHANGED ever

\* Literally: "Spec is defined as: Init, and always Next or vars unchanged."
Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
(* Invariants *)

\* Literally: "TypeOK is defined as: each variable is in its set."
TypeOK ==
    /\ entry \in Gens \cup {None}
    /\ gen \in 0..MaxGen
    /\ recon \in [Gens -> BOOLEAN]
    /\ pstate \in {"cold", "warm", "hot"}
    /\ pconn \in ConnIds \cup {None}
    /\ wpc \in [Workers -> {"none", "loop", "dial", "attach"}]
    /\ wgen \in [Workers -> Gens \cup {None}]
    /\ wconn \in [Workers -> ConnIds \cup {None}]
    /\ conn \in [ConnIds -> {"unused", "open", "closed"}]
    /\ lane \in Seq(ConnIds)
    /\ ever \in [Gens -> BOOLEAN]
    /\ foreignDrop \in BOOLEAN

\* In English: "A worker is running (its slot is not free)."
\* Literally: "Live(w) is defined as: wpc[w] does not equal "none"."
Live(w) == wpc[w] /= "none"

\* In English: "At most one dial worker runs for the address: the reference
\* never starts a second promotion of a peer in inProgressPromoteCold, and
\* never forgets one. Dingo's spawn checks Reconnecting on the entry, which
\* a forgotten and re-added address no longer carries."
\* Literally: "OneWorker is defined as: for all workers v and w, if Live(v)
\*   and Live(w) then v equals w."
OneWorker == \A v, w \in Workers : (Live(v) /\ Live(w)) => v = w

\* In English: "Every open connection is tracked: the entry holds it, or a
\* worker holds it between its dial and its attach. An untracked open
\* connection is one the governor will never close or count; when it
\* finally closes, its close event matches no entry."
\* Literally: "NoOrphanConn is defined as: for all connection ids c with
\*   conn[c] equal to "open": (entry does not equal None and pconn equals
\*   c), or there exists a worker w with wpc[w] equal to "attach" and
\*   wconn[w] equal to c."
NoOrphanConn ==
    \A c \in ConnIds :
        conn[c] = "open" =>
            \/ entry /= None /\ pconn = c
            \/ \E w \in Workers : wpc[w] = "attach" /\ wconn[w] = c

\* In English: "A hot entry holds a connection."
\* Literally: "HotHasConn is defined as: entry does not equal None and
\*   pstate equals "hot" implies pconn does not equal None."
HotHasConn == (entry /= None /\ pstate = "hot") => pconn /= None

\* In English: "A connection the entry holds is open, or its close event is
\* still queued for the handler: no hot or warm peer is left holding a dead
\* connection once its close has been handled."
\* Literally: "HeldIsLive is defined as: entry does not equal None and
\*   pconn does not equal None implies (conn[pconn] equals "open", or there
\*   exists an i in the domain of lane with lane[i] equal to pconn)."
HeldIsLive ==
    (entry /= None /\ pconn /= None) =>
        \/ conn[pconn] = "open"
        \/ \E i \in DOMAIN lane : lane[i] = pconn

\* In English: "A worker's failed dial never removes an entry it did not
\* reserve: the replacement's own worker may already be connected, and
\* the removal also denies the address."
\* Literally: "NoForeignDrop is defined as: foreignDrop is FALSE."
NoForeignDrop == ~foreignDrop
=============================================================================
