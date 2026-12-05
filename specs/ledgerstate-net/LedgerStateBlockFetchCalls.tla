------------------------ MODULE LedgerStateBlockFetchCalls ------------------------
(***************************************************************************)
(* The calls RequestRange receives, connection by connection: the          *)
(* observable of the send order (D77, D91). The module adds one history    *)
(* variable, ord, to LedgerStateBlockFetch: for each connection the        *)
(* sequence of tickets whose RequestRange was called, in call order. It    *)
(* changes no behaviour of the base spec: ord is written by one step and  *)
(* read by nothing but the comparison.                                     *)
(*                                                                         *)
(* cn says a waiting send was cancelled (its context ended): the call      *)
(* orders of the states with cn false are those of runs with no            *)
(* cancellation, which SendOrder "turn" has none of.                       *)
(*                                                                         *)
(* The comparison is by state dump: scripts of the Q9 change run this      *)
(* module with SendOrder "turn" (the turn is shell state, env.iss) and     *)
(* with "machine" (the turn is requests.Machine state), dump every         *)
(* distinct state, and compare the sets of ord values. The projection      *)
(* forgets the turn's own state and the steps that move it (Called, the    *)
(* waiter's reads, the signal): a call order is what the peer sees.        *)
(*                                                                         *)
(* Code: none; the module reads act, which the base spec writes. The       *)
(* ticket is the request's id (the begin order).                           *)
(***************************************************************************)
EXTENDS LedgerStateBlockFetch

VARIABLES ord,  \* per connection: the tickets called, in call order
          cn    \* some send has been cancelled (SendOrder "machine" only)

varsC == <<vars, ord, cn>>

\* In English: "Nothing has been called, nothing cancelled."
InitC == Init /\ ord = [x \in Conns |-> <<>>] /\ cn = FALSE

\* In English: "A step of the base spec; if it performed a SendRange, its
\* ticket is appended to the connection's call order. A step that changes
\* nothing the base reads (the stutter of a quiet state) appends nothing."
\* Literally: "the base's Next, and ord' is ord with the performed send's
\* ticket added to the sequence of its connection, when the step performed a
\* SendRange."
NextC ==
    /\ Next
    /\ ord' = IF vw' # vw /\ "perform" \in DOMAIN act' /\ act'.perform = "SendRange"
              THEN [ord EXCEPT ![act'.conn] = Append(@, act'.id)]
              ELSE ord
    /\ cn' = (cn \/ (vw' # vw /\ "shell" \in DOMAIN act' /\ act'.shell = "TurnCancel"))

SpecC == InitC /\ [][NextC]_varsC

\* In English: "The fingerprint view: the base's, with ord (which the base's
\* view does not hold). No symmetry set is used with this module: a
\* permutation of the connections would hide which orders are reachable."
vwC == <<vw, ord, cn>>

\* In English: "ShowOrd prints each distinct state's cancelled flag and call
\* orders (TLC's PrintT, which is true), one line per state, for the comparison
\* script to collect; it checks nothing."
ShowOrd == PrintT(<<cn, ord>>)

\* In English: "The call orders of every connection are prefixes of the
\* sequence of tickets that can be called: an order never repeats a ticket."
CallsDistinct == \A x \in Conns : \A i, j \in 1..Len(ord[x]) : i # j => ord[x][i] # ord[x][j]
=============================================================================
