------------------------------ MODULE LeafObs ------------------------------
(***************************************************************************)
(* Reader outcomes of LedgerLeaf as an observable log, for the refinement  *)
(* check of Fold = "refuse" against Fold = "fence".                        *)
(*                                                                         *)
(* In English: obs is a history variable. It records, in order, every pin  *)
(* grant and every validation-session verdict. It changes nothing else, so *)
(* the spec's behaviours are the same with it as without it.               *)
(* Literally: ObsSpec is LedgerLeaf's Spec with one more variable whose    *)
(* next value is the old log with at most one event appended; no other     *)
(* variable reads obs.                                                     *)
(*                                                                         *)
(* Events (the observable part):                                           *)
(*   <<"commit", s, snapshotGen, gen, durable>>  session s mutates          *)
(*   <<"stale", s>>                              session s is told stale    *)
(*   <<"grant", p, g>>                           pinner p holds generation g *)
(* A refused or waiting pin request is not an event: the fence blocks it    *)
(* and the machine refuses it, and what the reader sees afterwards is the   *)
(* next grant. A refused session is the "stale" event in both variants.     *)
(***************************************************************************)
EXTENDS LedgerLeaf

VARIABLES obs, ref

ovars == <<vars, obs, ref>>

\* In English: every variable but act, for a VIEW (see vw in LedgerLeaf).
\* Literally: vw with the log and the refusals.
ovw == <<vw, obs, ref>>

\* In English: the sessions that took their verdict in this step, and the
\* pinners that were granted a pin in this step. At most one process moves.
\* Literally: spc changes into Mut or Stale; ppc changes into Held.
Verdicts == {s \in Sessions : spc[s] \notin {"Mut", "Stale"}
                              /\ spc'[s] \in {"Mut", "Stale"}}
Grants == {p \in Pinners : ppc[p] # "Held" /\ ppc'[p] = "Held"}

EventOf ==
    IF Verdicts # {}
      THEN LET s == CHOOSE x \in Verdicts : TRUE
           IN <<IF spc'[s] = "Mut"
                  THEN <<"commit", s, snapGen[s], gen, durable>>
                  ELSE <<"stale", s>>>>
      ELSE IF Grants # {}
        THEN LET p == CHOOSE x \in Grants : TRUE IN <<<<"grant", p, pinGen'[p]>>>>
        ELSE <<>>

\* In English: ref collects every request the machine refused because a
\* writer was queued or publishing (HeldBack), with the generation asked for.
\* Literally: a session at Lock, or a pinner at Req, that HeldBack turns away
\* in this step. Only Fold = "refuse" ever adds to it.
Refused ==
    {<<"session", s, snapGen[s]>> : s \in {x \in Sessions :
        spc[x] = "Lock" /\ HeldBack /\ spc'[x] = "Stale"}}
    \cup {<<"pinner", p, want[p]>> : p \in {x \in Pinners :
        ppc[x] = "Req" /\ HeldBack /\ ppc'[x] = "Wait"}}

ObsInit == Init /\ obs = <<>> /\ ref = {}
ObsNext == Next /\ obs' = obs \o EventOf /\ ref' = ref \cup Refused
ObsSpec == ObsInit /\ [][ObsNext]_ovars

\* In English: every refusal is one the fence would also produce after
\* waiting. While the writer that caused the refusal is still queued or
\* publishing, the generation asked for may still stand (the fence would be
\* blocked on its read lock); once the writer is counted in, a transition is
\* open or the generation has moved on, and it never stands again, so the
\* fence's check after the wait fails the same request.
\* Literally: for every refused (who, g): g does not stand, or a writer is
\* still queued or publishing.
RefusalRetires ==
    \A r \in ref : ~Stands(r[3]) \/ queue # <<>> \/ pub # NONE

=============================================================================
