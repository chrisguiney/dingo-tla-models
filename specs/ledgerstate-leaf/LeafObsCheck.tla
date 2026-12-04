----------------------------- MODULE LeafObsCheck -----------------------------
(***************************************************************************)
(* Refinement check, reader outcomes: Fold = "refuse" against Fold =       *)
(* "fence". EXTENDS LeafObs (the log) and FenceObsSet (the fence's logs).  *)
(***************************************************************************)
EXTENDS LeafObs, FenceObsSet

\* In English: whatever a reader sees under this fold, in the order it sees
\* it, the fence can show too: every log reached is a log of the fence.
\* Literally: obs is in the set the fence's run produced. The logs are
\* prefix-closed, so this is inclusion of the observable traces.
ObsIncluded == obs \in FenceObs
=============================================================================
