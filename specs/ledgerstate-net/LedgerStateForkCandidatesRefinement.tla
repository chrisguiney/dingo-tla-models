--------------------- MODULE LedgerStateForkCandidatesRefinement ---------------------
(***************************************************************************)
(* The take window against base (M-FORKCONC): a take configuration of     *)
(* LedgerStateForkCandidates refines the same module in base mode. A fetched     *)
(* candidate nobody has taken maps to a base validation goroutine that has *)
(* been spawned and has not reached CS yet, so the take is a stutter, and  *)
(* every other step must be a base step on the mapped state: the same     *)
(* request rule, the same switch (which candidate, in which order), the    *)
(* same resyncs. The flags base never sets (a fetched candidate lost to a  *)
(* request or a reset, an overwritten slot) are hidden; they are checked   *)
(* as invariants instead.                                                  *)
(***************************************************************************)
EXTENDS LedgerStateForkCandidates

Base == INSTANCE LedgerStateForkCandidates
            WITH Mode <- "base", Window <- "slots", Validators <- "many",
                 FetchedDiscard <- FALSE,
                 fe <- <<>>, wk <- wk \cup Range(fe),
                 fl <- [fl EXCEPT !.lostReq = FALSE, !.lostReset = FALSE,
                                  !.overwrite = FALSE]

\* In English: "Every behaviour of this configuration, with the window
\* hidden, is a behaviour of base."
BaseRefined == Base!Spec
=============================================================================
