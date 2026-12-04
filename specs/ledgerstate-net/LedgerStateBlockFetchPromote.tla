---------------------- MODULE LedgerStateBlockFetchPromote ----------------------
(***************************************************************************)
(* Q15 of the LedgerState refactor: the promotion of a pre-queued request  *)
(* while the batch's alternative has a RequestRange that has not returned. *)
(*                                                                         *)
(* Code modelled: dingo ledger/internal/blockfetch/batches/machine.go      *)
(* Machine.Promote (be5808017, lines 519-556) and orphans.go release       *)
(* (lines 40-66), called from client_ranges.go Ranges.Promote (be5808017,  *)
(* lines 205-250) when the primary's range end arrives.                    *)
(*                                                                         *)
(* LedgerStateBlockFetch.tla has no pre-queued request: a range end tears  *)
(* the batch down, and TearM keeps the released unbound requests as        *)
(* orphans. This module adds the other exit from a range end, the          *)
(* promotion, as one more action of the block-fetch subscriber.            *)
(*                                                                         *)
(* PreQueue:                                                               *)
(*   "off"   no promotion: LedgerStateBlockFetch.tla as it is              *)
(*   "drop"  the code as it is: Promote clears the alternative and its     *)
(*           request is released with no orphan (Q15 Bug)                  *)
(*   "keep"  the fix: Promote releases the alternative as teardown does,   *)
(*           keeping its unreturned request as an orphan                   *)
(***************************************************************************)
EXTENDS LedgerStateBlockFetch

CONSTANT PreQueue

\* In English: "The primary's range end arrives while a pre-queued request
\* waits behind it and blocks are held (the batch applied them): the
\* blocks go to the chain, the pre-queued request, whose
\* RequestRange returned long ago, becomes the batch's primary; the
\* primary's request ends, the alternative is dropped (its request released
\* to the table, its claim freed when idle), and the deadline restarts. The
\* applied-block precondition of Ranges.Promote is not modelled: it only
\* narrows when this step is taken, not what it does to the alternative."
\* Literally: SubEvent's range-end branch with Done replaced by Promote.
SubPromote(x) ==
    /\ PreQueue # "off"
    /\ pc["sub"] = "idle" /\ Rest("sub") /\ Can("sub") /\ srv[x] # <<>>
    /\ LET e == Head(srv[x]) IN
       /\ e.k = "e" /\ bt.on /\ e.id = bt.tk /\ x = bt.c /\ bt.sh # None
       /\ bt.vf = {}
       /\ \E b \in bt.held : b.tk \in {bt.tk, bt.shk}
       /\ srv' = [srv EXCEPT ![x] = Tail(@)]
       /\ LET alt == {r \in rq.out : r.id = bt.shk}
              t1 == Drop(EndEarly(rq, bt.tk), alt)
              t2 == Free(t1, bt.sh, "B")
              id == t2.nx + 1
              t3 == [Begun(t2, x, "B") EXCEPT
                       !.out = {IF r.id = id THEN [r EXCEPT !.bd = TRUE] ELSE r : r \in @}]
              ins == {b \in bt.held : b.tk \in {bt.tk, bt.shk}}
              I == TakeIns([bt EXCEPT !.held = @ \ ins],
                           {[h |-> b.h, tk |-> b.tk, ag |-> b.ag] : b \in ins})
              m == [I.m EXCEPT !.tk = id, !.sh = None, !.shk = 0, !.al = FALSE,
                              !.pdl = "on",
                              !.orph = @ \cup IF PreQueue = "keep" THEN Orph(alt) ELSE {}]
              a == [input |-> "Promote", by |-> "sub", conn |-> x, id |-> e.id, h |-> e.h]
          IN Out("sub", t3, m, cd, I.e, hist, a)
    /\ UNCHANGED <<pc, arg, todo, ch, cap, gg, rp, up, env>>

NextP == Next \/ \E x \in Conns : SubPromote(x)
SpecP == Init /\ [][NextP]_vars
LiveSpecP == SpecP /\ Fairness

\* In English: "A RequestRange of a batch request that has not returned, on
\* an open connection, is the batch's own request, a kept orphan, or a
\* request the table still holds. A released request outside these is blocked
\* in the protocol client with no deadline to recycle its connection
\* (specs/ledgerstate-net SendReturns, as a safety property; the Go world's
\* BlockedRequestReleased)."
\* Literally: every pending SendRange of the batch (stamp A or B) on an up
\* connection names bt.tk, bt.shk, an orphan, or a request in rq.out.
BlockedRequestReleased ==
    \A p \in Procs : \A i \in 1..Len(fx[p]) :
        LET e == fx[p][i] IN
        (e.k = "SendRange" /\ e.s \in {"A", "B"} /\ up[e.c]) =>
            \/ e.tk \in {bt.tk, bt.shk}
            \/ e.tk \in {z.id : z \in bt.orph}
            \/ \E r \in rq.out : r.id = e.tk


=============================================================================
