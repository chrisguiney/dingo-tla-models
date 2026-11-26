------------------------- MODULE BlockedSendWait -------------------------
(***************************************************************************)
(* The Event Service tests that close the hub while a stream's Send is     *)
(* blocked, and then wait for the subscriber count to fall to zero.        *)
(*                                                                         *)
(* The rule the model checks: a healthy server never makes the test fail.  *)
(* After the hub closes, the handler needs a chain of hand-offs to end the *)
(* stream: the hub's close reaches the send guard, the guard resets the    *)
(* HTTP/2 stream, the blocked Send returns, the handler returns and        *)
(* releases its slot. Each hand-off is a goroutine that must be scheduled. *)
(* While the package's other tests keep every processor busy, a goroutine  *)
(* waits several scheduling rounds for its turn.                           *)
(*                                                                         *)
(* Dingo sources (blinklabs-io/dingo, commit 700f386ae):                   *)
(*   [D1] bark/event.go sendGuard.watch / expireIf: the close is seen by a *)
(*        goroutine that sets a write deadline in the past.                *)
(*   [D2] bark/event.go Subscribe: the handler returns after Send fails    *)
(*        and its deferred release lowers the active count.                *)
(*   [D3] bark/event_test.go waitActive: polls the active count against a  *)
(*        fixed wall-clock bound.                                          *)
(*                                                                         *)
(* Time is abstracted to rounds: a round is one scheduling opportunity     *)
(* for every goroutine. A hand-off completes in at least one round and     *)
(* in at most Starve rounds.                                               *)
(*                                                                         *)
(* Symbols are read as in specs/hello/Hello.tla.                           *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Hops,     \* hand-offs between the hub close and the count reaching zero
    Starve,   \* most rounds one hand-off can wait for a processor
    Bound,    \* rounds the test waits before it fails
    Hung      \* TRUE: the handler never ends the stream (a real defect)

ASSUME /\ Hops \in Nat \ {0} /\ Starve \in Nat \ {0} /\ Bound \in Nat \ {0}
       /\ Hung \in BOOLEAN

VARIABLES
    hop,      \* hand-offs completed
    waited,   \* rounds the current hand-off has waited
    now,      \* rounds since the hub closed
    verdict   \* "running", "pass" or "fail"

vars == <<hop, waited, now, verdict>>

\* In English: nothing has happened yet; the test has just closed the hub.
Init == hop = 0 /\ waited = 0 /\ now = 0 /\ verdict = "running"

\* In English: a round passes without the current hand-off running. A healthy
\* hand-off waits at most Starve rounds; a hung one waits for ever, so the
\* clock is cut off once the bound has passed.
\* Literally: "While running, with the chain unfinished and now not past
\*   Bound, if the hand-off has waited fewer than Starve rounds or is hung,
\*   then now goes up by one, waited goes up by one but stops at Starve, and
\*   nothing else changes."
Round ==
    /\ verdict = "running" /\ hop < Hops /\ now <= Bound
    /\ waited < Starve \/ Hung
    /\ now' = now + 1
    /\ waited' = IF waited < Starve THEN waited + 1 ELSE waited
    /\ UNCHANGED <<hop, verdict>>

\* In English: the current hand-off runs (after at least one round) and the
\* next one starts waiting. A hung handler never runs it.
Advance ==
    /\ verdict = "running" /\ hop < Hops /\ waited >= 1 /\ ~Hung
    /\ hop' = hop + 1 /\ waited' = 0
    /\ UNCHANGED <<now, verdict>>

\* In English: the count reached zero and the test passes.
Finish ==
    /\ verdict = "running" /\ hop = Hops
    /\ verdict' = "pass"
    /\ UNCHANGED <<hop, waited, now>>

\* In English: the test gives up once Bound rounds have passed.
Timeout ==
    /\ verdict = "running" /\ hop < Hops /\ now >= Bound
    /\ verdict' = "fail"
    /\ UNCHANGED <<hop, waited, now>>

\* In English: once the test has a verdict nothing more happens.
Done == verdict # "running" /\ UNCHANGED vars

Next == Round \/ Advance \/ Finish \/ Timeout \/ Done

Spec == Init /\ [][Next]_vars /\ WF_vars(Advance) /\ WF_vars(Finish)
        /\ WF_vars(Timeout) /\ WF_vars(Round)

TypeOK ==
    /\ hop \in 0..Hops /\ waited \in 0..Starve /\ now \in Nat
    /\ verdict \in {"running", "pass", "fail"}

\* In English: a server that ends the stream never fails the test.
\* Literally: "In every state, if the handler is not hung, the verdict is not
\*   fail."
NoSpuriousFail == ~Hung => verdict # "fail"

\* In English: a server that never ends the stream does fail the test, not
\* hang it.
\* Literally: "If the handler is hung, the verdict eventually leaves running."
HungDecided == Hung => <>(verdict # "running")

=============================================================================
