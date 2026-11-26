# bark-blocked-send-wait

The Event Service tests that close the hub while a stream's Send is blocked
and then wait for the subscriber count to reach zero. Ending the stream takes
a chain of goroutine hand-offs (hub close, send guard, HTTP/2 reset, handler
return). When the package's other tests keep every processor busy, each
hand-off waits several scheduling rounds, and a fixed wall-clock bound shorter
than the chain's worst case fails a healthy server.

Reproduced in Go by running the test beside 160 CPU-bound goroutines with
`GOMAXPROCS=4`: the old 5 second bounds failed 4 of 10 runs; a 60 second bound
failed none.

| Config | Expected |
| --- | --- |
| `BlockedSendWaitBug` | fails `NoSpuriousFail`: a bound of 5 rounds against 3 hand-offs of up to 3 rounds |
| `BlockedSendWaitFixed` | passes: the bound exceeds `Hops * Starve` |
| `BlockedSendWaitFixedHung` | passes `HungDecided`: a handler that never ends the stream still fails the test at the bound |

Idealisation: rounds stand for scheduling opportunities, not seconds; the
real bound is a duration, so the model only says the duration must exceed the
chain's worst case under starvation.
