# xstreamq load test — Kotlin + virtual threads

A load generator for [xstreamq](../README.md), written in Kotlin on JDK 21+ virtual threads,
publishing straight to Redis while the real TypeScript library consumes — and, in chaos
mode, while its consumers are being SIGKILLed underneath it.

| | what it is | what it proves |
|---|---|---|
| **producer** (Kotlin) | N virtual threads doing blocking `XADD` | how fast xstreamq's stream can be fed, and where the latency actually goes |
| **supervisor** (TypeScript) | spawns consumer processes, optionally kills them, owns the tally | no loss under hard kills, and what at-least-once actually costs |
| **worker** (TypeScript) | one real `XStreamQ` subscriber process | the system under test |

## Why the producer doesn't import xstreamq

It can't — it's a JVM process. It doesn't need to.

xstreamq documents its stream envelope as an **open contract** (see [`src/envelope.ts`](../src/envelope.ts)):
a foreign producer may write a bare `{b: <json>}` entry and the consumer will decode
it, defaulting `rc` to 0. So [`Wire.kt`](src/main/kotlin/xstreamq/loadtest/Wire.kt) reimplements the
envelope and key naming from the outside, and the library under test never knows the
difference.

That is the point. A load test that drove xstreamq's own `publish()` would be measuring
the library against itself. This one measures it against an independent implementation
of its own published contract — so if the two ever disagree, the run fails loudly instead
of agreeing on the same bug.

`Wire.kt` mirrors `src/envelope.ts` and `src/keys.ts`. **If either drifts, this stops
testing xstreamq and starts testing a fiction.**

## Why virtual threads

Each publisher is a straight-line loop — claim a sequence number, sleep until it's due,
do a *blocking* `XADD`. No callbacks, no futures, no reactive operators. Under platform
threads, 1024 of those means 1024 OS threads mostly parked on a socket; under Loom they
cost a few hundred bytes each.

Jedis is used deliberately *because* it's blocking. A non-blocking client (Lettuce) would
make the whole exercise pointless.

One thing worth knowing: on **JDK 24+** ([JEP 491](https://openjdk.org/jeps/491)) `synchronized`
no longer pins a carrier thread. Jedis and commons-pool2 both take monitors on the borrow
path, so on JDK 21 a pool this contended would pin carriers and throttle the fleet — the
usual workaround being to size the pool to the carrier count and give up the concurrency.
On a modern JDK it just works.

Load is generated **open-loop**: message `n` is due at `start + n / rate` whether or not
the previous one has landed. A closed-loop generator (send, await, send) quietly reduces
its own offered load exactly when the system under test slows down, which is how a load
test accidentally proves the thing it was meant to stress.

## Running

Redis first:

```sh
bun run redis:up          # from the repo root — port 6399
```

Then the consumer fleet, which stays up until every message is accounted for:

```sh
bun run loadtest/harness/supervisor.ts --messages=200000 --failure-rate=0.25
```

And the producer, in another shell:

```sh
gradle -p loadtest run --args="--messages=200000 --concurrency=1024 --connections=64"
```

`--help` on either lists every knob. The producer writes a machine-readable summary to
`loadtest/build/report.json`. The two `--messages` values should match: the producer uses
it as how many to send, the supervisor as when to stop waiting.

### The knobs that matter

| producer | |
|---|---|
| `--rate=<n>` | target msgs/sec; `0` (default) means unbounded — find the ceiling |
| `--concurrency=<n>` | virtual threads. Cheap. Raise it until `pool wait` dominates |
| `--connections=<n>` | pooled sockets. The actually-scarce resource |

| supervisor | |
|---|---|
| `--workers=<n>` | consumer **processes** |
| `--kill-interval=<ms>` | SIGKILL a random worker this often. `0` (default) disables chaos |
| `--respawn-delay=<ms>` | how long a killed worker stays down |
| `--failure-rate=<0..1>` | chance each *delivery* throws — so a message that fails once can still succeed on retry |
| `--max-retries=<n>` | attempts before the DLQ |
| `--retry-on-idle=<ms>` | the visibility timeout. **Without it there are no retries at all** |
| `--dedupe=<ms>` | turn on idempotency markers and watch the duplicate count |

## Chaos mode

`--kill-interval=<ms>` SIGKILLs a random worker on a timer and respawns it under the same
consumer name, the way a restarted pod would come back. SIGKILL specifically — no handler,
no drain, no chance to ack — because that is the failure the pending-entries list exists
for.

Three outcomes are worth separating, because they are not the same thing:

- **loss** — `resolved` must reach the published count. A message orphaned by a kill and
  never reclaimed shows up here and nowhere else.
- **duplicates** — a worker killed *between* a successful handler and its ack gets that
  message redelivered. That is at-least-once working as documented, not a bug.
- **retry budget** — a reclaim bumps `rc` whether the handler failed or the worker died.
  Enough kills and a message is dead-lettered having never once failed.

### The accounting has to live in Redis

Chaos mode kills processes, so anything a worker held in local variables dies with it —
and dies *in proportion to how much chaos happened*, which is the worst possible bias.
[`ledger.ts`](harness/ledger.ts) therefore keeps everything in Redis: bitmaps indexed by
sequence number for `seen` / `dead` / `failed` / `dup`, plus counter and latency hashes.

Bitmaps because the interesting questions are all set operations, and Redis does those
server-side. `|seen ∪ dead|` is how many messages reached a terminal state. `dead ∖ failed`
is the one that matters most here: messages dead-lettered *without the handler ever
failing*.

Every write for one delivery is issued in a single `Promise.all`, so ioredis's
auto-pipelining merges them into one round trip. That round trip is a real cost — it
roughly halves consumer throughput versus an in-memory ledger — and it is the price of
accounting that survives a kill. Producer-side throughput is unaffected, which is where
the throughput numbers come from anyway.

The `onDlq` callback fires in whichever worker's reclaimer did the move, and that worker
can be killed a moment later. So the final reconciliation reads the DLQ **stream** and
sets the `dead` bit from there — the stream is the authoritative record, the callbacks are
just the live signal.

## Runs

All on the repo's Redis container, 12-core box, 128-byte payloads.

### 1. Baseline — no chaos, 25% failure rate

200,000 messages, unbounded producer, `maxRetries=3`, 4 consumers.

```
  PRODUCER (Kotlin, 1024 virtual threads)
    published        200,000 in 5.4s  →  36,812 msg/s
    redis rtt        p50 1.61ms  p90 2.18ms  p99 3.05ms
    pool wait        p50 0.01ms  p90 79ms   p99 221ms

  CONSUMER          succeeded 199,201   dead-lettered 799   duplicates 0
  ✓ every published message accounted for (200,000/200,000)
```

**The latency split is why `poolWait` and `redisRtt` are separate histograms.** Redis
answers in 1.6ms flat while p99 pool wait is 221ms. Collapsing those into one "publish
latency" would read as "Redis gets slow under load", which is false — it's 1024 virtual
threads queueing for 64 sockets, and the fix is a bigger pool, not a bigger Redis.

**799 dead letters against a theoretical 781.** With `maxRetries=3` a message must lose the
coin flip four times, so the expected count is `0.25⁴ × 200,000 = 781`. Observed 799, about
0.6σ off. `xstreamq dlq ls` confirms every dead letter carries `rc=4` and a stamped `oid`.

### 2. Chaos — 102 workers SIGKILLed mid-flight

200,000 messages, 6 consumer processes, a kill every 400ms, 2% failure rate, `maxRetries=3`.

```
  workers killed   102
  delivered        204,097   succeeded 200,000
  failed attempts  4,065     duplicates 32     dead-lettered 0
  ✓ every published message accounted for (200,000/200,000)
```

**Zero loss across 102 hard kills.** The visibility timeout did its job every time.

The retry stream held **6,292** reclaims against only **4,065** injected failures — so
**2,227 messages were orphaned by kills** and brought back by the reclaimer. Of those,
**32 had already been handled**: killed in the window between the handler returning and
`XACK` landing, redelivered, and handled again. That is the at-least-once contract, priced:
about **1.4% of kill-orphaned messages** got processed twice.

The accounting closes exactly: `200,000 + 4,065 + 32 = 204,097` deliveries.

### 3. Retry budget — kills alone can dead-letter a healthy message

50,000 messages, 6 consumers, a kill every 250ms, **`--failure-rate=0`**, **`maxRetries=1`**.
With no injected failures at all, anything reaching the DLQ got there purely by being
orphaned.

```
  workers killed      63
  failed attempts     0
  dead-lettered       2
  duplicates          7
  dlq, never failed   2   ← retry budget spent on kills, not on failures
  ✓ no loss: 50,000/50,000 accounted for
```

Both dead letters carry `rc=2` — orphaned exactly twice, `maxRetries=1` exhausted, handler
never once completed for them:

```
1785833377725-0  rc=2  oid=1785833374652-10  {"seq":741,...}
1785833383954-0  rc=2  oid=1785833376363-12  {"seq":48016,...}
```

**This is the operationally interesting finding.** xstreamq cannot distinguish "the handler
failed" from "the worker died" — both are just an un-acked entry going idle, and both cost
one retry. A flappy deployment with a low `maxRetries` will therefore dead-letter perfectly
healthy messages. Nothing is lost (they're in the DLQ, and `redrive` puts them back), but
it's worth knowing that restart churn and handler failures draw on the same budget.

### 4. Dedupe under chaos — halves duplicates, does not remove them

Run 2 repeated with `--dedupe=120000` and every other knob identical.

| | kills | reclaims | injected failures | kill-orphans | duplicates | **per orphan** |
|---|---|---|---|---|---|---|
| no dedupe | 102 | 6,292 | 4,065 | 2,227 | 32 | **1.44%** |
| `--dedupe=120000` | 137 | 7,787 | 4,040 | 3,747 | 26 | **0.69%** |

The raw duplicate count barely moved (32 → 26) and reading only that would be misleading — the
dedupe run took *more* kills, because dedupe adds round trips, which lengthens every message's
time in flight and widens the target. Normalised per kill-orphaned message the rate halves.

**Halves, and the "why" is the interesting part.** xstreamq writes the dedupe marker *after* the
handler returns and *before* the ack, so a killed worker has two exposed windows:

```
handler returns ──▶ marker written ──▶ XACK
        └─ still duplicates ─┘ └─ deduped ─┘
```

Both are one round trip wide. Dedupe closes the second and leaves the first open, so the
duplicate rate halves rather than collapsing. This is exactly what xstreamq's own
`dedupeTtlMs` docs claim — "narrows duplicate delivery, it does not remove it" — now with a
number on it. No setting can close the remaining window; a handler that completed and then
had its process shot cannot be distinguished from one that never ran.

It is not free: end-to-end p50 went from 12,170ms to 19,780ms under the same load, since
every delivery pays an `EXISTS` on the way in and a `SET` on the way out.

### 5. How much traffic, ballpark

**Publish ceiling**, producer only, nothing consuming, 2048 virtual threads, 300k messages:

| connections | throughput | redis rtt p50 |
|---|---|---|
| 32 | 40,459/s | 0.72ms |
| 64 | 43,617/s | 1.35ms |
| 128 | 43,821/s | 2.67ms |
| 256 | 41,899/s | 5.69ms |

**~44k msg/s, and flat from 64 connections up.** Redis is single-threaded, so past saturation
adding connections does not add capacity — it just spreads the same service rate over more
waiters. Latency doubles with each doubling of the pool while throughput does not move. That
is Little's Law, visible in four rows: if you are tuning a pool and only watching p50, this is
the trap.

**Drain ceiling**, 200k pre-published, then consumers started:

| workers | drain time | rate |
|---|---|---|
| 4 | ~19s | ~11,000/s |
| 8 | ~16s | ~14,000/s |
| 12 | ~16s | ~14,000/s |

Plateaus at 8 processes. Worth predicting rather than just measuring: each delivery costs
roughly an amortised `XREADGROUP` share, an `XACK`, and the harness's own ledger write — about
three Redis ops. `44,000 / 3 ≈ 14,600`, which is what came out. **The consumer is bounded by
Redis's op rate, not by xstreamq or by Node**, and a third of that budget is the harness's
accounting, not the library's.

**Sustained end-to-end**, producer and 8 consumers running together:

| offered rate | e2e p50 | e2e p99 | keeping up? |
|---|---|---|---|
| 8,000/s | **0ms** | 290ms | yes — PEL never exceeded ~20 |
| 10,000/s | 1,200ms | 1,420ms | marginal, steady lag |
| 12,000/s | 4,060ms | 5,100ms | no — drains after the burst |

**~8,000 msg/s is the comfortable sustained number** on this box, with the queue adding
essentially nothing to latency. Note this is where produce and consume compete for the same
single-threaded Redis, which is why it sits below the 14k drain-only figure.

Every consume number here is a **floor**: the harness adds one Redis round trip per delivery
for kill-safe accounting, and the handler does nothing at all. A real handler touching a
database will be the binding constraint long before xstreamq is.

## What this does not cover

- **Consumer throughput as a headline number.** Workers are separate processes now, but
  the Redis ledger adds a round trip per delivery specifically to survive kills. Consume
  rate here is not xstreamq's ceiling.
- **Correlated failure.** Kills are uniform-random and independent. A real bad deploy takes
  every worker down at once, which is a different shape.
- **Redis itself failing.** No failover, no partition, no `appendfsync` stall. Every number
  assumes a healthy local Redis over loopback.
- **Redis under memory pressure.** Nothing trims the main stream (`--maxlen` is off by
  default), so a long run grows it without bound. Realistic for a burst test, wrong for a
  soak test.
- **Realistic handlers.** Every run above uses a no-op handler (`--work-ms=0`). That is the
  right choice for finding the queue's ceiling and the wrong one for predicting yours —
  a handler doing a database round trip moves the bottleneck entirely.
- **Bigger payloads.** Everything is 128 bytes. Throughput at 10 KB is a different question
  and `--payload` is right there.

## Layout

```
loadtest/
  build.gradle.kts
  src/main/kotlin/xstreamq/loadtest/
    Wire.kt        envelope + key naming, mirrored from the TS sources
    Config.kt      CLI parsing
    Producer.kt    the virtual-thread fleet, open-loop pacing
    Metrics.kt     HdrHistogram: pool wait, Redis RTT, service time
    Observer.kt    stream depth, read the way `xstreamq depth` reads it
    Progress.kt    the consumer's counters, via one Redis key
    Main.kt        wiring, live console, drain wait, report
  harness/
    supervisor.ts  spawns workers, runs chaos, owns the tally
    worker.ts      one real xstreamq consumer process — the system under test
    ledger.ts      kill-safe run accounting in Redis bitmaps
```

The producer and the supervisor talk through one Redis key
(`xstreamq:loadtest:progress`), rewritten about once a second, so the producer's console can
show both sides at once.
