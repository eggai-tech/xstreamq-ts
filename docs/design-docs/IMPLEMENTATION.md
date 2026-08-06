# IMPLEMENTATION — rules, hazards, and conventions

The working reference for writing the code. [DESIGN](DESIGN.md) says what the
system is; this says how the files are allowed to behave. Read it alongside the
file being worked on.

## Module responsibilities

| File | Role |
|---|---|
| `envelope.ts` | encode / decode / decodeLenient, `Message` (an interface plus a `dedupId` getter) |
| `keys.ts` | pure string functions, hash-tagged key naming |
| `errors.ts` | `Error` subclasses; set `name`, keep the hierarchy |
| `schema.ts` | Standard Schema plus the `dump`/`load` escape hatch |
| `connection.ts` | the **one** factory that creates a Redis client; also script registration |
| `consumer.ts` | one `XREADGROUP` loop per (stream, group). **The hardest file** — no cancellation |
| `reclaimer.ts` | the PEL scan, backoff, and the atomic move |
| `client.ts` | `XStreamQ` — publish, subscribe, lifecycle; the public face of the ops surface |
| `ops.ts` | the ops algorithms — pending/lag, compaction, redrive, purge — over an explicit key |
| `cli.ts` | the ops CLI — `run(argv, io)` returning an exit code, on `node:util`'s `parseArgs` |
| `bin.ts` | the shebang wrapper: real streams, a real prompt, `process.exitCode` |
| `version.ts` | the version string, in one place |
| `lua/*.lua` | the atomic reclaim and redrive scripts — the correctness core |

## Conventions

| Concern | The rule here |
|---|---|
| sleeping in a loop | an abortable `sleep(ms, signal)` helper — a bare `setTimeout` promise cannot be interrupted by `stop()` |
| background tasks | store the promise and attach a `.catch` **at creation** |
| waiting on many | `Promise.all`, or `allSettled` in teardown paths |
| timeouts | `Promise.race([p, timeout])` — note it does **not** cancel `p` |
| logging | the injectable logger seam (`logger.ts`); no global logger in a library |
| options | an `interface` plus a `resolve*Options` function applying defaults |
| JSON bodies | `JSON.stringify(x)` — already compact, no separator options needed |
| Redis errors | ioredis `ReplyError`; match on `e.message.includes('NOGROUP')` |
| parsing ints | `Number.parseInt(x, 10)` **with a `Number.isNaN` guard** — `parseInt` returns `NaN`, it does not throw |

## Hazards

### H1. Single-socket head-of-line blocking

The defining structural constraint. `ioredis` multiplexes every command over one
socket, so an `XREADGROUP … BLOCK 2000` on a shared client stalls every publish
and ack in the process behind it.

**Rule:** every blocking loop owns a dedicated connection (`duplicate()`). See
[DESIGN](DESIGN.md#1-one-connection-per-blocking-loop) for the full topology.

### H2. Cancellation does not exist

Nothing in flight can be revoked, so the two shutdown paths are built out of what
JavaScript does have:

- Interrupting a blocked read → `disconnect()` the consumer's own connection.
- Draining in-flight work → `Promise.race` plus an `AbortSignal` (DECISIONS #7).

Do not try to emulate cancellation with a wrapper. The honest, documented
limitation is better than a leaky abstraction in a reliability library.

### H3. `Infinity` must be clamped before it reaches Lua

`_effectiveIdleMs` computes `minIdleMs * multiplier ** retryCount`, which
silently yields `Infinity` once the exponent runs away. Keep an explicit
`Infinity` check **before** jitter: `Infinity * (1 + j)` is still `Infinity`, and
it must never be passed as `ARGV[3]`, where Lua's `tonumber` gives `inf` and the
idle comparison never fires. Clamp before the call.

### H4. ioredis reply shapes

Replies come back as flat arrays, not objects. Write the helpers **once**, in one
module, and let every call site use them.

- `xpending(key, group, '-', '+', 100)` → `[id, consumer, idleMs, deliveryCount][]`,
  so the scan wants `entry[0]` and `entry[2]`.
- `xpending(key, group)` (summary form) → `[count, minId, maxId, consumers]`.
- `xinfoGroups` → a flat `[k, v, k, v, …]` array per group; needs a
  pairs-to-object helper. `lag` may be `null` (Redis < 7, or post-trim).
- `xrange` → `[id, [k, v, k, v, …]][]`; one `fieldsToObject` helper everywhere.
- `xreadgroup` → `[streamKey, [[id, fields], …]][]`, or **`null`** on block
  timeout. Check for `null`, not falsy-length.

### H5. Never put a Buffer-returning call on the envelope path

ioredis returns strings unless you use the `*Buffer` variants. The envelope codec
assumes strings end to end; introducing a Buffer-returning call anywhere on that
path breaks decode in a way unit tests on plain fixtures will not catch.

### H6. Connection resilience

Exactly one factory creates every client, so it is impossible to spawn a
non-resilient connection. That structural guarantee is the point of
`connection.ts` — keep it in the file's header comment.

- `keepAlive: 30000` — ms before the first probe (Node's `socket.setKeepAlive`).
  The per-probe interval and count are **not** exposed and fall back to OS
  defaults. Accept it and document the difference: detection is on the order of a
  minute, versus the ~2h OS default with keepalive off.
- ioredis has no `health_check_interval`, and xstreamq deliberately does not add
  one (DECISIONS #20): a consumer's connection is parked in `XREADGROUP … BLOCK`,
  so a PING on that socket would queue *behind* the blocking read and could not
  probe anything the read is not already waiting on. `retryStrategy` plus
  keepalive plus `healthy()` covers the intent.
- The `unix://` special-case applies: no TCP keepalive on a unix socket.
- **A command timeout at or below `blockMs` makes a healthy idle queue error on
  every read.** `createClient` warns when one is set that low.
- Both ioredis majors are supported (DECISIONS #19). ioredis 6 defaults
  `replyMapping: 'legacy'` — the flat-array shape H4 assumes. If that ever
  changes, every reply helper below is wrong, so the compat CI job matters.

### H7. Three things in `reclaim.lua` look like bugs and are not

- An unusable `rc` is treated as `0`, **not** as poison. The envelope
  is an open contract; a foreign producer may write a bare `{b=...}` entry, and
  the codec defaults `rc` to 0. If Lua disagreed, the first handler failure would
  skip every retry (straight to DLQ) or, with unlimited retries, ack-and-drop.

  "Unusable" is defined by a pattern, not by `tonumber`: **`rc` is a non-negative
  integer string or it is 0** (DECISIONS #30). `parse_rc` matches `^%d+$`, which
  accepts exactly what the codec's `/^\d+$/` accepts. A bare `tonumber` would
  take negatives, whitespace padding, hex and exponents that the codec turns into
  0 — and a negative is the expensive one, since `rc + 1` climbing from below
  zero never crosses `max_retries` and the message is never dead-lettered.
- Only a missing **`b`** is poison.
- The DLQ `XADD` passes `cap = -1` unconditionally. The DLQ is never trimmed,
  regardless of `retryMaxLen`.

### H8. `onDlq` callback ordering

The callback fires *after* the atomic move, and receives `(body, originalId,
count)` where `originalId` is the stamped `oid`, falling back to the current id —
because after a retry hop the current id is a retry-stream id. A callback that
throws is caught and logged; it must never break the scan.

### H9. Consumer identity

Build it from `os.hostname()` + `process.pid` + a module-level counter, so two
`XStreamQ` instances in one process do not collide on one PEL identity. It matters
for PEL attribution and for competing consumers across replicas.

### H10. Registry writes are best-effort — but only for Redis errors

`registerInRegistry` swallows Redis errors only. Anything else propagates,
because it would be a real bug. The easy mistake is a blanket `catch {}`.

### H11. A liveness flag must come from the loop, not from the intent

`#running` says what shutdown *wants*; it is set by `start()` and `stop()` and
knows nothing about whether the loop is still going. A loop that throws out of
its own error handling exits with `#running` still true — so any `alive` built on
that flag alone reports a dead consumer as healthy, which is the one failure
`healthy()` exists to catch.

Both loops therefore mark their own exit in a `.finally` on the loop promise, and
`alive` / `allAlive` require it to be unset. `Reclaimer.stop()` clears the count
afterwards, because the exits a shutdown asked for are not evidence of ill
health.

### H12. The crash handler attached at creation must not itself throw

Each loop attaches a `.catch` at creation so a dead loop cannot resurface as an
unhandled rejection (see the error-handling symmetry invariant). That handler
logs — through the **injectable logger seam**, which is user code.

A user logger that throws therefore turns the one handler holding the rejection
into the unhandled rejection it exists to prevent, taking the process down on a
failure xstreamq had already contained. The `logger.error` call in both crash
handlers is wrapped in its own `try`/`catch`. Everywhere else a throwing logger
is the user's bug and is allowed to behave like any other error.

### H13. Dedupe: marker after the handler, before the ack — both halves matter

The ordering is the whole design, and each half rules out a different bug.

- **After the handler.** A marker written first is a *claim*: crash mid-handler
  and the redelivery finds it, skips, and acks work that never happened. Silent
  loss, which is the one thing this library will not do.
- **Before the ack.** The gap between them is the window dedupe actually closes —
  a handler that completed but whose ack did not land leaves a fully processed
  message in the PEL for the reclaimer to retry in good faith.

Two consequences to hold on to. **It is not a lock**: two copies in flight
simultaneously both run, because neither has finished to write a marker.
And **the marker is an optimisation**, so a failed write logs and acks anyway —
refusing to ack would manufacture a certain duplicate to avoid a possible one.
A failed *check* is treated as "not seen", for the same reason in the other
direction.

Redeliveries always arrive as a **new entry stamped with `oid`**, never as the
same entry again: the loops read with `>`, which does not return PEL entries. So
the marker keys on `Message.dedupId` (`oid ?? id`), and any test that simulates a
redelivery has to write a stamped copy — an `XCLAIM` alone will never reach a
handler.

A skipped duplicate **must still be acked**. Left pending it would be reclaimed,
retried and eventually dead-lettered, turning a successfully processed message
into a dead letter.

## Test plan

The suite is the behavioural spec — it encodes the edge cases behind the
invariants in [DESIGN](DESIGN.md#invariants). Priority order, since some areas
carry far more signal than others:

1. **Pure functions, no Redis** — envelope, keys, schema, backoff math. Cheap,
   high-certainty, and everything else sits on them. Green first.
2. **Reclaimer and end-to-end integration** — where the real guarantees live.
   These two are the spec: retry counting, DLQ routing, poison handling, the
   atomic move under concurrency.
3. **Consumer and shutdown** — the drain semantics, the disconnect-to-interrupt
   trick, `AbortSignal` behaviour for cooperative and uncooperative handlers.
4. **Connection** — the resilience options in H6, and the one-factory rule.
5. **Redrive, health, validation, CLI.**

Integration tests need a real Redis and skip when unreachable
(`XSTREAMQ_TEST_REDIS_URL`, default `redis://localhost:6399`).

**`tests/types/` are type-level tests, run by `tsc`, not by vitest.** They assert
inference by assignment and assert the failures with `@ts-expect-error`, which
fails the build if an error stops happening. `readme-examples.ts` compiles the
README's snippets — the typed-bodies gap survived six milestones precisely
because a README is not on the build path.

**Two traps this suite has already fallen into**, both of which make a test pass
for the wrong reason:

- A fake for a blocking read must actually idle. One that returns instantly turns
  the consume loop into a busy spin that allocates until the process dies.
- A `Reclaimer` with no config registered runs nothing, because `start()`
  iterates the configs. Assert `loopCount > 0` before waiting on a loop, or a
  forgotten `add` passes vacuously.

Worth having beyond the obvious: **two xstreamq processes against one Redis**,
competing on the same group. The single-socket topology (H1) is what makes
multi-connection behaviour under load worth proving.
