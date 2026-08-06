# DESIGN — the Redis model and the TypeScript architecture

> This is the *why*. The README (when it exists) is the user-facing doc.

## What this is

**A lightweight SQS on Redis.** At-least-once delivery, a visibility timeout,
retries with exponential backoff, and a dead-letter queue — built on Redis
Streams consumer groups. For projects that already run Redis and don't want to
operate SQS, Kafka, or RabbitMQ.

Target scale: a few thousand messages/day up to hundreds/sec on a single Redis.
At that volume this is trivially I/O-bound on Redis, so the host language buys
nothing in throughput. The value is in owning the Redis path and the reliability
semantics, and in being usable from a TypeScript codebase without standing up a
second runtime.

## The Redis model

Nothing here is custom storage. Every guarantee falls out of four Redis
primitives (stream, consumer group, PEL, ack) plus one background loop we run.

### Stream

A **stream** is an append-only log (`X*` commands). `publish` → `XADD` appends an
entry and returns an ordered id (`<ms>-<seq>`). One stream = one queue.

The body is wrapped in our own JSON **envelope** so every layer — publisher,
consumer, reclaimer, the future dashboard — reads the same documented format:

| Field | Meaning |
|---|---|
| `b` | the user body, as a compact JSON string |
| `rc` | retry count, base-10 integer string (`"0"`, `"1"`, …) |
| `oid` | the original entry id, stamped on first reclaim (absent until then) |
| `h` | optional headers, as a JSON string (absent when empty) |

Keeping the body in its own opaque field — rather than nesting it in one big JSON
document — means the Lua reclaim script never parses or re-encodes the user
payload. It only bumps `rc` and stamps `oid`. That sidesteps `cjson`
number-precision and empty-table ambiguity on the body, and keeps the atomic move
trivially cheap.

### Consumer group

`XGROUP CREATE` turns a stream into a work-sharing queue: workers in one group
each get **exactly one** copy of each message (competing consumers, scale out by
adding workers). Two independent groups on the same stream each get the full
copy — fan-out. xstreamq uses **one group per subscriber**, so `group` is the
natural unit for the retry and DLQ keys.

The group is created at `start()`, not at registration: `start()` walks every
registered subscription and calls `ensureGroup()` before launching its loop.
`XGROUP CREATE … id="$" MKSTREAM` — tail start, create-the-stream-too, and a
`BUSYGROUP` error is swallowed, making it idempotent.

**The recovery rule.** `startFrom` is a *first-creation* policy only; **recovery
after `NOGROUP` must always recreate at `"0"`**, never at `startFrom`. The cases
differ: at first creation the backlog is history the subscriber explicitly opted
out of with `"$"`; at recovery the "backlog" is messages published *between the
stream's re-creation and the group's re-creation* — work the group was supposed
to receive, which a `"$"` recreate silently skips. Worse, on the retry stream, an
entry the reclaimer just moved-and-acked there would be stranded: acked
everywhere, in no PEL, invisible forever.

### PEL — the in-flight tray

The instant a worker reads via `XREADGROUP`, Redis records the entry in the
group's **Pending Entries List**: "delivered, not yet acknowledged." It stays
there until `XACK`. Three outcomes:

1. **Handler succeeds** → we `XACK` → entry leaves the PEL.
2. **Handler throws** → we deliberately do *not* `XACK` → it **stays in the PEL**
   (NACK-on-error).
3. **Worker crashes mid-handle** → never reaches `XACK` → **stays in the PEL**.

*That waiting-in-the-PEL is the entire basis of at-least-once delivery: a failed
message stays put instead of vanishing.* Redis also tracks per-entry idle time
and delivery count — exactly what the reclaimer needs.

### Reclaimer — the rescue loop

The PEL holds stuck messages but nothing moves them. The **reclaimer** is a
background loop that scans the PEL (`XPENDING`) for entries idle longer than
`retryOnIdleMs` and re-delivers them: move to the **retry stream**
(`{name}.<group>.retry`) with `rc` bumped by one. Its cost scales with the number
of *failing* messages, not total throughput — a healthy queue gives it nothing to
do.

### DLQ — where messages go to rest

After `maxRetries` attempts the reclaimer moves the message to the **DLQ stream**
(`{name}.<group>.dlq`) and stops. Two rules:

- **The DLQ is NEVER trimmed.** The Lua writes it with no `MAXLEN`. A dead letter
  you can't read is worthless.
- It is per-`group`, so each subscriber has its own DLQ to inspect and redrive.

**On trimming the *retry* stream.** `retryMaxLen` can cap it (`MAXLEN ~`) but
**defaults to unset (no trim)**, because a cap is itself a silent-loss vector.
The oldest retry entries are the ones pending longest in the retry PEL; if
`MAXLEN` trims one while it is still in-flight, the reclaimer later finds it gone
and acks the dangling PEL ref (`'gone'`, logged at WARN) — an at-least-once
violation under a large retry backlog. So by default the retry stream grows
unbounded under a failure storm (visible and alertable) rather than losing
messages silently.

### One message's life

With `retryOnIdleMs = 30_000`, `maxRetries = 2`:

1. `publish` → `XADD` to `{orders}`.
2. Worker `XREADGROUP`s it → recorded in the PEL.
3. Handler throws → no `XACK` → stays in the PEL.
4. 30s later the reclaimer sees it idle → moves to `{orders}.<group>.retry`,
   `rc = 1` → redelivered.
5. Fails again → back in the PEL → moved again, `rc = 2`.
6. Fails a third time → `rc` exceeds `maxRetries` → moved to
   `{orders}.<group>.dlq` and the reclaimer stops.

Tried 3 times (1 original + 2 retries), then it waits in the DLQ for a human —
**never silently lost.**

### Why the moves must be atomic

Re-delivery is conceptually `XADD` to the destination then `XACK` on the source.
As two round-trips there is a crash window between them: the message lands in the
retry stream but stays in the PEL, so on restart the reclaimer moves it *again* —
a duplicate.

xstreamq collapses both into a **single server-side Lua script**. Redis runs a
script atomically with no interleaving, so the window does not exist by
construction. Users never see Lua. Same trick for DLQ redrive (`XADD` source +
`XDEL` dlq).

Caveats the scripts are designed around:

- **Atomic ≠ rollback.** A Lua runtime error after the first write is not rolled
  back. Validate first, write last, keep the write sequence trivial.
- **Scripts block Redis while running.** Keep them per-entry; never loop over
  thousands of entries in Lua.
- **Cluster: one hash slot per script.** Hence hash-tagged keys (below).
- **Redis ≥ 6.2** — the reclaimer's exclusive `XPENDING` range pagination needs
  it. (`lag` needs ≥ 7.0 and returns null below that.)

### Key naming

Every key one subscription touches shares a **hash tag** so they land in the same
slot and the atomic move works on Redis Cluster too:

```
{orders}                        the stream
{orders}.<group>.retry          the retry stream
{orders}.<group>.dlq            the DLQ
{orders}.<group>.dedupe.<id>    idempotency markers
```

Dedupe markers are keyed on the **base** group, not `<group>-retry`, so a message
that succeeds on the main stream dedupes a later retry-stream copy of the same
delivery.

### Durability is on the operator

The no-loss guarantees assume Redis itself does not lose data:

- Redis with **AOF on**, `appendfsync everysec`.
- Ideally a **replica** for failover.
- **Idempotent handlers** (dedupe on `originalMessageId`).

---

## The TypeScript architecture

The Redis model above is language-neutral. The *concurrency* model is not, and
that is where the real design work is: `ioredis` gives us one multiplexed socket
per client and JavaScript gives us no way to cancel work in flight. Both
constraints shape the whole library.

### 1. One connection per blocking loop

**This is the single most important structural rule in the codebase.**

`ioredis` multiplexes *all* commands over a **single socket**, in order. A
blocking `XREADGROUP … BLOCK 2000` on a shared client is therefore head-of-line
blocking for the whole client: every publish and ack issued anywhere in the
process queues behind it for up to `blockMs`.

So the topology is explicit:

| Connection | Owner | Used for |
|---|---|---|
| main | `XStreamQ` | publish, inspection, compact, DLQ ops |
| one per consumer | each `Consumer` | its `XREADGROUP … BLOCK` loop, plus its own acks and dedupe checks |
| reclaimer | `Reclaimer` | `XPENDING` scans and the reclaim script |

Acking on the consumer's *own* connection is safe and is what we want: the loop
awaits its dispatch before issuing the next read, so the socket is idle exactly
when the ack needs it, and ack ordering follows delivery ordering for free.

This costs one Redis connection per subscriber (two with retries enabled, for the
retry consumer). At xstreamq's target scale that is nothing, and it buys the next
item.

### 2. Stopping a blocked read

JavaScript has no cancellation — an in-flight ioredis command cannot be revoked.
Naively, `stop()` on an idle queue would have to wait out the pending
`XREADGROUP`, making shutdown latency a function of `blockMs`.

Because each consumer owns its connection, there is a better way: `stop()` sets
the stopping flag and **disconnects that consumer's connection**, which rejects
the pending read. The loop sees the flag and exits. Shutdown latency stays
independent of `blockMs`.

### 3. Draining in-flight handlers — and the honest limitation

`stop(drainTimeoutMs)` lets a mid-flight handler finish and ack: the in-flight
dispatch is tracked as a promise and `Promise.race`d against the timeout.

What we cannot do is force the overrunning case to stop. **A JavaScript promise
cannot be cancelled** — a handler that overruns the drain timeout keeps running to
completion, orphaned, while shutdown proceeds without it. Its message is left in
the PEL and redelivered later, so at-least-once still holds, but the process may
not exit until it settles.

The idiomatic answer: **handlers receive an `AbortSignal`**. The drain timeout
aborts it, so a cooperative handler (one that passes the signal to its own I/O)
*can* stop promptly. Handlers that ignore it degrade to the behaviour above. This
must be documented plainly rather than papered over — see [DECISIONS](DECISIONS.md) #7.

### 4. Lua scripts stay in `.lua` files

The scripts are the load-bearing correctness core, so they stay real `.lua` files
— reviewable on their own terms, with syntax highlighting and clean diffs. But
reading them off disk at runtime is fragile once the package is bundled or
dual-published, so a build step generates a `src/lua.generated.ts` of string
constants from them.

`ioredis`'s `defineCommand` then gives EVALSHA-with-EVAL-on-NOSCRIPT, which is
what registers them.

### 5. Typed bodies via Standard Schema

**[Standard Schema](https://standardschema.dev)** is implemented by Zod, Valibot,
ArkType and others, and the spec is types-only — so the runtime stays
dependency-free and the user brings whatever validator they already have.

A `dump`/`load` adapter pair is kept as an escape hatch for anything that isn't
Standard Schema.

Validation semantics are load-bearing: **a body that won't validate on consume is
poison** — left unacked in the PEL so the reclaimer routes it to the DLQ, never
crash-looping the handler.

### 6. Module layout

```
src/
  index.ts            public exports
  client.ts           XStreamQ — publish, subscribe, lifecycle, inspection, ops
  consumer.ts         one XREADGROUP loop per (stream, group)
  reclaimer.ts        the PEL scan + backoff + atomic move
  envelope.ts         encode / decode / decodeLenient, Message
  keys.ts             hash-tagged key naming
  connection.ts       the one place a Redis client is created
  schema.ts           Standard Schema + dump/load seam
  errors.ts           XStreamQError, DecodeError, UnredrivableError
  logger.ts           the pluggable logger seam
  lua/*.lua           reclaim.lua, redrive.lua (source of truth)
  lua.generated.ts    generated from lua/*.lua at build time
  cli.ts              the ops CLI
```

## Invariants

These are rules a refactor can quietly break, and none of them are obvious from
the code. See [IMPLEMENTATION](IMPLEMENTATION.md) for the per-file hazards.

- **Retries are opt-in — and without them there is no reclaimer.** A subscriber
  with no `retryOnIdleMs` has no visibility timeout at all: a failed delivery
  parks in the PEL forever. Deliberate (no retry config, no background cost), but
  it is the sharpest default in the library. Anything that markets "never drops
  the load" must say "…provided retries are enabled".

- **Two envelope decoders, on purpose.** The consume loop uses the **strict**
  decode: a `DecodeError` is the *poison signal* that leaves the entry unacked so
  the reclaimer routes it to the DLQ. Read-only listings (`peek`, `dlqMessages`,
  the CLI) use the **lenient** decode, which returns the raw field mapping
  instead of throwing — a poison dead letter must never make the DLQ unlistable,
  since triage is the DLQ's whole purpose. These must not be "unified":
  strictness is load-bearing on one path and harmful on the other.

- **Error-handling symmetry in every background loop.** Two bug classes to check
  on any loop here:
  1. *Every* await in the loop body must survive a transient Redis error — not
     just the read. The dispatch/ack path, and especially recovery code that runs
     inside a `catch` (an error thrown there escapes all guards and kills the
     loop silently, with `healthy()` the only witness).
  2. Teardown must tolerate an already-crashed loop — an unhandled rejection on a
     stored promise must not abort the rest of shutdown. Attach handlers at
     creation.

- **The DLQ is sacred — no destructive side effects from non-purge operations.**
  Only `purge` may delete a dead letter. Redrive of an entry that can't be
  republished (bodyless poison) must *leave it in place* and say so, not
  delete-and-report-"already gone".

- **The envelope is an open contract — keep Lua and TS agreeing on it.**
  Producers (including foreign, non-xstreamq ones) must write `b`; `rc`/`oid`/`h`
  are optional and defaulted. Wherever Lua and the codec interpret a field
  differently (missing `rc`: both must default to 0) the disagreement becomes a
  routing bug — poison-vs-retryable must be decided identically on both sides.
  Any envelope change touches `envelope.ts` *and* both `.lua` files in the same
  commit.

- **The reclaimer must make progress past a bad entry.** One unprocessable PEL
  entry (an oversized foreign entry blowing Lua's `unpack` limit, any persistent
  per-entry script error) must be isolated — logged and skipped — not allowed to
  abort the scan, or everything behind it is never retried while the loop stays
  "alive" and `healthy()` stays green.

- **Backoff jitter must spread the *capped* cohort.** Jitter prevents a
  thundering herd on recovery — which is exactly when every message's escalated
  threshold has hit `backoffMaxMs`. Apply the cap **first**, then jitter on top
  (max effective = cap × (1 + jitter)). Jittering before the cap collapses the
  whole cohort back to one identical threshold.

- **Stream ids sort numerically, not lexicographically.** `"100-0" < "99-0"` as
  strings. Compare as `(ms, seq)` number pairs, or `compact()` picks the wrong
  floor once a stream crosses a power-of-ten boundary.

## Roadmap

- **v1** — publish/consume, retries + backoff, DLQ, atomic Lua moves, the
  `xstreamq:registry` set, typed bodies, connection resilience, graceful shutdown,
  `healthy()`, atomic redrive/purge, `startFrom`, `compact`, opt-in dedupe, and
  the ops CLI.
- **v2** — a mountable web dashboard (queue depths, PEL, peek, DLQ contents); its
  redrive/purge buttons call the atomic API that already ships in v1. The
  `xstreamq:registry` set exists in v1 precisely so the dashboard can enumerate
  without `SCAN`.
- **later** — scheduled / delayed delivery via a timestamp-scored ZSET + poller,
  which gives both Sidekiq-style scheduled jobs and SQS-style delay queues from
  one mechanism.
