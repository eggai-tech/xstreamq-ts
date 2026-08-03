# donkeyq

**A cheap SQS on Redis.** At-least-once delivery, a visibility timeout, retries with exponential backoff, and a dead-letter queue — built on Redis Streams consumer groups. For projects that already run Redis and don't want to operate a heavy SQS, Kafka, or RabbitMQ setup to have a simple queue.

> **Status: 0.1.0, feature-complete.** Everything documented here is built and
> tested — publish, consume, retries with backoff, dead-letter queues, atomic
> redrive, dedupe, inspection and the CLI. The version is 0.x while the API
> settles in real use; the semantics are the part that will not move.

## Why

If you already run Redis, a "queue" is four Redis primitives and one background loop away — a stream, a consumer group, the pending-entries list, and `XACK`. donkeyq owns that path and the reliability semantics around it so you don't have to stand up another piece of infrastructure.

It is aimed at a few thousand messages a day up to a few hundred a second on a single Redis instance. Past that, buy a real broker.

## Install

```sh
npm install donkeyq ioredis
```

`ioredis` is a peer dependency — most projects already have one, and donkeyq can reuse the client you have already configured for TLS or sentinel. Nothing else: donkeyq has **no runtime dependencies of its own**, CLI included.

The ops CLI ships in the same package, so it needs no separate install:

```sh
npx donkeyq depth orders order-service
```

Requires **Node ≥ 20** and **Redis ≥ 6.2** (`lag` reporting needs 7.0). Published as ESM and CJS, with types for both.

## Quick start

```ts
import { DonkeyQ } from 'donkeyq';

const dq = new DonkeyQ({ url: 'redis://localhost:6379' });

await dq.subscribe(
  'orders',
  async (msg) => {
    await processOrder(msg.body);
  },
  {
    group: 'order-service',
    retryOnIdleMs: 30_000,
    maxRetries: 5,
  },
);

await dq.start();

await dq.publish('orders', { id: 1, total: 4200 });

// on SIGTERM
await dq.stop({ drainTimeoutMs: 10_000 });
```

Pass an existing client instead of a URL with `new DonkeyQ({ redis })`. donkeyq never closes a client it did not create.

## How it works

`publish` appends an entry to a Redis **stream**. Each subscriber gets its own **consumer group**, so workers in one group share the work (add workers to scale out) and separate groups each get a full copy (fan-out).

The moment a worker reads a message it lands in the group's **pending entries list** — "delivered, not yet acknowledged". It leaves only on `XACK`:

- handler succeeds → acked → gone
- handler throws → **deliberately not acked** → stays pending
- worker crashes → never acked → stays pending

That is the whole basis of at-least-once delivery: a failed message stays put instead of vanishing. A background **reclaimer** then picks up anything pending longer than `retryOnIdleMs`, bumps its retry count, and redelivers it — and after `maxRetries` attempts, moves it to the **dead-letter queue** instead.

The reclaimer's redelivery is a single server-side Lua script, so the "copy to the retry stream" and "ack on the source" steps cannot be torn apart by a crash. There is no window in which a message exists in both places.

### ⚠️ Retries are opt-in

**A subscriber with no `retryOnIdleMs` has no visibility timeout at all.** There is no reclaimer for it, so a failed delivery sits in the pending list forever — not lost, but not retried either. This is deliberate (no retry config, no
background cost), and it is the sharpest default in the library. If you want "never drops the load", you want `retryOnIdleMs`.

## Retries, backoff, and the DLQ

```ts
dq.subscribe('orders', handler, {
  group: 'order-service',
  retryOnIdleMs: 30_000, // how long a message may sit un-acked before retry
  maxRetries: 5, // then it goes to the DLQ (-1 = retry forever)
  backoffMultiplier: 2, // each attempt waits longer
  backoffMaxMs: 300_000, // capped, then jittered
  onDlq: async (body, originalId, count) => alert(body, originalId, count),
});
```

Retried messages move to `{orders}.<group>.retry`; dead letters land in `{orders}.<group>.dlq`. Both are per-group, so each subscriber has its own DLQ to inspect and redrive.

**The DLQ is never trimmed.** A dead letter you can't read is worthless, so it grows without a length cap regardless of any other setting. The *retry* stream can be capped with `retryMaxLen`, but it defaults to no cap on purpose: trimming a retry entry that is still in flight would drop a message silently, so the default is to grow visibly under a failure storm instead.

## Graceful shutdown — and one honest limitation

`stop({ drainTimeoutMs })` stops the read loops immediately (it doesn't wait out the blocking read) and gives an in-flight handler until the timeout to finish and ack.

**A handler that overruns the drain timeout is not cancelled.** JavaScript cannot cancel a promise. It keeps running to completion, orphaned, while shutdown proceeds — and the process may not exit until it settles.

What you get instead is an `AbortSignal`:

```ts
dq.subscribe('orders', async (msg, ctx) => {
  await fetch(url, { signal: ctx.signal }); // stops promptly on drain
});
```

A handler that passes `ctx.signal` down to its own I/O stops promptly. A handler that ignores it degrades to "keeps running". Either way at-least-once still holds: the message stays pending and gets redelivered.

If you have long-running handlers, read this section again before your first rolling deploy.

## Typed bodies

Any [Standard Schema](https://standardschema.dev) validator works — Zod, Valibot,
ArkType — with no runtime dependency added:

```ts
import { z } from 'zod';

const Order = z.object({ id: z.number(), total: z.number() });

dq.subscribe(
  'orders',
  async (msg) => msg.body.total, // inferred as number
  { group: 'order-service', schema: Order },
);

await dq.publish('orders', { id: 1, total: 42 }, { schema: Order });
await dq.publish('orders', { id: 1 }, { schema: Order }); // ✗ compile error
```

The type is inferred **from the schema**, so the handler's `msg.body` and the body `publish` accepts cannot drift from the validator. There is nothing to annotate by hand.

A body that fails validation on consume is treated as **poison**: it is left un-acked so the reclaimer routes it to the DLQ, rather than crash-looping your handler. For anything that isn't Standard Schema, pass a `dump`/`load` pair.

## Idempotency

Handlers should be idempotent — at-least-once means "at least". `msg.originalMessageId` is stable across retries and is the natural dedupe key.

For a shortcut, opt into built-in dedupe with `dedupeTtlMs`, which records a marker after the handler succeeds and skips a repeat delivery within the window. Set it comfortably longer than your whole retry window.

## Inspecting and operating a queue

```ts
await dq.depth('orders', 'order-service'); // stream, retry and DLQ sizes at once
await dq.pending('orders', 'order-service'); // in-flight, and which consumer holds it
await dq.lag('orders', 'order-service'); // undelivered backlog (Redis ≥ 7)
await dq.peek('orders', { count: 10 }); // read without consuming

await dq.dlqMessages('orders', 'order-service'); // triage the DLQ
await dq.redrive('orders', 'order-service', id); // put one back
await dq.redriveAll('orders', 'order-service'); // put them all back
await dq.purge('orders', 'order-service', id); // give up on one
await dq.purgeAll('orders', 'order-service'); // give up on all of them

await dq.compact('orders'); // trim what every group has finished with
await dq.registered(); // every (stream, group) donkeyq knows
await dq.healthy(); // is the connection up and are the loops alive?
```

Only `purge` ever deletes a dead letter. A dead letter that cannot be republished is left in place and reported, never quietly dropped — `redriveAll` returns it under `unredrivable`.

The same operations are available from the CLI, which ships in the same package:

```sh
donkeyq depth orders order-service
donkeyq peek orders --count 10
donkeyq dlq ls orders order-service
donkeyq dlq redrive orders order-service
donkeyq dlq purge orders order-service --yes   # asks first without --yes
donkeyq compact orders --json
donkeyq health                                  # exits 1 when unhealthy
```

Point it at a server with `--url` or `$DONKEYQ_URL`. `--json` puts machine-readable output on stdout and keeps warnings on stderr.

## Operating Redis

donkeyq's no-loss guarantees assume Redis itself doesn't lose data:

- **AOF on**, `appendfsync everysec`
- ideally a **replica** for failover
- **idempotent handlers**

## Development

```sh
bun install
bun run redis:up        # Redis on :6399 for the integration tests
bun run check           # lua sync, lint, format, typecheck, tests
bun run build
```

Tests run on Node (the runtime the package ships to) even though Bun is the package manager. Integration tests skip when no Redis is reachable — point them elsewhere with `DONKEYQ_TEST_REDIS_URL`.

The Lua scripts in `src/lua/` are the source of truth; `bun run lua` regenerates the committed `src/lua.generated.ts` from them, and CI fails if the two drift.

Design notes live in [docs/design-docs/](docs/design-docs/) — start with [DESIGN.md](docs/design-docs/DESIGN.md).

## License

MIT
