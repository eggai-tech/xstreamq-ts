# PLAN

Next steps and open questions **only**. Settled calls go to
[design-docs/DECISIONS.md](../design-docs/DECISIONS.md); finished milestones go to
[design-docs/PROGRESS.md](../design-docs/PROGRESS.md). Keep this file short.

## Where we are

**Shipped.** [`xstreamq@0.1.0`](https://www.npmjs.com/package/xstreamq) is on npm —
zero runtime dependencies, 359 tests, ESM + CJS + the CLI. M1–M9 are all closed;
see [PROGRESS](../design-docs/PROGRESS.md).

This file is now about what comes next, not what is left.

## Milestones

Ordered so that every step after M2 is runnable and testable against a real
Redis, and so the two constraints that need genuine invention (H1/H2 in
[IMPLEMENTATION](../design-docs/IMPLEMENTATION.md)) land early rather than last.

- ~~**M1 — Scaffold.**~~ Done 2026-08-01, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M2 — Envelope, keys, errors, schema.**~~ Done 2026-08-01, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M3 — Connection + client skeleton + publish.**~~ Done 2026-08-01, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M4 — Consumer.**~~ Done 2026-08-01, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M5 — Reclaimer + Lua.**~~ Done 2026-08-01, see
  [PROGRESS](../design-docs/PROGRESS.md). (`redrive.lua` is registered and smoke
  tested; the public redrive API it backs lands in M6.)
- ~~**M6 — Ops surface.**~~ Done 2026-08-03, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M7 — Dedupe.**~~ Done 2026-08-03, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M8 — CLI.**~~ Done 2026-08-03, see
  [PROGRESS](../design-docs/PROGRESS.md).
- ~~**M9 — Publish.**~~ Done 2026-08-03 — on npm.

M2–M8 was the library and its CLI. M1 and M9 were packaging. All closed.

## What's next

Nothing is owed. These are the candidates, in the order I'd pick them up:

0. **Nothing, for a while.** 0.x is a promise to change the API if real use
   demands it. Let someone use it first — including you, in people-pro, which is
   now unblocked (DECISIONS #15 always meant to end here).

1. **The multi-process competing-consumers test.** The one claim resting on
   Redis's guarantee rather than on our own suite: two xstreamq processes against
   one Redis on one group, proving no message is delivered twice and none is
   lost. Worth more than a throughput suite (IMPLEMENTATION, "Test plan").
2. **v2, already scoped in [DESIGN](../design-docs/DESIGN.md#roadmap):** a
   mountable web dashboard — the `xstreamq:registry` set exists so it can
   enumerate without `SCAN` — and scheduled/delayed delivery via a
   timestamp-scored ZSET plus a poller, which gives Sidekiq-style scheduled jobs
   and SQS-style delay queues from one mechanism.
3. **An Agent Skill**, if it ever gets traction. A second surface to keep in sync
   with the API, so not before the API has settled.
