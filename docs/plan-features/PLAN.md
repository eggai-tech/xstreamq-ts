# PLAN

Next steps and open questions **only**. Settled calls go to
[design-docs/DECISIONS.md](../design-docs/DECISIONS.md); finished milestones go to
[design-docs/PROGRESS.md](../design-docs/PROGRESS.md). Keep this file short.

## Where we are

M3 is done — connection factory, `DonkeyQ` skeleton, `publish`, `streamLength`
and `peek`, running against a real Redis. 130 tests green, on both ioredis 5 and
6. No consumers yet.

**Goal: publish `donkeyq` to npm (M9).** people-pro is explicitly out of scope —
see [DECISIONS #15](../design-docs/DECISIONS.md#15-donkeyq-ships-standalone-people-pro-is-not-in-scope--2026-08-01).
Next up: M4.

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
- **M4 — Consumer.** The `XREADGROUP` loop, NACK-on-error, `ensureGroup` and the
  `NOGROUP`-recreates-at-`"0"` recovery rule. Then graceful shutdown: the
  disconnect-to-interrupt trick and the `AbortSignal` drain. **The riskiest
  milestone** — budget real time for the shutdown tests.
- **M5 — Reclaimer + Lua.** Both scripts wired up, the PEL scan, backoff
  (cap-then-jitter), retry stream, DLQ, `onDlq`, poison routing. The reclaimer
  and end-to-end suites are the real spec.
- **M6 — Ops surface.** `pending` / `lag` / `dlqMessages` / `compact` /
  `redrive*` / `purge*` / `healthy`, and the `donkeyq:registry` writes.
- **M7 — Dedupe.** `dedupeTtlMs`, marker-after-handler-before-ack ordering,
  shared markers between the main and retry consumers.
- **M8 — CLI.** `depth`, `peek`, `dlq ls|redrive|purge`, `compact`, `--json`,
  and the `bin` entry in `package.json`.
- **M9 — Publish.** README (with the `AbortSignal` limitation stated plainly),
  LICENSE, npm publish, GitHub repo. **This is the finish line.**

M2–M7 is the library proper. M1 and M9 are packaging.

## Open questions

1. **Do we ship an Agent Skill?** A `skills/donkeyq` teaching an agent to use the
   library would be a genuine differentiator, but it is a whole second surface to
   keep in sync with the API. Defer to post-M9, or write it alongside the README?
2. **Load tests.** Worth a heavy throughput suite, or is the more valuable
   version here the multi-process competing-consumers test the single-socket
   topology actually warrants (IMPLEMENTATION, "Test plan")?
