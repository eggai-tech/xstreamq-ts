# PLAN

Next steps and open questions **only**. Settled calls go to
[design-docs/DECISIONS.md](../design-docs/DECISIONS.md); finished milestones go to
[design-docs/PROGRESS.md](../design-docs/PROGRESS.md). Keep this file short.

## Where we are

M1 is done — toolchain green, `bun run check` and `bun run build` both pass, the
Lua scripts in place with their codegen and sync gate. No library code yet.

**Goal: publish `donkeyq` to npm (M9).** people-pro is explicitly out of scope —
see [DECISIONS #15](../design-docs/DECISIONS.md#15-donkeyq-ships-standalone-people-pro-is-not-in-scope--2026-08-01).
Next up: M2.

## Milestones

Ordered so that every step after M2 is runnable and testable against a real
Redis, and so the two constraints that need genuine invention (H1/H2 in
[IMPLEMENTATION](../design-docs/IMPLEMENTATION.md)) land early rather than last.

- ~~**M1 — Scaffold.**~~ Done 2026-08-01, see
  [PROGRESS](../design-docs/PROGRESS.md).
- **M2 — Envelope, keys, errors, schema.** Pure functions, no Redis, fully
  tested. The cheap, high-certainty base everything else sits on.
- **M3 — Connection + client skeleton + publish.** The one client factory, the
  connection topology, `defineCommand` script registration, `publish`,
  `start`/`stop`, `streamLength` / `peek`. First real-Redis tests.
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

1. **ioredis 6 vs 5.** The peer range is `^5.4.0` and dev installs 5.11, but
   ioredis 6.0 is out. Publishing in 2026 against the previous major is a
   slow-motion support problem, and the whole library rests on ioredis semantics
   (`defineCommand`, reply shapes, `disconnect()` on a blocked read), so widening
   the range means getting M4/M5 green on both. Revisit at M3 when
   `connection.ts` exists; settle by M9.
2. **`@standard-schema/spec`: dependency or inlined?** Types-only, so either
   works. A real dependency stays honest to the spec; inlining the ~30-line
   interface (which the spec explicitly permits) keeps "zero runtime dependencies"
   literally true, which is part of the pitch. Decide in M2 — it is currently a
   devDependency, which is *not* a viable end state, since the emitted `.d.ts`
   would reference it.
3. **Result types, and how far.** Rocky's house style is Result/Either pipelines
   with no raw conditionals in orchestration. `consumer.ts` and `reclaimer.ts`
   are loops whose control flow *is* the correctness argument, and wrapping them
   in a pipeline may obscure more than it buys. Proposed split, to confirm in M2:
   pipeline style in `client.ts` and the ops surface, plain sequential style
   inside the two loops. Decide before M4.
4. **Idle health-check PING.** ioredis has no `health_check_interval`
   (IMPLEMENTATION H6). Its `retryStrategy` + `keepAlive` may already cover the
   intent. Decide in M3 whether to add an explicit idle-PING loop or document the
   difference and rely on `healthy()`.
5. **Do we ship an Agent Skill?** A `skills/donkeyq` teaching an agent to use the
   library would be a genuine differentiator, but it is a whole second surface to
   keep in sync with the API. Defer to post-M9, or write it alongside the README?
6. **Load tests.** Worth a heavy throughput suite, or is the more valuable
   version here the multi-process competing-consumers test the single-socket
   topology actually warrants (IMPLEMENTATION, "Test plan")?
