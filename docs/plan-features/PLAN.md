# PLAN

Next steps and open questions **only**. Settled calls go to
[design-docs/DECISIONS.md](../design-docs/DECISIONS.md); finished milestones go to
[design-docs/PROGRESS.md](../design-docs/PROGRESS.md). Keep this file short.

## Where we are

M6 is done — the ops surface and the registry. 253 tests green. The library
publishes, consumes, retries with backoff, dead-letters, and can now be
inspected, compacted, redriven, purged and health-checked. What is left is
dedupe, the CLI and packaging.

**Goal: publish `donkeyq` to npm (M9).** people-pro is explicitly out of scope —
see [DECISIONS #15](../design-docs/DECISIONS.md#15-donkeyq-ships-standalone-people-pro-is-not-in-scope--2026-08-01).
Next up: M7.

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
- **M7 — Dedupe.** `dedupeTtlMs`, marker-after-handler-before-ack ordering,
  shared markers between the main and retry consumers.
- **M8 — CLI.** `depth`, `peek`, `dlq ls|redrive|purge`, `compact`, `--json`,
  and the `bin` entry in `package.json`.
- **M9 — Publish.** README (with the `AbortSignal` limitation stated plainly),
  LICENSE, npm publish, GitHub repo. **This is the finish line.**

M2–M7 is the library proper. M1 and M9 are packaging.

## Open questions

1. **A negative `rc` retries forever — clamp it?** Found reviewing M1–M5, not
   fixed, because it is a joint envelope + Lua change and those are meant to be
   deliberate.

   `parseRetryCount` (`envelope.ts`), `retryCountOf` (`reclaimer.ts`) and
   `tonumber` in `reclaim.lua` all accept a negative `rc`. A foreign producer
   writing `rc: "-1000"` then gets `new_rc = -999`, which never exceeds
   `maxRetries`, so the message retries forever and never reaches the DLQ —
   `maxRetries` silently stops applying to it. It is the open-contract envelope
   working exactly as documented, taken one step too far.

   The fix is three lines: clamp to `>= 0` in all three places, same commit.
   Worth doing before M9 either way; the question is only whether it is worth its
   own commit now or rides along with M7.
2. **Do we ship an Agent Skill?** A `skills/donkeyq` teaching an agent to use the
   library would be a genuine differentiator, but it is a whole second surface to
   keep in sync with the API. Defer to post-M9, or write it alongside the README?
3. **Load tests.** Worth a heavy throughput suite, or is the more valuable
   version here the multi-process competing-consumers test the single-socket
   topology actually warrants (IMPLEMENTATION, "Test plan")?
