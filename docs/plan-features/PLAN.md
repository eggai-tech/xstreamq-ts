# PLAN

Next steps and open questions **only**. Settled calls go to
[design-docs/DECISIONS.md](../design-docs/DECISIONS.md); finished milestones go to
[design-docs/PROGRESS.md](../design-docs/PROGRESS.md). Keep this file short.

## Where we are

M8 is done — the ops CLI. 315 tests green, and the package still has **zero
runtime dependencies** (`node:util`'s `parseArgs` covered it, so #12's
one-small-library budget went unspent).

Everything but packaging is now built: publish, consume, retry with backoff,
dead-letter, inspect, compact, redrive, purge, health-check, dedupe, and
`donkeyq` on the command line.

A **pre-publish review of M1–M8** then closed two API gaps and seven untested
invariants — 347 tests, and schema types now actually flow into handlers and
`publish` (DECISIONS #34). Doing it before M9 was the point: the signatures are
locked by semver the moment 0.1.0 is on npm. See
[PROGRESS](../design-docs/PROGRESS.md).

**Goal: publish `donkeyq` to npm (M9).** people-pro is explicitly out of scope —
see [DECISIONS #15](../design-docs/DECISIONS.md#15-donkeyq-ships-standalone-people-pro-is-not-in-scope--2026-08-01).
Next up: M8.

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
- **M9 — Publish.** Packaging is done — LICENSE, README, the tarball smoke test
  and `prepublishOnly` (see [PROGRESS](../design-docs/PROGRESS.md)). The GitHub
  repo exists at `rocky-jaiswal/donkeyq-ts`. **One step left:** `npm publish`.
  The name is free, and `prepublishOnly` runs check → build → smoke, so a stale
  `dist/` cannot ship.

  Start Redis first (`bun run redis:up`). The integration tests **skip** when it
  is unreachable rather than failing, so publishing without it would pass the
  gate on a fraction of the suite.

M2–M8 is the library and its CLI. M1 and M9 are packaging.

## Open questions

None blocking the release. Two things parked, deliberately:

1. **Load tests — parked.** Not release-blocking, and the version worth writing
   is not a throughput suite: it is the **multi-process competing-consumers**
   test that the single-socket topology actually warrants
   (IMPLEMENTATION, "Test plan"). Two donkeyq processes against one Redis on one
   group, proving no message is delivered twice and none is lost. Pick it up
   after the release, on real usage.
2. **Agent Skill — dropped for now.** A `skills/donkeyq` would be a second
   surface to keep in sync with the API, for no benefit until the API has settled
   in real use. Revisit only if the library gets traction.

Settled during M9: the CLI no longer re-bundles the library (code splitting, see
[PROGRESS](../design-docs/PROGRESS.md)), and the version stays **0.1.0** —
feature-complete, but 0.x while the API settles in real use.
