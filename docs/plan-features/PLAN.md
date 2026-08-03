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
- **M9 — Publish.** README (with the `AbortSignal` limitation stated plainly),
  LICENSE, npm publish, GitHub repo. **This is the finish line.**

M2–M8 is the library and its CLI. M1 and M9 are packaging.

## Open questions

1. **`dist/bin.js` bundles the whole library a second time.** The tarball carries
   `dist/index.js` (81kB) and `dist/bin.js` (91kB), and the second is mostly a
   copy of the first — 315kB unpacked for a library that is really ~80kB.

   Everything `cli.ts` imports is already on the public index, so the fix is to
   have the CLI import the built library rather than re-bundle it. The catch is
   that a relative external, a self-referencing `donkeyq` import, or a
   `dist/index.js` marked external each behave differently under dev, test and
   dual publish, and getting it wrong ships a `bin` that cannot find its own
   library. Not worth the risk mid-milestone; worth 20 minutes in M9 where
   packaging is the job. Decide there.
2. **Do we ship an Agent Skill?** A `skills/donkeyq` teaching an agent to use the
   library would be a genuine differentiator, but it is a whole second surface to
   keep in sync with the API. Defer to post-M9, or write it alongside the README?
3. **Load tests.** Worth a heavy throughput suite, or is the more valuable
   version here the multi-process competing-consumers test the single-socket
   topology actually warrants (IMPLEMENTATION, "Test plan")?
