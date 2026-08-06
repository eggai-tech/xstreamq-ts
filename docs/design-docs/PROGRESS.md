# PROGRESS

Shipped-milestone log. Newest last. Detail moves here out of
[plan-features/PLAN.md](../plan-features/PLAN.md) as milestones close, so PLAN
stays short.

---

### 2026-08-01 — Repo opened, docs written

`~/Workspace/01-node/xstreamq-ts` created. No code yet. Wrote the design set:

- [DESIGN.md](DESIGN.md) — the Redis model (stream, consumer group, PEL, ack,
  plus the reclaim loop) and the TypeScript architecture: the connection topology
  forced by ioredis's single socket, how a blocked read gets interrupted without
  cancellation, and what draining can and cannot promise.
- [DECISIONS.md](DECISIONS.md) — 15 settled calls.
- [IMPLEMENTATION.md](IMPLEMENTATION.md) — module responsibilities, conventions,
  and ten hazards where the obvious implementation is wrong.
- [../plan-features/PLAN.md](../plan-features/PLAN.md) — the milestones and the
  open questions.

Three decisions taken up front because they shape every file: **ioredis** (its
`defineCommand` is the EVALSHA primitive the atomic scripts need, and its flat
array replies are the shape the Lua returns), **Vitest on Node** (the package
ships to Node; this library lives exactly where Bun and Node semantics differ),
and **the whole v1 scope before publishing**.

Rocky reviewed the same day and confirmed three things, now folded in: take the
npm name `xstreamq` and keep the repo `xstreamq-ts` (#14), the all-milliseconds
option naming (#4), and — the scope change — **publish xstreamq on its own terms
first; people-pro is out of scope** (#15). M10 (wire into people-pro) is dropped
from this plan; M9, publishing, is the finish line.

The finding that most shapes the architecture: ioredis multiplexes one socket, so
a blocking `XREADGROUP` stalls every publish and ack behind it. Per-loop
dedicated connections become mandatory — and then pay for themselves, since
disconnecting a consumer's own socket is what lets `stop()` interrupt a blocked
read on a runtime with no cancellation.

### 2026-08-01 — M1: scaffold

The toolchain, and nothing else. `bun run check` (lua-sync → lint → format →
typecheck → test) is green, `bun run build` emits ESM + CJS + both `.d.ts`
flavours, and CI runs the same gate on Node 20/22/24 against a real Redis.

- **`package.json`** — now `xstreamq` 0.1.0, `type: module`, conditional exports
  with a `.d.cts` for the `require` branch, `engines.node >= 20`, `ioredis` as a
  peer (and a devDependency, so tests have one). The `bin` entry lands with the
  CLI in M8 rather than pointing at a file that does not exist yet.
- **Build** — `tsdown` (DECISIONS #13). `tsc` is typecheck-only (`noEmit`).
  Strict everything, carried over from Rocky's TS boilerplate:
  `exactOptionalPropertyTypes`, `noUncheckedIndexedAccess`,
  `noPropertyAccessFromIndexSignature`, plus `verbatimModuleSyntax`.
- **Lua codegen** — `scripts/gen-lua.mjs` (zero-dep plain JS, since it has to run
  before anything is built) generates `src/lua.generated.ts` from
  `src/lua/*.lua`; `--check` is the CI gate.
  `tests/unit/lua-generated.test.ts` asserts the same invariant at runtime, so
  what ships to Redis cannot drift from the `.lua` source.
- **Tests** — Vitest on Node. Split by directory (`tests/unit`,
  `tests/integration`) rather than by tag, and `fileParallelism` is off because
  integration files share one Redis. `tests/helpers/redis.ts` owns
  `XSTREAMQ_TEST_REDIS_URL` (default `redis://localhost:6399`) and the
  skip-when-unreachable probe; both paths were exercised. `docker-compose.yml`
  runs Redis 7 with AOF on — the durability posture the guarantees assume, so the
  suite runs against what we tell operators to deploy.
- **Not yet decided, moved to PLAN** — ioredis 6.0 shipped, so the `^5.4.0` peer
  range needs a look before publish; and whether `@standard-schema/spec` becomes
  a real dependency or gets inlined (it is types-only, and a dependency-free core
  is a selling point). PLAN's own M1 question — the idle health-check PING — was
  left where it belongs, in M3, since it is a `connection.ts` call.

### 2026-08-01 — M2: envelope, keys, errors, schema

The pure base, no Redis. 86 tests, all green.

- **`result.ts`** — `Result<T, E>` plus `andThen` / `map` / `mapErr` / `attempt`
  and the short-circuiting `pipe` / `pipeAsync` (DECISIONS #16). New
  infrastructure, not a port of anything: seams return Results, the two
  background loops will stay plain sequential code.
- **`errors.ts`** — `XStreamQError` and, under it, `EncodeError`, `DecodeError`,
  `ValidationError` (carrying its issues), `UnredrivableError`.
- **`keys.ts`** — the hash-tagged names. The test that matters asserts every key
  one subscription touches shares one tag, since the atomic script may only span
  one slot.
- **`envelope.ts`** — `encode` / `decode` / `decodeLenient` and `Message`.
  `dedupId` is computed at decode time rather than being a getter, so `Message`
  stays a plain interface. The open-contract defaults are tested explicitly
  (missing / empty / non-numeric / fractional `rc` → 0, never poison), because
  that is where the codec and the Lua have to agree.
- **`schema.ts`** — the Standard Schema interface vendored (DECISIONS #17), the
  `dump`/`load` seam, and `resolveSchema`. Both hooks are `Awaitable`, so an
  async validator needs no special casing. Verified against real Zod 4, including
  an async refinement.

**Two decisions taken during the work, now in DECISIONS:** the Result split
(#16), the vendored spec (#17), and — found the hard way — **#18: never export
`then` from a public module.** The Result helper was originally called `then`,
which made every module that re-exported it a thenable; `await import(...)` then
called it as `then(resolve, reject)` and never settled. The whole test suite hung
with no error message and no stack. Renamed to `andThen`, with a test that awaits
each public module so it cannot come back.

**New API surface not in the original design:** `EncodeError` and an `encode`
that returns a Result. `JSON.stringify` throws on a circular structure and
silently returns `undefined` for `undefined` — both would otherwise put a
non-string into a stream field at publish time.

### 2026-08-01 — M3: connection, client skeleton, publish

First code that talks to Redis. 130 tests green, 22 of them integration.

- **`connection.ts`** — the single factory. `keepAlive: 30_000` on every TCP
  client and nothing on a unix socket (no TCP connection to probe). No
  `commandTimeout` by default, and a warning when a caller sets one at or below a
  blocking read. `registerScripts` wires both `.lua` files up with
  `defineCommand`, which gives EVALSHA with an EVAL fallback on NOSCRIPT.
- **`replies.ts`** — the H4 helpers in one module: `pairsToObject`,
  `fieldsToObject`, `toEntries` (null-safe, because `XREADGROUP` returns `null`
  on block timeout where an empty list is the easy assumption), and `compareIds`
  for the numeric `(ms, seq)` ordering.
- **`client.ts`** — `XStreamQ` with `start` / `stop` / `publish` / `streamLength`
  / `peek`. `publish` composes its two fallible steps (validate, encode) with
  `pipeAsync`. Consumers, subscriptions and the registry write are M4/M6.
- **`logger.ts`** — four levels, silent by default, with a `consoleLogger` for
  when you want output.

**The public API throws; the inside works in Results.** A public method rejects
with an `XStreamQError` rather than returning a Result, because that is what
`await` in a user's code expects. This is DECISIONS #16's boundary — the Result
plumbing stops at the class surface.

**Both open questions settled, now DECISIONS #19 and #20.**

- **ioredis 5 *and* 6** (#19). Decided by running the whole gate against each:
  green on both. ioredis 6 defaults `replyMapping: 'legacy'` — the same
  flat-array shape everything is written against — so the peer range is
  `^5.4.0 || ^6.0.0`, dev tracks 6, and a dedicated CI job pins 5. The only
  incompatibility was ioredis 6's constructor typing versus
  `exactOptionalPropertyTypes`, handled in one place in `connection.ts`.
- **No idle PING** (#20). The argument that settled it: a consumer's connection
  is parked in `XREADGROUP … BLOCK`, so a PING on that socket queues *behind* the
  blocking read and cannot probe anything the read is not already waiting on.
  Keepalive plus `retryStrategy` plus `healthy()` covers the intent.

**One test I got wrong first.** `maxlen` is `MAXLEN ~`, which only trims at radix
node boundaries — 20 entries with a cap of 5 legitimately stays at 20. Both
behaviours are now asserted, since it is the kind of thing a user reports as a
bug.

### 2026-08-01 — M4: the consumer

The riskiest milestone, and it earned the label. 173 tests green on both ioredis
majors.

- **`consumer.ts`** — one `XREADGROUP … >` loop per (stream, group), on its own
  connection. NACK-on-error, strict decode as the poison signal, schema failure
  treated identically, `ensureGroup` with `BUSYGROUP` swallowed, and the
  `NOGROUP`-recreates-at-`"0"` rule.
- **`client.ts`** — `subscribe`, option validation, per-subscription activation
  (each consumer gets its own `duplicate()`d connection), and a `stop` that
  drains every consumer concurrently.
- **`timers.ts`** — an abortable `sleep`, and `finishesWithin`, which is
  explicit about *not* cancelling what it gave up on.

**The bug worth remembering (DECISIONS #22).** The overrun test failed on the
first run: `handlerDone` was `true` when it had to be `false`. The loop `await`s
each dispatch and `stop()` awaits the loop, so abandoning an overrunning handler
released nothing — shutdown waited for it anyway, and `drainTimeoutMs` did
nothing but log. Fixed with a per-run `abandoned` promise each dispatch races
against. Shutdown time in that test went from 1512ms to under 250ms. A design
this subtle would not have survived to M9 undetected, but it would have been much
more expensive to find there.

**`group` is now required on `subscribe` (DECISIONS #21)**, rather than defaulted
from the handler's name: a minifier renames functions, and a renamed group starts
at the tail, so the first minified deploy would silently skip the backlog.

**Error-handling symmetry has its own tests.** The invariant names two bug
classes, so both are driven with a fake client: a transient read error, a
`NOGROUP` whose *recovery* also fails (the error-inside-a-catch case that kills a
loop for good), and an ack that fails. All three must leave the loop delivering.

**A test-harness trap worth knowing.** The first fake client returned from
`xreadgroup` instantly, so the loop spun as fast as it could and `vi.fn()`
retained every call — the run died with a V8 heap OOM after 35s. Any fake for a
blocking read has to actually idle.

### 2026-08-01 — M5: the reclaimer

Retries, backoff, the retry stream and the DLQ. 204 tests green on both ioredis
majors. **xstreamq now does the thing it exists to do**: a failed message is
redelivered and, eventually, parked in a DLQ instead of lost.

- **`reclaimer.ts`** — the PEL scan with exclusive-range pagination, the backoff
  escalation, both atomic scripts driven through `defineCommand`, `onDlq`, and
  per-entry isolation so one unprocessable entry cannot stall everything behind
  it. `reclaimOnce` is public so tests drive a deterministic scan instead of
  waiting on an interval timer — the difference between a suite that runs in
  seconds and one that runs in minutes.
- **`client.ts`** — the retry options, the retry consumer on its own group, and
  two reclaimer configs per subscription: main → retry, and retry → itself. The
  second one re-queues the retry stream to *itself* rather than to a
  `.retry.retry`, which would fork the retry chain in two.
- **`effectiveIdleMs`** is exported and takes an injectable `random`, so the
  backoff maths is unit-tested with no Redis and no clock.

**The cap-then-jitter invariant now has a test that would actually catch a
regression**: 100 entries escalated well past the cap must produce >50 distinct
thresholds. Reverse the order and they all collapse onto the cap — a thundering
herd at precisely the moment jitter exists to prevent one.

**Retry tuning without `retryOnIdleMs` now throws (DECISIONS #23)** instead of
being silently ignored. Setting `maxRetries: 5` and a backoff curve while having
no reclaimer at all is a subscriber that believes it is covered and is not.

**One test I got wrong.** I asserted a `retry` outcome for an entry at `rc 3`
under `maxRetries: 2` — which correctly routes to the DLQ. The code was right;
the fixture was.

### 2026-08-03 — M6: the ops surface

Everything a human reaches for when something has gone wrong. 253 tests green.

- **`ops.ts`** (new, DECISIONS #24) — `pendingSummary`, `groupInfos`,
  `readMessages`, `compactStream`, `redriveOne` / `redriveAll`, `purgeOne` /
  `purgeAll`, as free functions over a client and an explicit key.
- **`client.ts`** — the public methods: `pending`, `lag`, `groups`, `depth`,
  `dlqLength`, `dlqMessages`, `redrive`, `redriveAll`, `purge`, `purgeAll`,
  `compact`, `compactRetry`, `registered`, `health`, `healthy`. Plus the
  `xstreamq:registry` write on activation, best-effort per H10.
- **`connection.ts`** — `isNoGroup` / `isBusyGroup` / `isNoSuchKey`, replacing
  three hand-rolled copies of the same `message.includes` check.
- **`replies.ts`** — `successorId`, in BigInt because a stream sequence is a
  64-bit counter and a floor one too high deletes an entry a group still needs.

**`compact` is the part with a real algorithm in it.** The floor is the oldest id
*any* group still needs: its oldest pending entry, or one past its
`last-delivered-id` when its PEL is empty. `XTRIM MINID`, exact, no `~` — an
approximate trim would keep entries the caller was told were gone. A stream with
no consumer groups is left completely alone, because there is nobody to define
"finished with" and deleting the lot is `purge`'s job.

**Two liveness bugs found reviewing M1–M5, fixed here because `healthy()` sits on
top of them (H11, H12).** `Consumer.alive` was `#running && #loop !== undefined`
and `Reclaimer.allAlive` was `#running || …` — both report *intent*, not fact, so
a loop that threw out of its own error handling reported as alive. Now each loop
marks its own exit in a `.finally`.

The second one the new test found by failing: the crash handler each loop
attaches at creation logs through the **user-supplied** logger seam, so a logger
that throws turned the one handler holding a dead loop's rejection into an
unhandled rejection — crashing the process on a failure xstreamq had already
contained. Both handlers now guard their own log call.

**Three things the API says out loud** (DECISIONS #25, #26, #27): the registry
stores JSON so a group named `b.c` cannot collide with a stream named `a.b`;
`pending`/`lag` throw for a missing group while `depth` reports zeroes, because
one pair is about existence and the other about numbers; and `healthy()` stays a
boolean so a readiness probe cannot accidentally test an always-truthy object,
with `health()` carrying the breakdown.

`redriveAll` pages with an **exclusive** cursor, which is what makes it
terminate: a redriven entry is deleted but a poison one is deliberately left in
place, so a scan restarting from `-` would hand back the same unredrivable entry
forever.

### 2026-08-03 — M7: dedupe

Opt-in idempotency markers. 270 tests green. **M2–M7 is the library proper, and
it is now complete** — what is left is the CLI and packaging.

- **`consumer.ts`** — the check before the handler and the marker after it,
  `SET … PX` on the consumer's own connection. `DedupeOptions` carries the prefix
  and the TTL; the consumer never derives a key itself.
- **`client.ts`** — `dedupeTtlMs`, its validation, and the shared-prefix wiring.
- **`reclaimer.ts`** — `retryWindowMs`, the bound a TTL has to clear.

**The ordering is the entire design** (DECISIONS #28, H13): after the handler, so
a crash mid-handler cannot have the redelivery skip work that never happened;
before the ack, because the gap between them is the only window dedupe actually
closes. It is not a lock, and the option's own docs say so — two copies in flight
at once both run, since neither has finished to write a marker.

**Markers key on the base group**, so a subscription's main and retry consumers —
different groups, different streams — share one namespace and `dedupId`
(`oid ?? id`) matches across the hop. That sharing is the point: the redelivery
most worth catching is a message handled on the main stream arriving again via
retry.

**`dedupeTtlMs` below the retry window warns at registration** (#29). DECISIONS #4
named the footgun and every input is already on the subscription, so
`retryWindowMs` computes it: every attempt's escalated threshold, jitter at
maximum, one scan interval each. `maxRetries: null` is infinite and gets its own
message rather than an impossible demand.

**A test I wrote against the wrong model.** The first version of the
ack-that-never-landed test used `XCLAIM` to hand a pending entry to a second
consumer, and timed out: the loops read with `>`, which never returns a PEL
entry. Every redelivery in xstreamq is a *new* entry stamped with `oid`, which the
reclaimer's Lua produces. The rewritten tests write that stamped copy, and the
contrast is the assertion worth having — the same redelivery runs the handler
twice with dedupe off and once with it on.

### 2026-08-03 — `rc` parity between the codec and the Lua

The last correctness item from the M1–M5 review, closed before the CLI lands on
top of it (DECISIONS #30). 282 tests green.

`rc` is now **a non-negative integer string, or 0**, on both sides. The codec's
pattern loses its `-?`; `reclaim.lua` gets a `parse_rc` on
`string.match(raw, '^%d+$')` in place of a bare `tonumber`.

The bug was that junk which *failed* to parse was repaired and junk which
*parsed* was trusted. `"-5"` is a valid integer, so it went through untouched —
and then `rc + 1` climbs from below zero, never crosses `maxRetries`, and the
message retries forever instead of dead-lettering. `maxRetries` silently stopped
applying, with nothing in the logs to connect the two.

**Matching the pattern rather than clamping the number is the whole point.**
`tonumber` also accepts `" 3"`, `"0x10"` and `"1e3"`, every one of which the
codec turns into 0, so a clamp would have fixed the negative and left three more
disagreements behind. Lua's `%d` is `[0-9]`, the same class as JS's `\d`, so the
two now accept precisely the same strings — and both sides have a test naming all
six cases.

**The tests were checked against the old behaviour rather than assumed.**
Weakening `parse_rc` back to `tonumber` fails all seven of the new integration
tests, which is the only way to know a regression guard actually guards
something.

### 2026-08-03 — M8: the CLI

`xstreamq` as an executable. 315 tests green, and the package still has **zero
runtime dependencies**.

- **`cli.ts`** — `run(argv, io)` returning an exit code: `ls`, `depth`,
  `pending`, `peek`, `compact`, `health`, and `dlq ls|redrive|purge`, with
  `--json`, `--url`, `--registry`, `--count`, `--limit` and `--yes`.
- **`bin.ts`** — the shebang wrapper: real streams, a real prompt,
  `process.exitCode`.
- **`version.ts`** — one string, so the CLI can print it without importing the
  whole public surface, with a test that fails if it drifts from `package.json`.
- **`package.json` / `tsdown.config.ts`** — the `bin` entry, and a second
  ESM-only build for it.

**No argument-parsing library after all** (DECISIONS #31). `node:util`'s
`parseArgs` has been there since 18.3 and the engines floor is Node 20, so the
one-small-library budget #12 set aside goes unspent. "Zero runtime dependencies"
now covers the CLI too.

**`run` returns a code and takes its I/O** (#32), which is what makes the
confirmation prompt testable — a purge that asks before destroying dead letters
has to be provably askable, and that is hard to assert about a spawned process.
Three exit codes, and the distinction matters in a script: 0 ok, 1 ran and
failed, 2 never valid. `health` exits 1 when unhealthy, so a container
healthcheck can call it directly.

**Only `purge` confirms** (#33). It is the one command that destroys a dead
letter and there is no undo; `--yes` is the script escape hatch, and a non-TTY
declines rather than assuming yes. `redrive` does not confirm — it moves messages
rather than destroying them, and an entry it cannot redrive is left in place and
named. Library warnings are routed to stderr so `--json` on stdout stays
parseable.

**A CLI smoke test found test pollution, not a product bug.** Running
`xstreamq ls` against the dev Redis by hand printed 295 registered pairs: the
registry is a fixed key with no TTL that every `subscribe` writes to, and it was
the one key no test cleaned up. Now cleared once in a vitest `globalSetup`
teardown — a whole-run concern rather than five `afterAll`s. Nothing about the
suite's outcomes changed; it was going to make the first `ls` assertion someone
wrote flaky, and it made the CLI look broken when it was not.

### 2026-08-03 — Pre-publish review: typed bodies, and the untested invariants

A full review of M1–M8 before M9 locks the API under semver. 347 tests green.
Two API fixes and seven behaviours that were documented but never tested.

**Typed bodies did not type** (DECISIONS #34). The headline feature's runtime
half worked from M2; the type half never did. `subscribe` handed back
`Message<unknown>` however precise the validator was, and `publish` accepted a
body its schema would reject. The README's own example was a compile error for
six milestones. `subscribe` and `publish` are now overloaded on the schema, with
`InferBody` / `InferPublishBody` inferring through the spec's own helpers —
types-only, no runtime change, and exactly the kind of thing that stops being
free the moment 0.1.0 is on npm.

**`Handler` now returns `void | Promise<unknown>`** (#35, amending #6). Found by
putting the README's examples on the build path: `async (msg) => doTheThing(msg.body)`
did not compile, because TypeScript's value-for-`void` rule does not reach inside
a `Promise`. Widening only accepts more, so nothing breaks.

**Type-level tests, run by the existing `typecheck` step.** `tests/types/*.ts`
assert inference by assignment and assert the failures with `@ts-expect-error`,
which fails the build if an error stops happening. `readme-examples.ts` compiles
the README's snippets, so the docs cannot promise an API that does not exist —
which is precisely how the typed-bodies gap survived.

**Seven documented behaviours that had no test.** Coverage was 91.8% overall but
the holes sat on the things the docs call load-bearing:

- retry tuning without `retryOnIdleMs` throwing (#23, "the sharpest default in
  the library") — and every bound alongside it
- `healthy()` reporting an unreachable Redis — a readiness probe was only ever
  tested returning true
- the registry write swallowing Redis errors *only*, and propagating a
  programmer error (H10)
- the reclaimer's NOGROUP recovery, including the recovery itself failing
- the `'gone'` outcome — the only path in the library that loses a message
- `#readEntry`'s best-effort fallback
- one bad entry not aborting a scan (a DESIGN invariant)

client.ts went 90 → 97% (branches 89 → 98), reclaimer.ts 84 → 93.

**One of the new tests passed for the wrong reason first.** Three reclaimer
recovery tests were driving a `Reclaimer` with no config registered — `start()`
iterates the configs, so nothing ran and the BUSYGROUP test asserted an empty
error list against a loop that never existed. `runBriefly` now asserts
`loopCount > 0` before waiting, so a forgotten `add` fails loudly instead of
passing vacuously.

### 2026-08-03 — M9 groundwork: packaging

Everything for the release except the publish itself. 347 tests green, and the
tarball now has its own gate.

- **`LICENSE`** — MIT, which `package.json`, the README and `files` had all been
  claiming while the file did not exist.
- **`tsdown.config.ts`** — the ESM build carries both entries so rolldown can
  code-split what they share (DECISIONS #36). `dist/bin.js` was 91kB of inlined
  library; it is 11.6kB. **75kB packed, down from 97kB; 242kB unpacked, down
  from 316kB.**
- **`scripts/smoke-package.mjs`** + `prepublishOnly` (#37) — pack, extract, and
  use the result the three ways a consumer can. Wired into CI on every supported
  Node.
- **README** — status banner rewritten for a shipped package, the CLI's `npx`
  usage documented, and the no-runtime-dependencies claim stated where install
  is.

**The one that would have shipped broken.** Moving the CJS build to its own
config dropped `dist/index.d.cts` — the file the `require` branch of `exports`
points at — so every CJS consumer would have resolved types to nothing. The
build was green, the suite was green, and `npm pack` listed a plausible-looking
set of files. The smoke test's "every path the manifest promises exists" check is
there because of it.

**Both open questions closed** (Rocky): the version stays **0.1.0** —
feature-complete, but 0.x while the API settles in real use — and the Agent Skill
is dropped for now. Load tests are parked, with a note that the version worth
writing is the multi-process competing-consumers test, not a throughput suite.

**Left to do:** create the GitHub repo (`git remote` is still empty while
`repository` and `homepage` already point at it) and `npm publish`. The name is
still free on the registry, re-checked today.

### 2026-08-03 — M9: published 🎉

**`xstreamq@0.1.0` is on npm.** The finish line set in DECISIONS #15, reached.

```
xstreamq@0.1.0 | MIT | deps: none | versions: 1
unpacked 251.2 kB · bin: xstreamq
https://github.com/rocky-jaiswal/xstreamq-ts
```

Verified from the registry rather than from a local tarball: a fresh `npm init`,
`npm install xstreamq ioredis`, then subscribe → publish → consume round trip on
Node, plus `npx xstreamq depth` reading the same queue back. ESM and CJS both
resolve, and `deps: none` is on the package page.

`prepublishOnly` did its job — check, build, and the tarball smoke test all ran
before anything uploaded.

**What the project is at 1.0-minus-the-number:** publish and consume with
at-least-once delivery, a visibility timeout, retries with exponential backoff
and jitter, a dead-letter queue that is never trimmed, atomic redrive and purge,
opt-in dedupe, typed bodies inferred from any Standard Schema, an ops surface and
CLI, and a health probe that notices a dead background loop. 359 tests on Node
20/22/24 against a real Redis, on both ioredis majors. Zero runtime dependencies.

**The habit that paid for itself.** Nearly every expensive bug in this log was
found by making a document executable rather than by reading code: the README's
`maxRetries: -1` (compile the examples), typed bodies never actually typing
(probe the types), the missing `.d.cts` (smoke the tarball), CI running without
AOF (assert the harness), a reclaimer test passing with no config registered
(assert the loop exists). Docs that cannot lie are worth more than docs that are
merely correct today.

**Next**, whenever there is appetite: the parked multi-process
competing-consumers test, and the v2 items already scoped in DESIGN — a mountable
web dashboard, and scheduled/delayed delivery via a timestamp-scored ZSET.
