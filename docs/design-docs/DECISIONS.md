# DECISIONS

Settled calls, with the reasoning. Append; don't rewrite history. Anything still
open lives in [plan-features/PLAN.md](../plan-features/PLAN.md), not here.

---

### 1. A TypeScript library, not a second runtime — 2026-08-01

people-pro's M10 (notifications) needs a queue. The two options were running a
queue worker in another language alongside it, or building one in TypeScript.

TypeScript, for two reasons. people-pro stays single-language — no second
runtime, toolchain, or container in the dev loop and on the demo box. And a
library built here is personal work that can be published and evolved freely.

### 2. `ioredis`, not `node-redis` — 2026-08-01

`ioredis`'s `defineCommand` registers a Lua script as a first-class command with
EVALSHA and an EVAL fallback on NOSCRIPT — exactly the primitive the atomic
reclaim and redrive scripts need. Its replies come back as flat arrays, the same
shape the Lua returns, so the reclaimer reads what Redis actually sent instead of
a re-shaped object. That matters when the code being written is subtle
correctness code.

`node-redis` v5 has better types and typed RESP3 replies, but its reply objects
add a translation layer exactly where we least want invention.

Consequence to live with: `ioredis` is single-socket, so per-loop connections are
mandatory, not an optimisation — see [DESIGN](DESIGN.md#1-one-connection-per-blocking-loop).

### 3. `ioredis` is a peer dependency, and an existing client can be passed in — 2026-08-01

Most consumers of this package already have an `ioredis` client. Making it a peer
avoids a duplicated copy and version skew, and lets `new XStreamQ({ redis })`
accept a pre-configured client (TLS, sentinel, whatever the app already solved).

When a client is passed in, xstreamq still `duplicate()`s it for each blocking
loop — the head-of-line rule is not negotiable — and it does **not** close a
client it did not create.

### 4. All durations are milliseconds, and every option name says so — 2026-08-01

Mixing units across a queue's options is a live footgun: `dedupeTtl` must exceed
the whole retry window, and if one is expressed in seconds and the other in
milliseconds the user is doing unit arithmetic to reason about the one setting
the docs warn hardest about.

Every duration is ms and every name ends in `Ms`: `retryOnIdleMs`,
`reclaimIntervalMs`, `dedupeTtlMs`, `drainTimeoutMs`, `backoffMaxMs`, `blockMs`.

Options are camelCase throughout.

### 5. No decorator API — 2026-08-01

TS decorators are still awkward — config-gated, method-oriented, poorly suited to
free functions — so the API is a single method: `dq.subscribe(stream, handler, opts)`.

`subscribe` handles both registration and live activation, so there is no
"you can't subscribe on a started queue" error case to document.

### 6. Handlers are just `(msg, ctx) => void | Promise<void>` — 2026-08-01

No async detection, no partial unwrapping — `await` handles both sync and async
handlers correctly. `ctx` carries the `AbortSignal` from #7.

> **Amended by #35 (2026-08-03):** the return type is `void | Promise<unknown>`.
> The value is still ignored; `Promise<void>` merely rejected the idiomatic
> `async (msg) => doTheThing(msg.body)`.

### 7. Handlers get an `AbortSignal`; drain cannot force-cancel — 2026-08-01

JavaScript cannot cancel a promise, so a handler that overruns `drainTimeoutMs`
runs to completion, orphaned, while shutdown proceeds.

Rather than pretend otherwise, `drainTimeoutMs` aborts a signal passed to the
handler. A cooperative handler stops promptly; one that ignores the signal
degrades to "keeps running". At-least-once is unaffected either way — the message
stays in the PEL and is redelivered.

The README must state this plainly. It is the sharpest limitation in the library,
and a user with a long-running handler needs to know before their first rolling
deploy — not after.

### 8. Lua stays in `.lua` files, with a codegen step — 2026-08-01

The scripts are the correctness core, so they stay real `.lua` files — reviewable
on their own terms, with syntax highlighting and clean diffs. Runtime `fs` reads
are fragile under bundling and dual publish, so a build step generates
`src/lua.generated.ts` string constants.

The generated file is committed (so a fresh clone typechecks without a build) and
CI verifies it is in sync with the `.lua` sources.

### 9. Typed bodies via Standard Schema, plus the `dump`/`load` escape hatch — 2026-08-01

`@standard-schema/spec` is types-only, so Zod, Valibot and ArkType all work with
zero runtime dependency, and people-pro is already on Zod 4.

A `dump`/`load` adapter pair is kept for anything that isn't Standard Schema.
Poison semantics: a body that fails validation on consume is left unacked for the
reclaimer to route to the DLQ.

### 10. Vitest on Node — 2026-08-01

The package ships to Node users, so the suite must exercise the runtime it
targets. This library lives entirely in the territory where Bun and Node differ —
socket teardown, timers, unhandled rejections, shutdown ordering — so testing
only on Bun would validate the wrong runtime.

Bun stays the package manager and dev driver (consistent with people-pro's
"Bun toolchain, Node-compatible code" rule). Integration tests need a real Redis
and skip when it is unreachable.

### 11. The whole v1 scope ships before publishing — 2026-08-01

Including dedupe, `compact`, redrive/purge, inspection, schemas and the ops CLI.
The hard design work is done, and a partial queue library is a package nobody
adopts. Scope is closed there — the web dashboard and scheduled delivery are v2.

### 12. Single package, CLI included — 2026-08-01

npm has no clean way to split optional feature sets across install targets, and
there is nothing here worth splitting: schemas cost nothing (types-only, #9). The
CLI ships in the same package behind a `bin` entry, with its argument parsing
kept to one zero-dependency library so "tiny" survives.

### 13. ESM + CJS dual publish, Node ≥ 20 — 2026-08-01

A queue library gets embedded in whatever the user already has, which in 2026
still includes plenty of CJS. Dual publish via `tsdown`/`tsup`. Node 20 is the
floor (`AbortSignal.timeout`, stable `node:test`-era baseline).

### 14. Published to npm as `xstreamq`; repo stays `xstreamq-ts` — 2026-08-01

Verified free on the registry, 2026-08-01. **Confirmed by Rocky the same day.**

The directory and GitHub repo are `xstreamq-ts`, which says at a glance what the
implementation is. The published package and the import name are `xstreamq`. The
class stays `XStreamQ`.

`package.json` was scaffolded by `npm init` and still says `xstreamq-ts` /
`type: commonjs` / `main: index.js` — all three change in M1.

### 15. xstreamq ships standalone; people-pro is not in scope — 2026-08-01

The work was *motivated* by people-pro's M10 notifications queue, but the goal is
now a published library on its own terms. No feature is justified by "people-pro
needs it", and no milestone here is blocked on that repo.

Practically: the target is M9 (publish to npm), and the scope in #11 is the whole
spec. Wiring xstreamq into people-pro becomes a task in *people-pro's* plan, after
this ships.

This also means **these docs are the only handoff.** The work happens in a
different project directory from the one where xstreamq was first discussed, so
nothing carries over implicitly. Anything load-bearing gets written down here.

### 16. Result at the seams; plain sequential code inside the loops — 2026-08-01

**Confirmed by Rocky.** Fallible functions return `Result<T, E>` (`src/result.ts`)
and orchestration composes them with `pipe` / `pipeAsync`, which short-circuit on
the first error. That covers `envelope.ts`, `schema.ts`, `client.ts` and the ops
surface.

`consumer.ts` and `reclaimer.ts` are the exception. In those two files the
control flow *is* the correctness argument — which awaits may fail, what is
acked, what is deliberately left un-acked — and threading it through a pipeline
hides the one thing a reader has to check. They stay plain sequential code.

The split is along a real line: seams describe *what*, loops describe *when*.

### 17. The Standard Schema interface is vendored, not depended on — 2026-08-01

**Confirmed by Rocky.** The ~40-line spec interface lives in `src/schema.ts`. The
spec is types-only and explicitly permits copying, so vendoring keeps
"zero runtime dependencies" literally true — part of the pitch — and the shape is
frozen by the spec, so there is nothing to drift towards.

`@standard-schema/spec` stays a devDependency only if a test ever needs to prove
assignability against the real thing; nothing ships referencing it.

### 18. Nothing in a public module may be exported as `then` — 2026-08-01

A module that exports `then` makes its own namespace object a thenable, so
`await import('xstreamq')` invokes it as `then(resolve, reject)` and the import
**never settles**. Found the hard way in M2: the Result helper was called `then`,
and every importer — including the test runner — hung with no error.

It is renamed `andThen`, and `tests/unit/result.test.ts` asserts that each public
module resolves when awaited. The failure mode is a silent hang with no stack, so
it is worth a permanent test rather than a comment.

### 19. Support ioredis 5 **and** 6 — 2026-08-01

Peer range `^5.4.0 || ^6.0.0`; dev and the default CI matrix run 6 (it is
`latest`, and its `engines` floor is Node 20, the same as ours), with a dedicated
CI job pinning 5.

Settled empirically rather than from the changelog: the whole check gate — lint,
types, and the full suite against a real Redis — is green on both. The one thing
that mattered is that **ioredis 6 defaults `replyMapping: 'legacy'`**, the same
flat-array reply shape the reclaimer and codec are written against. That default
changing is the real risk, so the compat job exists to catch it, and the
integration test asserting the raw `['b', …, 'rc', …]` field array is what would
fail.

The only incompatibility was typing: ioredis 6's constructor overloads declare
several options as non-`undefined` while `RedisOptions` declares them optional,
which `exactOptionalPropertyTypes` rejects. `connection.ts` names the one
constructor signature xstreamq uses and asserts it there, in one place.

### 20. No idle health-check PING — 2026-08-01

TCP keepalive plus ioredis's auto-reconnect covers the intent, and an explicit
idle-PING loop would not work where it is most wanted.

A consumer's connection is parked in `XREADGROUP … BLOCK` almost all of the time.
A PING issued on that connection queues *behind* the blocking read on the same
socket, so it cannot probe anything the read is not already waiting on — the
health check would only ever confirm what the read is about to discover. On the
main connection, a PING would work but adds nothing beyond keepalive.

So: `keepAlive: 30_000` on every TCP client (from the one factory, so it cannot
be bypassed), reconnection left to ioredis's `retryStrategy`, and `healthy()` as
the explicit liveness probe for readiness checks. The difference from a pooled
client that PINGs before a command is documented rather than emulated.

`commandTimeout` stays unset by default and is warned about when a caller sets it
at or below a blocking read's duration — that combination makes a *healthy* idle
queue error on every read, which looks exactly like an outage.

### 21. `group` is required on `subscribe` — 2026-08-01

No defaulting it from the handler's function name. A minifier renames functions,
so the same code would use one group in development and another in a production
build — and because a new group is created at the tail (`startFrom: '$'`), the
first deploy after enabling minification would silently skip every message
already in the stream, with nothing in the logs to say why.

It is one required string against a class of bug that is invisible until it costs
you messages.

### 22. Shutdown must not wait on a handler it has abandoned — 2026-08-01

Found by a test, and it is subtle enough to write down.

The consume loop `await`s each dispatch. So when the drain timeout expires and
`stop()` decides to leave an overrunning handler running, the loop is *still*
awaiting that same promise — and `stop()` awaits the loop. The result is that
shutdown waits for the full handler anyway, exactly the behaviour `drainTimeoutMs`
exists to prevent. The abort fires, the log says "continuing shutdown", and
nothing continues.

The fix is one promise per consumer run, resolved when the drain gives up. Each
dispatch is awaited as `Promise.race([dispatch, abandoned])`, so abandoning a
handler releases the loop immediately. The orphaned dispatch keeps its own
`.catch` so it cannot surface later as an unhandled rejection.

The general rule: **anything shutdown has decided to stop waiting for must be
released everywhere it is awaited, not just where the decision was made.**

### 23. Retry tuning without `retryOnIdleMs` is an error, not a no-op — 2026-08-01

`maxRetries`, `reclaimIntervalMs`, `backoff*` and `onDlq` all throw when
`retryOnIdleMs` is absent, rather than being quietly ignored.

Retries being opt-in is the sharpest default in the library: with no
`retryOnIdleMs` there is no reclaimer at all, and a failed delivery parks in the
PEL forever. The failure mode this prevents is a subscriber that has carefully
set `maxRetries: 5` and a backoff curve, believes it is covered, and in fact has
no retries whatsoever. Every one of those options is evidence the user *wanted*
retries, so the honest response is to say the switch is off, at registration,
rather than at 3am.

`maxRetries: null` remains the explicit way to say "retry forever, no DLQ" — an
intent, not an omission.

### 24. The ops algorithms live in `ops.ts`, not on `XStreamQ` — 2026-08-03

A deliberate deviation from the module layout in
[DESIGN](DESIGN.md#6-module-layout), which put inspection and ops in
`client.ts`.

Two of them are real algorithms rather than one-line delegations: `compactStream`
computes a safe floor across every consumer group, and `redriveAll` pages over a
stream that shrinks underneath it. Both are worth testing against a client rather
than a whole started queue, and neither has anything to do with lifecycle.

So `ops.ts` holds the logic as free functions over a `ScriptedRedis`, and
`XStreamQ` keeps the public methods as thin delegations that apply `keys.*` first.
Every function in `ops.ts` takes an explicit **key**, never a user-facing stream
name — key derivation stays in `keys.ts`, so no second naming scheme can grow in
there.

### 25. The registry stores JSON members, not delimited strings — 2026-08-03

`xstreamq:registry` is a set of `{"stream":"orders","group":"svc"}`.

Both halves are user-chosen strings, so any delimiter collides: a group `b.c` on
stream `a` is indistinguishable from a group `c` on stream `a.b`. JSON also reads
clearly under `SMEMBERS` and is self-describing for the v2 dashboard, which is
the entire reason the set exists.

Set membership is exact-string, so the field order in the encoder is load-bearing
— the same pair must always produce the same member or every restart would add a
duplicate row. One function writes it. `parseRegistryMember` **skips** anything it
does not recognise rather than throwing: the set is shared and long-lived, and a
row from some future version must not make the whole listing unreadable.

### 26. Ops inspection is strict; the depth report is lenient — 2026-08-03

`pending()` and `lag()` **throw** when the group does not exist. For an ops
caller, "this group was never created" and "this group has nothing in flight" are
opposite answers, and reporting `0` for both is how a subscriber that never
started gets read as a healthy one.

`depth()` is the exception and is deliberately lenient: it reports across the
main, retry and DLQ streams at once, and a subscription that has simply never
failed has no retry stream and no DLQ. A depth report that threw for the healthy
case would be useless.

So: the primitives tell you the truth about existence, the summary tells you the
numbers. The CLI (M8) uses the summary; anything asserting a subscriber is
present uses the primitives.

### 27. `healthy()` returns a boolean; `health()` returns the report — 2026-08-03

Two methods rather than one, because the name has to read correctly at the call
site. A readiness probe wants `if (!(await dq.healthy())) res.status(503)`, and a
method named `healthy` that resolved to an always-truthy object would be a
booby trap. The CLI and a human debugging want the breakdown, which is `health()`.

`healthy()` is one line over `health()`.

### 28. Dedupe narrows duplicates; it is not a lock, and we say so — 2026-08-03

The marker is written **after the handler returns and before the ack**, and both
halves of that are load-bearing (IMPLEMENTATION H13). Writing it first would make
it a claim, and a crash mid-handler would then have the redelivery skip work that
never happened — silent loss. Writing it after the ack would leave the one window
that actually matters wide open.

What it therefore *is*: cover for the gap at-least-once opens by design — a
handler that completed but whose ack never landed, which the reclaimer will
retry in good faith.

What it is **not**: mutual exclusion. Two copies of one message in flight at the
same time both run, because neither has finished to write a marker. Making it a
lock would mean claiming before the handler, which is the silent-loss design
above. So the honest framing goes in the option's own docs, exactly like the
`AbortSignal` limitation (#7): handlers still have to be idempotent, and dedupe
is what stops the *common* redelivery from being a second charge to someone's
card.

Consequences that follow from "it is an optimisation": a failed marker write logs
and acks anyway (refusing to ack would manufacture a certain duplicate to avoid a
possible one), and a failed marker *check* processes the message (skipping on a
Redis hiccup would drop work).

### 29. A too-short `dedupeTtlMs` warns at registration — 2026-08-03

DECISIONS #4 named this footgun — "`dedupeTtl` must exceed the whole retry
window" — and everything needed to check it is already on the subscription, so
`retryWindowMs` computes the bound and `subscribe` warns.

A warning, not an error, unlike the retry-tuning check in #23. There the options
were entirely void; here they work, just not for the late redeliveries. And
`maxRetries: null` has an infinite window, so a hard check would make "dedupe
plus unlimited retries" unconfigurable — a legitimate setup that simply cannot be
covered past the TTL. It gets its own warning saying that in as many words.

The window is deliberately an over-estimate: every attempt's escalated threshold,
jitter taken at maximum, plus one scan interval each. Warning slightly early
beats missing the case it exists for.

### 30. `rc` is a non-negative integer string, or it is 0 — 2026-08-03

**Confirmed by Rocky.** Found reviewing M1–M5; fixed as a joint
`envelope.ts` + `reclaimer.ts` + `reclaim.lua` change, as the open-contract
invariant requires.

The envelope already defaulted unusable `rc` values to 0 — missing, empty,
non-numeric, fractional. But `"-5"` is a *valid* integer, so it passed straight
through both the codec's `/^-?\d+$/` and the Lua's `tonumber`. Junk that failed to
parse was repaired; junk that parsed was trusted.

The cost is a lost message. `rc + 1` climbing from below zero never crosses
`maxRetries`, so the entry retries forever and is never dead-lettered —
`maxRetries` silently stops applying to it, with nothing in the logs to say why.

So the rule is finished rather than patched: **`rc` is a non-negative integer
string, or it is nothing.** The codec's pattern loses its `-?`, and the Lua gets a
`parse_rc` built on `string.match(raw, '^%d+$')` instead of a bare `tonumber`.

Matching the *pattern* rather than clamping the *number* is what buys exact
parity, and that is the point of the change. `tonumber` also accepts whitespace
padding, hex and exponent notation, all of which the codec turns into 0 — so a
clamp alone would have left three more disagreements in place. Lua's `%d` is
`[0-9]`, the same class as JS's `\d`, so the two now accept precisely the same
strings. Both sides have a test naming all of them.

### 31. The CLI parses arguments with `node:util`, not a library — 2026-08-03

DECISIONS #12 budgeted for "one zero-dependency argument parser". It turns out
none is needed: `parseArgs` has been in `node:util` since 18.3, and the engines
floor is already Node 20.

So the package ships with **zero runtime dependencies including the CLI**, which
is stronger than the claim #17 was protecting and costs nothing to keep. The
budget in #12 goes unspent rather than being spent because it was there.

`parseArgs` handles what this CLI actually needs — string and boolean flags, and
positionals — and throws on an unknown flag, which is exactly the usage error we
want to report anyway.

### 32. `run()` returns an exit code; `bin.ts` does the exiting — 2026-08-03

`cli.ts` exports `run(argv, io)`, which never calls `process.exit`, never touches
`process.stdout` directly, and never throws. `bin.ts` is the shebang wrapper
that supplies the real streams, a real `readline` prompt, and `process.exitCode`.

The split is what makes the CLI testable in-process: every command, including the
confirmation prompt on a purge, is driven from a normal test with a fake `io` —
no subprocess, no terminal, no output parsing. The prompt is the reason it
matters. A purge that asks before destroying dead letters has to be provably
askable, and that is not a thing you can assert about a spawned process without a
lot of machinery.

Three exit codes, and the distinction is load-bearing for scripts: **0** ok,
**1** ran and failed, **2** never valid. `health` returns 1 when unhealthy, so a
container healthcheck can use it directly.

### 33. The CLI asks before a purge, and warnings go to stderr — 2026-08-03

Two rules that follow from the DLQ being sacred and from `--json` being worth
having.

**`dlq purge` confirms.** It is the only command in the library that destroys a
dead letter, there is no undo, and the DLQ is never trimmed — so what is in there
is everything that ever failed past its retries. `--yes` skips the prompt for
scripts. A non-TTY declines rather than assuming yes, and says which flag to
pass: a purge in CI with nobody to answer must not default to deleting.

`dlq redrive` does **not** confirm. It moves messages back to the source rather
than destroying them, and a poison entry it cannot redrive is left in place and
named in the output rather than being reported as done.

**Warnings go to stderr.** The library's logger is wired to stderr at warn and
error, so `--json` output on stdout stays parseable no matter what the library
has to say while a command runs.

### 34. Schema types flow into the handler and into publish — 2026-08-03

**Confirmed by Rocky.** Found in the pre-publish review, and it is the reason to
do a review before publishing rather than after.

"Typed bodies via Standard Schema" is in DESIGN §5, DECISIONS #9 and the README.
The *runtime* half worked from M2. The *type* half did not: `SubscribeOptions.schema`
was `SchemaSpec<unknown>`, so `subscribe` handed back `Message<unknown>` however
precise the validator was. A user had to annotate `subscribe<Order>(…)` by hand,
with nothing checking the annotation against the schema — and `publish` accepted
a body the schema would reject at run time. The README's own example,
`msg.body.id` under `schema: Order`, was a compile error for the whole of M2–M8.

`subscribe` and `publish` are now overloaded on the schema, with `InferBody` /
`InferPublishBody` in `schema.ts` doing the inference through the spec's own
`InferOutput` / `InferInput`. Two overloads each: one where a schema is present
and drives the type, one where it is absent and the caller may still name the
type themselves.

Input and output are inferred separately on purpose. A validator may transform —
defaults, coercion — so what `publish` accepts is not what a handler receives.

**Types-only; no runtime change.** Which is exactly why it had to happen before
0.1.0: nothing about the behaviour moves, but the signatures are locked by semver
the moment the package is published.

Two things fell out of it. `schema` on both option types is now explicitly
`SchemaSpec | undefined`, because `exactOptionalPropertyTypes` otherwise rejects
`{ ...base, schema: maybeUndefined }` — how a conditionally-set option actually
gets written. And the guard is a **type-level test**: `tests/types/*.ts` assert
inference by assignment and assert the failures with `@ts-expect-error`, which
fails the build if the error stops happening. `bun run typecheck` runs them; no
new tooling.

### 35. A handler's return value is ignored, and the type says so — 2026-08-03

`Handler` returns `void | Promise<unknown>`, not `void | Promise<void>` as
DECISIONS #6 first had it.

TypeScript lets a value-returning function stand in for a `void`-returning one,
but that rule does not reach inside a `Promise`. So `Promise<void>` rejected the
most natural way to write an async handler — `async (msg) => doTheThing(msg.body)` —
and forced a braced body whose only job is to discard a value nothing looks at.

Found by compiling the README's examples, which is now something the build does
(`tests/types/readme-examples.ts`). The snippet was idiomatic and correct-looking
and did not compile.

Widening only ever accepts more, so it breaks nothing. The semantics are
unchanged: the value is ignored, and **throwing** remains the only way a handler
reports failure.

### 36. The CLI shares the library's code, via code splitting — 2026-08-03

**Confirmed by Rocky.** The ESM build carries both entries — `src/index.ts` and
`src/bin.ts` — in one config, so rolldown emits the code they share as a chunk
both import.

Built separately, `dist/bin.js` inlined the entire library: the tarball shipped
81kB of `index.js` plus 91kB of `bin.js` that was mostly the same code again.
315kB unpacked for a library that is ~80kB. It is now 75kB packed, 242kB
unpacked, with `bin.js` at 11.6kB.

Splitting rather than making the CLI import the published package: a
self-referencing `xstreamq` specifier, a relative external, or a `dist/index.js`
marked external each behave differently across dev, test and dual publish, and
getting it wrong ships a `bin` that cannot find its own library. The bundler
already solves this and it needs no change to any source file.

Two consequences worth knowing. **CJS keeps its own config** — the `bin` is ESM
and nothing `require`s a CLI — and that config is what emits the `.d.cts` the
`require` branch of `exports` points at; dropping it silently leaves CJS
consumers with no types. And **`files` must stay `dist`, not a list of entries**:
chunk names are hashed and appear in no manifest field, so naming files
individually ships an entry without the chunk it imports.

### 37. `prepublishOnly` gates on a real tarball smoke test — 2026-08-03

`npm publish` ships whatever happens to be in `dist/`, which after any edit is a
stale build. `prepublishOnly` now runs the full check, a fresh build, and
`scripts/smoke-package.mjs`.

The smoke test is the part that earns its place. The suite runs against `src/`,
so everything between there and a consumer's `node_modules` — the `exports` map,
the `bin` entry, the dual ESM/CJS emit, the code-split chunks, the `files` list —
was exercised by nothing at all. That layer fails quietly and only on someone
else's machine.

So it packs, extracts, and uses the result the three ways a consumer can: import
it, require it, run its executable. Plus the invariants that packaging can break
without any of those failing — every path the manifest promises exists, `ioredis`
is imported and never inlined, every chunk an entry imports is in the tarball,
and the `bin` has a shebang.

Verified by breaking it: dropping `LICENSE`, and reducing `files` to a list of
entries, each fail the checks that name them. It runs in CI on every supported
Node, since that layer is exactly where a version difference shows up.
