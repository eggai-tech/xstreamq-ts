# PROGRESS

Shipped-milestone log. Newest last. Detail moves here out of
[plan-features/PLAN.md](../plan-features/PLAN.md) as milestones close, so PLAN
stays short.

---

### 2026-08-01 — Repo opened, docs written

`~/Workspace/01-node/donkeyq-ts` created. No code yet. Wrote the design set:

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
npm name `donkeyq` and keep the repo `donkeyq-ts` (#14), the all-milliseconds
option naming (#4), and — the scope change — **publish donkeyq on its own terms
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

- **`package.json`** — now `donkeyq` 0.1.0, `type: module`, conditional exports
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
  `DONKEYQ_TEST_REDIS_URL` (default `redis://localhost:6399`) and the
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
- **`errors.ts`** — `DonkeyQError` and, under it, `EncodeError`, `DecodeError`,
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
- **`client.ts`** — `DonkeyQ` with `start` / `stop` / `publish` / `streamLength`
  / `peek`. `publish` composes its two fallible steps (validate, encode) with
  `pipeAsync`. Consumers, subscriptions and the registry write are M4/M6.
- **`logger.ts`** — four levels, silent by default, with a `consoleLogger` for
  when you want output.

**The public API throws; the inside works in Results.** A public method rejects
with a `DonkeyQError` rather than returning a Result, because that is what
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
