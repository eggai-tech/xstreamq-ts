/**
 * The public `XStreamQ` client: connect, publish, inspect, lifecycle.
 *
 * ```ts
 * const dq = new XStreamQ({ url: 'redis://localhost:6379' });
 *
 * await dq.start();
 * await dq.publish('orders', { id: 1 });
 * await dq.stop();
 * ```
 *
 * **On errors.** Internally xstreamq works in Results (DECISIONS #16), but this is
 * the boundary: a public method rejects with an `XStreamQError` rather than handing
 * back a Result, because that is what `await` in a user's code expects. The
 * Result plumbing stays where it belongs — inside.
 */

import os from 'node:os';
import type { Redis, RedisOptions } from 'ioredis';

import { createClient, duplicateForLoop, registerScripts, type ScriptedRedis } from './connection.js';
import { Consumer, type DedupeOptions, type Handler } from './consumer.js';
import { decodeLenient, encode, type EnvelopeFields, type Message } from './envelope.js';
import { XStreamQError } from './errors.js';
import * as keys from './keys.js';
import { silentLogger, type Logger } from './logger.js';
import * as ops from './ops.js';
import { fieldsToObject, type RawEntry } from './replies.js';
import {
  DEFAULT_MAX_RETRIES,
  DEFAULT_RECLAIM_INTERVAL_MS,
  Reclaimer,
  retryWindowMs,
  type OnDlq,
  type ReclaimerConfig,
} from './reclaimer.js';
import { isErr, ok, pipeAsync, type Result } from './result.js';
import { resolveSchema, type InferBody, type InferPublishBody, type Schema, type SchemaSpec } from './schema.js';

export const DEFAULT_URL = 'redis://localhost:6379';

/**
 * Long enough for a normal handler to finish on a deploy, bounded so a stuck one
 * cannot hold shutdown open forever.
 */
export const DEFAULT_DRAIN_TIMEOUT_MS = 30_000;

/**
 * Stable for this process and unique across processes and hosts, so workers
 * sharing a group each claim a distinct consumer name — and so a distinct slice
 * of the PEL. The counter disambiguates two `XStreamQ` instances *inside* one
 * process, which would otherwise collide on hostname-pid and share one consumer
 * identity.
 */
let instanceCounter = 0;
const nextInstanceId = (): string => `${os.hostname()}-${process.pid}-${instanceCounter++}`;

export interface XStreamQOptions {
  /** Redis URL. Ignored when {@link XStreamQOptions.redis} is given. */
  url?: string;
  /**
   * An existing ioredis client to use instead of opening one.
   *
   * xstreamq still `duplicate()`s it for every blocking loop — the head-of-line
   * rule is not negotiable — and it does **not** close a client it did not
   * create.
   */
  redis?: Redis;
  /** ioredis options layered over xstreamq's resilient defaults. */
  redisOptions?: RedisOptions;
  /**
   * Approximate `MAXLEN ~` cap on retry streams. **Defaults to no trim.** A cap
   * can silently drop entries that are still mid-retry — pending in the retry
   * PEL but trimmed out of the retry log — which is at-least-once loss under a
   * retry backlog. DLQ streams are never capped regardless.
   */
  retryMaxLen?: number;
  /** The set recording every (stream, group), so ops can enumerate without SCAN. */
  registryKey?: string;
  logger?: Logger;
}

export interface PublishOptions {
  headers?: Record<string, unknown>;
  /**
   * Approximate `MAXLEN ~` cap on the producer stream. Unbounded by default.
   * `MAXLEN` trims the *oldest* entries by count whether or not they were
   * consumed, so set it above your peak consumer lag or not at all.
   */
  maxlen?: number;
  /**
   * Validate and serialise the body before it goes on the wire. Invalid input
   * fails here, at the call site, instead of becoming a poison message that a
   * consumer has to route to the DLQ.
   *
   * Passing one also **types** `body`: the compiler checks it against the schema
   * before the validator ever runs.
   *
   * Explicitly `| undefined` because `exactOptionalPropertyTypes` otherwise
   * rejects `{ ...base, schema: maybeUndefined }`, which is how options objects
   * actually get built.
   */
  schema?: SchemaSpec | undefined;
}

export interface SubscribeOptions {
  /**
   * The consumer group — **required**, and the unit everything else is keyed on.
   *
   * Deliberately not defaulted from the handler's name: a minifier renames
   * functions, which would silently change the group name on a production build
   * and hand the deploy a brand-new group starting at the tail (DECISIONS #21).
   */
  group: string;
  /** This worker's consumer name within the group. Defaults to a per-instance id. */
  consumer?: string;
  /** How long a read blocks before looping. Lower is not better — it just spins. */
  blockMs?: number;
  /** Entries per read. */
  count?: number;
  /**
   * Validate bodies on the way in; a body that fails is poison, not a crash.
   *
   * Passing one also **types** the handler's `msg.body`, inferred from the
   * schema itself, so the annotation cannot drift from the validator.
   */
  schema?: SchemaSpec | undefined;
  /**
   * `'$'` (tail, the default) or `'0'` (head).
   *
   * Only applies the **first time** the group is created. After that the group
   * durably resumes from its own position, so restarting a consumer never
   * re-reads acked messages regardless of this setting.
   */
  startFrom?: '$' | '0';

  /**
   * How long a delivery may sit un-acked before it is treated as failed and
   * retried — the visibility timeout.
   *
   * **Retries are opt-in, and this is the switch.** Leave it unset and there is
   * no reclaimer for this subscription at all: a failed delivery parks in the PEL
   * forever, neither lost nor retried. That is deliberate — no retry config, no
   * background cost — but it is the sharpest default in the library.
   */
  retryOnIdleMs?: number;
  /**
   * Attempts before a message goes to the DLQ. Defaults to 5.
   *
   * `null` means unlimited: the message is retried forever and **no DLQ is
   * created**. Only meaningful alongside `retryOnIdleMs`.
   */
  maxRetries?: number | null;
  /** How often the reclaimer scans the PEL. Defaults to 15s. */
  reclaimIntervalMs?: number;
  /** Each attempt waits `retryOnIdleMs * multiplier ** retryCount`. 1 = constant cadence. */
  backoffMultiplier?: number;
  /** Caps the backoff escalation. Jitter is applied on top of the cap, not under it. */
  backoffMaxMs?: number;
  /** `0..1`. Spreads a cohort that failed together so they do not all come due at once. */
  backoffJitter?: number;
  /** Called after a message lands in the DLQ. Throwing from it is logged, never fatal. */
  onDlq?: OnDlq;

  /**
   * How long to remember that a message was processed, so a redelivery of it is
   * acked instead of handled again. **Opt-in**; unset means no markers and no
   * extra round-trips.
   *
   * This narrows duplicate delivery, it does not remove it, and it is **not a
   * lock**. Two copies of one message in flight at the same time will both run:
   * neither has finished to write a marker yet. What it does close is the window
   * at-least-once opens by design — a handler that completed but whose ack never
   * landed, which the reclaimer will otherwise retry in good faith.
   *
   * **Set it longer than your whole retry window**, or the marker expires before
   * the last retry can be caught by it. xstreamq computes that window from your
   * retry settings and warns at registration if this is below it.
   *
   * Markers are shared between the main and retry consumers, keyed on
   * {@link Message.dedupId}, so a message handled on the main stream dedupes its
   * own retry-stream copy.
   */
  dedupeTtlMs?: number;
}

interface Subscription {
  stream: string;
  streamKey: string;
  group: string;
  handler: Handler;
  consumerName: string;
  blockMs: number;
  count: number;
  schema: Schema | undefined;
  startFrom: '$' | '0';
  /** `undefined` means retries are off, and so is the reclaimer. */
  retryOnIdleMs: number | undefined;
  retryStream: string | undefined;
  dlqStream: string | undefined;
  maxRetries: number | undefined;
  reclaimIntervalMs: number;
  backoffMultiplier: number;
  backoffMaxMs: number | undefined;
  backoffJitter: number;
  onDlq: OnDlq | undefined;
  /** `undefined` means dedupe is off for this subscription. */
  dedupe: DedupeOptions | undefined;
}

/** A queue's size from every angle that matters, in one round of calls. */
export interface QueueDepth {
  stream: string;
  group: string;
  /** Entries retained in the main stream (`XLEN`) — log length, not backlog. */
  length: number;
  /** Delivered but not yet acked on the main stream. */
  pending: number;
  /** Published but never delivered to this group. `null` when Redis cannot say. */
  lag: number | null;
  /** The retry stream: its log length, and how much of it is in flight. */
  retry: { length: number; pending: number };
  /** The DLQ. Never trimmed, so this only goes down when a human acts. */
  dlq: { length: number };
}

/** What `health()` found. */
export interface HealthReport {
  /** Every check passed. This is what `healthy()` returns. */
  healthy: boolean;
  /** Whether `start()` has been called and `stop()` has not. */
  running: boolean;
  /** Whether the main connection answered a `PING`. */
  redis: 'ok' | 'unreachable';
  /** One entry per consume loop, main and retry alike. */
  consumers: { stream: string; group: string; alive: boolean }[];
  /** `'none'` when no subscription enabled retries, so there is nothing to run. */
  reclaimer: 'ok' | 'degraded' | 'none';
}

/** Unwrap at the public boundary: a Result error becomes a rejected promise. */
const orThrow = <T>(result: Result<T, Error>): T => {
  if (isErr(result)) throw result.error;
  return result.value;
};

/**
 * A bug in our own code rather than a failure of the world.
 *
 * The engine only raises these for genuinely broken programs, so they must never
 * be absorbed by a "best effort" catch — a `TypeError` reported as a failed Redis
 * write is a bug that hides for as long as the queue keeps working.
 */
const isProgrammerError = (error: Error): boolean =>
  error instanceof TypeError ||
  error instanceof RangeError ||
  error instanceof ReferenceError ||
  error instanceof SyntaxError;

const validateSubscribeOptions = (options: SubscribeOptions): void => {
  if (typeof options.group !== 'string' || options.group.trim() === '') {
    throw new XStreamQError('subscribe requires a non-empty group');
  }
  if (options.blockMs !== undefined && options.blockMs <= 0) {
    throw new XStreamQError('blockMs must be > 0 (it is how long a read parks before looping)');
  }
  if (options.count !== undefined && options.count <= 0) {
    throw new XStreamQError('count must be > 0 (it is how many entries one read may return)');
  }
  if (options.startFrom !== undefined && options.startFrom !== '$' && options.startFrom !== '0') {
    throw new XStreamQError(
      `startFrom must be '$' (tail, the default) or '0' (head); got ${String(options.startFrom)}`,
    );
  }
  if (options.dedupeTtlMs !== undefined && options.dedupeTtlMs <= 0) {
    throw new XStreamQError(
      'dedupeTtlMs must be > 0 (it is how long a processed message is remembered); omit it to disable dedupe',
    );
  }
  validateRetryOptions(options);
};

/**
 * Warn when the markers will not outlive the retries they exist to cover.
 *
 * A TTL below the retry window deduplicates the early redeliveries and silently
 * stops covering the late ones — the subscription keeps working, just
 * occasionally twice, and nothing in the logs connects the two. Cheap to detect
 * at registration from settings we already have, so we do.
 *
 * A warning rather than an error: it still works, partially, and the unlimited
 * case has no finite TTL that would satisfy a hard check.
 */
const warnOnShortDedupeTtl = (options: SubscribeOptions, logger: Logger): void => {
  if (options.dedupeTtlMs === undefined || options.retryOnIdleMs === undefined) return;

  const window = retryWindowMs({
    minIdleMs: options.retryOnIdleMs,
    intervalMs: options.reclaimIntervalMs ?? DEFAULT_RECLAIM_INTERVAL_MS,
    maxRetries: options.maxRetries === null ? undefined : (options.maxRetries ?? DEFAULT_MAX_RETRIES),
    backoffMultiplier: options.backoffMultiplier ?? 1,
    backoffMaxMs: options.backoffMaxMs,
    backoffJitter: options.backoffJitter ?? 0,
  });

  if (options.dedupeTtlMs >= window) return;

  logger.warn(
    Number.isFinite(window)
      ? 'dedupeTtlMs is below this subscription’s retry window, so markers can expire ' +
          'before the last retry and a late redelivery would run the handler again'
      : 'dedupeTtlMs cannot cover unlimited retries (maxRetries: null), so a redelivery ' +
          'after the TTL will run the handler again',
    { group: options.group, dedupeTtlMs: options.dedupeTtlMs, retryWindowMs: window },
  );
};

const validateRetryOptions = (options: SubscribeOptions): void => {
  if (options.retryOnIdleMs !== undefined && options.retryOnIdleMs <= 0) {
    throw new XStreamQError(
      'retryOnIdleMs must be > 0 (it is how long a delivery may sit un-acked before the ' +
        'reclaimer treats it as failed); omit it to disable retries entirely',
    );
  }
  if (options.reclaimIntervalMs !== undefined && options.reclaimIntervalMs <= 0) {
    throw new XStreamQError('reclaimIntervalMs must be > 0 (0 would busy-loop the reclaimer against Redis)');
  }
  if (options.maxRetries !== undefined && options.maxRetries !== null && options.maxRetries < 1) {
    throw new XStreamQError('maxRetries must be >= 1, or null for unlimited retries');
  }
  if (options.backoffMultiplier !== undefined && options.backoffMultiplier < 1) {
    throw new XStreamQError(
      'backoffMultiplier must be >= 1 (1 is a constant cadence; below 1 would retry a ' +
        'message faster the more it fails)',
    );
  }
  if (options.backoffJitter !== undefined && (options.backoffJitter < 0 || options.backoffJitter > 1)) {
    throw new XStreamQError('backoffJitter must be between 0 and 1');
  }

  // Backoff and DLQ settings are meaningless without a visibility timeout, and
  // silently ignoring them is how a subscriber ends up with no retries at all
  // while believing it has tuned them.
  const retryTuning =
    options.backoffMultiplier !== undefined ||
    options.backoffMaxMs !== undefined ||
    options.backoffJitter !== undefined ||
    options.onDlq !== undefined ||
    options.maxRetries !== undefined ||
    options.reclaimIntervalMs !== undefined;

  if (retryTuning && options.retryOnIdleMs === undefined) {
    throw new XStreamQError(
      'maxRetries / reclaimIntervalMs / backoff* / onDlq all require retryOnIdleMs — ' +
        'without it there is no reclaimer, so none of them would do anything',
    );
  }
};

export class XStreamQ {
  readonly #url: string;
  readonly #providedClient: Redis | undefined;
  readonly #redisOptions: RedisOptions | undefined;
  readonly #retryMaxLen: number | undefined;
  readonly #registryKey: string;
  readonly #logger: Logger;

  readonly #instance = nextInstanceId();
  readonly #subscriptions: Subscription[] = [];
  readonly #consumers: Consumer[] = [];

  #client: ScriptedRedis | undefined;
  #reclaimer: Reclaimer | undefined;
  #running = false;

  constructor(options: XStreamQOptions = {}) {
    this.#url = options.url ?? DEFAULT_URL;
    this.#providedClient = options.redis;
    this.#redisOptions = options.redisOptions;
    this.#retryMaxLen = options.retryMaxLen;
    this.#registryKey = options.registryKey ?? keys.REGISTRY_KEY;
    this.#logger = options.logger ?? silentLogger;
  }

  /** Whether `start()` has been called and `stop()` has not. */
  get running(): boolean {
    return this.#running;
  }

  /** The retry-stream cap, or `undefined` for the default of no trim. */
  get retryMaxLen(): number | undefined {
    return this.#retryMaxLen;
  }

  /** The registry set key this instance writes to. */
  get registryKey(): string {
    return this.#registryKey;
  }

  // -- registration ------------------------------------------------------

  /**
   * Register `handler` on `stream`. If the queue is already started, the
   * subscription goes live immediately.
   *
   * The handler receives `(message, ctx)`. Throwing from it is how you say "this
   * failed": the entry is deliberately left un-acked, so it stays in the PEL and
   * the reclaimer retries it. Handlers must therefore be idempotent.
   */
  async subscribe<S extends SchemaSpec>(
    stream: string,
    handler: Handler<InferBody<S>>,
    options: Omit<SubscribeOptions, 'schema'> & { schema: S },
  ): Promise<void>;
  async subscribe<T = unknown>(
    stream: string,
    handler: Handler<T>,
    options: Omit<SubscribeOptions, 'schema'> & { schema?: undefined },
  ): Promise<void>;
  async subscribe(stream: string, handler: Handler<never>, options: SubscribeOptions): Promise<void> {
    validateSubscribeOptions(options);
    warnOnShortDedupeTtl(options, this.#logger);

    const group = options.group;
    if (this.#subscriptions.some((s) => s.stream === stream && s.group === group)) {
      throw new XStreamQError(
        `(${stream}, group=${group}) is already subscribed on this XStreamQ; a second ` +
          'registration would compete for the same PEL slice — use a distinct group, or a ' +
          'second XStreamQ instance for parallel workers',
      );
    }

    const retryOnIdleMs = options.retryOnIdleMs;
    const retriesOn = retryOnIdleMs !== undefined;
    // `null` is the explicit "retry forever", which also means no DLQ to route to.
    const maxRetries = options.maxRetries === null ? undefined : (options.maxRetries ?? DEFAULT_MAX_RETRIES);

    const subscription: Subscription = {
      stream,
      streamKey: keys.streamKey(stream),
      group,
      handler: handler as Handler,
      consumerName: options.consumer ?? `${group}-${this.#instance}`,
      blockMs: options.blockMs ?? 2_000,
      count: options.count ?? 10,
      schema: orThrow(resolveSchema(options.schema)),
      startFrom: options.startFrom ?? '$',
      retryOnIdleMs,
      retryStream: retriesOn ? keys.retryKey(stream, group) : undefined,
      dlqStream: retriesOn && maxRetries !== undefined ? keys.dlqKey(stream, group) : undefined,
      maxRetries: retriesOn ? maxRetries : undefined,
      reclaimIntervalMs: options.reclaimIntervalMs ?? DEFAULT_RECLAIM_INTERVAL_MS,
      backoffMultiplier: options.backoffMultiplier ?? 1,
      backoffMaxMs: options.backoffMaxMs,
      backoffJitter: options.backoffJitter ?? 0,
      onDlq: options.onDlq,
      // Keyed on the BASE group, not this consumer's. The main and retry
      // consumers run on different groups and must share one marker namespace,
      // or a message handled on the main stream would not dedupe its own
      // retry-stream copy — which is the redelivery most worth catching.
      dedupe:
        options.dedupeTtlMs === undefined
          ? undefined
          : { prefix: keys.dedupePrefix(stream, group), ttlMs: options.dedupeTtlMs },
    };

    this.#subscriptions.push(subscription);
    if (this.#running) await this.#activate(subscription);
  }

  // -- lifecycle ---------------------------------------------------------

  /**
   * Connect, register the Lua scripts, and bring every registered subscription
   * live. Idempotent.
   */
  async start(): Promise<void> {
    if (this.#running) return;

    const client = this.#providedClient ?? createClient(this.#url, this.#clientOptions());
    this.#client = registerScripts(client);
    this.#running = true;
    this.#logger.debug('started', { url: this.#providedClient ? '<provided client>' : this.#url });

    for (const subscription of this.#subscriptions) {
      await this.#activate(subscription);
    }
  }

  /**
   * Stop cleanly: drain in-flight handlers, then close.
   *
   * Consumers drain concurrently, so the whole stop is bounded by
   * `drainTimeoutMs` rather than the sum across them. A client xstreamq opened is
   * closed here; one that was handed to it is left alone, because the caller may
   * still be using it.
   */
  async stop(options: { drainTimeoutMs?: number } = {}): Promise<void> {
    this.#running = false;
    const drainTimeoutMs = options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;

    // allSettled, not all: one consumer failing to shut down cleanly must not
    // strand the others or skip closing the connection.
    await Promise.allSettled(this.#consumers.map((consumer) => consumer.stop({ drainTimeoutMs })));
    this.#consumers.length = 0;

    if (this.#reclaimer !== undefined) {
      await this.#reclaimer.stop();
      this.#reclaimer = undefined;
    }

    if (this.#client !== undefined && this.#providedClient === undefined) {
      await this.#client.quit().catch(() => this.#client?.disconnect());
    }
    this.#client = undefined;
    this.#logger.debug('stopped');
  }

  /** Give one subscription its own connection(s) and start its loop(s). */
  async #activate(subscription: Subscription): Promise<void> {
    // Before the loops, so a subscription that fails to start is still findable
    // by ops tooling — a queue you cannot enumerate is hardest to debug exactly
    // when it is broken.
    await this.#registerInRegistry(subscription);

    await this.#startConsumer(subscription, {
      stream: subscription.streamKey,
      group: subscription.group,
      consumer: subscription.consumerName,
      startFrom: subscription.startFrom,
    });

    if (subscription.retryStream === undefined || subscription.retryOnIdleMs === undefined) return;

    // The retry stream gets its own consumer, on its own group. Same handler:
    // a retry is the same work, just later.
    const retryGroup = keys.retryGroup(subscription.group);
    await this.#startConsumer(subscription, {
      stream: subscription.retryStream,
      group: retryGroup,
      consumer: `${retryGroup}-${this.#instance}`,
      startFrom: '$',
    });

    const reclaimer = this.#requireReclaimer();
    // One reclaimer over the main stream's PEL → the retry stream (or the DLQ).
    reclaimer.add(this.#reclaimerConfig(subscription, subscription.streamKey, subscription.group));
    // …and one over the retry stream's own PEL, re-queueing to itself. Pointing
    // it at a `.retry.retry` stream instead would fork the retry chain in two.
    reclaimer.add(this.#reclaimerConfig(subscription, subscription.retryStream, retryGroup));
    reclaimer.start();
  }

  async #startConsumer(
    subscription: Subscription,
    where: { stream: string; group: string; consumer: string; startFrom: '$' | '0' },
  ): Promise<void> {
    // A dedicated connection per blocking loop is mandatory, not an optimisation:
    // ioredis multiplexes one socket, so a blocking read on the shared client
    // would stall every publish and ack in the process behind it.
    const consumer = new Consumer({
      client: duplicateForLoop(this.#require()),
      stream: where.stream,
      group: where.group,
      consumer: where.consumer,
      handler: subscription.handler,
      logger: this.#logger,
      blockMs: subscription.blockMs,
      count: subscription.count,
      schema: subscription.schema,
      startFrom: where.startFrom,
      // The same markers for both loops — see the subscription's `dedupe`.
      dedupe: subscription.dedupe,
    });

    await consumer.ensureGroup();
    consumer.start();
    this.#consumers.push(consumer);
  }

  #reclaimerConfig(subscription: Subscription, stream: string, group: string): ReclaimerConfig {
    /* c8 ignore next */
    if (subscription.retryStream === undefined || subscription.retryOnIdleMs === undefined) {
      throw new XStreamQError('internal: reclaimer configured for a subscription without retries');
    }

    return {
      stream,
      group,
      retryStream: subscription.retryStream,
      dlqStream: subscription.dlqStream,
      minIdleMs: subscription.retryOnIdleMs,
      intervalMs: subscription.reclaimIntervalMs,
      maxRetries: subscription.maxRetries,
      retryMaxLen: this.#retryMaxLen,
      onDlq: subscription.onDlq,
      backoffMultiplier: subscription.backoffMultiplier,
      backoffMaxMs: subscription.backoffMaxMs,
      backoffJitter: subscription.backoffJitter,
    };
  }

  /** The reclaimer gets its own connection, like every other background loop. */
  #requireReclaimer(): Reclaimer {
    this.#reclaimer ??= new Reclaimer(duplicateForLoop(this.#require()), this.#logger);
    return this.#reclaimer;
  }

  #clientOptions(): { redisOptions?: RedisOptions; logger: Logger } {
    return this.#redisOptions === undefined
      ? { logger: this.#logger }
      : { redisOptions: this.#redisOptions, logger: this.#logger };
  }

  /** The live client, or a clear error about the missing `start()`. */
  #require(): ScriptedRedis {
    if (this.#client === undefined) {
      throw new XStreamQError('XStreamQ is not started; call start() first');
    }
    return this.#client;
  }

  // -- publish -----------------------------------------------------------

  /**
   * Publish `body` to `stream`, returning the new entry id.
   *
   * With a `schema`, `body` is checked against it **at compile time** as well as
   * validated at run time — so a body the schema would reject is a type error at
   * the call site rather than a rejected promise in production.
   */
  async publish<S extends SchemaSpec>(
    stream: string,
    body: InferPublishBody<S>,
    options: Omit<PublishOptions, 'schema'> & { schema: S },
  ): Promise<string>;
  async publish(
    stream: string,
    body: unknown,
    options?: Omit<PublishOptions, 'schema'> & { schema?: undefined },
  ): Promise<string>;
  async publish(stream: string, body: unknown, options: PublishOptions = {}): Promise<string> {
    const client = this.#require();
    const fields = orThrow(await this.#toFields(body, options));

    const key = keys.streamKey(stream);
    const flat = Object.entries(fields).flat();
    const id =
      options.maxlen === undefined
        ? await client.xadd(key, '*', ...flat)
        : await client.xadd(key, 'MAXLEN', '~', options.maxlen, '*', ...flat);

    if (id === null) {
      throw new XStreamQError(`publish to ${key} returned no id`);
    }
    return id;
  }

  /** Validate (if a schema was given), then encode — the two fallible steps. */
  #toFields(body: unknown, options: PublishOptions): Promise<Result<EnvelopeFields, Error>> {
    return pipeAsync(
      body,
      async (value) => {
        const schema = orThrow(resolveSchema(options.schema));
        return schema === undefined ? ok(value) : schema.dump(value);
      },
      (validated) =>
        options.headers === undefined ? encode(validated) : encode(validated, { headers: options.headers }),
    );
  }

  // -- inspection (cheap, read-only) -------------------------------------

  /**
   * Total entries retained in a stream (`XLEN`).
   *
   * This is *log length*, not backlog: entries remain after they are acked, so it
   * never shrinks on consumption. For unprocessed work use `pending()`
   * (in-flight) and `lag()` (not yet delivered).
   */
  async streamLength(stream: string): Promise<number> {
    return this.#require().xlen(keys.streamKey(stream));
  }

  /**
   * Read up to `count` entries from the head of a stream (`XRANGE`), decoded — a
   * read-only window for debugging and the CLI.
   *
   * Does **not** consume, deliver, or ack: it neither advances a group cursor nor
   * touches any PEL, so peeking is side-effect-free. Bodies come back as their
   * stored JSON, never re-validated against a subscriber's schema, and an
   * undecodable entry is returned with its raw fields as the body rather than
   * failing the whole listing.
   */
  async peek(stream: string, options: { count?: number } = {}): Promise<Message[]> {
    const key = keys.streamKey(stream);
    const raw = (await this.#require().xrange(key, '-', '+', 'COUNT', options.count ?? 10)) as RawEntry[];

    return raw.map(([id, fields]) => decodeLenient(id, fieldsToObject(fields), { stream: key }));
  }

  /**
   * In-flight work for a group: delivered but not yet acked (`XPENDING`).
   *
   * The per-consumer breakdown is where a stuck worker shows up — one consumer
   * holding a growing share of the PEL while the others drain.
   *
   * Throws if the group does not exist, because "never created" and "nothing in
   * flight" are different answers and only one of them is good news.
   */
  async pending(stream: string, group: string): Promise<ops.PendingSummary> {
    return ops.pendingSummary(this.#require(), keys.streamKey(stream), group);
  }

  /**
   * Entries published but never delivered to this group — the real backlog.
   *
   * `null` means Redis cannot compute it: before 7.0 it does not track it at all,
   * and after a trim removed entries the group had not read the counter is
   * unrecoverable. Treat `null` as "unknown", not as zero.
   *
   * Throws if the group does not exist.
   */
  async lag(stream: string, group: string): Promise<number | null> {
    const key = keys.streamKey(stream);
    const info = await ops.groupInfo(this.#require(), key, group);

    if (info === undefined) {
      throw new XStreamQError(`no consumer group '${group}' on ${key}`);
    }
    return info.lag;
  }

  /** Every consumer group on a stream, with its position and backlog. */
  async groups(stream: string): Promise<ops.GroupInfo[]> {
    return ops.groupInfos(this.#require(), keys.streamKey(stream));
  }

  /**
   * Length, in-flight and backlog for a (stream, group), across all three
   * streams — the one call an ops dashboard or `xstreamq depth` wants.
   *
   * Unlike {@link XStreamQ.pending} and {@link XStreamQ.lag} this is deliberately
   * lenient: a subscription that has never failed has no retry stream and no DLQ,
   * and a depth report should say "0" for those rather than fail. Use the strict
   * primitives when you need to know a group is actually there.
   */
  async depth(stream: string, group: string): Promise<QueueDepth> {
    const client = this.#require();
    const streamKey = keys.streamKey(stream);
    const retryStream = keys.retryKey(stream, group);
    const dlqStream = keys.dlqKey(stream, group);

    const [length, info, retryLength, retryInfo, dlqLength] = await Promise.all([
      client.xlen(streamKey),
      ops.groupInfo(client, streamKey, group),
      client.xlen(retryStream),
      ops.groupInfo(client, retryStream, keys.retryGroup(group)),
      client.xlen(dlqStream),
    ]);

    return {
      stream,
      group,
      length,
      pending: info?.pending ?? 0,
      lag: info?.lag ?? null,
      retry: { length: retryLength, pending: retryInfo?.pending ?? 0 },
      dlq: { length: dlqLength },
    };
  }

  // -- the DLQ -----------------------------------------------------------

  /** How many dead letters are waiting for a human. */
  async dlqLength(stream: string, group: string): Promise<number> {
    return this.#require().xlen(keys.dlqKey(stream, group));
  }

  /**
   * Read dead letters, oldest first.
   *
   * Decoded leniently: a poison dead letter is in the DLQ precisely *because* it
   * would not decode, and it comes back with its raw fields as the body rather
   * than making the whole listing fail. Triage is what the DLQ is for.
   */
  async dlqMessages(
    stream: string,
    group: string,
    options: { count?: number; start?: string; end?: string } = {},
  ): Promise<Message[]> {
    return ops.readMessages(this.#require(), keys.dlqKey(stream, group), options);
  }

  /**
   * Send one dead letter back to its source stream as a fresh message.
   *
   * Atomic: the republish and the removal from the DLQ are one server-side step,
   * so a crash cannot leave the message both republished and still dead-lettered
   * — which is what would redrive it twice on the next attempt.
   *
   * The redriven message starts over with `retryCount` 0 and a new id, exactly
   * like a `publish`. Returns that new id, or `undefined` if the entry was
   * already gone (so redriving twice is a harmless no-op).
   *
   * Throws {@link UnredrivableError} for a dead letter with no body to
   * republish — and **leaves it in the DLQ**, because a poison entry is the one a
   * human most needs to look at. Purge it explicitly once triaged.
   */
  async redrive(stream: string, group: string, id: string): Promise<string | undefined> {
    const dlqKey = keys.dlqKey(stream, group);
    const outcome = await ops.redriveOne(this.#require(), dlqKey, keys.streamKey(stream), id);

    return ops.redriveResultOrThrow(outcome, dlqKey);
  }

  /**
   * Redrive every dead letter, oldest first, and report what happened to each.
   *
   * Does not throw on an unredrivable entry: one poison message must not stop the
   * rest of the DLQ from draining. Poison entries stay put and come back in
   * `unredrivable`.
   */
  async redriveAll(stream: string, group: string, options: { limit?: number } = {}): Promise<ops.RedriveReport> {
    return ops.redriveAll(this.#require(), keys.dlqKey(stream, group), keys.streamKey(stream), options);
  }

  /** Delete one dead letter. `false` means it was already gone. */
  async purge(stream: string, group: string, id: string): Promise<boolean> {
    return ops.purgeOne(this.#require(), keys.dlqKey(stream, group), id);
  }

  /**
   * Delete every dead letter, returning how many went.
   *
   * The only operation in the library that destroys a dead letter in bulk. There
   * is no undo and the DLQ is never trimmed automatically, so what is here is
   * everything that ever failed past its retries.
   */
  async purgeAll(stream: string, group: string): Promise<number> {
    return ops.purgeAll(this.#require(), keys.dlqKey(stream, group));
  }

  // -- compaction --------------------------------------------------------

  /**
   * Trim a stream up to the oldest entry any consumer group still needs.
   *
   * Streams do not shrink on consumption — an acked entry stays in the log — so
   * this is how a long-lived stream stops growing forever. It is safe in a way
   * `MAXLEN` is not: the floor is computed from the groups themselves (their
   * oldest pending entry, or one past their last delivered id), so it can never
   * remove something a subscriber has not finished with.
   *
   * A stream with no consumer groups is left completely alone: there is nobody to
   * define "finished with", and deleting everything is `purge`'s job.
   *
   * Returns the number of entries removed.
   */
  async compact(stream: string): Promise<number> {
    return ops.compactStream(this.#require(), keys.streamKey(stream));
  }

  /**
   * The same, for a subscription's retry stream.
   *
   * Worth knowing about: `retryMaxLen` defaults to no trim precisely because a
   * `MAXLEN` cap can drop entries that are still mid-retry, so under a failure
   * storm the retry stream is the one that grows. This trims it without that
   * risk.
   */
  async compactRetry(stream: string, group: string): Promise<number> {
    return ops.compactStream(this.#require(), keys.retryKey(stream, group));
  }

  // -- registry and health -----------------------------------------------

  /**
   * Every (stream, group) xstreamq has seen, from the registry set.
   *
   * The set exists so ops tooling can enumerate subscriptions without a `SCAN`
   * across the keyspace. It is a durable catalogue, not a liveness signal: a pair
   * stays listed after its process stops, which is the point — you want to find
   * the DLQ of a subscriber that is currently down.
   */
  async registered(): Promise<keys.RegistryEntry[]> {
    const members = await this.#require().smembers(this.#registryKey);

    return members
      .map((member) => keys.parseRegistryMember(member))
      .filter((entry): entry is keys.RegistryEntry => entry !== undefined);
  }

  /**
   * Record a (stream, group) in the registry. Best effort, by design.
   *
   * A registry write failing must never stop a subscription going live —
   * enumeration is an ops convenience, message delivery is the product. But
   * "best effort" means *Redis* errors only: a blanket catch here would swallow
   * a genuine bug in xstreamq's own code and report the queue as fine.
   */
  async #registerInRegistry(subscription: Subscription): Promise<void> {
    try {
      await this.#require().sadd(
        this.#registryKey,
        keys.registryMember({ stream: subscription.stream, group: subscription.group }),
      );
    } catch (error) {
      // A TypeError or the like is our own bug, not Redis being unavailable, and
      // it must surface rather than being written off as a failed write.
      if (!(error instanceof Error) || isProgrammerError(error)) throw error;

      this.#logger.warn('registry write failed; ops enumeration may be incomplete', {
        stream: subscription.stream,
        group: subscription.group,
        error,
      });
    }
  }

  /**
   * Probe every moving part: the connection, each consume loop, the reclaimer.
   *
   * The loop checks are the ones that earn their keep. A consume or reclaim loop
   * that throws out of its own error handling exits silently — Redis is fine,
   * `running` is still true, and nothing is being delivered. This is the only
   * place that shows up.
   */
  async health(): Promise<HealthReport> {
    const consumers = this.#consumers.map((consumer) => ({
      stream: consumer.stream,
      group: consumer.group,
      alive: consumer.alive,
    }));

    const reclaimer =
      this.#reclaimer === undefined || this.#reclaimer.loopCount === 0
        ? 'none'
        : this.#reclaimer.allAlive
          ? 'ok'
          : 'degraded';

    const redis = await this.#ping();

    return {
      healthy: this.#running && redis === 'ok' && consumers.every((c) => c.alive) && reclaimer !== 'degraded',
      running: this.#running,
      redis,
      consumers,
      reclaimer,
    };
  }

  /** {@link XStreamQ.health} as a single boolean, for a readiness probe. */
  async healthy(): Promise<boolean> {
    return (await this.health()).healthy;
  }

  async #ping(): Promise<'ok' | 'unreachable'> {
    if (this.#client === undefined) return 'unreachable';

    try {
      await this.#client.ping();
      return 'ok';
    } catch (error) {
      this.#logger.warn('health check could not reach Redis', { error });
      return 'unreachable';
    }
  }
}

export type { EnvelopeFields };
