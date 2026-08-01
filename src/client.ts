/**
 * The public `DonkeyQ` client: connect, publish, inspect, lifecycle.
 *
 * ```ts
 * const dq = new DonkeyQ({ url: 'redis://localhost:6379' });
 *
 * await dq.start();
 * await dq.publish('orders', { id: 1 });
 * await dq.stop();
 * ```
 *
 * **On errors.** Internally donkeyq works in Results (DECISIONS #16), but this is
 * the boundary: a public method rejects with a `DonkeyQError` rather than handing
 * back a Result, because that is what `await` in a user's code expects. The
 * Result plumbing stays where it belongs — inside.
 */

import os from 'node:os';
import type { Redis, RedisOptions } from 'ioredis';

import { createClient, duplicateForLoop, registerScripts, type ScriptedRedis } from './connection.js';
import { Consumer, type Handler } from './consumer.js';
import { decodeLenient, encode, type EnvelopeFields, type Message } from './envelope.js';
import { DonkeyQError } from './errors.js';
import * as keys from './keys.js';
import { silentLogger, type Logger } from './logger.js';
import { fieldsToObject, type RawEntry } from './replies.js';
import {
  DEFAULT_MAX_RETRIES,
  DEFAULT_RECLAIM_INTERVAL_MS,
  Reclaimer,
  type OnDlq,
  type ReclaimerConfig,
} from './reclaimer.js';
import { isErr, ok, pipeAsync, type Result } from './result.js';
import { resolveSchema, type Schema, type SchemaSpec } from './schema.js';

export const DEFAULT_URL = 'redis://localhost:6379';

/**
 * Long enough for a normal handler to finish on a deploy, bounded so a stuck one
 * cannot hold shutdown open forever.
 */
export const DEFAULT_DRAIN_TIMEOUT_MS = 30_000;

/**
 * Stable for this process and unique across processes and hosts, so workers
 * sharing a group each claim a distinct consumer name — and so a distinct slice
 * of the PEL. The counter disambiguates two `DonkeyQ` instances *inside* one
 * process, which would otherwise collide on hostname-pid and share one consumer
 * identity.
 */
let instanceCounter = 0;
const nextInstanceId = (): string => `${os.hostname()}-${process.pid}-${instanceCounter++}`;

export interface DonkeyQOptions {
  /** Redis URL. Ignored when {@link DonkeyQOptions.redis} is given. */
  url?: string;
  /**
   * An existing ioredis client to use instead of opening one.
   *
   * donkeyq still `duplicate()`s it for every blocking loop — the head-of-line
   * rule is not negotiable — and it does **not** close a client it did not
   * create.
   */
  redis?: Redis;
  /** ioredis options layered over donkeyq's resilient defaults. */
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
   */
  schema?: SchemaSpec;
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
  /** Validate bodies on the way in; a body that fails is poison, not a crash. */
  schema?: SchemaSpec;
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
}

/** Unwrap at the public boundary: a Result error becomes a rejected promise. */
const orThrow = <T>(result: Result<T, Error>): T => {
  if (isErr(result)) throw result.error;
  return result.value;
};

const validateSubscribeOptions = (options: SubscribeOptions): void => {
  if (typeof options.group !== 'string' || options.group.trim() === '') {
    throw new DonkeyQError('subscribe requires a non-empty group');
  }
  if (options.blockMs !== undefined && options.blockMs <= 0) {
    throw new DonkeyQError('blockMs must be > 0 (it is how long a read parks before looping)');
  }
  if (options.count !== undefined && options.count <= 0) {
    throw new DonkeyQError('count must be > 0 (it is how many entries one read may return)');
  }
  if (options.startFrom !== undefined && options.startFrom !== '$' && options.startFrom !== '0') {
    throw new DonkeyQError(`startFrom must be '$' (tail, the default) or '0' (head); got ${String(options.startFrom)}`);
  }
  validateRetryOptions(options);
};

const validateRetryOptions = (options: SubscribeOptions): void => {
  if (options.retryOnIdleMs !== undefined && options.retryOnIdleMs <= 0) {
    throw new DonkeyQError(
      'retryOnIdleMs must be > 0 (it is how long a delivery may sit un-acked before the ' +
        'reclaimer treats it as failed); omit it to disable retries entirely',
    );
  }
  if (options.reclaimIntervalMs !== undefined && options.reclaimIntervalMs <= 0) {
    throw new DonkeyQError('reclaimIntervalMs must be > 0 (0 would busy-loop the reclaimer against Redis)');
  }
  if (options.maxRetries !== undefined && options.maxRetries !== null && options.maxRetries < 1) {
    throw new DonkeyQError('maxRetries must be >= 1, or null for unlimited retries');
  }
  if (options.backoffMultiplier !== undefined && options.backoffMultiplier < 1) {
    throw new DonkeyQError(
      'backoffMultiplier must be >= 1 (1 is a constant cadence; below 1 would retry a ' +
        'message faster the more it fails)',
    );
  }
  if (options.backoffJitter !== undefined && (options.backoffJitter < 0 || options.backoffJitter > 1)) {
    throw new DonkeyQError('backoffJitter must be between 0 and 1');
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
    throw new DonkeyQError(
      'maxRetries / reclaimIntervalMs / backoff* / onDlq all require retryOnIdleMs — ' +
        'without it there is no reclaimer, so none of them would do anything',
    );
  }
};

export class DonkeyQ {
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

  constructor(options: DonkeyQOptions = {}) {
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
  async subscribe<T = unknown>(stream: string, handler: Handler<T>, options: SubscribeOptions): Promise<void> {
    validateSubscribeOptions(options);

    const group = options.group;
    if (this.#subscriptions.some((s) => s.stream === stream && s.group === group)) {
      throw new DonkeyQError(
        `(${stream}, group=${group}) is already subscribed on this DonkeyQ; a second ` +
          'registration would compete for the same PEL slice — use a distinct group, or a ' +
          'second DonkeyQ instance for parallel workers',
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
   * `drainTimeoutMs` rather than the sum across them. A client donkeyq opened is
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
    });

    await consumer.ensureGroup();
    consumer.start();
    this.#consumers.push(consumer);
  }

  #reclaimerConfig(subscription: Subscription, stream: string, group: string): ReclaimerConfig {
    /* c8 ignore next */
    if (subscription.retryStream === undefined || subscription.retryOnIdleMs === undefined) {
      throw new DonkeyQError('internal: reclaimer configured for a subscription without retries');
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
      throw new DonkeyQError('DonkeyQ is not started; call start() first');
    }
    return this.#client;
  }

  // -- publish -----------------------------------------------------------

  /** Publish `body` to `stream`, returning the new entry id. */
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
      throw new DonkeyQError(`publish to ${key} returned no id`);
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
}

export type { EnvelopeFields };
