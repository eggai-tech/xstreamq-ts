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

import type { Redis, RedisOptions } from 'ioredis';

import { createClient, registerScripts, type ScriptedRedis } from './connection.js';
import { decodeLenient, encode, type EnvelopeFields, type Message } from './envelope.js';
import { DonkeyQError } from './errors.js';
import * as keys from './keys.js';
import { silentLogger, type Logger } from './logger.js';
import { fieldsToObject, type RawEntry } from './replies.js';
import { isErr, ok, pipeAsync, type Result } from './result.js';
import { resolveSchema, type SchemaSpec } from './schema.js';

export const DEFAULT_URL = 'redis://localhost:6379';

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

/** Unwrap at the public boundary: a Result error becomes a rejected promise. */
const orThrow = <T>(result: Result<T, Error>): T => {
  if (isErr(result)) throw result.error;
  return result.value;
};

export class DonkeyQ {
  readonly #url: string;
  readonly #providedClient: Redis | undefined;
  readonly #redisOptions: RedisOptions | undefined;
  readonly #retryMaxLen: number | undefined;
  readonly #registryKey: string;
  readonly #logger: Logger;

  #client: ScriptedRedis | undefined;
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

  // -- lifecycle ---------------------------------------------------------

  /** Connect and register the Lua scripts. Idempotent. */
  async start(): Promise<void> {
    if (this.#running) return;

    const client = this.#providedClient ?? createClient(this.#url, this.#clientOptions());
    this.#client = registerScripts(client);
    this.#running = true;
    this.#logger.debug('started', { url: this.#providedClient ? '<provided client>' : this.#url });
  }

  /**
   * Stop cleanly.
   *
   * A client donkeyq opened is closed here; one that was handed to it is left
   * alone, because the caller may still be using it.
   */
  async stop(): Promise<void> {
    this.#running = false;

    if (this.#client !== undefined && this.#providedClient === undefined) {
      await this.#client.quit().catch(() => this.#client?.disconnect());
    }
    this.#client = undefined;
    this.#logger.debug('stopped');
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
