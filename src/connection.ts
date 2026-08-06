/**
 * The one place xstreamq creates a Redis client.
 *
 * Every client xstreamq opens — the main publish/inspect client, each consumer's
 * dedicated blocking-read connection, the reclaimer's — is built here. Routing
 * all client creation through a single factory is a deliberate structural
 * guarantee: it makes it *impossible* to spawn a connection that isn't resilient
 * by default. A future client that calls this factory gets the protections for
 * free; one that bypasses it stands out in review.
 *
 * **Why this matters.** Without TCP keepalive, a *silently* dropped connection —
 * a cloud-Redis failover, an idle-connection reaper, a NAT timeout — leaves a
 * blocking read (`XREADGROUP … BLOCK`, the reclaimer's scans) hung
 * **indefinitely**: no FIN, no RST, just a socket that never returns, so the
 * loop's own reconnect logic never gets to run. Exposing the knob is not a fix;
 * a forwarded option nobody sets is no fix at all. It has to be on by default.
 */

import { Redis, type RedisOptions } from 'ioredis';

import { RECLAIM_LUA, REDRIVE_LUA } from './lua.generated.js';
import type { Logger } from './logger.js';

/**
 * Milliseconds a connection may sit idle before the OS starts probing the peer.
 *
 * Node exposes only the initial delay (`socket.setKeepAlive`); the per-probe
 * interval and retry count fall back to OS defaults, so detection lands on the
 * order of a minute rather than the ~2h default with keepalive off. Probes never
 * fire while data is flowing, which is what makes this safe alongside long
 * `BLOCK` reads.
 */
export const DEFAULT_KEEPALIVE_MS = 30_000;

/** The largest `blockMs` a subscriber may use, and so the timeout floor we check against. */
const MAX_SANE_BLOCK_MS = 2_000;

const isUnixSocket = (url: string): boolean => url.startsWith('unix://');

/**
 * xstreamq's resilient defaults for a given URL.
 *
 * Kept separate from {@link createClient} so the defaults can be asserted
 * without opening a socket.
 */
export const defaultOptions = (url: string): RedisOptions =>
  isUnixSocket(url)
    ? // A unix socket has no TCP connection to probe, and cannot silently
      // half-die the way a routed one can.
      {}
    : { keepAlive: DEFAULT_KEEPALIVE_MS };

/**
 * A command timeout at or below a subscriber's `blockMs` makes a *healthy* idle
 * queue error on every read, which looks exactly like an outage. We cannot know
 * the subscriber's `blockMs` here, so we check the largest sane one.
 */
const warnOnCommandTimeout = (options: RedisOptions, logger: Logger | undefined): void => {
  const { commandTimeout } = options;
  if (commandTimeout !== undefined && commandTimeout <= MAX_SANE_BLOCK_MS) {
    logger?.warn(
      'commandTimeout is at or below the blocking-read duration; a healthy idle queue will ' +
        'error on every read. Raise it above your subscriber blockMs.',
      { commandTimeout, blockMs: MAX_SANE_BLOCK_MS },
    );
  }
};

export interface CreateClientOptions {
  /** ioredis options, layered over xstreamq's resilient defaults. */
  redisOptions?: RedisOptions;
  logger?: Logger;
}

/**
 * The one constructor signature xstreamq uses, stated once.
 *
 * ioredis 5 and 6 both accept `(url, RedisOptions)`, but ioredis 6's overloads
 * type several options as non-`undefined` while `RedisOptions` itself declares
 * them optional — which `exactOptionalPropertyTypes` rejects. Naming the
 * contract we rely on keeps the assertion in one place and compiles against
 * both majors.
 */
type RedisConstructor = new (url: string, options: RedisOptions) => Redis;
const RedisClient = Redis as unknown as RedisConstructor;

/** Create a Redis client with xstreamq's resilient defaults. */
export const createClient = (url: string, options: CreateClientOptions = {}): Redis => {
  const merged: RedisOptions = { ...defaultOptions(url), ...options.redisOptions };
  warnOnCommandTimeout(merged, options.logger);
  return new RedisClient(url, merged);
};

/**
 * A dedicated connection for one blocking loop.
 *
 * ioredis multiplexes every command over a single socket, so a consumer parked
 * in `XREADGROUP … BLOCK` would stall every publish and ack in the process
 * behind it. Every blocking loop therefore owns its own connection — which then
 * pays for itself, because disconnecting *that* socket is how `stop()`
 * interrupts a blocked read on a runtime with no cancellation.
 *
 * `duplicate()` carries the source client's options across, so a caller-supplied
 * client keeps its TLS/sentinel/auth configuration.
 */
export const duplicateForLoop = (client: Redis, overrides: RedisOptions = {}): Redis => client.duplicate(overrides);

/**
 * Redis error predicates.
 *
 * ioredis surfaces server errors as `ReplyError`s whose only reliable
 * discriminator is the message prefix, so every call site would otherwise
 * hand-roll the same `includes` check. They live here, with the rest of the
 * ioredis-shaped detail.
 */
const replyErrorMatches = (error: unknown, prefix: string): boolean =>
  error instanceof Error && error.message.includes(prefix);

/** The consumer group is gone — the stream was recreated, or the group dropped. */
export const isNoGroup = (error: unknown): boolean => replyErrorMatches(error, 'NOGROUP');

/** The group already exists. The idempotent-create path treats this as success. */
export const isBusyGroup = (error: unknown): boolean => replyErrorMatches(error, 'BUSYGROUP');

/**
 * The key does not exist.
 *
 * `XINFO` raises this where `XLEN` and `XRANGE` return an empty result, so an
 * inspection call has to translate it back into "nothing there".
 */
export const isNoSuchKey = (error: unknown): boolean => replyErrorMatches(error, 'no such key');

/** The reply shape of the reclaim script: `[action, newRetryCount]`. */
export type ReclaimReply = [string, string | number];

/** The reply shape of the redrive script: `['ok', newId] | ['gone'] | ['poison']`. */
export type RedriveReply = [string] | [string, string];

/**
 * A client with xstreamq's Lua scripts registered as commands.
 *
 * `defineCommand` gives EVALSHA with an automatic EVAL fallback on NOSCRIPT, so
 * a Redis that has never seen the script (or was restarted) recovers without us
 * tracking SHAs.
 */
export interface ScriptedRedis extends Redis {
  xstreamqReclaim(
    source: string,
    retryStream: string,
    dlqStream: string,
    group: string,
    id: string,
    idleThresholdMs: string,
    maxRetries: string,
    retryMaxLen: string,
  ): Promise<ReclaimReply>;
  xstreamqRedrive(dlqStream: string, sourceStream: string, id: string): Promise<RedriveReply>;
}

/**
 * Register the atomic scripts on a client.
 *
 * Idempotent — `defineCommand` simply reassigns the method — so it is safe to
 * call on a duplicated connection.
 */
export const registerScripts = (client: Redis): ScriptedRedis => {
  client.defineCommand('xstreamqReclaim', { numberOfKeys: 3, lua: RECLAIM_LUA });
  client.defineCommand('xstreamqRedrive', { numberOfKeys: 2, lua: REDRIVE_LUA });
  return client as ScriptedRedis;
};
