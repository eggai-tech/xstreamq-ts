/**
 * Run accounting, kept in Redis rather than in a process's memory.
 *
 * Chaos mode SIGKILLs consumers. Anything a worker was holding in local
 * variables dies with it, so a ledger in memory would lose exactly the numbers
 * the chaos run exists to produce — and would lose them *in proportion to how
 * much chaos happened*, which is the worst possible bias. Everything here is
 * therefore written to Redis as it happens, and no worker holds unflushed state.
 *
 * The shape is chosen so recording costs **one round trip per delivery**:
 *
 *   seen     bitmap, seq → handled at least once
 *   dead     bitmap, seq → landed in the DLQ
 *   failed   bitmap, seq → the handler threw for it at least once
 *   dup      bitmap, seq → was delivered again after already being handled
 *   counters hash of raw volume counters
 *   latency  hash of 10ms buckets → end-to-end latency histogram
 *
 * Bitmaps because the interesting questions are all set operations over sequence
 * numbers, and Redis does those server-side: `|seen ∪ dead|` is how many messages
 * reached a terminal state, and `dead ∖ failed` is the one that matters most in
 * chaos mode — messages dead-lettered *without the handler ever failing*, i.e.
 * killed off by retry-budget exhaustion alone.
 *
 * Every write for one delivery is issued in a single `Promise.all` so ioredis's
 * auto-pipelining merges them into one round trip. That extra round trip is a
 * real cost — it roughly halves consumer throughput versus the in-memory ledger —
 * and it is the price of accounting that survives a kill. Throughput is measured
 * on the producer side anyway.
 */

import type { Redis } from 'ioredis';

const PREFIX = 'xstreamq:loadtest:';

export const KEYS = {
  seen: `${PREFIX}seen`,
  dead: `${PREFIX}dead`,
  failed: `${PREFIX}failed`,
  dup: `${PREFIX}dup`,
  counters: `${PREFIX}counters`,
  latency: `${PREFIX}latency`,
  progress: `${PREFIX}progress`,
  /** Scratch space for BITOP results; rewritten on every aggregation. */
  scratchResolved: `${PREFIX}scratch:resolved`,
  scratchDeadFailed: `${PREFIX}scratch:deadfailed`,
} as const;

/** 10ms buckets up to a minute. Finer than that is noise at these latencies. */
const BUCKET_MS = 10;
const MAX_BUCKET = 6_000;

const bucketOf = (ms: number): number => Math.min(MAX_BUCKET, Math.max(0, Math.round(ms / BUCKET_MS)));

/** The write side, used by each consumer process. */
export class WorkerLedger {
  readonly #redis: Redis;

  constructor(redis: Redis) {
    this.#redis = redis;
  }

  /**
   * A delivery whose handler succeeded.
   *
   * Called from *inside* the handler, so it lands before xstreamq acks. That
   * ordering is what makes duplicate detection meaningful: a worker killed
   * between this write and the ack will have the message redelivered, and the
   * `setbit` will then come back 1.
   */
  async success(seq: number, latencyMs: number): Promise<void> {
    const [previous] = await Promise.all([
      this.#redis.setbit(KEYS.seen, seq, 1),
      this.#redis.hincrby(KEYS.counters, 'delivered', 1),
      this.#redis.hincrby(KEYS.latency, String(bucketOf(latencyMs)), 1),
    ]);

    if (previous === 1) {
      await Promise.all([
        this.#redis.setbit(KEYS.dup, seq, 1),
        this.#redis.hincrby(KEYS.counters, 'duplicateDeliveries', 1),
      ]);
    }
  }

  /** A delivery whose handler threw — an injected failure, not a kill. */
  async failure(seq: number, latencyMs: number): Promise<void> {
    await Promise.all([
      this.#redis.setbit(KEYS.failed, seq, 1),
      this.#redis.hincrby(KEYS.counters, 'delivered', 1),
      this.#redis.hincrby(KEYS.counters, 'failedAttempts', 1),
      this.#redis.hincrby(KEYS.latency, String(bucketOf(latencyMs)), 1),
    ]);
  }

  async deadLettered(seq: number): Promise<void> {
    await Promise.all([
      this.#redis.setbit(KEYS.dead, seq, 1),
      this.#redis.hincrby(KEYS.counters, 'dlqEvents', 1),
    ]);
  }
}

/** One aggregated view of the whole run. */
export interface Tally {
  /** Every handler invocation, including redeliveries. */
  delivered: number;
  /** Distinct messages handled at least once. */
  succeeded: number;
  failedAttempts: number;
  /** DLQ callback firings. */
  dlqEvents: number;
  /** Distinct messages in the DLQ. */
  deadLettered: number;
  /** Distinct messages delivered again *after* already being handled. */
  duplicated: number;
  /**
   * Distinct messages dead-lettered whose handler never once threw.
   *
   * In chaos mode this is the headline: every one of these exhausted its retry
   * budget purely by being in flight on workers that kept getting killed.
   */
  deadLetteredNeverFailed: number;
  /** Distinct messages that reached a terminal state — handled or dead-lettered. */
  resolved: number;
  e2eP50Ms: number;
  e2eP99Ms: number;
}

/** The read side, used by the supervisor. */
export class LedgerReader {
  readonly #redis: Redis;

  constructor(redis: Redis) {
    this.#redis = redis;
  }

  /** Clear a previous run. Stale bitmaps would silently corrupt the next one. */
  async reset(): Promise<void> {
    await this.#redis.del(...Object.values(KEYS));
  }

  async read(): Promise<Tally> {
    // `resolved` is |seen ∪ dead| and `deadFailed` is |dead ∩ failed|, both
    // computed server-side — the alternative is shipping megabytes of bitmap to
    // the client once a second.
    await Promise.all([
      this.#redis.bitop('OR', KEYS.scratchResolved, KEYS.seen, KEYS.dead),
      this.#redis.bitop('AND', KEYS.scratchDeadFailed, KEYS.dead, KEYS.failed),
    ]);

    const [resolved, succeeded, deadLettered, duplicated, deadAndFailed, counters, latency] = await Promise.all([
      this.#redis.bitcount(KEYS.scratchResolved),
      this.#redis.bitcount(KEYS.seen),
      this.#redis.bitcount(KEYS.dead),
      this.#redis.bitcount(KEYS.dup),
      this.#redis.bitcount(KEYS.scratchDeadFailed),
      this.#redis.hgetall(KEYS.counters),
      this.#redis.hgetall(KEYS.latency),
    ]);

    const count = (field: string): number => Number(counters[field] ?? 0);

    return {
      delivered: count('delivered'),
      succeeded,
      failedAttempts: count('failedAttempts'),
      dlqEvents: count('dlqEvents'),
      deadLettered,
      duplicated,
      deadLetteredNeverFailed: deadLettered - deadAndFailed,
      resolved,
      e2eP50Ms: percentile(latency, 50),
      e2eP99Ms: percentile(latency, 99),
    };
  }

  /**
   * Set the `dead` bit for every message actually sitting in the DLQ stream.
   *
   * The `onDlq` callback is the live signal, but it fires in whichever worker's
   * reclaimer did the move — and that worker can be killed a moment later. The
   * DLQ stream itself is the authoritative record, so the final reconciliation
   * reads it directly rather than trusting the callbacks to have all landed.
   */
  async reconcileDlq(dlqKey: string): Promise<number> {
    let cursor = '-';
    let recovered = 0;

    for (;;) {
      const page: [string, string[]][] = await this.#redis.xrange(dlqKey, cursor, '+', 'COUNT', 500);
      if (page.length === 0) break;

      const writes: Promise<unknown>[] = [];
      for (const [, fields] of page) {
        const seq = seqOf(fields);
        if (seq !== undefined) writes.push(this.#redis.setbit(KEYS.dead, seq, 1));
      }
      const results = await Promise.all(writes);
      recovered += results.filter((previous) => previous === 0).length;

      const lastId = page[page.length - 1]?.[0];
      if (lastId === undefined || page.length < 500) break;
      cursor = `(${lastId}`;
    }

    return recovered;
  }
}

/** Pull the load-test sequence number out of a raw stream entry's field array. */
const seqOf = (fields: string[]): number | undefined => {
  for (let i = 0; i < fields.length; i += 2) {
    if (fields[i] !== 'b') continue;
    try {
      const seq = (JSON.parse(fields[i + 1] ?? '') as { seq?: unknown }).seq;
      return typeof seq === 'number' ? seq : undefined;
    } catch {
      // A body that will not parse is a poison message, which has no seq to
      // recover — the DLQ is exactly where it belongs.
      return undefined;
    }
  }
  return undefined;
};

const percentile = (buckets: Record<string, string>, p: number): number => {
  const entries = Object.entries(buckets)
    .map(([bucket, count]) => [Number(bucket), Number(count)] as const)
    .sort((a, b) => a[0] - b[0]);

  const total = entries.reduce((sum, [, count]) => sum + count, 0);
  if (total === 0) return 0;

  const target = Math.ceil((p / 100) * total);
  let cumulative = 0;
  for (const [bucket, count] of entries) {
    cumulative += count;
    if (cumulative >= target) return bucket * BUCKET_MS;
  }
  return MAX_BUCKET * BUCKET_MS;
};
