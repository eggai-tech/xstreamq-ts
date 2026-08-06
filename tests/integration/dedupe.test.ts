import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';

import { XStreamQ } from '../../src/client.js';
import * as keys from '../../src/keys.js';
import { silentLogger } from '../../src/logger.js';
import { redisAvailable, testClient, TEST_REDIS_URL, uniqueStream, waitFor } from '../helpers/redis.js';

const available = await redisAvailable();

describe.skipIf(!available)('dedupe', () => {
  let inspector: Redis;
  const created: string[] = [];
  const running: XStreamQ[] = [];

  /** A stream name whose whole key family is torn down afterwards. */
  const stream = (label: string, group = 'svc'): string => {
    const name = uniqueStream(label);
    created.push(keys.streamKey(name), keys.retryKey(name, group), keys.dlqKey(name, group));
    return name;
  };

  const markerKeys = async (name: string, group = 'svc'): Promise<string[]> =>
    inspector.keys(`${keys.dedupePrefix(name, group)}*`);

  const queue = (options: ConstructorParameters<typeof XStreamQ>[0] = {}): XStreamQ => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL, ...options });
    running.push(dq);
    return dq;
  };

  beforeAll(async () => {
    inspector = testClient();
    await inspector.connect();
  });

  afterEach(async () => {
    await Promise.allSettled(running.splice(0).map((dq) => dq.stop({ drainTimeoutMs: 100 })));

    const markers = await inspector.keys(`*dedupe*${process.pid}*`);
    const doomed = [...created.splice(0), ...markers];
    if (doomed.length > 0) await inspector.del(...doomed);
  });

  afterAll(() => {
    inspector.disconnect();
  });

  describe('the marker', () => {
    it('is written after a successful handler, keyed on the message id', async () => {
      const name = stream('marker');
      const dq = queue();
      const seen: string[] = [];

      await dq.subscribe(name, (msg) => void seen.push(msg.id), { group: 'svc', dedupeTtlMs: 60_000 });
      await dq.start();
      const id = await dq.publish(name, { id: 1 });

      await waitFor(() => seen.length === 1, { label: 'first delivery' });
      await waitFor(async () => (await markerKeys(name)).length === 1, { label: 'marker written' });

      // The value is the delivery that did the work — the first thing you want
      // when triaging "why was this skipped?".
      expect(await inspector.get(keys.dedupeKey(name, 'svc', id))).toBe(id);
    });

    it('carries the configured TTL', async () => {
      const name = stream('marker-ttl');
      const dq = queue();
      const seen: string[] = [];

      await dq.subscribe(name, (msg) => void seen.push(msg.id), { group: 'svc', dedupeTtlMs: 30_000 });
      await dq.start();
      const id = await dq.publish(name, { id: 1 });

      await waitFor(() => seen.length === 1);
      await waitFor(async () => (await inspector.pttl(keys.dedupeKey(name, 'svc', id))) > 0);

      const ttl = await inspector.pttl(keys.dedupeKey(name, 'svc', id));
      expect(ttl).toBeGreaterThan(25_000);
      expect(ttl).toBeLessThanOrEqual(30_000);
    });

    // A marker written before the handler would be a claim: crash mid-handler and
    // the redelivery skips work that never happened. Silent loss.
    it('is not written when the handler throws', async () => {
      const name = stream('marker-failure');
      const dq = queue();
      let attempts = 0;

      await dq.subscribe(
        name,
        () => {
          attempts += 1;
          throw new Error('nope');
        },
        { group: 'svc', dedupeTtlMs: 60_000 },
      );
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => attempts === 1, { label: 'handler ran and failed' });
      expect(await markerKeys(name)).toEqual([]);
    });

    it('is not written at all when dedupe is off', async () => {
      const name = stream('marker-off');
      const dq = queue();
      const seen: string[] = [];

      await dq.subscribe(name, (msg) => void seen.push(msg.id), { group: 'svc' });
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => seen.length === 1);
      expect(await markerKeys(name)).toEqual([]);
    });
  });

  /**
   * The window dedupe exists to close, and the contrast that proves it works.
   *
   * A handler that completed but whose ack never landed leaves a fully processed
   * message in the PEL, and the reclaimer retries it in good faith. It arrives as
   * a **new entry stamped with `oid`** — xstreamq's loops read with `>`, which
   * never returns a pending entry, so every redelivery is a fresh entry carrying
   * the original id. That stamped copy is what these tests write.
   */
  describe('a redelivery of work that was already done', () => {
    /** Handle a message, then feed back the copy a reclaim would produce. */
    const handlerRuns = async (label: string, dedupeTtlMs: number | undefined): Promise<string[]> => {
      const name = stream(label);
      const dq = queue();
      const handled: string[] = [];

      await dq.subscribe(name, (msg) => void handled.push(msg.id), {
        group: 'svc',
        ...(dedupeTtlMs === undefined ? {} : { dedupeTtlMs }),
      });
      await dq.start();

      const id = await dq.publish(name, { id: 1 });
      await waitFor(() => handled.length === 1, { label: `${label}: first delivery` });

      await inspector.xadd(keys.streamKey(name), '*', 'b', '{"id":1}', 'rc', '1', 'oid', id);
      // Either outcome ends with an empty PEL — handled and acked, or skipped and
      // acked. Waiting on that is what makes the run-count assertion meaningful.
      await waitFor(async () => (await inspector.xpending(keys.streamKey(name), 'svc'))[0] === 0, {
        label: `${label}: redelivery acked`,
      });

      return handled;
    };

    it('runs the handler a second time when dedupe is off', async () => {
      expect(await handlerRuns('redelivery-off', undefined)).toHaveLength(2);
    });

    // The same redelivery, acked without the handler ever seeing it. Leaving it
    // pending instead would get it reclaimed, retried and eventually
    // dead-lettered — a successfully processed message turned into a dead letter.
    it('acks it without re-running the handler when dedupe is on', async () => {
      expect(await handlerRuns('redelivery-on', 60_000)).toHaveLength(1);
    });
  });

  describe('markers shared between the main and retry consumers', () => {
    // The main and retry consumers run on different groups. Keying markers on the
    // base group is what makes a message handled on the main stream dedupe its
    // own retry-stream copy — the redelivery most worth catching.
    it('uses one namespace for both, keyed on the base group', async () => {
      const name = stream('shared');
      const dq = queue();

      await dq.subscribe(name, () => undefined, {
        group: 'svc',
        dedupeTtlMs: 600_000,
        retryOnIdleMs: 300_000,
      });
      await dq.start();
      const id = await dq.publish(name, { id: 1 });

      await waitFor(async () => (await markerKeys(name)).length === 1);
      const [marker] = await markerKeys(name);

      expect(marker).toBe(keys.dedupeKey(name, 'svc', id));
      expect(marker).not.toContain(keys.retryGroup('svc'));
    });

    // dedupId is the ORIGINAL id: a retry-stream copy has its own entry id, so
    // keying on that would never match the marker the main delivery wrote.
    it('matches a retry-stream copy against the original delivery', async () => {
      const name = stream('shared-retry');
      const dq = queue();
      const handled: string[] = [];

      await dq.subscribe(name, (msg) => void handled.push(msg.dedupId), {
        group: 'svc',
        dedupeTtlMs: 600_000,
        retryOnIdleMs: 300_000,
      });
      await dq.start();
      const id = await dq.publish(name, { id: 1 });
      await waitFor(() => handled.length === 1);

      // A retry-stream copy of that message, stamped with `oid` as the reclaimer
      // would stamp it, arriving on its own id.
      await inspector.xadd(keys.retryKey(name, 'svc'), '*', 'b', '{"id":1}', 'rc', '1', 'oid', id);

      await waitFor(async () => (await inspector.xlen(keys.retryKey(name, 'svc'))) === 1 && handled.length === 1, {
        label: 'retry copy delivered',
      });
      // Give the retry consumer room to have got it wrong.
      await new Promise((resolve) => setTimeout(resolve, 300));

      expect(handled).toEqual([id]);
      const retrySummary = (await inspector.xpending(keys.retryKey(name, 'svc'), 'svc-retry')) as [
        number,
        ...unknown[],
      ];
      expect(retrySummary[0], 'the retry copy was acked, not left pending').toBe(0);
    });
  });

  describe('validation', () => {
    it('rejects a non-positive dedupeTtlMs', async () => {
      await expect(
        new XStreamQ().subscribe('orders', () => undefined, { group: 'svc', dedupeTtlMs: 0 }),
      ).rejects.toThrow(/dedupeTtlMs/);
    });

    it('warns when the TTL cannot outlive the retry window', async () => {
      const warnings: string[] = [];
      const dq = new XStreamQ({
        logger: { ...silentLogger, warn: (message) => void warnings.push(message) },
      });

      await dq.subscribe('orders', () => undefined, {
        group: 'svc',
        retryOnIdleMs: 30_000,
        maxRetries: 5,
        dedupeTtlMs: 1_000,
      });

      expect(warnings.join(' ')).toMatch(/retry window/);
    });

    it('warns that no finite TTL covers unlimited retries', async () => {
      const warnings: string[] = [];
      const dq = new XStreamQ({
        logger: { ...silentLogger, warn: (message) => void warnings.push(message) },
      });

      await dq.subscribe('orders', () => undefined, {
        group: 'svc',
        retryOnIdleMs: 30_000,
        maxRetries: null,
        dedupeTtlMs: 86_400_000,
      });

      expect(warnings.join(' ')).toMatch(/unlimited retries/);
    });

    it('stays quiet when the TTL comfortably covers the window', async () => {
      const warnings: string[] = [];
      const dq = new XStreamQ({
        logger: { ...silentLogger, warn: (message) => void warnings.push(message) },
      });

      await dq.subscribe('orders', () => undefined, {
        group: 'svc',
        retryOnIdleMs: 30_000,
        maxRetries: 5,
        dedupeTtlMs: 86_400_000,
      });

      expect(warnings).toEqual([]);
    });
  });
});
