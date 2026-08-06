import { afterEach, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';

import { XStreamQ } from '../../src/client.js';
import { decodeLenient } from '../../src/envelope.js';
import * as keys from '../../src/keys.js';
import { silentLogger } from '../../src/logger.js';
import { Reclaimer, type ReclaimerConfig } from '../../src/reclaimer.js';
import { fieldsToObject, type RawEntry } from '../../src/replies.js';
import { pendingCount, redisAvailable, testClient, TEST_REDIS_URL, uniqueStream, waitFor } from '../helpers/redis.js';

const available = await redisAvailable();

describe.skipIf(!available)('the reclaimer', () => {
  const clients: Redis[] = [];
  const streams: string[] = [];
  let inspector: Redis | undefined;

  const inspect = async (): Promise<Redis> => {
    if (inspector === undefined) {
      inspector = testClient();
      await inspector.connect();
      clients.push(inspector);
    }
    return inspector;
  };

  const stream = (label: string): string => {
    const name = uniqueStream(label);
    streams.push(name);
    return name;
  };

  /** A connected client, tracked for teardown. */
  const freshClient = async (): Promise<Redis> => {
    const client = testClient();
    await client.connect();
    clients.push(client);
    return client;
  };

  /** A reclaimer driven by hand, so a scan happens exactly when the test says. */
  const reclaimerFor = async (): Promise<Reclaimer> => new Reclaimer(await freshClient(), silentLogger);

  const configFor = (name: string, overrides: Partial<ReclaimerConfig> = {}): ReclaimerConfig => ({
    stream: keys.streamKey(name),
    group: 'svc',
    retryStream: keys.retryKey(name, 'svc'),
    dlqStream: keys.dlqKey(name, 'svc'),
    minIdleMs: 0,
    intervalMs: 60_000,
    maxRetries: 2,
    retryMaxLen: undefined,
    onDlq: undefined,
    backoffMultiplier: 1,
    backoffMaxMs: undefined,
    backoffJitter: 0,
    ...overrides,
  });

  /** Publish, read it into the PEL, and leave it there un-acked — a failed handler. */
  const stuckEntry = async (name: string, body: unknown = { id: 1 }): Promise<string> => {
    const client = await inspect();
    const key = keys.streamKey(name);

    await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
    const id = await client.xadd(key, '*', 'b', JSON.stringify(body), 'rc', '0');
    await client.xreadgroup('GROUP', 'svc', 'worker', 'COUNT', 10, 'STREAMS', key, '>');
    return id ?? '';
  };

  const entriesOf = async (key: string): Promise<{ id: string; body: unknown; retryCount: number }[]> => {
    const client = await inspect();
    const raw = (await client.xrange(key, '-', '+')) as RawEntry[];
    return raw.map(([id, fields]) => {
      const message = decodeLenient(id, fieldsToObject(fields));
      return { id, body: message.body, retryCount: message.retryCount };
    });
  };

  afterEach(async () => {
    if (streams.length > 0) {
      const client = await inspect();
      await client.del(
        ...streams
          .splice(0)
          .flatMap((name) => [keys.streamKey(name), keys.retryKey(name, 'svc'), keys.dlqKey(name, 'svc')]),
      );
    }
    for (const client of clients.splice(0)) client.disconnect();
    inspector = undefined;
  });

  describe('the move to the retry stream', () => {
    it('moves a stuck entry, bumps rc, and acks the source', async () => {
      const name = stream('reclaim');
      const originalId = await stuckEntry(name);

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect(outcomes).toEqual([{ action: 'retry', id: originalId, retryCount: 1 }]);

      const retried = await entriesOf(keys.retryKey(name, 'svc'));
      expect(retried).toHaveLength(1);
      expect(retried[0]?.body).toEqual({ id: 1 });
      expect(retried[0]?.retryCount).toBe(1);

      // Acked on the source in the same atomic step, so no duplicate on restart.
      expect(await pendingCount(await inspect(), keys.streamKey(name), 'svc')).toBe(0);
    });

    it('stamps the original id on the first reclaim', async () => {
      const name = stream('oid');
      const originalId = await stuckEntry(name);

      await (await reclaimerFor()).reclaimOnce(configFor(name));

      const [retried] = await entriesOf(keys.retryKey(name, 'svc'));
      const client = await inspect();
      const raw = (await client.xrange(keys.retryKey(name, 'svc'), '-', '+')) as RawEntry[];

      expect(fieldsToObject(raw[0]?.[1] ?? [])['oid']).toBe(originalId);
      // The retry-stream id differs from the original, which is exactly why oid exists.
      expect(retried?.id).not.toBe(originalId);
    });

    it('leaves the body untouched — the Lua never decodes it', async () => {
      const name = stream('body');
      const body = { nested: { deep: [1, 2, { x: null }] }, unicode: 'ü', big: 9007199254740991 };
      await stuckEntry(name, body);

      await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect((await entriesOf(keys.retryKey(name, 'svc')))[0]?.body).toEqual(body);
    });

    it('does nothing when nothing is pending', async () => {
      const name = stream('quiet');
      const client = await inspect();
      await client.xgroup('CREATE', keys.streamKey(name), 'svc', '$', 'MKSTREAM').catch(() => undefined);

      expect(await (await reclaimerFor()).reclaimOnce(configFor(name))).toEqual([]);
    });

    // The race the atomic re-check exists to lose safely: the live consumer acks
    // late, between our scan and our call.
    it('skips an entry that is not idle enough', async () => {
      const name = stream('not-idle');
      await stuckEntry(name);

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name, { minIdleMs: 60_000 }));

      expect(outcomes).toEqual([]);
      expect(await pendingCount(await inspect(), keys.streamKey(name), 'svc')).toBe(1);
    });
  });

  describe('the route to the DLQ', () => {
    it('sends a message to the DLQ once it exceeds maxRetries', async () => {
      const name = stream('dlq');
      const reclaimer = await reclaimerFor();
      const config = configFor(name, { maxRetries: 2 });
      await stuckEntry(name);

      // Attempt 1: main stream → retry stream.
      expect((await reclaimer.reclaimOnce(config))[0]?.action).toBe('retry');

      // Subsequent attempts happen on the retry stream's own PEL.
      const retryConfig = configFor(name, {
        stream: keys.retryKey(name, 'svc'),
        group: 'svc-retry',
        maxRetries: 2,
      });
      const client = await inspect();
      const retryKey = keys.retryKey(name, 'svc');
      await client.xgroup('CREATE', retryKey, 'svc-retry', '0', 'MKSTREAM').catch(() => undefined);

      await client.xreadgroup('GROUP', 'svc-retry', 'w', 'COUNT', 10, 'STREAMS', retryKey, '>');
      expect((await reclaimer.reclaimOnce(retryConfig))[0]).toMatchObject({ action: 'retry', retryCount: 2 });

      await client.xreadgroup('GROUP', 'svc-retry', 'w', 'COUNT', 10, 'STREAMS', retryKey, '>');
      expect((await reclaimer.reclaimOnce(retryConfig))[0]).toMatchObject({ action: 'dlq', retryCount: 3 });

      const dead = await entriesOf(keys.dlqKey(name, 'svc'));
      expect(dead).toHaveLength(1);
      expect(dead[0]?.body).toEqual({ id: 1 });
      expect(dead[0]?.retryCount).toBe(3);
    });

    it('retries forever and never opens a DLQ when maxRetries is unlimited', async () => {
      const name = stream('forever');
      await stuckEntry(name);

      const outcomes = await (
        await reclaimerFor()
      ).reclaimOnce(configFor(name, { maxRetries: undefined, dlqStream: undefined }));

      expect(outcomes[0]?.action).toBe('retry');
      expect(await (await inspect()).exists(keys.dlqKey(name, 'svc'))).toBe(0);
    });

    it('calls onDlq with the body, the original id, and the count', async () => {
      const name = stream('on-dlq');
      const calls: [unknown, string, number][] = [];
      const originalId = await stuckEntry(name, { order: 7 });

      await (
        await reclaimerFor()
      ).reclaimOnce(
        configFor(name, {
          maxRetries: 0,
          onDlq: (body, id, count) => void calls.push([body, id, count]),
        }),
      );

      expect(calls).toEqual([[{ order: 7 }, originalId, 1]]);
    });

    it('survives an onDlq callback that throws', async () => {
      const name = stream('on-dlq-throws');
      await stuckEntry(name);

      const outcomes = await (
        await reclaimerFor()
      ).reclaimOnce(
        configFor(name, {
          maxRetries: 0,
          onDlq: () => {
            throw new Error('callback exploded');
          },
        }),
      );

      // The move still happened; only the callback failed.
      expect(outcomes[0]?.action).toBe('dlq');
      expect(await entriesOf(keys.dlqKey(name, 'svc'))).toHaveLength(1);
    });
  });

  // Only a missing body is poison. A missing or non-numeric rc is not — the
  // envelope is an open contract and the codec defaults it to 0, so the Lua must
  // agree or the first failure would skip every retry.
  describe('poison routing', () => {
    it('sends a bodyless entry straight to the DLQ, without a retry hop', async () => {
      const name = stream('poison');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      await client.xadd(key, '*', 'garbage', 'no body here');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect(outcomes[0]?.action).toBe('poison_dlq');
      expect(await entriesOf(keys.dlqKey(name, 'svc'))).toHaveLength(1);
      expect(await pendingCount(client, key, 'svc')).toBe(0);
    });

    /**
     * The only path in xstreamq that loses a message, so it gets a test that says
     * so out loud.
     *
     * An entry trimmed out of the stream while still pending leaves a dangling
     * PEL reference pointing at nothing. The reclaimer cannot redeliver what is
     * gone, so it clears the reference and logs loudly — the alternative is a PEL
     * entry that is retried forever and never resolves.
     *
     * It only happens when an operator has capped a stream below its own
     * in-flight backlog, which is exactly why `retryMaxLen` defaults to no trim.
     */
    it('clears the PEL and reports loss for an entry trimmed while pending', async () => {
      const name = stream('gone');
      const client = await inspect();
      const key = keys.streamKey(name);
      const id = await stuckEntry(name);

      // What a MAXLEN cap would have done to an entry still in flight.
      await client.xdel(key, id);

      const warnings: string[] = [];
      const reclaimer = new Reclaimer(await freshClient(), {
        ...silentLogger,
        warn: (message) => void warnings.push(message),
      });
      const outcomes = await reclaimer.reclaimOnce(configFor(name));

      expect(outcomes).toEqual([{ action: 'gone', id, retryCount: 0 }]);
      // The dangling reference is cleared, or it would be retried forever.
      expect(await pendingCount(client, key, 'svc')).toBe(0);
      expect(warnings.join(' ')).toMatch(/LOST/);
      // Nothing was invented in its place.
      expect(await entriesOf(keys.retryKey(name, 'svc'))).toHaveLength(0);
      expect(await entriesOf(keys.dlqKey(name, 'svc'))).toHaveLength(0);
    });

    it('drops a bodyless entry loudly when there is no DLQ', async () => {
      const name = stream('poison-drop');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      await client.xadd(key, '*', 'garbage', 'still no body');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name, { dlqStream: undefined }));

      expect(outcomes[0]?.action).toBe('poison_drop');
      expect(await pendingCount(client, key, 'svc')).toBe(0);
    });

    it('treats a bare body-only entry as retryable at rc 0, not as poison', async () => {
      const name = stream('foreign');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      // A foreign producer that knows nothing about rc.
      await client.xadd(key, '*', 'b', '{"from":"elsewhere"}');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect(outcomes[0]).toMatchObject({ action: 'retry', retryCount: 1 });
      expect((await entriesOf(keys.retryKey(name, 'svc')))[0]?.body).toEqual({ from: 'elsewhere' });
    });

    /**
     * The Lua's `rc` parsing has to accept exactly what the codec accepts.
     *
     * A bare `tonumber()` reads all of these as numbers where the codec defaults
     * them to 0, and every disagreement is a routing bug. The negative is the one
     * that costs messages: `rc + 1` climbing from below zero never crosses
     * `max_retries`, so the entry retries forever and `maxRetries` silently stops
     * applying to it.
     */
    it.each([
      ['negative', '-5'],
      ['whitespace-padded', ' 3'],
      ['hexadecimal', '0x10'],
      ['exponent', '1e3'],
      ['fractional', '2.5'],
      ['non-numeric', 'abc'],
    ])('reads a %s rc as 0, exactly as the codec does', async (label, rc) => {
      const name = stream(`rc-${label}`);
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      await client.xadd(key, '*', 'b', '{"id":1}', 'rc', rc);
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect(outcomes[0]).toMatchObject({ action: 'retry', retryCount: 1 });
      // And the copy carries a repaired field, so the bad value does not persist.
      expect((await entriesOf(keys.retryKey(name, 'svc')))[0]?.retryCount).toBe(1);
    });

    // The whole point: a negative rc must still reach the DLQ. Read as-is it
    // would climb -4, -3, -2 … and never get there.
    it('still dead-letters an entry whose rc started negative', async () => {
      const name = stream('rc-negative-dlq');
      const client = await inspect();
      const key = keys.streamKey(name);
      const reclaimer = await reclaimerFor();
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      await client.xadd(key, '*', 'b', '{"id":1}', 'rc', '-999999');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      // maxRetries 2, so: rc 0 → 1 → 2 → 3, and 3 exceeds the cap.
      expect((await reclaimer.reclaimOnce(configFor(name)))[0]).toMatchObject({ action: 'retry', retryCount: 1 });

      const retryConfig = configFor(name, {
        stream: keys.retryKey(name, 'svc'),
        group: 'svc-retry',
        retryStream: keys.retryKey(name, 'svc'),
      });
      await client.xgroup('CREATE', keys.retryKey(name, 'svc'), 'svc-retry', '0').catch(() => undefined);
      await client.xreadgroup('GROUP', 'svc-retry', 'w', 'COUNT', 10, 'STREAMS', keys.retryKey(name, 'svc'), '>');
      expect((await reclaimer.reclaimOnce(retryConfig))[0]).toMatchObject({ action: 'retry', retryCount: 2 });

      await client.xreadgroup('GROUP', 'svc-retry', 'w', 'COUNT', 10, 'STREAMS', keys.retryKey(name, 'svc'), '>');
      expect((await reclaimer.reclaimOnce(retryConfig))[0]).toMatchObject({ action: 'dlq', retryCount: 3 });

      expect(await entriesOf(keys.dlqKey(name, 'svc'))).toHaveLength(1);
    });
  });

  describe('scanning', () => {
    it('reclaims every entry in a batch', async () => {
      const name = stream('many');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      for (let i = 0; i < 25; i += 1) await client.xadd(key, '*', 'b', `{"i":${i}}`, 'rc', '0');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 100, 'STREAMS', key, '>');

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect(outcomes).toHaveLength(25);
      expect(await entriesOf(keys.retryKey(name, 'svc'))).toHaveLength(25);
      expect(await pendingCount(client, key, 'svc')).toBe(0);
    });

    // Pagination uses exclusive ranges, so an off-by-one would either re-read or
    // skip an entry at every page boundary.
    it('pages past 100 entries without losing or repeating any', async () => {
      const name = stream('paged');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      for (let i = 0; i < 250; i += 1) await client.xadd(key, '*', 'b', `{"i":${i}}`, 'rc', '0');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 500, 'STREAMS', key, '>');

      const outcomes = await (await reclaimerFor()).reclaimOnce(configFor(name));

      expect(outcomes).toHaveLength(250);
      expect(new Set(outcomes.map((o) => o.id)).size).toBe(250);
      expect(await pendingCount(client, key, 'svc')).toBe(0);
    });
  });

  describe('backoff in a scan', () => {
    it('leaves an escalated entry alone until its own threshold is reached', async () => {
      const name = stream('backoff');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      // rc 3 with a multiplier of 2 means a threshold of 8 x minIdleMs.
      await client.xadd(key, '*', 'b', '{"id":1}', 'rc', '3');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      const config = configFor(name, { minIdleMs: 1, backoffMultiplier: 2, backoffMaxMs: 60_000 });
      expect(await (await reclaimerFor()).reclaimOnce(config)).toEqual([]);
      expect(await pendingCount(client, key, 'svc')).toBe(1);
    });

    it('reclaims once the escalated threshold is met', async () => {
      const name = stream('backoff-due');
      const client = await inspect();
      const key = keys.streamKey(name);
      await client.xgroup('CREATE', key, 'svc', '$', 'MKSTREAM').catch(() => undefined);
      await client.xadd(key, '*', 'b', '{"id":1}', 'rc', '3');
      await client.xreadgroup('GROUP', 'svc', 'w', 'COUNT', 10, 'STREAMS', key, '>');

      // minIdleMs 0 means the escalated threshold is 0 too — due immediately.
      // maxRetries has to stay above rc, or this would route to the DLQ instead.
      const config = configFor(name, { minIdleMs: 0, backoffMultiplier: 2, maxRetries: 10 });

      expect((await (await reclaimerFor()).reclaimOnce(config))[0]).toMatchObject({ action: 'retry', retryCount: 4 });
    });
  });
});

// The end-to-end guarantee, driven through the public API rather than by hand.
describe.skipIf(!available)('retry and DLQ end to end', () => {
  const streams: string[] = [];
  let inspector: Redis | undefined;

  const inspect = async (): Promise<Redis> => {
    if (inspector === undefined) {
      inspector = testClient();
      await inspector.connect();
    }
    return inspector;
  };

  afterEach(async () => {
    if (streams.length > 0) {
      const client = await inspect();
      await client.del(
        ...streams
          .splice(0)
          .flatMap((name) => [keys.streamKey(name), keys.retryKey(name, 'svc'), keys.dlqKey(name, 'svc')]),
      );
    }
    inspector?.disconnect();
    inspector = undefined;
  });

  const stream = (label: string): string => {
    const name = uniqueStream(label);
    streams.push(name);
    return name;
  };

  it('redelivers a failed message, then gives up on it into the DLQ', async () => {
    const name = stream('e2e');
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    const attempts: number[] = [];
    const dead: [unknown, string, number][] = [];

    await dq.subscribe(
      name,
      (msg) => {
        attempts.push(msg.retryCount);
        throw new Error('always fails');
      },
      {
        group: 'svc',
        blockMs: 50,
        retryOnIdleMs: 50,
        reclaimIntervalMs: 100,
        maxRetries: 2,
        onDlq: (body, id, count) => void dead.push([body, id, count]),
      },
    );

    await dq.start();
    const publishedId = await dq.publish(name, { id: 'doomed' });

    await waitFor(() => dead.length === 1, { timeoutMs: 20_000, label: 'message reached the DLQ' });

    // 1 original delivery + 2 retries before it is given up on.
    expect(attempts).toEqual([0, 1, 2]);
    expect(dead[0]?.[0]).toEqual({ id: 'doomed' });
    // The original id, not the retry-stream id it died under.
    expect(dead[0]?.[1]).toBe(publishedId);
    expect(dead[0]?.[2]).toBe(3);

    const client = await inspect();
    const dlq = (await client.xrange(keys.dlqKey(name, 'svc'), '-', '+')) as RawEntry[];
    expect(dlq).toHaveLength(1);

    await dq.stop({ drainTimeoutMs: 100 });
  });

  it('stops retrying as soon as the handler succeeds', async () => {
    const name = stream('recovers');
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    const attempts: number[] = [];

    await dq.subscribe(
      name,
      (msg) => {
        attempts.push(msg.retryCount);
        if (msg.retryCount === 0) throw new Error('fails once');
      },
      { group: 'svc', blockMs: 50, retryOnIdleMs: 50, reclaimIntervalMs: 100, maxRetries: 5 },
    );

    await dq.start();
    await dq.publish(name, { id: 'flaky' });

    await waitFor(() => attempts.length === 2, { timeoutMs: 20_000, label: 'retried once' });

    const client = await inspect();
    await waitFor(async () => (await pendingCount(client, keys.retryKey(name, 'svc'), 'svc-retry')) === 0, {
      timeoutMs: 20_000,
      label: 'the retry was acked',
    });

    expect(attempts).toEqual([0, 1]);
    expect(await client.exists(keys.dlqKey(name, 'svc'))).toBe(0);

    await dq.stop({ drainTimeoutMs: 100 });
  });

  // Without retryOnIdleMs there is no reclaimer at all — the sharpest default in
  // the library, so it gets a test that says so out loud.
  it('never retries when retryOnIdleMs is not set: the message parks in the PEL', async () => {
    const name = stream('no-retries');
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    const attempts: number[] = [];

    await dq.subscribe(
      name,
      () => {
        attempts.push(1);
        throw new Error('fails');
      },
      { group: 'svc', blockMs: 50 },
    );

    await dq.start();
    await dq.publish(name, { id: 1 });

    const client = await inspect();
    await waitFor(async () => (await pendingCount(client, keys.streamKey(name), 'svc')) === 1, {
      label: 'the failed message is pending',
    });

    await new Promise((resolve) => setTimeout(resolve, 500));

    expect(attempts).toEqual([1]);
    expect(await client.exists(keys.retryKey(name, 'svc'))).toBe(0);
    expect(await pendingCount(client, keys.streamKey(name), 'svc')).toBe(1);

    await dq.stop({ drainTimeoutMs: 100 });
  });
});
