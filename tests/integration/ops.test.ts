import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';

import { XStreamQ } from '../../src/client.js';
import { XStreamQError, UnredrivableError } from '../../src/errors.js';
import * as keys from '../../src/keys.js';
import { redisAvailable, testClient, TEST_REDIS_URL, uniqueStream } from '../helpers/redis.js';

const available = await redisAvailable();

describe.skipIf(!available)('the ops surface', () => {
  let dq: XStreamQ;
  let inspector: Redis;
  const created: string[] = [];

  /** A stream name whose whole key family is cleaned up afterwards. */
  const stream = (label: string, group = 'svc'): string => {
    const name = uniqueStream(label);
    created.push(keys.streamKey(name), keys.retryKey(name, group), keys.dlqKey(name, group));
    return name;
  };

  /** Publish n messages and read them once, leaving them all in the PEL. */
  const deliver = async (name: string, group: string, n: number): Promise<string[]> => {
    const ids: string[] = [];
    for (let i = 0; i < n; i++) ids.push(await dq.publish(name, { i }));

    await inspector.xgroup('CREATE', keys.streamKey(name), group, '0', 'MKSTREAM');
    await inspector.xreadgroup('GROUP', group, 'worker', 'COUNT', n, 'STREAMS', keys.streamKey(name), '>');
    return ids;
  };

  /** Write an entry straight into a DLQ, bypassing the reclaimer. */
  const seedDlq = async (name: string, group: string, fields: string[]): Promise<string> =>
    (await inspector.xadd(keys.dlqKey(name, group), '*', ...fields)) as string;

  beforeAll(async () => {
    inspector = testClient();
    await inspector.connect();
    dq = new XStreamQ({ url: TEST_REDIS_URL });
    await dq.start();
  });

  afterEach(async () => {
    if (created.length > 0) await inspector.del(...created.splice(0));
  });

  afterAll(async () => {
    await dq.stop();
    inspector.disconnect();
  });

  describe('pending', () => {
    it('counts what is delivered but not acked, and says who holds it', async () => {
      const name = stream('pending');
      const ids = await deliver(name, 'svc', 3);

      const summary = await dq.pending(name, 'svc');

      expect(summary.count).toBe(3);
      expect(summary.minId).toBe(ids[0]);
      expect(summary.maxId).toBe(ids[2]);
      expect(summary.consumers).toEqual([{ name: 'worker', count: 3 }]);
    });

    it('reports an empty PEL without inventing consumers', async () => {
      const name = stream('pending-empty');
      await inspector.xgroup('CREATE', keys.streamKey(name), 'svc', '0', 'MKSTREAM');

      const summary = await dq.pending(name, 'svc');

      expect(summary).toEqual({ count: 0, minId: undefined, maxId: undefined, consumers: [] });
    });

    // "Never created" and "nothing in flight" are different answers, and only one
    // of them means the subscriber is fine. Returning 0 for both is how a missing
    // consumer gets read as a healthy one.
    it('throws for a group that does not exist rather than reporting zero', async () => {
      const name = stream('pending-nogroup');
      await dq.publish(name, { id: 1 });

      await expect(dq.pending(name, 'nope')).rejects.toThrow(XStreamQError);
      await expect(dq.pending(name, 'nope')).rejects.toThrow(/no consumer group 'nope'/);
    });
  });

  describe('lag', () => {
    it('counts entries published but never delivered to the group', async () => {
      const name = stream('lag');
      await inspector.xgroup('CREATE', keys.streamKey(name), 'svc', '0', 'MKSTREAM');
      await dq.publish(name, { id: 1 });
      await dq.publish(name, { id: 2 });

      expect(await dq.lag(name, 'svc')).toBe(2);
    });

    it('drops to zero once the group has read them, acked or not', async () => {
      const name = stream('lag-read');
      await deliver(name, 'svc', 2);

      expect(await dq.lag(name, 'svc')).toBe(0);
      // Still in flight — lag is about delivery, pending is about completion.
      expect((await dq.pending(name, 'svc')).count).toBe(2);
    });

    it('throws for a group that does not exist', async () => {
      const name = stream('lag-nogroup');
      await dq.publish(name, { id: 1 });

      await expect(dq.lag(name, 'nope')).rejects.toThrow(XStreamQError);
    });
  });

  describe('depth', () => {
    it('reports all three streams in one call', async () => {
      const name = stream('depth');
      await deliver(name, 'svc', 2);
      await dq.publish(name, { id: 3 });
      await seedDlq(name, 'svc', ['b', '{"dead":true}', 'rc', '6']);

      const depth = await dq.depth(name, 'svc');

      expect(depth).toMatchObject({
        stream: name,
        group: 'svc',
        length: 3,
        pending: 2,
        lag: 1,
        retry: { length: 0, pending: 0 },
        dlq: { length: 1 },
      });
    });

    // A subscription that has never failed has no retry stream and no DLQ. A
    // depth report is the wrong place to fail over that.
    it('reports zeroes for streams and groups that do not exist yet', async () => {
      const name = stream('depth-fresh');

      const depth = await dq.depth(name, 'svc');

      expect(depth).toMatchObject({
        length: 0,
        pending: 0,
        lag: null,
        retry: { length: 0, pending: 0 },
        dlq: { length: 0 },
      });
    });
  });

  describe('compact', () => {
    it('removes entries every group has finished with', async () => {
      const name = stream('compact');
      const ids = await deliver(name, 'svc', 5);
      // Ack the first three; the last two stay in the PEL.
      await inspector.xack(keys.streamKey(name), 'svc', ...ids.slice(0, 3));

      const removed = await dq.compact(name);

      expect(removed).toBe(3);
      expect(await dq.streamLength(name)).toBe(2);
      const remaining = await dq.peek(name, { count: 10 });
      expect(remaining.map((m) => m.id)).toEqual(ids.slice(3));
    });

    it('keeps everything when nothing has been acked', async () => {
      const name = stream('compact-none');
      await deliver(name, 'svc', 3);

      expect(await dq.compact(name)).toBe(0);
      expect(await dq.streamLength(name)).toBe(3);
    });

    it('trims the whole stream once every entry is acked', async () => {
      const name = stream('compact-all');
      const ids = await deliver(name, 'svc', 3);
      await inspector.xack(keys.streamKey(name), 'svc', ...ids);

      expect(await dq.compact(name)).toBe(3);
      expect(await dq.streamLength(name)).toBe(0);
    });

    // An entry is only finished with once *every* group is done with it, so the
    // slowest group sets the floor. This is the fan-out case.
    it('respects the slowest group when two share a stream', async () => {
      const name = stream('compact-two-groups');
      created.push(keys.streamKey(name));
      const ids = await deliver(name, 'fast', 4);
      await inspector.xgroup('CREATE', keys.streamKey(name), 'slow', '0');
      await inspector.xreadgroup('GROUP', 'slow', 'w', 'COUNT', 2, 'STREAMS', keys.streamKey(name), '>');

      await inspector.xack(keys.streamKey(name), 'fast', ...ids);
      await inspector.xack(keys.streamKey(name), 'slow', ...ids.slice(0, 2));

      // 'slow' has only ever been delivered ids[0..1] and acked both, so it is
      // finished through ids[1] — but ids[2..3] are still its backlog.
      expect(await dq.compact(name)).toBe(2);
      expect((await dq.peek(name, { count: 10 })).map((m) => m.id)).toEqual(ids.slice(2));
    });

    // No group means no definition of "finished with": every entry is a potential
    // backlog for a subscriber that has not been created yet.
    it('leaves a stream with no consumer groups completely alone', async () => {
      const name = stream('compact-no-groups');
      await dq.publish(name, { id: 1 });
      await dq.publish(name, { id: 2 });

      expect(await dq.compact(name)).toBe(0);
      expect(await dq.streamLength(name)).toBe(2);
    });

    it('is a no-op on a stream that does not exist', async () => {
      expect(await dq.compact(uniqueStream('compact-missing'))).toBe(0);
    });

    it('compacts a retry stream through the same floor rule', async () => {
      const name = stream('compact-retry');
      const retryKey = keys.retryKey(name, 'svc');
      const retryGroup = keys.retryGroup('svc');

      const a = (await inspector.xadd(retryKey, '*', 'b', '{"i":1}', 'rc', '1')) as string;
      await inspector.xadd(retryKey, '*', 'b', '{"i":2}', 'rc', '1');
      await inspector.xgroup('CREATE', retryKey, retryGroup, '0');
      await inspector.xreadgroup('GROUP', retryGroup, 'w', 'COUNT', 2, 'STREAMS', retryKey, '>');
      await inspector.xack(retryKey, retryGroup, a);

      expect(await dq.compactRetry(name, 'svc')).toBe(1);
      expect(await inspector.xlen(retryKey)).toBe(1);
    });
  });

  describe('dlqMessages', () => {
    it('lists dead letters oldest first, decoded', async () => {
      const name = stream('dlq-list');
      await seedDlq(name, 'svc', ['b', '{"id":1}', 'rc', '6', 'oid', '7-0']);
      await seedDlq(name, 'svc', ['b', '{"id":2}', 'rc', '6']);

      const messages = await dq.dlqMessages(name, 'svc');

      expect(messages).toHaveLength(2);
      expect(messages.map((m) => m.body)).toEqual([{ id: 1 }, { id: 2 }]);
      expect(messages[0]?.retryCount).toBe(6);
      expect(messages[0]?.originalMessageId).toBe('7-0');
      expect(await dq.dlqLength(name, 'svc')).toBe(2);
    });

    // A poison dead letter is in the DLQ *because* it would not decode. If it
    // could break the listing, the DLQ would be unreadable exactly when it matters.
    it('keeps listing when one dead letter is undecodable', async () => {
      const name = stream('dlq-poison-list');
      await seedDlq(name, 'svc', ['b', 'not json at all']);
      await seedDlq(name, 'svc', ['b', '{"id":2}']);

      const messages = await dq.dlqMessages(name, 'svc');

      expect(messages).toHaveLength(2);
      expect(messages[0]?.body).toEqual({ b: 'not json at all' });
      expect(messages[1]?.body).toEqual({ id: 2 });
    });

    it('is empty for a subscription that has never dead-lettered', async () => {
      const name = stream('dlq-empty');

      expect(await dq.dlqMessages(name, 'svc')).toEqual([]);
      expect(await dq.dlqLength(name, 'svc')).toBe(0);
    });
  });

  describe('redrive', () => {
    it('republishes a dead letter as a fresh message and clears it from the DLQ', async () => {
      const name = stream('redrive');
      const dead = await seedDlq(name, 'svc', ['b', '{"id":9}', 'rc', '6', 'oid', '3-0', 'h', '{"t":"x"}']);

      const newId = await dq.redrive(name, 'svc', dead);

      expect(newId).toMatch(/^\d+-\d+$/);
      expect(await dq.dlqLength(name, 'svc')).toBe(0);

      const [republished] = await dq.peek(name, { count: 10 });
      expect(republished?.body).toEqual({ id: 9 });
      expect(republished?.headers).toEqual({ t: 'x' });
      // A redrive is a fresh publish: the retry history does not follow it back.
      expect(republished?.retryCount).toBe(0);
      expect(republished?.originalMessageId).toBeUndefined();
    });

    it('is an idempotent no-op for an entry that is already gone', async () => {
      const name = stream('redrive-gone');
      const dead = await seedDlq(name, 'svc', ['b', '{"id":1}']);
      await dq.redrive(name, 'svc', dead);

      expect(await dq.redrive(name, 'svc', dead)).toBeUndefined();
      expect(await dq.streamLength(name)).toBe(1);
    });

    // The DLQ is sacred: only an explicit purge may destroy a dead letter, and a
    // bodyless one is precisely the evidence a human needs.
    it('refuses a dead letter with no body and leaves it in place', async () => {
      const name = stream('redrive-poison');
      const dead = await seedDlq(name, 'svc', ['rc', '6', 'note', 'no body here']);

      await expect(dq.redrive(name, 'svc', dead)).rejects.toThrow(UnredrivableError);
      expect(await dq.dlqLength(name, 'svc')).toBe(1);
      expect(await dq.streamLength(name)).toBe(0);
    });
  });

  describe('redriveAll', () => {
    it('drains the whole DLQ and reports each id', async () => {
      const name = stream('redrive-all');
      const a = await seedDlq(name, 'svc', ['b', '{"id":1}']);
      const b = await seedDlq(name, 'svc', ['b', '{"id":2}']);

      const report = await dq.redriveAll(name, 'svc');

      expect(report.redriven.map((r) => r.id)).toEqual([a, b]);
      expect(report.gone).toEqual([]);
      expect(report.unredrivable).toEqual([]);
      expect(await dq.dlqLength(name, 'svc')).toBe(0);
      expect(await dq.streamLength(name)).toBe(2);
    });

    // One awkward message must not stall the batch — and because a poison entry
    // stays put, a scan that restarted from '-' would hand it back forever.
    it('redrives past a poison entry and terminates, leaving it behind', async () => {
      const name = stream('redrive-all-poison');
      const poison = await seedDlq(name, 'svc', ['rc', '6']);
      const good = await seedDlq(name, 'svc', ['b', '{"id":2}']);

      const report = await dq.redriveAll(name, 'svc');

      expect(report.unredrivable).toEqual([poison]);
      expect(report.redriven.map((r) => r.id)).toEqual([good]);
      expect(await dq.dlqLength(name, 'svc')).toBe(1);
    });

    it('stops at the limit', async () => {
      const name = stream('redrive-all-limit');
      await seedDlq(name, 'svc', ['b', '{"id":1}']);
      await seedDlq(name, 'svc', ['b', '{"id":2}']);
      await seedDlq(name, 'svc', ['b', '{"id":3}']);

      const report = await dq.redriveAll(name, 'svc', { limit: 2 });

      expect(report.redriven).toHaveLength(2);
      expect(await dq.dlqLength(name, 'svc')).toBe(1);
    });

    it('handles an empty DLQ', async () => {
      const name = stream('redrive-all-empty');

      expect(await dq.redriveAll(name, 'svc')).toEqual({ redriven: [], gone: [], unredrivable: [] });
    });
  });

  describe('purge', () => {
    it('deletes one dead letter and reports whether it was there', async () => {
      const name = stream('purge-one');
      const dead = await seedDlq(name, 'svc', ['b', '{"id":1}']);

      expect(await dq.purge(name, 'svc', dead)).toBe(true);
      expect(await dq.purge(name, 'svc', dead)).toBe(false);
      expect(await dq.dlqLength(name, 'svc')).toBe(0);
    });

    it('deletes everything and reports the count', async () => {
      const name = stream('purge-all');
      await seedDlq(name, 'svc', ['b', '{"id":1}']);
      await seedDlq(name, 'svc', ['rc', '6']);

      expect(await dq.purgeAll(name, 'svc')).toBe(2);
      expect(await dq.dlqLength(name, 'svc')).toBe(0);
    });

    // Purge is the only thing that may destroy a dead letter — including a poison
    // one that redrive deliberately refuses.
    it('is the escape hatch for an entry redrive will not touch', async () => {
      const name = stream('purge-poison');
      const poison = await seedDlq(name, 'svc', ['rc', '6']);

      await expect(dq.redrive(name, 'svc', poison)).rejects.toThrow(UnredrivableError);
      expect(await dq.purge(name, 'svc', poison)).toBe(true);
    });

    it('purges an empty DLQ without complaint', async () => {
      expect(await dq.purgeAll(uniqueStream('purge-empty'), 'svc')).toBe(0);
    });
  });
});

describe.skipIf(!available)('the registry', () => {
  let inspector: Redis;
  const registryKey = `xstreamq:registry:test:${process.pid}`;
  const created: string[] = [registryKey];

  beforeAll(async () => {
    inspector = testClient();
    await inspector.connect();
  });

  afterAll(async () => {
    await inspector.del(...created);
    inspector.disconnect();
  });

  it('records every (stream, group) a subscription is registered on', async () => {
    const name = uniqueStream('registry');
    created.push(keys.streamKey(name));
    const dq = new XStreamQ({ url: TEST_REDIS_URL, registryKey });

    await dq.subscribe(name, () => undefined, { group: 'svc' });
    await dq.start();

    try {
      expect(await dq.registered()).toContainEqual({ stream: name, group: 'svc' });
    } finally {
      await dq.stop();
    }
  });

  // The registry is a durable catalogue, not a liveness signal: you most need to
  // find the DLQ of a subscriber that is currently down.
  it('keeps a pair listed after the subscriber stops', async () => {
    const name = uniqueStream('registry-durable');
    created.push(keys.streamKey(name));

    const first = new XStreamQ({ url: TEST_REDIS_URL, registryKey });
    await first.subscribe(name, () => undefined, { group: 'svc' });
    await first.start();
    await first.stop();

    const second = new XStreamQ({ url: TEST_REDIS_URL, registryKey });
    await second.start();
    try {
      expect(await second.registered()).toContainEqual({ stream: name, group: 'svc' });
    } finally {
      await second.stop();
    }
  });

  it('records one member per pair however often it restarts', async () => {
    const name = uniqueStream('registry-dedupe');
    created.push(keys.streamKey(name));

    for (let i = 0; i < 3; i++) {
      const dq = new XStreamQ({ url: TEST_REDIS_URL, registryKey });
      await dq.subscribe(name, () => undefined, { group: 'svc' });
      await dq.start();
      await dq.stop();
    }

    const members = await inspector.smembers(registryKey);
    expect(members.filter((m) => m.includes(name))).toHaveLength(1);
  });

  // The set is shared and long-lived; a row from some future version must not
  // make the whole listing unreadable.
  it('skips members it cannot parse', async () => {
    await inspector.sadd(registryKey, 'written by something else');
    const dq = new XStreamQ({ url: TEST_REDIS_URL, registryKey });
    await dq.start();

    try {
      const entries = await dq.registered();
      expect(entries.every((e) => typeof e.stream === 'string' && typeof e.group === 'string')).toBe(true);
    } finally {
      await dq.stop();
    }
  });
});

describe.skipIf(!available)('health', () => {
  const created: string[] = [];
  let inspector: Redis;

  beforeAll(async () => {
    inspector = testClient();
    await inspector.connect();
  });

  afterEach(async () => {
    if (created.length > 0) await inspector.del(...created.splice(0));
  });

  afterAll(() => {
    inspector.disconnect();
  });

  it('is unhealthy before start and after stop', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });

    expect(await dq.healthy()).toBe(false);
    await dq.start();
    expect(await dq.healthy()).toBe(true);
    await dq.stop();
    expect(await dq.healthy()).toBe(false);
  });

  it('reports every consume loop, main and retry alike', async () => {
    const name = uniqueStream('health-consumers');
    created.push(keys.streamKey(name), keys.retryKey(name, 'svc'), keys.dlqKey(name, 'svc'));
    const dq = new XStreamQ({ url: TEST_REDIS_URL });

    await dq.subscribe(name, () => undefined, { group: 'svc', retryOnIdleMs: 60_000 });
    await dq.start();

    try {
      const report = await dq.health();

      expect(report.healthy).toBe(true);
      expect(report.redis).toBe('ok');
      expect(report.reclaimer).toBe('ok');
      expect(report.consumers.map((c) => c.group).sort()).toEqual(['svc', 'svc-retry']);
      expect(report.consumers.every((c) => c.alive)).toBe(true);
    } finally {
      await dq.stop();
    }
  });

  it('has no reclaimer to report when retries are off', async () => {
    const name = uniqueStream('health-no-retry');
    created.push(keys.streamKey(name));
    const dq = new XStreamQ({ url: TEST_REDIS_URL });

    await dq.subscribe(name, () => undefined, { group: 'svc' });
    await dq.start();

    try {
      const report = await dq.health();

      expect(report.reclaimer).toBe('none');
      expect(report.healthy).toBe(true);
    } finally {
      await dq.stop();
    }
  });
});
