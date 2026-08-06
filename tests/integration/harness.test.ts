import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';

import { redisAvailable, testClient, TEST_REDIS_URL, uniqueStream } from '../helpers/redis.js';

// M1 has no library code to integration-test yet. What this does test is the
// harness every later milestone depends on: that the test Redis is reachable and
// new enough for the features xstreamq needs, and that the suite skips cleanly
// instead of failing when it is not.
const available = await redisAvailable();

describe.skipIf(!available)(`integration harness (${TEST_REDIS_URL})`, () => {
  let client: Redis;
  const stream = uniqueStream('harness');

  beforeAll(() => {
    client = testClient();
  });

  afterAll(async () => {
    await client.del(stream).catch(() => undefined);
    client.disconnect();
  });

  it('runs Redis >= 6.2 — the floor for the reclaimer’s exclusive XPENDING ranges', async () => {
    const info = await client.info('server');
    const version = /redis_version:(\d+)\.(\d+)/.exec(info);
    expect(version).not.toBeNull();

    const [major, minor] = [Number(version?.[1]), Number(version?.[2])];
    expect(major * 100 + minor).toBeGreaterThanOrEqual(602);
  });

  it('has AOF on — the durability posture the no-loss guarantees assume', async () => {
    expect(await client.config('GET', 'appendonly')).toEqual(['appendonly', 'yes']);
  });

  it('round-trips a stream entry', async () => {
    const id = await client.xadd(stream, '*', 'b', '{"id":1}');
    expect(id).toMatch(/^\d+-\d+$/);
    expect(await client.xrange(stream, '-', '+')).toEqual([[id, ['b', '{"id":1}']]]);
  });
});

describe.runIf(!available)('integration harness', () => {
  it('skips when Redis is unreachable', () => {
    expect(available).toBe(false);
  });
});
