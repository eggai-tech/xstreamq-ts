import { describe, expect, it, vi } from 'vitest';
import type { Redis } from 'ioredis';

import { XStreamQ } from '../../src/client.js';
import { silentLogger, type Logger } from '../../src/logger.js';

/**
 * A client that answers everything `start()` and a subscription need.
 *
 * `duplicate()` returns the same fake, which is fine here: these tests are about
 * what `XStreamQ` does with the replies, not about the one-connection-per-loop
 * topology (that has its own tests against a real Redis).
 */
const fakeClient = (overrides: Record<string, unknown> = {}): Redis => {
  const client = {
    defineCommand: vi.fn(),
    sadd: vi.fn().mockResolvedValue(1),
    smembers: vi.fn().mockResolvedValue([]),
    xgroup: vi.fn().mockResolvedValue('OK'),
    // A blocking read that actually idles: one that returns instantly turns the
    // consume loop into a busy spin that allocates until the process dies.
    xreadgroup: vi.fn(async () => {
      await new Promise((resolve) => setTimeout(resolve, 5));
      return null;
    }),
    ping: vi.fn().mockResolvedValue('PONG'),
    quit: vi.fn().mockResolvedValue('OK'),
    disconnect: vi.fn(),
    ...overrides,
  };
  Object.assign(client, { duplicate: () => client as unknown as Redis });
  return client as unknown as Redis;
};

const collectingLogger = (): { logger: Logger; warnings: string[] } => {
  const warnings: string[] = [];
  return {
    logger: { ...silentLogger, warn: (message) => void warnings.push(message) },
    warnings,
  };
};

/**
 * DECISIONS #23: every retry knob throws without `retryOnIdleMs`.
 *
 * The failure this prevents is a subscriber that has carefully set `maxRetries`
 * and a backoff curve, believes it is covered, and in fact has no reclaimer at
 * all — so a failed delivery parks in the PEL forever. Every one of these options
 * is evidence the user *wanted* retries, so the honest answer is to say the
 * switch is off at registration rather than at 3am.
 */
describe('retry options require retryOnIdleMs', () => {
  const dq = (): XStreamQ => new XStreamQ();

  it.each([
    ['maxRetries', { maxRetries: 5 }],
    ['reclaimIntervalMs', { reclaimIntervalMs: 1_000 }],
    ['backoffMultiplier', { backoffMultiplier: 2 }],
    ['backoffMaxMs', { backoffMaxMs: 60_000 }],
    ['backoffJitter', { backoffJitter: 0.2 }],
    ['onDlq', { onDlq: () => undefined }],
  ])('rejects %s on its own', async (_label, extra) => {
    await expect(dq().subscribe('orders', () => undefined, { group: 'svc', ...extra })).rejects.toThrow(
      /require retryOnIdleMs/,
    );
  });

  it('accepts all of them once retryOnIdleMs is set', async () => {
    await expect(
      dq().subscribe('orders', () => undefined, {
        group: 'svc',
        retryOnIdleMs: 30_000,
        maxRetries: 5,
        reclaimIntervalMs: 1_000,
        backoffMultiplier: 2,
        backoffMaxMs: 60_000,
        backoffJitter: 0.2,
        onDlq: () => undefined,
      }),
    ).resolves.toBeUndefined();
  });

  // An explicit intent — retry forever, no DLQ — not an omission, so it is fine
  // on its own once the switch is on.
  it('accepts maxRetries: null as "retry forever"', async () => {
    await expect(
      dq().subscribe('orders', () => undefined, { group: 'svc', retryOnIdleMs: 30_000, maxRetries: null }),
    ).resolves.toBeUndefined();
  });
});

describe('retry option bounds', () => {
  const dq = (): XStreamQ => new XStreamQ();

  it.each([
    ['retryOnIdleMs at 0', { retryOnIdleMs: 0 }, /retryOnIdleMs must be > 0/],
    ['a negative retryOnIdleMs', { retryOnIdleMs: -1 }, /retryOnIdleMs must be > 0/],
    // 0 would busy-loop the reclaimer against Redis.
    ['reclaimIntervalMs at 0', { retryOnIdleMs: 1, reclaimIntervalMs: 0 }, /reclaimIntervalMs must be > 0/],
    ['maxRetries at 0', { retryOnIdleMs: 1, maxRetries: 0 }, /maxRetries must be >= 1/],
    // Below 1 would retry a message *faster* the more it fails.
    ['a backoffMultiplier below 1', { retryOnIdleMs: 1, backoffMultiplier: 0.5 }, /backoffMultiplier must be >= 1/],
    ['jitter above 1', { retryOnIdleMs: 1, backoffJitter: 1.5 }, /backoffJitter must be between 0 and 1/],
    ['negative jitter', { retryOnIdleMs: 1, backoffJitter: -0.1 }, /backoffJitter must be between 0 and 1/],
  ])('rejects %s', async (_label, extra, message) => {
    await expect(dq().subscribe('orders', () => undefined, { group: 'svc', ...extra })).rejects.toThrow(message);
  });

  it('rejects a duplicate (stream, group) on one instance', async () => {
    const queue = dq();
    await queue.subscribe('orders', () => undefined, { group: 'svc' });

    await expect(queue.subscribe('orders', () => undefined, { group: 'svc' })).rejects.toThrow(/already subscribed/);
  });
});

/**
 * H10: the registry write is best effort — but only for Redis errors.
 *
 * Enumeration is an ops convenience; message delivery is the product. A registry
 * write that fails must not stop a subscription going live. The easy mistake is
 * a blanket `catch {}`, which would also swallow a genuine bug in xstreamq and
 * report the queue as fine.
 */
describe('the registry write', () => {
  it('does not stop a subscription when Redis refuses it', async () => {
    const { logger, warnings } = collectingLogger();
    const sadd = vi.fn().mockRejectedValue(new Error('READONLY You can not write against a read only replica'));
    const dq = new XStreamQ({ redis: fakeClient({ sadd }), logger });

    await dq.subscribe('orders', () => undefined, { group: 'svc' });
    await expect(dq.start()).resolves.toBeUndefined();

    expect(sadd).toHaveBeenCalled();
    expect(warnings.join(' ')).toMatch(/registry write failed/);
    // The subscription is live regardless.
    expect((await dq.health()).consumers).toHaveLength(1);
    await dq.stop();
  });

  // A TypeError is our own bug, not Redis being unavailable. Writing it off as a
  // failed write is how it hides for as long as the queue keeps working.
  it('propagates a programmer error instead of swallowing it', async () => {
    const { logger, warnings } = collectingLogger();
    const sadd = vi.fn().mockRejectedValue(new TypeError('cannot read properties of undefined'));
    const dq = new XStreamQ({ redis: fakeClient({ sadd }), logger });

    await dq.subscribe('orders', () => undefined, { group: 'svc' });

    await expect(dq.start()).rejects.toBeInstanceOf(TypeError);
    expect(warnings).toEqual([]);
    await dq.stop();
  });

  it('skips registry members it cannot parse', async () => {
    const smembers = vi.fn().mockResolvedValue(['not json', '{"stream":"orders","group":"svc"}', '{"stream":1}']);
    const dq = new XStreamQ({ redis: fakeClient({ smembers }) });
    await dq.start();

    expect(await dq.registered()).toEqual([{ stream: 'orders', group: 'svc' }]);
    await dq.stop();
  });
});

/**
 * `healthy()` exists to go false. Testing only the green path proves nothing —
 * a readiness probe that cannot report a down Redis is worse than none, because
 * it keeps traffic pointed at a worker that is not consuming.
 */
describe('health when Redis is unreachable', () => {
  it('reports the connection as unreachable and the queue as unhealthy', async () => {
    const { logger, warnings } = collectingLogger();
    const ping = vi.fn().mockRejectedValue(new Error('Connection is closed.'));
    const dq = new XStreamQ({ redis: fakeClient({ ping }), logger });
    await dq.start();

    const report = await dq.health();

    expect(report.redis).toBe('unreachable');
    expect(report.healthy).toBe(false);
    // Still running as far as the process is concerned — which is the point.
    expect(report.running).toBe(true);
    expect(warnings.join(' ')).toMatch(/could not reach Redis/);
    expect(await dq.healthy()).toBe(false);

    await dq.stop();
  });

  it('is unhealthy before start, with nothing to probe', async () => {
    const report = await new XStreamQ({ redis: fakeClient() }).health();

    expect(report).toMatchObject({ healthy: false, running: false, redis: 'unreachable', reclaimer: 'none' });
    expect(report.consumers).toEqual([]);
  });

  it('is healthy with no subscriptions at all — a publisher-only client', async () => {
    const dq = new XStreamQ({ redis: fakeClient() });
    await dq.start();

    expect(await dq.healthy()).toBe(true);
    await dq.stop();
  });
});
