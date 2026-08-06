import { describe, expect, it, vi } from 'vitest';
import type { Redis } from 'ioredis';

import { XStreamQ } from '../../src/client.js';
import { Consumer, type Handler } from '../../src/consumer.js';
import { XStreamQError } from '../../src/errors.js';
import { silentLogger } from '../../src/logger.js';
import { sleep } from '../../src/timers.js';

// Validation happens before anything connects, so these need no Redis.
describe('subscribe validation', () => {
  const dq = (): XStreamQ => new XStreamQ();

  it.each([
    ['an empty group', { group: '' }],
    ['a blank group', { group: '   ' }],
    ['a missing group', {} as { group: string }],
  ])('rejects %s', async (_label, options) => {
    await expect(dq().subscribe('orders', () => {}, options as never)).rejects.toBeInstanceOf(XStreamQError);
  });

  it.each([
    ['blockMs', { group: 'svc', blockMs: 0 }],
    ['count', { group: 'svc', count: 0 }],
    ['a negative count', { group: 'svc', count: -1 }],
  ])('rejects a non-positive %s', async (_label, options) => {
    await expect(dq().subscribe('orders', () => {}, options)).rejects.toBeInstanceOf(XStreamQError);
  });

  it('rejects a startFrom that is neither tail nor head', async () => {
    await expect(dq().subscribe('orders', () => {}, { group: 'svc', startFrom: '5' as '$' })).rejects.toThrow(
      /startFrom/,
    );
  });

  it('accepts the documented options', async () => {
    await expect(
      dq().subscribe('orders', () => {}, { group: 'svc', blockMs: 100, count: 5, startFrom: '0' }),
    ).resolves.toBeUndefined();
  });

  it('rejects a schema that is not a validator', async () => {
    await expect(dq().subscribe('orders', () => {}, { group: 'svc', schema: 'nope' as never })).rejects.toBeInstanceOf(
      XStreamQError,
    );
  });
});

/**
 * A minimal fake client, so loop behaviour can be driven without a real Redis.
 *
 * `idle()` matters: a real `XREADGROUP … BLOCK` parks for `blockMs`, and a fake
 * that returns instantly turns the loop into a busy spin that allocates until
 * the process dies. Every scripted read ends by idling.
 */
const idle = async (): Promise<null> => {
  await sleep(5);
  return null;
};

const fakeClient = (overrides: Partial<Record<string, unknown>> = {}): Redis =>
  ({
    xreadgroup: vi.fn(idle),
    xgroup: vi.fn().mockResolvedValue('OK'),
    xack: vi.fn().mockResolvedValue(1),
    disconnect: vi.fn(),
    ...overrides,
  }) as unknown as Redis;

const consumerOn = (client: Redis, handler: Handler = () => {}): Consumer =>
  new Consumer({
    client,
    stream: '{orders}',
    group: 'svc',
    consumer: 'svc-test',
    handler,
    logger: silentLogger,
    blockMs: 5,
    count: 10,
  });

// Two bug classes the design calls out by name. Both kill the loop silently,
// leaving healthy() as the only witness — so both get a test.
describe('loop error-handling symmetry', () => {
  it('survives a transient read error and keeps going', async () => {
    let call = 0;
    const xreadgroup = vi.fn(async () => {
      call += 1;
      if (call === 1) throw new Error('CONNECTION BROKEN');
      if (call === 2) return [['{orders}', [['1-0', ['b', '{"id":1}', 'rc', '0']]]]];
      return idle();
    });
    const delivered: unknown[] = [];
    const consumer = consumerOn(fakeClient({ xreadgroup }), (msg) => void delivered.push(msg.body));

    consumer.start();
    await vi.waitFor(() => expect(delivered).toEqual([{ id: 1 }]), { timeout: 5_000 });
    await consumer.stop();
  });

  // Recovery runs inside a catch, so an error thrown there escapes every guard
  // above it. If that is unguarded, the loop dies for good.
  it('survives the NOGROUP recovery itself failing', async () => {
    let reads = 0;
    const xreadgroup = vi.fn(async () => {
      reads += 1;
      if (reads <= 2) throw new Error('NOGROUP No such key or consumer group');
      if (reads === 3) return [['{orders}', [['1-0', ['b', '{"id":"recovered"}', 'rc', '0']]]]];
      return idle();
    });
    // Group recreation fails the first time — a connection that is still down.
    let recreations = 0;
    const xgroup = vi.fn(async () => {
      recreations += 1;
      if (recreations === 1) throw new Error('LOADING Redis is loading the dataset in memory');
      return 'OK';
    });

    const delivered: unknown[] = [];
    const consumer = consumerOn(fakeClient({ xreadgroup, xgroup }), (msg) => void delivered.push(msg.body));

    consumer.start();
    await vi.waitFor(() => expect(delivered).toEqual([{ id: 'recovered' }]), { timeout: 5_000 });
    await consumer.stop();
  });

  // A NOGROUP recreate must use "0", never startFrom: at recovery the "backlog"
  // is work the group was supposed to receive, which a "$" recreate would skip.
  it('recreates at "0" on NOGROUP even when startFrom is "$"', async () => {
    let reads = 0;
    const xreadgroup = vi.fn(async () => {
      reads += 1;
      if (reads === 1) throw new Error('NOGROUP No such key or consumer group');
      return idle();
    });
    const xgroup = vi.fn().mockResolvedValue('OK');
    const client = fakeClient({ xreadgroup, xgroup });

    const consumer = new Consumer({
      client,
      stream: '{orders}',
      group: 'svc',
      consumer: 'svc-test',
      handler: () => {},
      logger: silentLogger,
      blockMs: 5,
      startFrom: '$',
    });

    await consumer.ensureGroup();
    expect(xgroup).toHaveBeenCalledWith('CREATE', '{orders}', 'svc', '$', 'MKSTREAM');

    consumer.start();
    await vi.waitFor(() => expect(xgroup).toHaveBeenCalledTimes(2), { timeout: 5_000 });
    expect(xgroup).toHaveBeenLastCalledWith('CREATE', '{orders}', 'svc', '0', 'MKSTREAM');
    await consumer.stop();
  });

  it('survives an ack failure, leaving the entry in the PEL', async () => {
    let reads = 0;
    const xreadgroup = vi.fn(async () => {
      reads += 1;
      if (reads <= 2) return [['{orders}', [[`${reads}-0`, ['b', `{"n":${reads}}`, 'rc', '0']]]]];
      return idle();
    });
    const xack = vi.fn(async () => {
      throw new Error('CONNECTION BROKEN');
    });

    const delivered: unknown[] = [];
    const consumer = consumerOn(fakeClient({ xreadgroup, xack }), (msg) => void delivered.push(msg.body));

    consumer.start();
    // The second message still gets delivered, so the failed ack did not kill the loop.
    await vi.waitFor(() => expect(delivered).toEqual([{ n: 1 }, { n: 2 }]), { timeout: 5_000 });
    await consumer.stop();
  });
});

describe('BUSYGROUP', () => {
  it('is swallowed, making ensureGroup idempotent', async () => {
    const xgroup = vi.fn(async () => {
      throw new Error('BUSYGROUP Consumer Group name already exists');
    });

    await expect(consumerOn(fakeClient({ xgroup })).ensureGroup()).resolves.toBeUndefined();
  });

  it('does not swallow any other error', async () => {
    const xgroup = vi.fn(async () => {
      throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value');
    });

    await expect(consumerOn(fakeClient({ xgroup })).ensureGroup()).rejects.toThrow(/WRONGTYPE/);
  });
});

describe('stop()', () => {
  it('disconnects the consumer’s own connection to interrupt the read', async () => {
    const disconnect = vi.fn();
    const consumer = consumerOn(fakeClient({ disconnect }));

    consumer.start();
    await consumer.stop();

    expect(disconnect).toHaveBeenCalled();
    expect(consumer.alive).toBe(false);
  });

  // Teardown has to tolerate an already-dead loop: an unhandled rejection on a
  // stored promise would otherwise abort the rest of shutdown.
  it('completes even when the loop has already crashed', async () => {
    const xreadgroup = vi.fn(() => {
      throw new Error('catastrophic');
    });
    const consumer = consumerOn(fakeClient({ xreadgroup }));

    consumer.start();
    await sleep(50);

    await expect(consumer.stop()).resolves.toBeUndefined();
  });
});
