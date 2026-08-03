import { describe, expect, it, vi } from 'vitest';
import type { Redis } from 'ioredis';

import { Consumer } from '../../src/consumer.js';
import { silentLogger, type Logger } from '../../src/logger.js';
import { Reclaimer, type ReclaimerConfig } from '../../src/reclaimer.js';
import { sleep } from '../../src/timers.js';

/**
 * The failure `healthy()` exists for: a loop that dies while everything else
 * still looks fine.
 *
 * Both loops guard their own error handling, so the only way in is an error
 * thrown from *inside* a `catch` — which is exactly the hazard the design names.
 * A logger that throws is the cleanest way to produce one, and it stands in for
 * the real version: any bug in recovery code escapes every guard above it and
 * takes the loop with it, silently, while `#running` stays true.
 *
 * It doubles as the guard on a second rule. The crash handler each loop attaches
 * at creation is the last thing holding that rejection, so it must not throw
 * either — remove the try/catch around its `logger.error` and these tests still
 * assert correctly but the run fails with an unhandled rejection.
 */
const throwingLogger: Logger = {
  ...silentLogger,
  error: () => {
    throw new Error('the logger itself is broken');
  },
};

const brokenReads = (): Redis =>
  ({
    xreadgroup: vi.fn(() => Promise.reject(new Error('CONNECTION BROKEN'))),
    xgroup: vi.fn().mockResolvedValue('OK'),
    xack: vi.fn().mockResolvedValue(1),
    disconnect: vi.fn(),
  }) as unknown as Redis;

describe('Consumer.alive', () => {
  it('is true while the loop is running', async () => {
    const consumer = new Consumer({
      client: {
        xreadgroup: vi.fn(async () => {
          await sleep(5);
          return null;
        }),
        disconnect: vi.fn(),
      } as unknown as Redis,
      stream: '{orders}',
      group: 'svc',
      consumer: 'svc-test',
      handler: () => {},
      logger: silentLogger,
      blockMs: 5,
    });

    consumer.start();
    expect(consumer.alive).toBe(true);

    await consumer.stop();
    expect(consumer.alive).toBe(false);
  });

  // Without tracking the loop's own exit this reports a dead consumer as alive:
  // nothing sets `#running` false, so the only witness is that the promise
  // settled. That is the whole point of the signal.
  it('goes false when the loop dies of its own accord', async () => {
    const consumer = new Consumer({
      client: brokenReads(),
      stream: '{orders}',
      group: 'svc',
      consumer: 'svc-test',
      handler: () => {},
      logger: throwingLogger,
      blockMs: 5,
    });

    consumer.start();
    await vi.waitFor(() => expect(consumer.alive).toBe(false), { timeout: 5_000 });

    await consumer.stop();
  });
});

const fakeScriptable = (overrides: Record<string, unknown> = {}): Redis =>
  ({
    defineCommand: vi.fn(),
    xpending: vi.fn(() => Promise.reject(new Error('CONNECTION BROKEN'))),
    ...overrides,
  }) as unknown as Redis;

const config = (): ReclaimerConfig => ({
  stream: '{orders}',
  group: 'svc',
  retryStream: '{orders}.svc.retry',
  dlqStream: '{orders}.svc.dlq',
  minIdleMs: 1_000,
  intervalMs: 5,
  maxRetries: 3,
  retryMaxLen: undefined,
  onDlq: undefined,
  backoffMultiplier: 1,
  backoffMaxMs: undefined,
  backoffJitter: 0,
});

describe('Reclaimer.allAlive', () => {
  it('is true with no loops, and while they run', async () => {
    const reclaimer = new Reclaimer(fakeScriptable({ xpending: vi.fn().mockResolvedValue([]) }), silentLogger);
    expect(reclaimer.allAlive).toBe(true);

    reclaimer.add(config());
    reclaimer.start();
    expect(reclaimer.allAlive).toBe(true);

    await reclaimer.stop();
    // A stop is not ill health: the exits it caused are the ones we asked for.
    expect(reclaimer.allAlive).toBe(true);
  });

  it('goes false when a scan loop dies of its own accord', async () => {
    const reclaimer = new Reclaimer(fakeScriptable(), throwingLogger);

    reclaimer.add(config());
    reclaimer.start();

    await vi.waitFor(() => expect(reclaimer.allAlive).toBe(false), { timeout: 5_000 });

    await reclaimer.stop();
  });

  // A transient Redis error is the normal case, and it must not be mistaken for
  // a dead retry engine — the loop logs it and comes back round.
  it('stays true through a scan error the loop handles', async () => {
    const reclaimer = new Reclaimer(fakeScriptable(), silentLogger);

    reclaimer.add(config());
    reclaimer.start();
    await sleep(50);

    expect(reclaimer.allAlive).toBe(true);
    await reclaimer.stop();
  });
});
