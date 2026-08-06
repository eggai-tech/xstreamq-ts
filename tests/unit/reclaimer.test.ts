import { describe, expect, it, vi } from 'vitest';
import type { Redis } from 'ioredis';

import { silentLogger, type Logger } from '../../src/logger.js';
import { Reclaimer, type ReclaimerConfig } from '../../src/reclaimer.js';
import { sleep } from '../../src/timers.js';

/**
 * The reclaimer's recovery paths, driven with a fake client.
 *
 * These are the branches a real Redis will not produce on demand: a group that
 * vanishes mid-run, a recovery that itself fails, an entry read that errors. All
 * three are the "error inside a `catch`" shape the design calls out — an error
 * escaping any of them kills the loop for good, silently, with `healthy()` the
 * only witness.
 */
const config = (overrides: Partial<ReclaimerConfig> = {}): ReclaimerConfig => ({
  stream: '{orders}',
  group: 'svc',
  retryStream: '{orders}.svc.retry',
  dlqStream: '{orders}.svc.dlq',
  minIdleMs: 0,
  intervalMs: 5,
  maxRetries: 3,
  retryMaxLen: undefined,
  onDlq: undefined,
  backoffMultiplier: 1,
  backoffMaxMs: undefined,
  backoffJitter: 0,
  ...overrides,
});

const fakeClient = (overrides: Record<string, unknown> = {}): Redis =>
  ({
    defineCommand: vi.fn(),
    xpending: vi.fn().mockResolvedValue([]),
    xrange: vi.fn().mockResolvedValue([]),
    exists: vi.fn().mockResolvedValue(1),
    xgroup: vi.fn().mockResolvedValue('OK'),
    xstreamqReclaim: vi.fn().mockResolvedValue(['retry', '1']),
    ...overrides,
  }) as unknown as Redis;

const noGroup = (): Error => new Error('NOGROUP No such key or consumer group');

/**
 * A reclaimer with a config registered and its loop ready to start.
 *
 * `start()` iterates the registered configs, so a reclaimer with none is a
 * reclaimer that does nothing — and a test that forgets the `add` passes for the
 * wrong reason.
 */
const looping = (client: Redis, logger: Logger = silentLogger, overrides: Partial<ReclaimerConfig> = {}): Reclaimer => {
  const reclaimer = new Reclaimer(client, logger);
  reclaimer.add(config(overrides));
  return reclaimer;
};

/** Run the loop just long enough for a scan or two, then shut it down. */
const runBriefly = async (reclaimer: Reclaimer, until: () => boolean): Promise<void> => {
  reclaimer.start();
  expect(reclaimer.loopCount, 'a reclaimer with no config would pass every assertion vacuously').toBeGreaterThan(0);
  try {
    await vi.waitFor(() => expect(until()).toBe(true), { timeout: 5_000 });
  } finally {
    await reclaimer.stop();
  }
};

describe('recovery from a vanished group', () => {
  // The stream survived, so there is a backlog the group was supposed to get.
  // Recreating at the tail would silently skip every entry already there.
  it('recreates at "0" when the stream still exists', async () => {
    const xgroup = vi.fn().mockResolvedValue('OK');
    const client = fakeClient({
      xpending: vi.fn().mockRejectedValue(noGroup()),
      exists: vi.fn().mockResolvedValue(1),
      xgroup,
    });

    await runBriefly(looping(client), () => xgroup.mock.calls.length > 0);

    expect(xgroup).toHaveBeenCalledWith('CREATE', '{orders}', 'svc', '0', 'MKSTREAM');
  });

  // No stream means no backlog to miss, so the tail is the right start.
  it('recreates at "$" when the stream is gone too', async () => {
    const xgroup = vi.fn().mockResolvedValue('OK');
    const client = fakeClient({
      xpending: vi.fn().mockRejectedValue(noGroup()),
      exists: vi.fn().mockResolvedValue(0),
      xgroup,
    });

    await runBriefly(looping(client), () => xgroup.mock.calls.length > 0);

    expect(xgroup).toHaveBeenCalledWith('CREATE', '{orders}', 'svc', '$', 'MKSTREAM');
  });

  // Two reclaimers racing to recover both try to create it; losing that race is
  // success, not an error.
  it('treats BUSYGROUP as success', async () => {
    const client = fakeClient({
      xpending: vi.fn().mockRejectedValue(noGroup()),
      xgroup: vi.fn().mockRejectedValue(new Error('BUSYGROUP Consumer Group name already exists')),
    });
    const errors: string[] = [];
    const logger: Logger = { ...silentLogger, error: (message) => void errors.push(message) };
    const reclaimer = looping(client, logger);

    reclaimer.start();
    await sleep(60);
    const aliveThroughout = reclaimer.allAlive;
    await reclaimer.stop();

    expect(errors).toEqual([]);
    expect(aliveThroughout).toBe(true);
  });

  /**
   * The dangerous one: recovery runs inside a `catch`, so an error thrown there
   * escapes every guard above it. Unguarded, the loop dies for good on the first
   * NOGROUP that arrives while Redis is still coming back up.
   */
  it('survives the recovery itself failing, and keeps scanning', async () => {
    let recreations = 0;
    const xgroup = vi.fn(async () => {
      recreations += 1;
      if (recreations === 1) throw new Error('LOADING Redis is loading the dataset in memory');
      return 'OK';
    });
    let scans = 0;
    const xpending = vi.fn(async () => {
      scans += 1;
      if (scans <= 2) throw noGroup();
      return [];
    });

    await runBriefly(looping(fakeClient({ xpending, xgroup })), () => scans > 2);

    expect(recreations).toBeGreaterThanOrEqual(2);
  });
});

/**
 * A DESIGN invariant: the scan must make progress past a bad entry.
 *
 * One unprocessable PEL entry — an oversized foreign entry blowing Lua's
 * `unpack` limit, any persistent per-entry script error — must be logged and
 * skipped, not allowed to abort the scan. Without isolation, everything behind
 * it is never retried, every cycle, forever, while the loop stays "alive" and
 * `healthy()` stays green.
 */
describe('one bad entry', () => {
  it('is skipped, and everything behind it is still reclaimed', async () => {
    const xstreamqReclaim = vi.fn(async (_s: string, _r: string, _d: string, _g: string, id: string) => {
      if (id === 'bad-0') throw new Error('ERR Lua redis lib command arguments must be strings or integers');
      return ['retry', '1'];
    });
    const errors: string[] = [];
    const logger: Logger = { ...silentLogger, error: (message) => void errors.push(message) };

    const client = fakeClient({
      xpending: vi.fn().mockResolvedValue([
        ['bad-0', 'worker', 90_000, 1],
        ['good-0', 'worker', 90_000, 1],
      ]),
      xstreamqReclaim,
    });

    const outcomes = await new Reclaimer(client, logger).reclaimOnce(config());

    expect(outcomes).toEqual([{ action: 'retry', id: 'good-0', retryCount: 1 }]);
    expect(errors.join(' ')).toMatch(/skipped this scan, still pending/);
    // Skipped, not acked — it stays pending for a human to find.
    expect(xstreamqReclaim).toHaveBeenCalledTimes(2);
  });

  // NOGROUP is different in kind: the whole group is gone, so it belongs to the
  // loop's recovery rather than being swallowed as one awkward entry.
  it('does not swallow NOGROUP, which the loop has to handle', async () => {
    const client = fakeClient({
      xpending: vi.fn().mockResolvedValue([['5-0', 'worker', 90_000, 1]]),
      xstreamqReclaim: vi.fn().mockRejectedValue(noGroup()),
    });

    await expect(new Reclaimer(client, silentLogger).reclaimOnce(config())).rejects.toThrow(/NOGROUP/);
  });
});

describe('reading an entry for backoff and onDlq', () => {
  /**
   * `#readEntry` is best effort on purpose.
   *
   * It exists to find the retry count and the body. Failing the whole reclaim
   * over it would leave a stuck message stuck; falling back to the base threshold
   * retries slightly sooner than the curve intended, which is the cheaper error.
   */
  it('falls back to the base threshold when the read fails', async () => {
    const xstreamqReclaim = vi.fn().mockResolvedValue(['retry', '1']);
    const client = fakeClient({
      xpending: vi.fn().mockResolvedValue([['5-0', 'worker', 90_000, 1]]),
      xrange: vi.fn().mockRejectedValue(new Error('CONNECTION BROKEN')),
      xstreamqReclaim,
    });

    const outcomes = await new Reclaimer(client, silentLogger).reclaimOnce(
      // Backoff is on, so the entry's rc would normally be read to escalate.
      config({ minIdleMs: 30_000, backoffMultiplier: 2 }),
    );

    expect(outcomes).toEqual([{ action: 'retry', id: '5-0', retryCount: 1 }]);
    // The base threshold, not an escalated one, and never NaN or Infinity.
    expect(xstreamqReclaim).toHaveBeenCalledWith(
      '{orders}',
      '{orders}.svc.retry',
      '{orders}.svc.dlq',
      'svc',
      '5-0',
      '30000',
      '3',
      '-1',
    );
  });

  it('passes the raw fields to onDlq when the body will not parse', async () => {
    const seen: unknown[] = [];
    const client = fakeClient({
      xpending: vi.fn().mockResolvedValue([['5-0', 'worker', 90_000, 1]]),
      xrange: vi.fn().mockResolvedValue([['5-0', ['b', 'not json at all', 'rc', '9']]]),
      xstreamqReclaim: vi.fn().mockResolvedValue(['dlq', '10']),
    });

    await new Reclaimer(client, silentLogger).reclaimOnce(
      config({ minIdleMs: 1_000, onDlq: (body) => void seen.push(body) }),
    );

    // Undecodable, so the raw string comes through rather than the callback
    // being skipped — triage needs whatever there is.
    expect(seen).toEqual(['not json at all']);
  });

  // A user callback must never break the scan.
  it('keeps going when onDlq throws', async () => {
    const client = fakeClient({
      xpending: vi.fn().mockResolvedValue([['5-0', 'worker', 90_000, 1]]),
      xrange: vi.fn().mockResolvedValue([['5-0', ['b', '{"id":1}', 'rc', '9']]]),
      xstreamqReclaim: vi.fn().mockResolvedValue(['dlq', '10']),
    });

    const outcomes = await new Reclaimer(client, silentLogger).reclaimOnce(
      config({
        minIdleMs: 1_000,
        onDlq: () => {
          throw new Error('the callback is broken');
        },
      }),
    );

    expect(outcomes).toEqual([{ action: 'dlq', id: '5-0', retryCount: 10 }]);
  });
});
