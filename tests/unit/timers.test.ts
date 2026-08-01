import { describe, expect, it } from 'vitest';

import { finishesWithin, sleep } from '../../src/timers.js';

describe('sleep', () => {
  it('waits roughly the requested time', async () => {
    const started = Date.now();
    await sleep(60);

    expect(Date.now() - started).toBeGreaterThanOrEqual(45);
  });

  // A bare setTimeout promise cannot be interrupted, which would leave stop()
  // waiting out a retry backoff it has no interest in.
  it('wakes early when the signal aborts', async () => {
    const controller = new AbortController();
    const started = Date.now();

    setTimeout(() => controller.abort(), 20);
    await sleep(5_000, controller.signal);

    expect(Date.now() - started).toBeLessThan(1_000);
  });

  it('returns immediately for an already-aborted signal', async () => {
    const started = Date.now();
    await sleep(5_000, AbortSignal.abort());

    expect(Date.now() - started).toBeLessThan(200);
  });
});

describe('finishesWithin', () => {
  it('is true when the promise settles in time', async () => {
    await expect(finishesWithin(sleep(10), 1_000)).resolves.toBe(true);
  });

  it('is false when it does not', async () => {
    await expect(finishesWithin(sleep(1_000), 20)).resolves.toBe(false);
  });

  // The caller is asking "is it still running?", not "did it succeed?" — a
  // handler that failed has finished, and shutdown should not wait on it.
  it('counts a rejection as finished', async () => {
    await expect(finishesWithin(Promise.reject(new Error('boom')), 1_000)).resolves.toBe(true);
  });

  it('does not cancel the promise it gave up on', async () => {
    let completed = false;
    const slow = sleep(120).then(() => void (completed = true));

    expect(await finishesWithin(slow, 20)).toBe(false);
    expect(completed).toBe(false);

    await slow;
    expect(completed).toBe(true);
  });
});
