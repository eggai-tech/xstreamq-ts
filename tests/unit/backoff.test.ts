import { describe, expect, it } from 'vitest';

import { effectiveIdleMs, retryWindowMs } from '../../src/reclaimer.js';

const base = { minIdleMs: 30_000, backoffMultiplier: 1, backoffMaxMs: undefined, backoffJitter: 0 };

describe('no backoff', () => {
  it('is a constant cadence at multiplier 1', () => {
    for (const retryCount of [0, 1, 5, 100]) {
      expect(effectiveIdleMs(base, retryCount)).toBe(30_000);
    }
  });
});

describe('exponential escalation', () => {
  it('doubles per attempt at multiplier 2', () => {
    const config = { ...base, backoffMultiplier: 2 };

    expect(effectiveIdleMs(config, 0)).toBe(30_000);
    expect(effectiveIdleMs(config, 1)).toBe(60_000);
    expect(effectiveIdleMs(config, 2)).toBe(120_000);
    expect(effectiveIdleMs(config, 3)).toBe(240_000);
  });

  it('caps the escalation', () => {
    const config = { ...base, backoffMultiplier: 2, backoffMaxMs: 100_000 };

    expect(effectiveIdleMs(config, 1)).toBe(60_000);
    expect(effectiveIdleMs(config, 2)).toBe(100_000);
    expect(effectiveIdleMs(config, 50)).toBe(100_000);
  });
});

describe('jitter', () => {
  // Never below the base: minIdleMs is a hard floor the Lua idle-gate enforces
  // too, so jittering downward would just produce entries the script skips.
  it('only ever adds, never subtracts', () => {
    const config = { ...base, backoffJitter: 0.5 };

    expect(effectiveIdleMs(config, 0, () => 0)).toBe(30_000);
    expect(effectiveIdleMs(config, 0, () => 1)).toBe(45_000);
  });

  it('stays within the configured share', () => {
    const config = { ...base, backoffJitter: 0.2 };

    for (let i = 0; i < 200; i += 1) {
      const value = effectiveIdleMs(config, 0);
      expect(value).toBeGreaterThanOrEqual(30_000);
      expect(value).toBeLessThanOrEqual(36_000);
    }
  });

  it('is off at 0', () => {
    expect(effectiveIdleMs({ ...base, backoffJitter: 0 }, 3)).toBe(30_000);
  });
});

// The invariant this whole function exists to protect. After an outage every
// stuck message has escalated to the cap, so if the cap were applied last it
// would collapse every jittered value back onto one identical number —
// recreating the thundering herd exactly when jitter matters most.
describe('cap-then-jitter ordering', () => {
  const config = { minIdleMs: 30_000, backoffMultiplier: 2, backoffMaxMs: 100_000, backoffJitter: 0.5 };

  it('spreads a capped cohort instead of collapsing it', () => {
    // Every one of these has escalated well past the cap.
    const spread = new Set(Array.from({ length: 100 }, () => effectiveIdleMs(config, 20)));

    expect(spread.size).toBeGreaterThan(50);
  });

  it('lets the jitter sit on top of the cap, not under it', () => {
    expect(effectiveIdleMs(config, 20, () => 1)).toBe(150_000);
    expect(effectiveIdleMs(config, 20, () => 0)).toBe(100_000);
  });

  // The cap bounds the escalation, not the spread — worth pinning down, since
  // "capped at backoffMaxMs" reads like a hard ceiling.
  it('may exceed backoffMaxMs by up to the jitter share', () => {
    expect(effectiveIdleMs(config, 20, () => 0.8)).toBeGreaterThan(config.backoffMaxMs);
  });
});

// A runaway exponent yields Infinity rather than throwing. It must not reach the
// Lua, where tonumber('inf') makes the idle comparison never fire — the entry
// would then be reclaimed immediately, every scan, forever.
describe('runaway escalation', () => {
  it('goes to Infinity rather than a wrong finite number', () => {
    expect(effectiveIdleMs({ ...base, backoffMultiplier: 10 }, 400)).toBe(Infinity);
  });

  it('does not jitter an infinite threshold', () => {
    const value = effectiveIdleMs({ ...base, backoffMultiplier: 10, backoffJitter: 0.5 }, 400, () => 1);

    expect(value).toBe(Infinity);
  });

  it('is brought back to a real number by a cap', () => {
    const config = { ...base, backoffMultiplier: 10, backoffMaxMs: 300_000 };

    expect(effectiveIdleMs(config, 400)).toBe(300_000);
  });
});

// What a dedupeTtlMs has to outlive. A marker that expires first stops
// deduplicating exactly the late redelivery it was set for, and the failure is
// invisible — the subscription keeps working, just occasionally twice.
describe('the retry window', () => {
  const window = { ...base, intervalMs: 15_000, maxRetries: 2 };

  it('sums every attempt, plus a scan interval each', () => {
    // 3 attempts (rc 0, 1, 2) at 30s idle + 15s scan latency.
    expect(retryWindowMs(window)).toBe(3 * 45_000);
  });

  it('grows with the backoff curve', () => {
    const escalating = retryWindowMs({ ...window, backoffMultiplier: 2 });

    // 30 + 60 + 120, plus 3 scan intervals.
    expect(escalating).toBe(210_000 + 45_000);
    expect(escalating).toBeGreaterThan(retryWindowMs(window));
  });

  it('takes jitter at its maximum, because this is a bound', () => {
    expect(retryWindowMs({ ...window, backoffJitter: 0.5 })).toBe(3 * (45_000 + 15_000));
  });

  it('is longer with more retries', () => {
    expect(retryWindowMs({ ...window, maxRetries: 10 })).toBeGreaterThan(retryWindowMs(window));
  });

  // No finite TTL covers unlimited retries, and the caller has to be told rather
  // than handed a number that looks sufficient.
  it('is infinite for unlimited retries', () => {
    expect(retryWindowMs({ ...window, maxRetries: undefined })).toBe(Infinity);
  });
});
