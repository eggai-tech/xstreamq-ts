import Redis from 'ioredis';

// Integration tests need a real Redis and skip when it is unreachable.
// `bun run redis:up` starts one on 6399.
export const TEST_REDIS_URL = process.env['XSTREAMQ_TEST_REDIS_URL'] ?? 'redis://localhost:6399';

/** A client that fails fast instead of retrying forever when Redis is down. */
export const testClient = (): Redis =>
  new Redis(TEST_REDIS_URL, {
    lazyConnect: true,
    maxRetriesPerRequest: 1,
    retryStrategy: () => null,
    connectTimeout: 1_000,
  });

/** Whether the test Redis answers, so a suite can skip rather than fail. */
export const redisAvailable = async (): Promise<boolean> => {
  const client = testClient();
  try {
    await client.connect();
    return (await client.ping()) === 'PONG';
  } catch {
    return false;
  } finally {
    client.disconnect();
  }
};

/** Every test key is namespaced and torn down, so runs never collide. */
export const uniqueStream = (label: string): string =>
  `dq-test-${label}-${process.pid}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;

/**
 * Poll until `predicate` holds.
 *
 * Consumer tests are inherently about background loops, so "wait for the effect"
 * beats a fixed sleep: it is both faster when things work and clearer when they
 * do not.
 */
export const waitFor = async (
  predicate: () => boolean | Promise<boolean>,
  options: { timeoutMs?: number; label?: string } = {},
): Promise<void> => {
  const timeoutMs = options.timeoutMs ?? 5_000;
  const deadline = Date.now() + timeoutMs;

  while (Date.now() < deadline) {
    if (await predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }

  throw new Error(`waitFor timed out after ${timeoutMs}ms: ${options.label ?? 'condition not met'}`);
};

/**
 * Clear the registry set.
 *
 * Every other key a test touches gets a unique name and is deleted afterwards.
 * The registry is the exception: it is a fixed key, every `subscribe` writes to
 * it, and nothing expires — so without this it accumulates a catalogue of every
 * subscription every test run has ever made. Harmless to the suite, but it makes
 * `xstreamq ls` against the dev Redis unreadable, and it would make any future
 * test that asserts on the whole set flaky.
 */
export const clearRegistry = async (client: Redis): Promise<void> => {
  await client.del('xstreamq:registry');
};

/** The number of entries delivered to `group` but not yet acked (the PEL size). */
export const pendingCount = async (client: Redis, key: string, group: string): Promise<number> => {
  const summary = (await client.xpending(key, group)) as [number, string | null, string | null, unknown];
  return summary[0];
};
