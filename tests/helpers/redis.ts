import Redis from 'ioredis';

// Integration tests need a real Redis and skip when it is unreachable.
// `bun run redis:up` starts one on 6399.
export const TEST_REDIS_URL = process.env['DONKEYQ_TEST_REDIS_URL'] ?? 'redis://localhost:6399';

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
export const uniqueStream = (label: string): string => `dq-test-${label}-${process.pid}-${Date.now()}`;
