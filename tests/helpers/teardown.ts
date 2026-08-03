import { clearRegistry, redisAvailable, testClient } from './redis.js';

/**
 * Run once after the whole suite, if a Redis was there at all.
 *
 * Every other key a test touches gets a unique name and is deleted by its own
 * file. The registry is the exception — a fixed key that every `subscribe`
 * writes to, with no TTL — so it is the one thing that accumulates across runs.
 * Clearing it here rather than in five `afterAll`s keeps the ownership in one
 * place, and matches what it is: a whole-run concern, not a per-file one.
 */
export const teardown = async (): Promise<void> => {
  if (!(await redisAvailable())) return;

  const client = testClient();
  try {
    await client.connect();
    await clearRegistry(client);
  } finally {
    client.disconnect();
  }
};
