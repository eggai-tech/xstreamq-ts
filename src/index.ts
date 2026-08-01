/**
 * donkeyq — a cheap SQS on Redis.
 *
 * At-least-once delivery, a visibility timeout, retries with exponential
 * backoff, and a dead-letter queue, built on Redis Streams consumer groups. For
 * projects that already run Redis and don't want to operate SQS, Kafka, or
 * RabbitMQ.
 *
 * ```ts
 * import { DonkeyQ } from 'donkeyq';
 *
 * const dq = new DonkeyQ({ url: 'redis://localhost:6379' });
 *
 * dq.subscribe('orders', async (msg) => process(msg.body), {
 *   group: 'order-service',
 *   retryOnIdleMs: 30_000,
 *   maxRetries: 5,
 * });
 *
 * await dq.start();
 * await dq.publish('orders', { id: 1 });
 * ```
 */

export const version = '0.1.0';
