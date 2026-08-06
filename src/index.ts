/**
 * xstreamq — a cheap SQS on Redis.
 *
 * At-least-once delivery, a visibility timeout, retries with exponential
 * backoff, and a dead-letter queue, built on Redis Streams consumer groups. For
 * projects that already run Redis and don't want to operate SQS, Kafka, or
 * RabbitMQ.
 *
 * ```ts
 * import { XStreamQ } from 'xstreamq';
 *
 * const dq = new XStreamQ({ url: 'redis://localhost:6379' });
 *
 * await dq.subscribe('orders', async (msg) => process(msg.body), {
 *   group: 'order-service',
 *   retryOnIdleMs: 30_000,
 *   maxRetries: 5,
 * });
 *
 * await dq.start();
 * await dq.publish('orders', { id: 1 });
 * ```
 */

export { XStreamQ, DEFAULT_URL, DEFAULT_DRAIN_TIMEOUT_MS } from './client.js';
export type { XStreamQOptions, HealthReport, PublishOptions, QueueDepth, SubscribeOptions } from './client.js';
export type { RegistryEntry } from './keys.js';
export type { GroupInfo, PendingSummary, RedriveOutcome, RedriveReport } from './ops.js';
export type { Handler, HandlerContext } from './consumer.js';
export { DecodeError, XStreamQError, EncodeError, UnredrivableError, ValidationError } from './errors.js';
export type { ValidationIssue } from './errors.js';
export type { Message } from './envelope.js';
export { consoleLogger, silentLogger } from './logger.js';
export type { Logger, LogFields } from './logger.js';
export { DEFAULT_MAX_RETRIES, DEFAULT_RECLAIM_INTERVAL_MS } from './reclaimer.js';
export type { OnDlq } from './reclaimer.js';
export type { Schema, SchemaSpec, StandardSchemaV1 } from './schema.js';
export { version } from './version.js';
