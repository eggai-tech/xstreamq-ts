/**
 * One consumer process — the system under test.
 *
 * Deliberately a *process*, not a thread or a task, because chaos mode kills it
 * with SIGKILL and there has to be nothing left running. It holds no accounting
 * state of its own: every outcome goes straight to the Redis ledger, so being
 * killed loses nothing but the work in flight (which is the point — xstreamq's
 * visibility timeout is supposed to notice and redeliver it).
 *
 * Normally launched by `supervisor.ts`, which owns the run. Running it directly
 * is fine for poking at a single consumer:
 *
 *   bun run loadtest/harness/worker.ts --consumer=solo --failure-rate=0.1
 */

import { Redis } from 'ioredis';

import { XStreamQ, silentLogger } from '../../src/index.js';
import { WorkerLedger } from './ledger.js';

export interface WorkerConfig {
  redis: string;
  stream: string;
  group: string;
  consumer: string;
  failureRate: number;
  workMs: number;
  retryOnIdleMs: number;
  maxRetries: number;
  reclaimIntervalMs: number;
  backoffMultiplier: number;
  count: number;
  dedupeTtlMs: number | undefined;
}

export const workerConfigFromArgv = (argv: string[]): WorkerConfig => {
  const flag = (name: string): string | undefined =>
    argv.find((arg) => arg.startsWith(`--${name}=`))?.split('=').slice(1).join('=');

  const num = (name: string, fallback: number): number => {
    const raw = flag(name);
    if (raw === undefined) return fallback;
    const parsed = Number(raw);
    if (!Number.isFinite(parsed)) throw new Error(`--${name} must be a number, got ${raw}`);
    return parsed;
  };

  const dedupe = flag('dedupe');

  return {
    redis: flag('redis') ?? 'redis://localhost:6399',
    stream: flag('stream') ?? 'loadtest',
    group: flag('group') ?? 'loadtest-service',
    consumer: flag('consumer') ?? 'worker-0',
    failureRate: num('failure-rate', 0.05),
    workMs: num('work-ms', 0),
    retryOnIdleMs: num('retry-on-idle', 2_000),
    maxRetries: num('max-retries', 3),
    reclaimIntervalMs: num('reclaim-interval', 500),
    backoffMultiplier: num('backoff', 1.5),
    count: num('count', 64),
    dedupeTtlMs: dedupe === undefined ? undefined : Number(dedupe),
  };
};

const sleep = (ms: number, signal: AbortSignal): Promise<void> =>
  new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener('abort', () => {
      clearTimeout(timer);
      resolve();
    });
  });

export const runWorker = async (config: WorkerConfig): Promise<void> => {
  // A second connection, separate from xstreamq's own. Auto-pipelining is what
  // collapses each delivery's ledger writes into a single round trip.
  const ledgerRedis = new Redis(config.redis, { enableAutoPipelining: true, maxRetriesPerRequest: null });
  const ledger = new WorkerLedger(ledgerRedis);

  // silentLogger because a run injects tens of thousands of *expected* handler
  // failures; logging each would cost more than the work being measured.
  const client = new XStreamQ({ url: config.redis, logger: silentLogger });

  await client.subscribe(
    config.stream,
    async (message, ctx) => {
      const body = message.body as { seq?: number; t?: number };
      const seq = body.seq;
      const latencyMs = typeof body.t === 'number' ? Date.now() - body.t : 0;

      if (typeof seq !== 'number') return;

      if (config.workMs > 0) await sleep(config.workMs, ctx.signal);

      if (Math.random() < config.failureRate) {
        await ledger.failure(seq, latencyMs);
        // Not acking is the contract: the entry stays in the PEL and the
        // reclaimer takes it from there after the visibility timeout.
        throw new Error('injected failure');
      }

      // Recorded before returning, and therefore before xstreamq acks. A kill
      // landing in the gap between the two is precisely what produces a
      // duplicate, and this ordering is what lets the ledger see it as one.
      await ledger.success(seq, latencyMs);
    },
    {
      group: config.group,
      consumer: config.consumer,
      count: config.count,
      retryOnIdleMs: config.retryOnIdleMs,
      maxRetries: config.maxRetries,
      reclaimIntervalMs: config.reclaimIntervalMs,
      backoffMultiplier: config.backoffMultiplier,
      startFrom: '0',
      ...(config.dedupeTtlMs === undefined ? {} : { dedupeTtlMs: config.dedupeTtlMs }),
      onDlq: (body) => {
        const seq = (body as { seq?: number }).seq;
        if (typeof seq === 'number') void ledger.deadLettered(seq);
      },
    },
  );

  await client.start();
  process.stderr.write(`worker ${config.consumer} up (pid ${process.pid})\n`);

  // SIGTERM is the orderly stop the supervisor sends at the end of a run.
  // SIGKILL, obviously, does not get a handler — that is the whole experiment.
  const shutdown = async (): Promise<void> => {
    await client.stop({ drainTimeoutMs: 5_000 });
    await ledgerRedis.quit();
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown());
  process.on('SIGINT', () => void shutdown());
};

// Only self-start when run directly, so the supervisor can import the config
// parser without launching a consumer.
if (import.meta.main) {
  await runWorker(workerConfigFromArgv(process.argv.slice(2)));
}
