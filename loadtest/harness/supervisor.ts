/**
 * Runs the consumer fleet, optionally killing it at random, and owns the tally.
 *
 * Chaos mode is the sharpest test xstreamq has: SIGKILL a worker holding
 * delivered-but-unacked messages and see whether the visibility timeout actually
 * brings them back. SIGKILL specifically — no handler, no drain, no chance to
 * ack — because that is the failure the pending-entries list exists for.
 *
 * Three outcomes are worth watching, and they are not the same thing:
 *
 *   loss           `resolved` must reach the published count. A message orphaned
 *                  by a kill and never reclaimed shows up here and nowhere else.
 *
 *   duplicates     a worker killed *between* a successful handler and its ack
 *                  gets that message redelivered. That is at-least-once working
 *                  as documented, not a bug — but it is the number people
 *                  actually want to know, and it should be ~0 without chaos.
 *
 *   retry budget   a reclaim bumps `rc` whether the handler failed or the worker
 *                  died. Enough kills and a message is dead-lettered having never
 *                  once failed. `deadLetteredNeverFailed` counts exactly those.
 *
 *   bun run loadtest/harness/supervisor.ts --messages=200000 --kill-interval=2000
 */

import { Redis } from 'ioredis';
import { spawn, type ChildProcess } from 'node:child_process';
import { fileURLToPath } from 'node:url';

import { dlqKey } from '../../src/keys.js';
import { KEYS, LedgerReader, type Tally } from './ledger.js';

const USAGE = `
xstreamq load harness — consumer fleet with optional chaos

  bun run loadtest/harness/supervisor.ts [options]

  supervisor
    --messages=<n>           how many the producer will send  (default 100000)
    --workers=<n>            consumer processes               (default 4)
    --kill-interval=<ms>     SIGKILL a random worker this often; 0 = no chaos (default 0)
    --respawn-delay=<ms>     how long a killed worker stays down (default 1000)
    --timeout=<s>            give up waiting for a drain      (default 600)
    --no-reset               keep the previous run's ledger
    --stay                   do not exit once every message is accounted for

  forwarded to each worker
    --redis=<uri>            default redis://localhost:6399
    --stream=<name>          default loadtest
    --group=<name>           default loadtest-service
    --failure-rate=<0..1>    chance each delivery throws      (default 0.05)
    --work-ms=<n>            simulated handler work           (default 0)
    --retry-on-idle=<ms>     visibility timeout               (default 2000)
    --max-retries=<n>        attempts before the DLQ          (default 3)
    --reclaim-interval=<ms>  PEL scan period                  (default 500)
    --count=<n>              entries per read                 (default 64)
    --dedupe=<ms>            enable idempotency markers       (default off)
`;

/** Flags the supervisor consumes itself; everything else is forwarded to workers. */
const SUPERVISOR_FLAGS = ['messages', 'workers', 'kill-interval', 'respawn-delay', 'timeout'];
const SUPERVISOR_SWITCHES = ['--no-reset', '--stay', '--help', '-h'];

const WORKER_SCRIPT = fileURLToPath(new URL('./worker.ts', import.meta.url));

interface Slot {
  readonly name: string;
  process: ChildProcess | undefined;
  restarts: number;
}

const main = async (): Promise<void> => {
  const argv = process.argv.slice(2);
  if (argv.includes('--help') || argv.includes('-h')) {
    console.log(USAGE);
    return;
  }

  const flag = (name: string): string | undefined =>
    argv.find((arg) => arg.startsWith(`--${name}=`))?.split('=').slice(1).join('=');
  const num = (name: string, fallback: number): number => {
    const raw = flag(name);
    return raw === undefined ? fallback : Number(raw);
  };

  const config = {
    messages: num('messages', 100_000),
    workers: num('workers', 4),
    killIntervalMs: num('kill-interval', 0),
    respawnDelayMs: num('respawn-delay', 1_000),
    timeoutSeconds: num('timeout', 600),
    reset: !argv.includes('--no-reset'),
    stay: argv.includes('--stay'),
    redis: flag('redis') ?? 'redis://localhost:6399',
    stream: flag('stream') ?? 'loadtest',
    group: flag('group') ?? 'loadtest-service',
  };

  // Everything the supervisor did not claim belongs to the workers.
  const forwarded = argv.filter(
    (arg) => !SUPERVISOR_SWITCHES.includes(arg) && !SUPERVISOR_FLAGS.some((name) => arg.startsWith(`--${name}=`)),
  );

  const redis = new Redis(config.redis, { maxRetriesPerRequest: null });
  const reader = new LedgerReader(redis);

  if (config.reset) await reader.reset();

  const chaos = config.killIntervalMs > 0;
  console.log(
    `harness: ${config.workers} worker processes, ` +
      (chaos ? `SIGKILL every ${config.killIntervalMs}ms, respawn after ${config.respawnDelayMs}ms` : 'no chaos'),
  );
  console.log(`watching ${config.stream}/${config.group} for ${config.messages.toLocaleString()} messages\n`);

  let shuttingDown = false;
  let kills = 0;

  const slots: Slot[] = Array.from({ length: config.workers }, (_unused, index) => ({
    name: `worker-${index}`,
    process: undefined,
    restarts: 0,
  }));

  const launch = (slot: Slot): void => {
    if (shuttingDown) return;
    const child = spawn(process.execPath, [WORKER_SCRIPT, ...forwarded, `--consumer=${slot.name}`], {
      stdio: ['ignore', 'inherit', 'ignore'],
    });
    slot.process = child;

    child.on('exit', () => {
      slot.process = undefined;
      if (shuttingDown) return;
      // A killed worker comes back with the *same* consumer name, the way a
      // restarted pod would. Its orphaned PEL entries are the reclaimer's
      // problem either way — XPENDING scans the group, not the consumer.
      slot.restarts += 1;
      setTimeout(() => launch(slot), config.respawnDelayMs);
    });
  };

  slots.forEach(launch);

  const killTimer = chaos
    ? setInterval(() => {
        const alive = slots.filter((slot) => slot.process !== undefined);
        if (alive.length === 0) return;
        const victim = alive[Math.floor(Math.random() * alive.length)];
        // SIGKILL, not SIGTERM: no drain, no ack, nothing cleaned up.
        victim?.process?.kill('SIGKILL');
        kills += 1;
      }, config.killIntervalMs)
    : undefined;

  const startedAt = Date.now();
  const deadline = startedAt + config.timeoutSeconds * 1_000;

  const publish = async (tally: Tally): Promise<void> => {
    await redis.set(
      KEYS.progress,
      JSON.stringify({
        delivered: tally.delivered,
        succeeded: tally.succeeded,
        failedAttempts: tally.failedAttempts,
        dlq: tally.deadLettered,
        duplicates: tally.duplicated,
        resolved: tally.resolved,
        e2eP50Ms: tally.e2eP50Ms,
        e2eP99Ms: tally.e2eP99Ms,
        kills,
        dlqNeverFailed: tally.deadLetteredNeverFailed,
      }),
    );
  };

  let finished = false;
  const tick = setInterval(() => {
    void (async () => {
      const tally = await reader.read();
      await publish(tally);

      const seconds = Math.round((Date.now() - startedAt) / 1_000);
      const up = slots.filter((slot) => slot.process !== undefined).length;
      console.log(
        `[${String(seconds).padStart(4)}s] workers ${up}/${config.workers}  kills ${kills}  │  ` +
          `resolved ${tally.resolved.toLocaleString()}/${config.messages.toLocaleString()}  ` +
          `ok ${tally.succeeded.toLocaleString()}  dlq ${tally.deadLettered.toLocaleString()}` +
          `(${tally.deadLetteredNeverFailed} never-failed)  dup ${tally.duplicated.toLocaleString()}`,
      );

      if (!finished && !config.stay && (tally.resolved >= config.messages || Date.now() > deadline)) {
        finished = true;
        await shutdown(tally.resolved >= config.messages ? 'complete' : 'timed out');
      }
    })();
  }, 1_000);

  const shutdown = async (reason: string): Promise<void> => {
    shuttingDown = true;
    clearInterval(tick);
    if (killTimer !== undefined) clearInterval(killTimer);

    console.log(`\nstopping workers (${reason})…`);
    slots.forEach((slot) => slot.process?.kill('SIGTERM'));
    await new Promise((resolve) => setTimeout(resolve, 2_000));
    slots.forEach((slot) => slot.process?.kill('SIGKILL'));

    // The DLQ stream is the authoritative record; onDlq callbacks can be lost
    // with the worker that fired them.
    const recovered = await reader.reconcileDlq(dlqKey(config.stream, config.group));
    const tally = await reader.read();
    await publish(tally);

    report(config, tally, kills, slots, recovered);

    await redis.quit();
    process.exit(tally.resolved >= config.messages ? 0 : 1);
  };

  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
};

const report = (
  config: { messages: number; killIntervalMs: number },
  tally: Tally,
  kills: number,
  slots: Slot[],
  recoveredFromDlqStream: number,
): void => {
  const restarts = slots.reduce((sum, slot) => sum + slot.restarts, 0);
  const shortfall = config.messages - tally.resolved;

  const rows = [
    '',
    `  delivered           ${tally.delivered.toLocaleString()}  (includes redeliveries)`,
    `  succeeded           ${tally.succeeded.toLocaleString()}`,
    `  failed attempts     ${tally.failedAttempts.toLocaleString()}`,
    `  dead-lettered       ${tally.deadLettered.toLocaleString()}`,
    `  duplicates          ${tally.duplicated.toLocaleString()}`,
    `  end-to-end          p50 ${tally.e2eP50Ms}ms  p99 ${tally.e2eP99Ms}ms`,
    '',
    `  workers killed      ${kills}  (${restarts} restarts)`,
    `  dlq, never failed   ${tally.deadLetteredNeverFailed}  ← retry budget spent on kills, not on failures`,
    recoveredFromDlqStream > 0
      ? `  dlq reconciled      ${recoveredFromDlqStream} dead letters the callbacks missed`
      : '',
    '',
    shortfall === 0
      ? `  ✓ no loss: ${tally.resolved.toLocaleString()}/${config.messages.toLocaleString()} accounted for`
      : `  ✗ LOSS: ${shortfall.toLocaleString()} of ${config.messages.toLocaleString()} never reached a terminal state`,
    '',
  ];

  console.log(rows.filter((row) => row !== '').join('\n'));
};

await main();
