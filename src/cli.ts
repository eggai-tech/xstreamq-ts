/**
 * The ops CLI.
 *
 * Every command here is a thin call onto the same public API a user has —
 * nothing reaches into Redis on its own. That is deliberate: the CLI is the
 * first real consumer of the ops surface, so if something is awkward to do here
 * it is awkward in the library, and the fix belongs there.
 *
 * **Zero dependencies.** Argument parsing is `node:util`'s `parseArgs`, which
 * Node has had since 18.3 — so the "no runtime dependencies" claim survives the
 * CLI intact (DECISIONS #31), rather than spending the one-small-library budget
 * DECISIONS #12 set aside.
 *
 * `run` takes its argv and its I/O and **returns** an exit code rather than
 * calling `process.exit`, so every command is testable in-process. `bin.ts` is
 * the shebang wrapper that turns that into a real exit.
 */

import { parseArgs } from 'node:util';

import { XStreamQ, type QueueDepth } from './client.js';
import { XStreamQError } from './errors.js';
import type { Message } from './envelope.js';
import type { Logger } from './logger.js';
import type { PendingSummary, RedriveReport } from './ops.js';
import { version } from './version.js';

/** Success, a command that failed, and a command that was never valid. */
export const EXIT_OK = 0;
export const EXIT_FAILURE = 1;
export const EXIT_USAGE = 2;

export interface CliIo {
  out: (text: string) => void;
  err: (text: string) => void;
  /**
   * Ask before something irreversible. Returning `false` cancels.
   *
   * Injected rather than read from stdin here, so a purge can be driven in a
   * test without a terminal.
   */
  confirm: (question: string) => Promise<boolean>;
}

const USAGE = `xstreamq — ops for a Redis Streams queue

Usage
  xstreamq <command> [arguments] [options]

Inspect
  ls                                 every (stream, group) xstreamq has registered
  depth <stream> <group>             sizes across the stream, its retry and its DLQ
  pending <stream> <group>           what is delivered but not yet acked, and to whom
  peek <stream>                      read entries without consuming them
  health                             probe the connection; exits 1 when unhealthy

Dead letters
  dlq ls <stream> <group>            list dead letters, oldest first
  dlq redrive <stream> <group> [id]  republish one dead letter, or all of them
  dlq purge <stream> <group> [id]    delete one dead letter, or all of them

Maintain
  compact <stream> [group]           trim what every consumer group is finished with;
                                     with a group, its retry stream too

Options
  --url <url>     Redis URL (default: $XSTREAMQ_URL, else redis://localhost:6379)
  --registry <k>  registry set key, if the app configured a non-default one
  --count <n>     entries to read, for peek and dlq ls (default: 10)
  --limit <n>     dead letters to redrive, for dlq redrive (default: all)
  --json          machine-readable output on stdout
  --yes           skip the confirmation prompt on a purge
  --help          this text
  --version       print the version

Notes
  Warnings go to stderr, so --json output on stdout stays parseable.
  A purge is the only command that destroys a dead letter, and there is no undo.`;

/** ioredis takes the URL; everything else is a flag. */
const OPTIONS = {
  url: { type: 'string' },
  registry: { type: 'string' },
  count: { type: 'string' },
  limit: { type: 'string' },
  json: { type: 'boolean', default: false },
  yes: { type: 'boolean', default: false },
  help: { type: 'boolean', default: false },
  version: { type: 'boolean', default: false },
} as const;

/** The `dlq` subcommands, named once so the error message cannot drift from them. */
const DLQ_SUBCOMMANDS = ['ls', 'redrive', 'purge'] as const;

/**
 * The invocations this CLI accepts, as data.
 *
 * `--help` is the reference and lives in `USAGE` above; this is the same surface
 * in a form a test can check the README against, so the examples in the docs
 * cannot quietly stop being real commands.
 */
export const KNOWN_COMMANDS: readonly string[] = ['ls', 'depth', 'pending', 'peek', 'compact', 'health', 'dlq'];
export const KNOWN_DLQ_SUBCOMMANDS: readonly string[] = DLQ_SUBCOMMANDS;
export const KNOWN_OPTIONS: readonly string[] = Object.keys(OPTIONS);

/** A message meant for the user, not a stack trace. */
class UsageError extends Error {}

/** `parseInt` returns NaN rather than throwing, so every numeric flag is guarded. */
const numeric = (raw: string | undefined, flag: string, fallback: number): number => {
  if (raw === undefined) return fallback;

  const value = Number.parseInt(raw, 10);
  if (Number.isNaN(value) || value <= 0) {
    throw new UsageError(`--${flag} must be a positive whole number; got ${raw}`);
  }
  return value;
};

/** Positional arguments, named, so a missing one says which one it was. */
const required = (positionals: string[], index: number, name: string): string => {
  const value = positionals[index];
  if (value === undefined || value === '') throw new UsageError(`missing <${name}>`);
  return value;
};

// -- human-readable rendering -------------------------------------------

/** `key: value` pairs, aligned on the colon. */
const table = (rows: [string, string | number | null][]): string => {
  const width = Math.max(...rows.map(([label]) => label.length));
  return rows.map(([label, value]) => `  ${label.padEnd(width)}  ${value ?? '—'}`).join('\n');
};

const renderDepth = (depth: QueueDepth): string =>
  `${depth.stream} (group ${depth.group})\n` +
  table([
    ['stream', depth.length],
    ['pending', depth.pending],
    ['lag', depth.lag],
    ['retry', depth.retry.length],
    ['retry pending', depth.retry.pending],
    ['dlq', depth.dlq.length],
  ]);

const renderPending = (summary: PendingSummary): string => {
  if (summary.count === 0) return 'nothing pending';

  const consumers = summary.consumers.map((c) => `  ${c.name}  ${c.count}`).join('\n');
  return (
    table([
      ['pending', summary.count],
      ['oldest', summary.minId ?? null],
      ['newest', summary.maxId ?? null],
    ]) + (consumers === '' ? '' : `\n\nby consumer\n${consumers}`)
  );
};

/** One line per message: id, retry count, and the body as stored. */
const renderMessages = (messages: Message[]): string => {
  if (messages.length === 0) return 'no entries';

  return messages
    .map((message) => {
      const original = message.originalMessageId === undefined ? '' : `  oid=${message.originalMessageId}`;
      return `${message.id}  rc=${message.retryCount}${original}  ${JSON.stringify(message.body)}`;
    })
    .join('\n');
};

const renderRedrive = (report: RedriveReport): string => {
  const lines = [`redriven ${report.redriven.length}`];
  if (report.gone.length > 0) lines.push(`already gone ${report.gone.length}`);
  if (report.unredrivable.length > 0) {
    // These are the entries a human most needs to see: they have no body to
    // republish and are still sitting in the DLQ.
    lines.push(`unredrivable ${report.unredrivable.length} (left in the DLQ): ${report.unredrivable.join(', ')}`);
  }
  return lines.join('\n');
};

// -- commands ------------------------------------------------------------

interface Context {
  dq: XStreamQ;
  io: CliIo;
  positionals: string[];
  count: number;
  limit: number | undefined;
  json: boolean;
  yes: boolean;
}

/** Print a result as JSON or as text, depending on the flag. */
const emit = (ctx: Context, value: unknown, text: () => string): void => {
  ctx.io.out(ctx.json ? JSON.stringify(value, null, 2) : text());
};

const commands: Record<string, (ctx: Context) => Promise<number>> = {
  ls: async (ctx) => {
    const entries = await ctx.dq.registered();

    emit(ctx, entries, () =>
      entries.length === 0
        ? 'nothing registered'
        : entries.map((entry) => `${entry.stream}  ${entry.group}`).join('\n'),
    );
    return EXIT_OK;
  },

  depth: async (ctx) => {
    const depth = await ctx.dq.depth(required(ctx.positionals, 0, 'stream'), required(ctx.positionals, 1, 'group'));

    emit(ctx, depth, () => renderDepth(depth));
    return EXIT_OK;
  },

  pending: async (ctx) => {
    const summary = await ctx.dq.pending(required(ctx.positionals, 0, 'stream'), required(ctx.positionals, 1, 'group'));

    emit(ctx, summary, () => renderPending(summary));
    return EXIT_OK;
  },

  peek: async (ctx) => {
    const messages = await ctx.dq.peek(required(ctx.positionals, 0, 'stream'), { count: ctx.count });

    emit(ctx, messages, () => renderMessages(messages));
    return EXIT_OK;
  },

  compact: async (ctx) => {
    const stream = required(ctx.positionals, 0, 'stream');
    const group = ctx.positionals[1];

    const removed = await ctx.dq.compact(stream);
    const retryRemoved = group === undefined ? undefined : await ctx.dq.compactRetry(stream, group);

    emit(ctx, { stream, removed, retryRemoved }, () =>
      retryRemoved === undefined
        ? `removed ${removed} entries`
        : `removed ${removed} entries, and ${retryRemoved} from the retry stream`,
    );
    return EXIT_OK;
  },

  health: async (ctx) => {
    const report = await ctx.dq.health();

    emit(ctx, report, () =>
      [
        report.healthy ? 'healthy' : 'UNHEALTHY',
        ...table([
          ['redis', report.redis],
          ['reclaimer', report.reclaimer],
          ['consumers', report.consumers.length],
        ]).split('\n'),
      ].join('\n'),
    );
    // An exit code a container healthcheck or a deploy script can branch on.
    return report.healthy ? EXIT_OK : EXIT_FAILURE;
  },

  dlq: async (ctx) => {
    const subcommand = ctx.positionals[0];
    const rest = ctx.positionals.slice(1);
    const stream = (): string => required(rest, 0, 'stream');
    const group = (): string => required(rest, 1, 'group');

    switch (subcommand) {
      case 'ls': {
        const messages = await ctx.dq.dlqMessages(stream(), group(), { count: ctx.count });

        emit(ctx, messages, () => renderMessages(messages));
        return EXIT_OK;
      }

      case 'redrive': {
        const id = rest[2];
        if (id !== undefined) {
          const newId = await ctx.dq.redrive(stream(), group(), id);

          emit(ctx, { id, newId: newId ?? null }, () =>
            newId === undefined ? `${id} was already gone` : `${id} redriven as ${newId}`,
          );
          return EXIT_OK;
        }

        const report = await ctx.dq.redriveAll(stream(), group(), ctx.limit === undefined ? {} : { limit: ctx.limit });

        emit(ctx, report, () => renderRedrive(report));
        return EXIT_OK;
      }

      case 'purge': {
        const id = rest[2];
        const what = id === undefined ? 'every dead letter' : id;
        // The only command in the library that destroys a dead letter, and there
        // is no undo — so it asks, unless told not to.
        if (!ctx.yes && !(await ctx.io.confirm(`Permanently delete ${what} from ${stream()}/${group()}?`))) {
          ctx.io.err('cancelled');
          return EXIT_FAILURE;
        }

        if (id !== undefined) {
          const deleted = await ctx.dq.purge(stream(), group(), id);

          emit(ctx, { id, deleted }, () => (deleted ? `${id} purged` : `${id} was already gone`));
          return EXIT_OK;
        }

        const purged = await ctx.dq.purgeAll(stream(), group());

        emit(ctx, { purged }, () => `purged ${purged} dead letters`);
        return EXIT_OK;
      }

      default:
        throw new UsageError(`unknown dlq subcommand '${subcommand ?? ''}'; expected ${DLQ_SUBCOMMANDS.join(', ')}`);
    }
  },
};

/**
 * A logger that keeps stdout clean.
 *
 * Warnings from the library — a registry write that failed, a config that will
 * not do what it looks like — are worth seeing, but they must not land in the
 * middle of `--json` output. stderr is exactly the channel for that.
 */
const cliLogger = (io: CliIo): Logger => ({
  debug: () => {},
  info: () => {},
  warn: (message) => io.err(`warning: ${message}`),
  error: (message) => io.err(`error: ${message}`),
});

/**
 * Run one command and return its exit code.
 *
 * Never calls `process.exit` and never throws: a failure becomes a message on
 * stderr and a non-zero code, which is what a shell and a test both want.
 */
export const run = async (argv: string[], io: CliIo): Promise<number> => {
  let parsed;
  try {
    parsed = parseArgs({ args: argv, options: OPTIONS, allowPositionals: true });
  } catch (error) {
    // parseArgs throws on an unknown flag, which is a usage problem, not a crash.
    io.err(error instanceof Error ? error.message : String(error));
    io.err('\nRun `xstreamq --help` for usage.');
    return EXIT_USAGE;
  }

  const { values, positionals } = parsed;

  if (values.version) {
    io.out(version);
    return EXIT_OK;
  }
  const [command, ...rest] = positionals;
  if (values.help || command === undefined) {
    io.out(USAGE);
    return command === undefined && !values.help ? EXIT_USAGE : EXIT_OK;
  }

  const handler = commands[command];
  if (handler === undefined) {
    io.err(`unknown command '${command}'\n\nRun \`xstreamq --help\` for usage.`);
    return EXIT_USAGE;
  }

  let dq: XStreamQ | undefined;
  try {
    const count = numeric(values.count, 'count', 10);
    const limit = values.limit === undefined ? undefined : numeric(values.limit, 'limit', 0);

    dq = new XStreamQ({
      url: values.url ?? process.env['XSTREAMQ_URL'] ?? 'redis://localhost:6379',
      logger: cliLogger(io),
      // Only override when asked: `XStreamQ` owns the default, and repeating it
      // here is how the two drift apart.
      ...(values.registry === undefined ? {} : { registryKey: values.registry }),
    });
    await dq.start();

    return await handler({ dq, io, positionals: rest, count, limit, json: values.json, yes: values.yes });
  } catch (error) {
    if (error instanceof UsageError) {
      io.err(`${error.message}\n\nRun \`xstreamq --help\` for usage.`);
      return EXIT_USAGE;
    }

    // An XStreamQError is already phrased for a human; anything else gets its
    // message, because a stack trace is not what an operator needs at 3am.
    io.err(error instanceof XStreamQError || error instanceof Error ? error.message : String(error));
    return EXIT_FAILURE;
  } finally {
    // Always, or the CLI hangs on an open socket instead of exiting.
    await dq?.stop().catch(() => undefined);
  }
};
