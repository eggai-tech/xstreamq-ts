import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';

import { EXIT_OK, EXIT_USAGE, run, type CliIo } from '../../src/cli.js';
import { version } from '../../src/version.js';

/**
 * Everything here is reachable without a Redis: usage, version, and the argument
 * errors `run` rejects before it opens a connection. Anything that talks to a
 * server lives in `tests/integration/cli.test.ts`.
 */
const capture = (): { io: CliIo; out: () => string; err: () => string } => {
  const out: string[] = [];
  const err: string[] = [];

  return {
    io: {
      out: (text) => out.push(text),
      err: (text) => err.push(text),
      confirm: () => Promise.reject(new Error('should not prompt without a command that purges')),
    },
    out: () => out.join('\n'),
    err: () => err.join('\n'),
  };
};

describe('usage', () => {
  it('prints help and succeeds for --help', async () => {
    const { io, out } = capture();

    expect(await run(['--help'], io)).toBe(EXIT_OK);
    expect(out()).toContain('xstreamq — ops for a Redis Streams queue');
  });

  // Help, but as a correction rather than an answer — so a bare `xstreamq` in a
  // script does not read as success.
  it('prints help but fails when given no command', async () => {
    const { io, out } = capture();

    expect(await run([], io)).toBe(EXIT_USAGE);
    expect(out()).toContain('Usage');
  });

  it('documents every command it accepts', async () => {
    const { io, out } = capture();
    await run(['--help'], io);

    for (const command of ['ls', 'depth', 'pending', 'peek', 'health', 'dlq', 'compact']) {
      expect(out()).toContain(command);
    }
  });

  it('names the destructive command as destructive', async () => {
    const { io, out } = capture();
    await run(['--help'], io);

    expect(out()).toMatch(/no undo/);
  });
});

describe('version', () => {
  it('prints it', async () => {
    const { io, out } = capture();

    expect(await run(['--version'], io)).toBe(EXIT_OK);
    expect(out()).toBe(version);
  });

  // Two files, one number. The CLI reports one of them and npm publishes the
  // other, so a drift here ships a package that lies about itself.
  it('matches package.json', () => {
    const pkg = JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8')) as {
      version: string;
    };

    expect(version).toBe(pkg.version);
  });
});

// A usage error must be distinguishable from a command that ran and failed:
// exit 2 means "you typed something wrong", exit 1 means "it did not work".
describe('argument errors exit 2, before anything connects', () => {
  it.each([
    ['an unknown command', ['frobnicate']],
    ['an unknown flag', ['depth', '--nope']],
    ['an unknown dlq subcommand', ['dlq', 'bogus', 'orders', 'svc']],
  ])('rejects %s', async (_label, argv) => {
    const { io } = capture();

    expect(await run(argv, io)).toBe(EXIT_USAGE);
  });

  it('points at --help', async () => {
    const { io, err } = capture();
    await run(['frobnicate'], io);

    expect(err()).toContain('xstreamq --help');
  });
});
