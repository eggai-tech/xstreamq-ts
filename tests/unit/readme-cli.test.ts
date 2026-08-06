import { describe, expect, it } from 'vitest';
import { readFileSync } from 'node:fs';

import { KNOWN_COMMANDS, KNOWN_DLQ_SUBCOMMANDS, KNOWN_OPTIONS } from '../../src/cli.js';

/**
 * Every `xstreamq …` line in the README has to be a real invocation.
 *
 * `--help` is the CLI's reference and the only place the full surface is
 * written out; the README carries a sample. A sample is exactly the thing that
 * rots — a renamed command or a dropped flag leaves it wrong with nothing to
 * notice, which is how `maxRetries: -1` survived in the docs for six
 * milestones.
 *
 * Checked statically rather than by running them: several of these commands
 * mutate a queue, and `dlq purge --yes` in particular is the one command in the
 * library that destroys data. A test suite must not execute the documentation.
 */
const README = readFileSync(new URL('../../README.md', import.meta.url), 'utf8');

const documentedCommands = (): string[][] =>
  README.split('\n')
    .map((line) => line.trim())
    .filter((line) => line.startsWith('xstreamq '))
    // Strip the trailing `# explanatory comment` some examples carry.
    .map((line) => line.replace(/\s+#.*$/, ''))
    .map((line) => line.split(/\s+/).slice(1));

describe('the CLI examples in the README', () => {
  it('finds some to check', () => {
    // A parser that silently matches nothing would make every test below vacuous.
    expect(documentedCommands().length).toBeGreaterThan(5);
  });

  it.each(documentedCommands().map((argv) => [argv.join(' '), argv] as const))(
    'xstreamq %s is a real invocation',
    (_label, argv) => {
      const [command, ...rest] = argv;

      expect(KNOWN_COMMANDS, `unknown command '${String(command)}'`).toContain(command);

      if (command === 'dlq') {
        expect(KNOWN_DLQ_SUBCOMMANDS, `unknown dlq subcommand '${String(rest[0])}'`).toContain(rest[0]);
      }

      for (const token of rest.filter((value) => value.startsWith('--'))) {
        expect(KNOWN_OPTIONS, `unknown flag '${token}'`).toContain(token.slice(2));
      }
    },
  );
});

describe('the README points at the reference', () => {
  // The CLI is self-documenting, but only for someone who knows to ask.
  it('tells the reader that --help exists', () => {
    expect(README).toMatch(/xstreamq --help/);
  });

  it('shows every command at least once', () => {
    const shown = new Set(documentedCommands().map(([command]) => command));

    expect([...KNOWN_COMMANDS].filter((command) => !shown.has(command))).toEqual([]);
  });
});
