#!/usr/bin/env node
/**
 * The `xstreamq` executable.
 *
 * Everything interesting is in `cli.ts`, which returns an exit code rather than
 * calling `process.exit` so it can be driven from a test. This file is the thin
 * layer that a shell needs: real stdout/stderr, a real prompt, and a real exit.
 */

import { createInterface } from 'node:readline/promises';

import { EXIT_FAILURE, run, type CliIo } from './cli.js';

/**
 * Ask on the terminal — and refuse to guess when there is no terminal.
 *
 * A purge in a pipeline or a CI job has no one to answer, and defaulting to
 * "yes" there would delete dead letters nobody asked to delete. So a non-TTY
 * declines and says which flag to pass instead.
 */
const confirm = async (question: string): Promise<boolean> => {
  if (!process.stdin.isTTY) {
    process.stderr.write('not a terminal, so there is nobody to ask; pass --yes to confirm\n');
    return false;
  }

  const rl = createInterface({ input: process.stdin, output: process.stderr });
  try {
    const answer = await rl.question(`${question} [y/N] `);
    return answer.trim().toLowerCase() === 'y' || answer.trim().toLowerCase() === 'yes';
  } finally {
    rl.close();
  }
};

const io: CliIo = {
  out: (text) => process.stdout.write(`${text}\n`),
  err: (text) => process.stderr.write(`${text}\n`),
  confirm,
};

const code = await run(process.argv.slice(2), io).catch((error: unknown) => {
  // run() handles its own errors, so reaching here means something escaped it.
  // Still better than an unhandled rejection with a stack the operator cannot use.
  process.stderr.write(`${error instanceof Error ? error.message : String(error)}\n`);
  return EXIT_FAILURE;
});

process.exitCode = code;
