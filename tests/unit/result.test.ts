import { describe, expect, it, vi } from 'vitest';

import {
  attempt,
  err,
  isErr,
  isOk,
  map,
  mapErr,
  ok,
  pipe,
  pipeAsync,
  andThen,
  unwrapOr,
  type Result,
} from '../../src/result.js';

describe('ok / err', () => {
  it('carries a value or an error, and the two are distinguishable', () => {
    expect(ok(1)).toEqual({ ok: true, value: 1 });
    expect(err('boom')).toEqual({ ok: false, error: 'boom' });
    expect(isOk(ok(1))).toBe(true);
    expect(isErr(err('boom'))).toBe(true);
  });

  it('treats a falsy success value as success', () => {
    expect(isOk(ok(undefined))).toBe(true);
    expect(isOk(ok(0))).toBe(true);
    expect(isOk(ok(null))).toBe(true);
  });
});

// A module that exports `then` makes its own namespace object a thenable, so
// `await import('xstreamq')` calls it as then(resolve, reject) and never settles
// — every importer hangs, including the test runner. Cheap to reintroduce by
// renaming andThen back, so it is worth asserting.
describe('module shape', () => {
  it.each([
    ['result', () => import('../../src/result.js')],
    ['index', () => import('../../src/index.js')],
    ['envelope', () => import('../../src/envelope.js')],
    ['schema', () => import('../../src/schema.js')],
    ['keys', () => import('../../src/keys.js')],
    ['errors', () => import('../../src/errors.js')],
  ] as const)('%s resolves when awaited — no export named `then`', async (_name, load) => {
    const mod = await load();

    expect(mod).not.toHaveProperty('then');
  });
});

describe('andThen / map / mapErr / unwrapOr', () => {
  it('chains on success', () => {
    expect(andThen(ok(2), (n) => ok(n * 3))).toEqual(ok(6));
    expect(map(ok(2), (n) => n * 3)).toEqual(ok(6));
  });

  it('passes an error straight through without running the step', () => {
    const step = vi.fn(() => ok(1));

    expect(andThen(err('boom'), step)).toEqual(err('boom'));
    expect(map(err('boom'), step)).toEqual(err('boom'));
    expect(step).not.toHaveBeenCalled();
  });

  it('maps the error side only', () => {
    expect(mapErr(err('boom'), (e) => `${e}!`)).toEqual(err('boom!'));
    expect(mapErr(ok(1), () => 'unused')).toEqual(ok(1));
  });

  it('falls back only on error', () => {
    expect(unwrapOr(ok(1), 9)).toBe(1);
    expect(unwrapOr(err('boom'), 9)).toBe(9);
  });
});

describe('attempt', () => {
  it('captures a throw as an error', () => {
    const result = attempt(
      () => JSON.parse('{nope') as unknown,
      (cause) => `bad json: ${String(cause)}`,
    );

    expect(isErr(result)).toBe(true);
  });

  it('passes a successful call through', () => {
    expect(attempt(() => 1, String)).toEqual(ok(1));
  });
});

describe('pipe', () => {
  const double = (n: number): Result<number, Error> => ok(n * 2);
  const stringify = (n: number): Result<string, Error> => ok(String(n));

  it('threads a value through every step', () => {
    expect(pipe(2, double, double, stringify)).toEqual(ok('8'));
  });

  it('short-circuits at the first error and skips the rest', () => {
    const later = vi.fn(stringify);
    const boom = (): Result<number, Error> => err(new Error('boom'));

    const result = pipe(2, double, boom, later);

    expect(isErr(result)).toBe(true);
    expect(later).not.toHaveBeenCalled();
  });
});

describe('pipeAsync', () => {
  const load = async (id: number) => ok({ id });
  const authorize = async (user: { id: number }) => (user.id === 1 ? ok(user) : err(new Error('forbidden')));
  const render = (user: { id: number }) => ok(`user ${user.id}`);

  it('threads through async and sync steps alike', async () => {
    await expect(pipeAsync(1, load, authorize, render)).resolves.toEqual(ok('user 1'));
  });

  it('short-circuits at the first error', async () => {
    const render = vi.fn((user: { id: number }) => ok(`user ${user.id}`));

    const result = await pipeAsync(2, load, authorize, render);

    expect(isErr(result)).toBe(true);
    expect(render).not.toHaveBeenCalled();
  });

  it('runs steps in order', async () => {
    const seen: string[] = [];
    const step = (name: string) => async (n: number) => {
      seen.push(name);
      return ok(n);
    };

    await pipeAsync(1, step('first'), step('second'), step('third'));

    expect(seen).toEqual(['first', 'second', 'third']);
  });
});
