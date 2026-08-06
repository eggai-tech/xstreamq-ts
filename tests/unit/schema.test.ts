import { describe, expect, it } from 'vitest';
import { z } from 'zod';

import { XStreamQError, ValidationError } from '../../src/errors.js';
import { isErr, isOk, ok, type Result } from '../../src/result.js';
import { resolveSchema, type Schema } from '../../src/schema.js';

const unwrap = <T, E>(result: Result<T, E>): T => {
  if (!result.ok) throw new Error(`expected ok, got ${String(result.error)}`);
  return result.value;
};

const Order = z.object({ id: z.number(), total: z.number() });

describe('resolveSchema', () => {
  it('returns undefined when there is no schema — bodies stay plain JSON', () => {
    expect(unwrap(resolveSchema(undefined))).toBeUndefined();
  });

  it('accepts a Standard Schema validator', () => {
    expect(unwrap(resolveSchema(Order))).toBeDefined();
  });

  it('accepts a custom dump/load adapter unchanged', () => {
    const adapter: Schema<number> = { dump: () => ok(1), load: () => ok(1) };

    expect(unwrap(resolveSchema(adapter))).toBe(adapter);
  });

  it.each([
    ['a string', 'nope'],
    ['a number', 42],
    ['a plain object', { validate: () => true }],
    ['null', null],
  ])('rejects %s as a usage error', (_label, spec) => {
    const result = resolveSchema(spec as never);

    expect(isErr(result)).toBe(true);
    if (isErr(result)) expect(result.error).toBeInstanceOf(XStreamQError);
  });
});

describe('a resolved Standard Schema', () => {
  const schema = unwrap(resolveSchema(Order));

  it('validates and returns the parsed body on load', async () => {
    await expect(schema?.load({ id: 1, total: 42 })).resolves.toEqual(ok({ id: 1, total: 42 }));
  });

  it('validates on dump, so a bad body never reaches the stream', async () => {
    const result = await schema?.dump({ id: 'not a number', total: 42 });

    expect(result && isErr(result)).toBe(true);
  });

  // A body that will never validate must not be retried forever against a
  // handler that cannot accept it — the consume loop treats this as poison.
  it('reports a load failure as a ValidationError carrying the issues', async () => {
    const result = await schema?.load({ id: 'nope' });

    expect(result && isErr(result)).toBe(true);
    if (result && isErr(result)) {
      expect(result.error).toBeInstanceOf(ValidationError);
      expect(result.error.issues.length).toBeGreaterThan(0);
      expect(result.error.message).toContain('id');
    }
  });

  it('names the failing path in the message', async () => {
    const Nested = z.object({ order: z.object({ id: z.number() }) });
    const nested = unwrap(resolveSchema(Nested));

    const result = await nested?.load({ order: { id: 'x' } });

    if (result && isErr(result)) {
      expect(result.error.message).toContain('order.id');
      expect(result.error.issues[0]?.path).toEqual(['order', 'id']);
    } else {
      expect.unreachable('expected a validation failure');
    }
  });
});

describe('async validators', () => {
  it('are awaited like any other', async () => {
    const Slow = z.string().refine(async (v) => v.length > 2, { message: 'too short' });
    const schema = unwrap(resolveSchema(Slow));

    expect(isOk(await schema!.load('abc'))).toBe(true);
    expect(isErr(await schema!.load('a'))).toBe(true);
  });
});
