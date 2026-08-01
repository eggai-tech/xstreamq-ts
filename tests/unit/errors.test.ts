import { describe, expect, it } from 'vitest';

import { DecodeError, DonkeyQError, EncodeError, UnredrivableError, ValidationError } from '../../src/errors.js';

const subclasses = [
  ['EncodeError', EncodeError],
  ['DecodeError', DecodeError],
  ['ValidationError', ValidationError],
  ['UnredrivableError', UnredrivableError],
] as const;

describe('the error hierarchy', () => {
  // Callers catch DonkeyQError to mean "this came from the queue"; instanceof
  // has to hold for that to be usable.
  it.each(subclasses)('%s is a DonkeyQError and an Error', (_name, Cls) => {
    const error = new Cls('boom');

    expect(error).toBeInstanceOf(Cls);
    expect(error).toBeInstanceOf(DonkeyQError);
    expect(error).toBeInstanceOf(Error);
  });

  it.each(subclasses)('%s sets its own name, so logs are readable', (name, Cls) => {
    expect(new Cls('boom').name).toBe(name);
    expect(String(new Cls('boom'))).toBe(`${name}: boom`);
  });

  it.each(subclasses)('%s keeps the cause it was given', (_name, Cls) => {
    const cause = new Error('underlying');

    expect(new Cls('boom', { cause }).cause).toBe(cause);
  });

  it('has a base that is itself an Error', () => {
    expect(new DonkeyQError('boom').name).toBe('DonkeyQError');
  });
});

describe('ValidationError', () => {
  it('carries the issues that caused it', () => {
    const issues = [{ message: 'expected number', path: ['id'] }];

    expect(new ValidationError('bad', { issues }).issues).toEqual(issues);
  });

  it('defaults to no issues', () => {
    expect(new ValidationError('bad').issues).toEqual([]);
  });
});
