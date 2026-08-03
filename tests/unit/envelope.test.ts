import { describe, expect, it } from 'vitest';

import {
  decode,
  decodeLenient,
  encode,
  FIELD_BODY,
  FIELD_HEADERS,
  FIELD_OID,
  FIELD_RETRY,
  type EnvelopeFields,
} from '../../src/envelope.js';
import { DecodeError, EncodeError } from '../../src/errors.js';
import { isErr, isOk } from '../../src/result.js';

const unwrap = <T, E>(result: { ok: true; value: T } | { ok: false; error: E }): T => {
  if (!result.ok) throw new Error(`expected ok, got ${String(result.error)}`);
  return result.value;
};

describe('encode', () => {
  it('writes the body as compact JSON and a base-10 retry count', () => {
    const fields = unwrap(encode({ id: 1, total: 42 }));

    expect(fields[FIELD_BODY]).toBe('{"id":1,"total":42}');
    expect(fields[FIELD_RETRY]).toBe('0');
  });

  it('omits headers when there are none', () => {
    expect(unwrap(encode({ id: 1 }))).not.toHaveProperty(FIELD_HEADERS);
    expect(unwrap(encode({ id: 1 }, { headers: {} }))).not.toHaveProperty(FIELD_HEADERS);
  });

  it('carries headers as their own JSON field', () => {
    const fields = unwrap(encode({ id: 1 }, { headers: { traceId: 'abc' } }));

    expect(fields[FIELD_HEADERS]).toBe('{"traceId":"abc"}');
  });

  it('encodes any JSON-able body, not just objects', () => {
    expect(unwrap(encode('hello'))[FIELD_BODY]).toBe('"hello"');
    expect(unwrap(encode(42))[FIELD_BODY]).toBe('42');
    expect(unwrap(encode(null))[FIELD_BODY]).toBe('null');
    expect(unwrap(encode([1, 2]))[FIELD_BODY]).toBe('[1,2]');
  });

  it('reports an unserialisable body instead of writing a broken entry', () => {
    const circular: Record<string, unknown> = {};
    circular['self'] = circular;

    const result = encode(circular);

    expect(isErr(result)).toBe(true);
    if (isErr(result)) expect(result.error).toBeInstanceOf(EncodeError);
  });

  // JSON.stringify(undefined) returns undefined rather than throwing, which
  // would put a non-string into a stream field.
  it('rejects an undefined body', () => {
    expect(isErr(encode(undefined))).toBe(true);
  });
});

describe('decode', () => {
  it('round-trips an encoded body', () => {
    const fields = unwrap(encode({ id: 1 }, { headers: { traceId: 'abc' } }));
    const msg = unwrap(decode('1-0', fields, { stream: '{orders}' }));

    expect(msg.body).toEqual({ id: 1 });
    expect(msg.headers).toEqual({ traceId: 'abc' });
    expect(msg.id).toBe('1-0');
    expect(msg.stream).toBe('{orders}');
    expect(msg.retryCount).toBe(0);
    expect(msg.originalMessageId).toBeUndefined();
  });

  it('reads the retry count and the stamped original id', () => {
    const msg = unwrap(decode('9-0', { [FIELD_BODY]: '{}', [FIELD_RETRY]: '3', [FIELD_OID]: '1-0' }));

    expect(msg.retryCount).toBe(3);
    expect(msg.originalMessageId).toBe('1-0');
  });

  it('defaults headers to empty when absent', () => {
    expect(unwrap(decode('1-0', { [FIELD_BODY]: '{}' })).headers).toEqual({});
  });

  it('is a DecodeError when the body field is missing — the poison signal', () => {
    const result = decode('1-0', { [FIELD_RETRY]: '0' });

    expect(isErr(result)).toBe(true);
    if (isErr(result)) {
      expect(result.error).toBeInstanceOf(DecodeError);
      expect(result.error.message).toContain('1-0');
    }
  });

  it('is a DecodeError when the body will not parse', () => {
    const result = decode('1-0', { [FIELD_BODY]: '{not json' });

    expect(isErr(result)).toBe(true);
    if (isErr(result)) expect(result.error).toBeInstanceOf(DecodeError);
  });
});

// The envelope is an open contract: a foreign producer may write a bare {b: ...}
// entry. The Lua defaults rc to 0 too — if the two disagreed, the first handler
// failure would misroute (straight to DLQ, or ack-and-drop).
describe('decode — open-contract defaults', () => {
  it('accepts a bare body-only entry', () => {
    const msg = unwrap(decode('1-0', { [FIELD_BODY]: '{"id":1}' }));

    expect(msg.body).toEqual({ id: 1 });
    expect(msg.retryCount).toBe(0);
  });

  it.each([
    ['missing', undefined],
    ['empty', ''],
    ['non-numeric', 'abc'],
    ['fractional', '1.5'],
    // Every one of these parses as a number somewhere but is not a retry count.
    // `reclaim.lua`'s parse_rc rejects the same set — a bare tonumber() there
    // would accept all four and disagree with this side.
    ['negative', '-5'],
    ['whitespace-padded', ' 3'],
    ['hexadecimal', '0x10'],
    ['exponent', '1e3'],
  ])('treats a %s retry count as 0, not as poison', (_label, rc) => {
    const fields: EnvelopeFields = { [FIELD_BODY]: '{}' };
    if (rc !== undefined) fields[FIELD_RETRY] = rc;

    const result = decode('1-0', fields);

    expect(isOk(result)).toBe(true);
    expect(unwrap(result).retryCount).toBe(0);
  });

  // The one that costs messages if it is wrong. A negative rc read as-is makes
  // `rc + 1` climb from below zero, so it never crosses maxRetries: the message
  // retries forever and is never dead-lettered, with maxRetries silently not
  // applying to it.
  it('never reports a negative retry count', () => {
    for (const rc of ['-1', '-5', '-999999']) {
      expect(unwrap(decode('1-0', { [FIELD_BODY]: '{}', [FIELD_RETRY]: rc })).retryCount).toBe(0);
    }
  });

  it('never lets broken headers turn a good message into poison', () => {
    const msg = unwrap(decode('1-0', { [FIELD_BODY]: '{"id":1}', [FIELD_HEADERS]: 'not json' }));

    expect(msg.body).toEqual({ id: 1 });
    expect(msg.headers).toEqual({});
  });

  it('ignores headers that are not an object', () => {
    expect(unwrap(decode('1-0', { [FIELD_BODY]: '{}', [FIELD_HEADERS]: '[1,2]' })).headers).toEqual({});
  });
});

describe('dedupId', () => {
  it('is the entry id on the first delivery, when nothing has been stamped yet', () => {
    expect(unwrap(decode('1-0', { [FIELD_BODY]: '{}' })).dedupId).toBe('1-0');
  });

  // After a retry hop the entry id is a retry-stream id, so only the stamped
  // original id is stable across attempts.
  it('is the original id once the message has been reclaimed', () => {
    const msg = unwrap(decode('99-0', { [FIELD_BODY]: '{}', [FIELD_OID]: '1-0' }));

    expect(msg.dedupId).toBe('1-0');
  });
});

// A poison dead letter lands in the DLQ precisely because it is undecodable, so
// a strict decode would make one bad entry break listing the whole DLQ.
describe('decodeLenient', () => {
  it('matches decode on a good entry', () => {
    const fields = unwrap(encode({ id: 1 }));

    expect(decodeLenient('1-0', fields)).toEqual(unwrap(decode('1-0', fields)));
  });

  it('returns the raw fields as the body instead of failing', () => {
    const fields = { [FIELD_RETRY]: '2', [FIELD_OID]: '1-0', junk: 'x' };
    const msg = decodeLenient('9-0', fields);

    expect(msg.body).toEqual(fields);
    expect(msg.retryCount).toBe(2);
    expect(msg.originalMessageId).toBe('1-0');
    expect(msg.dedupId).toBe('1-0');
  });

  it('survives an unparseable body', () => {
    const msg = decodeLenient('9-0', { [FIELD_BODY]: '{not json' });

    expect(msg.body).toEqual({ [FIELD_BODY]: '{not json' });
  });

  it('survives a completely empty entry', () => {
    expect(decodeLenient('9-0', {}).body).toEqual({});
  });
});
