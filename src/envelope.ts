/**
 * The stream envelope.
 *
 * Each stream entry is a small set of string fields:
 *
 *     b    the user message body, as a compact JSON string (the only JSON we store)
 *     rc   the retry count, as a base-10 integer string ("0", "1", ...)
 *     oid  the original stream-entry id, stamped on first reclaim (absent until then)
 *     h    optional headers, as a JSON string (absent when empty)
 *
 * Keeping the body in its own opaque field (`b`) — rather than nesting it inside
 * one big JSON document — means the server-side Lua reclaim script never has to
 * parse or re-encode the user payload: it only bumps `rc` and stamps `oid`. That
 * sidesteps any cjson number-precision / empty-table ambiguity on the body and
 * keeps the atomic move trivially cheap.
 *
 * The envelope is an **open contract**: a foreign producer may write a bare
 * `{b: ...}` entry, so `rc`/`oid`/`h` are all optional and defaulted here. The
 * Lua defaults `rc` the same way — if the two disagreed, the first handler
 * failure would misroute. Any change here is a joint change with both `.lua`
 * files.
 */

import { DecodeError, EncodeError } from './errors.js';
import { err, ok, type Result } from './result.js';

// Field names, kept terse because they repeat on every entry, and referenced
// from src/lua/reclaim.lua — keep them in sync.
export const FIELD_BODY = 'b';
export const FIELD_RETRY = 'rc';
export const FIELD_OID = 'oid';
export const FIELD_HEADERS = 'h';

/** The raw string fields of one stream entry. */
export type EnvelopeFields = Record<string, string>;

/** A decoded message handed to a subscriber handler. */
export interface Message<T = unknown> {
  /** The user payload. */
  readonly body: T;
  /**
   * The stream-entry id this delivery came from (`<ms>-<seq>`). On a retry
   * delivery this is the id *in the retry stream*, not the original — use
   * {@link Message.dedupId} for cross-attempt deduplication.
   */
  readonly id: string;
  /** How many times this message has been reclaimed: 0 on first delivery. */
  readonly retryCount: number;
  /**
   * The id the message was first published under, stamped when it is first
   * reclaimed. `undefined` on the very first delivery, before any reclaim.
   */
  readonly originalMessageId: string | undefined;
  /** Optional user headers carried alongside the body. */
  readonly headers: Record<string, unknown>;
  /** The stream key this delivery was read from (main or retry). */
  readonly stream: string;
  /**
   * The stable id to deduplicate on: `originalMessageId` if set, else `id`.
   *
   * On the first delivery there has been no reclaim yet, so there is no
   * `originalMessageId` — and the entry's own `id` already *is* the original.
   */
  readonly dedupId: string;
}

/**
 * `rc` is a **non-negative integer string**, or it is nothing.
 *
 * A retry count is only ever written by us or by the Lua, both of which write a
 * plain non-negative integer. Anything else on the wire came from a foreign
 * producer, and the open-contract rule says treat it as 0 rather than as poison.
 *
 * The `-` is deliberately absent from the pattern. A negative count parses fine
 * as a number but is not a retry count, and trusting one means `rc + 1` climbs
 * from below zero and never crosses `maxRetries` — the message retries forever
 * and is never dead-lettered. `reclaim.lua` matches this pattern exactly; if the
 * two ever diverge the disagreement becomes a routing bug.
 */
const RETRY_COUNT_PATTERN = /^\d+$/;

const parseRetryCount = (raw: string | undefined): number =>
  raw !== undefined && RETRY_COUNT_PATTERN.test(raw) ? Number.parseInt(raw, 10) : 0;

const parseHeaders = (raw: string | undefined): Record<string, unknown> => {
  if (raw === undefined) return {};
  try {
    const parsed: unknown = JSON.parse(raw);
    return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    // Headers are decoration, never a routing input — a broken `h` must not make
    // an otherwise good message poison.
    return {};
  }
};

const message = <T>(
  body: T,
  id: string,
  fields: EnvelopeFields,
  stream: string,
  headers: Record<string, unknown>,
): Message<T> => {
  const originalMessageId = fields[FIELD_OID];
  return {
    body,
    id,
    retryCount: parseRetryCount(fields[FIELD_RETRY]),
    originalMessageId,
    headers,
    stream,
    dedupId: originalMessageId ?? id,
  };
};

/** Encode a body (plus optional headers) into stream-entry fields. */
export const encode = (
  body: unknown,
  options: { headers?: Record<string, unknown>; retryCount?: number } = {},
): Result<EnvelopeFields, EncodeError> => {
  const { headers, retryCount = 0 } = options;

  let encodedBody: string | undefined;
  try {
    encodedBody = JSON.stringify(body);
  } catch (cause) {
    return err(new EncodeError(`body is not JSON-serialisable: ${String(cause)}`, { cause }));
  }
  // `JSON.stringify(undefined)` returns undefined rather than throwing, and a
  // field that is not a string would be rejected by Redis further down.
  if (encodedBody === undefined) {
    return err(new EncodeError('body is not JSON-serialisable: undefined'));
  }

  const fields: EnvelopeFields = { [FIELD_BODY]: encodedBody, [FIELD_RETRY]: String(retryCount) };

  if (headers !== undefined && Object.keys(headers).length > 0) {
    try {
      fields[FIELD_HEADERS] = JSON.stringify(headers);
    } catch (cause) {
      return err(new EncodeError(`headers are not JSON-serialisable: ${String(cause)}`, { cause }));
    }
  }

  return ok(fields);
};

/**
 * Decode stream-entry fields into a {@link Message}.
 *
 * A missing or unparseable body is a {@link DecodeError} — the poison signal on
 * the consume path.
 */
export const decode = (
  entryId: string,
  fields: EnvelopeFields,
  options: { stream?: string } = {},
): Result<Message, DecodeError> => {
  const raw = fields[FIELD_BODY];
  if (raw === undefined) {
    return err(new DecodeError(`entry ${entryId} has no '${FIELD_BODY}' field`));
  }

  let body: unknown;
  try {
    body = JSON.parse(raw);
  } catch (cause) {
    return err(new DecodeError(`entry ${entryId} has an unparseable body: ${String(cause)}`, { cause }));
  }

  return ok(message(body, entryId, fields, options.stream ?? '', parseHeaders(fields[FIELD_HEADERS])));
};

/**
 * Like {@link decode}, but never fails — for read-only listings.
 *
 * An undecodable entry comes back as a Message whose `body` is the raw field
 * mapping. A poison dead letter lands in the DLQ precisely *because* it is
 * undecodable, so a strict decode would let one bad entry break listing the
 * whole DLQ — the opposite of "stays readable for triage".
 *
 * The consume loop keeps using strict {@link decode}: there a DecodeError is the
 * poison signal that routes the entry to the DLQ in the first place. These two
 * must not be unified.
 */
export const decodeLenient = (entryId: string, fields: EnvelopeFields, options: { stream?: string } = {}): Message => {
  const decoded = decode(entryId, fields, options);
  if (decoded.ok) return decoded.value;
  return message({ ...fields }, entryId, fields, options.stream ?? '', {});
};
