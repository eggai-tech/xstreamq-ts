/**
 * Reply-shape helpers.
 *
 * ioredis returns Redis replies as flat arrays — `[k, v, k, v, …]` for a map,
 * `[id, [k, v, …]]` for a stream entry. Every call site needs the same two or
 * three conversions, and getting one wrong is the kind of off-by-one that only
 * shows up under load. So they live here, once.
 */

import type { EnvelopeFields } from './envelope.js';

/** `[k, v, k, v, …]` → an object. Odd trailing keys are dropped. */
export const pairsToObject = (pairs: readonly unknown[]): Record<string, unknown> => {
  const out: Record<string, unknown> = {};
  for (let i = 0; i + 1 < pairs.length; i += 2) {
    out[String(pairs[i])] = pairs[i + 1];
  }
  return out;
};

/** A stream entry's field list → the string map the envelope codec expects. */
export const fieldsToObject = (fields: readonly string[]): EnvelopeFields => {
  const out: EnvelopeFields = {};
  for (let i = 0; i + 1 < fields.length; i += 2) {
    out[String(fields[i])] = String(fields[i + 1]);
  }
  return out;
};

/** One entry as ioredis returns it from XRANGE / XREADGROUP. */
export type RawEntry = [id: string, fields: string[]];

/** `[[id, [k, v, …]], …]` → `[id, fields]` pairs with the fields already mapped. */
export const toEntries = (raw: readonly RawEntry[] | null): { id: string; fields: EnvelopeFields }[] =>
  (raw ?? []).map(([id, fields]) => ({ id, fields: fieldsToObject(fields) }));

/**
 * Order a stream id `ms-seq` numerically.
 *
 * Ids must be compared as `(ms, seq)` number pairs, not as strings:
 * lexicographically `"100-0" < "99-0"` (because `'1' < '9'`), which picks the
 * wrong floor in `compact()` the moment a stream crosses a power-of-ten
 * boundary.
 */
export const idSortKey = (entryId: string): [number, number] => {
  const [ms = '', seq = ''] = entryId.split('-');
  return [Number.parseInt(ms, 10) || 0, Number.parseInt(seq, 10) || 0];
};

/** Negative when `a` is older, positive when `b` is older, 0 when equal. */
export const compareIds = (a: string, b: string): number => {
  const [aMs, aSeq] = idSortKey(a);
  const [bMs, bSeq] = idSortKey(b);
  return aMs === bMs ? aSeq - bSeq : aMs - bMs;
};
