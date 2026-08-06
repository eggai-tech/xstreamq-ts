/**
 * Redis key naming.
 *
 * Every key a single subscription touches — the main stream, its retry stream,
 * and its DLQ — is named with a **hash tag** so that on Redis Cluster they all
 * land in the same hash slot. That is what lets the atomic reclaim script (which
 * writes the retry/DLQ key while acking the source) run at all on a cluster: a
 * script may only touch keys in one slot. On a single Redis instance it costs
 * nothing and means cluster works later for free.
 *
 * A user-facing stream name `orders` becomes the key `{orders}`; its derived
 * keys are `{orders}.<group>.retry` and `{orders}.<group>.dlq`. All three share
 * the hash tag `orders`, so all three share a slot.
 */

/**
 * The internal stream key for a user-facing stream name.
 *
 * Already-tagged names (containing `{...}`) pass through untouched, so a caller
 * can pin a slot explicitly.
 */
export const streamKey = (name: string): string => (name.includes('{') && name.includes('}') ? name : `{${name}}`);

/** The per-(stream, group) retry stream key. */
export const retryKey = (stream: string, group: string): string => `${streamKey(stream)}.${group}.retry`;

/** The per-(stream, group) dead-letter-queue stream key. */
export const dlqKey = (stream: string, group: string): string => `${streamKey(stream)}.${group}.dlq`;

/**
 * The key prefix for a (stream, group)'s idempotency markers.
 *
 * Keyed on the **base** group — not the `<group>-retry` consumer group — so a
 * message that succeeds on the main stream and a copy that later arrives via the
 * retry stream dedupe against the *same* marker.
 */
export const dedupePrefix = (stream: string, group: string): string => `${streamKey(stream)}.${group}.dedupe.`;

/** The idempotency marker key for one message's stable dedupe id. */
export const dedupeKey = (stream: string, group: string, dedupId: string): string =>
  `${dedupePrefix(stream, group)}${dedupId}`;

/** The set every known (stream, group) is registered in, so ops can enumerate without SCAN. */
export const REGISTRY_KEY = 'xstreamq:registry';

/** One (stream, group) pair, as recorded in the registry set. */
export interface RegistryEntry {
  stream: string;
  group: string;
}

/**
 * How a (stream, group) pair is encoded as a set member.
 *
 * JSON rather than a delimiter, because both halves are user-chosen strings and
 * a group named `a.b` against a stream named `a` would otherwise be
 * indistinguishable from a group named `b` against a stream named `a.a`. It also
 * reads clearly in `SMEMBERS` and is self-describing for the v2 dashboard, which
 * is the reason this set exists at all.
 *
 * Set membership is exact-string, so the field order here is load-bearing: the
 * same pair must always produce the same member or a restart would double up.
 * One function writes it, so it does.
 */
export const registryMember = ({ stream, group }: RegistryEntry): string => JSON.stringify({ stream, group });

/**
 * Decode a registry member, or `undefined` if it is not one.
 *
 * Unrecognised members are skipped rather than fatal: the set is shared,
 * long-lived, and written by whatever xstreamq version happened to be deployed —
 * one stale row must not make the whole listing unreadable.
 */
export const parseRegistryMember = (member: string): RegistryEntry | undefined => {
  try {
    const parsed: unknown = JSON.parse(member);
    if (typeof parsed !== 'object' || parsed === null) return undefined;

    const { stream, group } = parsed as Record<string, unknown>;
    return typeof stream === 'string' && typeof group === 'string' ? { stream, group } : undefined;
  } catch {
    return undefined;
  }
};

/** The consumer group that reads a subscription's retry stream. */
export const retryGroup = (group: string): string => `${group}-retry`;
