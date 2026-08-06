/**
 * The ops surface: inspection, compaction, redrive and purge.
 *
 * These are the operations a human (or the CLI in M8, or the dashboard in v2)
 * reaches for when something has gone wrong — so they are written to the rule
 * that **the DLQ is sacred**: nothing here except an explicit purge may remove a
 * dead letter, and an entry that cannot be redriven is left exactly where it is
 * and reported, never deleted-and-called-done.
 *
 * They live in their own module rather than on `XStreamQ` because the interesting
 * parts — `compactStream`'s floor computation, `redriveAll`'s pagination over a
 * shrinking stream — are real algorithms worth testing against a client rather
 * than a whole started queue. `client.ts` keeps the public methods as thin
 * delegations.
 *
 * Every function here takes an explicit key, not a user-facing stream name. Key
 * derivation stays in `keys.ts` and is applied by the caller, so nothing in this
 * file can accidentally invent a second naming scheme.
 */

import { isNoGroup, isNoSuchKey, type ScriptedRedis } from './connection.js';
import { decodeLenient, type Message } from './envelope.js';
import { XStreamQError, UnredrivableError } from './errors.js';
import { compareIds, fieldsToObject, pairsToObject, successorId, type RawEntry } from './replies.js';

/** How many entries one page of a redrive or compaction scan fetches. */
const PAGE_SIZE = 100;

// -- inspection ----------------------------------------------------------

/** The `XPENDING` summary: how much is in flight, and with whom. */
export interface PendingSummary {
  /** Entries delivered but not yet acked. */
  count: number;
  /** Oldest and newest pending ids, `undefined` when nothing is pending. */
  minId: string | undefined;
  maxId: string | undefined;
  /** Per-consumer breakdown — where a stuck worker shows up. */
  consumers: { name: string; count: number }[];
}

/** One consumer group's state, from `XINFO GROUPS`. */
export interface GroupInfo {
  name: string;
  consumers: number;
  pending: number;
  lastDeliveredId: string;
  /** `null` on Redis < 7. */
  entriesRead: number | null;
  /**
   * Entries added to the stream that this group has never been delivered.
   *
   * `null` when Redis cannot compute it — before 7.0, and after a trim removed
   * entries the group had not read, which leaves the counter unrecoverable.
   */
  lag: number | null;
}

const toCount = (value: unknown): number => {
  const n = Number(value);
  return Number.isFinite(n) ? n : 0;
};

const toNullableCount = (value: unknown): number | null => {
  if (value === null || value === undefined) return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
};

/**
 * The `XPENDING` summary form for one group.
 *
 * Throws when the group does not exist. That is deliberate: for an ops caller
 * "this group has never been created" and "this group has nothing in flight" are
 * completely different answers, and returning zero for both is how a missing
 * subscriber gets read as a healthy one.
 */
export const pendingSummary = async (client: ScriptedRedis, key: string, group: string): Promise<PendingSummary> => {
  let reply: unknown;
  try {
    reply = await client.xpending(key, group);
  } catch (error) {
    if (isNoGroup(error)) {
      throw new XStreamQError(`no consumer group '${group}' on ${key}`, { cause: error });
    }
    throw error;
  }

  // [count, minId, maxId, [[consumer, countString], …] | null]
  const [count, minId, maxId, consumers] = (reply ?? []) as [unknown, unknown, unknown, unknown];

  return {
    count: toCount(count),
    minId: typeof minId === 'string' ? minId : undefined,
    maxId: typeof maxId === 'string' ? maxId : undefined,
    consumers: Array.isArray(consumers)
      ? (consumers as [string, string][]).map(([name, n]) => ({ name, count: toCount(n) }))
      : [],
  };
};

/** Every consumer group on a stream. An absent stream has none, rather than failing. */
export const groupInfos = async (client: ScriptedRedis, key: string): Promise<GroupInfo[]> => {
  let reply: unknown;
  try {
    reply = await client.xinfo('GROUPS', key);
  } catch (error) {
    // XINFO raises where XLEN and XRANGE simply return nothing; an inspection
    // call should agree with them that an absent stream is empty, not broken.
    if (isNoSuchKey(error)) return [];
    throw error;
  }

  return (reply as unknown[][]).map((flat) => {
    const fields = pairsToObject(flat);
    return {
      name: String(fields['name'] ?? ''),
      consumers: toCount(fields['consumers']),
      pending: toCount(fields['pending']),
      lastDeliveredId: String(fields['last-delivered-id'] ?? '0-0'),
      entriesRead: toNullableCount(fields['entries-read']),
      lag: toNullableCount(fields['lag']),
    };
  });
};

/** One group's state, or `undefined` when it does not exist. */
export const groupInfo = async (client: ScriptedRedis, key: string, group: string): Promise<GroupInfo | undefined> => {
  const groups = await groupInfos(client, key);
  return groups.find((g) => g.name === group);
};

/**
 * Read entries from a stream, decoded leniently.
 *
 * Lenient is mandatory here rather than convenient: a poison entry is in the DLQ
 * *because* it would not decode, so a strict decode would let one bad dead letter
 * make the whole DLQ unlistable — and listing it is the DLQ's entire purpose.
 */
export const readMessages = async (
  client: ScriptedRedis,
  key: string,
  options: { count?: number; start?: string; end?: string } = {},
): Promise<Message[]> => {
  const raw = (await client.xrange(
    key,
    options.start ?? '-',
    options.end ?? '+',
    'COUNT',
    options.count ?? 50,
  )) as RawEntry[];

  return raw.map(([id, fields]) => decodeLenient(id, fieldsToObject(fields), { stream: key }));
};

// -- compaction ----------------------------------------------------------

/**
 * The oldest id this group still needs kept.
 *
 * Two cases, and they are not interchangeable:
 *
 * - Something is pending — the oldest pending entry is the floor. It is
 *   delivered but not acked, so a handler may still be working on it and the
 *   reclaimer will need to read it to retry it.
 * - Nothing is pending — everything up to `last-delivered-id` is finished with,
 *   so the floor is one id *past* it. Everything after has never been delivered
 *   and must be kept regardless.
 */
const groupFloor = async (client: ScriptedRedis, key: string, group: GroupInfo): Promise<string> => {
  const pending = await pendingSummary(client, key, group.name);
  return pending.minId ?? successorId(group.lastDeliveredId);
};

/**
 * Trim a stream up to the oldest entry any consumer group still needs.
 *
 * `XLEN` never shrinks on consumption — an acked entry stays in the log forever —
 * so a long-running stream grows without bound unless something removes what is
 * genuinely finished with. This is that something, and unlike `MAXLEN` it can
 * never remove an entry a group has not dealt with, because the floor is computed
 * from the groups themselves.
 *
 * A stream with **no** consumer groups is left completely alone. There is no
 * subscriber to define "finished with", so every entry is potentially a backlog
 * for a group that has not been created yet — and deleting the lot is `purge`'s
 * job, not compaction's.
 *
 * Returns the number of entries removed.
 */
export const compactStream = async (client: ScriptedRedis, key: string): Promise<number> => {
  const groups = await groupInfos(client, key);
  if (groups.length === 0) return 0;

  let floor: string | undefined;
  for (const group of groups) {
    const candidate = await groupFloor(client, key, group);
    // The slowest group sets the floor: an entry is only safe to remove once
    // every group is done with it.
    if (floor === undefined || compareIds(candidate, floor) < 0) floor = candidate;
  }
  /* c8 ignore next */
  if (floor === undefined) return 0;

  // MINID, not MAXLEN, and without `~`: this is an exact "everything below this
  // id is finished with" claim, and an approximate trim would keep entries the
  // caller was told are gone.
  return client.xtrim(key, 'MINID', floor);
};

// -- redrive -------------------------------------------------------------

/** What happened to one dead letter. */
export type RedriveOutcome =
  /** Re-published on the source stream and removed from the DLQ. */
  | { status: 'ok'; id: string; newId: string }
  /** No longer in the DLQ — already redriven or purged. Redrive is idempotent. */
  | { status: 'gone'; id: string }
  /** No body to republish. **Left in the DLQ**, deliberately. */
  | { status: 'unredrivable'; id: string };

/** The result of a batch redrive, split by outcome. */
export interface RedriveReport {
  redriven: { id: string; newId: string }[];
  gone: string[];
  /** Poison dead letters, still sitting in the DLQ awaiting triage. */
  unredrivable: string[];
}

/**
 * Redrive one dead letter, atomically.
 *
 * The `XADD` to the source and the `XDEL` from the DLQ happen in one server-side
 * script, so there is no window in which a crash could leave the message
 * republished *and* still in the DLQ — which is what a client-side
 * publish-then-delete would risk, and it would redrive twice on the next run.
 *
 * Never throws for a poison entry: the batch path needs to keep going past one,
 * and `client.redrive` translates it into an `UnredrivableError` for the
 * single-entry caller who asked about that specific message.
 */
export const redriveOne = async (
  client: ScriptedRedis,
  dlqKey: string,
  sourceKey: string,
  id: string,
): Promise<RedriveOutcome> => {
  const [status, newId] = await client.xstreamqRedrive(dlqKey, sourceKey, id);

  if (status === 'ok' && newId !== undefined) return { status: 'ok', id, newId };
  if (status === 'poison') return { status: 'unredrivable', id };
  return { status: 'gone', id };
};

/**
 * Redrive every dead letter, oldest first.
 *
 * The scan pages with an **exclusive** cursor, which is what makes it terminate:
 * a successful redrive deletes its entry, but a poison one stays put, so
 * restarting each page from `-` would hand back the same unredrivable entry
 * forever.
 *
 * One entry's failure does not stop the batch — a DLQ full of mixed traffic
 * should drain everything it can and report the rest, not stall on the first
 * awkward message.
 */
export const redriveAll = async (
  client: ScriptedRedis,
  dlqKey: string,
  sourceKey: string,
  options: { limit?: number } = {},
): Promise<RedriveReport> => {
  const limit = options.limit ?? Number.POSITIVE_INFINITY;
  const report: RedriveReport = { redriven: [], gone: [], unredrivable: [] };

  let attempted = 0;
  let cursor = '-';

  while (attempted < limit) {
    const remaining = limit - attempted;
    const page = (await client.xrange(dlqKey, cursor, '+', 'COUNT', Math.min(PAGE_SIZE, remaining))) as RawEntry[];

    if (page.length === 0) break;

    for (const [id] of page) {
      const outcome = await redriveOne(client, dlqKey, sourceKey, id);
      attempted += 1;

      if (outcome.status === 'ok') report.redriven.push({ id: outcome.id, newId: outcome.newId });
      else if (outcome.status === 'gone') report.gone.push(id);
      else report.unredrivable.push(id);
    }

    const lastId = page[page.length - 1]?.[0];
    /* c8 ignore next */
    if (lastId === undefined) break;
    cursor = `(${lastId}`;
  }

  return report;
};

/** Turn an outcome into the single-entry contract: an id, or a throw. */
export const redriveResultOrThrow = (outcome: RedriveOutcome, dlqKey: string): string | undefined => {
  if (outcome.status === 'ok') return outcome.newId;
  if (outcome.status === 'gone') return undefined;

  throw new UnredrivableError(
    `dead letter ${outcome.id} in ${dlqKey} has no body to republish, so it was left in ` +
      'the DLQ; purge it explicitly once triaged',
  );
};

// -- purge ---------------------------------------------------------------

/** Delete one dead letter. `false` means it was already gone. */
export const purgeOne = async (client: ScriptedRedis, dlqKey: string, id: string): Promise<boolean> =>
  (await client.xdel(dlqKey, id)) > 0;

/**
 * Delete every dead letter, returning how many went.
 *
 * `XTRIM MAXLEN 0` rather than `DEL`: it reports exactly how many entries it
 * removed, and it cannot race with a concurrent write the way a read-then-delete
 * would — an entry arriving mid-purge is either counted or untouched, never
 * silently destroyed.
 */
export const purgeAll = async (client: ScriptedRedis, dlqKey: string): Promise<number> =>
  client.xtrim(dlqKey, 'MAXLEN', 0);
