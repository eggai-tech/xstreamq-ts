/**
 * The consume loop.
 *
 * One `Consumer` runs one `XREADGROUP … >` loop: read a batch of new entries,
 * decode each, call the handler, ack on success. On a handler error the entry is
 * deliberately **not** acked, so it stays in the PEL for the reclaimer to retry.
 * That is the at-least-once / NACK-on-error contract, and it is why handlers must
 * be idempotent.
 *
 * Two structural rules shape this file, both from having no cancellation
 * (DESIGN, "The TypeScript architecture"):
 *
 * 1. The consumer owns its Redis connection. A blocking read on a shared client
 *    would stall every publish and ack in the process behind it.
 * 2. `stop()` interrupts a blocked read by **disconnecting that connection**.
 *    There is no other way to wake a pending `XREADGROUP` on a runtime that
 *    cannot cancel work in flight.
 *
 * This is deliberately plain sequential code rather than a Result pipeline: the
 * control flow here *is* the correctness argument — which awaits may fail, what
 * gets acked, what is left un-acked on purpose (DECISIONS #16).
 *
 * **On dedupe.** When it is enabled, the dispatch checks an idempotency marker
 * before running the handler and writes one after — *before* the ack. It narrows
 * duplicate delivery; it does not eliminate it, and it is not a lock. Two copies
 * of one message that are in flight simultaneously will both run, because
 * neither has finished to write a marker yet. What it does close is the window
 * that at-least-once opens by design: work that completed but whose ack did not
 * land. `#markProcessed` carries the argument for why the ordering is what it is.
 */

import type { Redis } from 'ioredis';

import { isBusyGroup, isNoGroup } from './connection.js';
import { decode, type Message } from './envelope.js';
import type { Logger } from './logger.js';
import { fieldsToObject, type RawEntry } from './replies.js';
import { isErr } from './result.js';
import type { Schema } from './schema.js';
import { finishesWithin, sleep } from './timers.js';

/** What a handler is given alongside the message. */
export interface HandlerContext {
  /**
   * Aborted when a graceful shutdown's drain timeout expires.
   *
   * Pass it to your own I/O and the handler stops promptly. Ignore it and the
   * handler runs to completion, orphaned, while shutdown proceeds — xstreamq
   * cannot cancel it (DECISIONS #7).
   */
  readonly signal: AbortSignal;
}

/**
 * A message handler. Throwing is how you say "this failed".
 *
 * The return value is **ignored**, and the type says `Promise<unknown>` rather
 * than `Promise<void>` so that it can be. TypeScript lets a value-returning
 * function stand in for a `void`-returning one, but that rule does not reach
 * inside a `Promise` — so a `Promise<void>` return would reject the most natural
 * way to write an async handler, `async (msg) => doTheThing(msg.body)`, and
 * force a braced body that exists only to discard a value nothing looks at.
 */
export type Handler<T = unknown> = (message: Message<T>, ctx: HandlerContext) => void | Promise<unknown>;

/** How long to wait after a Redis error before trying the loop again. */
const ERROR_BACKOFF_MS = 500;

/**
 * Where a consumer writes its idempotency markers, and how long they live.
 *
 * The prefix is keyed on the **base** group, so a subscription's main and retry
 * consumers share one marker namespace — that sharing is the entire point (see
 * {@link Consumer}).
 */
export interface DedupeOptions {
  prefix: string;
  ttlMs: number;
}

export interface ConsumerOptions {
  client: Redis;
  stream: string;
  group: string;
  consumer: string;
  handler: Handler;
  logger: Logger;
  blockMs?: number;
  count?: number;
  schema?: Schema | undefined;
  /** `'$'` (tail, default) or `'0'` (head). First-creation only — see {@link Consumer.ensureGroup}. */
  startFrom?: string;
  /** Opt-in idempotency markers. Absent means no dedupe and no extra round-trips. */
  dedupe?: DedupeOptions | undefined;
}

export class Consumer {
  readonly #client: Redis;
  readonly #stream: string;
  readonly #group: string;
  readonly #consumer: string;
  readonly #handler: Handler;
  readonly #logger: Logger;
  readonly #blockMs: number;
  readonly #count: number;
  readonly #schema: Schema | undefined;
  readonly #startFrom: string;
  readonly #dedupe: DedupeOptions | undefined;

  #running = false;
  #loop: Promise<void> | undefined;
  /**
   * Set when the loop promise settles, however it settled.
   *
   * `#running` says what shutdown *wants*; this says what the loop actually did.
   * The two diverge in exactly the case `healthy()` exists to catch — a loop that
   * threw out of its own error handling and left `#running` true behind it.
   */
  #exited = false;
  #loopAbort = new AbortController();
  /** The dispatch currently in progress, so `stop()` can drain (or abort) it. */
  #inflight: { promise: Promise<void>; controller: AbortController } | undefined;
  /**
   * Resolves when shutdown gives up on the in-flight handler.
   *
   * The loop awaits each dispatch, so without this the loop — and therefore
   * `stop()` — would still be waiting on the very handler it just decided to
   * abandon. One promise for the whole run, so racing it per dispatch does not
   * pile up listeners.
   */
  #abandoned: Promise<void> = new Promise(() => {});
  #abandon: (() => void) | undefined;

  constructor(options: ConsumerOptions) {
    this.#client = options.client;
    this.#stream = options.stream;
    this.#group = options.group;
    this.#consumer = options.consumer;
    this.#handler = options.handler;
    this.#logger = options.logger;
    this.#blockMs = options.blockMs ?? 2_000;
    this.#count = options.count ?? 10;
    this.#schema = options.schema;
    this.#startFrom = options.startFrom ?? '$';
    this.#dedupe = options.dedupe;
  }

  get stream(): string {
    return this.#stream;
  }

  get group(): string {
    return this.#group;
  }

  /**
   * True while the loop is meant to be running *and* has not exited.
   *
   * The `#exited` half is the one that matters: a loop that crashed out of its
   * own error handling leaves `#running` true, so without it this would report
   * a dead consumer as alive — which is precisely the failure `healthy()` is
   * meant to surface.
   */
  get alive(): boolean {
    return this.#running && this.#loop !== undefined && !this.#exited;
  }

  /**
   * Create the consumer group (and the stream) if absent. `BUSYGROUP` is fine.
   *
   * `startFrom` is the group's initial position: `'$'` starts at the tail, so
   * only messages published after the group exists are delivered; `'0'` starts at
   * the head. **It only applies the first time the group is created** — once it
   * exists, the group durably resumes from its own last position.
   *
   * `at` overrides that, and the `NOGROUP` recovery path always passes `'0'`.
   * When a group vanishes mid-run (a Redis restart, an eviction), recreating at
   * `'$'` would silently skip everything published before the recreation — those
   * are messages the group was supposed to receive. Worse, on a retry stream, an
   * entry the reclaimer had just moved-and-acked there would be stranded: acked
   * everywhere, in no PEL, invisible forever.
   */
  async ensureGroup(at?: string): Promise<void> {
    try {
      await this.#client.xgroup('CREATE', this.#stream, this.#group, at ?? this.#startFrom, 'MKSTREAM');
    } catch (error) {
      if (!isBusyGroup(error)) throw error;
    }
  }

  /** Launch the loop. Idempotent. */
  start(): void {
    if (this.#loop !== undefined) return;

    this.#running = true;
    this.#exited = false;
    this.#loopAbort = new AbortController();
    this.#abandoned = new Promise<void>((resolve) => {
      this.#abandon = resolve;
    });
    const loop = this.#run();
    this.#loop = loop;
    // Attached at creation: a loop that dies must not surface later as an
    // unhandled rejection that aborts the rest of shutdown.
    void loop
      .catch((error: unknown) => {
        // This handler is the last thing holding a dead loop's rejection, so it
        // is the one place that must not throw — and the logger is a seam we do
        // not control. A broken logger is the user's bug to fix; it must not be
        // ours to crash on.
        try {
          this.#logger.error('consume loop crashed', { stream: this.#stream, group: this.#group, error });
        } catch {
          /* nothing left to report it to */
        }
      })
      .finally(() => {
        this.#exited = true;
      });
  }

  /**
   * Stop reading, draining an in-flight handler first.
   *
   * The order matters. The in-flight handler is drained **before** the connection
   * is closed, so its ack still lands — otherwise every graceful shutdown would
   * manufacture a redelivery. Only then is the socket disconnected, which is what
   * wakes a loop parked in a blocking read.
   *
   * A handler that overruns `drainTimeoutMs` has its signal aborted and is then
   * left to finish on its own. Shutdown does not wait for it: its message stays
   * in the PEL and is redelivered, so at-least-once holds either way.
   */
  async stop(options: { drainTimeoutMs?: number } = {}): Promise<void> {
    this.#running = false;
    const drainTimeoutMs = options.drainTimeoutMs ?? 0;

    await this.#drain(drainTimeoutMs);

    // Release the loop from any handler the drain gave up on, so shutdown is not
    // gated on work it has already decided to leave running.
    this.#abandon?.();
    // Wake a blocked XREADGROUP. There is no cancellation, so closing the socket
    // the read is parked on is the interrupt.
    this.#loopAbort.abort();
    this.#client.disconnect();

    const loop = this.#loop;
    this.#loop = undefined;
    if (loop !== undefined) {
      // Already has a .catch from start(); this await is only for ordering.
      await loop.catch(() => undefined);
    }
  }

  async #drain(drainTimeoutMs: number): Promise<void> {
    const inflight = this.#inflight;
    if (inflight === undefined) return;

    if (drainTimeoutMs > 0 && (await finishesWithin(inflight.promise, drainTimeoutMs))) {
      return;
    }

    // Either no drain was asked for, or the handler overran. Abort its signal; a
    // cooperative handler stops promptly, an uncooperative one keeps running and
    // we proceed without it.
    inflight.controller.abort(new Error('xstreamq: drain timeout expired'));
    if (drainTimeoutMs > 0) {
      this.#logger.warn('handler did not finish within the drain timeout; continuing shutdown', {
        stream: this.#stream,
        group: this.#group,
        drainTimeoutMs,
      });
    }
  }

  async #run(): Promise<void> {
    this.#logger.debug('consume loop started', {
      stream: this.#stream,
      group: this.#group,
      consumer: this.#consumer,
    });

    while (this.#running) {
      const batch = await this.#read();
      if (batch === undefined) continue;

      for (const { id, fields } of batch) {
        await this.#dispatchTracked(id, fields);
        // stop() was called mid-batch: the rest of the batch stays in the PEL and
        // is redelivered later. At-least-once, no loss.
        if (!this.#running) return;
      }
    }

    this.#logger.debug('consume loop stopped', { stream: this.#stream, group: this.#group });
  }

  /**
   * One blocking read.
   *
   * `undefined` means "nothing to do, loop again" — a block timeout, a stop, or a
   * transient error that has already been logged and backed off.
   */
  async #read(): Promise<{ id: string; fields: Record<string, string> }[] | undefined> {
    try {
      const reply = (await this.#client.xreadgroup(
        'GROUP',
        this.#group,
        this.#consumer,
        'COUNT',
        this.#count,
        'BLOCK',
        this.#blockMs,
        'STREAMS',
        this.#stream,
        '>',
      )) as [stream: string, entries: RawEntry[]][] | null;

      // XREADGROUP returns null on block timeout — not an empty array.
      if (reply === null) return undefined;

      return reply.flatMap(([, entries]) => entries.map(([id, fields]) => ({ id, fields: fieldsToObject(fields) })));
    } catch (error) {
      // stop() disconnected the socket under us. That is the interrupt working as
      // designed, not a failure worth logging.
      if (!this.#running) return undefined;

      if (isNoGroup(error)) {
        await this.#recreateGroup();
        return undefined;
      }

      this.#logger.error('xreadgroup failed', { stream: this.#stream, group: this.#group, error });
      await sleep(ERROR_BACKOFF_MS, this.#loopAbort.signal);
      return undefined;
    }
  }

  /**
   * Recover from a vanished group.
   *
   * This runs inside a `catch`, which makes it the most dangerous code in the
   * loop: an error thrown here escapes every guard above and kills the loop for
   * good, silently, with `healthy()` the only witness. So it has its own guard.
   */
  async #recreateGroup(): Promise<void> {
    try {
      await this.ensureGroup('0');
      this.#logger.warn('consumer group vanished and was recreated at "0"', {
        stream: this.#stream,
        group: this.#group,
      });
    } catch (error) {
      this.#logger.error('group recreation after NOGROUP failed', {
        stream: this.#stream,
        group: this.#group,
        error,
      });
      await sleep(ERROR_BACKOFF_MS, this.#loopAbort.signal);
    }
  }

  /** Run one dispatch, tracked so `stop()` can drain it. */
  async #dispatchTracked(id: string, fields: Record<string, string>): Promise<void> {
    const controller = new AbortController();
    const promise = this.#dispatch(id, fields, controller.signal);
    // Orphan-safe: if the drain gives up on this promise, nothing else will be
    // awaiting it, and an unhandled rejection would take the process down.
    promise.catch(() => undefined);

    this.#inflight = { promise, controller };
    try {
      // Whichever comes first: the handler finishing, or shutdown abandoning it.
      await Promise.race([promise, this.#abandoned]);
    } catch (error) {
      // A Redis error on the dispatch path — the ack, a failover, a dropped
      // connection — must not kill the loop. The read path retries its errors and
      // this path gets the same treatment. The entry stays un-acked in the PEL,
      // so at-least-once holds.
      if (this.#running) {
        this.#logger.error('dispatch failed; entry left in the PEL', {
          stream: this.#stream,
          group: this.#group,
          id,
          error,
        });
        await sleep(ERROR_BACKOFF_MS, this.#loopAbort.signal);
      }
    } finally {
      this.#inflight = undefined;
    }
  }

  async #dispatch(id: string, fields: Record<string, string>, signal: AbortSignal): Promise<void> {
    const decoded = decode(id, fields, { stream: this.#stream });
    if (isErr(decoded)) {
      // Poison on first read: leave it in the PEL (do NOT ack) so the reclaimer
      // routes it to the DLQ rather than us silently dropping it.
      this.#logger.warn('undecodable entry; leaving in the PEL for the reclaimer', {
        stream: this.#stream,
        id,
        error: decoded.error,
      });
      return;
    }

    // Checked here, before the schema: `dedupId` needs the decode (it comes from
    // the `oid` field), but nothing after it. Re-validating a body we have
    // already processed would only spend work to reach the same ack — and would
    // strand the message if the schema had tightened since.
    if (await this.#alreadyProcessed(decoded.value.dedupId, id)) return;

    const message = await this.#validate(decoded.value, id);
    if (message === undefined) return;

    try {
      await this.#handler(message, { signal });
    } catch (error) {
      // NACK-on-error: do not ack. The entry stays in the PEL and the reclaimer
      // retries it after the visibility timeout, then DLQs it past maxRetries.
      this.#logger.error('handler failed; left for retry', {
        stream: this.#stream,
        group: this.#group,
        id,
        retryCount: message.retryCount,
        error,
      });
      return;
    }

    // After the handler, before the ack — and that order is the whole design.
    await this.#markProcessed(message.dedupId, id);

    await this.#client.xack(this.#stream, this.#group, id);
    this.#logger.debug('acked', { stream: this.#stream, group: this.#group, id });
  }

  /**
   * Has this message already been handled? If so, ack it and move on.
   *
   * The ack is the point: a duplicate that was left pending would be reclaimed,
   * retried and eventually dead-lettered, turning a successfully-processed
   * message into a dead letter.
   *
   * A failed lookup is treated as "not seen". Handlers are required to be
   * idempotent regardless, so re-running one is the safe direction — skipping a
   * message because Redis hiccuped during the *check* would drop work.
   */
  async #alreadyProcessed(dedupId: string, id: string): Promise<boolean> {
    if (this.#dedupe === undefined) return false;

    let seen = false;
    try {
      seen = (await this.#client.exists(`${this.#dedupe.prefix}${dedupId}`)) > 0;
    } catch (error) {
      this.#logger.warn('dedupe check failed; processing the message anyway', {
        stream: this.#stream,
        group: this.#group,
        id,
        error,
      });
      return false;
    }

    if (!seen) return false;

    this.#logger.debug('already processed; acking without re-running the handler', {
      stream: this.#stream,
      group: this.#group,
      id,
      dedupId,
    });
    await this.#client.xack(this.#stream, this.#group, id);
    return true;
  }

  /**
   * Record that this message is done — after the handler, before the ack.
   *
   * Both halves of that ordering are load-bearing.
   *
   * **After the handler**, because a marker written first would be a claim: crash
   * mid-handler and the redelivery finds the marker, skips, and acks work that
   * never happened. That is silent loss, which is the one thing this library will
   * not do.
   *
   * **Before the ack**, because the gap between them is the window dedupe
   * actually closes. An ack that fails — a blip, a failover — leaves a fully
   * processed message in the PEL, where the reclaimer will dutifully retry it.
   * The marker is what makes that redelivery a no-op instead of a second charge
   * to someone's card.
   *
   * The marker is an optimisation, so a failed write is logged and the ack
   * proceeds: the work *is* done, and refusing to ack would manufacture a certain
   * duplicate to avoid a possible one.
   */
  async #markProcessed(dedupId: string, id: string): Promise<void> {
    if (this.#dedupe === undefined) return;

    try {
      // The value is the delivery that did the work — free, and the first thing
      // you want when triaging "why was this skipped?".
      await this.#client.set(`${this.#dedupe.prefix}${dedupId}`, id, 'PX', this.#dedupe.ttlMs);
    } catch (error) {
      this.#logger.warn('dedupe marker write failed; acking anyway, a later duplicate may re-run', {
        stream: this.#stream,
        group: this.#group,
        id,
        dedupId,
        error,
      });
    }
  }

  /** Apply the schema, if any. `undefined` means poison — left for the reclaimer. */
  async #validate(message: Message, id: string): Promise<Message | undefined> {
    if (this.#schema === undefined) return message;

    const loaded = await this.#schema.load(message.body);
    if (isErr(loaded)) {
      // A body that will not validate is poison, exactly like a decode failure:
      // leave it un-acked so the reclaimer routes it to the DLQ rather than
      // crash-looping the handler against a body it can never accept.
      this.#logger.warn('schema validation failed; leaving in the PEL for the reclaimer', {
        stream: this.#stream,
        id,
        error: loaded.error,
      });
      return undefined;
    }

    return { ...message, body: loaded.value };
  }
}
