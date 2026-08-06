import { afterEach, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';
import { z } from 'zod';

import { XStreamQ } from '../../src/client.js';
import type { Message } from '../../src/envelope.js';
import * as keys from '../../src/keys.js';
import { pendingCount, redisAvailable, testClient, TEST_REDIS_URL, uniqueStream, waitFor } from '../helpers/redis.js';

const available = await redisAvailable();

// Short blocks keep the loops responsive; the defaults are tuned for production,
// not for a test that wants an answer in milliseconds.
const FAST = { blockMs: 50, count: 10 } as const;

describe.skipIf(!available)('the consume loop', () => {
  const queues: XStreamQ[] = [];
  const streams: string[] = [];
  let inspector: Redis | undefined;

  const queue = (): XStreamQ => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    queues.push(dq);
    return dq;
  };

  const stream = (label: string): string => {
    const name = uniqueStream(label);
    streams.push(name);
    return name;
  };

  const inspect = async (): Promise<Redis> => {
    if (inspector === undefined) {
      inspector = testClient();
      await inspector.connect();
    }
    return inspector;
  };

  afterEach(async () => {
    await Promise.allSettled(queues.splice(0).map((dq) => dq.stop({ drainTimeoutMs: 100 })));
    if (streams.length > 0) {
      const client = await inspect();
      const keysToDrop = streams
        .splice(0)
        .flatMap((name) => [keys.streamKey(name), keys.retryKey(name, 'svc'), keys.dlqKey(name, 'svc')]);
      await client.del(...keysToDrop);
    }
  });

  describe('delivery', () => {
    it('delivers a published message and acks it', async () => {
      const name = stream('deliver');
      const dq = queue();
      const seen: Message[] = [];

      await dq.subscribe(name, (msg) => void seen.push(msg), { group: 'svc', ...FAST });
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => seen.length === 1, { label: 'message delivered' });
      expect(seen[0]?.body).toEqual({ id: 1 });

      const client = await inspect();
      await waitFor(async () => (await pendingCount(client, keys.streamKey(name), 'svc')) === 0, {
        label: 'message acked (PEL empty)',
      });
    });

    it('delivers messages published before subscribe when startFrom is "0"', async () => {
      const name = stream('backlog');
      const dq = queue();
      const seen: Message[] = [];

      await dq.start();
      await dq.publish(name, { id: 1 });
      await dq.publish(name, { id: 2 });

      await dq.subscribe(name, (msg) => void seen.push(msg), { group: 'svc', startFrom: '0', ...FAST });

      await waitFor(() => seen.length === 2, { label: 'backlog delivered' });
      expect(seen.map((m) => m.body)).toEqual([{ id: 1 }, { id: 2 }]);
    });

    // The sharpest default in the library: a fresh group never replays history.
    it('skips the backlog by default, because a group starts at the tail', async () => {
      const name = stream('tail');
      const dq = queue();
      const seen: Message[] = [];

      await dq.start();
      await dq.publish(name, { id: 'before' });
      await dq.subscribe(name, (msg) => void seen.push(msg), { group: 'svc', ...FAST });
      await dq.publish(name, { id: 'after' });

      await waitFor(() => seen.length === 1, { label: 'only the new message delivered' });
      expect(seen[0]?.body).toEqual({ id: 'after' });
    });

    it('hands the handler a context with a live signal', async () => {
      const name = stream('ctx');
      const dq = queue();
      let aborted: boolean | undefined;

      await dq.subscribe(name, (_msg, ctx) => void (aborted = ctx.signal.aborted), { group: 'svc', ...FAST });
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => aborted !== undefined, { label: 'handler ran' });
      expect(aborted).toBe(false);
    });

    it('delivers a batch in order', async () => {
      const name = stream('batch');
      const dq = queue();
      const seen: number[] = [];

      await dq.subscribe(name, (msg) => void seen.push((msg.body as { i: number }).i), { group: 'svc', ...FAST });
      await dq.start();
      for (let i = 0; i < 10; i += 1) await dq.publish(name, { i });

      await waitFor(() => seen.length === 10, { label: 'whole batch delivered' });
      expect(seen).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    });

    // Separate groups on one stream each get a full copy.
    it('fans out to two groups', async () => {
      const name = stream('fanout');
      const dq = queue();
      const a: unknown[] = [];
      const b: unknown[] = [];

      await dq.subscribe(name, (msg) => void a.push(msg.body), { group: 'svc', ...FAST });
      await dq.subscribe(name, (msg) => void b.push(msg.body), { group: 'other', ...FAST });
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => a.length === 1 && b.length === 1, { label: 'both groups delivered' });

      const client = await inspect();
      await client.xgroup('DESTROY', keys.streamKey(name), 'other');
    });
  });

  // The entire basis of at-least-once: a failed message stays put instead of
  // vanishing. Every one of these must leave the entry in the PEL.
  describe('NACK-on-error', () => {
    it('does not ack when the handler throws', async () => {
      const name = stream('throw');
      const dq = queue();
      let calls = 0;

      await dq.subscribe(
        name,
        () => {
          calls += 1;
          throw new Error('handler blew up');
        },
        { group: 'svc', ...FAST },
      );
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => calls === 1, { label: 'handler ran' });

      const client = await inspect();
      expect(await pendingCount(client, keys.streamKey(name), 'svc')).toBe(1);
    });

    it('does not ack when the handler rejects', async () => {
      const name = stream('reject');
      const dq = queue();
      let calls = 0;

      await dq.subscribe(
        name,
        async () => {
          calls += 1;
          return Promise.reject(new Error('async failure'));
        },
        { group: 'svc', ...FAST },
      );
      await dq.start();
      await dq.publish(name, { id: 1 });

      await waitFor(() => calls === 1, { label: 'handler ran' });

      const client = await inspect();
      expect(await pendingCount(client, keys.streamKey(name), 'svc')).toBe(1);
    });

    it('keeps the loop alive after a handler failure', async () => {
      const name = stream('survive');
      const dq = queue();
      const seen: unknown[] = [];

      await dq.subscribe(
        name,
        (msg) => {
          seen.push(msg.body);
          if (seen.length === 1) throw new Error('first one fails');
        },
        { group: 'svc', ...FAST },
      );
      await dq.start();
      await dq.publish(name, { id: 1 });
      await dq.publish(name, { id: 2 });

      await waitFor(() => seen.length === 2, { label: 'second message still delivered' });
      expect(seen).toEqual([{ id: 1 }, { id: 2 }]);
    });

    // Poison must never reach the handler, and must never be acked either — the
    // reclaimer is what routes it to the DLQ.
    it('leaves an undecodable entry in the PEL without calling the handler', async () => {
      const name = stream('poison');
      const dq = queue();
      let calls = 0;

      await dq.subscribe(name, () => void (calls += 1), { group: 'svc', ...FAST });
      await dq.start();

      const client = await inspect();
      await client.xadd(keys.streamKey(name), '*', 'garbage', 'no-body-field');

      await waitFor(async () => (await pendingCount(client, keys.streamKey(name), 'svc')) === 1, {
        label: 'poison entry sits in the PEL',
      });
      expect(calls).toBe(0);
    });

    it('leaves a body that fails its schema in the PEL, not crash-looping the handler', async () => {
      const name = stream('schema');
      const dq = queue();
      let calls = 0;

      await dq.subscribe(name, () => void (calls += 1), {
        group: 'svc',
        schema: z.object({ id: z.number() }),
        ...FAST,
      });
      await dq.start();
      await dq.publish(name, { id: 'not a number' });

      const client = await inspect();
      await waitFor(async () => (await pendingCount(client, keys.streamKey(name), 'svc')) === 1, {
        label: 'invalid body sits in the PEL',
      });
      expect(calls).toBe(0);
    });

    it('delivers a validated body as the parsed value', async () => {
      const name = stream('schema-ok');
      const dq = queue();
      const seen: unknown[] = [];

      await dq.subscribe(name, (msg) => void seen.push(msg.body), {
        group: 'svc',
        schema: z.object({ id: z.number() }),
        ...FAST,
      });
      await dq.start();
      await dq.publish(name, { id: 7 });

      await waitFor(() => seen.length === 1, { label: 'valid body delivered' });
      expect(seen[0]).toEqual({ id: 7 });
    });
  });

  // A "$" recreate would silently skip messages published between the stream's
  // re-creation and the group's — work the group was supposed to receive.
  describe('NOGROUP recovery', () => {
    it('recreates a vanished group at "0" and delivers what was published meanwhile', async () => {
      const name = stream('nogroup');
      const dq = queue();
      const seen: unknown[] = [];
      const key = keys.streamKey(name);

      await dq.subscribe(name, (msg) => void seen.push(msg.body), { group: 'svc', ...FAST });
      await dq.start();
      await dq.publish(name, { id: 'first' });
      await waitFor(() => seen.length === 1, { label: 'first message delivered' });

      // Deleting the stream takes the group with it — a Redis restart or an
      // eviction looks the same to the consumer.
      const client = await inspect();
      await client.del(key);
      await client.xadd(key, '*', 'b', '{"id":"during"}', 'rc', '0');

      await waitFor(() => seen.length === 2, { timeoutMs: 10_000, label: 'recovered and delivered the backlog' });
      expect(seen[1]).toEqual({ id: 'during' });
    });
  });
});

describe.skipIf(!available)('graceful shutdown', () => {
  const streams: string[] = [];
  let inspector: Redis | undefined;

  const inspect = async (): Promise<Redis> => {
    if (inspector === undefined) {
      inspector = testClient();
      await inspector.connect();
    }
    return inspector;
  };

  const stream = (label: string): string => {
    const name = uniqueStream(label);
    streams.push(name);
    return name;
  };

  afterEach(async () => {
    if (streams.length > 0) {
      const client = await inspect();
      await client.del(...streams.splice(0).map((name) => keys.streamKey(name)));
    }
  });

  // The headline claim of the shutdown design: latency is independent of blockMs
  // because stop() disconnects the consumer's own socket to interrupt the read.
  it('stops an idle consumer without waiting out the blocking read', async () => {
    const name = stream('fast-stop');
    const dq = new XStreamQ({ url: TEST_REDIS_URL });

    await dq.subscribe(name, () => {}, { group: 'svc', blockMs: 30_000 });
    await dq.start();
    // Let the loop actually reach its blocking read.
    await new Promise((resolve) => setTimeout(resolve, 200));

    const started = Date.now();
    await dq.stop({ drainTimeoutMs: 100 });

    expect(Date.now() - started).toBeLessThan(2_000);
  });

  it('lets an in-flight handler finish and ack within the drain timeout', async () => {
    const name = stream('drain');
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    let finished = false;

    await dq.subscribe(
      name,
      async () => {
        await new Promise((resolve) => setTimeout(resolve, 300));
        finished = true;
      },
      { group: 'svc', blockMs: 50 },
    );
    await dq.start();
    await dq.publish(name, { id: 1 });
    await waitFor(async () => (await pendingCount(await inspect(), keys.streamKey(name), 'svc')) === 1, {
      label: 'handler picked the message up',
    });

    await dq.stop({ drainTimeoutMs: 5_000 });

    expect(finished).toBe(true);
    // It finished, so it acked — a graceful stop must not manufacture a redelivery.
    expect(await pendingCount(await inspect(), keys.streamKey(name), 'svc')).toBe(0);
  });

  // The honest limitation: JavaScript cannot cancel a promise, so an overrunning
  // handler is signalled and then left to run while shutdown proceeds.
  it('aborts the signal when a handler overruns, and proceeds without it', async () => {
    const name = stream('overrun');
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    let sawAbort = false;
    let handlerDone = false;

    await dq.subscribe(
      name,
      async (_msg, ctx) => {
        ctx.signal.addEventListener('abort', () => void (sawAbort = true));
        await new Promise((resolve) => setTimeout(resolve, 1_500));
        handlerDone = true;
      },
      { group: 'svc', blockMs: 50 },
    );
    await dq.start();
    await dq.publish(name, { id: 1 });
    await waitFor(async () => (await pendingCount(await inspect(), keys.streamKey(name), 'svc')) === 1, {
      label: 'handler picked the message up',
    });

    const started = Date.now();
    await dq.stop({ drainTimeoutMs: 200 });
    const elapsed = Date.now() - started;

    expect(sawAbort).toBe(true);
    // Shutdown did not wait for the handler.
    expect(handlerDone).toBe(false);
    expect(elapsed).toBeLessThan(1_200);
    // At-least-once still holds: unacked, so it will be redelivered.
    expect(await pendingCount(await inspect(), keys.streamKey(name), 'svc')).toBe(1);
  });

  it('is safe to stop twice', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    await dq.subscribe(stream('double-stop'), () => {}, { group: 'svc', blockMs: 50 });
    await dq.start();

    await dq.stop({ drainTimeoutMs: 50 });
    await expect(dq.stop({ drainTimeoutMs: 50 })).resolves.toBeUndefined();
  });
});

describe.skipIf(!available)('subscription registration', () => {
  it('brings a subscription live on an already-started queue', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    const name = uniqueStream('live');
    const seen: unknown[] = [];

    await dq.start();
    await dq.subscribe(name, (msg) => void seen.push(msg.body), { group: 'svc', ...FAST });
    await dq.publish(name, { id: 1 });

    await waitFor(() => seen.length === 1, { label: 'live subscription delivered' });

    await dq.stop({ drainTimeoutMs: 100 });
    const client = testClient();
    await client.connect();
    await client.del(keys.streamKey(name));
    client.disconnect();
  });

  it('refuses a second subscription on the same (stream, group)', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    const name = uniqueStream('dupe');

    await dq.subscribe(name, () => {}, { group: 'svc' });

    await expect(dq.subscribe(name, () => {}, { group: 'svc' })).rejects.toThrow(/already subscribed/);
    // A different group on the same stream is fan-out, and is fine.
    await expect(dq.subscribe(name, () => {}, { group: 'other' })).resolves.toBeUndefined();
  });
});
