import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';
import { z } from 'zod';

import { XStreamQ } from '../../src/client.js';
import { XStreamQError, ValidationError } from '../../src/errors.js';
import * as keys from '../../src/keys.js';
import { registerScripts } from '../../src/connection.js';
import { redisAvailable, testClient, TEST_REDIS_URL, uniqueStream } from '../helpers/redis.js';

const available = await redisAvailable();

describe.skipIf(!available)('XStreamQ against a real Redis', () => {
  let dq: XStreamQ;
  let inspector: Redis;
  const created: string[] = [];

  const stream = (label: string): string => {
    const name = uniqueStream(label);
    created.push(keys.streamKey(name));
    return name;
  };

  beforeAll(async () => {
    inspector = testClient();
    await inspector.connect();
    dq = new XStreamQ({ url: TEST_REDIS_URL });
    await dq.start();
  });

  afterEach(async () => {
    if (created.length > 0) await inspector.del(...created.splice(0));
  });

  afterAll(async () => {
    await dq.stop();
    inspector.disconnect();
  });

  describe('publish', () => {
    it('returns a stream id and writes one entry', async () => {
      const name = stream('publish');

      const id = await dq.publish(name, { id: 1, total: 42 });

      expect(id).toMatch(/^\d+-\d+$/);
      expect(await dq.streamLength(name)).toBe(1);
    });

    it('writes the documented envelope fields, not a nested blob', async () => {
      const name = stream('envelope');
      const id = await dq.publish(name, { id: 1 }, { headers: { traceId: 'abc' } });

      const [entry] = await inspector.xrange(keys.streamKey(name), '-', '+');

      expect(entry?.[0]).toBe(id);
      expect(entry?.[1]).toEqual(['b', '{"id":1}', 'rc', '0', 'h', '{"traceId":"abc"}']);
    });

    it('starts every message at retry count 0', async () => {
      const name = stream('rc');
      await dq.publish(name, { id: 1 });

      const [message] = await dq.peek(name);

      expect(message?.retryCount).toBe(0);
      expect(message?.originalMessageId).toBeUndefined();
    });

    it('round-trips any JSON-able body', async () => {
      const name = stream('bodies');
      const bodies = [{ a: 1 }, 'text', 42, null, [1, 2], { nested: { deep: [true] } }];

      for (const body of bodies) await dq.publish(name, body);

      expect((await dq.peek(name, { count: 10 })).map((m) => m.body)).toEqual(bodies);
    });

    // `maxlen` is applied as MAXLEN ~, which only trims at radix-node
    // boundaries — so a small stream stays *over* its cap and that is correct.
    // It takes a few hundred entries before Redis drops a whole node.
    it('caps a stream that is long enough to trim', async () => {
      const name = stream('maxlen');
      for (let i = 0; i < 400; i += 1) await dq.publish(name, { i }, { maxlen: 10 });

      expect(await dq.streamLength(name)).toBeLessThan(400);
    });

    it('does not trim a short stream — MAXLEN ~ is approximate, not exact', async () => {
      const name = stream('maxlen-short');
      for (let i = 0; i < 20; i += 1) await dq.publish(name, { i }, { maxlen: 5 });

      expect(await dq.streamLength(name)).toBe(20);
    });

    it('leaves the stream unbounded by default', async () => {
      const name = stream('unbounded');
      for (let i = 0; i < 20; i += 1) await dq.publish(name, { i });

      expect(await dq.streamLength(name)).toBe(20);
    });
  });

  describe('publish with a schema', () => {
    const Order = z.object({ id: z.number(), total: z.number() });

    it('publishes a valid body', async () => {
      const name = stream('schema-ok');

      await dq.publish(name, { id: 1, total: 42 }, { schema: Order });

      expect((await dq.peek(name))[0]?.body).toEqual({ id: 1, total: 42 });
    });

    // Failing here, at the call site, is the whole point: an invalid body that
    // reaches the stream becomes a poison message a consumer has to DLQ.
    //
    // The `@ts-expect-error` is the assertion, not a workaround: with a schema,
    // publish now rejects this body at compile time too, and if that ever stops
    // being true the directive itself fails the build. The runtime check still
    // has to hold for callers who reach it from untyped JavaScript.
    it('rejects an invalid body before anything is written', async () => {
      const name = stream('schema-bad');

      // @ts-expect-error — { id: string } is not what Order accepts
      await expect(dq.publish(name, { id: 'nope' }, { schema: Order })).rejects.toBeInstanceOf(ValidationError);
      expect(await dq.streamLength(name)).toBe(0);
    });

    it('rejects a body that cannot be serialised at all', async () => {
      const name = stream('circular');
      const circular: Record<string, unknown> = {};
      circular['self'] = circular;

      await expect(dq.publish(name, circular)).rejects.toBeInstanceOf(XStreamQError);
      expect(await dq.streamLength(name)).toBe(0);
    });
  });

  describe('peek', () => {
    it('reads from the head without consuming', async () => {
      const name = stream('peek');
      await dq.publish(name, { id: 1 });
      await dq.publish(name, { id: 2 });

      expect((await dq.peek(name)).map((m) => m.body)).toEqual([{ id: 1 }, { id: 2 }]);
      // No group cursor moved and no PEL was touched, so a second peek is identical.
      expect((await dq.peek(name)).map((m) => m.body)).toEqual([{ id: 1 }, { id: 2 }]);
    });

    it('honours count', async () => {
      const name = stream('peek-count');
      for (let i = 0; i < 5; i += 1) await dq.publish(name, { i });

      expect(await dq.peek(name, { count: 2 })).toHaveLength(2);
    });

    it('is empty for a stream that does not exist', async () => {
      expect(await dq.peek(uniqueStream('missing'))).toEqual([]);
    });

    // Triage is the whole purpose of a listing: one poison entry must not make
    // the rest unreadable.
    it('returns a poison entry with its raw fields rather than failing', async () => {
      const name = stream('poison');
      await dq.publish(name, { id: 1 });
      await inspector.xadd(keys.streamKey(name), '*', 'garbage', 'no-body-field');

      const messages = await dq.peek(name);

      expect(messages).toHaveLength(2);
      expect(messages[0]?.body).toEqual({ id: 1 });
      expect(messages[1]?.body).toEqual({ garbage: 'no-body-field' });
    });

    it('tags each message with the stream it came from', async () => {
      const name = stream('tagging');
      await dq.publish(name, { id: 1 });

      expect((await dq.peek(name))[0]?.stream).toBe(keys.streamKey(name));
    });
  });

  describe('streamLength', () => {
    it('is 0 for a stream that does not exist', async () => {
      expect(await dq.streamLength(uniqueStream('missing'))).toBe(0);
    });
  });
});

describe.skipIf(!available)('lifecycle', () => {
  it('refuses to publish before start(), with an error that says why', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });

    await expect(dq.publish('orders', { id: 1 })).rejects.toThrow(/not started/);
  });

  it('start() is idempotent', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    await dq.start();
    await dq.start();

    expect(dq.running).toBe(true);
    await dq.stop();
    expect(dq.running).toBe(false);
  });

  it('closes a client it opened itself', async () => {
    const dq = new XStreamQ({ url: TEST_REDIS_URL });
    await dq.start();
    await dq.publish(uniqueStream('own'), { id: 1 });
    await dq.stop();

    await expect(dq.publish('orders', { id: 1 })).rejects.toThrow(/not started/);
  });

  // The caller may still be using the client they handed over, so xstreamq must
  // not close it (DECISIONS #3).
  it('leaves a caller-supplied client open after stop()', async () => {
    const provided = testClient();
    await provided.connect();
    const dq = new XStreamQ({ redis: provided });

    await dq.start();
    await dq.stop();

    expect(await provided.ping()).toBe('PONG');
    provided.disconnect();
  });

  it('publishes through a caller-supplied client', async () => {
    const provided = testClient();
    await provided.connect();
    const dq = new XStreamQ({ redis: provided });
    const name = uniqueStream('provided');

    await dq.start();
    const id = await dq.publish(name, { id: 1 });

    expect(id).toMatch(/^\d+-\d+$/);
    await provided.del(keys.streamKey(name));
    await dq.stop();
    provided.disconnect();
  });
});

// defineCommand gives EVALSHA with an EVAL fallback on NOSCRIPT. This proves the
// generated Lua actually loads into Redis and is callable — the thing M5 builds on.
describe.skipIf(!available)('script registration', () => {
  let client: Redis;

  beforeAll(async () => {
    client = testClient();
    await client.connect();
  });

  afterAll(() => client.disconnect());

  it('registers both scripts as callable commands', () => {
    const scripted = registerScripts(client);

    expect(typeof scripted.xstreamqReclaim).toBe('function');
    expect(typeof scripted.xstreamqRedrive).toBe('function');
  });

  it('runs the redrive script server-side, and it is a no-op on a missing entry', async () => {
    const scripted = registerScripts(client);
    const name = uniqueStream('redrive');

    const reply = await scripted.xstreamqRedrive(keys.dlqKey(name, 'svc'), keys.streamKey(name), '1-0');

    expect(reply[0]).toBe('gone');
    expect(await client.exists(keys.streamKey(name))).toBe(0);
  });
});
