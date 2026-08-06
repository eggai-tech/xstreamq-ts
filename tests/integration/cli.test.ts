import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import type Redis from 'ioredis';

import { XStreamQ } from '../../src/client.js';
import { EXIT_FAILURE, EXIT_OK, run, type CliIo } from '../../src/cli.js';
import * as keys from '../../src/keys.js';
import { redisAvailable, testClient, TEST_REDIS_URL, uniqueStream } from '../helpers/redis.js';

const available = await redisAvailable();

/**
 * The CLI driven in-process rather than as a subprocess.
 *
 * `run` returns an exit code and takes its I/O, so a test gets the same code path
 * a shell does — including the confirmation prompt — without spawning node or
 * parsing a terminal. The prompt is the reason this matters: a purge that asks
 * has to be provably askable.
 */
const capture = (answer = false): { io: CliIo; out: () => string; err: () => string; asked: () => string[] } => {
  const out: string[] = [];
  const err: string[] = [];
  const asked: string[] = [];

  return {
    io: {
      out: (text) => out.push(text),
      err: (text) => err.push(text),
      confirm: (question) => {
        asked.push(question);
        return Promise.resolve(answer);
      },
    },
    out: () => out.join('\n'),
    err: () => err.join('\n'),
    asked: () => asked,
  };
};

describe.skipIf(!available)('the CLI', () => {
  let inspector: Redis;
  const created: string[] = [];
  const registryKey = `xstreamq:registry:cli:${process.pid}`;

  /** Every command takes the test server and the test registry. */
  const argv = (...args: string[]): string[] => [...args, '--url', TEST_REDIS_URL, '--registry', registryKey];

  const stream = (label: string, group = 'svc'): string => {
    const name = uniqueStream(label);
    created.push(keys.streamKey(name), keys.retryKey(name, group), keys.dlqKey(name, group));
    return name;
  };

  /** Publish n messages and read them once, leaving them in the PEL. */
  const deliver = async (name: string, n: number, group = 'svc'): Promise<string[]> => {
    const key = keys.streamKey(name);
    const ids: string[] = [];
    for (let i = 0; i < n; i++) ids.push((await inspector.xadd(key, '*', 'b', `{"i":${i}}`, 'rc', '0')) as string);

    await inspector.xgroup('CREATE', key, group, '0', 'MKSTREAM');
    await inspector.xreadgroup('GROUP', group, 'worker', 'COUNT', n, 'STREAMS', key, '>');
    return ids;
  };

  const seedDlq = async (name: string, fields: string[], group = 'svc'): Promise<string> =>
    (await inspector.xadd(keys.dlqKey(name, group), '*', ...fields)) as string;

  beforeAll(async () => {
    inspector = testClient();
    await inspector.connect();
  });

  afterEach(async () => {
    if (created.length > 0) await inspector.del(...created.splice(0));
  });

  afterAll(async () => {
    await inspector.del(registryKey);
    inspector.disconnect();
  });

  describe('depth', () => {
    it('reports every stream in the family', async () => {
      const name = stream('cli-depth');
      await deliver(name, 3);
      await seedDlq(name, ['b', '{"dead":1}', 'rc', '6']);

      const { io, out } = capture();
      expect(await run(argv('depth', name, 'svc'), io)).toBe(EXIT_OK);

      expect(out()).toContain(name);
      expect(out()).toMatch(/stream\s+3/);
      expect(out()).toMatch(/pending\s+3/);
      expect(out()).toMatch(/dlq\s+1/);
    });

    it('emits parseable JSON with --json', async () => {
      const name = stream('cli-depth-json');
      await deliver(name, 2);

      const { io, out } = capture();
      await run(argv('depth', name, 'svc', '--json'), io);

      expect(JSON.parse(out())).toMatchObject({ stream: name, group: 'svc', length: 2, pending: 2 });
    });
  });

  describe('pending', () => {
    it('names the consumer holding the work', async () => {
      const name = stream('cli-pending');
      await deliver(name, 2);

      const { io, out } = capture();
      expect(await run(argv('pending', name, 'svc'), io)).toBe(EXIT_OK);

      expect(out()).toContain('worker');
      expect(out()).toMatch(/pending\s+2/);
    });

    // A command that ran and failed, not a command that was typed wrong.
    it('exits 1 for a group that does not exist', async () => {
      const name = stream('cli-pending-missing');
      await inspector.xadd(keys.streamKey(name), '*', 'b', '{}');

      const { io, err } = capture();
      expect(await run(argv('pending', name, 'nope'), io)).toBe(EXIT_FAILURE);

      expect(err()).toContain("no consumer group 'nope'");
    });
  });

  describe('peek', () => {
    it('shows entries without consuming them', async () => {
      const name = stream('cli-peek');
      await inspector.xadd(keys.streamKey(name), '*', 'b', '{"id":1}', 'rc', '0');

      const { io, out } = capture();
      expect(await run(argv('peek', name), io)).toBe(EXIT_OK);

      expect(out()).toContain('{"id":1}');
      expect(out()).toContain('rc=0');
      // No group was created, so nothing was delivered to anyone.
      expect(await inspector.xinfo('GROUPS', keys.streamKey(name))).toEqual([]);
    });

    it('honours --count', async () => {
      const name = stream('cli-peek-count');
      for (let i = 0; i < 5; i++) await inspector.xadd(keys.streamKey(name), '*', 'b', `{"i":${i}}`);

      const { io, out } = capture();
      await run(argv('peek', name, '--count', '2'), io);

      expect(out().split('\n')).toHaveLength(2);
    });

    it('says so when there is nothing there', async () => {
      const { io, out } = capture();
      await run(argv('peek', uniqueStream('cli-peek-empty')), io);

      expect(out()).toBe('no entries');
    });
  });

  describe('ls', () => {
    it('lists what a running app registered', async () => {
      const name = stream('cli-ls');
      const dq = new XStreamQ({ url: TEST_REDIS_URL, registryKey });
      await dq.subscribe(name, () => undefined, { group: 'svc' });
      await dq.start();
      await dq.stop();

      const { io, out } = capture();
      expect(await run(argv('ls'), io)).toBe(EXIT_OK);

      expect(out()).toContain(`${name}  svc`);
    });
  });

  describe('compact', () => {
    it('trims what the group has finished with', async () => {
      const name = stream('cli-compact');
      const ids = await deliver(name, 4);
      await inspector.xack(keys.streamKey(name), 'svc', ...ids.slice(0, 3));

      const { io, out } = capture();
      expect(await run(argv('compact', name), io)).toBe(EXIT_OK);

      expect(out()).toContain('removed 3 entries');
      expect(await inspector.xlen(keys.streamKey(name))).toBe(1);
    });

    it('takes the retry stream too when given a group', async () => {
      const name = stream('cli-compact-retry');
      await deliver(name, 1);

      const { io, out } = capture();
      await run(argv('compact', name, 'svc'), io);

      expect(out()).toContain('retry stream');
    });
  });

  describe('health', () => {
    it('succeeds and says so when the connection is fine', async () => {
      const { io, out } = capture();
      expect(await run(argv('health'), io)).toBe(EXIT_OK);

      expect(out()).toContain('healthy');
    });
  });

  describe('dlq ls', () => {
    it('lists dead letters, including one that will not decode', async () => {
      const name = stream('cli-dlq-ls');
      await seedDlq(name, ['b', '{"id":1}', 'rc', '6', 'oid', '5-0']);
      await seedDlq(name, ['b', 'not json']);

      const { io, out } = capture();
      expect(await run(argv('dlq', 'ls', name, 'svc'), io)).toBe(EXIT_OK);

      expect(out()).toContain('oid=5-0');
      expect(out()).toContain('{"id":1}');
      // Lenient decode: the poison entry is listed rather than breaking the list.
      expect(out().split('\n')).toHaveLength(2);
    });
  });

  describe('dlq redrive', () => {
    it('republishes one dead letter by id', async () => {
      const name = stream('cli-redrive-one');
      const dead = await seedDlq(name, ['b', '{"id":7}', 'rc', '6']);

      const { io, out } = capture();
      expect(await run(argv('dlq', 'redrive', name, 'svc', dead), io)).toBe(EXIT_OK);

      expect(out()).toContain('redriven as');
      expect(await inspector.xlen(keys.streamKey(name))).toBe(1);
      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(0);
    });

    it('reports an id that was already gone rather than failing', async () => {
      const name = stream('cli-redrive-gone');
      await seedDlq(name, ['b', '{}']);

      const { io, out } = capture();
      expect(await run(argv('dlq', 'redrive', name, 'svc', '1-1'), io)).toBe(EXIT_OK);

      expect(out()).toContain('already gone');
    });

    // The DLQ is sacred: a poison entry cannot be republished, so it stays put
    // and gets named. Reporting it as done would destroy the evidence.
    it('drains the rest and names what it could not redrive', async () => {
      const name = stream('cli-redrive-all');
      const poison = await seedDlq(name, ['rc', '6', 'note', 'no body']);
      await seedDlq(name, ['b', '{"id":2}']);

      const { io, out } = capture();
      expect(await run(argv('dlq', 'redrive', name, 'svc'), io)).toBe(EXIT_OK);

      expect(out()).toContain('redriven 1');
      expect(out()).toContain(`unredrivable 1 (left in the DLQ): ${poison}`);
      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(1);
    });

    it('stops at --limit', async () => {
      const name = stream('cli-redrive-limit');
      for (let i = 0; i < 3; i++) await seedDlq(name, ['b', `{"i":${i}}`]);

      const { io } = capture();
      await run(argv('dlq', 'redrive', name, 'svc', '--limit', '2'), io);

      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(1);
    });
  });

  describe('dlq purge', () => {
    // The only command that destroys a dead letter, and there is no undo.
    it('asks first, and deletes nothing when the answer is no', async () => {
      const name = stream('cli-purge-declined');
      await seedDlq(name, ['b', '{"id":1}']);

      const { io, err, asked } = capture(false);
      expect(await run(argv('dlq', 'purge', name, 'svc'), io)).toBe(EXIT_FAILURE);

      expect(asked()).toHaveLength(1);
      expect(asked()[0]).toContain('Permanently delete every dead letter');
      expect(err()).toContain('cancelled');
      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(1);
    });

    it('purges everything once confirmed', async () => {
      const name = stream('cli-purge-confirmed');
      await seedDlq(name, ['b', '{"id":1}']);
      await seedDlq(name, ['b', '{"id":2}']);

      const { io, out, asked } = capture(true);
      expect(await run(argv('dlq', 'purge', name, 'svc'), io)).toBe(EXIT_OK);

      expect(asked()).toHaveLength(1);
      expect(out()).toContain('purged 2 dead letters');
      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(0);
    });

    it('does not ask when given --yes, for scripts and CI', async () => {
      const name = stream('cli-purge-yes');
      await seedDlq(name, ['b', '{"id":1}']);

      const { io, asked } = capture(false);
      expect(await run(argv('dlq', 'purge', name, 'svc', '--yes'), io)).toBe(EXIT_OK);

      expect(asked()).toEqual([]);
      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(0);
    });

    it('purges a single dead letter by id', async () => {
      const name = stream('cli-purge-one');
      const dead = await seedDlq(name, ['b', '{"id":1}']);
      await seedDlq(name, ['b', '{"id":2}']);

      const { io, out, asked } = capture(true);
      await run(argv('dlq', 'purge', name, 'svc', dead), io);

      expect(asked()[0]).toContain(dead);
      expect(out()).toContain('purged');
      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(1);
    });

    // Purge is the escape hatch for exactly the entry redrive refuses.
    it('can remove a poison dead letter redrive will not touch', async () => {
      const name = stream('cli-purge-poison');
      const poison = await seedDlq(name, ['rc', '6']);

      const { io } = capture(true);
      await run(argv('dlq', 'purge', name, 'svc', poison, '--yes'), io);

      expect(await inspector.xlen(keys.dlqKey(name, 'svc'))).toBe(0);
    });
  });

  describe('--json', () => {
    it('keeps stdout parseable by putting warnings on stderr', async () => {
      const name = stream('cli-json-clean');
      await seedDlq(name, ['b', '{"id":1}']);

      const { io, out } = capture();
      await run(argv('dlq', 'ls', name, 'svc', '--json'), io);

      const parsed = JSON.parse(out()) as { body: unknown }[];
      expect(parsed[0]?.body).toEqual({ id: 1 });
    });

    it('reports a redrive as a structured result', async () => {
      const name = stream('cli-json-redrive');
      const poison = await seedDlq(name, ['rc', '6']);

      const { io, out } = capture();
      await run(argv('dlq', 'redrive', name, 'svc', '--json'), io);

      expect(JSON.parse(out())).toMatchObject({ redriven: [], gone: [], unredrivable: [poison] });
    });
  });
});
