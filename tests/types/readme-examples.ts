/**
 * The README's own examples, compiled.
 *
 * The typed-bodies section claimed `msg.body` was typed for the whole of M2–M8
 * while it was `unknown`, and nothing caught it because a README is not on the
 * build path. These are the same snippets; if the API drifts from what the docs
 * promise, `bun run typecheck` says so.
 */
import { z } from 'zod';

import { DonkeyQ } from '../../src/index.js';

declare const processOrder: (body: unknown) => Promise<void>;

const Order = z.object({ id: z.number(), total: z.number() });
const dq = new DonkeyQ({ url: 'redis://localhost:6379' });

export const quickStart = async (): Promise<void> => {
  await dq.subscribe(
    'orders',
    async (msg) => {
      await processOrder(msg.body);
    },
    { group: 'order-service', retryOnIdleMs: 30_000, maxRetries: 5 },
  );

  await dq.start();
  await dq.publish('orders', { id: 1, total: 4200 });
  await dq.stop({ drainTimeoutMs: 10_000 });
};

export const typedBodies = async (): Promise<void> => {
  await dq.subscribe(
    'orders',
    async (msg) => msg.body.total, // inferred as number
    { group: 'order-service', schema: Order },
  );

  await dq.publish('orders', { id: 1, total: 42 }, { schema: Order });
  // @ts-expect-error — the README says this is a compile error, so it must be
  await dq.publish('orders', { id: 1 }, { schema: Order });
};

export const abortSignal = async (): Promise<void> => {
  await dq.subscribe(
    'orders',
    async (_msg, ctx) => {
      await fetch('https://example.invalid', { signal: ctx.signal });
    },
    { group: 'order-service' },
  );
};

export const opsSurface = async (id: string): Promise<void> => {
  await dq.depth('orders', 'order-service');
  await dq.pending('orders', 'order-service');
  await dq.lag('orders', 'order-service');
  await dq.peek('orders', { count: 10 });

  await dq.dlqMessages('orders', 'order-service');
  await dq.redrive('orders', 'order-service', id);
  await dq.redriveAll('orders', 'order-service');
  await dq.purge('orders', 'order-service', id);
  await dq.purgeAll('orders', 'order-service');

  await dq.compact('orders');
  await dq.registered();
  await dq.healthy();
};
