/**
 * Type-level tests for the schema inference.
 *
 * There is no runtime here — the assertions *are* the type errors, and
 * `bun run typecheck` is what runs them. Two directions matter, and each catches
 * a different regression:
 *
 * - A plain assignment fails if inference stops working (the body goes back to
 *   `unknown`, which is what shipped before this file existed).
 * - A `@ts-expect-error` fails if the error stops happening — so weakening the
 *   overloads back to `unknown` cannot pass silently either. An unused
 *   `@ts-expect-error` is itself an error, which is exactly the property wanted.
 *
 * The gap this guards is not hypothetical: "typed bodies via Standard Schema" is
 * in DESIGN, DECISIONS #9 and the README, and for the whole of M2–M8 the runtime
 * half worked while the type half quietly did not.
 */

import { z } from 'zod';

import { XStreamQ } from '../../src/client.js';
import type { Message } from '../../src/envelope.js';
import type { Schema } from '../../src/schema.js';
import { ok, type Result } from '../../src/result.js';
import type { ValidationError } from '../../src/errors.js';

const Order = z.object({ id: z.number(), total: z.number() });
type Order = z.infer<typeof Order>;

const dq = new XStreamQ();

// -- subscribe: a Standard Schema types the handler ----------------------

export const inferredFromZod = async (): Promise<void> => {
  await dq.subscribe(
    'orders',
    (msg) => {
      const body: Order = msg.body;
      const whole: Message<Order> = msg;
      void body;
      void whole;
      // The properties that do not depend on the schema keep their own types.
      const id: string = msg.id;
      const count: number = msg.retryCount;
      void id;
      void count;
    },
    { group: 'svc', schema: Order },
  );
};

export const zodBodyIsNotAny = async (): Promise<void> => {
  await dq.subscribe(
    'orders',
    (msg) => {
      // @ts-expect-error — the body is Order, so this property does not exist
      void msg.body.nope;
    },
    { group: 'svc', schema: Order },
  );
};

// -- subscribe: a dump/load pair types it too ----------------------------

const manual: Schema<{ sku: string }> = {
  dump: (value): Result<unknown, ValidationError> => ok(value),
  load: (raw): Result<{ sku: string }, ValidationError> => ok(raw as { sku: string }),
};

export const inferredFromDumpLoad = async (): Promise<void> => {
  await dq.subscribe(
    'inventory',
    (msg) => {
      const sku: string = msg.body.sku;
      void sku;
    },
    { group: 'svc', schema: manual },
  );
};

// -- subscribe: no schema means unknown, and stays overridable -----------

export const withoutSchemaIsUnknown = async (): Promise<void> => {
  await dq.subscribe(
    'orders',
    (msg) => {
      // @ts-expect-error — no schema, so the body is `unknown` and must be narrowed
      void msg.body.id;
    },
    { group: 'svc' },
  );
};

// A caller who knows the shape but does not want a validator can still say so.
export const explicitTypeParameter = async (): Promise<void> => {
  await dq.subscribe<Order>(
    'orders',
    (msg) => {
      const total: number = msg.body.total;
      void total;
    },
    { group: 'svc' },
  );
};

// -- publish: the body is checked against the schema ---------------------

export const publishChecksBody = async (): Promise<void> => {
  await dq.publish('orders', { id: 1, total: 42 }, { schema: Order });

  // @ts-expect-error — total is missing
  await dq.publish('orders', { id: 1 }, { schema: Order });

  // @ts-expect-error — id is the wrong type
  await dq.publish('orders', { id: 'one', total: 42 }, { schema: Order });
};

// Without a schema, publish takes anything — the envelope stores plain JSON.
export const publishWithoutSchema = async (): Promise<void> => {
  await dq.publish('orders', { anything: true });
  await dq.publish('orders', 'a bare string');
};

// -- options built by spread still type-check ----------------------------

// `exactOptionalPropertyTypes` rejects an explicit `undefined` against `schema?: SchemaSpec`,
// which is how a conditionally-set option actually gets written.
export const optionalSchemaBySpread = async (): Promise<void> => {
  const maybe: typeof Order | undefined = Order;
  await dq.subscribe('orders', () => undefined, { group: 'svc', schema: maybe });
};
