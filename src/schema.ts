/**
 * The (de)serialization seam for opt-in typed message bodies.
 *
 * The core stores every body as plain JSON in the envelope. Typed bodies are a
 * thin layer *on top* of that, kept deliberately decoupled so the core never
 * imports a schema library:
 *
 * - A {@link Schema} is anything that can `dump` a value to a JSON-able form
 *   (for publish) and `load` a JSON value back into a typed object (for
 *   consume). That two-method seam is all the rest of xstreamq knows about.
 * - {@link resolveSchema} turns whatever a user passed as `schema` into a
 *   {@link Schema}: any Standard Schema validator (Zod, Valibot, ArkType, …) or
 *   any object already implementing the seam.
 *
 * A `load` failure on consume is **poison** — the entry is left un-acked so the
 * reclaimer routes it to the DLQ, rather than crash-looping a handler against a
 * body it can never accept.
 */

import { XStreamQError, ValidationError } from './errors.js';
import { err, ok, type Awaitable, type Result } from './result.js';

/**
 * The Standard Schema v1 interface, vendored.
 *
 * The spec is types-only and explicitly permits copying it into a library, so
 * inlining it keeps xstreamq's runtime dependency-free — which is part of the
 * pitch (DECISIONS #17). The shape is frozen by the spec; it must stay
 * byte-compatible with https://standardschema.dev, not be "improved".
 */
export interface StandardSchemaV1<Input = unknown, Output = Input> {
  readonly '~standard': StandardSchemaV1.Props<Input, Output>;
}

export declare namespace StandardSchemaV1 {
  export interface Props<Input = unknown, Output = Input> {
    readonly version: 1;
    readonly vendor: string;
    readonly validate: (value: unknown) => Awaitable<Outcome<Output>>;
    readonly types?: Types<Input, Output> | undefined;
  }
  export type Outcome<Output> = SuccessOutcome<Output> | FailureOutcome;
  export interface SuccessOutcome<Output> {
    readonly value: Output;
    readonly issues?: undefined;
  }
  export interface FailureOutcome {
    readonly issues: readonly Issue[];
  }
  export interface Issue {
    readonly message: string;
    readonly path?: readonly (PropertyKey | PathSegment)[] | undefined;
  }
  export interface PathSegment {
    readonly key: PropertyKey;
  }
  export interface Types<Input = unknown, Output = Input> {
    readonly input: Input;
    readonly output: Output;
  }
  export type InferInput<S extends StandardSchemaV1> = NonNullable<S['~standard']['types']>['input'];
  export type InferOutput<S extends StandardSchemaV1> = NonNullable<S['~standard']['types']>['output'];
}

/**
 * The serialize/deserialize seam for a typed body.
 *
 * `dump` runs on publish (object → JSON-able value, validating as it goes);
 * `load` runs on consume (JSON value → object). Either may be async, because a
 * Standard Schema validator may be.
 */
export interface Schema<T = unknown> {
  dump(value: unknown): Awaitable<Result<unknown, ValidationError>>;
  load(raw: unknown): Awaitable<Result<T, ValidationError>>;
}

/** What a user may pass as `schema`. */
export type SchemaSpec<T = unknown> = StandardSchemaV1<unknown, T> | Schema<T>;

/**
 * The body type a schema produces — what a handler receives.
 *
 * This is what makes "typed bodies" mean anything at the call site: without it
 * `subscribe` hands back `Message<unknown>` however precise the validator was,
 * and the user is left annotating the type by hand with nothing checking that
 * the annotation and the schema agree.
 *
 * A Standard Schema reports its own output type; a `dump`/`load` pair declares
 * one in `load`. Anything else is `unknown`, which is the honest answer.
 */
export type InferBody<S> = S extends StandardSchemaV1
  ? StandardSchemaV1.InferOutput<S>
  : S extends Schema<infer T>
    ? T
    : unknown;

/**
 * The value a schema accepts — what `publish` will take.
 *
 * Separate from {@link InferBody} because a validator may transform: a schema
 * with defaults or coercion accepts less than it produces, and publish is on the
 * *accepting* side. For a `dump`/`load` pair it is `unknown`, since `dump` takes
 * `unknown` by construction.
 */
export type InferPublishBody<S> = S extends StandardSchemaV1 ? StandardSchemaV1.InferInput<S> : unknown;

const isStandardSchema = (spec: object): spec is StandardSchemaV1 =>
  '~standard' in spec &&
  typeof (spec as StandardSchemaV1)['~standard'] === 'object' &&
  (spec as StandardSchemaV1)['~standard'].version === 1;

const isSchema = (spec: object): spec is Schema =>
  'dump' in spec &&
  'load' in spec &&
  typeof (spec as Schema).dump === 'function' &&
  typeof (spec as Schema).load === 'function';

const pathToKeys = (path: StandardSchemaV1.Issue['path']): readonly PropertyKey[] =>
  (path ?? []).map((segment) =>
    typeof segment === 'object' && segment !== null && 'key' in segment ? segment.key : segment,
  );

const toResult = <T>(outcome: StandardSchemaV1.Outcome<T>, what: string): Result<T, ValidationError> => {
  if (outcome.issues === undefined) return ok(outcome.value);

  const issues = outcome.issues.map((issue) => ({ message: issue.message, path: pathToKeys(issue.path) }));
  const summary = issues.map((issue) =>
    issue.path.length > 0 ? `${issue.path.join('.')}: ${issue.message}` : issue.message,
  );

  return err(new ValidationError(`${what} failed validation: ${summary.join('; ')}`, { issues }));
};

const fromStandardSchema = <T>(spec: StandardSchemaV1<unknown, T>): Schema<T> => {
  const validate = spec['~standard'].validate;
  return {
    dump: async (value) => toResult(await validate(value), 'body'),
    load: async (raw) => toResult(await validate(raw), 'body'),
  };
};

/**
 * Turn a user-supplied `schema` into a {@link Schema}.
 *
 * `undefined` means no schema, and bodies pass through as plain JSON. Anything
 * that is neither a Standard Schema validator nor a `dump`/`load` pair is a
 * usage error, surfaced when the subscription is registered rather than on the
 * first message.
 */
export const resolveSchema = <T>(spec: SchemaSpec<T> | undefined): Result<Schema<T> | undefined, XStreamQError> => {
  if (spec === undefined) return ok(undefined);

  if (typeof spec === 'object' && spec !== null) {
    if (isStandardSchema(spec)) return ok(fromStandardSchema(spec as StandardSchemaV1<unknown, T>));
    if (isSchema(spec)) return ok(spec as Schema<T>);
  }

  return err(
    new XStreamQError(
      'schema must be a Standard Schema validator (Zod, Valibot, ArkType, …) or an object ' +
        `exposing dump()/load(); got ${typeof spec}`,
    ),
  );
};
