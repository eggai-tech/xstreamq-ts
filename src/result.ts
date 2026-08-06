/**
 * The Result type and the pipeline helpers built on it.
 *
 * Functions that can fail return a Result instead of throwing, and a pipeline
 * short-circuits on the first error — so orchestration reads as a list of steps
 * rather than a ladder of null checks.
 *
 * This is the seam style, not the loop style: `consumer.ts` and `reclaimer.ts`
 * stay plain sequential code, because in those two files the control flow *is*
 * the correctness argument (DECISIONS #16).
 */

export type Ok<T> = { readonly ok: true; readonly value: T };
export type Err<E> = { readonly ok: false; readonly error: E };
export type Result<T, E = Error> = Ok<T> | Err<E>;

/** A step that may or may not be async — `await` handles both. */
export type Awaitable<T> = T | Promise<T>;

export const ok = <T>(value: T): Ok<T> => ({ ok: true, value });
export const err = <E>(error: E): Err<E> => ({ ok: false, error });

export const isOk = <T, E>(result: Result<T, E>): result is Ok<T> => result.ok;
export const isErr = <T, E>(result: Result<T, E>): result is Err<E> => !result.ok;

/**
 * Chain a fallible step onto a Result; an error passes straight through.
 *
 * Named `andThen`, not `then`: a module that exports `then` makes its own
 * namespace object a thenable, so `await import('xstreamq')` would call it as
 * `then(resolve, reject)` and never settle. Do not rename it back.
 */
export const andThen = <T, U, E>(result: Result<T, E>, f: (value: T) => Result<U, E>): Result<U, E> =>
  result.ok ? f(result.value) : result;

/** Transform the success value, leaving an error untouched. */
export const map = <T, U, E>(result: Result<T, E>, f: (value: T) => U): Result<U, E> =>
  result.ok ? ok(f(result.value)) : result;

/** Transform the error, leaving a success untouched. */
export const mapErr = <T, E, F>(result: Result<T, E>, f: (error: E) => F): Result<T, F> =>
  result.ok ? result : err(f(result.error));

/** The success value, or a fallback when the Result is an error. */
export const unwrapOr = <T, E>(result: Result<T, E>, fallback: T): T => (result.ok ? result.value : fallback);

/** Run a throwing function and capture the throw as an error. */
export const attempt = <T, E>(f: () => T, onThrow: (cause: unknown) => E): Result<T, E> => {
  try {
    return ok(f());
  } catch (cause) {
    return err(onThrow(cause));
  }
};

type Step<A, B, E> = (value: A) => Result<B, E>;
type AsyncStep<A, B, E> = (value: A) => Awaitable<Result<B, E>>;

/**
 * Thread a value through fallible steps, stopping at the first error.
 *
 *     pipe(input, validate, findUser, checkPermissions, perform)
 */
export function pipe<A, B, E>(input: A, s1: Step<A, B, E>): Result<B, E>;
export function pipe<A, B, C, E>(input: A, s1: Step<A, B, E>, s2: Step<B, C, E>): Result<C, E>;
export function pipe<A, B, C, D, E>(input: A, s1: Step<A, B, E>, s2: Step<B, C, E>, s3: Step<C, D, E>): Result<D, E>;
export function pipe<A, B, C, D, F, E>(
  input: A,
  s1: Step<A, B, E>,
  s2: Step<B, C, E>,
  s3: Step<C, D, E>,
  s4: Step<D, F, E>,
): Result<F, E>;
export function pipe<A, B, C, D, F, G, E>(
  input: A,
  s1: Step<A, B, E>,
  s2: Step<B, C, E>,
  s3: Step<C, D, E>,
  s4: Step<D, F, E>,
  s5: Step<F, G, E>,
): Result<G, E>;
export function pipe(input: unknown, ...steps: Step<unknown, unknown, unknown>[]): Result<unknown, unknown> {
  return steps.reduce<Result<unknown, unknown>>((acc, step) => andThen(acc, step), ok(input));
}

/** {@link pipe}, for steps that may be async. */
export function pipeAsync<A, B, E>(input: A, s1: AsyncStep<A, B, E>): Promise<Result<B, E>>;
export function pipeAsync<A, B, C, E>(input: A, s1: AsyncStep<A, B, E>, s2: AsyncStep<B, C, E>): Promise<Result<C, E>>;
export function pipeAsync<A, B, C, D, E>(
  input: A,
  s1: AsyncStep<A, B, E>,
  s2: AsyncStep<B, C, E>,
  s3: AsyncStep<C, D, E>,
): Promise<Result<D, E>>;
export function pipeAsync<A, B, C, D, F, E>(
  input: A,
  s1: AsyncStep<A, B, E>,
  s2: AsyncStep<B, C, E>,
  s3: AsyncStep<C, D, E>,
  s4: AsyncStep<D, F, E>,
): Promise<Result<F, E>>;
export function pipeAsync<A, B, C, D, F, G, E>(
  input: A,
  s1: AsyncStep<A, B, E>,
  s2: AsyncStep<B, C, E>,
  s3: AsyncStep<C, D, E>,
  s4: AsyncStep<D, F, E>,
  s5: AsyncStep<F, G, E>,
): Promise<Result<G, E>>;
export async function pipeAsync(
  input: unknown,
  ...steps: AsyncStep<unknown, unknown, unknown>[]
): Promise<Result<unknown, unknown>> {
  let acc: Result<unknown, unknown> = ok(input);
  for (const step of steps) {
    if (!acc.ok) return acc;
    acc = await step(acc.value);
  }
  return acc;
}
