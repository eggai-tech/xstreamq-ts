/** The xstreamq error hierarchy. */

export class XStreamQError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'XStreamQError';
  }
}

/**
 * A body could not be turned into stream fields — a circular structure, a
 * BigInt, or anything else `JSON.stringify` refuses. Raised on publish, before
 * anything is written, so nothing lands in the stream half-encoded.
 */
export class EncodeError extends XStreamQError {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'EncodeError';
  }
}

/**
 * A stream entry could not be decoded into a Message: no body field, or a body
 * that will not parse.
 *
 * On the consume path this is the **poison signal**. The entry is left un-acked
 * so the reclaimer routes it to the DLQ (or drops it with a loud log when no DLQ
 * is configured) instead of crash-looping the handler. Read-only listings use
 * the lenient decoder and never see this.
 */
export class DecodeError extends XStreamQError {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'DecodeError';
  }
}

/**
 * A body failed its schema on the way in or out.
 *
 * On consume this is poison, exactly like a {@link DecodeError}: a body that
 * will never validate must not be retried forever against a handler that cannot
 * accept it.
 */
export class ValidationError extends XStreamQError {
  readonly issues: readonly ValidationIssue[];

  constructor(message: string, options?: { cause?: unknown; issues?: readonly ValidationIssue[] }) {
    super(message, options);
    this.name = 'ValidationError';
    this.issues = options?.issues ?? [];
  }
}

/** One reason a body failed its schema. */
export interface ValidationIssue {
  readonly message: string;
  readonly path?: readonly PropertyKey[];
}

/**
 * A dead letter has no body to republish, so it cannot be redriven.
 *
 * The reclaimer's poison path copies unreadable entries into the DLQ verbatim,
 * so a bodyless dead letter is expected there — it is precisely what a human
 * needs to triage. Redrive refuses it and leaves it in the DLQ untouched
 * (deleting it would destroy the evidence); purge it explicitly once triaged.
 */
export class UnredrivableError extends XStreamQError {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = 'UnredrivableError';
  }
}
