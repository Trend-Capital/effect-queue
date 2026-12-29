import { Effect } from 'effect';
import type { Schema } from 'effect';
import { MAX_JOB_ID_LENGTH } from './job-id.util.ts';

/** What the definition of a queue and that of a job type can both say about their jobs, besides their schemas. */
export type JobTraits<P extends Schema.Constraint, E extends Schema.Constraint> = {
  /** Of a handler's failures that fit the `error` schema: whether trying again can help. Without it, any may be. */
  readonly retryable?: ((error: E['Type']) => boolean) | undefined;
  /** Makes a job's id from its payload, so that one job per key exists at a time. A dispatch's `jobId` wins over it. */
  readonly idempotencyKey?: ((payload: P['Type']) => string) | undefined;
  /** The most bytes a payload may take as it is stored: JSON, in UTF-8. */
  readonly maxPayloadBytes?: number | undefined;
  /**
   * Gives a job its metadata from its payload. Runs when the job is dispatched. A field that is undefined is left out. The
   * queue's or group's `index` says which fields `search` finds jobs by.
   */
  readonly metadata?: MetadataOf<P['Type']> | undefined;
  /**
   * Gives a job its lane from its payload, for a queue that serves tenants in turn: `(payload) => payload.tenantId`. Runs
   * when the job is dispatched, and the job stays in that lane. Undefined is none. A dispatch's `lane` wins over it.
   */
  readonly lane?: ((payload: P['Type']) => string | undefined) | undefined;
};

export type MetadataOf<in Payload> = (payload: Payload) => Readonly<Record<string, string | undefined>>;

/** Why `traits` cannot be used, or undefined when they can. */
export function invalidJobTraits(traits: {
  readonly error?: unknown;
  readonly retryable?: unknown;
  readonly maxPayloadBytes?: number | undefined;
}): string | undefined {
  if (traits.retryable !== undefined && traits.error === undefined) {
    return 'retryable needs an error schema, because it is only asked about failures that fit it';
  }
  const { maxPayloadBytes: max } = traits;
  if (max !== undefined && (!Number.isSafeInteger(max) || max < 1)) {
    return `maxPayloadBytes must be an integer of at least 1, got ${max}`;
  }
  return undefined;
}

const HASHED = 'sha256:';

/**
 * The job id for an idempotency key: the key itself where that can be an id, and else its hash. Undefined for an empty
 * key, which would make one job of everything that lacks one.
 */
export function idOfKey(key: string): Effect.Effect<string | undefined> {
  if (typeof key !== 'string' || key.length === 0) {
    return Effect.undefined;
  }
  const isId =
    key.length <= MAX_JOB_ID_LENGTH && key.isWellFormed() && !key.includes('\u0000') && !key.startsWith(HASHED);
  // As JSON, which writes a lone surrogate as an escape. UTF-8 has none, and would make them all the same character.
  return isId ? Effect.succeed(key) : Effect.map(sha256(JSON.stringify(key)), (digest) => `${HASHED}${digest}`);
}

/** Keeps the keys of the job types in a group apart: `lead-process/42`. */
export function keyOfType(typeName: string, key: string): string {
  return key === '' ? key : `${typeName.replaceAll('%', '%25').replaceAll('/', '%2F')}/${key}`;
}

function sha256(text: string): Effect.Effect<string> {
  return Effect.map(
    Effect.promise(async () => await crypto.subtle.digest('SHA-256', new TextEncoder().encode(text))),
    (digest) => Array.from(new Uint8Array(digest), (byte) => byte.toString(16).padStart(2, '0')).join(''),
  );
}

/** The size of `text` in UTF-8 if that is more than `max`, or undefined. Most texts need no measuring. */
export function bytesOver(text: string, max: number): number | undefined {
  // A UTF-16 code unit takes one to three bytes.
  if (text.length * 3 <= max) {
    return undefined;
  }
  const bytes = new TextEncoder().encode(text).length;
  return bytes > max ? bytes : undefined;
}
