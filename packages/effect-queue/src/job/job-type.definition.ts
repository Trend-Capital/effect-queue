import { Schema } from 'effect';
import { invalidJobTraits } from './job-definition.util.ts';
import type { JobTraits, MetadataOf } from './job-definition.util.ts';
import { invalidJobOptions, toStoredOptions } from './job-options.util.ts';
import { invalidPriority } from './job-priority.util.ts';
import { DEFAULT_JOB_OPTIONS } from './job.type.ts';
import type { JobDefaults } from './job.type.ts';

/** Defaults of a named job type, or of every type in a group. A dispatch's own options win over them. */
export type JobTypeDefaults = JobDefaults & {
  /** Integer in `[0, 2^21 - 1]`. Lower runs first. */
  readonly priority?: number | undefined;
};

/**
 * One kind of job in a queue that holds several (`JobQueue.group`): its name, payload, result and defaults. It holds
 * no state and belongs to no queue by itself.
 */
export type JobType<
  Name extends string,
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint = typeof Schema.Never,
> = {
  readonly name: Name;
  readonly payload: P;
  readonly result: R;
  /** `Schema.Never` for a type without an `error` schema. */
  readonly error: E;
  readonly defaults: JobTypeDefaults;
} & JobTraits<P, E>;

/** Any job type. Its functions take `never`, because which type it is decides what they can be called with. */
export type Any = Omit<
  JobType<string, Schema.Constraint, Schema.Constraint, Schema.Constraint>,
  'retryable' | 'idempotencyKey' | 'metadata' | 'lane'
> & {
  readonly retryable?: ((error: never) => boolean) | undefined;
  readonly idempotencyKey?: ((payload: never) => string) | undefined;
  readonly metadata?: MetadataOf<never> | undefined;
  readonly lane?: ((payload: never) => string | undefined) | undefined;
};

/**
 * Defines a job type. `name` is stored with every job, so producers and workers must agree on it, and it labels
 * metrics; like queue names it is noun-first by convention (`lead-process`).
 *
 * `error` is the schema of the failures that a handler is expected to have. One that fits is stored with the failed job, for
 * `awaitResult`, `getJob` and `JobFlow.getChildren` to give back typed. Handlers can still fail with anything.
 *
 * Throws a RangeError for an empty name, invalid defaults, or an invalid `maxPayloadBytes`.
 */
export function define<
  const Name extends string,
  P extends Schema.Constraint,
  R extends Schema.Constraint = typeof Schema.Void,
  E extends Schema.Constraint = typeof Schema.Never,
>(
  config: {
    readonly name: Name;
    readonly payload: P;
    readonly result?: R;
    readonly error?: E;
    readonly defaults?: JobTypeDefaults;
  } & JobTraits<P, E>,
): JobType<Name, P, R, E> {
  if (typeof config.name !== 'string' || config.name.length === 0) {
    throw new RangeError('JobType.define: name must be a non-empty string');
  }
  const defaults = config.defaults ?? {};
  const invalid = invalidJobTypeDefaults(defaults) ?? invalidJobTraits(config);
  if (invalid !== undefined) {
    throw new RangeError(`JobType.define(${config.name}): ${invalid}`);
  }
  const { idempotencyKey, lane, maxPayloadBytes, metadata, name, payload, retryable } = config;
  return {
    name,
    payload,
    result: (config.result ?? Schema.Void) as R,
    error: (config.error ?? Schema.Never) as E,
    defaults,
    retryable,
    idempotencyKey,
    maxPayloadBytes,
    metadata,
    lane,
  };
}

/** Why `defaults` cannot be a job's options, or undefined when they can. */
export function invalidJobTypeDefaults(defaults: JobTypeDefaults): string | undefined {
  return invalidJobOptions(toStoredOptions(DEFAULT_JOB_OPTIONS, defaults)) ?? invalidPriority(defaults.priority ?? 0);
}

/** `options` over `defaults`. An option that is present but undefined does not hide its default. */
export function withDefaults<Defaults extends object, Options extends object>(
  defaults: Defaults,
  options: Options | undefined,
): Defaults & Options {
  const given = Object.entries(options ?? {}).filter(([, value]) => value !== undefined);
  return { ...defaults, ...Object.fromEntries(given) } as Defaults & Options;
}
