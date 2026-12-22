import { Schema } from 'effect';
import { invalidJobOptions } from './job-options.util.ts';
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
export type JobType<Name extends string, P extends Schema.Constraint, R extends Schema.Constraint> = {
  readonly name: Name;
  readonly payload: P;
  readonly result: R;
  readonly defaults: JobTypeDefaults;
};

export type Any = JobType<string, Schema.Constraint, Schema.Constraint>;

/**
 * Defines a job type. `name` is stored with every job, so producers and workers must agree on it, and it labels
 * metrics; like queue names it is noun-first by convention (`lead-process`).
 *
 * Throws a RangeError for an empty name or invalid defaults.
 */
export function define<
  const Name extends string,
  P extends Schema.Constraint,
  R extends Schema.Constraint = typeof Schema.Void,
>(config: {
  readonly name: Name;
  readonly payload: P;
  readonly result?: R;
  readonly defaults?: JobTypeDefaults;
}): JobType<Name, P, R> {
  if (typeof config.name !== 'string' || config.name.length === 0) {
    throw new RangeError('JobType.define: name must be a non-empty string');
  }
  const defaults = config.defaults ?? {};
  const invalid = invalidJobTypeDefaults(defaults);
  if (invalid !== undefined) {
    throw new RangeError(`JobType.define(${config.name}): ${invalid}`);
  }
  return { name: config.name, payload: config.payload, result: (config.result ?? Schema.Void) as R, defaults };
}

/** Why `defaults` cannot be a job's options, or undefined when they can. */
export function invalidJobTypeDefaults(defaults: JobTypeDefaults): string | undefined {
  return invalidJobOptions(withDefaults(DEFAULT_JOB_OPTIONS, defaults)) ?? invalidPriority(defaults.priority ?? 0);
}

/** `options` over `defaults`. An option that is present but undefined does not hide its default. */
export function withDefaults<Defaults extends object, Options extends object>(
  defaults: Defaults,
  options: Options | undefined,
): Defaults & Options {
  const given = Object.entries(options ?? {}).filter(([, value]) => value !== undefined);
  return { ...defaults, ...Object.fromEntries(given) } as Defaults & Options;
}
