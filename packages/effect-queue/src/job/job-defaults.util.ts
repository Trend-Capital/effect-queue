import { invalidJobOptions, toStoredOptions } from './job-options.util.ts';
import { invalidPriority } from './job-priority.util.ts';
import type { JobTypeDefaults } from './job-type.definition.ts';
import { DEFAULT_JOB_OPTIONS } from './job.type.ts';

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
