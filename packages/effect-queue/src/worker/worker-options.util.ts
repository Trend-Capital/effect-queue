import { Context, Duration, Effect, Formatter } from 'effect';
import type { Limiter } from '../backend/queue-backend.service.ts';
import { invalidRetention, toMillis, toRetention } from '../job/job-options.util.ts';
import type { Retention, RetentionOptions } from '../job/job.type.ts';
import type { JobWorkerOptions, SharedConcurrency } from './job-worker.type.ts';
import { makeSlotPool } from './slot.worker.ts';
import type { SlotPool } from './slot.worker.ts';

/** How often a busy worker asks which of its jobs are to be cancelled. An idle one does not ask. */
const CANCEL_CHECK = Effect.sleep('1 second');

export type ResolvedOptions = {
  readonly name: string | undefined;
  readonly lockMs: number;
  readonly renewInterval: Duration.Duration;
  readonly stalledInterval: Duration.Duration;
  /** Undefined: the worker is not listed. */
  readonly heartbeatInterval: Duration.Duration | undefined;
  /** Comes before every look at which of its jobs are to be cancelled, while the worker has any. */
  readonly awaitCancelCheck: Effect.Effect<void>;
  readonly maxStalledCount: number;
  readonly maxAttemptsStarted: number;
  readonly limiter: Limiter | undefined;
  readonly blockTimeoutMs: number;
  readonly shutdownTimeout: Duration.Duration;
  readonly timeout: Duration.Duration | undefined;
  readonly removeOnComplete: Retention | undefined;
  readonly removeOnFail: Retention | undefined;
  readonly trace: 'link' | 'parent';
  readonly captureLogs: boolean;
};

/** Changes the options of every worker that is started where it is provided, given what each was started with. */
export const WorkerTuning = Context.Reference<
  (resolved: ResolvedOptions, options: JobWorkerOptions<never>) => ResolvedOptions
>('effect-queue/JobWorker/WorkerTuning', { defaultValue: () => (resolved) => resolved });

/** Validates worker options. Throws a RangeError for a misconfigured worker, before it starts. */
export function resolveOptions<Payload>(options: JobWorkerOptions<Payload>): ResolvedOptions {
  const lockMs = millisOption('lockDuration', options.lockDuration, 30_000);
  const timeoutMs = options.timeout === undefined ? undefined : millisOption('timeout', options.timeout, 0);
  if (options.concurrency === undefined || typeof options.concurrency === 'number') {
    integerOption('concurrency', options.concurrency ?? 1, 1);
  }
  return {
    name: options.name,
    lockMs,
    renewInterval: Duration.millis(millisOption('lockRenewInterval', options.lockRenewInterval, Math.ceil(lockMs / 3))),
    stalledInterval: Duration.millis(millisOption('stalledInterval', options.stalledInterval, 30_000)),
    heartbeatInterval:
      options.heartbeatInterval === false
        ? undefined
        : Duration.millis(millisOption('heartbeatInterval', options.heartbeatInterval, 10_000)),
    awaitCancelCheck: CANCEL_CHECK,
    maxStalledCount: integerOption('maxStalledCount', options.maxStalledCount ?? 1, 0),
    maxAttemptsStarted:
      options.maxAttemptsStarted === undefined
        ? Infinity
        : integerOption('maxAttemptsStarted', options.maxAttemptsStarted, 1),
    limiter:
      options.limiter === undefined
        ? undefined
        : {
            max: integerOption('limiter.max', options.limiter.max, 1),
            durationMs: millisOption('limiter.duration', options.limiter.duration, 1_000),
          },
    blockTimeoutMs: millisOption('blockTimeout', options.blockTimeout, 5_000, 10),
    shutdownTimeout: Duration.millis(millisOption('shutdownTimeout', options.shutdownTimeout, 30_000, 0)),
    timeout: timeoutMs === undefined ? undefined : Duration.millis(timeoutMs),
    removeOnComplete: retentionOption('removeOnComplete', options.removeOnComplete),
    removeOnFail: retentionOption('removeOnFail', options.removeOnFail),
    trace: options.trace ?? 'link',
    captureLogs: options.captureLogs ?? false,
  };
}

/** The slots of a worker with this `concurrency`: its own, unless it shares them. */
export function slotsFor(concurrency: number | SharedConcurrency | undefined): SlotPool {
  return typeof concurrency === 'object' ? concurrency.slots : makeSlotPool(concurrency ?? 1);
}

export function millisOption(name: string, input: Duration.Input | undefined, fallback: number, minimum = 1): number {
  if (input === undefined) {
    return fallback;
  }
  const value = toMillis(input);
  if (value === undefined || value < minimum) {
    throw new RangeError(
      `JobWorker: ${name} must be a finite duration of at least ${minimum}ms, got ${Formatter.format(input)}`,
    );
  }
  return value;
}

export function integerOption(name: string, value: number, minimum: number): number {
  if (!Number.isSafeInteger(value) || value < minimum) {
    throw new RangeError(`JobWorker: ${name} must be an integer of at least ${minimum}, got ${value}`);
  }
  return value;
}

function retentionOption(name: string, options: RetentionOptions | undefined): Retention | undefined {
  const retention = toRetention(options);
  const invalid = retention === undefined ? undefined : invalidRetention(name, retention);
  if (invalid !== undefined) {
    throw new RangeError(`JobWorker: ${invalid}`);
  }
  return retention;
}
