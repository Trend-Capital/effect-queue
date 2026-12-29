import { Duration, Formatter } from 'effect';
import type { Limiter } from '../backend/queue-backend.service.ts';
import { toMillis } from '../job/job-options.util.ts';
import type { JobWorkerOptions } from './job-worker.type.ts';

export type ResolvedOptions = {
  readonly concurrency: number;
  readonly lockMs: number;
  readonly renewInterval: Duration.Duration;
  readonly stalledInterval: Duration.Duration;
  readonly maxStalledCount: number;
  readonly limiter: Limiter | undefined;
  readonly blockTimeoutMs: number;
  readonly shutdownTimeout: Duration.Duration;
  readonly timeout: Duration.Duration | undefined;
  readonly trace: 'link' | 'parent';
};

/** Validates worker options. Throws a RangeError for a misconfigured worker, before it starts. */
export function resolveOptions<Payload>(options: JobWorkerOptions<Payload>): ResolvedOptions {
  const millis = (name: string, input: Duration.Input | undefined, fallback: number, minimum = 1): number => {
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
  };
  const integer = (name: string, value: number, minimum: number): number => {
    if (!Number.isSafeInteger(value) || value < minimum) {
      throw new RangeError(`JobWorker: ${name} must be an integer of at least ${minimum}, got ${value}`);
    }
    return value;
  };
  const lockMs = millis('lockDuration', options.lockDuration, 30_000);
  const timeoutMs = options.timeout === undefined ? undefined : millis('timeout', options.timeout, 0);
  return {
    concurrency: integer('concurrency', options.concurrency ?? 1, 1),
    lockMs,
    renewInterval: Duration.millis(millis('lockRenewInterval', options.lockRenewInterval, Math.ceil(lockMs / 3))),
    stalledInterval: Duration.millis(millis('stalledInterval', options.stalledInterval, 30_000)),
    maxStalledCount: integer('maxStalledCount', options.maxStalledCount ?? 1, 0),
    limiter:
      options.limiter === undefined
        ? undefined
        : {
            max: integer('limiter.max', options.limiter.max, 1),
            durationMs: millis('limiter.duration', options.limiter.duration, 1_000),
          },
    blockTimeoutMs: millis('blockTimeout', options.blockTimeout, 5_000, 10),
    shutdownTimeout: Duration.millis(millis('shutdownTimeout', options.shutdownTimeout, 30_000, 0)),
    timeout: timeoutMs === undefined ? undefined : Duration.millis(timeoutMs),
    trace: options.trace ?? 'link',
  };
}
