import { Cause, Duration, Effect, Option } from 'effect';
import type { Schema } from 'effect';
import { describeAs, describeFailure } from '../job/job-error.util.ts';
import { describeCause } from '../job/job-failure.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RateLimitedError, RetryLaterError, UnrecoverableError, WaitForChildrenError } from '../job/job.error.ts';
import type { JobQueue } from '../queue/job-queue.definition.ts';
import { SandboxError } from './pool.sandbox.ts';
import type { SandboxFailure } from './sandbox-message.type.ts';

/** What is needed of a queue to read the errors of its handler that come from another thread. */
export type ErrorReader<Err extends Schema.Constraint> = Pick<
  JobQueue<Schema.Constraint, Schema.Constraint, Err>,
  'decodeError'
>;

/** What a handler failed with, as data that can be sent to the worker. */
export function packFailure<R>(
  encodeError: (error: unknown) => Effect.Effect<Option.Option<string>, never, R>,
  cause: Cause.Cause<unknown>,
): Effect.Effect<SandboxFailure, never, R> {
  if (Cause.hasInterruptsOnly(cause)) {
    return Effect.succeed({ kind: 'interrupted', message: 'interrupted' });
  }
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  if (error instanceof RetryLaterError || error instanceof RateLimitedError) {
    return Effect.succeed({
      kind: error instanceof RetryLaterError ? 'retryLater' : 'rateLimited',
      message: 'retry later',
      delayMs: toMillis(error.delay) ?? 0,
      reason: error.reason,
      ...(error instanceof RateLimitedError && error.scope !== undefined ? { scope: error.scope } : {}),
    });
  }
  if (error instanceof WaitForChildrenError) {
    const { children, key, message } = error;
    return Effect.succeed({ kind: 'waitForChildren', message, wait: { key, children } });
  }
  const isUnrecoverable = error instanceof UnrecoverableError;
  const failure = isUnrecoverable ? error.cause : error;
  return Effect.map(failure === undefined ? Effect.succeedNone : encodeError(failure), (typed) => ({
    kind: isUnrecoverable ? 'unrecoverable' : 'retryable',
    message: isUnrecoverable ? error.message : describeCause(cause),
    error: Option.getOrUndefined(typed),
    description: describeFailure(cause),
  }));
}

/** Data that the thread could not read or write by its schema. A retry cannot fix that. */
export function packInvalid(what: 'payload' | 'result', cause: Cause.Cause<unknown>): SandboxFailure {
  return {
    kind: 'unrecoverable',
    message: `invalid ${what}: ${describeCause(cause)}`,
    description: describeFailure(cause),
  };
}

/** Fails as the handler did in its thread, so that the worker settles the job like that of an inline handler. */
export function unpackFailure<Err extends Schema.Constraint>(
  queue: ErrorReader<Err>,
  { delayMs, description, error, kind, message, reason, scope, wait }: SandboxFailure,
): Effect.Effect<
  never,
  Err['Type'] | SandboxError | UnrecoverableError | RetryLaterError | RateLimitedError | WaitForChildrenError,
  Err['DecodingServices']
> {
  switch (kind) {
    case 'interrupted':
      return Effect.interrupt;
    case 'retryLater':
      return Effect.fail(new RetryLaterError({ delay: Duration.millis(delayMs ?? 0), reason }));
    case 'rateLimited':
      return Effect.fail(new RateLimitedError({ delay: Duration.millis(delayMs ?? 0), scope, reason }));
    case 'waitForChildren':
      return Effect.fail(new WaitForChildrenError({ message, key: wait?.key ?? '', children: wait?.children ?? [] }));
    default:
      return Effect.flatMap(error === undefined ? Effect.succeedNone : queue.decodeError(error), (typed) =>
        Effect.fail(
          describeAs(
            kind === 'unrecoverable'
              ? new UnrecoverableError({ message, cause: Option.getOrUndefined(typed) })
              : // As the handler failed with it, so that the worker stores it and asks `retryable` as for an inline one.
                Option.getOrElse(typed, () => new SandboxError({ reason: 'failed', message, thrown: description })),
            description,
          ),
        ),
      );
  }
}
