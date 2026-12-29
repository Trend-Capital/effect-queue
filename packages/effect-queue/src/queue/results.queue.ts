import { Duration, Effect, Option } from 'effect';
import type { Schema, Scope } from 'effect';
import type { AwaitedJob, JobEnd } from '../backend/contract/results.type.ts';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import {
  AwaitTimeoutError,
  JobCancelledError,
  JobFailedError,
  JobNotFoundError,
  JobRemovedError,
} from '../job/job.error.ts';
import type { DispatchOptions } from '../job/job.type.ts';
import { cancelMethods } from './cancel.queue.ts';
import type { InvalidJobOptionsError } from './invalid-job-options.error.ts';

/** What waiting for a job can end in, next to its result and the typed errors of its definition. */
export type AwaitResultError =
  | JobFailedError
  | JobCancelledError
  | JobRemovedError
  | JobNotFoundError
  | AwaitTimeoutError
  | QueueBackendError
  | Schema.SchemaError;

export type AwaitResultOptions = {
  /** Longest time to wait, after which this fails with `AwaitTimeoutError`. No limit by default. */
  readonly timeout?: Duration.Input | undefined;
};

export type ExecuteOptions = DispatchOptions & {
  /** Longest time to wait for the result. No limit by default. `timeout` is the limit of one attempt of the job. */
  readonly waitTimeout?: Duration.Input | undefined;
  /**
   * Cancels the job when nobody waits for it any more, because the caller was interrupted or `waitTimeout` has passed. Not
   * one that was there before: others may count on it.
   */
  readonly cancelOnInterrupt?: boolean | undefined;
};

export type ResultMethods<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Store = QueueBackend,
> = {
  /**
   * Waits until a job has finished and returns its result, or fails: with the error of its handler if the `error` schema
   * has it, and else with `JobFailedError`, `JobCancelledError`, `JobRemovedError` or `JobNotFoundError`. A job that will be
   * retried has not finished. One that has finished is answered at once, for as long as it is stored.
   *
   * No outcome is missed once this has started, even if the job is deleted as it finishes.
   */
  readonly awaitResult: (
    id: string,
    options?: AwaitResultOptions,
  ) => Effect.Effect<R['Type'], E['Type'] | AwaitResultError, Store | R['DecodingServices'] | E['DecodingServices']>;

  /**
   * `dispatch` and `awaitResult` in one: waits for the result of the job that stands for the dispatch, also if that was
   * there before. There is no gap between the two in which the outcome could be missed.
   */
  readonly execute: (
    payload: P['Type'],
    options?: ExecuteOptions,
  ) => Effect.Effect<
    R['Type'],
    E['Type'] | AwaitResultError | InvalidJobOptionsError,
    Store | P['EncodingServices'] | R['DecodingServices'] | E['DecodingServices']
  >;
};

/** How long an interrupted `execute` waits for the store to take the cancellation. */
const CANCEL_TIMEOUT = Duration.seconds(5);

/** What `ResultMethods` need of their queue. */
type ResultSource<P extends Schema.Constraint, R extends Schema.Constraint, E extends Schema.Constraint, Store> = {
  readonly name: string;
  readonly store: QueueStore<Store>;
  readonly decodeResult: (data: string) => Effect.Effect<R['Type'], Schema.SchemaError, R['DecodingServices']>;
  readonly decodeError: (data: string) => Effect.Effect<Option.Option<E['Type']>, never, E['DecodingServices']>;
  /** Dispatches a job, with a wait for its end. */
  readonly dispatchAwaited: (
    payload: P['Type'],
    options: DispatchOptions,
  ) => Effect.Effect<
    AwaitedJob,
    QueueBackendError | Schema.SchemaError | InvalidJobOptionsError,
    Store | P['EncodingServices'] | Scope.Scope
  >;
};

export function resultMethods<
  P extends Schema.Constraint,
  R extends Schema.Constraint,
  E extends Schema.Constraint,
  Store,
>({
  decodeError,
  decodeResult,
  dispatchAwaited,
  name,
  store,
}: ResultSource<P, R, E, Store>): ResultMethods<P, R, E, Store> {
  const read = (
    id: string,
    end: JobEnd,
  ): Effect.Effect<R['Type'], E['Type'] | AwaitResultError, R['DecodingServices'] | E['DecodingServices']> => {
    const job = `job ${id} on ${name}`;
    switch (end.state) {
      case 'completed':
        return decodeResult(end.result);
      case 'failed':
        return Effect.gen(function* () {
          const typed = end.error === undefined ? Option.none<E['Type']>() : yield* decodeError(end.error);
          return yield* Effect.fail(
            Option.getOrElse(typed, () => new JobFailedError({ message: end.reason, jobId: id })),
          );
        });
      case 'cancelled': {
        const { reason } = end;
        const message = `${job} was cancelled${reason === undefined ? '' : `: ${reason}`}`;
        return Effect.fail(new JobCancelledError({ message, jobId: id, reason }));
      }
      case 'removed':
        return Effect.fail(new JobRemovedError({ message: `${job} was removed before it finished`, jobId: id }));
      case 'not-found':
        return Effect.fail(new JobNotFoundError({ message: `there is no ${job}`, jobId: id }));
    }
  };

  const within = (id: string, end: Effect.Effect<JobEnd, QueueBackendError>, timeout: Duration.Input | undefined) =>
    timeout === undefined
      ? end
      : Effect.timeoutOrElse(end, {
          duration: timeout,
          orElse: () =>
            Effect.fail(
              new AwaitTimeoutError({
                message: `job ${id} on ${name} had not finished after ${Duration.format(Duration.fromInputUnsafe(timeout))}`,
                jobId: id,
              }),
            ),
        });

  return {
    awaitResult: (id, { timeout } = {}) =>
      Effect.flatMap(Effect.service(store), (backend) => within(id, backend.awaitResult(name, id), timeout)).pipe(
        Effect.flatMap((end) => read(id, end)),
      ),

    execute: (payload, { cancelOnInterrupt = false, waitTimeout, ...options } = {}) =>
      Effect.scoped(
        Effect.uninterruptibleMask((restore) =>
          Effect.gen(function* () {
            const dispatch = dispatchAwaited(payload, options);
            // Not interrupted when it is to be cancelled then, or it may be there with nobody knowing.
            const { end, id, isDuplicate } = yield* cancelOnInterrupt ? dispatch : restore(dispatch);
            const outcome = yield* restore(within(id, end, waitTimeout)).pipe(
              Effect.onError(() =>
                cancelOnInterrupt && !isDuplicate
                  ? cancelMethods({ name, store })
                      .cancel(id, { reason: 'nobody waits for its result any more' })
                      .pipe(Effect.timeoutOption(CANCEL_TIMEOUT), Effect.ignore)
                  : Effect.void,
              ),
            );
            return yield* restore(read(id, outcome));
          }),
        ),
      ),
  };
}
