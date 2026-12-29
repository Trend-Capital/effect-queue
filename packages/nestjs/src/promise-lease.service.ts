import { JobWorker } from '@trendcapital/effect-queue';
import type { JobLease, JobQueueGroup, JobState, QueueBackendError, TakeOptions } from '@trendcapital/effect-queue';
import { Effect, Option } from 'effect';
import type { Scope } from 'effect';
import type { AnyJobType, ProcessorJob } from './job-processor.type.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';

/**
 * A job taken by hand, held until it is settled by `complete`, `fail` or `release`, each of which resolves to the state it
 * left the job in. Take it with `await using`, which puts it back if it is not settled by the end of the block. Closing
 * the app does so too. Its `signal` is aborted when the job is taken away, as for a processor.
 */
export type PromiseLease<T extends AnyJobType> = T extends AnyJobType
  ? ProcessorJob<T> &
      AsyncDisposable & {
        readonly complete: (result: T['result']['Type']) => Promise<JobState>;
        /** Does what the rejection of a processor does: retries the job after its backoff, or fails it for good. */
        readonly fail: (error: unknown) => Promise<JobState>;
        /** Puts the job back, at once or after `delay`, without counting the attempt. */
        readonly release: (options?: Parameters<JobLease<never, never>['release']>[0]) => Promise<JobState>;
      }
  : never;

type Lease = JobWorker.GroupJobLease<AnyJobType>;

/** Takes one job of the group, or resolves to undefined if there is none. */
export async function takeJob<T extends AnyJobType, Store>(
  group: JobQueueGroup<T, never, never, Store>,
  options: Omit<TakeOptions, 'backoff'> | undefined,
  runtime: QueueRuntime,
): Promise<PromiseLease<T> | undefined> {
  // It is only a union of the group's own types to the caller. No `AnyJobType` has schemas that need services.
  // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
  const take = JobWorker.takeGroup(group, options) as Effect.Effect<
    Option.Option<Lease>,
    QueueBackendError,
    Scope.Scope
  >;
  const controller = new AbortController();
  let isSettled = false;
  const watch = (lease: Lease) =>
    Effect.gen(function* () {
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          if (!isSettled) {
            controller.abort('released');
          }
        }),
      );
      yield* lease.awaitRevoked.pipe(
        Effect.tap((why) => Effect.sync(() => controller.abort(why))),
        Effect.forkScoped,
      );
      return lease;
    });
  const taken = await runtime.open(
    Effect.flatMap(take, Option.match({ onNone: () => Effect.undefined, onSome: watch })),
  );
  if (taken.value === undefined) {
    await taken.close();
    return undefined;
  }
  const settle = async (settlement: Effect.Effect<JobState, unknown>) => {
    const state = await runtime.run(settlement);
    isSettled = true;
    await taken.close();
    return state;
  };
  const { awaitRevoked: _, complete, fail, log, release, updateProgress, ...job } = taken.value;
  const promised: PromiseLease<AnyJobType> = {
    ...job,
    signal: controller.signal,
    updateProgress: async (progress) => await runtime.run(updateProgress(progress)),
    log: (line) => Effect.runSync(log(line)),
    complete: async (result) => await settle(complete(result)),
    fail: async (error) => await settle(fail(error)),
    release: async (how) => await settle(release(how)),
    [Symbol.asyncDispose]: taken.close,
  };
  return promised as PromiseLease<T>;
}
