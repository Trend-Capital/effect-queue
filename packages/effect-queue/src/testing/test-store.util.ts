import { Clock, Context, Effect, Layer } from 'effect';
import type { Latch, Scope } from 'effect';
import { flattenChildren, flattenFlow } from '../backend/backend.util.ts';
import type { FlowEntry } from '../backend/backend.util.ts';
import { isEnd } from '../backend/counts.util.ts';
import { DEFAULT_STORE, isReporterQueue, isStandInQueue } from '../backend/link.util.ts';
import * as MemoryBackend from '../backend/memory.backend.ts';
import { MemoryQueueObserver, toRecord } from '../backend/memory/internal.memory.ts';
import type { MemoryQueue, StoredJob } from '../backend/memory/internal.memory.ts';
import { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { ClaimResult, NewFlow, NewJob, QueueBackendShape } from '../backend/queue-backend.service.ts';
import type { PreparedFlow } from '../flow/prepared-flow.util.ts';
import type { JobRecord, JobReference } from '../job/job.type.ts';
import { readStandIn } from '../link/stand-in.util.ts';

/** How long after a failed claim its worker may still be waiting to try again. */
const CLAIM_RETRY_MS = 60_000;
/** How long after a job was to be cancelled its worker may still find out. */
const CANCEL_CHECK_MS = 10_000;
/** How long after its lock lapsed a stalled sweep may still leave a job alone. */
const SWEEP_MS = 2 * 3_600_000;

/** What the store can be asked for. */
export type StoreOperation = {
  readonly [Name in keyof QueueBackendShape]: QueueBackendShape[Name] extends (
    ...args: ReadonlyArray<never>
  ) => Effect.Effect<unknown, unknown, unknown>
    ? Name
    : never;
}[keyof QueueBackendShape];

export type FailureOptions = {
  /** How many of the next calls fail. Defaults to 1. */
  readonly times?: number | undefined;
  /** The store does what it is asked for, and only its answer is lost: the caller cannot tell this from a call that failed. */
  readonly isAnswerLost?: boolean | undefined;
};

/** Which calls to the stores of a test fail. */
export type Failures = {
  isDown: boolean;
  readonly planned: Array<{ readonly operation: string; left: number; readonly isAnswerLost: boolean }>;
};

/** Lets the workers know that some job is to be cancelled, so that they need not ask for it every second. */
export type CancelSignal = { count: number; readonly latch: Latch.Latch };

export type RecordedDispatch = {
  readonly queue: string;
  readonly job: NewJob;
  /** The job that stands for it. */
  readonly id: string;
  readonly isDuplicate: boolean;
  readonly dispatchedAt: number;
  readonly parent: JobReference | undefined;
};

export type RecordedEnd = { readonly queue: string; readonly record: JobRecord };

/** Needed by a store, and shared by all the stores of a test. */
type TestStoreOptions = {
  readonly cancelSignal: CancelSignal;
  readonly failures: Failures;
  readonly dispatches: Array<RecordedDispatch & { readonly store: string }>;
  readonly ends: Array<RecordedEnd & { readonly store: string }>;
};

export type TestStore = Effect.Success<ReturnType<typeof makeTestStore>>;

/** A memory backend that writes down what is dispatched to it and how its jobs end, and fails when it is told to. */
export function makeTestStore(store: string, { cancelSignal, dispatches, ends, failures }: TestStoreOptions) {
  return Effect.gen(function* () {
    const queues = new Map<string, MemoryQueue>();
    /** How many waiters each queue has: each is a worker that has nothing to do. */
    const waiters = new Map<string, number>();
    const rateLimitedUntil = new Map<string, number>();
    const claimFailedAt = new Map<string, number>();
    /** When each running job was seen to be cancelled, by its lock. */
    const cancelledSince = new Map<string, number>();
    /** When the lock of each job was to lapse when it was first seen without a handler. */
    const lostSince = new Map<string, number>();
    let starts = 0;

    const observe = (state: MemoryQueue): void => {
      queues.set(state.name, state);
      state.listeners.add(({ jobId = '', type }) => {
        const job = state.jobs.get(jobId);
        if (isEnd(type) && job !== undefined) {
          ends.push({ store, queue: state.name, record: toRecord(job) });
        }
      });
    };
    const memory = Context.get(
      yield* Effect.provideService(Layer.build(Layer.fresh(MemoryBackend.layer)), MemoryQueueObserver, observe),
      QueueBackend,
    );

    const note = (dispatch: Omit<RecordedDispatch, 'dispatchedAt'>, ofStore = store) =>
      Effect.map(Clock.currentTimeMillis, (dispatchedAt) => {
        dispatches.push({ ...dispatch, store: ofStore, dispatchedAt });
      });
    const noteDispatch = (queue: string, job: NewJob, id: string, isDuplicate: boolean) =>
      note({ queue, job, id, isDuplicate, parent: undefined });
    /** A child for another store, with those below it: what the program dispatched, and not how `StoreLink` takes it there. */
    const noteRemote = (
      { children, job, queue, store: childStore = DEFAULT_STORE }: PreparedFlow,
      parent: JobReference | undefined,
    ): Effect.Effect<void> =>
      Effect.andThen(
        note({ queue, job, id: job.id, isDuplicate: false, parent }, childStore),
        Effect.forEach(children, (child) => noteRemote(child, { queue, id: job.id }), { discard: true }),
      );
    const noteEntries = (entries: ReadonlyArray<FlowEntry>) =>
      Effect.forEach(
        entries,
        ({ job, parent: above, queue }) => {
          const parent = above && { queue: above.queue, id: above.id };
          return isStandInQueue(queue)
            ? noteRemote(readStandIn(job.data), parent)
            : note({ queue, job, id: job.id, isDuplicate: false, parent });
        },
        { discard: true },
      );
    /** Nothing of a flow whose root is there already is added. */
    const noteFlow = (flow: NewFlow, isDuplicate: boolean) =>
      isReporterQueue(flow.queue)
        ? Effect.void // a child that was noted when its flow was dispatched
        : isDuplicate
          ? noteDispatch(flow.queue, flow.job, flow.job.id, true)
          : noteEntries(flattenFlow(flow));

    const noteClaim = (queue: string, result: ClaimResult) =>
      Effect.map(Clock.currentTimeMillis, (now) => {
        claimFailedAt.delete(queue);
        rateLimitedUntil.delete(queue);
        if (result._tag === 'RateLimited') {
          rateLimitedUntil.set(queue, now + result.retryInMs);
        }
        if (result._tag === 'Claimed') {
          starts += result.jobs.length;
        }
      });

    /** For every worker, as any may run the job. */
    const signalCancel = Effect.sync(() => {
      cancelSignal.count += 1;
      cancelSignal.latch.openUnsafe();
      cancelSignal.latch.closeUnsafe();
    });

    const observed: QueueBackendShape = {
      ...memory,
      cancel: (queue, id, options) => Effect.tap(memory.cancel(queue, id, options), signalCancel),
      cancelByDeduplication: (queue, key, options) =>
        Effect.tap(memory.cancelByDeduplication(queue, key, options), signalCancel),
      add: (queue, jobs) =>
        Effect.tap(memory.add(queue, jobs), (results) =>
          Effect.forEach(jobs, (job, i) =>
            noteDispatch(queue, job, results[i]?.id ?? job.id, results[i]?.isDuplicate ?? true),
          ),
        ),
      addAwaited: (queue, job) =>
        Effect.tap(memory.addAwaited(queue, job), ({ id, isDuplicate }) => noteDispatch(queue, job, id, isDuplicate)),
      addFlow: (flow) =>
        Effect.tap(memory.addFlow(flow), ({ _tag }) =>
          _tag === 'Conflict' ? Effect.void : noteFlow(flow, _tag === 'Duplicate'),
        ),
      addFlows: (flows) =>
        Effect.tap(memory.addFlows(flows), (result) =>
          result._tag === 'Conflict'
            ? Effect.void
            : Effect.forEach(flows, (flow, i) => noteFlow(flow, result.isDuplicate[i] ?? false)),
        ),
      suspend: (queue, options) =>
        Effect.suspend(() => {
          const { children, id, key } = options;
          const hasWaited =
            queues
              .get(queue)
              ?.jobs.get(id)
              ?.waits?.some((wait) => wait.key === key) ?? false;
          return Effect.tap(memory.suspend(queue, options), ({ _tag }) =>
            hasWaited || _tag === 'Conflict' ? Effect.void : noteEntries(flattenChildren({ queue, id }, children, 0)),
          );
        }),
      claim: (queue, options) => Effect.tap(memory.claim(queue, options), (result) => noteClaim(queue, result)),
      waiter: (queue) =>
        Effect.acquireRelease(
          Effect.tap(memory.waiter(queue), () => Effect.sync(() => waiters.set(queue, (waiters.get(queue) ?? 0) + 1))),
          () => Effect.sync(() => waiters.set(queue, (waiters.get(queue) ?? 1) - 1)),
        ),
    };

    /** Whether a call is to fail, and if so whether only its answer is lost. */
    const nextFailure = (operation: string): 'failed' | 'answer-lost' | undefined => {
      const planned = failures.planned.find((failure) => failure.operation === operation && failure.left > 0);
      if (planned !== undefined) {
        planned.left -= 1;
        return planned.isAnswerLost ? 'answer-lost' : 'failed';
      }
      return failures.isDown ? 'failed' : undefined;
    };
    const failable = <A, E, R>(operation: string, queue: unknown, call: Effect.Effect<A, E, R>) =>
      Effect.suspend(() => {
        const failure = nextFailure(operation);
        if (failure === undefined) {
          return call;
        }
        const fail = Effect.gen(function* () {
          if ((operation === 'claim' || operation === 'waiter') && typeof queue === 'string') {
            claimFailedAt.set(queue, yield* Clock.currentTimeMillis);
          }
          if (operation === 'getCancelRequests') {
            yield* signalCancel;
          }
          return yield* new QueueBackendError({ message: `TestQueue: ${operation} was made to fail` });
        });
        return failure === 'failed' ? fail : Effect.andThen(call, fail);
      });
    const backend = Object.fromEntries(
      Object.entries(observed).map(([operation, member]: [string, unknown]) => [
        operation,
        typeof member === 'function'
          ? (...args: ReadonlyArray<unknown>) => {
              const result: unknown = Reflect.apply(member, undefined, args);
              return Effect.isEffect(result) ? failable(operation, args[0], result) : result;
            }
          : member,
      ]),
    ) as QueueBackendShape;

    const hasIdleWorker = (state: MemoryQueue) => (waiters.get(state.name) ?? 0) > 0;
    const isOpen = (state: MemoryQueue) => !state.isPaused && hasIdleWorker(state);

    /** The active jobs that no handler runs for, by the token of their lock, unless somebody else keeps the lock. */
    const lostJobs = (state: MemoryQueue, runningTokens: ReadonlySet<string>): ReadonlyArray<StoredJob> =>
      hasIdleWorker(state)
        ? [...state.active].flatMap((id) => {
            const job = state.jobs.get(id);
            const token = job?.lockToken;
            if (job === undefined || token === undefined || runningTokens.has(token)) {
              return [];
            }
            const since = lostSince.get(token) ?? job.lockExpiresAt;
            lostSince.set(token, since);
            return since === job.lockExpiresAt ? [job] : [];
          })
        : [];

    /** Whether a worker is about to find out that one of its jobs is to be cancelled. */
    const isCancelling = (state: MemoryQueue, now: number, runningTokens: ReadonlySet<string>): boolean =>
      [...state.active].some((id) => {
        const job = state.jobs.get(id);
        const token = job?.lockToken;
        if (job?.cancelReason === undefined || token === undefined || !runningTokens.has(token)) {
          return false;
        }
        const since = cancelledSince.get(token) ?? now;
        cancelledSince.set(token, since);
        return now - since < CANCEL_CHECK_MS;
      });

    return {
      backend,
      queues: queues as ReadonlyMap<string, MemoryQueue>,
      /** How many jobs were claimed. */
      starts: () => starts,

      /** The next times at which something is due that a worker will see to. */
      dueTimes: (now: number, runningTokens: ReadonlySet<string>): ReadonlyArray<number> =>
        [...queues.values()].flatMap((state) => {
          const limitedUntil = rateLimitedUntil.get(state.name) ?? 0;
          const isLimited = limitedUntil > now;
          const hasReady = state.ready.length > 0;
          return [
            ...(isLimited && !state.isPaused && (hasReady || state.delayed.length > 0) ? [limitedUntil] : []),
            ...(isOpen(state) && !isLimited ? state.delayed.slice(0, 1).map((job) => job.processAt ?? 0) : []),
            ...lostJobs(state, runningTokens).map((job) => job.lockExpiresAt),
          ].filter((at) => at > now);
        }),

      /** Whether a worker will do something before long, although nothing says when. */
      isRetrying: (now: number, runningTokens: ReadonlySet<string>): boolean =>
        [...queues.values()].some((state) => {
          const failedAt = claimFailedAt.get(state.name) ?? -Infinity;
          const hasWork = !state.isPaused && state.ready.length + state.delayed.length > 0;
          return (
            (hasWork && now - failedAt < CLAIM_RETRY_MS) ||
            isCancelling(state, now, runningTokens) ||
            lostJobs(state, runningTokens).some((job) => now - job.lockExpiresAt < SWEEP_MS)
          );
        }),
    };
  }) satisfies Effect.Effect<unknown, never, Scope.Scope>;
}
