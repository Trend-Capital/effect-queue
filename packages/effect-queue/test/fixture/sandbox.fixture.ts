import { Effect, References, Schema } from 'effect';
import ChildProcess from 'node:child_process';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as QueueStore from '../../src/backend/queue-store.definition.ts';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import { RateLimitedError, RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import { StoreLink } from '../../src/link/store-link.service.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import type { JobContext } from '../../src/worker/job.worker.ts';

/** Data whose stored form differs from its type, to show it is decoded again on the far side of the boundary. */
export const TaskData = Schema.Struct({
  at: Schema.Date,
  tags: Schema.Array(Schema.String),
  nested: Schema.Struct({ count: Schema.Number, note: Schema.NullOr(Schema.String) }),
});

export const Task = Schema.Struct({
  kind: Schema.String,
  data: Schema.optional(TaskData),
  sleepMs: Schema.optional(Schema.Number),
});

export const TaskResult = Schema.Struct({
  pid: Schema.Number,
  isMainThread: Schema.Boolean,
  threadId: Schema.Number,
  startedAt: Schema.Number,
  finishedAt: Schema.Number,
  echo: Schema.optional(TaskData),
  /** Whether the handler saw `data.at` as a Date, not as its stored string. */
  isDateDecoded: Schema.optional(Schema.Boolean),
  greeting: Schema.optional(Schema.String),
  /** How many `cleanup` tasks this sandbox has cleaned up after. */
  cleanups: Schema.optional(Schema.Number),
});

/** A failure whose stored form differs from its type. */
export class RejectedError extends Schema.TaggedError<RejectedError>()('RejectedError', { at: Schema.Date }) {}

/** The environment variable the `env` task reads back. */
export const GREETING_VARIABLE = 'EQ_SANDBOX_GREETING';

/** The schemas are what matter to a sandbox; the name is only used by the parent's worker. */
export const SANDBOX_QUEUE = JobQueue.define({
  name: 'sandbox-task',
  payload: Task,
  result: TaskResult,
  error: RejectedError,
});

/** Where the `remote-child` task has its child, on the queue of this name with `-there` after it. */
export const FarStore = QueueStore.named('far');

let cleanups = 0;
/** What `hoard` tasks never let go of. */
const hoard: Array<unknown> = [];

/** Behaves according to `kind`, so one entry file can exercise every outcome. */
export function handleTask({ attempt, id, log, payload, queue, record, updateProgress }: JobContext<typeof Task.Type>) {
  if (payload.kind === 'throw') {
    // Thrown before any Effect exists, as plain code at the top of a handler would.
    throw new Error('thrown before the effect');
  }
  return Effect.gen(function* () {
    const { isMainThread, threadId } = yield* Effect.promise(async () => await import('node:worker_threads'));
    const startedAt = Date.now();
    const result = () => ({ pid: process.pid, isMainThread, threadId, startedAt, finishedAt: Date.now(), cleanups });
    switch (payload.kind) {
      case 'log-and-fail':
        for (let step = 1; step <= 5; step++) {
          yield* log(`step ${step}`);
        }
        yield* Effect.logWarning('captured');
        return yield* Effect.fail(new TypeError('failed after logging', { cause: new Error('the cause') }));
      case 'log-many':
        for (let step = 1; step <= 5_000; step++) {
          yield* log(`${step} ${'x'.repeat(5_000)}`);
        }
        break;
      case 'fail':
        return yield* Effect.fail(new Error('task failed in the sandbox'));
      case 'rejected':
        return yield* new RejectedError({ at: new Date(5) });
      case 'rejected-for-good':
        return yield* new UnrecoverableError({ message: 'no use', cause: new RejectedError({ at: new Date(6) }) });
      case 'unrecoverable':
        return yield* new UnrecoverableError({ message: 'cannot ever work' });
      case 'later':
        // A release does not count as an attempt, so `attempt` stays 1; count claims instead.
        if (record.attemptsStarted === 1) {
          return yield* new RetryLaterError({ delay: '20 millis', reason: 'not yet' });
        }
        break;
      case 'later-long':
        if (record.attemptsStarted === 1) {
          return yield* new RetryLaterError({ delay: '400 millis', reason: 'rate limited by the provider' });
        }
        break;
      case 'rate-limited':
        if (record.attemptsStarted === 1) {
          return yield* new RateLimitedError({ delay: '300 millis', reason: 'status 429' });
        }
        break;
      case 'lane-limited':
        if (record.attemptsStarted === 1) {
          return yield* new RateLimitedError({ delay: '300 millis', scope: 'lane' });
        }
        break;
      case 'fail-then-later':
        if (record.attemptsStarted === 1) {
          return yield* Effect.fail(new Error('task failed in the sandbox'));
        }
        return yield* new RetryLaterError({ delay: '1 minute' });
      case 'children': {
        // Its queue goes by another name in the worker than here.
        const own = JobQueue.define({ name: queue, payload: Task, result: TaskResult, error: RejectedError });
        const child = JobFlow.job(own, { kind: 'ok' }, { options: { jobId: `${id}-child` } });
        yield* JobFlow.runChildren({ id, queue, record }, 'one', [child], { mode: 'discard' });
        return { ...result(), greeting: `waited ${record.waits?.length} time(s), attempt ${attempt}` };
      }
      case 'remote-child': {
        const { name } = SANDBOX_QUEUE;
        const there = JobQueue.define({ name: `${name}-there`, payload: Task, result: TaskResult, store: FarStore });
        const child = JobFlow.job(there, { kind: 'ok' }, { options: { jobId: `${id}-child` } });
        yield* JobFlow.runChildren({ id, queue, record }, 'one', [child], { mode: 'discard' }).pipe(
          Effect.provide(StoreLink.layerDispatchOnly([QueueBackend, FarStore])),
        );
        return { ...result(), greeting: `waited ${record.waits?.length} time(s)` };
      }
      case 'interrupt':
        if (record.attemptsStarted === 1) {
          return yield* Effect.interrupt;
        }
        break;
      case 'progress':
        yield* updateProgress({ percent: 50 });
        break;
      case 'progress-many':
        for (let step = 1; step <= 5; step++) {
          yield* updateProgress({ step });
        }
        break;
      case 'progress-refused': {
        const error = yield* Effect.flip(updateProgress('too late'));
        return { ...result(), greeting: `${error._tag}: ${error.message}` };
      }
      case 'annotations': {
        const annotations = yield* References.CurrentLogAnnotations;
        return { ...result(), greeting: JSON.stringify(annotations) };
      }
      case 'trace': {
        // Reports the span the handler runs in, to show the trace crosses the thread boundary.
        const span = yield* Effect.currentSpan;
        yield* updateProgress({ traceId: span.traceId });
        break;
      }
      case 'echo':
        return { ...result(), echo: payload.data, isDateDecoded: payload.data?.at instanceof Date };
      case 'env':
        return { ...result(), greeting: process.env[GREETING_VARIABLE] ?? '' };
      case 'bad-result':
        return { pid: 'not a number' } as never;
      case 'slow':
        yield* Effect.sleep(payload.sleepMs ?? 300);
        break;
      case 'hang':
        // Says where it runs, then never finishes.
        yield* updateProgress({ pid: process.pid, threadId });
        return yield* Effect.never;
      case 'spin':
        // Says where it runs, then never yields again. The sleep lets the progress leave the thread first.
        yield* updateProgress({ pid: process.pid, threadId });
        yield* Effect.sleep('20 millis');
        for (;;) {
          // Busy for ever.
        }
      case 'cleanup':
        // Hangs, and takes a while to clean up when it is interrupted.
        yield* updateProgress({ pid: process.pid, threadId });
        return yield* Effect.onInterrupt(Effect.never, () =>
          Effect.andThen(
            Effect.sleep(payload.sleepMs ?? 300),
            Effect.sync(() => {
              cleanups++;
            }),
          ),
        );
      case 'exit-clean':
        return process.exit(0);
      case 'exit-error':
        return process.exit(1);
      case 'exit-once':
        if (record.attemptsStarted === 1) {
          process.exit(1);
        }
        break;
      case 'die':
        return yield* Effect.die('defect in the sandbox');
      case 'reject':
        // As a promise that nobody waits for.
        setTimeout(() => {
          // oxlint-disable-next-line typescript/no-floating-promises -- That is the crash.
          Promise.reject(new Error('nobody caught this'));
        }, 0);
        return yield* Effect.never;
      case 'segfault':
        // Only for a process: it would end the threads next to it as well.
        process.kill(process.pid, 'SIGSEGV');
        return yield* Effect.never;
      case 'out-of-memory':
        for (;;) {
          hoard.push(Array.from({ length: 10_000 }, (_, i) => ({ i })));
        }
      case 'hoard':
        hoard.push(Array.from({ length: 300_000 }, (_, i) => ({ i })));
        break;
      case 'native':
        // Busy outside JavaScript, where a thread cannot be ended.
        yield* updateProgress({ pid: process.pid, threadId });
        ChildProcess.execSync('sleep 3');
        break;
      case 'crash':
        // An uncaught exception outside the handler's fiber kills the thread.
        setTimeout(() => {
          throw new Error('thread crashed');
        }, 0);
        return yield* Effect.never;
    }
    return result();
  });
}
