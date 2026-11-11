import { Effect, Schema } from 'effect';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import type { JobContext } from '../../src/worker/job.worker.ts';

export const Task = Schema.Struct({ kind: Schema.String });
export const TaskResult = Schema.Struct({ pid: Schema.Number, isMainThread: Schema.Boolean });

/** The schemas are what matter to a sandbox; the name is only used by the parent's worker. */
export const SANDBOX_QUEUE = JobQueue.define({ name: 'sandbox-task', payload: Task, result: TaskResult });

/** Behaves according to `kind`, so one entry file can exercise every outcome. */
export function handleTask({ payload, record, updateProgress }: JobContext<typeof Task.Type>) {
  return Effect.gen(function* () {
    const { isMainThread } = yield* Effect.promise(async () => await import('node:worker_threads'));
    switch (payload.kind) {
      case 'fail':
        return yield* Effect.fail(new Error('task failed in the sandbox'));
      case 'unrecoverable':
        return yield* new UnrecoverableError({ message: 'cannot ever work' });
      case 'later':
        // A release does not count as an attempt, so `attempt` stays 1; count claims instead.
        if (record.attemptsStarted === 1) {
          return yield* new RetryLaterError({ delay: '20 millis', reason: 'not yet' });
        }
        break;
      case 'progress':
        yield* updateProgress({ percent: 50 });
        break;
      case 'trace': {
        // Reports the span the handler runs in, to show the trace crosses the thread boundary.
        const span = yield* Effect.currentSpan;
        yield* updateProgress({ traceId: span.traceId });
        break;
      }
      case 'die':
        return yield* Effect.die('defect in the sandbox');
      case 'crash':
        // An uncaught exception outside the handler's fiber kills the thread.
        setTimeout(() => {
          throw new Error('thread crashed');
        }, 0);
        return yield* Effect.never;
    }
    return { pid: process.pid, isMainThread };
  });
}
