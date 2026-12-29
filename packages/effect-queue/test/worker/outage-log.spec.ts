import { describe, expect, it } from '@effect/vitest';
import { Effect, Logger, References, Schema } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { awaitState, eventually } from '../support/job-test.util.ts';

type Line = {
  readonly level: string;
  readonly message: string;
  readonly annotations: Readonly<Record<string, unknown>>;
};

const makeQueue = () => JobQueue.define({ name: uniqueQueueName('outage'), payload: Schema.String });

/** The backend, whose calls fail while `isDown` says so. */
function unreliable(backend: QueueBackendShape, isDown: (operation: string) => boolean): QueueBackendShape {
  const calls = Object.entries(backend).map(([operation, call]) => [
    operation,
    operation === 'events'
      ? call
      : (...args: ReadonlyArray<never>) =>
          Effect.suspend(() =>
            isDown(operation)
              ? Effect.fail(new QueueBackendError({ message: 'the store is down' }))
              : (call as (...given: ReadonlyArray<never>) => Effect.Effect<unknown, QueueBackendError>)(...args),
          ),
  ]);
  return Object.fromEntries(calls) as QueueBackendShape;
}

describe('what a process logs of an outage', () => {
  function collect() {
    const lines: Array<Line> = [];
    const logger = Logger.make(({ fiber, logLevel, message }) => {
      lines.push({
        level: logLevel,
        message: String(Array.isArray(message) ? message[0] : message),
        annotations: fiber.getRef(References.CurrentLogAnnotations),
      });
    });
    return { lines, layer: Logger.layer([logger]) };
  }

  const FAST = {
    lockRenewInterval: '50 millis',
    stalledInterval: '50 millis',
    heartbeatInterval: '50 millis',
  } as const;

  it.live('is one line as it begins and one when it is over, however many workers there are', () => {
    const { layer: logging, lines } = collect();
    let isDown = false;
    return runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const flaky = unreliable(yield* QueueBackend, () => isDown);
        const queues = Array.from({ length: 5 }, makeQueue);
        const failed = () => lines.filter(({ message }) => /^(Failed|Waiting)/.test(message));
        yield* Effect.gen(function* () {
          yield* Effect.forEach(
            queues,
            (queue) =>
              Effect.gen(function* () {
                yield* JobWorker.make(queue, () => Effect.sleep('10 millis'), { ...FAST, blockTimeout: '100 millis' });
                yield* Effect.forkScoped(JobScheduler.run(queue, { id: 'beat', every: '100 millis', payload: 'beat' }));
              }),
            { discard: true },
          );
          yield* Effect.sleep('300 millis');
          expect(lines.filter(({ level }) => level !== 'Debug')).toEqual([]);

          for (const outages of [1, 2]) {
            isDown = true;
            const before = failed().length;
            yield* eventually(
              Effect.sync(() => failed().length),
              (length) => length > before + 100,
            );
            isDown = false;
            yield* eventually(
              Effect.sync(() => lines.filter(({ message }) => message === 'The store answers again').length),
              (length) => length === outages,
            );
          }
          const told = lines.filter(({ level }) => level !== 'Debug');
          // The first to notice may be a heartbeat, which has nothing worse to say than a warning.
          expect(told.filter(({ level }) => level === 'Error')).toHaveLength(2);
          expect(told.filter(({ level }) => level === 'Warn').length).toBeLessThanOrEqual(10);
          expect(told.filter(({ level }) => level === 'Info')).toHaveLength(2);
          for (const queue of queues) {
            const { id } = yield* queue.dispatch('after');
            yield* awaitState(queue, id, JobState.COMPLETED);
          }
        }).pipe(
          Effect.scoped,
          Effect.provideService(QueueBackend, flaky),
          Effect.provide(logging),
          Effect.provideService(References.MinimumLogLevel, 'Debug'),
        );
      }),
    );
  });

  it.live('is still told apart from one call that never works', () => {
    const { layer: logging, lines } = collect();
    return runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const flaky = unreliable(yield* QueueBackend, (operation) => operation === 'recoverStalled');
        const queue = makeQueue();
        yield* Effect.gen(function* () {
          yield* JobWorker.make(queue, () => Effect.void, { ...FAST, blockTimeout: '50 millis' });
          yield* Effect.sleep('500 millis');
        }).pipe(Effect.scoped, Effect.provideService(QueueBackend, flaky), Effect.provide(logging));
        expect(lines.map(({ message }) => message)).toEqual(['Failed to recover stalled jobs']);
      }),
    );
  });
});
