import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Exit, Fiber, Layer, Logger, References, Schema, Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { VERSION } from '../../src/version.util.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';

const HEARTBEAT_MS = 100;
const BEATING: JobWorker.JobWorkerOptions = { blockTimeout: '200 millis', heartbeatInterval: HEARTBEAT_MS };

function makeQueue() {
  return JobQueue.define({ name: uniqueQueueName(), payload: Schema.String, result: Schema.Void });
}

/** `layer` with some methods replaced, for the test's own calls as well. */
function altered(
  layer: Layer.Layer<QueueBackend, unknown>,
  overrides: (backend: QueueBackendShape) => Partial<QueueBackendShape>,
): Layer.Layer<QueueBackend, unknown> {
  return Layer.effect(QueueBackend, wrapBackend(overrides)).pipe(Layer.provide(layer));
}

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`the live workers of a queue on ${name}`, () => {
    it.live('have a worker from its start to its end, also while it is idle or paused', () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const queue = makeQueue();
          const release = yield* Deferred.make<void>();
          const scope = yield* Scope.make();
          const worker = yield* JobWorker.make(queue, () => Deferred.await(release), {
            ...BEATING,
            name: 'mailer',
            concurrency: 3,
          }).pipe(Scope.provide(scope));

          const [listed] = yield* eventually(queue.getWorkers(), (workers) => workers.length === 1);
          expect(listed).toEqual({
            queue: queue.name,
            id: worker.id,
            name: 'mailer',
            host: expect.any(String) as string,
            processId: process.pid,
            version: VERSION,
            status: 'running',
            concurrency: 3,
            active: 0,
            startedAt: expect.any(Number) as number,
            lastSeenAt: expect.any(Number) as number,
          });

          // Longer than a dead one would stay.
          yield* Effect.sleep(HEARTBEAT_MS * 5);
          const [idle] = yield* queue.getWorkers();
          expect(idle?.startedAt).toBe(listed?.startedAt);
          expect(idle?.lastSeenAt).toBeGreaterThan(listed?.lastSeenAt ?? Infinity);

          yield* queue.dispatch('a');
          yield* eventually(queue.getWorkers(), ([now]) => now?.active === 1);
          yield* worker.pause;
          yield* worker.setConcurrency(7);
          yield* eventually(queue.getWorkers(), ([now]) => now?.status === 'paused' && now.concurrency === 7);

          const closing = yield* Effect.forkChild(Scope.close(scope, Exit.void), { startImmediately: true });
          yield* eventually(queue.getWorkers(), ([now]) => now?.status === 'stopping');
          yield* Deferred.succeed(release, undefined);
          yield* Fiber.join(closing);
          yield* eventually(queue.getWorkers(), (workers) => workers.length === 0);
        }),
      ),
    );

    it.live('lose one that died after three heartbeats', () =>
      runTest(
        altered(layer, (backend) => {
          let reports = 0;
          return {
            reportWorker: (...args) => (reports++ === 0 ? backend.reportWorker(...args) : Effect.void),
            forgetWorker: () => Effect.void,
          };
        }),
        Effect.gen(function* () {
          const queue = makeQueue();
          // From before its one report to when it is gone.
          const [tookMs] = yield* timed(
            Effect.andThen(
              Effect.scoped(
                Effect.andThen(
                  JobWorker.make(queue, () => Effect.void, { ...BEATING, heartbeatInterval: '500 millis' }),
                  eventually(queue.getWorkers(), (workers) => workers.length === 1),
                ),
              ),
              eventually(queue.getWorkers(), (workers) => workers.length === 0),
            ),
          );
          expect(tookMs).toBeGreaterThanOrEqual(1_490);
          expect(tookMs).toBeLessThan(5_000);
        }),
      ),
    );
  });
}

type Calls = { reports: number; forgets: number };

/** The memory store with other answers to a worker that says it is alive. */
function withReports(answer: Effect.Effect<void, QueueBackendError>, calls: Calls = { reports: 0, forgets: 0 }) {
  return altered(MemoryBackend.layer, () => ({
    reportWorker: () =>
      Effect.andThen(
        Effect.sync(() => calls.reports++),
        answer,
      ),
    forgetWorker: () =>
      Effect.andThen(
        Effect.sync(() => calls.forgets++),
        answer,
      ),
  }));
}

describe('a worker that says it is alive', () => {
  it.live('tells the store nothing with a heartbeatInterval of false', () => {
    const calls: Calls = { reports: 0, forgets: 0 };
    return runTest(
      withReports(Effect.void, calls),
      Effect.gen(function* () {
        yield* Effect.scoped(
          Effect.andThen(
            JobWorker.make(makeQueue(), () => Effect.void, { ...BEATING, heartbeatInterval: false }),
            Effect.sleep('100 millis'),
          ),
        );
        expect(calls).toEqual({ reports: 0, forgets: 0 });
      }),
    );
  });

  it.live('tells the store as often as it should, whatever number of jobs it runs', () => {
    const calls: Calls = { reports: 0, forgets: 0 };
    return runTest(
      withReports(Effect.void, calls),
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* queue.dispatchMany(Array.from({ length: 500 }, () => ({ payload: 'a' })));
        yield* Effect.scoped(
          Effect.andThen(
            JobWorker.make(queue, () => Effect.void, { ...BEATING, heartbeatInterval: '1 second', concurrency: 10 }),
            eventually(queue.getCounts(), (counts) => counts.completed === 500),
          ),
        );
        expect(calls).toEqual({ reports: 1, forgets: 1 });
      }),
    );
  });

  it.live('warns once per outage, and works on', () => {
    const warnings: Array<unknown> = [];
    const logger = Logger.make(({ logLevel, message }) => {
      if (logLevel === 'Warn') {
        warnings.push(Array.isArray(message) ? message[0] : message);
      }
    });
    return runTest(
      withReports(Effect.fail(new QueueBackendError({ message: 'down' }))),
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.make(queue, () => Effect.void, { ...BEATING, heartbeatInterval: '20 millis' });
        yield* Effect.sleep('150 millis');
        yield* queue.dispatch('a');
        yield* eventually(queue.getCounts(), (counts) => counts.completed === 1);
        expect(warnings).toEqual(['Failed to list the worker as alive']);
      }).pipe(
        Effect.scoped,
        Effect.provide(Logger.layer([logger])),
        Effect.provideService(References.MinimumLogLevel, 'Debug'),
      ),
    );
  });

  it.live('holds up a shutdown for about a second at most if the store is silent', () =>
    runTest(
      withReports(Effect.never),
      Effect.gen(function* () {
        const scope = yield* Scope.make();
        yield* JobWorker.make(makeQueue(), () => Effect.void, BEATING).pipe(Scope.provide(scope));
        yield* Effect.sleep('50 millis');
        const [tookMs] = yield* timed(Scope.close(scope, Exit.void));
        expect(tookMs).toBeLessThan(1_500);
      }),
    ),
  );

  it.live('is not listed again by a report that was under way when it stopped', () =>
    runTest(
      altered(MemoryBackend.layer, (backend) => ({
        // A client that finishes what it was sent, even if nobody waits for it.
        reportWorker: (...args) => Effect.uninterruptible(Effect.delay(backend.reportWorker(...args), '100 millis')),
      })),
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* Effect.scoped(
          Effect.andThen(
            JobWorker.make(queue, () => Effect.void, BEATING),
            Effect.sleep('20 millis'),
          ),
        );
        yield* Effect.sleep('200 millis');
        expect(yield* queue.getWorkers()).toEqual([]);
      }),
    ),
  );
});
