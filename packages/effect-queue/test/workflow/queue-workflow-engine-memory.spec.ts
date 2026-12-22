import { describe, expect, it } from '@effect/vitest';
import { Cause, Clock, Effect, Exit, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { TestClock } from 'effect/testing';
import { Activity, DurableClock, Workflow } from 'effect/workflow';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { timed, wrapBackend } from '../support/worker-test.util.ts';
import { engineLayer, startProcess } from './workflow-test.util.ts';

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

function step(log: Array<string>, name: string) {
  return Activity.make({
    name,
    success: Schema.String,
    execute: Effect.sync(() => {
      log.push(name);
      return name;
    }),
  });
}

/** The backend with its state store failing while `isDown()` holds. Jobs and locks keep working. */
function flakyState(isDown: () => boolean) {
  const guard = <A>(effect: Effect.Effect<A, QueueBackendError>): Effect.Effect<A, QueueBackendError> =>
    Effect.suspend(() => (isDown() ? Effect.fail(new QueueBackendError({ message: 'the store is down' })) : effect));
  return wrapBackend((backend): Partial<QueueBackendShape> => ({
    getState: (queue, group, keys) => guard(backend.getState(queue, group, keys)),
    putState: (queue, group, options) => guard(backend.putState(queue, group, options)),
  }));
}

describe('QueueWorkflowEngine on memory with TestClock', () => {
  // The store clock, the engine's timers and the worker's waits all read the test clock: nothing sleeps for real.
  const layer = MemoryBackend.layer;
  /** Execution ids are hashed with real promises, which the test clock does not drive. */
  const settle = TestClock.withLive(Effect.sleep('2 millis'));

  it.effect(
    'sleeps for hours of test time and wakes at the millisecond it is due',
    () => {
      const log: Array<string> = [];
      let wokeAt = 0;
      const program = Effect.gen(function* () {
        const app = yield* startProcess(
          engineLayer(
            uniqueQueueName('workflow'),
            Order.toLayer(() =>
              Effect.gen(function* () {
                yield* step(log, 'before');
                yield* DurableClock.sleep({ name: 'trial', duration: '6 hours' });
                wokeAt = yield* Clock.currentTimeMillis;
                yield* step(log, 'after');
                return 'done';
              }),
            ),
          ),
        );
        const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
        let result = yield* app.run(Order.poll(executionId));
        for (let i = 0; i < 20 && !(Option.isSome(result) && result.value._tag === 'Complete'); i++) {
          yield* settle;
          yield* TestClock.adjust('30 minutes');
          yield* settle;
          result = yield* app.run(Order.poll(executionId));
        }
        expect(result).toEqual(Option.some(new Workflow.Complete({ exit: Exit.succeed('done') })));
        expect(log).toEqual(['before', 'after']);
        expect(wokeAt).toBe(6 * 60 * 60_000);
      });
      return runTest(layer, program);
    },
    20_000,
  );
});

describe('QueueWorkflowEngine when the store fails', () => {
  function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
    it.live(title, () => runTest(MemoryBackend.layer, body), 20_000);
  }

  test(
    'keeps retrying inside a run, so an outage is not recorded as the workflow failing',
    Effect.gen(function* () {
      const log: Array<string> = [];
      let isDown = false;
      const backend = yield* flakyState(() => isDown);
      const engine = uniqueQueueName('workflow');
      const app = yield* startProcess(
        engineLayer(
          engine,
          Order.toLayer(() =>
            Effect.gen(function* () {
              const first = yield* step(log, 'first');
              // The store goes away between two activities, and comes back a little later.
              isDown = true;
              yield* Effect.sync(() =>
                setTimeout(() => {
                  isDown = false;
                }, 400),
              );
              const second = yield* step(log, 'second');
              return `${first}/${second}`;
            }),
          ),
        ).pipe(Layer.provide(Layer.succeed(QueueBackend, backend))),
      );
      const executionId = yield* app.run(Order.execute({ id: 'a' }, { discard: true }));
      const [waited, result] = yield* timed(
        Effect.gen(function* () {
          const real = yield* QueueBackend;
          for (;;) {
            const [entry] = yield* real.getState(engine, `Order/${executionId}`, ['execution']);
            const stored = JSON.parse(entry?.value ?? '{}') as { readonly result?: { readonly _tag?: string } };
            if (stored.result?._tag === 'Complete') {
              return yield* app.run(Order.poll(executionId));
            }
            yield* Effect.sleep('20 millis');
          }
        }).pipe(Effect.timeout('10 seconds')),
      );
      expect(result).toEqual(Option.some(new Workflow.Complete({ exit: Exit.succeed('first/second') })));
      expect(waited).toBeGreaterThan(300);
      expect(log).toEqual(['first', 'second']);
    }),
  );

  test(
    'tells a caller outside any workflow that the store is down',
    Effect.gen(function* () {
      const backend = yield* flakyState(() => true);
      const app = yield* startProcess(
        engineLayer(
          uniqueQueueName('workflow'),
          Order.toLayer(() => Effect.succeed('done')),
        ).pipe(Layer.provide(Layer.succeed(QueueBackend, backend))),
      );
      const exit = yield* Effect.exit(app.run(Order.execute({ id: 'a' })));
      expect(Exit.isFailure(exit) && Cause.hasDies(exit.cause)).toBe(true);
      expect(Exit.isFailure(exit) ? Cause.squash(exit.cause) : undefined).toBeInstanceOf(QueueBackendError);
      expect(Exit.isFailure(yield* Effect.exit(app.run(Order.poll('anything'))))).toBe(true);
    }),
  );
});
