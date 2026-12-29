import { describe, expect, it } from '@effect/vitest';
import { Effect, Exit, Layer, Schema } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import { readFileSync } from 'node:fs';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { newJob, OPTIONS as JOB_OPTIONS } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, NO_JOBS } from '../support/job-test.util.ts';
import { awaitResult, countsOf, engineLayer, startProcess } from './workflow-test.util.ts';

// What the engine of 7e11945 stored for the workflows below, each stopped in the middle. Every later version has to go
// on with it, so the fixture is not to be made again with later code.

type Fixture = {
  readonly groups: Record<string, Record<string, string>>;
  readonly timers: ReadonlyArray<{ readonly id: string; readonly data: string }>;
};

const OPTIONS = {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }: { readonly id: string }) => id,
};
const Order = Workflow.make('Order', OPTIONS);
const Shipment = Workflow.make('Shipment', OPTIONS);
const Approved = DurableDeferred.make('approved', { success: Schema.String });

const step = (name: string) =>
  Activity.make({ name, success: Schema.String, execute: Effect.succeed(`${name} by this version`) });

const sleep = (name: string) => DurableClock.sleep({ name, duration: '1 second', inMemoryThreshold: 0 });

const WORKFLOWS = Layer.mergeAll(
  Order.toLayer(({ id }) =>
    Effect.gen(function* () {
      const reserved = yield* step('reserve').pipe(
        Workflow.withCompensation(() => Effect.andThen(sleep('before release'), Effect.asVoid(step('release')))),
      );
      const [, approved, shipped] = yield* Effect.all(
        [sleep('pause'), DurableDeferred.await(Approved), Shipment.execute({ id })],
        { concurrency: 'unbounded' },
      );
      return [reserved, approved, shipped, yield* step('bill')].join(', ');
    }),
  ),
  Shipment.toLayer(() =>
    Effect.gen(function* () {
      const label = yield* step('label');
      return `${label} for ${yield* DurableDeferred.await(Approved)}`;
    }),
  ),
);

const restore = (engine: string) =>
  Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const file = readFileSync(new URL('../fixture/workflow-7e11945.fixture.json', import.meta.url), 'utf8');
    const { groups, timers } = JSON.parse(file) as Fixture;
    for (const [group, entries] of Object.entries(groups)) {
      yield* backend.putState(engine, group, {
        writes: Object.entries(entries).map(([key, value]) => ({ key, value })),
      });
    }
    yield* backend.add(
      engine,
      timers.map(({ data, id }) =>
        newJob(id, { data, delayMs: 500, options: { ...JOB_OPTIONS, removeOnComplete: true } }),
      ),
    );
  });

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`workflows that 7e11945 left on ${backendName}`, () => {
    it.live('go on where they were', () => {
      const engine = uniqueQueueName('upgrade');
      return runTest(
        backendLayer,
        Effect.gen(function* () {
          yield* restore(engine);
          const app = yield* startProcess(engineLayer(engine, WORKFLOWS));
          const resultOf = (id: string) =>
            Effect.flatMap(Order.executionId({ id }), (executionId) =>
              Effect.map(awaitResult(app.run(Order.poll(executionId)), 'Complete'), (result) =>
                result._tag === 'Complete' ? result.exit : undefined,
              ),
            );

          for (const workflow of [Order, Shipment]) {
            const executionId = yield* workflow.executionId({ id: 'waits' });
            yield* app.run(
              DurableDeferred.succeed(Approved, {
                token: DurableDeferred.tokenFromExecutionId(Approved, { workflow, executionId }),
                value: 'Ada',
              }),
            );
          }

          expect(yield* resultOf('waits')).toEqual(
            Exit.succeed('reserve by 7e11945, Ada, label by 7e11945 for Ada, bill by this version'),
          );
          // It was waiting inside its compensation, which has to end and must not be followed by the next step. The old
          // version did not note what the interrupt kept from the workflow, so the child's interruption is what it fails with.
          expect(JSON.stringify(yield* resultOf('interrupted'))).toContain('was interrupted');
          const backend = yield* QueueBackend;
          const executionId = yield* Order.executionId({ id: 'interrupted' });
          const [release, bill] = yield* backend.getState(engine, `Order/${executionId}`, [
            'activity/release/1',
            'activity/bill/1',
          ]);
          expect(release?.value).toContain('release by this version');
          expect(bill).toBeUndefined();
          expect(yield* eventually(countsOf(engine), (counts) => counts.active + counts.delayed === 0)).toEqual(
            NO_JOBS,
          );
        }),
      );
    });
  });
}
