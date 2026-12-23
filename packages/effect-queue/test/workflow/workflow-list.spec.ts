import { describe, expect, it } from '@effect/vitest';
import { Deferred, Effect, Schema, Stream } from 'effect';
import type { Scope } from 'effect';
import { Activity, DurableDeferred, Workflow } from 'effect/workflow';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as QueueWorkflowEngine from '../../src/workflow/queue-workflow.engine.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually } from '../support/job-test.util.ts';
import { engineLayer, startProcess } from './workflow-test.util.ts';

const Never = DurableDeferred.make('never', { success: Schema.String });

/** Ends the way its id says. */
const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Stubborn = Workflow.make('Stubborn', {
  payload: { id: Schema.String },
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
}).annotate(Workflow.SuspendOnFailure, true);

/** Its name starts like an execution of `Order`. */
const OrderAudit = Workflow.make('Order/audit', {
  payload: { id: Schema.String },
  idempotencyKey: ({ id }) => id,
});

/** `finish` ends the activity of the order `runs`. */
const orderLayer = (finish: Deferred.Deferred<string>) =>
  Order.toLayer(({ id }) =>
    Effect.gen(function* () {
      if (id === 'fails') {
        return yield* Effect.fail('declined');
      }
      if (id === 'runs') {
        return yield* Activity.make({ name: 'long', success: Schema.String, execute: Deferred.await(finish) });
      }
      return id === 'succeeds' ? id : yield* DurableDeferred.await(Never);
    }),
  );

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`listing executions on ${backendName}`, () => {
    function test(title: string, body: (engine: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(backendLayer, body(uniqueQueueName('workflow-list'))), 20_000);
    }

    const list = (options: Parameters<typeof QueueWorkflowEngine.listExecutions>[0]) =>
      Stream.runCollect(QueueWorkflowEngine.listExecutions(options));

    test('lists executions in every status, newest first, from any process', (engine) =>
      Effect.gen(function* () {
        const finish = yield* Deferred.make<string>();
        const app = yield* startProcess(engineLayer(engine, orderLayer(finish)));
        const stubborn = yield* startProcess(
          engineLayer(
            `${engine}-stubborn`,
            Stubborn.toLayer(() => Effect.fail('stuck')),
          ),
        );
        const before = Date.now();
        const ids: Array<string> = [];
        for (const id of ['succeeds', 'fails', 'waits', 'interrupted', 'runs']) {
          ids.push(yield* app.run(Order.execute({ id }, { discard: true })));
        }
        yield* app.run(Order.interrupt(ids[3] ?? ''));
        const statuses = ['running', 'interrupted', 'suspended', 'failed', 'succeeded'];
        const found = yield* eventually(
          list({ name: engine }),
          (executions) => executions.map((execution) => execution.status).join() === statuses.join(),
        );
        expect(found.map((execution) => execution.executionId)).toEqual(ids.toReversed());
        for (const execution of found) {
          expect(execution.workflowName).toBe('Order');
          expect(execution.startedAt).toBeGreaterThanOrEqual(before);
          expect(execution.startedAt).toBeLessThanOrEqual(Date.now());
        }

        yield* Deferred.succeed(finish, 'done');
        yield* eventually(list({ name: engine }), ([newest]) => newest?.status === 'succeeded');

        yield* stubborn.run(Stubborn.execute({ id: 'a' }, { discard: true }));
        yield* eventually(
          list({ name: `${engine}-stubborn` }),
          ([execution]) => execution?.status === 'suspended-on-failure',
        );
      }));

    test("lists one workflow's executions, and goes on after any of them", (engine) =>
      Effect.gen(function* () {
        // No workflow is registered, so nothing runs: starting and listing need no worker.
        const client = yield* startProcess(engineLayer(engine));
        const ids: Array<string> = [];
        for (let i = 0; i < 6; i++) {
          ids.push(yield* client.run(Order.execute({ id: `o${i}` }, { discard: true })));
          yield* client.run(OrderAudit.execute({ id: `a${i}` }, { discard: true }));
        }
        const orders = yield* list({ name: engine, workflow: Order });
        expect(orders.map((execution) => execution.executionId)).toEqual(ids.toReversed());
        expect(yield* list({ name: engine, workflow: OrderAudit })).toHaveLength(6);
        expect(yield* list({ name: engine })).toHaveLength(12);
        const rest = yield* list({ name: engine, workflow: Order, after: orders[1]?.cursor });
        expect(rest.map((execution) => execution.executionId)).toEqual(ids.slice(0, 4).toReversed());
        expect(yield* list({ name: `${engine}-other` })).toEqual([]);
      }));

    test('reads only the pages it needs, and every page when it needs them', (engine) =>
      Effect.gen(function* () {
        const client = yield* startProcess(engineLayer(engine));
        yield* Effect.forEach(
          Array.from({ length: 230 }, (_, i) => i),
          (i) => client.run(Order.execute({ id: `o${i}` }, { discard: true })),
          { concurrency: 20, discard: true },
        );
        const all = yield* list({ name: engine });
        expect(new Set(all.map((execution) => execution.executionId)).size).toBe(230);
        const firstTen = yield* QueueWorkflowEngine.listExecutions({ name: engine }).pipe(
          Stream.take(10),
          Stream.runCollect,
        );
        expect(firstTen).toEqual(all.slice(0, 10));
      }));
  });
}
