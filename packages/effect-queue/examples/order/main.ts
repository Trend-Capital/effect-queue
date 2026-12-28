// A durable workflow on Redis: an order that charges, waits, is packed by someone else, ships, and
// sends its email as a job on another queue.
//
//   bun run services:up
//   bun packages/effect-queue/examples/order/main.ts
//
// Stop it with Ctrl-C while the order waits and start it again: the order carries on where it was.
import { BunRedis, BunRuntime } from '@effect/platform-bun';
import { Effect, Layer, Option, Schedule } from 'effect';
import { DurableDeferred } from 'effect/workflow';
import { JobWorker } from '../../src/index.ts';
import { RedisBackend } from '../../src/redis.ts';
import { QueueWorkflowEngine } from '../../src/workflow.ts';
import { EmailQueue, sendEmail } from '../email/email.queue.ts';
import { OrderWorkflow, OrderWorkflowLive, Packed } from './order.workflow.ts';

const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';

// Swap RedisBackend for PostgresBackend, or for MemoryBackend.layer in tests: the workflow does not change.
const Backend = RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL })));

// The engine, the workflows this process runs, and a worker for the emails they send. A process that only starts or signals workflows provides the
// engine alone.
const Workflows = OrderWorkflowLive.pipe(
  Layer.merge(JobWorker.layer(EmailQueue, sendEmail)),
  Layer.provideMerge(QueueWorkflowEngine.layer()),
  Layer.provide(Backend),
);

const program = Effect.gen(function* () {
  const order = { orderId: process.argv[2] ?? 'order-1', email: 'ada@example.com', amount: 120 };

  // Starts the order (or finds it already started) and returns at once.
  const executionId = yield* OrderWorkflow.execute(order, { discard: true });
  yield* Effect.log(`Order ${order.orderId} is execution ${executionId}`);

  // Wait until it is suspended on the warehouse, then pack it. In a real app this is another service, holding
  // only the token.
  yield* OrderWorkflow.poll(executionId).pipe(
    Effect.repeat({
      schedule: Schedule.spaced('200 millis'),
      until: (result) => Option.isSome(result),
    }),
  );
  yield* Effect.sleep('3 seconds');
  const token = DurableDeferred.tokenFromExecutionId(Packed, { workflow: OrderWorkflow, executionId });
  yield* DurableDeferred.succeed(Packed, { token, value: { weightGrams: 450 } });
  yield* Effect.log('Packed');

  // Without `discard`, execute waits for the result. The order is the same execution, so nothing runs twice.
  const { trackingCode } = yield* OrderWorkflow.execute(order);
  yield* Effect.log(`Shipped: ${trackingCode}`);
});

program.pipe(Effect.provide(Workflows), Effect.scoped, BunRuntime.runMain);
