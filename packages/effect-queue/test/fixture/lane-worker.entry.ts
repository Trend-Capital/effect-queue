// A worker in a process of its own for the tests of lanes, which kill it at any moment.
import { Effect, References, Schema } from 'effect';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';

const [store = '', name = ''] = process.argv.slice(2);
const layer = ALL_BACKENDS[store];
if (layer === undefined) {
  throw new Error(`There is no store ${store}`);
}

const queue = JobQueue.define({ name, payload: Schema.Finite, defaults: { backoff: { type: 'fixed', delay: 5 } } });
const worker = JobWorker.run(
  queue,
  () =>
    Effect.gen(function* () {
      yield* Effect.sleep(20 + Math.random() * 40);
      if (Math.random() < 0.1) {
        return yield* Effect.fail(new Error('at random'));
      }
    }),
  { concurrency: 8, blockTimeout: '30 seconds', lockDuration: '1 second', stalledInterval: '200 millis' },
);
// Whoever starts it reads what it writes, and would take a line of its log for a value.
await Effect.runPromise(worker.pipe(Effect.provide(layer), Effect.provideService(References.MinimumLogLevel, 'None')));
