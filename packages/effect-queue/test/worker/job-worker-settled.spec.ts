import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Schema } from 'effect';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST } from '../support/job-test.util.ts';

const errorIn = (cause: Cause.Cause<unknown> | undefined) => cause && Cause.squash(cause);

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker onSettled on ${backendName}`, () => {
    it.live('is told of each run with the state that the store has', () =>
      runTest(
        backendLayer,
        Effect.gen(function* () {
          const queue = JobQueue.define({
            name: uniqueQueueName('task-run'),
            payload: Schema.String,
            defaults: { attempts: 2, backoff: { type: 'fixed', delay: 1 } },
          });
          const seen: Array<unknown> = [];
          const worker = yield* JobWorker.make(
            queue,
            ({ payload }) =>
              payload === 'stuck' ? Effect.never : payload === 'bad' ? Effect.fail('bad') : Effect.void,
            {
              ...FAST,
              onSettled: ({ attempt, payload }, state, cause) => {
                seen.push([payload, attempt, state, errorIn(cause)]);
                throw new Error('a bug that must not stop the worker');
              },
            },
          );
          const { id: bad } = yield* queue.dispatch('bad');
          yield* awaitState(queue, bad, JobState.FAILED);
          const { id: good } = yield* queue.dispatch('good');
          yield* awaitState(queue, good, JobState.COMPLETED);
          const { id: stuck } = yield* queue.dispatch('stuck');
          yield* eventually(worker.activeJobs, (jobs) => jobs.length === 1);
          yield* worker.cancel(stuck);
          yield* eventually(
            Effect.sync(() => seen.length),
            (count) => count === 4,
          );
          expect(seen).toEqual([
            ['bad', 1, JobState.DELAYED, 'bad'],
            ['bad', 2, JobState.FAILED, 'bad'],
            ['good', 1, JobState.COMPLETED, undefined],
            ['stuck', 1, JobState.CANCELLED, expect.anything()],
          ]);
        }),
      ),
    );

    it.live('has the name and the payload of a job of a group', () =>
      runTest(
        backendLayer,
        Effect.gen(function* () {
          const Ping = JobType.define({ name: 'ping', payload: Schema.Int });
          const Pong = JobType.define({ name: 'pong', payload: Schema.String });
          const group = JobQueue.group({ name: uniqueQueueName('task-run'), jobs: [Ping, Pong] });
          const seen: Array<string> = [];
          yield* JobWorker.makeGroup(
            group,
            { ping: { handler: () => Effect.void }, pong: { handler: () => Effect.void } },
            {
              ...FAST,
              onSettled: (job, state) =>
                seen.push(job.name === 'ping' ? `${job.payload.toFixed(1)} ${state}` : job.payload.toUpperCase()),
            },
          );
          yield* group.dispatch(Ping, 1);
          yield* group.dispatch(Pong, 'a');
          yield* eventually(
            Effect.sync(() => seen.toSorted()),
            (all) => all.length === 2,
          );
          expect(seen.toSorted()).toEqual(['1.0 completed', 'A']);
        }),
      ),
    );
  });
}
