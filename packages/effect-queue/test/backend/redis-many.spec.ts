import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { REDIS_CLIENTS, redisBackend } from '../support/redis.util.ts';

/** Adds jobs due at one time, whose ids sort against the order that they were dispatched in, and lists some pages. */
const listDueAtOnce = (count: number, pages: ReadonlyArray<number>, limit: number) =>
  Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const queue = uniqueQueueName('many');
    const ids = Array.from({ length: count }, (_, index) => `job-${String(count - 1 - index).padStart(5, '0')}`);
    yield* backend.add(
      queue,
      ids.map((id) => newJob(id, { delayMs: 60_000 })),
    );
    const listed = yield* Effect.forEach(pages, (offset) =>
      backend.getJobs(queue, JobState.DELAYED, { offset, limit }).pipe(Effect.map((jobs) => jobs.map((job) => job.id))),
    );
    yield* backend.obliterate(queue);
    return { ids, listed };
  });

describe.each(Object.entries(REDIS_CLIENTS))('very many delayed jobs, over %s', (_, makeClient) => {
  it.live('lists those due at one time in the order of their dispatch, up to some thousands', () =>
    runTest(
      redisBackend().pipe(Layer.provide(makeClient())),
      Effect.gen(function* () {
        const { ids, listed } = yield* listDueAtOnce(2_000, [0, 1_500], 10);
        expect(listed).toEqual([ids.slice(0, 10), ids.slice(1_500, 1_510)]);
      }),
    ),
  );

  // To put these in the order of their dispatch, the script would read every one of them for each page.
  it.live('lists more than that by id, each job on one page', () =>
    runTest(
      redisBackend().pipe(Layer.provide(makeClient())),
      Effect.gen(function* () {
        const { ids, listed } = yield* listDueAtOnce(5_000, [0, 1_000, 2_000, 3_000, 4_000], 1_000);
        expect(listed.flat()).toEqual(ids.toReversed());
      }),
    ),
  );
});
