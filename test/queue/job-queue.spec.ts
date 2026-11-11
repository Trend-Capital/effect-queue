import { describe, expect, it } from 'bun:test';
import { Effect, Option, Schema } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import { InvalidJobOptionsError } from '../../src/queue/job-queue.definition.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';

const Payload = Schema.Struct({ n: Schema.Number });

function makeQueue() {
  return JobQueue.define({ name: uniqueQueueName('number-double'), payload: Payload });
}

describe('JobQueue', () => {
  it('rejects invalid queue defaults when the queue is defined', () => {
    expect(() =>
      JobQueue.define({ name: 'bad', payload: Payload, defaults: { removeOnComplete: { count: 1.5 } } }),
    ).toThrow(RangeError);
  });

  it.each([
    ['an unparseable delay', { delay: 'soon' as never }],
    ['a negative delay', { delay: -5 }],
    ['a fractional priority', { priority: 1.5 }],
    ['zero attempts', { attempts: 0 }],
    ['a fractional retention count', { removeOnFail: { count: 2.5 } }],
    ['a NaN backoff delay', { backoff: { type: 'fixed' as const, delay: Number.NaN } }],
    ['an empty job id', { jobId: '' }],
    ['a job id with a lone surrogate', { jobId: 'a\ud800' }],
  ])('fails dispatch with InvalidJobOptionsError for %s, storing nothing', async (_, options) => {
    const queue = makeQueue();
    await runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const error = yield* Effect.flip(queue.dispatch({ n: 1 }, options));
        expect(error).toBeInstanceOf(InvalidJobOptionsError);
        const backend = yield* QueueBackend;
        expect((yield* backend.getCounts(queue.name)).waiting).toBe(0);
      }),
    );
  });

  it('rounds a fractional delay up to whole milliseconds', async () => {
    const queue = makeQueue();
    await runTest(
      MemoryBackend.layer,
      Effect.gen(function* () {
        const { id } = yield* queue.dispatch({ n: 1 }, { delay: 10.2 });
        const job = Option.getOrThrow(yield* queue.getJob(id));
        expect((job.processAt ?? 0) - job.createdAt).toBe(11);
      }),
    );
  });
});
