import { describe, expect, it } from 'bun:test';
import { Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import type { JobDefaults } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobContext } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, eventually, FAST } from '../support/job-test.util.ts';
import { collectEvents } from '../support/worker-test.util.ts';

const Task = Schema.Struct({ label: Schema.String });
type Task = typeof Task.Type;

function makeQueue(defaults: JobDefaults = {}) {
  return JobQueue.define({
    name: uniqueQueueName('task-run'),
    payload: Task,
    result: Schema.String,
    defaults: { backoff: { type: 'fixed', delay: 20 }, ...defaults },
  });
}

function labels(count: number): Array<string> {
  return Array.from({ length: count }, (_, i) => `job-${i}`);
}

/** A handler that counts how often each label runs. */
function makeCountingHandler(work: Effect.Effect<void> = Effect.void) {
  const runs = new Map<string, number>();
  const handler = ({ payload }: JobContext<Task>) =>
    Effect.sync(() => runs.set(payload.label, (runs.get(payload.label) ?? 0) + 1)).pipe(
      Effect.andThen(work),
      Effect.as(payload.label),
    );
  return { runs, handler };
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobWorker processing on ${backendName}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 15_000) {
      it(title, async () => await runTest(backendLayer, body), timeout);
    }

    test(
      'processes jobs that were dispatched before the worker started',
      Effect.gen(function* () {
        const queue = makeQueue();
        const added = yield* queue.dispatchMany(labels(3).map((label) => ({ payload: { label } })));
        expect((yield* queue.getCounts()).waiting).toBe(3);
        yield* JobWorker.run(queue, ({ payload }) => Effect.succeed(payload.label), FAST).pipe(Effect.forkScoped);
        for (const [i, { id }] of added.entries()) {
          expect((yield* awaitState(queue, id, JobState.COMPLETED)).result).toBe(`job-${i}`);
        }
        expect(yield* queue.getCounts()).toEqual({ waiting: 0, delayed: 0, active: 0, completed: 3, failed: 0 });
      }),
    );

    test(
      'runs jobs one at a time, in dispatch order, with concurrency 1',
      Effect.gen(function* () {
        const queue = makeQueue();
        const order: Array<string> = [];
        let running = 0;
        let peak = 0;
        yield* JobWorker.run(
          queue,
          ({ payload }) =>
            Effect.gen(function* () {
              peak = Math.max(peak, ++running);
              order.push(payload.label);
              yield* Effect.sleep('15 millis');
              running--;
              return payload.label;
            }),
          FAST,
        ).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(labels(6).map((label) => ({ payload: { label } })));
        yield* awaitState(queue, added.at(-1)?.id ?? '', JobState.COMPLETED);
        expect(order).toEqual(labels(6));
        expect(peak).toBe(1);
      }),
    );

    test(
      'does not run an active job again when a second worker starts',
      Effect.gen(function* () {
        const queue = makeQueue();
        const { handler, runs } = makeCountingHandler(Effect.sleep('150 millis'));
        yield* JobWorker.run(queue, handler, { ...FAST, concurrency: 2 }).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(labels(6).map((label) => ({ payload: { label } })));
        yield* awaitState(queue, added[0]?.id ?? '', JobState.ACTIVE);
        // The second worker runs its stalled sweep at once; the active jobs are locked, so it must leave them alone.
        yield* JobWorker.run(queue, handler, { ...FAST, concurrency: 2 }).pipe(Effect.forkScoped);
        for (const { id } of added) {
          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(job.attemptsStarted).toBe(1);
          expect(job.stalledCount).toBe(0);
        }
        expect([...runs.entries()].sort()).toEqual(labels(6).map((label) => [label, 1]));
      }),
    );

    test(
      'shares a queue between two workers, each job running once',
      Effect.gen(function* () {
        const queue = makeQueue();
        const byWorker = { first: 0, second: 0 };
        const { handler, runs } = makeCountingHandler(Effect.sleep('40 millis'));
        for (const name of ['first', 'second'] as const) {
          yield* JobWorker.run(queue, (job) => Effect.sync(() => byWorker[name]++).pipe(Effect.andThen(handler(job))), {
            ...FAST,
            concurrency: 3,
          }).pipe(Effect.forkScoped);
        }
        // Lets both workers go idle, so the jobs arrive at two blocked workers.
        yield* Effect.sleep('100 millis');
        const added = yield* queue.dispatchMany(labels(24).map((label) => ({ payload: { label } })));
        yield* Effect.forEach(added, ({ id }) => awaitState(queue, id, JobState.COMPLETED), { concurrency: 8 });
        expect([...runs.values()]).toEqual(Array.from({ length: 24 }, () => 1));
        expect(byWorker.first + byWorker.second).toBe(24);
        expect(byWorker.first).toBeGreaterThan(0);
        expect(byWorker.second).toBeGreaterThan(0);
      }),
    );

    test(
      'stores a string result',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed('naïve "quoted" 😀 \n result'), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ label: 'a' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result).toBe('naïve "quoted" 😀 \n result');
        expect(job.finishedAt).toBeGreaterThanOrEqual(job.processedAt ?? Infinity);
      }),
    );

    test(
      'stores nothing as the result of a queue without a result schema',
      Effect.gen(function* () {
        const queue = JobQueue.define({ name: uniqueQueueName('task-run'), payload: Task });
        yield* JobWorker.run(queue, () => Effect.void, FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ label: 'a' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result).toBeUndefined();
        expect(job.attemptsMade).toBe(1);
      }),
    );

    test(
      'stores a structured result and decodes it with the result schema',
      Effect.gen(function* () {
        const queue = JobQueue.define({
          name: uniqueQueueName('task-run'),
          payload: Task,
          result: Schema.Struct({
            sentAt: Schema.Date,
            tags: Schema.Array(Schema.String),
            retries: Schema.Number,
            note: Schema.NullOr(Schema.String),
          }),
        });
        const result = { sentAt: new Date('2026-03-04T05:06:07.890Z'), tags: ['a', 'b'], retries: 0, note: null };
        yield* JobWorker.run(queue, () => Effect.succeed(result), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ label: 'a' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result).toEqual(result);
        expect(job.result?.sentAt).toBeInstanceOf(Date);
      }),
    );

    test(
      'stores progress of any JSON type',
      Effect.gen(function* () {
        const queue = makeQueue();
        const values: ReadonlyArray<unknown> = [
          42,
          0,
          'halfway',
          '',
          true,
          false,
          null,
          { step: 'send', done: [1, 2] },
        ];
        yield* JobWorker.run(
          queue,
          ({ payload, updateProgress }) => updateProgress(values[Number(payload.label)]).pipe(Effect.as('done')),
          { ...FAST, concurrency: 4 },
        ).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(values.map((_, i) => ({ payload: { label: String(i) } })));
        for (const [i, { id }] of added.entries()) {
          const job = yield* awaitState(queue, id, JobState.COMPLETED);
          expect(job.progress).toEqual(values[i]);
        }
      }),
    );

    test(
      'keeps the latest of several progress updates and emits an event for each, in order',
      Effect.gen(function* () {
        const queue = makeQueue();
        const events = yield* collectEvents(queue);
        yield* JobWorker.run(
          queue,
          ({ updateProgress }) =>
            Effect.forEach([10, 50, { percent: 100 }], (progress) => updateProgress(progress)).pipe(Effect.as('done')),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ label: 'a' });
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.progress).toEqual({ percent: 100 });
        yield* eventually(
          Effect.sync(() => events.map((event) => event.type)),
          (types) => types.includes(QueueEventType.COMPLETED),
        );
        expect(events.every((event) => event.jobId === id)).toBe(true);
        expect(events.map((event) => event.type)).toEqual([
          QueueEventType.ADDED,
          QueueEventType.ACTIVE,
          QueueEventType.PROGRESS,
          QueueEventType.PROGRESS,
          QueueEventType.PROGRESS,
          QueueEventType.COMPLETED,
        ]);
        expect(events.filter((event) => event.type === QueueEventType.PROGRESS).map((event) => event.detail)).toEqual([
          '10',
          '50',
          '{"percent":100}',
        ]);
      }),
    );

    test(
      'leaves progress unset for a job that never reports any',
      Effect.gen(function* () {
        const queue = makeQueue();
        yield* JobWorker.run(queue, () => Effect.succeed('done'), FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ label: 'a' });
        expect((yield* awaitState(queue, id, JobState.COMPLETED)).progress).toBeUndefined();
      }),
    );

    test(
      'processes a dispatchMany batch with custom ids, keeping every slot busy',
      Effect.gen(function* () {
        const queue = makeQueue();
        let running = 0;
        let peak = 0;
        const { handler, runs } = makeCountingHandler(
          Effect.sync(() => {
            peak = Math.max(peak, ++running);
          }).pipe(Effect.andThen(Effect.sleep('60 millis')), Effect.andThen(Effect.sync(() => running--))),
        );
        yield* JobWorker.run(queue, handler, { ...FAST, concurrency: 4 }).pipe(Effect.forkScoped);
        const added = yield* queue.dispatchMany(
          labels(12).map((label) => ({ payload: { label }, options: { jobId: `bulk:${label}` } })),
        );
        expect(added).toEqual(labels(12).map((label) => ({ id: `bulk:${label}`, isDuplicate: false })));
        for (const label of labels(12)) {
          expect((yield* awaitState(queue, `bulk:${label}`, JobState.COMPLETED)).result).toBe(label);
        }
        expect(peak).toBe(4);
        expect([...runs.values()]).toEqual(Array.from({ length: 12 }, () => 1));
      }),
    );

    test(
      'gives the handler the job id, payload, attempt numbers and stored record',
      Effect.gen(function* () {
        const queue = makeQueue({ attempts: 2, removeOnFail: { count: 7 } });
        const seen: Array<JobContext<Task>> = [];
        yield* JobWorker.run(
          queue,
          (job) =>
            Effect.sync(() => seen.push(job)).pipe(
              Effect.andThen(job.attempt === 1 ? Effect.fail(new Error('first try')) : Effect.succeed('done')),
            ),
          FAST,
        ).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch({ label: 'ctx' }, { priority: 3 });
        yield* awaitState(queue, id, JobState.COMPLETED);
        const stored = Option.getOrThrow(yield* queue.getJob(id));

        expect(seen.map((job) => job.id)).toEqual([id, id]);
        expect(seen.map((job) => job.payload)).toEqual([{ label: 'ctx' }, { label: 'ctx' }]);
        expect(seen.map((job) => job.attempt)).toEqual([1, 2]);
        expect(seen.map((job) => job.maxAttempts)).toEqual([2, 2]);
        expect(seen.map((job) => job.record.attemptsStarted)).toEqual([1, 2]);
        expect(seen.map((job) => job.record.attemptsMade)).toEqual([0, 1]);
        expect(seen.map((job) => job.record.state)).toEqual([JobState.ACTIVE, JobState.ACTIVE]);
        const [first, second] = seen;
        expect(first?.record.id).toBe(id);
        expect(first?.record.priority).toBe(3);
        expect(first?.record.data).toBe(JSON.stringify({ label: 'ctx' }));
        expect(first?.record.options).toEqual({
          attempts: 2,
          backoff: { type: 'fixed', delay: 20 },
          removeOnComplete: { count: 1_000 },
          removeOnFail: { count: 7 },
        });
        expect(first?.record.createdAt).toBe(stored.createdAt);
        expect(first?.record.failedReason).toBeUndefined();
        expect(second?.record.failedReason).toContain('first try');
      }),
    );
  });
}
