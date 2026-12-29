import { describe, expect, it } from '@effect/vitest';
import { Clock, Deferred, Effect, Exit, Fiber, Metric, Option, Schema, Scope } from 'effect';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import { InvalidScheduleError } from '../../src/scheduler/stored-schedule.scheduler.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import type { JobWorkerOptions } from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import { wrapBackend } from '../support/worker-test.util.ts';

const HOUR = 3_600_000;

function makeQueue() {
  return JobQueue.define({
    name: uniqueQueueName('report'),
    payload: Schema.Struct({ day: Schema.DateFromString }),
    defaults: { removeOnComplete: true, attempts: 1 },
  });
}

type ReportQueue = ReturnType<typeof makeQueue>;

const payload = { day: new Date('2026-05-01T00:00:00Z') };

const Mail = JobType.define({
  name: 'mail-send',
  payload: Schema.Struct({ to: Schema.String }),
  defaults: { attempts: 7, priority: 4 },
});
const Invoice = JobType.define({ name: 'invoice-build', payload: Schema.Struct({ month: Schema.DateFromString }) });

function makeGroup() {
  return JobQueue.group({ name: uniqueQueueName('work'), jobs: [Mail, Invoice] });
}

/** Starts a worker that notes the id of every run. */
function startWorker(queue: ReportQueue, options: JobWorkerOptions = FAST) {
  return Effect.gen(function* () {
    const runs: Array<string> = [];
    yield* JobWorker.run(queue, ({ id }) => Effect.sync(() => runs.push(id)), options).pipe(Effect.forkScoped);
    return runs;
  });
}

function awaitLength(values: ReadonlyArray<unknown>, length: number) {
  return eventually(
    Effect.sync(() => values.length),
    (found) => found >= length,
  );
}

/** A backend whose method waits before each call to the store until it is let go, and says when it is waiting. */
function holdBefore<K extends 'putSchedules' | 'fireSchedules'>(method: K) {
  return Effect.gen(function* () {
    const reached = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    const backend = yield* wrapBackend((real) => {
      const call = real[method] as (...args: ReadonlyArray<unknown>) => Effect.Effect<unknown, QueueBackendError>;
      const held = (...args: ReadonlyArray<unknown>) =>
        Deferred.succeed(reached, undefined).pipe(
          Effect.andThen(Deferred.await(release)),
          Effect.andThen(call(...args)),
        );
      return { [method]: held } as Partial<QueueBackendShape>;
    });
    return { backend, reached: Deferred.await(reached), release: Deferred.succeed(release, undefined) };
  });
}

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  describe(`stored schedules on ${name}`, () => {
    function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>, timeout = 20_000) {
      it.live(title, () => runTest(layer, body), timeout);
    }

    test(
      'run at each due time, once, however many workers there are and though the jobs are removed',
      Effect.gen(function* () {
        const queue = makeQueue();
        const workers = yield* Effect.forEach([1, 2, 3, 4], () => startWorker(queue, { ...FAST, concurrency: 5 }));
        yield* JobScheduler.upsert(queue, { id: 'tick', every: 100, payload });
        yield* JobScheduler.upsert(queue, { id: 'tock', every: 100, startAt: 50, payload });
        yield* eventually(
          Effect.sync(() => workers.flat().length),
          (length) => length >= 20,
        );
        const runs = workers.flat();
        expect(new Set(runs).size).toBe(runs.length);
        for (const [id, phase] of [
          ['tick', 0],
          ['tock', 50],
        ] as const) {
          const times = runs
            .filter((run) => run.startsWith(`${id}:`))
            .map((run) => Number(run.slice(id.length + 1)))
            .toSorted((a, b) => a - b);
          expect(times.map((time) => time % 100)).toEqual(times.map(() => phase));
          expect(times.length).toBeGreaterThan(2);
        }
      }),
    );

    test(
      'give the handler what it was scheduled with',
      Effect.gen(function* () {
        const queue = makeQueue();
        const seen: Array<unknown> = [];
        yield* JobWorker.run(
          queue,
          ({ id, payload: { day }, schedule, record }) =>
            Effect.sync(() => seen.push([id, day.getTime(), schedule, record.priority, record.options.attempts])),
          FAST,
        ).pipe(Effect.forkScoped);
        yield* JobScheduler.upsert(queue, {
          id: 'now;=/%',
          cron: '0 0 1 1 *',
          immediately: true,
          payload,
          options: { priority: 9, attempts: 5 },
        });
        yield* queue.dispatch(payload, { jobId: 'plain' });
        yield* awaitLength(seen, 2);
        const schedule = Option.getOrThrow(yield* JobScheduler.get(queue, 'now;=/%'));
        expect(seen).toContainEqual([
          `now;=/%:${schedule.lastDueAt}`,
          payload.day.getTime(),
          { id: 'now;=/%', dueAt: schedule.lastDueAt },
          9,
          5,
        ]);
        expect(seen).toContainEqual(['plain', payload.day.getTime(), undefined, 0, 1]);
      }),
    );

    test(
      'can be stored, read, listed, triggered, paused and removed',
      Effect.gen(function* () {
        const queue = makeQueue();
        const nightly = {
          id: 'nightly',
          cron: '0 3 * * *',
          timeZone: 'Europe/Berlin',
          endAt: '2999-01-01T00:00:00Z',
          payload,
        };
        expect(yield* JobScheduler.upsert(queue, nightly)).toBe('added');
        expect(yield* JobScheduler.upsert(queue, nightly)).toBe('unchanged');
        const stored = Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly'));
        expect(stored).toMatchObject({
          id: 'nightly',
          payload,
          timing: { cron: '0 3 * * *', timeZone: 'Europe/Berlin', endAt: Date.parse('2999-01-01T00:00:00Z') },
          isPaused: false,
          runs: 0,
        });
        expect(stored.dueAt).toBeGreaterThan(Date.now());
        expect(new Date(stored.dueAt ?? 0).toLocaleTimeString('de-DE', { timeZone: 'Europe/Berlin' })).toBe('03:00:00');
        expect(yield* JobScheduler.upsert(queue, { ...nightly, options: { priority: 1 } })).toBe('updated');
        expect(Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly'))).toMatchObject({
          priority: 1,
          dueAt: stored.dueAt,
        });

        const triggered = Option.getOrThrow(yield* JobScheduler.trigger(queue, 'nightly'));
        expect(triggered.isDuplicate).toBe(false);
        const job = Option.getOrThrow(yield* queue.getJob(triggered.id));
        expect(job.payload).toEqual(payload);
        expect(job.options.schedule?.id).toBe('nightly');

        expect(yield* JobScheduler.pause(queue, 'nightly')).toBe(true);
        expect(yield* JobScheduler.upsert(queue, { ...nightly, options: { priority: 2 } })).toBe('updated');
        const paused = Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly'));
        expect(paused).toMatchObject({ isPaused: true, priority: 2 });
        expect(paused.dueAt).toBeUndefined();
        expect(yield* JobScheduler.resume(queue, 'nightly')).toBe(true);
        expect(yield* JobScheduler.resume(queue, 'nightly')).toBe(true);
        expect(Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly'))).toMatchObject({
          isPaused: false,
          dueAt: stored.dueAt,
          priority: 2,
        });

        expect(yield* JobScheduler.remove(queue, 'nightly')).toBe(true);
        expect(yield* JobScheduler.remove(queue, 'nightly')).toBe(false);
        expect(yield* JobScheduler.pause(queue, 'nightly')).toBe(false);
        expect(yield* JobScheduler.resume(queue, 'nightly')).toBe(false);
        expect(Option.isNone(yield* JobScheduler.trigger(queue, 'nightly'))).toBe(true);
        expect(Option.isNone(yield* JobScheduler.get(queue, 'nightly'))).toBe(true);
      }),
    );

    test(
      'are listed in pages, with the ones that cannot be read apart',
      Effect.gen(function* () {
        const queue = makeQueue();
        const other = JobQueue.define({ name: queue.name, payload: Schema.String });
        for (const id of ['a', 'b', 'd', 'e']) {
          yield* JobScheduler.upsert(queue, { id, every: HOUR, payload });
        }
        yield* JobScheduler.upsert(other, { id: 'c', every: HOUR, payload: 'text' });
        const first = yield* JobScheduler.list(queue, { limit: 3 });
        expect(first.schedules.map(({ id }) => id)).toEqual(['a', 'b']);
        expect(first.unreadable.map(({ record }) => record.id)).toEqual(['c']);
        expect(first.next).toBe('c');
        const second = yield* JobScheduler.list(queue, { limit: 2, after: first.next });
        expect(second.schedules.map(({ id }) => id)).toEqual(['d', 'e']);
        expect(second.next).toBeUndefined();
        expect((yield* JobScheduler.list(queue, { limit: Infinity })).schedules).toHaveLength(4);
      }),
    );

    test(
      'of a queue group have the job type and its defaults',
      Effect.gen(function* () {
        const group = makeGroup();
        yield* JobScheduler.upsert(group.producer(Mail), { id: 'digest', every: HOUR, payload: { to: 'all' } });
        const month = new Date('2026-05-01T00:00:00Z');
        expect(
          yield* JobScheduler.sync(group, 'app', [
            { type: Mail, id: 'news', every: 100, payload: { to: 'news' }, limit: 1 },
            { type: Invoice, id: 'bill', cron: '0 0 1 * *', payload: { month }, options: { attempts: 2 } },
          ]),
        ).toEqual({ added: ['news', 'bill'], updated: [], unchanged: [], removed: [], isOutdated: false });

        const { schedules } = yield* JobScheduler.list(group);
        expect(schedules.map((schedule) => [schedule.id, schedule.name, schedule.payload])).toEqual([
          ['bill', 'invoice-build', { month }],
          ['digest', 'mail-send', { to: 'all' }],
          ['news', 'mail-send', { to: 'news' }],
        ]);
        const digest = Option.getOrThrow(yield* JobScheduler.get(group, 'digest'));
        expect(digest).toMatchObject({
          name: 'mail-send',
          payload: { to: 'all' },
          priority: 4,
          options: { attempts: 7 },
        });

        const seen: Array<unknown> = [];
        yield* JobWorker.runGroup(
          group,
          {
            'mail-send': { handler: (job) => Effect.sync(() => void seen.push([job.payload.to, job.schedule?.id])) },
            'invoice-build': { handler: () => Effect.void },
          },
          FAST,
        ).pipe(Effect.forkScoped);
        yield* awaitLength(seen, 1);
        expect(seen).toEqual([['news', 'news']]);
        const counted = (yield* Metric.snapshot).filter(
          ({ attributes, id }) => id.includes('dispatched') && attributes?.['queue'] === group.name,
        );
        expect(counted.map(({ attributes }) => attributes?.['job'])).toEqual(['mail-send']);
      }),
    );

    test(
      'add jobs with the metadata of the queue, one per due time though the payload has an idempotency key',
      Effect.gen(function* () {
        const Page = JobType.define({
          name: 'page-load',
          payload: Schema.Struct({ url: Schema.String }),
          idempotencyKey: ({ url }) => url,
          metadata: ({ url }) => ({ url }),
        });
        const group = JobQueue.group({
          name: uniqueQueueName('pages'),
          jobs: [Page],
          index: ['url', 'source'],
          indexName: true,
        });
        const schedule = {
          id: 'poll',
          every: 100,
          payload: { url: 'a' },
          options: { metadata: { source: 'poll' } },
        } as const;
        expect(yield* JobScheduler.upsert(group.producer(Page), schedule)).toBe('added');
        expect(yield* JobScheduler.upsert(group.producer(Page), schedule)).toBe('unchanged');
        expect(Option.getOrThrow(yield* JobScheduler.get(group, 'poll')).metadata).toEqual({
          url: 'a',
          source: 'poll',
        });
        yield* group.pause();
        yield* JobWorker.runGroup(group, { 'page-load': { handler: () => Effect.void } }, FAST).pipe(Effect.forkScoped);
        const { jobs } = yield* eventually(
          group.search({ name: 'page-load', metadata: { source: 'poll' } }),
          (page) => page.jobs.length >= 3,
        );
        expect(new Set(jobs.map(({ id }) => id)).size).toBe(jobs.length);
        expect(jobs.every(({ options }) => options.schedule?.id === 'poll')).toBe(true);
      }),
    );

    test(
      'are not stored when they are not valid',
      Effect.gen(function* () {
        const queue = makeQueue();
        const every = { every: HOUR, payload } as const;
        const invalid = [
          { ...every, id: '' },
          { ...every, id: 'x'.repeat(500) },
          { ...every, id: 'a\u0000' },
          { ...every, id: 'a', immediately: true, startAt: 5 },
          { id: 'a', cron: 'daily', payload },
        ];
        for (const schedule of invalid) {
          const error = yield* Effect.flip(JobScheduler.upsert(queue, schedule));
          expect(error).toBeInstanceOf(InvalidScheduleError);
          expect(yield* Effect.flip(JobScheduler.sync(queue, 'g', [{ ...every, id: 'ok' }, schedule]))).toBeInstanceOf(
            InvalidScheduleError,
          );
        }
        const badOptions = { ...every, id: 'a', options: { attempts: 0 } };
        expect((yield* Effect.flip(JobScheduler.upsert(queue, badOptions)))._tag).toBe('InvalidJobOptionsError');
        const badSyncs = [
          JobScheduler.sync(queue, '', []),
          JobScheduler.sync(queue, 'g', [], { version: 1.5 }),
          JobScheduler.sync(queue, 'g', [
            { ...every, id: 'a' },
            { ...every, id: 'a' },
          ]),
        ];
        for (const sync of badSyncs) {
          expect(yield* Effect.flip(sync)).toBeInstanceOf(InvalidScheduleError);
        }
        expect((yield* JobScheduler.list(queue)).schedules).toEqual([]);
      }),
    );

    test(
      'put their jobs in front with the order lifo',
      Effect.gen(function* () {
        const queue = makeQueue();
        const schedule = { id: 'a', every: HOUR, payload };
        yield* JobScheduler.upsert(queue, schedule);
        const urgent = { ...schedule, options: { order: 'lifo' } } as const;
        expect(yield* JobScheduler.upsert(queue, urgent)).toBe('updated');
        expect(yield* JobScheduler.upsert(queue, urgent)).toBe('unchanged');
        const { id } = yield* queue.dispatch(payload);
        const added = Option.getOrThrow(yield* JobScheduler.trigger(queue, 'a'));
        const { jobs } = yield* queue.getJobs(JobState.WAITING);
        expect(jobs.map((job) => job.id)).toEqual([added.id, id]);
      }),
    );

    test(
      'can be stored at once by many processes that start together',
      Effect.gen(function* () {
        const queue = makeQueue();
        const schedules = Array.from({ length: 40 }, (_, i) => ({ id: `s-${i}`, every: HOUR, payload }));
        const results = yield* Effect.forEach(
          Array.from({ length: 30 }),
          () => JobScheduler.sync(queue, 'app', schedules),
          { concurrency: 'unbounded' },
        );
        expect(results.filter(({ added }) => added.length === 40)).toHaveLength(1);
        expect(results.filter(({ unchanged }) => unchanged.length === 40)).toHaveLength(29);
      }),
    );

    describe('while a worker is about to fire them', () => {
      /** A worker that saw that `nightly` is due and has yet to tell the store. */
      const stopBeforeFiring = (queue: ReportQueue) =>
        Effect.gen(function* () {
          const { backend, reached, release } = yield* holdBefore('fireSchedules');
          yield* JobWorker.run(queue, () => Effect.never, { ...FAST, shutdownTimeout: 0 }).pipe(
            Effect.provideService(QueueBackend, backend),
            Effect.forkScoped,
          );
          yield* JobScheduler.upsert(queue, { id: 'nightly', every: HOUR, immediately: true, payload });
          yield* reached;
          // oxlint-disable-next-line effecttsgo/return-effect-in-gen -- the caller changes the schedule first
          return release;
        });
      const countJobs = (queue: ReportQueue) =>
        Effect.map(queue.getCounts(), (counts) => Object.values(counts).reduce((sum, count) => sum + count, 0));
      /** Lets the worker go on, and waits until it has heard from the store that nothing is due any more. */
      const settle = (queue: ReportQueue, release: Effect.Effect<unknown>) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* release;
          yield* eventually(
            backend.getDueSchedules(queue.name, { limit: 1, spread: 0 }),
            ({ schedules }) => schedules.length === 0,
          );
          yield* Effect.sleep('100 millis');
        });

      test(
        'a removal wins',
        Effect.gen(function* () {
          const queue = makeQueue();
          const release = yield* stopBeforeFiring(queue);
          yield* JobScheduler.remove(queue, 'nightly');
          yield* settle(queue, release);
          expect(yield* queue.getCounts()).toEqual(NO_JOBS);
        }),
      );

      test(
        'one that is removed and made again runs at its own times only',
        Effect.gen(function* () {
          const queue = makeQueue();
          const release = yield* stopBeforeFiring(queue);
          yield* JobScheduler.remove(queue, 'nightly');
          yield* JobScheduler.upsert(queue, { id: 'nightly', every: HOUR, payload });
          yield* settle(queue, release);
          expect(yield* queue.getCounts()).toEqual(NO_JOBS);
          expect(Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly')).runs).toBe(0);
        }),
      );

      test(
        'a change of the payload keeps the run, once, with the new payload',
        Effect.gen(function* () {
          const queue = makeQueue();
          const release = yield* stopBeforeFiring(queue);
          const changed = { day: new Date('2027-01-01T00:00:00Z') };
          yield* JobScheduler.upsert(queue, { id: 'nightly', every: HOUR, payload: changed });
          yield* settle(queue, release);
          expect(yield* countJobs(queue)).toBe(1);
          yield* eventually(queue.getCounts(), ({ active }) => active === 1);
          const { jobs } = yield* queue.getJobs(JobState.ACTIVE);
          expect(jobs.map((job) => job.payload)).toEqual([changed]);
        }),
      );

      test(
        'a sync without it wins, and one of an older version does nothing',
        Effect.gen(function* () {
          const queue = makeQueue();
          const release = yield* stopBeforeFiring(queue);
          const nightly = { id: 'nightly', every: HOUR, payload } as const;
          expect(yield* JobScheduler.sync(queue, 'app', [nightly], { version: 1 })).toMatchObject({
            updated: ['nightly'],
          });
          const next = [{ id: 'hourly', every: HOUR, payload }] as const;
          expect(yield* JobScheduler.sync(queue, 'app', next, { version: 2 })).toEqual({
            added: ['hourly'],
            updated: [],
            unchanged: [],
            removed: ['nightly'],
            isOutdated: false,
          });
          expect(yield* JobScheduler.sync(queue, 'app', [nightly], { version: 1 })).toMatchObject({ isOutdated: true });
          yield* settle(queue, release);
          expect(yield* queue.getCounts()).toEqual(NO_JOBS);
          expect((yield* JobScheduler.list(queue)).schedules.map(({ id }) => id)).toEqual(['hourly']);
        }),
      );

      test(
        'another worker fires instead of one that dies, once',
        Effect.gen(function* () {
          const queue = makeQueue();
          const { backend, reached, release } = yield* holdBefore('fireSchedules');
          const scope = yield* Scope.make();
          yield* JobWorker.run(queue, () => Effect.void, FAST).pipe(
            Effect.provideService(QueueBackend, backend),
            Effect.forkIn(scope),
          );
          yield* JobScheduler.upsert(queue, { id: 'nightly', every: HOUR, immediately: true, payload });
          yield* reached;
          yield* Scope.close(scope, Exit.void);
          const runs = yield* startWorker(queue);
          yield* awaitLength(runs, 1);
          yield* release;
          yield* Effect.sleep('100 millis');
          expect(runs).toHaveLength(1);
          expect(Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly')).runs).toBe(1);
        }),
      );
    });

    describe('while they are changed', () => {
      test(
        'a run in between makes the change start over, and is not repeated',
        Effect.gen(function* () {
          const queue = makeQueue();
          const { backend, reached, release } = yield* holdBefore('putSchedules');
          yield* JobScheduler.upsert(queue, { id: 'nightly', every: HOUR, immediately: true, payload });
          const change = yield* JobScheduler.upsert(queue, {
            id: 'nightly',
            every: HOUR,
            payload,
            options: { priority: 5 },
          }).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
          yield* reached;
          const runs = yield* startWorker(queue);
          yield* awaitLength(runs, 1);
          yield* release;
          expect(yield* Fiber.join(change)).toBe('updated');
          yield* Effect.sleep('100 millis');
          expect(runs).toHaveLength(1);
          const schedule = Option.getOrThrow(yield* JobScheduler.get(queue, 'nightly'));
          expect(schedule).toMatchObject({ runs: 1, priority: 5 });
          expect(schedule.dueAt).toBeGreaterThan(schedule.lastDueAt ?? Infinity);
        }),
      );

      test(
        'the last of two syncs wins as a whole',
        Effect.gen(function* () {
          const queue = makeQueue();
          const { backend, reached, release } = yield* holdBefore('putSchedules');
          const declare = (ids: ReadonlyArray<string>, every: number) =>
            JobScheduler.sync(
              queue,
              'app',
              ids.map((id) => ({ id, every, payload })),
            );
          yield* declare(['a', 'b'], HOUR);
          const old = yield* declare(['a', 'b', 'old'], HOUR).pipe(
            Effect.provideService(QueueBackend, backend),
            Effect.forkScoped,
          );
          yield* reached;
          yield* declare(['b', 'new'], 2 * HOUR);
          yield* release;
          expect(yield* Fiber.join(old)).toMatchObject({
            added: ['a', 'old'],
            updated: ['b'],
            removed: ['new'],
          });
          const { schedules } = yield* JobScheduler.list(queue, { group: 'app' });
          expect(schedules.map(({ id, timing }) => [id, timing.everyMs])).toEqual([
            ['a', HOUR],
            ['b', HOUR],
            ['old', HOUR],
          ]);
        }),
      );
    });

    describe('on a queue that does not run jobs now', () => {
      test(
        'add their jobs while it is paused',
        Effect.gen(function* () {
          const queue = makeQueue();
          yield* queue.pause();
          const runs = yield* startWorker(queue);
          yield* JobScheduler.upsert(queue, { id: 'tick', every: 50, payload });
          yield* JobScheduler.upsert(queue, {
            id: 'one',
            every: 50,
            payload,
            options: { deduplication: { id: 'one' } },
          });
          yield* eventually(queue.getCounts(), ({ waiting }) => waiting >= 5);
          expect(runs).toEqual([]);
          const { jobs } = yield* queue.getJobs(JobState.WAITING);
          expect(jobs.filter(({ id }) => id.startsWith('one:'))).toHaveLength(1);
        }),
      );

      test(
        'add their jobs while it is over a limit, and while every slot is busy',
        Effect.gen(function* () {
          const limited = makeQueue();
          const runs = yield* startWorker(limited, { ...FAST, limiter: { max: 1, duration: '1 minute' } });
          yield* limited.dispatch(payload);
          yield* awaitLength(runs, 1);
          const busy = makeQueue();
          yield* JobWorker.run(busy, () => Effect.never, { ...FAST, shutdownTimeout: 0 }).pipe(Effect.forkScoped);
          yield* busy.dispatch(payload);
          yield* eventually(busy.getCounts(), ({ active }) => active === 1);
          const full = makeQueue();
          yield* full.setLimits({ concurrency: 1 });
          yield* JobWorker.run(full, () => Effect.never, { ...FAST, concurrency: 5, shutdownTimeout: 0 }).pipe(
            Effect.forkScoped,
          );
          yield* full.dispatch(payload);
          yield* eventually(full.getCounts(), ({ active }) => active === 1);
          for (const queue of [limited, busy, full]) {
            yield* JobScheduler.upsert(queue, { id: 'tick', every: 50, payload });
          }
          for (const queue of [limited, busy, full]) {
            yield* eventually(queue.getCounts(), ({ waiting }) => waiting >= 3);
          }
          expect(runs).toHaveLength(1);
        }),
      );

      test(
        'add their jobs while the only worker is paused itself, which are run once it resumes',
        Effect.gen(function* () {
          const queue = makeQueue();
          const runs: Array<string> = [];
          const worker = yield* JobWorker.make(queue, ({ id }) => Effect.sync(() => void runs.push(id)), {
            ...FAST,
            startPaused: true,
          });
          yield* JobScheduler.upsert(queue, { id: 'tick', every: 50, payload });
          yield* eventually(queue.getCounts(), ({ waiting }) => waiting >= 3);
          expect(runs).toEqual([]);
          yield* worker.resume;
          yield* awaitLength(runs, 3);
          yield* worker.pause;
          const { waiting } = yield* queue.getCounts();
          yield* eventually(queue.getCounts(), (counts) => counts.waiting >= waiting + 3);
        }),
      );
    });

    test(
      'run once each when thousands are due in the same second',
      Effect.gen(function* () {
        const queue = makeQueue();
        const startAt = (yield* (yield* QueueBackend).time(queue.name)) + 1_500;
        const ids = Array.from({ length: 2_000 }, (_, i) => `s-${i}`);
        yield* JobScheduler.sync(
          queue,
          'app',
          ids.map((id, i) => ({ id, every: HOUR, startAt: startAt + (i % 1_000), payload })),
        );
        const workers = yield* Effect.forEach([1, 2, 3], () => startWorker(queue, { ...FAST, concurrency: 50 }));
        yield* eventually(
          Effect.sync(() => workers.flat().length),
          (length) => length >= ids.length,
          '15 seconds',
        );
        yield* Effect.sleep('100 millis');
        const names = workers.flat().map((id) => id.slice(0, id.indexOf(':')));
        expect(names.toSorted()).toEqual(ids.toSorted());
      }),
    );

    test(
      'cost a worker of a queue without any no call to the store',
      Effect.gen(function* () {
        const queue = makeQueue();
        const calls: Array<string> = [];
        const backend = yield* wrapBackend(
          (real) =>
            Object.fromEntries(
              Object.entries(real)
                .filter(([method]) => method.includes('chedule'))
                .map(([method, call]) => [
                  method,
                  (...args: ReadonlyArray<never>) => {
                    calls.push(method);
                    return (call as (...given: ReadonlyArray<never>) => unknown)(...args);
                  },
                ]),
            ) as Partial<QueueBackendShape>,
        );
        const done: Array<string> = [];
        yield* JobWorker.run(queue, ({ id }) => Effect.sync(() => done.push(id)), {
          ...FAST,
          concurrency: 5,
        }).pipe(Effect.provideService(QueueBackend, backend), Effect.forkScoped);
        yield* queue.dispatchMany(Array.from({ length: 50 }, () => ({ payload })));
        yield* awaitLength(done, 50);
        yield* Effect.sleep('1500 millis');
        expect(calls).toEqual([]);

        // One that has schedules asks about once per due time.
        yield* JobScheduler.upsert(queue, { id: 'tick', every: 250, payload });
        yield* awaitLength(done, 54);
        expect(calls.filter((method) => method === 'fireSchedules')).toHaveLength(done.length - 50);
        expect(calls.length).toBeLessThanOrEqual(4 * (done.length - 50));
      }),
    );

    test(
      'go on after the store failed',
      Effect.gen(function* () {
        const queue = makeQueue();
        let failures = 0;
        const backend = yield* wrapBackend((real) => ({
          getDueSchedules: (...args) =>
            failures++ < 1 ? Effect.fail(new QueueBackendError({ message: 'gone' })) : real.getDueSchedules(...args),
        }));
        const runs: Array<string> = [];
        yield* JobWorker.run(queue, ({ id }) => Effect.sync(() => runs.push(id)), FAST).pipe(
          Effect.provideService(QueueBackend, backend),
          Effect.forkScoped,
        );
        yield* JobScheduler.upsert(queue, { id: 'tick', every: HOUR, immediately: true, payload });
        yield* awaitLength(runs, 1);
        expect(failures).toBeGreaterThan(1);
      }),
    );

    test(
      'still run when one of them is in a time zone that the worker does not know',
      Effect.gen(function* () {
        const queue = makeQueue();
        const backend = yield* QueueBackend;
        const { job } = yield* queue.prepare(payload);
        yield* backend.putSchedules(queue.name, [
          {
            id: 'strange',
            timing: { cron: '* * * * *', timeZone: 'Mars/Olympus' },
            data: job.data,
            options: job.options,
            priority: 0,
            ifRevision: 0,
            dueAt: 'now',
            isPaused: false,
          },
        ]);
        const runs = yield* startWorker(queue);
        yield* JobScheduler.upsert(queue, { id: 'tick', every: HOUR, immediately: true, payload });
        yield* awaitLength(runs, 1);
        expect(runs[0]).toMatch(/^tick:/);
        expect(yield* JobScheduler.remove(queue, 'strange')).toBe(true);
      }),
    );

    if (name !== 'memory') {
      test(
        'go by the clock of the store, not by that of the worker or of who stores them',
        Effect.gen(function* () {
          const queue = makeQueue();
          const real = yield* Clock.Clock;
          const skewed = (offsetMs: number): Clock.Clock =>
            Object.assign(Object.create(real) as Clock.Clock, {
              currentTimeMillisUnsafe: () => real.currentTimeMillisUnsafe() + offsetMs,
              currentTimeMillis: Effect.map(real.currentTimeMillis, (now) => now + offsetMs),
            });
          const backend = yield* QueueBackend;
          const before = yield* backend.time(queue.name);
          const runs: Array<number> = [];
          for (const offsetMs of [-HOUR, HOUR]) {
            yield* JobWorker.run(
              queue,
              ({ schedule }) => Effect.sync(() => runs.push(schedule?.dueAt ?? 0)),
              FAST,
            ).pipe(Effect.provideService(Clock.Clock, skewed(offsetMs)), Effect.forkScoped);
          }
          yield* JobScheduler.upsert(queue, { id: 'tick', every: 100, payload }).pipe(
            Effect.provideService(Clock.Clock, skewed(5 * HOUR)),
          );
          yield* awaitLength(runs, 5);
          const after = yield* backend.time(queue.name);
          expect(new Set(runs).size).toBe(runs.length);
          for (const run of runs) {
            expect(run).toBeGreaterThan(before);
            expect(run).toBeLessThanOrEqual(after);
          }
        }),
      );
    }
  });
}
