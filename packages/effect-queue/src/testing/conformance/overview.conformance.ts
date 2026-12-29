import { Effect } from 'effect';
import type { Scope } from 'effect';
import type { StoredOverview } from '../../backend/contract/overview.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import type { NewJob } from '../../backend/queue-backend.service.ts';
import {
  claim,
  claimMany,
  collectEvents,
  expectClaimed,
  finish,
  getJobOrFail,
  newJob,
  NO_JOBS,
  OPTIONS,
  release,
  summarize,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const APART = 300;

const EMPTY: Omit<StoredOverview, 'queue'> = {
  counts: NO_JOBS,
  isPaused: false,
  limits: {},
  oldestWaitingMs: 0,
  ended: undefined,
  version: undefined,
};

const WORKER = {
  id: 'worker',
  name: undefined,
  host: undefined,
  processId: undefined,
  version: '1.2.3',
  status: 'running',
  concurrency: 1,
  active: 0,
} as const;

function overview(queue: string) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getOverviews([queue])).pipe(
    Effect.map(([found]) => {
      if (found === undefined) {
        throw new Error('no overview');
      }
      return found;
    }),
  );
}

function add(queue: string, id: string, overrides: Partial<NewJob> = {}) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.add(queue, [newJob(id, overrides)]));
}

export function overviewConformance({ describe, it, name }: Suite): void {
  describe(`queue overview on ${name}`, () => {
    function test<E>(title: string, body: (queue: string) => Effect.Effect<void, E, QueueBackend | Scope.Scope>): void {
      it(
        title,
        Effect.suspend(() => body(uniqueQueueName('overview'))),
        20_000,
      );
    }

    /** Checks that the longest wait is that of `id`. The other jobs of a test began to wait `APART` before or after. */
    const expectWaitOf = (queue: string, id: string) =>
      Effect.gen(function* () {
        const { createdAt, processAt = 0, processedAt = 0 } = yield* getJobOrFail(queue, id);
        const since = Math.max(createdAt, processAt, processedAt);
        const before = Date.now();
        const { oldestWaitingMs } = yield* overview(queue);
        expect(oldestWaitingMs).toBeGreaterThan(before - since - APART / 2);
        expect(oldestWaitingMs).toBeLessThan(Date.now() - since + APART / 2);
      });
    const apart = Effect.sleep(APART);

    test('has the version of the worker that started last, whoever reported last', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const versionOf = Effect.map(backend.getOverviews([queue]), ([overview]) => overview?.version);
        yield* backend.reportWorker(queue, { ...WORKER, id: 'old', version: '1.0.0' }, 60_000);
        yield* backend.reportWorker(queue, { ...WORKER, id: 'new', version: '1.1.0' }, 60_000);
        yield* backend.reportWorker(queue, { ...WORKER, id: 'old', version: '1.0.0' }, 60_000);
        expect(yield* versionOf).toBe('1.1.0');
      }));

    test('has the counts, limits, pause, version and total of each queue asked for, in that order', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const other = `${queue}-other`;
        const missing = `${queue}-missing`;
        const limits = { concurrency: 3, rate: { max: 5, durationMs: 1_000 } };
        yield* backend.keepMinuteCounts(queue, 3_600_000);
        yield* add(queue, 'done');
        yield* finish(queue, 'done', {});
        yield* add(queue, 'active');
        yield* claim(queue, 'token');
        yield* add(queue, 'delayed', { delayMs: 60_000 });
        yield* add(queue, 'waiting');
        yield* backend.reportWorker(queue, WORKER, 1_000);
        yield* add(other, 'waiting');
        yield* backend.pause(other);
        yield* backend.setLimits(other, limits);

        const [first, second, third, again] = yield* backend.getOverviews([other, queue, missing, other]);
        expect(first).toEqual({
          ...EMPTY,
          queue: other,
          counts: { ...NO_JOBS, waiting: 1 },
          isPaused: true,
          limits,
          oldestWaitingMs: expect.any(Number) as number,
        });
        expect(second).toEqual({
          ...EMPTY,
          queue,
          counts: { ...NO_JOBS, waiting: 1, delayed: 1, active: 1, completed: 1 },
          oldestWaitingMs: expect.any(Number) as number,
          ended: {
            keepMs: 3_600_000,
            since: expect.any(Number) as number,
            total: { completed: 1, failed: 0, cancelled: 0 },
          },
          version: '1.2.3',
        });
        expect(third).toEqual({ ...EMPTY, queue: missing });
        expect(again?.queue).toBe(other);
        expect(yield* backend.getOverviews([])).toEqual([]);
      }));

    test('has the wait of the job that has waited the longest, whatever its priority and order', (queue) =>
      Effect.gen(function* () {
        expect((yield* overview(queue)).oldestWaitingMs).toBe(0);
        yield* add(queue, 'later', { delayMs: 60_000 });
        expect((yield* overview(queue)).oldestWaitingMs).toBe(0);
        yield* add(queue, 'oldest', { priority: 7 });
        yield* apart;
        yield* add(queue, 'urgent');
        yield* add(queue, 'last-in', { isLifo: true });
        yield* add(queue, 'last-in-7', { isLifo: true, priority: 7 });
        yield* add(queue, 'least', { priority: 9 });
        yield* expectWaitOf(queue, 'oldest');
      }));

    test('has the wait of the first of the last-in, first-out jobs, which starts last', (queue) =>
      Effect.gen(function* () {
        yield* add(queue, 'oldest', { isLifo: true });
        yield* apart;
        yield* add(queue, 'newest', { isLifo: true });
        yield* expectWaitOf(queue, 'oldest');
      }));

    test('counts a wait from when the job was due, and one that is overdue as waiting', (queue) =>
      Effect.gen(function* () {
        yield* add(queue, 'delayed', { delayMs: APART });
        yield* apart;
        yield* apart;
        yield* expectWaitOf(queue, 'delayed');
        // A claim puts it in line behind the other one, which it takes. The wait goes on.
        yield* add(queue, 'urgent', { isLifo: true });
        expect(expectClaimed(yield* claim(queue, 'token')).id).toBe('urgent');
        expect((yield* overview(queue)).counts).toMatchObject({ waiting: 1, delayed: 0 });
        yield* expectWaitOf(queue, 'delayed');
      }));

    test('looks past jobs that were put back, for one behind them that has waited longer', (queue) =>
      Effect.gen(function* () {
        yield* add(queue, 'first');
        yield* add(queue, 'second');
        yield* add(queue, 'behind');
        yield* apart;
        yield* claimMany(queue, 'token', 2);
        yield* release(queue, 'first', 'token');
        yield* release(queue, 'second', 'token');
        yield* expectWaitOf(queue, 'behind');
        yield* finish(queue, 'first', {});
        yield* finish(queue, 'second', {});
        yield* claim(queue, 'token');
        yield* release(queue, 'behind', 'token');
        yield* expectWaitOf(queue, 'behind'); // it waits again only since then
      }));

    test('looks past as many of them as there are in a busy retry', (queue) =>
      Effect.gen(function* () {
        const ids = Array.from({ length: 120 }, (_, i) => `retried-${i}`);
        yield* Effect.forEach(ids, (id) => add(queue, id));
        yield* add(queue, 'behind');
        yield* apart;
        yield* claimMany(queue, 'token', ids.length);
        yield* Effect.forEach(ids, (id) => release(queue, id, 'token'));
        yield* expectWaitOf(queue, 'behind');
      }));

    test('lists a queue once it has a job, a worker or a setting, until it is obliterated', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const named = (suffix: string) => `${queue}-${suffix}`;
        const listed = Effect.map(backend.getQueues, (queues) => queues.filter((found) => found.startsWith(queue)));
        yield* overview(queue);
        yield* backend.getCounts(queue);
        expect(yield* listed).toEqual([]);
        yield* add(named('job'), 'a', { options: { ...OPTIONS, removeOnComplete: true } });
        yield* finish(named('job'), 'a', { retention: true });
        yield* add(named('lifo'), 'a', { isLifo: true });
        yield* backend.pause(named('paused'));
        yield* backend.setLimits(named('limited'), { concurrency: 1 });
        yield* backend.keepMinuteCounts(named('counted'), 60_000);
        yield* backend.reportWorker(named('worked'), WORKER, 1_000);
        yield* backend.publishEvent(named('event'), { detail: '' });
        yield* backend.addFlow({
          queue: named('parent'),
          job: newJob('parent'),
          children: [{ queue: named('child'), job: newJob('child'), children: [], onFailure: 'fail' }],
        });
        const all = ['child', 'counted', 'event', 'job', 'lifo', 'limited', 'parent', 'paused', 'worked'].map(named);
        expect(yield* listed).toEqual(all);
        yield* Effect.forEach(all, (used) => backend.obliterate(used));
        expect(yield* listed).toEqual([]);
      }));

    test("passes the application's own events to everyone who reads the queue's, in order", (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const events = yield* collectEvents(queue, 4);
        yield* add(queue, 'a');
        yield* backend.publishEvent(queue, { detail: '{"to":"wörld"}', jobId: 'a' });
        yield* backend.publishEvent(queue, { detail: '' });
        yield* backend.pause(queue);
        expect(summarize(yield* events)).toEqual([
          ['added', 'a', undefined],
          ['custom', 'a', '{"to":"wörld"}'],
          ['custom', undefined, ''],
          ['paused', undefined, undefined],
        ]);
      }));

    test('publishes any text, though a store may not keep a NUL character or half an emoji', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const events = yield* collectEvents(queue, 2);
        yield* backend.publishEvent(queue, { detail: 'a\u0000b', jobId: 'c\u0000d' });
        yield* backend.publishEvent(queue, { detail: 'a\ud83db' });
        const [nul, half] = yield* events;
        expect(nul?.detail).toMatch(/^a.b$/u);
        expect(nul?.jobId).toMatch(/^c.d$/u);
        expect(half?.detail).toMatch(/^a.b$/u);
      }));
  });
}
