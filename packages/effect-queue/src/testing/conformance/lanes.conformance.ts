import { Effect } from 'effect';
import type { Scope } from 'effect';
import type { StoredLane } from '../../backend/contract/lanes.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import type { ClaimResult, NewJob } from '../../backend/queue-backend.service.ts';
import { JobState } from '../../job/job.type.ts';
import type { JobRecord } from '../../job/job.type.ts';
import { ENDINGS } from './limits.conformance.ts';
import {
  claim,
  claimMany,
  complete,
  drain,
  expectClaimed,
  expectClaimedMany,
  fail,
  getJobOrFail,
  LOCK_MS,
  newJob,
  NO_JOBS,
  OPTIONS,
  release,
  timeWait,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const laned = (id: string, lane: string | undefined, overrides: Partial<NewJob> = {}): NewJob =>
  newJob(id, { options: lane === undefined ? OPTIONS : { ...OPTIONS, lane }, ...overrides });

/** `count` jobs of a lane: `a0`, `a1` and on, for the lane `a`. */
const jobsOf = (lane: string, count: number, overrides: Partial<NewJob> = {}) =>
  Array.from({ length: count }, (_, i) => laned(`${lane}${i}`, lane, overrides));

const idsOf = (result: ClaimResult) => expectClaimedMany(result).map((job) => job.id);

const NO_LANE: Omit<StoredLane, 'lane'> = {
  waiting: 0,
  active: 0,
  isPaused: false,
  limits: undefined,
  rateLimitDelay: 0,
};

/** Claims one job after another until none is left, each under the token `t`. */
function claimAll(queue: string, count = 1) {
  return Effect.gen(function* () {
    const ids: Array<string> = [];
    for (;;) {
      const result = yield* claimMany(queue, 't', count);
      if (result._tag !== 'Claimed') {
        return ids;
      }
      ids.push(...result.jobs.map((job) => job.id));
    }
  });
}

function sweep(queue: string, maxStalledCount = 5) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.recoverStalled(queue, { maxStalledCount, intervalMs: 1 }),
  );
}

/** Numbers that only depend on the seed (mulberry32). */
function makeRandom(seed: number) {
  let state = seed >>> 0;
  return (max: number) => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = Math.imul(state ^ (state >>> 15), state | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return Math.floor((((t ^ (t >>> 14)) >>> 0) / 4_294_967_296) * max);
  };
}

export function lanesConformance({ describe, it, name }: Suite): void {
  describe(`lanes on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it(title, body(uniqueQueueName('lane')), timeout);
    }

    describe('order', () => {
      for (const count of [1, 2, 5, 100]) {
        test(`serves the lanes in turn, by claims of ${count}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.add(queue, [...jobsOf('a', 5), ...jobsOf('b', 1), ...jobsOf('c', 3)]);
            expect(yield* claimAll(queue, count)).toEqual(['a0', 'b0', 'c0', 'a1', 'c1', 'a2', 'c2', 'a3', 'a4']);
            expect(yield* claim(queue, 't')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
          }));

        test(`serves the jobs without a lane as one more, by claims of ${count}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const free = Array.from({ length: 4 }, (_, i) => newJob(`free${i}`));
            yield* backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 2), ...free]);
            expect(yield* claimAll(queue, count)).toEqual(['free0', 'a0', 'b0', 'free1', 'a1', 'b1', 'free2', 'free3']);
          }));
      }

      test('serves a lane that comes behind thousands of new jobs of another one in its turn', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobsOf('a', 12_000));
          yield* backend.add(queue, [laned('b0', 'b')]);
          expect(idsOf(yield* claimMany(queue, 't', 2))).toEqual(['a0', 'b0']);
          yield* backend.obliterate(queue);
        }));

      test('serves a lane after thousands of jobs of other ones were removed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobsOf('a', 6_000));
          expect(yield* backend.drain(queue, {})).toBe(6_000);
          yield* backend.add(queue, [laned('b0', 'b')]);
          expect(idsOf(yield* claimMany(queue, 't', 2))).toEqual(['b0']);
        }));

      test('goes by priority and age in a lane, and not between lanes', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            laned('a-low', 'a', { priority: 9 }),
            laned('a-old', 'a', { priority: 1 }),
            laned('a-new', 'a', { priority: 1 }),
            laned('a-lifo', 'a', { priority: 1, isLifo: true }),
            laned('b-last', 'b', { priority: 100 }),
            laned('b-first', 'b', { priority: 50 }),
          ]);
          expect(yield* claimAll(queue)).toEqual(['a-lifo', 'b-first', 'a-old', 'b-last', 'a-new', 'a-low']);
        }));

      test('puts a lane that had no job behind the others, and each lane that was served', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [...jobsOf('a', 3), ...jobsOf('b', 3)]);
          expect(idsOf(yield* claim(queue, 't'))).toEqual(['a0']);
          yield* backend.add(queue, jobsOf('c', 2));
          expect(yield* claimAll(queue)).toEqual(['b0', 'a1', 'c0', 'b1', 'a2', 'c1', 'b2']);
          // `c` is served first of the two that are new now.
          yield* backend.add(queue, [laned('c2', 'c'), laned('a3', 'a')]);
          expect(yield* claimAll(queue)).toEqual(['c2', 'a3']);
        }));

      test('does not lose a place to a lane that is emptied and filled again', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [laned('a0', 'a'), laned('b0', 'b')]);
          expect(yield* backend.remove(queue, 'a0')).toBe('removed');
          yield* backend.add(queue, [laned('a1', 'a')]);
          expect(yield* claimAll(queue)).toEqual(['b0', 'a1']);
        }));

      test('leaves the place of a lane when its only job changes', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const key = { deduplication: { id: 'k', mode: 'debounce' } } as const;
          yield* backend.add(queue, [
            laned('a0', 'a'),
            laned('b0', 'b', { ...key, data: '1' }),
            laned('c0', 'c'),
            laned('d0', 'd'),
          ]);
          expect(yield* backend.changePriority(queue, 'a0', 7)).toBe('changed');
          expect(yield* backend.changeDelay(queue, 'c0', 0)).toBe('changed');
          yield* backend.add(queue, [laned('other', 'b', { ...key, data: '2' })]);
          expect(yield* claimAll(queue)).toEqual(['a0', 'b0', 'c0', 'd0']);
          expect((yield* getJobOrFail(queue, 'b0')).data).toBe('2');
        }));

      test('moves a job that a later dispatch replaces to the lane of that one', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const key = { deduplication: { id: 'k', mode: 'debounce' } } as const;
          yield* backend.add(queue, [laned('a0', 'a', key), laned('b0', 'b'), laned('b1', 'b')]);
          yield* backend.add(queue, [laned('x', 'c', key)]);
          expect((yield* backend.listLanes(queue, { limit: 9 })).map(({ lane }) => lane)).toEqual(['b', 'c']);
          expect(yield* claimAll(queue)).toEqual(['b0', 'a0', 'b1']);
          expect((yield* getJobOrFail(queue, 'a0')).options.lane).toBe('c');
        }));

      test('takes delayed, retried, stalled and copied jobs into their lane', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [laned('a0', 'a', { delayMs: 300 }), laned('b0', 'b'), laned('b1', 'b')]);
          expect((yield* backend.getLane(queue, 'a')).waiting).toBe(0);
          expect(idsOf(yield* claim(queue, 't'))).toEqual(['b0']);
          yield* Effect.sleep('320 millis');
          expect(idsOf(yield* claim(queue, 't'))).toEqual(['b1']);
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a', waiting: 1 });
          yield* release(queue, 'b0', 't');
          expect(yield* backend.getLane(queue, 'b')).toEqual({ ...NO_LANE, lane: 'b', waiting: 1, active: 1 });
          expect(idsOf(yield* claimMany(queue, 'x', 9, 10))).toEqual(['a0', 'b0']);
          yield* Effect.sleep('30 millis');
          expect([...(yield* sweep(queue)).requeued].sort()).toEqual(['a0', 'b0']);
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a', waiting: 1 });
          yield* backend.copyJob(queue, 'a0', 'a1');
          yield* backend.copyJob(queue, 'a0', 'a2');
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a', waiting: 3 });
          expect((yield* claimAll(queue)).slice(2)).toEqual(['a1', 'a2']);
        }));

      test('takes the jobs of a flow into their lanes, a parent once it is due', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.addFlow({
            queue,
            job: laned('parent', 'a'),
            children: [
              { queue, job: laned('one', 'b'), children: [], onFailure: 'fail' },
              { queue, job: laned('two', 'b'), children: [], onFailure: 'fail' },
            ],
          });
          expect(yield* claimAll(queue)).toEqual(['one', 'two']);
          yield* complete(queue, 'one', 't');
          expect((yield* backend.getLane(queue, 'a')).waiting).toBe(0);
          yield* complete(queue, 'two', 't');
          expect(yield* claimAll(queue)).toEqual(['parent']);

          yield* backend.suspend(queue, {
            id: 'parent',
            token: 't',
            key: 'more',
            children: [{ queue, job: laned('three', 'c'), children: [], onFailure: 'fail' }],
          });
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a' });
          expect(yield* claimAll(queue)).toEqual(['three']);
        }));

      test('adds the last of several dispatches to its lane when the running job ends', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const key = { deduplication: { id: 'k', mode: 'keep-last' } } as const;
          yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
          yield* backend.add(queue, [laned('a0', 'a', key)]);
          yield* claim(queue, 't');
          yield* backend.add(queue, [laned('a1', 'a', key)]);
          expect((yield* claim(queue, 't'))._tag).toBe('Empty');
          yield* complete(queue, 'a0', 't');
          expect(idsOf(yield* claim(queue, 't'))).toEqual(['a1']);
        }));

      test('keeps lanes with any name apart, and lists them by code point', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const names = [
            ' ',
            '%2F',
            '%',
            '*',
            '/',
            ';tags=x',
            'A',
            'a',
            'a b',
            'a;b=c',
            'z'.repeat(512),
            'ü',
            '\u{ffff}',
            '😀',
          ];
          yield* backend.add(
            queue,
            names.map((lane, i) => laned(`job-${i}`, lane)),
          );
          expect((yield* backend.listLanes(queue, { limit: 100 })).map(({ lane }) => lane)).toEqual(
            [...names].sort((a, b) =>
              (a.codePointAt(0) ?? 0) === (b.codePointAt(0) ?? 0)
                ? a < b
                  ? -1
                  : 1
                : (a.codePointAt(0) ?? 0) - (b.codePointAt(0) ?? 0),
            ),
          );
          const { jobs } = { jobs: expectClaimedMany(yield* claimMany(queue, 't', 100)) };
          expect(jobs.map((job) => job.options.lane)).toEqual(names);
          yield* Effect.forEach(jobs, ({ id }) => complete(queue, id, 't'));
          expect(yield* backend.listLanes(queue, { limit: 100 })).toEqual([]);
        }));

      for (const lanes of [1, 100, 2_000]) {
        test(`serves a small lane within one round of ${lanes} busy lanes`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const busy = Array.from({ length: lanes }, (_, i) => `busy-${i}`);
            const add = (jobs: ReadonlyArray<NewJob>) =>
              Effect.forEach(
                Array.from({ length: Math.ceil(jobs.length / 1_000) }, (_, i) =>
                  jobs.slice(i * 1_000, (i + 1) * 1_000),
                ),
                (part) => backend.add(queue, part),
              );
            yield* add(busy.flatMap((lane) => jobsOf(`${lane}/`, 3)));
            // Halfway through a round, with a priority that is worth nothing outside its lane.
            const half = Math.floor(lanes / 2);
            yield* half === 0 ? Effect.void : claimMany(queue, 't', half);
            yield* backend.add(queue, [laned('small', 'small', { priority: 1_000 })]);
            const next = idsOf(yield* claimMany(queue, 't', lanes + 1));
            expect(next.at(-1)).toBe('small');
            expect(new Set(next.map((id) => id.split('/')[0])).size).toBe(lanes + 1);
          }));
      }
    });

    describe('concurrency', () => {
      test('lets no more jobs of a lane be active than it says, and serves the others meanwhile', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 2 } });
          expect(yield* backend.getLimits(queue)).toEqual({ perLane: { concurrency: 2 } });
          yield* backend.add(queue, [
            ...jobsOf('a', 5),
            ...jobsOf('b', 1),
            newJob('free0'),
            newJob('free1'),
            newJob('free2'),
          ]);
          expect(idsOf(yield* claimMany(queue, 't', 3))).toEqual(['free0', 'a0', 'b0']);
          expect(idsOf(yield* claimMany(queue, 't', 9))).toEqual(['free1', 'a1', 'free2']);
          expect(yield* claim(queue, 't')).toEqual({ _tag: 'Empty', nextDelayedInMs: undefined });
          yield* complete(queue, 'a1', 't');
          expect(yield* claimAll(queue)).toEqual(['a2']);
          yield* complete(queue, 'a0', 't');
          yield* complete(queue, 'a2', 't');
          expect(yield* claimAll(queue)).toEqual(['a3', 'a4']);
        }));

      test('holds for one lane in place of the default, until it is taken back', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
          yield* backend.setLaneLimits(queue, 'big', { concurrency: 3 });
          yield* backend.setLaneLimits(queue, 'free', {});
          yield* backend.add(queue, [...jobsOf('a', 9), ...jobsOf('big', 9), ...jobsOf('free', 5)]);
          expect(yield* backend.getLane(queue, 'big')).toMatchObject({ waiting: 9, limits: { concurrency: 3 } });
          expect((yield* backend.getLane(queue, 'free')).limits).toEqual({});
          expect((yield* claimAll(queue)).sort()).toEqual(
            ['a0', 'big0', 'big1', 'big2', 'free0', 'free1', 'free2', 'free3', 'free4'].sort(),
          );
          // It is over the default by two then.
          yield* backend.setLaneLimits(queue, 'big', undefined);
          expect((yield* backend.getLane(queue, 'big')).limits).toBeUndefined();
          yield* complete(queue, 'big0', 't');
          yield* complete(queue, 'big1', 't');
          expect(yield* claimAll(queue)).toEqual([]);
          yield* complete(queue, 'big2', 't');
          expect(yield* claimAll(queue)).toEqual(['big3']);
        }));

      test('can be changed for all lanes while jobs run, and wakes a waiter', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
          yield* backend.add(queue, [...jobsOf('b', 5), ...jobsOf('a', 5)]);
          expect(yield* claimAll(queue)).toEqual(['b0', 'a0']);
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          const raise = backend.setLimits(queue, { perLane: { concurrency: 3 } });
          expect(yield* timeWait(waiter, 5_000, raise)).toBeLessThan(2_000);
          // Those that it lets go on come by name.
          expect(yield* claimAll(queue)).toEqual(['a1', 'b1', 'a2', 'b2']);
          yield* backend.setLimits(queue, { perLane: { concurrency: 2 } });
          yield* complete(queue, 'a0', 't');
          expect(yield* claimAll(queue)).toEqual([]);
          yield* complete(queue, 'a1', 't');
          expect(yield* claimAll(queue)).toEqual(['a3']);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.setLimits(queue, {}))).toBeLessThan(2_000);
          expect(yield* claimAll(queue)).toEqual(['a4', 'b3', 'b4']);
        }));

      for (const [ending, end] of Object.entries(ENDINGS)) {
        test(`frees a slot of the lane and wakes a waiter by ${ending}`, (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
            yield* backend.add(queue, [laned('a', 'x'), laned('b', 'x', { priority: 1 })]);
            expect(expectClaimed(yield* claim(queue, 't')).id).toBe('a');
            const waiter = yield* backend.waiter(queue);
            yield* drain(waiter);
            expect((yield* claim(queue, 't2'))._tag).toBe('Empty');
            expect(yield* timeWait(waiter, 5_000, end(queue, 'a'))).toBeLessThan(2_000);
            expectClaimed(yield* claim(queue, 't3'));
            expect(yield* backend.getLane(queue, 'x')).toMatchObject({ active: 1 });
          }));
      }

      test('frees the slot of a job that suspends to wait for children', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 1 } });
          yield* backend.add(queue, jobsOf('a', 2));
          yield* claim(queue, 't');
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect((yield* claim(queue, 't'))._tag).toBe('Empty');
          const suspend = backend.suspend(queue, {
            id: 'a0',
            token: 't',
            key: 'w',
            children: [{ queue, job: laned('child', 'a', { delayMs: 60_000 }), children: [], onFailure: 'fail' }],
          });
          expect(yield* timeWait(waiter, 5_000, suspend)).toBeLessThan(2_000);
          expect(yield* claimAll(queue)).toEqual(['a1']);
        }));

      test('counts a job that is claimed by its id, however long it had to wait', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 2 } });
          yield* backend.add(queue, [laned('late', 'a', { delayMs: 60_000 })]);
          const claimed = yield* backend.claimJobs(queue, ['late'], { token: 'own', lockMs: LOCK_MS });
          expect(claimed.map(({ options }) => options.lane)).toEqual(['a']);
          yield* backend.add(queue, jobsOf('a', 3));
          yield* backend.claimJobs(queue, ['a1'], { token: 'own', lockMs: LOCK_MS });
          expect(yield* backend.getLane(queue, 'a')).toMatchObject({ waiting: 2, active: 2 });
          expect((yield* claim(queue, 't'))._tag).toBe('Empty');
          yield* complete(queue, 'late', 'own');
          expect(yield* claimAll(queue)).toEqual(['a0']);
        }));

      test('holds next to the concurrency of the queue and the limiter of a claim', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { concurrency: 3, perLane: { concurrency: 2 } });
          yield* backend.add(queue, [...jobsOf('a', 5), ...jobsOf('b', 5)]);
          expect(idsOf(yield* claimMany(queue, 't', 9))).toEqual(['a0', 'b0', 'a1']);
          expect((yield* claim(queue, 't'))._tag).toBe('AtCapacity');
          yield* complete(queue, 'a0', 't');
          yield* complete(queue, 'b0', 't');
          const limiter = { max: 1, durationMs: 60_000 };
          const limited = yield* backend.claim(queue, { token: 't', lockMs: LOCK_MS, count: 9, limiter });
          expect(idsOf(limited)).toEqual(['b1']);
          expect(idsOf(yield* claimMany(queue, 't', 9))).toEqual(['a2']);
        }));

      test('counts only what was claimed for the rate of the queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { rate: { max: 3, durationMs: 60_000 }, perLane: { concurrency: 1 } });
          yield* backend.add(queue, jobsOf('a', 5));
          expect(idsOf(yield* claimMany(queue, 't', 9))).toEqual(['a0']);
          yield* backend.add(queue, [...jobsOf('b', 5), ...jobsOf('c', 5), ...jobsOf('d', 5)]);
          expect(idsOf(yield* claimMany(queue, 't', 9))).toEqual(['b0', 'c0']);
          expect((yield* claim(queue, 't'))._tag).toBe('RateLimited');
        }));

      test(
        'holds while many workers claim, settle, crash and cancel at once',
        (queue) =>
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const lanes = ['a', 'b', 'c'];
            const total = 240;
            yield* backend.setLimits(queue, { concurrency: 7, perLane: { concurrency: 2 } });
            yield* backend.setLaneLimits(queue, 'c', { concurrency: 4 });
            yield* backend.add(
              queue,
              Array.from({ length: total }, (_, i) => laned(`job-${i}`, lanes[i % 3])),
            );
            const peaks: Record<string, number> = {};
            const isDone = Effect.map(backend.getCounts(queue), ({ active, waiting }) => active + waiting === 0);
            const work = (worker: number) =>
              Effect.gen(function* () {
                const random = makeRandom(worker);
                for (let turn = 0; !(yield* isDone); turn++) {
                  const token = `${worker}/${turn}`;
                  const result = yield* claimMany(queue, token, 1 + random(4), 100);
                  if (result._tag !== 'Claimed') {
                    yield* sweep(queue, 1_000);
                    yield* Effect.sleep('1 millis');
                    continue;
                  }
                  yield* Effect.forEach(
                    result.jobs,
                    ({ id }) =>
                      Effect.gen(function* () {
                        const kind = random(10);
                        if (kind === 0) {
                          return; // As a worker that crashed.
                        }
                        if (kind === 1) {
                          yield* backend.cancel(queue, id, {});
                        }
                        yield* Effect.ignore(kind === 2 ? release(queue, id, token) : complete(queue, id, token));
                      }),
                    { concurrency: 'unbounded' },
                  );
                }
              });
            const sample = Effect.gen(function* () {
              while (!(yield* isDone)) {
                const active = yield* backend.getJobs(queue, JobState.ACTIVE, { offset: 0, limit: 100 });
                for (const lane of lanes) {
                  const count = active.filter((job) => job.options.lane === lane).length;
                  peaks[lane] = Math.max(peaks[lane] ?? 0, count);
                }
              }
            });
            yield* Effect.all([sample, ...Array.from({ length: 10 }, (_, i) => work(i))], { concurrency: 'unbounded' });
            expect(peaks['a']).toBeLessThanOrEqual(2);
            expect(peaks['b']).toBeLessThanOrEqual(2);
            expect(peaks['c']).toBeLessThanOrEqual(4);
            for (const lane of lanes) {
              expect(yield* backend.getLane(queue, lane)).toMatchObject({ waiting: 0, active: 0 });
            }
          }),
        60_000,
      );
    });

    describe('rate and stops', () => {
      test('lets no more jobs of a lane start in a window, says when to come back, and goes on then', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { rate: { max: 2, durationMs: 500 } } });
          yield* backend.add(queue, [...jobsOf('a', 3), ...jobsOf('b', 1)]);
          expect(idsOf(yield* claimMany(queue, 't', 9))).toEqual(['a0', 'b0', 'a1']);
          const empty = yield* claim(queue, 't');
          const nextInMs = empty._tag === 'Empty' ? (empty.nextDelayedInMs ?? 0) : 0;
          expect(nextInMs).toBeGreaterThan(0);
          expect(nextInMs).toBeLessThanOrEqual(500);
          expect((yield* backend.getLane(queue, 'a')).rateLimitDelay).toBeGreaterThan(0);
          expect((yield* backend.getLane(queue, 'b')).rateLimitDelay).toBe(0);
          // An ended job does not give its place in the window back.
          yield* complete(queue, 'a0', 't');
          expect((yield* claim(queue, 't'))._tag).toBe('Empty');
          yield* Effect.sleep(`${nextInMs + 20} millis`);
          expect(idsOf(yield* claim(queue, 't'))).toEqual(['a2']);
        }));

      test('stops one lane, for longer if asked again, and lets it go on early', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.rateLimitLane(queue, 'a', 60_000);
          yield* backend.rateLimitLane(queue, 'a', 10);
          yield* backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 2)]);
          expect((yield* backend.getLane(queue, 'a')).rateLimitDelay).toBeGreaterThan(50_000);
          expect(yield* claimAll(queue)).toEqual(['b0', 'b1']);
          const empty = yield* claim(queue, 't');
          expect(empty._tag === 'Empty' && empty.nextDelayedInMs).toBeGreaterThan(50_000);
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.clearLaneRateLimit(queue, 'a'))).toBeLessThan(2_000);
          expect(yield* claimAll(queue)).toEqual(['a0', 'a1']);
        }));

      test('starts the window of a lane afresh when it is cleared', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLaneLimits(queue, 'a', { rate: { max: 1, durationMs: 60_000 } });
          yield* backend.add(queue, jobsOf('a', 3));
          expect(yield* claimAll(queue)).toEqual(['a0']);
          yield* backend.clearLaneRateLimit(queue, 'a');
          expect(yield* claimAll(queue)).toEqual(['a1']);
          yield* backend.setLaneLimits(queue, 'a', undefined);
          expect(yield* claimAll(queue)).toEqual(['a2']);
        }));

      test('takes a shorter rate for the window of a lane that is under way, and a longer one for the next', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const setRate = (durationMs: number) => backend.setLaneLimits(queue, 'a', { rate: { max: 1, durationMs } });
          yield* setRate(60_000);
          yield* backend.add(queue, jobsOf('a', 3));
          expect(yield* claimAll(queue)).toEqual(['a0']);
          yield* setRate(50);
          yield* Effect.sleep(80);
          expect(yield* claimAll(queue)).toEqual(['a1']);
          yield* setRate(60_000);
          yield* Effect.sleep(80);
          expect(yield* claimAll(queue)).toEqual(['a2']);
          expect((yield* backend.getLane(queue, 'a')).rateLimitDelay).toBeGreaterThan(50_000);
        }));

      test('stops the lane of a job in the step that puts it back, and no other', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 2), newJob('free')]);
          expect(idsOf(yield* claimMany(queue, 't', 3))).toEqual(['free', 'a0', 'b0']);
          const options = { token: 't', delayMs: 0, reason: 'slow down', isAttempt: false, laneLimitMs: 60_000 };
          yield* backend.retry(queue, { id: 'a0', ...options });
          yield* backend.cancel(queue, 'b0', {});
          expect(yield* backend.retry(queue, { id: 'b0', ...options })).toBe(JobState.CANCELLED);
          yield* backend.retry(queue, { id: 'free', ...options });
          expect(yield* claimAll(queue)).toEqual(['free']);
          expect(yield* backend.getLane(queue, 'a')).toMatchObject({ waiting: 2, active: 0 });
          expect((yield* backend.getLane(queue, 'b')).rateLimitDelay).toBeGreaterThan(50_000);
          expect(yield* backend.getRateLimitDelay(queue)).toBe(0);
        }));
    });

    describe('pause', () => {
      test('stops one lane until it is resumed, also while it has no jobs, and wakes a waiter', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.pauseLane(queue, 'a');
          yield* backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 1)]);
          expect(yield* claimAll(queue)).toEqual(['b0']);
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a', waiting: 2, isPaused: true });
          const waiter = yield* backend.waiter(queue);
          yield* drain(waiter);
          expect(yield* timeWait(waiter, 5_000, backend.resumeLane(queue, 'a'))).toBeLessThan(2_000);
          expect(yield* claimAll(queue)).toEqual(['a0', 'a1']);
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a', active: 2 });
        }));

      test('of the queue stops every lane, and leaves their places', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [...jobsOf('b', 2), ...jobsOf('a', 2)]);
          expect(idsOf(yield* claim(queue, 't'))).toEqual(['b0']);
          yield* backend.pause(queue);
          expect((yield* claim(queue, 't'))._tag).toBe('Paused');
          yield* backend.resume(queue);
          expect(yield* claimAll(queue)).toEqual(['a0', 'b1', 'a1']);
        }));
    });

    describe('reading', () => {
      test('lists the lanes with waiting jobs a page at a time, with their counts', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [...jobsOf('c', 2), ...jobsOf('a', 1), ...jobsOf('b', 3), ...jobsOf('d', 1)]);
          yield* backend.setLaneLimits(queue, 'b', { concurrency: 7 });
          expect(idsOf(yield* claimMany(queue, 't', 3))).toEqual(['c0', 'a0', 'b0']);
          expect(yield* backend.listLanes(queue, { limit: 2 })).toEqual([
            { ...NO_LANE, lane: 'b', waiting: 2, active: 1, limits: { concurrency: 7 } },
            { ...NO_LANE, lane: 'c', waiting: 1, active: 1 },
          ]);
          expect(yield* backend.listLanes(queue, { after: 'c', limit: 2 })).toEqual([
            { ...NO_LANE, lane: 'd', waiting: 1 },
          ]);
          expect(yield* backend.listLanes(queue, { after: 'd', limit: 2 })).toEqual([]);
          expect(yield* backend.getLane(queue, 'a')).toEqual({ ...NO_LANE, lane: 'a', active: 1 });
          expect(yield* backend.getLane(queue, 'never')).toEqual({ ...NO_LANE, lane: 'never' });
        }));

      test('has the waiting jobs of lanes in every list and count of waiting jobs, behind the others', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, [
            laned('a1', 'a', { priority: 1 }),
            laned('b0', 'b'),
            newJob('free0', { priority: 5 }),
            laned('a0', 'a'),
            newJob('free1', { priority: 5 }),
          ]);
          const all = ['free0', 'free1', 'b0', 'a0', 'a1'];
          const list = (offset: number, limit: number, order: 'asc' | 'desc' = 'asc') =>
            Effect.map(backend.getJobs(queue, JobState.WAITING, { offset, limit, order }), (found) =>
              found.map((job) => job.id),
            );
          expect(yield* list(0, 10)).toEqual(all);
          expect(yield* list(1, 2)).toEqual(all.slice(1, 3));
          expect(yield* list(3, 2)).toEqual(all.slice(3, 5));
          expect(yield* list(5, 2)).toEqual([]);
          expect(yield* list(0, 10, 'desc')).toEqual(all.toReversed());
          expect(yield* list(2, 2, 'desc')).toEqual(all.toReversed().slice(2, 4));
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, waiting: 5 });
          expect(yield* backend.getCountsByPriority(queue)).toEqual([
            { priority: 0, count: 2 },
            { priority: 1, count: 1 },
            { priority: 5, count: 2 },
          ]);
          yield* Effect.sleep('30 millis');
          const [overview] = yield* backend.getOverviews([queue]);
          expect(overview?.counts.waiting).toBe(5);
          expect(overview?.oldestWaitingMs).toBeGreaterThanOrEqual(25);
          const found = yield* backend.search(queue, { state: JobState.WAITING, order: 'asc', limit: 10 });
          expect(found.jobs.map((job) => job.id).sort()).toEqual([...all].sort());
          expect((yield* getJobOrFail(queue, 'a0')).options).toEqual({ ...OPTIONS, lane: 'a' });
        }));

      test('says how long the oldest job of a lane has waited', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.add(queue, jobsOf('a', 1));
          yield* Effect.sleep('40 millis');
          const [overview] = yield* backend.getOverviews([queue]);
          expect(overview?.oldestWaitingMs).toBeGreaterThanOrEqual(35);
        }));
    });

    describe('books', () => {
      test('are kept by draining, cleaning, removing and cancelling waiting jobs', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const fill = backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 2), newJob('free')]);
          const lanes = Effect.map(backend.listLanes(queue, { limit: 9 }), (list) =>
            list.map(({ lane, waiting }) => [lane, waiting]),
          );
          yield* fill;
          expect(yield* backend.drain(queue, {})).toBe(5);
          expect(yield* lanes).toEqual([]);
          yield* fill;
          expect(yield* backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0 })).toBe(5);
          expect(yield* lanes).toEqual([]);
          yield* fill;
          expect(yield* backend.removeMany(queue, ['a0', 'b0', 'b1'])).toEqual(['removed', 'removed', 'removed']);
          expect(yield* lanes).toEqual([['a', 1]]);
          expect(yield* backend.cancel(queue, 'a1', {})).toBe('cancelled');
          expect(yield* lanes).toEqual([]);
          expect(yield* backend.retryJob(queue, 'a1')).toBe('retried');
          expect(yield* backend.changeDelay(queue, 'a1', 60_000)).toBe('changed');
          expect(yield* lanes).toEqual([]);
          expect(yield* backend.promote(queue, 'a1')).toBe('promoted');
          expect(yield* lanes).toEqual([['a', 1]]);
          expect(yield* claimAll(queue)).toEqual(['free', 'a1']);
          yield* fail(queue, 'a1', 't');
          expect(yield* backend.retryJobs(queue, { state: JobState.FAILED })).toBe(1);
          expect(yield* lanes).toEqual([['a', 1]]);
        }));

      test('are gone with the queue', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* backend.setLimits(queue, { perLane: { concurrency: 1, rate: { max: 1, durationMs: 60_000 } } });
          yield* backend.setLaneLimits(queue, 'a', { rate: { max: 1, durationMs: 60_000 } });
          yield* backend.pauseLane(queue, 'b');
          yield* backend.rateLimitLane(queue, 'c', 60_000);
          yield* backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 2), ...jobsOf('c', 2)]);
          expect(yield* claimAll(queue)).toEqual(['a0']);
          yield* backend.obliterate(queue);
          for (const lane of ['a', 'b', 'c']) {
            expect(yield* backend.getLane(queue, lane)).toEqual({ ...NO_LANE, lane });
          }
          yield* backend.add(queue, [...jobsOf('a', 2), ...jobsOf('b', 1), ...jobsOf('c', 1)]);
          expect(yield* claimAll(queue)).toEqual(['a0', 'b0', 'c0', 'a1']);
        }));

      for (const seed of [1, 2, 3]) {
        test(
          `agree with all the jobs after hundreds of random changes, seed ${seed}`,
          (queue) =>
            Effect.gen(function* () {
              const backend = yield* QueueBackend;
              const random = makeRandom(seed);
              const lanes = ['a', 'b', 'c', undefined];
              const pick = <A>(values: ReadonlyArray<A>) => values[random(values.length)] as A;
              const held = new Map<string, string>();
              const limits: Record<string, number> = { a: 2, b: 1, c: 3 };
              yield* backend.setLimits(queue, { perLane: { concurrency: 2 } });
              yield* backend.setLaneLimits(queue, 'b', { concurrency: 1 });
              yield* backend.setLaneLimits(queue, 'c', { concurrency: 3 });
              const id = () => `job-${random(30)}`;
              const key = () =>
                random(4) === 0
                  ? { deduplication: { id: pick(['k1', 'k2']), mode: pick(['debounce', 'keep-last'] as const) } }
                  : {};
              const settle = (
                settlement: (id: string, token: string) => Effect.Effect<unknown, unknown, QueueBackend>,
              ) => {
                const [entry] = [...held];
                if (entry === undefined) {
                  return Effect.void;
                }
                held.delete(entry[0]);
                return Effect.ignore(settlement(...entry));
              };
              const changes: ReadonlyArray<() => Effect.Effect<unknown, unknown, QueueBackend>> = [
                () =>
                  backend.add(queue, [
                    laned(id(), pick(lanes), { delayMs: pick([0, 0, 1, 60_000]), priority: random(3), ...key() }),
                  ]),
                () => backend.add(queue, [laned(id(), pick(lanes), key()), laned(id(), pick(lanes))]),
                () =>
                  Effect.map(claimMany(queue, `t${held.size}`, 1 + random(4), pick([1, 60_000])), (result) => {
                    for (const job of result._tag === 'Claimed' ? result.jobs : []) {
                      held.set(job.id, `t${held.size}`);
                    }
                  }),
                () => settle((job, token) => complete(queue, job, token, pick([true, false, { count: 1 }]))),
                () => settle((job, token) => fail(queue, job, token)),
                () =>
                  settle((job, token) =>
                    backend.retry(queue, {
                      id: job,
                      token,
                      delayMs: pick([0, 1]),
                      reason: undefined,
                      isAttempt: true,
                      laneLimitMs: pick([0, 0, 2]),
                    }),
                  ),
                () => backend.remove(queue, id(), { children: random(2) === 0 }),
                () => backend.removeMany(queue, [id(), id()]),
                () => backend.cancel(queue, id(), {}),
                () => backend.retryJob(queue, id()),
                () => backend.retryJobs(queue, { state: JobState.FAILED, limit: 2 }),
                () => backend.promote(queue, id()),
                () => backend.promoteAll(queue),
                () => backend.changeDelay(queue, id(), pick([0, 1, 60_000])),
                () => backend.changePriority(queue, id(), random(4)),
                () => backend.copyJob(queue, id(), id()),
                () => sweep(queue, pick([0, 5])),
                () => (random(8) === 0 ? backend.drain(queue, { delayed: random(2) === 0 }) : Effect.void),
                () =>
                  random(8) === 0 ? backend.clean(queue, { state: JobState.WAITING, olderThanMs: 0 }) : Effect.void,
                () => backend.pauseLane(queue, pick(['a', 'b'])),
                () => backend.resumeLane(queue, pick(['a', 'b'])),
                () =>
                  backend.addFlow({
                    queue,
                    job: laned(id(), pick(lanes)),
                    children: [
                      {
                        queue,
                        job: laned(`${id()}-child`, pick(lanes)),
                        children: [],
                        onFailure: pick(['fail', 'ignore']),
                      },
                    ],
                  }),
              ];
              const countOf = (jobs: ReadonlyArray<JobRecord>, lane: string) =>
                jobs.filter((job) => job.options.lane === lane).length;
              for (let step = 0; step < 400; step++) {
                yield* pick(changes)();
                if (step % 4 !== 0) {
                  continue;
                }
                const page = { offset: 0, limit: 1_000 };
                const waiting = yield* backend.getJobs(queue, JobState.WAITING, page);
                const active = yield* backend.getJobs(queue, JobState.ACTIVE, page);
                const expected = ['a', 'b', 'c'].map((lane) => ({
                  lane,
                  waiting: countOf(waiting, lane),
                  active: countOf(active, lane),
                }));
                const listed = yield* backend.listLanes(queue, { limit: 10 });
                expect(listed.map(({ active, lane, waiting }) => ({ lane, waiting, active }))).toEqual(
                  expected.filter((lane) => lane.waiting > 0),
                );
                for (const { active: count, lane } of expected) {
                  expect((yield* backend.getLane(queue, lane)).active).toBe(count);
                  expect(count).toBeLessThanOrEqual(limits[lane] ?? 0);
                }
              }
              // Whatever is left can be claimed once nothing holds it back, so no lane was forgotten.
              yield* backend.setLimits(queue, {});
              for (const lane of ['a', 'b', 'c']) {
                yield* backend.resumeLane(queue, lane);
                yield* backend.setLaneLimits(queue, lane, undefined);
                yield* backend.clearLaneRateLimit(queue, lane);
              }
              yield* backend.promoteAll(queue);
              const { waiting } = yield* backend.getCounts(queue);
              expect(yield* claimAll(queue, 3)).toHaveLength(waiting);
              expect((yield* backend.getCounts(queue)).waiting).toBe(0);
            }),
          60_000,
        );
      }
    });
  });
}
