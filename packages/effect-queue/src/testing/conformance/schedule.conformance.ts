import { Effect } from 'effect';
import type { Scope } from 'effect';
import type {
  DueSchedule,
  Firing,
  FiringOutcome,
  ScheduleGroupVersion,
  SchedulePut,
} from '../../backend/contract/schedule.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import { JobState } from '../../job/job.type.ts';
import {
  claim,
  claimMany,
  collectEvents,
  complete,
  expectClaimed,
  expectClaimedMany,
  getJobOrFail,
  idsIn,
  OPTIONS,
  summarize,
  timeWait,
  NO_JOBS,
} from './step.util.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const HOUR = 3_600_000;

function newSchedule(id: string, overrides: Partial<SchedulePut> = {}): SchedulePut {
  return {
    id,
    ifRevision: 0,
    dueAt: 'now',
    isPaused: false,
    timing: { everyMs: HOUR },
    data: JSON.stringify({ id }),
    options: OPTIONS,
    priority: 0,
    ...overrides,
  };
}

function put(queue: string, puts: ReadonlyArray<SchedulePut>, group?: ScheduleGroupVersion) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.putSchedules(queue, puts, group));
}

function read(queue: string, id: string) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getSchedules(queue, [id])).pipe(
    Effect.map(({ schedules: [schedule] }) => {
      if (schedule === undefined) {
        throw new Error(`schedule ${id} does not exist`);
      }
      return schedule;
    }),
  );
}

/** The schedules that are due, as a worker sees them before it fires them. */
function look(queue: string, page = { limit: 100, spread: 0 }) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getDueSchedules(queue, page));
}

function toFiring({ dueAt, id, revision }: DueSchedule, overrides: Partial<Firing> = {}): Firing {
  return { id, revision, dueAt, nextAt: dueAt + HOUR, isSkipped: false, ...overrides };
}

function fire(queue: string, firings: ReadonlyArray<Firing>) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.fireSchedules(queue, firings));
}

function outcomesOf(queue: string, firings: ReadonlyArray<Firing>) {
  return Effect.map(fire(queue, firings), ({ outcomes }) => outcomes);
}

/** A schedule that is due, and the firing of it that a worker is about to send. */
function aboutToFire(queue: string, overrides: Partial<SchedulePut> = {}) {
  return Effect.gen(function* () {
    expect(yield* put(queue, [newSchedule('nightly', overrides)])).toEqual({ _tag: 'Stored', removed: [] });
    const [due] = (yield* look(queue)).schedules;
    if (due === undefined) {
      throw new Error('the schedule is not due');
    }
    return { due, firing: toFiring(due) };
  });
}

export function scheduleConformance({ describe, it, name }: Suite): void {
  describe(`schedules on ${name}`, () => {
    function test(
      title: string,
      body: (queue: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
      timeout = 20_000,
    ) {
      it(title, body(uniqueQueueName('schedule')), timeout);
    }

    describe('storing', () => {
      test('gives back everything it was given', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const timing = {
            cron: '*/5 3 * * 1-5',
            timeZone: 'Europe/Berlin',
            startAt: 1,
            endAt: 8.64e15,
            limit: 7,
            maxLatenessMs: 60_000,
          };
          const now = yield* backend.time(queue);
          const full = newSchedule('naïve/id;with=all 100%:😀', {
            timing,
            dueAt: now + HOUR,
            data: '{"text":"line\\nbreak; and = signs"}',
            options: { ...OPTIONS, removeOnComplete: { age: 5, count: 3 }, removeOnCancel: true },
            priority: 12,
            isLifo: true,
            jobName: 'send:mail',
            tags: { metadata: { tenant: 'a,b;c%', source: '' }, index: ['tenant'], name: 'send:mail' },
            deduplication: { id: 'key', mode: 'throttle', ttlMs: 5_000, isExtended: true },
          });
          const plain = newSchedule('plain', { dueAt: 8.64e15, deduplication: { id: 'k', mode: 'keep-last' } });
          expect(yield* put(queue, [full, plain])).toEqual({ _tag: 'Stored', removed: [] });

          const answer = yield* backend.getSchedules(queue, ['none', full.id, 'plain']);
          expect(answer.now).toBeGreaterThanOrEqual(now);
          const { ifRevision: _, ...stored } = full;
          expect(answer.schedules[0]).toBeUndefined();
          expect(answer.schedules[1]).toEqual({
            ...stored,
            revision: expect.any(Number) as number,
            runs: 0,
            createdAt: expect.any(Number) as number,
          });
          expect(answer.schedules[1]?.createdAt).toBeGreaterThanOrEqual(now);
          expect(answer.schedules[2]).toMatchObject({
            dueAt: 8.64e15,
            deduplication: { id: 'k', mode: 'keep-last' },
          });
          expect(answer.schedules[2]?.jobName).toBeUndefined();
          expect(answer.schedules[2]?.isLifo).toBeUndefined();
        }));

      test('replaces every part of a schedule but its runs and its group', (queue) =>
        Effect.gen(function* () {
          const { firing } = yield* aboutToFire(queue, {
            jobName: 'old',
            deduplication: { id: 'key', mode: 'until-finished' },
          });
          yield* put(queue, [newSchedule('member')], { name: 'g', version: undefined });
          yield* fire(queue, [firing]);
          const before = yield* read(queue, 'nightly');
          const changed = newSchedule('nightly', { ifRevision: before.revision, dueAt: undefined, isPaused: true });
          expect(yield* put(queue, [changed])).toEqual({ _tag: 'Stored', removed: [] });
          const after = yield* read(queue, 'nightly');
          expect(after).toMatchObject({
            runs: 1,
            lastDueAt: firing.dueAt,
            createdAt: before.createdAt,
            isPaused: true,
          });
          expect(after.jobName).toBeUndefined();
          expect(after.deduplication).toBeUndefined();
          expect(after.dueAt).toBeUndefined();
          expect(after.revision).toBeGreaterThan(before.revision);

          const member = yield* read(queue, 'member');
          yield* put(queue, [newSchedule('member', { ifRevision: member.revision })]);
          expect((yield* read(queue, 'member')).group).toBe('g');
        }));

      test('writes all of them or none', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          yield* put(queue, [newSchedule('b')]);
          expect(yield* put(queue, [newSchedule('a'), newSchedule('b'), newSchedule('c')])).toEqual({
            _tag: 'Conflict',
          });
          expect((yield* backend.listSchedules(queue, { limit: 10 })).map(({ id }) => id)).toEqual(['b']);
        }));

      test('refuses a revision that is not the current one, and a due time that has passed', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const conflict = { _tag: 'Conflict' };
          expect(yield* put(queue, [newSchedule('a', { ifRevision: 1 })])).toEqual(conflict);
          const now = yield* backend.time(queue);
          expect(yield* put(queue, [newSchedule('a', { dueAt: now - 1 })])).toEqual(conflict);
          yield* put(queue, [newSchedule('a')]);
          const { dueAt, revision } = yield* read(queue, 'a');
          expect(yield* put(queue, [newSchedule('a')])).toEqual(conflict);
          expect(yield* put(queue, [newSchedule('a', { ifRevision: revision + 1 })])).toEqual(conflict);
          expect(yield* put(queue, [newSchedule('a', { ifRevision: revision, dueAt: now - 1 })])).toEqual(conflict);
          // It is due since then, and stays so.
          expect(yield* put(queue, [newSchedule('a', { ifRevision: revision, dueAt })])).toMatchObject({
            _tag: 'Stored',
          });
        }));

      test('creates a schedule once when several do so together', (queue) =>
        Effect.gen(function* () {
          const results = yield* Effect.forEach(
            Array.from({ length: 10 }, (_, i) => `{"from":${i}}`),
            (data) => put(queue, [newSchedule('a', { data }), newSchedule('b', { data })]),
            { concurrency: 'unbounded' },
          );
          expect(results.filter(({ _tag }) => _tag === 'Stored')).toHaveLength(1);
          expect(results.filter(({ _tag }) => _tag === 'Conflict')).toHaveLength(9);
        }));

      test('lists pages in order of the ids, also of one group', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 25 }, (_, i) => `s-${String(i).padStart(2, '0')}`);
          yield* put(
            queue,
            ids.toReversed().map((id) => newSchedule(id)),
          );
          yield* put(queue, [newSchedule('😀'), newSchedule('\uFFFD'), newSchedule('Z')], {
            name: 'g',
            version: undefined,
          });
          const page = (after: string | undefined, group?: string) =>
            Effect.map(backend.listSchedules(queue, { after, group, limit: 10 }), (found) => found.map(({ id }) => id));
          expect(yield* page(undefined)).toEqual(['Z', ...ids.slice(0, 9)]);
          expect(yield* page('s-08')).toEqual(ids.slice(9, 19));
          expect(yield* page('s-18')).toEqual([...ids.slice(19), '\uFFFD', '😀']);
          expect(yield* page('😀')).toEqual([]);
          expect(yield* page(undefined, 'g')).toEqual(['Z', '\uFFFD', '😀']);
          expect(yield* page('Z', 'g')).toEqual(['\uFFFD', '😀']);
          expect(yield* page(undefined, 'none')).toEqual([]);
        }));
    });

    describe('a claim', () => {
      test('says when the first schedule is due, whatever else it finds', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect((yield* claim(queue, 't')).nextScheduleInMs).toBeUndefined();
          const now = yield* backend.time(queue);
          yield* put(queue, [
            newSchedule('later', { dueAt: now + 2 * HOUR }),
            newSchedule('next', { dueAt: now + HOUR }),
          ]);
          const expectNext = (nextInMs: number | undefined) => {
            expect(nextInMs).toBeGreaterThan(HOUR - 60_000);
            expect(nextInMs).toBeLessThanOrEqual(HOUR);
          };
          const empty = yield* claim(queue, 't');
          expect(empty._tag).toBe('Empty');
          expectNext(empty.nextScheduleInMs);
          yield* backend.add(queue, [
            { id: 'a', data: '{}', options: OPTIONS, priority: 0, delayMs: 0 },
            { id: 'b', data: '{}', options: OPTIONS, priority: 0, delayMs: 0 },
          ]);
          const limiter = { max: 1, durationMs: 60_000 };
          const claimed = yield* backend.claim(queue, { token: 't', lockMs: 5_000, limiter });
          expect(expectClaimed(claimed).id).toBe('a');
          expectNext(claimed.nextScheduleInMs);
          const limited = yield* backend.claim(queue, { token: 't', lockMs: 5_000, limiter });
          expect(limited._tag).toBe('RateLimited');
          expectNext(limited.nextScheduleInMs);
          yield* backend.setLimits(queue, { concurrency: 1 });
          const full = yield* claim(queue, 't');
          expect(full._tag).toBe('AtCapacity');
          expectNext(full.nextScheduleInMs);
          yield* backend.setLimits(queue, { concurrency: 2 });
          const filling = yield* claim(queue, 't');
          expect(expectClaimed(filling).id).toBe('b');
          expectNext(filling.nextScheduleInMs);
          yield* backend.add(queue, [{ id: 'c', data: '{}', options: OPTIONS, priority: 0, delayMs: 0 }]);
          yield* backend.rateLimit(queue, 60_000);
          const stopped = yield* claim(queue, 't');
          expect(stopped).toMatchObject({ _tag: 'RateLimited', isQueueWide: true });
          expectNext(stopped.nextScheduleInMs);
          yield* backend.pause(queue);
          const paused = yield* claim(queue, 't');
          expect(paused._tag).toBe('Paused');
          expectNext(paused.nextScheduleInMs);

          yield* backend.removeSchedule(queue, 'next');
          expect((yield* claim(queue, 't')).nextScheduleInMs).toBeGreaterThan(HOUR);
          yield* put(queue, [newSchedule('due')]);
          expect((yield* claim(queue, 't')).nextScheduleInMs).toBe(0);
          yield* backend.pauseSchedule(queue, 'due');
          yield* backend.removeSchedule(queue, 'later');
          expect((yield* claim(queue, 't')).nextScheduleInMs).toBeUndefined();
        }));

      test('is made by a sleeping worker once a schedule is stored, also while the queue is paused', (queue) =>
        Effect.scoped(
          Effect.gen(function* () {
            const backend = yield* QueueBackend;
            const waiter = yield* backend.waiter(queue);
            expect(yield* timeWait(waiter, 5_000, put(queue, [newSchedule('a')]))).toBeLessThan(2_000);
            yield* backend.pause(queue);
            yield* waiter.await(20);
            expect(yield* timeWait(waiter, 5_000, put(queue, [newSchedule('b')]))).toBeLessThan(2_000);
          }),
        ));
    });

    describe('firing', () => {
      test('adds the job of the due time and moves on to the next', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { due, firing } = yield* aboutToFire(queue, { priority: 3, data: '{"x":1}' });
          const events = yield* collectEvents(queue, 1);
          const { nextInMs, outcomes } = yield* fire(queue, [firing]);
          expect(outcomes).toEqual(['added']);
          expect(nextInMs).toBeGreaterThan(HOUR - 60_000);
          expect(nextInMs).toBeLessThanOrEqual(HOUR);
          const id = `nightly:${due.dueAt}`;
          expect(summarize(yield* events)).toEqual([['added', id, undefined]]);
          expect(yield* getJobOrFail(queue, id)).toMatchObject({
            state: JobState.WAITING,
            data: '{"x":1}',
            priority: 3,
            options: { ...OPTIONS, schedule: { id: 'nightly', dueAt: due.dueAt } },
          });
          expect(yield* read(queue, 'nightly')).toMatchObject({
            dueAt: due.dueAt + HOUR,
            runs: 1,
            lastDueAt: due.dueAt,
          });
          expect(expectClaimed(yield* claim(queue, 't')).options.schedule).toEqual({
            id: 'nightly',
            dueAt: due.dueAt,
          });
          expect((yield* look(queue)).schedules).toEqual([]);
          expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, active: 1 });
        }));

      test('adds jobs that a search finds by the tags of the schedule, also one that was triggered', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const tags = { metadata: { tenant: 'a;b', source: 'x' }, index: ['tenant'], name: 'mail' };
          const options = { ...OPTIONS, removeOnCancel: true, timeoutMs: 5_000 };
          const { due, firing } = yield* aboutToFire(queue, { tags, options });
          yield* fire(queue, [firing]);
          yield* backend.triggerSchedule(queue, 'nightly', 'by-hand');
          for (const query of [{ name: 'mail' }, { metadata: { tenant: 'a;b' } }]) {
            const { jobs } = yield* backend.search(queue, { ...query, order: 'asc', limit: 10 });
            expect(jobs.map(({ id }) => id).toSorted()).toEqual(['by-hand', `nightly:${due.dueAt}`]);
            expect(jobs.map(({ metadata }) => metadata)).toEqual([tags.metadata, tags.metadata]);
            expect(jobs.map((job) => job.options)).toEqual(
              jobs.map((job) => ({ ...options, schedule: { id: 'nightly', dueAt: job.options.schedule?.dueAt } })),
            );
          }
        }));

      test('wakes a sleeping worker for the job', (queue) =>
        Effect.scoped(
          Effect.gen(function* () {
            const { firing } = yield* aboutToFire(queue);
            const waiter = yield* (yield* QueueBackend).waiter(queue);
            yield* Effect.andThen(waiter.await(20), waiter.await(20));
            expect(yield* timeWait(waiter, 5_000, fire(queue, [firing]))).toBeLessThan(2_000);
          }),
        ));

      test('gives one job when it is repeated, though the job is done and gone', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { due, firing } = yield* aboutToFire(queue);
          expect(yield* outcomesOf(queue, [firing])).toEqual(['added']);
          const job = expectClaimed(yield* claim(queue, 't'));
          yield* complete(queue, job.id, 't', true);
          expect(yield* outcomesOf(queue, [firing])).toEqual(['refused']);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          expect(yield* read(queue, 'nightly')).toMatchObject({ runs: 1, dueAt: due.dueAt + HOUR });
        }));

      test('gives one job per due time when many workers fire together', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const ids = Array.from({ length: 50 }, (_, i) => `s-${i}`);
          yield* put(
            queue,
            ids.map((id) => newSchedule(id)),
          );
          const { schedules } = yield* look(queue);
          const firings = schedules.map((due) => toFiring(due));
          // Some the other way round, which would deadlock if they waited for each other.
          const workers = Array.from({ length: 8 }, (_, i) => (i % 2 === 0 ? firings : firings.toReversed()));
          const all: Array<FiringOutcome> = [];
          // Until all are fired: two that are in each other's way may both leave some.
          for (let round = 0; round < 20 && all.length < 50; round++) {
            const outcomes = yield* Effect.forEach(workers, (mine) => outcomesOf(queue, mine), {
              concurrency: 'unbounded',
            });
            all.push(...outcomes.flat().filter((outcome) => outcome !== 'refused'));
          }
          expect(all).toEqual(ids.map(() => 'added'));
          expect((yield* backend.getCounts(queue)).waiting).toBe(50);
        }));

      test('of one that was changed, paused, removed or made again does nothing', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { firing: first, due } = yield* aboutToFire(queue);
          // Changed, and due at the same time as before.
          yield* put(queue, [newSchedule('nightly', { ifRevision: due.revision, dueAt: due.dueAt, data: '"new"' })]);
          expect(yield* outcomesOf(queue, [first])).toEqual(['refused']);

          const changed = (yield* look(queue)).schedules.map((schedule) => toFiring(schedule));
          yield* backend.pauseSchedule(queue, 'nightly');
          expect(yield* outcomesOf(queue, changed)).toEqual(['refused']);

          yield* backend.removeSchedule(queue, 'nightly');
          expect(yield* outcomesOf(queue, changed)).toEqual(['refused']);

          yield* put(queue, [newSchedule('nightly')]);
          expect(yield* outcomesOf(queue, [first])).toEqual(['refused']);
          expect(yield* outcomesOf(queue, changed)).toEqual(['refused']);
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
          const again = (yield* look(queue)).schedules.map((schedule) => toFiring(schedule));
          expect(yield* outcomesOf(queue, again)).toEqual(['added']);
        }));

      test('makes a change that was worked out before it start over', (queue) =>
        Effect.gen(function* () {
          const { due, firing } = yield* aboutToFire(queue);
          yield* fire(queue, [firing]);
          const stale = newSchedule('nightly', { ifRevision: due.revision, dueAt: due.dueAt });
          expect(yield* put(queue, [stale])).toEqual({ _tag: 'Conflict' });
          expect(yield* put(queue, [stale], { name: 'g', version: 1 })).toEqual({ _tag: 'Conflict' });
          expect((yield* look(queue)).schedules).toEqual([]);
        }));

      test('goes on without a job for a run that is skipped', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { due, firing } = yield* aboutToFire(queue);
          expect(yield* outcomesOf(queue, [{ ...firing, isSkipped: true }])).toEqual(['skipped']);
          const schedule = yield* read(queue, 'nightly');
          expect(schedule).toMatchObject({ runs: 0, dueAt: due.dueAt + HOUR });
          expect(schedule.lastDueAt).toBeUndefined();
          expect(yield* backend.getCounts(queue)).toEqual(NO_JOBS);
        }));

      test('leaves a schedule that has ended without a due time', (queue) =>
        Effect.gen(function* () {
          const { firing } = yield* aboutToFire(queue);
          expect(yield* fire(queue, [{ ...firing, nextAt: undefined }])).toEqual({ outcomes: ['added'] });
          const schedule = yield* read(queue, 'nightly');
          expect(schedule.dueAt).toBeUndefined();
          expect(schedule).toMatchObject({ runs: 1, isPaused: false });
          expect((yield* claim(queue, 't')).nextScheduleInMs).toBeUndefined();
        }));

      test('puts the job in front of its priority if the schedule says so', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { due, firing } = yield* aboutToFire(queue, { priority: 3, isLifo: true });
          yield* backend.add(queue, [
            { id: 'same', data: '1', options: OPTIONS, priority: 3, delayMs: 0 },
            { id: 'first', data: '1', options: OPTIONS, priority: 0, delayMs: 0 },
          ]);
          yield* fire(queue, [firing]);
          yield* backend.triggerSchedule(queue, 'nightly', 'triggered');
          const waiting = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 10 });
          expect(waiting.map(({ id }) => id)).toEqual(['first', 'triggered', `nightly:${due.dueAt}`, 'same']);
          expect(waiting[2]?.priority).toBe(3);
        }));

      test('adds no second job while the last one holds the deduplication key', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { due, firing } = yield* aboutToFire(queue, { deduplication: { id: 'one', mode: 'until-finished' } });
          // Due again at once, as after a missed run.
          expect(yield* outcomesOf(queue, [{ ...firing, nextAt: due.dueAt }])).toEqual(['added']);
          const again = (yield* look(queue)).schedules.map((schedule) => toFiring(schedule, { nextAt: due.dueAt + 1 }));
          yield* backend.add(queue, [{ id: 'other', data: '1', options: OPTIONS, priority: 0, delayMs: 0 }]);
          expect(yield* outcomesOf(queue, again)).toEqual(['absorbed']);
          expect((yield* backend.getCounts(queue)).waiting).toBe(2);
          expect((yield* read(queue, 'nightly')).runs).toBe(2);

          const job = expectClaimed(yield* claim(queue, 't'));
          yield* complete(queue, job.id, 't');
          yield* Effect.sleep('5 millis');
          const later = (yield* look(queue)).schedules.map((schedule) => toFiring(schedule));
          expect(yield* outcomesOf(queue, later)).toEqual(['added']);
        }));

      test('returns an outcome per firing, in order', (queue) =>
        Effect.gen(function* () {
          yield* put(
            queue,
            ['a', 'b', 'c'].map((id) => newSchedule(id)),
          );
          const [a, b, c] = (yield* look(queue)).schedules;
          if (a === undefined || b === undefined || c === undefined) {
            throw new Error('three schedules should be due');
          }
          const first = toFiring(c);
          const firings = [first, toFiring(b, { revision: 999 }), toFiring(a, { isSkipped: true })];
          expect(yield* outcomesOf(queue, [...firings, { ...first, id: 'none' }])).toEqual([
            'added',
            'refused',
            'skipped',
            'refused',
          ]);
          expect(yield* fire(queue, [])).toMatchObject({ outcomes: [], nextInMs: 0 });
        }));
    });

    describe('the due schedules', () => {
      test('come with what a worker needs to fire them, and no more', (queue) =>
        Effect.gen(function* () {
          yield* put(queue, [newSchedule('a', { dueAt: 'now', jobName: 'named' })]);
          const { schedules } = yield* look(queue);
          const { dueAt, revision, timing } = yield* read(queue, 'a');
          expect(schedules).toEqual([{ id: 'a', revision, runs: 0, timing, jobName: 'named', dueAt }]);
        }));

      test('come longest due first, in pages that can start further on', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const now = yield* backend.time(queue);
          const ids = Array.from({ length: 30 }, (_, i) => `s-${String(29 - i).padStart(2, '0')}`);
          yield* put(
            queue,
            ids.map((id, i) => newSchedule(id, { dueAt: now + 200 + i, jobName: 'x' })),
          );
          yield* put(queue, [newSchedule('later', { dueAt: now + HOUR })]);
          expect((yield* look(queue)).schedules).toEqual([]);
          yield* Effect.sleep('300 millis');
          const page = (limit: number, spread: number) =>
            Effect.map(look(queue, { limit, spread }), ({ schedules }) => schedules.map(({ id }) => id));
          expect(yield* page(10, 0)).toEqual(ids.slice(0, 10));
          expect(yield* page(10, 0.5)).toEqual(ids.slice(10, 20));
          expect(yield* page(10, 1)).toEqual(ids.slice(20));
          expect(yield* page(100, 0.7)).toEqual(ids);
          const { now: at, nextInMs, schedules } = yield* look(queue);
          expect(nextInMs).toBe(0);
          expect(at).toBeGreaterThan(now);
          expect(schedules[0]).toMatchObject({ dueAt: now + 200, runs: 0, timing: { everyMs: HOUR }, jobName: 'x' });
        }));
    });

    describe('pausing, triggering and removing', () => {
      test('pausing takes away the due time, once or twice', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.pauseSchedule(queue, 'nightly')).toBe(false);
          yield* aboutToFire(queue);
          expect(yield* backend.pauseSchedule(queue, 'nightly')).toBe(true);
          expect(yield* backend.pauseSchedule(queue, 'nightly')).toBe(true);
          const schedule = yield* read(queue, 'nightly');
          expect(schedule.isPaused).toBe(true);
          expect(schedule.dueAt).toBeUndefined();
          expect(yield* look(queue)).toMatchObject({ schedules: [] });
          expect((yield* look(queue)).nextInMs).toBeUndefined();
        }));

      test('triggering adds a job and leaves the schedule as it is', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          expect(yield* backend.triggerSchedule(queue, 'nightly', 'x')).toBeUndefined();
          const { due } = yield* aboutToFire(queue, { deduplication: { id: 'one', mode: 'until-finished' } });
          yield* backend.pauseSchedule(queue, 'nightly');
          const before = yield* read(queue, 'nightly');
          expect(yield* backend.triggerSchedule(queue, 'nightly', 'by-hand')).toEqual({
            id: 'by-hand',
            isDuplicate: false,
          });
          expect(yield* backend.triggerSchedule(queue, 'nightly', 'again')).toEqual({
            id: 'by-hand',
            isDuplicate: true,
          });
          expect(yield* read(queue, 'nightly')).toEqual(before);
          const { options } = yield* getJobOrFail(queue, 'by-hand');
          expect(options.schedule?.id).toBe('nightly');
          expect(options.schedule?.dueAt).toBeGreaterThanOrEqual(due.dueAt);
        }));

      test('removing leaves the jobs it added', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { due, firing } = yield* aboutToFire(queue);
          yield* fire(queue, [firing]);
          expect(yield* backend.removeSchedule(queue, 'nightly')).toBe(true);
          expect(yield* backend.removeSchedule(queue, 'nightly')).toBe(false);
          expect((yield* backend.getSchedules(queue, ['nightly'])).schedules).toEqual([undefined]);
          expect(yield* backend.listSchedules(queue, { limit: 10 })).toEqual([]);
          expect(yield* idsIn(queue, JobState.WAITING)).toEqual([`nightly:${due.dueAt}`]);
        }));

      test('obliterate deletes the schedules and their groups', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const { firing } = yield* aboutToFire(queue);
          yield* put(queue, [newSchedule('a')], { name: 'g', version: 5 });
          yield* backend.obliterate(queue);
          expect(yield* outcomesOf(queue, [firing])).toEqual(['refused']);
          expect(yield* backend.listSchedules(queue, { limit: 10 })).toEqual([]);
          expect(yield* backend.listSchedules(queue, { limit: 10, group: 'g' })).toEqual([]);
          expect((yield* claim(queue, 't')).nextScheduleInMs).toBeUndefined();
          expect(yield* put(queue, [newSchedule('a')], { name: 'g', version: 1 })).toEqual({
            _tag: 'Stored',
            removed: [],
          });
        }));

      test('leaves other queues alone', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const other = `${queue}-other`;
          yield* put(queue, [newSchedule('a')], { name: 'g', version: 1 });
          yield* put(other, [newSchedule('a')], { name: 'g', version: 1 });
          const due = (yield* look(queue)).schedules.map((schedule) => toFiring(schedule));
          yield* fire(queue, due);
          yield* backend.removeSchedule(queue, 'a');
          expect(yield* read(other, 'a')).toMatchObject({ runs: 0, group: 'g' });
          yield* backend.obliterate(queue);
          expect(yield* read(other, 'a')).toMatchObject({ runs: 0, group: 'g' });
        }));
    });

    describe('a declared group', () => {
      const idsOf = (queue: string, group?: string) =>
        Effect.flatMap(Effect.service(QueueBackend), (backend) =>
          backend.listSchedules(queue, { group, limit: 100 }),
        ).pipe(Effect.map((schedules) => schedules.map(({ id }) => id)));

      test('removes what is no longer declared, in the step that writes the rest', (queue) =>
        Effect.gen(function* () {
          const group = { name: 'app', version: undefined };
          yield* put(queue, [newSchedule('own')]);
          yield* put(queue, [newSchedule('other')], { name: 'other', version: undefined });
          yield* put(
            queue,
            ['a', 'b', 'c'].map((id) => newSchedule(id)),
            group,
          );
          const { revision } = yield* read(queue, 'b');
          // Nothing is removed when it cannot all be done.
          expect(yield* put(queue, [newSchedule('b'), newSchedule('d')], group)).toEqual({ _tag: 'Conflict' });
          expect(yield* idsOf(queue, 'app')).toEqual(['a', 'b', 'c']);

          const next = [newSchedule('b', { ifRevision: revision }), newSchedule('d')];
          expect(yield* put(queue, next, group)).toEqual({ _tag: 'Stored', removed: ['a', 'c'] });
          expect(yield* idsOf(queue, 'app')).toEqual(['b', 'd']);
          expect(yield* put(queue, [], group)).toEqual({ _tag: 'Stored', removed: ['b', 'd'] });
          expect(yield* idsOf(queue)).toEqual(['other', 'own']);
        }));

      test('takes over a schedule of another group or of none', (queue) =>
        Effect.gen(function* () {
          yield* put(queue, [newSchedule('own')]);
          yield* put(queue, [newSchedule('moved'), newSchedule('left')], { name: 'old', version: undefined });
          const own = yield* read(queue, 'own');
          const moved = yield* read(queue, 'moved');
          yield* put(
            queue,
            [
              newSchedule('own', { ifRevision: own.revision }),
              newSchedule('moved', { ifRevision: moved.revision, dueAt: moved.dueAt }),
            ],
            { name: 'new', version: undefined },
          );
          expect(yield* idsOf(queue, 'new')).toEqual(['moved', 'own']);
          expect(yield* idsOf(queue, 'old')).toEqual(['left']);
          expect(yield* put(queue, [], { name: 'old', version: undefined })).toEqual({
            _tag: 'Stored',
            removed: ['left'],
          });
          expect(yield* idsOf(queue)).toEqual(['moved', 'own']);
        }));

      test('refuses a version lower than the last, also after an empty one', (queue) =>
        Effect.gen(function* () {
          const write = (version: number | undefined, ids: ReadonlyArray<string>) =>
            Effect.gen(function* () {
              const { schedules } = yield* (yield* QueueBackend).getSchedules(queue, ids);
              const puts = ids.map((id, i) => newSchedule(id, { ifRevision: schedules[i]?.revision ?? 0 }));
              return yield* put(queue, puts, { name: 'app', version });
            });
          expect(yield* write(2, ['a'])).toEqual({ _tag: 'Stored', removed: [] });
          expect(yield* write(1, ['b'])).toEqual({ _tag: 'Outdated' });
          expect(yield* idsOf(queue)).toEqual(['a']);
          expect(yield* write(2, ['c'])).toEqual({ _tag: 'Stored', removed: ['a'] });
          expect(yield* write(3, [])).toEqual({ _tag: 'Stored', removed: ['c'] });
          expect(yield* write(2, ['a'])).toEqual({ _tag: 'Outdated' });
          expect(yield* write(undefined, ['x'])).toEqual({ _tag: 'Stored', removed: [] });
          expect(yield* write(2, ['a'])).toEqual({ _tag: 'Outdated' });
          expect(yield* write(3, ['a'])).toEqual({ _tag: 'Stored', removed: ['x'] });
        }));

      test('ends as one of the declarations when several are written while workers fire', (queue) =>
        Effect.gen(function* () {
          const backend = yield* QueueBackend;
          const group = { name: 'app', version: undefined };
          const declared: ReadonlyArray<ReadonlyArray<string>> = [
            ['a', 'b', 'c'],
            ['c', 'd'],
            ['e', 'b', 'a'],
          ];
          const declare = (ids: ReadonlyArray<string>): Effect.Effect<void, unknown> =>
            Effect.gen(function* () {
              const { schedules } = yield* backend.getSchedules(queue, ids);
              const puts = ids.map((id, i) => newSchedule(id, { ifRevision: schedules[i]?.revision ?? 0 }));
              const result = yield* backend.putSchedules(queue, puts, group);
              if (result._tag === 'Conflict') {
                yield* Effect.sleep(Math.random() * 10);
                return yield* declare(ids);
              }
              return undefined;
            });
          const added: Array<string> = [];
          const fireAll = Effect.gen(function* () {
            const { schedules } = yield* backend.getDueSchedules(queue, { limit: 100, spread: 0 });
            const { outcomes } = yield* backend.fireSchedules(
              queue,
              schedules.map((due) => toFiring(due)),
            );
            added.push(...schedules.filter((_, i) => outcomes[i] === 'added').map(({ dueAt, id }) => `${id}:${dueAt}`));
          });
          yield* Effect.all(
            [
              ...declared.map((ids) => Effect.repeat(declare(ids), { times: 9 })),
              ...[1, 2].map(() => Effect.repeat(fireAll, { times: 29 })),
            ],
            { concurrency: 'unbounded' },
          );
          expect(declared.map((ids) => ids.toSorted())).toContainEqual(yield* idsOf(queue, 'app'));
          expect(yield* idsOf(queue)).toEqual(yield* idsOf(queue, 'app'));
          const jobs = yield* backend.getJobs(queue, JobState.WAITING, { offset: 0, limit: 1_000 });
          expect(jobs.map(({ id }) => id).toSorted()).toEqual(added.toSorted());
          expect(new Set(added).size).toBe(added.length);
        }));
    });

    test('fires thousands that are due together', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const ids = Array.from({ length: 3_000 }, (_, i) => `s-${i}`);
        for (let i = 0; i < ids.length; i += 500) {
          yield* put(
            queue,
            ids.slice(i, i + 500).map((id) => newSchedule(id)),
          );
        }
        for (;;) {
          const { schedules } = yield* look(queue, { limit: 100, spread: Math.random() });
          if (schedules.length === 0) {
            break;
          }
          expect(
            new Set(
              yield* outcomesOf(
                queue,
                schedules.map((due) => toFiring(due)),
              ),
            ),
          ).toEqual(new Set(['added']));
        }
        expect((yield* backend.getCounts(queue)).waiting).toBe(ids.length);
        expect(expectClaimedMany(yield* claimMany(queue, 't', 10))).toHaveLength(10);
      }));
  });
}
