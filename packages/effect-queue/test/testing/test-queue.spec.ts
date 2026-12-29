import { describe, expect, it } from '@effect/vitest';
import { Clock, Data, Deferred, Duration, Effect, Layer, Option, Schema } from 'effect';
import { TestClock } from 'effect/testing';
import {
  JobFlow,
  JobQueue,
  JobScheduler,
  JobState,
  JobType,
  JobWorker,
  QueueBackend,
  QueueBackendError,
  QueueStore,
  RateLimitedError,
  RetryLaterError,
  StoreLink,
} from '../../src/index.ts';
import type { JobContext } from '../../src/index.ts';
import { TestQueue } from '../../src/testing.ts';

const Mail = Schema.Struct({ to: Schema.String });
const NoSuchUser = Schema.TaggedStruct('NoSuchUser', { to: Schema.String });
const Mails = JobQueue.define({
  name: 'mail-send',
  payload: Mail,
  result: Schema.Struct({ at: Schema.Number }),
  error: NoSuchUser,
  defaults: { attempts: 3, backoff: { type: 'exponential', delay: 60_000 }, removeOnComplete: true },
});
const Resize = JobType.define({
  name: 'resize',
  payload: Schema.Struct({ width: Schema.Number }),
  result: Schema.Number,
});
const Crop = JobType.define({ name: 'crop', payload: Schema.Struct({ left: Schema.Number }) });
const Images = JobQueue.group({ name: 'image-edit', jobs: [Resize, Crop] });
const Reports = QueueStore.named('reports');
const ReportQueue = JobQueue.define({ name: 'mail-send', payload: Mail, store: Reports });

const DAY = 24 * 3_600_000;
const send = () => Effect.map(Clock.currentTimeMillis, (at) => ({ at }));

describe('TestQueue', () => {
  describe('dispatched', () => {
    it.effect('has every dispatch to a queue as it was made, in order, whatever became of the job', () =>
      Effect.gen(function* () {
        yield* Mails.dispatch(
          { to: 'ada' },
          { jobId: 'first', delay: '1 hour', priority: 2, metadata: { plan: 'pro' } },
        );
        yield* TestClock.adjust('5 millis');
        yield* Mails.dispatchMany([
          { payload: { to: 'bob' }, options: { at: new Date(DAY), order: 'lifo' } },
          { payload: { to: 'eve' }, options: { jobId: 'first' } },
        ]);
        yield* Images.dispatch(Crop, { left: 1 });
        yield* Mails.remove('first');
        const [first, second, third, ...others] = yield* TestQueue.dispatched(Mails);
        expect(first).toEqual({
          id: 'first',
          isDuplicate: false,
          queue: 'mail-send',
          payload: { to: 'ada' },
          dispatchedAt: 0,
          delayMs: 3_600_000,
          at: undefined,
          priority: 2,
          order: 'fifo',
          options: Mails.defaults,
          deduplication: undefined,
          metadata: { plan: 'pro' },
          parent: undefined,
        });
        expect(second).toMatchObject({ payload: { to: 'bob' }, at: DAY, order: 'lifo', dispatchedAt: 5 });
        expect(third).toMatchObject({ id: 'first', payload: { to: 'eve' }, isDuplicate: true });
        expect(others).toEqual([]);
        expect((yield* TestQueue.dispatched()).map(({ payload, queue }) => [queue, payload])).toEqual([
          ['mail-send', { to: 'ada' }],
          ['mail-send', { to: 'bob' }],
          ['mail-send', { to: 'eve' }],
          ['image-edit', { name: 'crop', payload: { left: 1 } }],
        ]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('tells the job types of a group apart', () =>
      Effect.gen(function* () {
        yield* Images.dispatch(Resize, { width: 10 }, { priority: 1 });
        yield* Images.dispatch(Crop, { left: 1 });
        const all = yield* TestQueue.dispatched(Images);
        expect(all.map((job) => (job.name === 'resize' ? job.payload.width : -job.payload.left))).toEqual([10, -1]);
        const resizes = yield* TestQueue.dispatched(Images, Resize);
        expect(resizes.map((job) => job.payload.width)).toEqual([10]);
        expect(resizes[0]).toMatchObject({ name: 'resize', priority: 1 });
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('has the jobs of flows with their parents, and says what a key held back', () =>
      Effect.gen(function* () {
        const flow = JobFlow.job(
          Mails,
          { to: 'all' },
          {
            options: { jobId: 'root' },
            children: [JobFlow.job(Images.producer(Crop), { left: 1 }, { options: { jobId: 'crop' } })],
          },
        );
        yield* JobFlow.dispatch(flow);
        yield* JobFlow.dispatch(flow);
        expect(
          (yield* TestQueue.dispatched()).map(({ id, isDuplicate, parent }) => [id, isDuplicate, parent?.id]),
        ).toEqual([
          ['root', false, undefined],
          ['crop', false, 'root'],
          ['root', true, undefined],
        ]);
        const { id } = yield* Mails.dispatch({ to: 'ada' }, { deduplication: { id: 'ada' } });
        yield* Mails.dispatch({ to: 'ada' }, { deduplication: { id: 'ada' } });
        expect((yield* TestQueue.dispatched(Mails)).at(-1)).toMatchObject({
          id,
          isDuplicate: true,
          deduplication: { id: 'ada', mode: 'until-finished' },
        });
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('keeps the queues of several stores apart', () =>
      Effect.gen(function* () {
        yield* ReportQueue.dispatch({ to: 'report' });
        yield* Mails.dispatch({ to: 'mail' });
        expect((yield* TestQueue.dispatched(ReportQueue)).map((job) => job.payload.to)).toEqual(['report']);
        expect((yield* TestQueue.dispatched(Mails)).map((job) => job.payload.to)).toEqual(['mail']);
        const [report] = yield* TestQueue.run(ReportQueue, () => Effect.void);
        expect(report).toMatchObject({ state: 'completed', payload: { to: 'report' } });
        expect(yield* Mails.getCounts()).toMatchObject({ waiting: 1 });
      }).pipe(Effect.provide(TestQueue.layerFor(Reports))),
    );

    it.effect('has the jobs of a flow over two stores once each, whether they have got there or not', () => {
      const Orders = JobQueue.define({ name: 'order-ship', payload: Mail });
      const Linked = Layer.mergeAll(
        JobWorker.layer(Orders, () => Effect.void),
        JobWorker.layer(ReportQueue, () => Effect.void),
      ).pipe(
        Layer.provideMerge(StoreLink.layer([QueueBackend, Reports])),
        Layer.provideMerge(TestQueue.layerFor(Reports)),
      );
      return Effect.gen(function* () {
        const report = JobFlow.job(ReportQueue, { to: 'report' }, { options: { jobId: 'r', delay: '1 hour' } });
        yield* JobFlow.dispatch(JobFlow.job(Orders, { to: 'order' }, { options: { jobId: 'o' }, children: [report] }));
        const expected = [
          { queue: 'order-ship', id: 'o', parent: undefined },
          { queue: 'mail-send', id: 'r', delayMs: 3_600_000, parent: { queue: 'order-ship', id: 'o' } },
        ];
        expect(yield* TestQueue.dispatched()).toMatchObject(expected);
        yield* TestQueue.awaitIdle;
        expect(yield* TestQueue.ended(Orders)).toMatchObject([{ state: 'completed' }]);
        expect(yield* TestQueue.dispatched()).toMatchObject(expected);
        expect(yield* TestQueue.dispatched(ReportQueue)).toMatchObject([{ payload: { to: 'report' } }]);
      }).pipe(Effect.provide(Linked));
    });
  });

  describe('run', () => {
    it.effect('runs everything through the handler, and lets delays and backoffs pass at once', () =>
      Effect.gen(function* () {
        yield* Mails.dispatch({ to: 'ada' }, { delay: '30 days' });
        yield* Mails.dispatch({ to: 'nobody' });
        const attempts: Array<readonly [string, number, number]> = [];
        const jobs = yield* TestQueue.run(Mails, ({ attempt, payload: { to } }) =>
          Effect.gen(function* () {
            const at = yield* Clock.currentTimeMillis;
            attempts.push([to, attempt, at]);
            return yield* to === 'nobody' ? Effect.fail({ _tag: 'NoSuchUser', to } as const) : Effect.succeed({ at });
          }),
        );
        expect(attempts).toEqual([
          ['nobody', 1, 0],
          ['nobody', 2, 60_000],
          ['nobody', 3, 180_000],
          ['ada', 1, 30 * DAY],
        ]);
        expect(jobs).toMatchObject([
          { payload: { to: 'nobody' }, state: 'failed', error: { _tag: 'NoSuchUser', to: 'nobody' }, attemptsMade: 3 },
          { payload: { to: 'ada' }, state: 'completed', result: { at: 30 * DAY } },
        ]);
        // `removeOnComplete` has deleted it.
        expect(yield* Mails.getCounts()).toMatchObject({ completed: 0, failed: 1 });
        expect(yield* TestQueue.run(Mails, send)).toEqual([]);
        expect(yield* TestQueue.ended(Mails)).toEqual(jobs);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('runs groups, with a handler per job type', () =>
      Effect.gen(function* () {
        yield* Images.dispatch(Resize, { width: 10 });
        yield* Images.dispatch(Crop, { left: 1 });
        const jobs = yield* TestQueue.runGroup(Images, {
          resize: { handler: (job) => Effect.succeed(job.payload.width * 2) },
          crop: { handler: () => Effect.fail('no') },
        });
        expect(jobs).toMatchObject([
          { name: 'resize', payload: { width: 10 }, result: 20, state: 'completed' },
          { name: 'crop', payload: { left: 1 }, state: 'failed', failedReason: '"no"' },
        ]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('gives the times that rate limits, timeouts, releases and the concurrency lead to', () =>
      Effect.gen(function* () {
        const Quick = JobQueue.define({ name: 'quick', payload: Schema.Number, defaults: { attempts: 1 } });
        const timesOf = (
          options: Parameters<typeof JobWorker.make>[2],
          work: (job: JobContext<number>) => Effect.Effect<void, unknown>,
        ) =>
          Effect.gen(function* () {
            const from = yield* Clock.currentTimeMillis;
            yield* Quick.dispatchMany([1, 2, 3, 4].map((payload) => ({ payload })));
            const jobs = yield* TestQueue.run(Quick, work, options as object);
            return jobs.map(({ finishedAt = 0, payload }) => [payload, finishedAt - from]);
          });
        expect(yield* timesOf({ concurrency: 2 }, ({ payload }) => Effect.sleep(payload * 1000))).toEqual([
          [1, 1000],
          [2, 2000],
          [3, 4000],
          [4, 6000],
        ]);
        const limiter = { max: 2, duration: '1 minute' } as const;
        expect(yield* timesOf({ concurrency: 4, limiter }, () => Effect.void)).toEqual([
          [1, 0],
          [2, 0],
          [3, 60_000],
          [4, 60_000],
        ]);
        expect(yield* timesOf({ timeout: '3 minutes', concurrency: 4 }, () => Effect.never)).toEqual(
          [1, 2, 3, 4].map((payload) => [payload, 180_000]),
        );
        const released = new Set<string>();
        const once =
          (error: unknown) =>
          ({ id }: JobContext<number>) =>
            released.has(id)
              ? Effect.void
              : Effect.suspend(() => {
                  released.add(id);
                  return Effect.fail(error);
                });
        expect(yield* timesOf({ concurrency: 4 }, once(new RetryLaterError({ delay: '1 hour' })))).toEqual(
          [1, 2, 3, 4].map((payload) => [payload, 3_600_000]),
        );
        expect(
          yield* timesOf({}, (job) =>
            job.payload === 1 ? once(new RateLimitedError({ delay: '10 minutes' }))(job) : Effect.void,
          ),
        ).toEqual([
          [1, 600_000],
          [2, 600_000],
          [3, 600_000],
          [4, 600_000],
        ]);
        yield* Quick.setLimits({ rate: { max: 3, duration: '1 hour' } });
        expect(yield* timesOf({}, () => Effect.void)).toEqual([
          [1, 0],
          [2, 0],
          [3, 0],
          [4, 3_600_000],
        ]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('waits for promises before it lets time pass', () =>
      Effect.gen(function* () {
        yield* Mails.dispatch({ to: 'ada' });
        const jobs = yield* TestQueue.run(Mails, () =>
          Effect.promise(async () => {
            await new Promise((resolve) => setTimeout(resolve, 50));
            return { at: 1 };
          }).pipe(Effect.timeout('1 second')),
        );
        expect(jobs).toMatchObject([{ state: 'completed', attemptsMade: 1, finishedAt: 0 }]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('lets a promise that never settles time out', () =>
      Effect.gen(function* () {
        yield* Mails.dispatch({ to: 'ada' }, { attempts: 1 });
        const jobs = yield* TestQueue.run(Mails, () => Effect.promise(async () => await new Promise<never>(() => {})), {
          timeout: '5 minutes',
        });
        expect(jobs).toMatchObject([{ state: 'failed', finishedAt: 300_000 }]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('leaves the jobs that no worker sees to, and does not move the clock for them', () =>
      Effect.gen(function* () {
        yield* Mails.pause();
        yield* Mails.dispatch({ to: 'ada' });
        yield* Images.dispatch(Crop, { left: 1 }, { delay: '1 day' });
        expect(yield* TestQueue.run(Mails, send)).toEqual([]);
        expect(yield* Clock.currentTimeMillis).toBe(0);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('dies if a handler waits in vain, or if the jobs never end', () =>
      Effect.gen(function* () {
        yield* Mails.dispatch({ to: 'ada' }, { jobId: 'stuck' });
        const stuck = yield* Effect.exit(
          TestQueue.run(Mails, () => Effect.flatMap(Deferred.make<{ at: number }>(), Deferred.await)),
        );
        expect(String(stuck)).toContain('the handler of stuck on mail-send waits for something');
        const endless = yield* Effect.exit(
          TestQueue.run(Mails, () => Effect.fail(new RetryLaterError({ delay: '1 minute' }))),
        );
        expect(String(endless)).toContain('more than 10000 jobs have started');
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('waits for the fibers of a handler, and ends the jobs that it cancels', () =>
      Effect.gen(function* () {
        const { id } = yield* Mails.dispatch({ to: 'ada' });
        yield* Mails.dispatch({ to: 'bob' });
        const jobs = yield* TestQueue.run(Mails, ({ payload: { to } }) =>
          Effect.gen(function* () {
            yield* Effect.forEach([1, 2, 3], (hours) => Effect.sleep(Duration.hours(hours)), {
              concurrency: 'unbounded',
            });
            return yield* to === 'bob' ? send() : Effect.andThen(Effect.orDie(Mails.cancel(id)), Effect.never);
          }),
        );
        // A worker asks once a second which of its jobs are to be cancelled.
        const cancelledAt = 3 * 3_600_000 + 1000;
        expect(jobs).toMatchObject([
          { id, state: 'cancelled', finishedAt: cancelledAt },
          { state: 'completed', finishedAt: cancelledAt + 3 * 3_600_000 },
        ]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('works with other workers on a flow', () =>
      Effect.gen(function* () {
        yield* JobFlow.dispatch(
          JobFlow.job(
            Mails,
            { to: 'all' },
            { children: [JobFlow.job(Images.producer(Crop), { left: 1 }, { options: { delay: '1 day' } })] },
          ),
        );
        const [mails, images] = yield* Effect.all(
          [
            TestQueue.run(Mails, send),
            TestQueue.runGroup(Images, {
              resize: { handler: () => Effect.succeed(1) },
              crop: { handler: () => Effect.sleep('1 minute') },
            }),
          ],
          { concurrency: 'unbounded' },
        );
        expect(images).toMatchObject([{ name: 'crop', finishedAt: DAY + 60_000 }]);
        expect(mails).toMatchObject([{ result: { at: DAY + 60_000 } }]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );
  });

  describe('the workers of the program', () => {
    class Mailer extends Data.TaggedClass('Mailer')<{ readonly sent: Array<string> }> {}
    const mailer = new Mailer({ sent: [] });
    const App = JobWorker.layer(Mails, ({ payload }) =>
      Effect.sleep('1 minute').pipe(
        Effect.andThen(Effect.sync(() => mailer.sent.push(payload.to))),
        Effect.andThen(send()),
      ),
    ).pipe(Layer.provideMerge(TestQueue.layer));

    it.effect('get their jobs done by awaitIdle', () =>
      Effect.gen(function* () {
        yield* TestQueue.awaitIdle;
        expect(yield* Clock.currentTimeMillis).toBe(0);
        yield* Mails.dispatch({ to: 'ada' }, { delay: '1 hour' });
        yield* Mails.dispatch({ to: 'bob' });
        yield* TestQueue.awaitIdle;
        expect(mailer.sent).toEqual(['bob', 'ada']);
        expect(yield* Clock.currentTimeMillis).toBe(61 * 60_000);
        expect(yield* TestQueue.ended(Mails)).toMatchObject([{ payload: { to: 'bob' } }, { payload: { to: 'ada' } }]);
      }).pipe(Effect.provide(App)),
    );

    it.effect('fire a schedule at each of its times as the clock advances', () =>
      Effect.gen(function* () {
        yield* JobScheduler.upsert(Mails, { id: 'daily', cron: '0 9 * * *', timeZone: 'UTC', payload: { to: 'team' } });
        yield* TestQueue.awaitIdle;
        expect(yield* TestQueue.ended(Mails)).toEqual([]);
        yield* TestQueue.advance('3 days');
        expect(yield* Clock.currentTimeMillis).toBe(3 * DAY);
        expect((yield* TestQueue.ended(Mails)).map((job) => job.finishedAt)).toEqual(
          [0, 1, 2].map((day) => day * DAY + 9 * 3_600_000 + 60_000),
        );
        expect(yield* TestQueue.dispatched(Mails)).toEqual([]);
      }).pipe(Effect.provide(App)),
    );

    it.effect('leave a job to whoever took it by hand, for days if need be', () =>
      Effect.gen(function* () {
        const startedAt = Date.now();
        yield* Mails.dispatch({ to: 'ada' });
        const taken = yield* TestQueue.fastForward(
          Effect.gen(function* () {
            const lease = Option.getOrThrow(yield* JobWorker.take(Mails));
            yield* Effect.sleep('10 days');
            return yield* lease.complete({ at: 1 });
          }).pipe(Effect.scoped),
        );
        expect(taken).toBe('completed');
        expect(yield* TestQueue.ended(Mails)).toMatchObject([{ finishedAt: 10 * DAY, attemptsMade: 1 }]);
        expect(Date.now() - startedAt).toBeLessThan(1_500);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('answer whoever waits for a result, by fastForward', () =>
      Effect.gen(function* () {
        const result = yield* TestQueue.fastForward(Mails.execute({ to: 'ada' }, { delay: '2 hours' }));
        expect(result).toEqual({ at: 121 * 60_000 });
        const slow = yield* TestQueue.fastForward(Effect.as(Effect.sleep('1 day'), 'slept'));
        expect(slow).toBe('slept');
        const stuck = yield* Effect.exit(TestQueue.fastForward(Images.execute(Crop, { left: 1 })));
        expect(String(stuck)).toContain('waits for something that nothing in the program brings about');
      }).pipe(Effect.provide(App)),
    );
  });

  describe('failures of the store', () => {
    it.effect('reach whoever dispatches, as often as asked', () =>
      Effect.gen(function* () {
        yield* TestQueue.failNext('add', { times: 2 });
        const dispatch = Mails.dispatch({ to: 'ada' });
        expect(yield* Effect.flip(dispatch)).toBeInstanceOf(QueueBackendError);
        yield* Effect.flip(dispatch);
        yield* dispatch;
        expect(yield* TestQueue.dispatched(Mails)).toHaveLength(1);
        yield* TestQueue.failNext('add', { isAnswerLost: true });
        yield* Effect.flip(Mails.dispatch({ to: 'bob' }));
        expect((yield* TestQueue.dispatched(Mails)).map((job) => job.payload.to)).toEqual(['ada', 'bob']);
        yield* TestQueue.whileDown(
          Effect.gen(function* () {
            yield* Effect.flip(dispatch);
            yield* Effect.flip(Mails.getCounts());
          }),
        );
        expect(yield* Mails.getCounts()).toMatchObject({ waiting: 2 });
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('do not keep a job from being cancelled', () =>
      Effect.gen(function* () {
        const { id } = yield* Mails.dispatch({ to: 'ada' });
        yield* TestQueue.failNext('getCancelRequests', { times: 3 });
        const jobs = yield* TestQueue.run(Mails, () =>
          Effect.andThen(Effect.orDie(Mails.cancel(id, { reason: 'moved' })), Effect.never),
        );
        expect(jobs).toMatchObject([{ state: 'cancelled', finishedAt: 4_000 }]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('do not keep a worker from getting its jobs done', () =>
      Effect.gen(function* () {
        yield* Mails.dispatchMany([{ payload: { to: 'ada' } }, { payload: { to: 'bob' } }]);
        yield* TestQueue.failNext('claim', { times: 3 });
        yield* TestQueue.failNext('complete', { times: 2 });
        yield* TestQueue.failNext('complete', { isAnswerLost: true });
        let runs = 0;
        const jobs = yield* TestQueue.run(Mails, () =>
          Effect.sync(() => {
            runs++;
            return { at: 0 };
          }),
        );
        expect(jobs.map((job) => job.state)).toEqual([JobState.COMPLETED, JobState.COMPLETED]);
        expect(runs).toBe(2);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it.effect('let the stalled sweep recover a job whose worker cannot settle it', () =>
      Effect.gen(function* () {
        yield* Mails.dispatch({ to: 'ada' });
        yield* TestQueue.failNext('complete', { times: 100_000 });
        yield* TestQueue.failNext('extendLocks', { times: 1000 });
        let runs = 0;
        const jobs = yield* TestQueue.run(
          Mails,
          () =>
            Effect.sync(() => {
              runs++;
              return { at: 0 };
            }),
          { maxStalledCount: 1 },
        );
        expect(runs).toBe(2);
        expect(jobs).toMatchObject([{ state: 'failed', stalledCount: 2 }]);
      }).pipe(Effect.provide(TestQueue.layer)),
    );
  });

  describe('without a TestClock of the test runner', () => {
    it.live('brings its own', () =>
      Effect.gen(function* () {
        const startedAt = Date.now();
        yield* Mails.dispatch({ to: 'ada' }, { delay: '365 days' });
        const [job] = yield* TestQueue.run(Mails, send);
        expect(job?.result).toEqual({ at: Duration.toMillis('365 days') });
        expect(Date.now() - startedAt).toBeLessThan(2_000);
        expect(yield* Clock.currentTimeMillis).toBe(365 * DAY);
      }).pipe(Effect.provide(TestQueue.layer)),
    );

    it('has a new store every time', async () => {
      const program = Effect.gen(function* () {
        yield* QueueBackend;
        yield* Mails.dispatch({ to: 'ada' });
        return yield* TestQueue.dispatched();
      }).pipe(Effect.provide(TestQueue.layer));
      expect(await Effect.runPromise(program)).toHaveLength(1);
      expect(await Effect.runPromise(program)).toHaveLength(1);
    });
  });
});
