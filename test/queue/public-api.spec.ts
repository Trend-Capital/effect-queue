import { describe, expect, it } from 'bun:test';
import { Effect, Layer, Option, Schedule, Schema } from 'effect';
import * as Api from '../../src/index.ts';
import {
  JobMetric,
  JobQueue,
  JobScheduler,
  JobStalledError,
  JobState,
  JobTimeoutError,
  JobWorker,
  LockLostError,
  MemoryBackend,
  PostgresBackend,
  QueueBackend,
  QueueBackendError,
  QueueEventType,
  RedisBackend,
  RetryLaterError,
  Sandbox,
  SandboxError,
  UnrecoverableError,
} from '../../src/index.ts';
import type { JobContext } from '../../src/index.ts';
import { uniqueQueueName } from '../support/effect-test.util.ts';

describe('public API', () => {
  it('exports every module and error the README uses', () => {
    expect(Object.keys(Api).sort()).toEqual([
      'JobMetric',
      'JobQueue',
      'JobScheduler',
      'JobStalledError',
      'JobState',
      'JobTimeoutError',
      'JobWorker',
      'LockLostError',
      'MemoryBackend',
      'PostgresBackend',
      'QueueBackend',
      'QueueBackendError',
      'QueueEventType',
      'RedisBackend',
      'RetryLaterError',
      'Sandbox',
      'SandboxError',
      'UnrecoverableError',
    ]);
  });

  it('exposes the functions of each module', () => {
    for (const fn of [
      JobQueue.define,
      JobWorker.run,
      JobWorker.layer,
      JobScheduler.run,
      JobScheduler.layer,
      Sandbox.layer,
      Sandbox.layerPool,
      Sandbox.handler,
      Sandbox.serve,
      RedisBackend.layer,
      PostgresBackend.layer,
    ]) {
      expect(typeof fn).toBe('function');
    }
    expect(Layer.isLayer(MemoryBackend.layer)).toBe(true);
    expect(JobQueue.MAX_PRIORITY).toBe(2 ** 20);
    expect(JobQueue.DEFAULT_JOB_OPTIONS.attempts).toBe(3);
    expect(typeof JobQueue.InvalidJobOptionsError).toBe('function');
    expect(Object.keys(JobMetric).sort()).toEqual([
      'JobOutcome',
      'StalledOutcome',
      'jobDuration',
      'jobWait',
      'jobsDispatched',
      'jobsSettled',
      'jobsStalled',
    ]);
  });

  it('exports the job states and event types as string enums', () => {
    expect(Object.values(JobState).map(String).sort()).toEqual(['active', 'completed', 'delayed', 'failed', 'waiting']);
    expect(Object.values(QueueEventType).map(String).sort()).toEqual([
      'active',
      'added',
      'completed',
      'delayed',
      'failed',
      'paused',
      'progress',
      'removed',
      'resumed',
      'retrying',
      'stalled',
    ]);
  });

  it('exports errors that carry their tag and fields', () => {
    expect(new UnrecoverableError({ message: 'bad address' })).toMatchObject({
      _tag: 'UnrecoverableError',
      message: 'bad address',
    });
    expect(new RetryLaterError({ delay: '1 second', reason: 'rate limited' })).toMatchObject({
      _tag: 'RetryLaterError',
      delay: '1 second',
      reason: 'rate limited',
    });
    expect(new LockLostError({ jobId: 'a' })).toMatchObject({ _tag: 'LockLostError', jobId: 'a' });
    expect(new QueueBackendError({ message: 'down' })).toMatchObject({ _tag: 'QueueBackendError', message: 'down' });
    expect(new JobTimeoutError({ message: 'slow' })._tag).toBe('JobTimeoutError');
    expect(new JobStalledError({ message: 'stalled', queue: 'q', jobId: 'a' })).toMatchObject({
      _tag: 'JobStalledError',
      queue: 'q',
      jobId: 'a',
    });
    expect(new SandboxError({ message: 'crashed' })._tag).toBe('SandboxError');
    for (const error of [
      new UnrecoverableError({ message: 'x' }),
      new RetryLaterError({ delay: 0 }),
      new LockLostError({ jobId: 'a' }),
      new QueueBackendError({ message: 'x' }),
      new SandboxError({ message: 'x' }),
    ]) {
      expect(error).toBeInstanceOf(Error);
    }
  });

  it('runs the README flow end to end through the index alone', async () => {
    const EmailQueue = JobQueue.define({
      name: uniqueQueueName('email-send'),
      payload: Schema.Struct({ to: Schema.String, subject: Schema.String }),
      result: Schema.Struct({ messageId: Schema.String }),
      defaults: { attempts: 5 },
    });
    const sendEmail = JobWorker.layer(
      EmailQueue,
      ({ payload, updateProgress }: JobContext<typeof EmailQueue.payload.Type>) =>
        Effect.gen(function* () {
          yield* updateProgress({ step: 'sending' });
          return { messageId: `sent-to-${payload.to}` };
        }),
      { concurrency: 10, blockTimeout: '100 millis' },
    );
    const program = Effect.gen(function* () {
      const { id, isDuplicate } = yield* EmailQueue.dispatch(
        { to: 'ada@example.com', subject: 'Welcome' },
        { jobId: 'welcome:ada', priority: 0, attempts: 3, removeOnComplete: { count: 1_000 } },
      );
      expect({ id, isDuplicate }).toEqual({ id: 'welcome:ada', isDuplicate: false });
      const job = yield* EmailQueue.getJob(id).pipe(
        Effect.map(Option.getOrThrow),
        Effect.repeat({ schedule: Schedule.spaced('20 millis'), until: (found) => found.state === JobState.COMPLETED }),
        Effect.timeout('5 seconds'),
      );
      expect(job.result).toEqual({ messageId: 'sent-to-ada@example.com' });
      expect(job.progress).toEqual({ step: 'sending' });
      expect(yield* EmailQueue.getCounts()).toEqual({ waiting: 0, delayed: 0, active: 0, completed: 1, failed: 0 });
      expect((yield* QueueBackend).time).toBeInstanceOf(Function);
    });
    await Effect.runPromise(
      program.pipe(Effect.provide(sendEmail.pipe(Layer.provideMerge(MemoryBackend.layer))), Effect.scoped),
    );
  }, 10_000);
});
