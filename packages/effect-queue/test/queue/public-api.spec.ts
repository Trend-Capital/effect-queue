import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Option, Schedule, Schema } from 'effect';
import fs from 'node:fs/promises';
import path from 'node:path';
import * as Api from '../../src/index.ts';
import {
  JobMetric,
  JobQueue,
  JobScheduler,
  JobStalledError,
  JobState,
  JobTimeoutError,
  JobType,
  JobWorker,
  JobWorkerStatus,
  LockLostError,
  MemoryBackend,
  QueueBackend,
  QueueBackendError,
  QueueEventType,
  RateLimitedError,
  RetryLaterError,
  UnrecoverableError,
} from '../../src/index.ts';
import type { JobContext } from '../../src/index.ts';
import * as PostgresApi from '../../src/postgres.ts';
import { PostgresBackend } from '../../src/postgres.ts';
import * as RedisApi from '../../src/redis.ts';
import { RedisBackend, RedisCluster, RedisEndpoint, RedisSentinel } from '../../src/redis.ts';
import * as RelayApi from '../../src/relay.ts';
import * as SandboxApi from '../../src/sandbox.ts';
import { Sandbox, SandboxError } from '../../src/sandbox.ts';
import * as TestingApi from '../../src/testing.ts';
import * as ConformanceApi from '../../src/testing/conformance.ts';
import * as WorkflowApi from '../../src/workflow.ts';
import { QueueWorkflowEngine } from '../../src/workflow.ts';
import { uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';

const SRC = path.resolve(import.meta.dirname, '../../src');
/** The modules that only the subpath entries may load: a core consumer should never pay for them. */
const SUBPATH_ONLY = [
  'effect/persistence',
  'effect/rpc',
  'effect/sql',
  'effect/testing',
  'effect/workers',
  'effect/workflow',
];
/** Static, re-export and type-only import specifiers: a type checker follows all three. */
const IMPORT_SPECIFIER = /(?:\bimport|\bexport)\s[^'";]*?\bfrom\s+'([^']+)'|\bimport\s+'([^']+)'/g;

/** Every file reachable from `entry` through its imports, with the package specifiers each one imports. */
async function importGraph(entry: string): Promise<Map<string, ReadonlyArray<string>>> {
  const graph = new Map<string, ReadonlyArray<string>>();
  const pending = [entry];
  for (let file = pending.pop(); file !== undefined; file = pending.pop()) {
    if (graph.has(file)) {
      continue;
    }
    // Without the examples in the comments.
    const source = (await fs.readFile(file, 'utf8')).replaceAll(/^ \*.*$/gm, '');
    const specifiers = [...source.matchAll(IMPORT_SPECIFIER)].map((match) => match[1] ?? match[2] ?? '');
    graph.set(
      file,
      specifiers.filter((specifier) => !specifier.startsWith('.')),
    );
    for (const specifier of specifiers.filter((relative) => relative.startsWith('.'))) {
      pending.push(path.resolve(path.dirname(file), specifier));
    }
  }
  return graph;
}

describe('public API', () => {
  it('exports every module and error of the documentation', () => {
    expect(Object.keys(Api).sort()).toEqual([
      'AttemptOutcome',
      'AwaitTimeoutError',
      'ChildResultMissingError',
      'InvalidJobOptionsError',
      'InvalidLimitsError',
      'InvalidMinuteCountsError',
      'InvalidScheduleError',
      'InvalidSearchError',
      'JobCancelledError',
      'JobFailedError',
      'JobFlow',
      'JobMetric',
      'JobNotFoundError',
      'JobQueue',
      'JobRemovedError',
      'JobScheduler',
      'JobStalledError',
      'JobState',
      'JobTimeoutError',
      'JobType',
      'JobWorker',
      'JobWorkerStatus',
      'LockLostError',
      'MemoryBackend',
      'QueueBackend',
      'QueueBackendError',
      'QueueEventType',
      'QueueMonitor',
      'QueueStore',
      'RateLimitedError',
      'RetryLaterError',
      'StoreLink',
      'UnrecoverableError',
      'WaitForChildrenError',
    ]);
    expect(Object.keys(RedisApi).sort()).toEqual([
      'RedisBackend',
      'RedisCluster',
      'RedisEndpoint',
      'RedisRelay',
      'RedisSentinel',
    ]);
    expect(Object.keys(PostgresApi).sort()).toEqual(['PostgresBackend', 'PostgresRelay']);
    expect(Object.keys(RelayApi).sort()).toEqual([
      'LeaseHeldError',
      'LeaseLostError',
      'MemoryRelay',
      'Relay',
      'RelayError',
      'RelayStore',
      'Topic',
    ]);
    expect(Object.keys(SandboxApi).sort()).toEqual(['Sandbox', 'SandboxError']);
    expect(Object.keys(ConformanceApi).sort()).toEqual(['CONFORMANCE_PARTS', 'testQueueBackend']);
    expect(Object.keys(TestingApi)).toEqual(['TestQueue']);
    expect(Object.keys(TestingApi.TestQueue).sort()).toEqual([
      'TestQueue',
      'advance',
      'awaitIdle',
      'dispatched',
      'ended',
      'failNext',
      'fastForward',
      'layer',
      'layerFor',
      'run',
      'runGroup',
      'whileDown',
    ]);
    expect(Object.keys(WorkflowApi)).toEqual(['QueueWorkflowEngine', 'JobStep', 'JobStepError']);
  });

  it('keeps the Redis, Postgres, sandbox and workflow modules out of the root entry', async () => {
    const graph = await importGraph(path.join(SRC, 'index.ts'));
    const files = [...graph.keys()].map((file) => path.relative(SRC, file));
    expect(files).not.toContain('backend/redis.backend.ts');
    expect(files).not.toContain('backend/postgres.backend.ts');
    expect(files).not.toContain('sandbox/job.sandbox.ts');
    expect(files).not.toContain('workflow/queue-workflow.engine.ts');
    expect(files.filter((file) => file.startsWith('relay/'))).toEqual([]);
    const packages = new Set([...graph.values()].flat());
    expect(SUBPATH_ONLY.filter((module) => packages.has(module))).toEqual([]);
    // The walk itself works: each subpath entry does reach its module.
    const redis = await importGraph(path.join(SRC, 'redis.ts'));
    expect(new Set([...redis.values()].flat()).has('effect/persistence')).toBe(true);
    const relay = await importGraph(path.join(SRC, 'relay.ts'));
    expect(SUBPATH_ONLY.filter((module) => [...relay.values()].flat().includes(module))).toEqual([]);
    // The workflow entry needs no backend of its own: it runs on whichever `QueueBackend` is provided.
    const workflow = await importGraph(path.join(SRC, 'workflow.ts'));
    const workflowPackages = new Set([...workflow.values()].flat());
    expect(workflowPackages.has('effect/workflow')).toBe(true);
    expect(['effect/persistence', 'effect/sql'].filter((module) => workflowPackages.has(module))).toEqual([]);
  });

  it('needs no test runner for the testing entries', async () => {
    for (const entry of ['testing.ts', 'testing/conformance.ts']) {
      const packages = [...(await importGraph(path.join(SRC, entry))).values()].flat();
      expect(packages.filter((name) => name !== 'effect' && !name.startsWith('effect/'))).toEqual([]);
      expect(SUBPATH_ONLY.filter((name) => packages.includes(name))).toEqual(
        entry === 'testing.ts' ? ['effect/testing'] : [],
      );
    }
  });

  it('exposes the functions of each module', () => {
    for (const fn of [
      JobQueue.define,
      JobQueue.group,
      JobType.define,
      JobWorker.make,
      JobWorker.makeGroup,
      JobWorker.sharedConcurrency,
      JobWorker.take,
      JobWorker.takeGroup,
      JobWorker.run,
      JobWorker.layer,
      JobWorker.runGroup,
      JobWorker.layerGroup,
      JobScheduler.run,
      JobScheduler.layer,
      Sandbox.layer,
      Sandbox.layerPool,
      Sandbox.handler,
      Sandbox.serve,
      RedisBackend.layer,
      RedisCluster.layer,
      RedisSentinel.layer,
      RedisEndpoint.layer,
      PostgresBackend.layer,
      QueueWorkflowEngine.layer,
    ]) {
      expect(typeof fn).toBe('function');
    }
    expect(Layer.isLayer(MemoryBackend.layer)).toBe(true);
    expect(JobQueue.MAX_PRIORITY).toBe(2 ** 21 - 1);
    expect(JobQueue.DEFAULT_JOB_OPTIONS.attempts).toBe(3);
    expect(Object.keys(JobMetric).sort()).toEqual([
      'JobOutcome',
      'StalledOutcome',
      'jobDuration',
      'jobWait',
      'jobsCancelled',
      'jobsDispatched',
      'jobsSettled',
      'jobsStalled',
      'liveWorkers',
      'oldestWaitingJobAge',
      'queuePaused',
      'storedJobs',
    ]);
  });

  it('exports every error by its own name, and none from a namespace', () => {
    const entries = [Api, RedisApi, PostgresApi, SandboxApi, RelayApi, TestingApi, WorkflowApi];
    const isError = ([, value]: readonly [string, unknown]) =>
      typeof value === 'function' && value.prototype instanceof Error;
    const namesOf = (module: object) =>
      Object.entries(module)
        .filter(isError)
        .map(([name]) => name);
    const namespaces = entries.flatMap((entry) =>
      Object.values<unknown>({ ...entry }).filter((value) => typeof value === 'object' && value !== null),
    );
    expect(namespaces.flatMap(namesOf)).toEqual([]);
    expect(entries.flatMap(namesOf).sort()).toEqual([
      'AwaitTimeoutError',
      'ChildResultMissingError',
      'InvalidJobOptionsError',
      'InvalidLimitsError',
      'InvalidMinuteCountsError',
      'InvalidScheduleError',
      'InvalidSearchError',
      'JobCancelledError',
      'JobFailedError',
      'JobNotFoundError',
      'JobRemovedError',
      'JobStalledError',
      'JobStepError',
      'JobTimeoutError',
      'LeaseHeldError',
      'LeaseLostError',
      'LockLostError',
      'QueueBackendError',
      'RateLimitedError',
      'RelayError',
      'RetryLaterError',
      'SandboxError',
      'UnrecoverableError',
      'WaitForChildrenError',
    ]);
  });

  it('exports the job states and event types as string enums', () => {
    expect(Object.values(JobWorkerStatus).map(String).sort()).toEqual(['paused', 'running', 'stopped', 'stopping']);
    expect(Object.values(JobState).map(String).sort()).toEqual([
      'active',
      'cancelled',
      'completed',
      'delayed',
      'failed',
      'waiting',
      'waiting-children',
    ]);
    expect(Object.values(QueueEventType).map(String).sort()).toEqual([
      'active',
      'added',
      'cancelled',
      'completed',
      'custom',
      'deduplicated',
      'delayed',
      'failed',
      'paused',
      'progress',
      'removed',
      'resumed',
      'retrying',
      'stalled',
      'waiting-children',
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
    expect(new RateLimitedError({ delay: '1 second', reason: 'status 429' })).toMatchObject({
      _tag: 'RateLimitedError',
      delay: '1 second',
      reason: 'status 429',
    });
    expect(new LockLostError({ jobId: 'a' })).toMatchObject({ _tag: 'LockLostError', jobId: 'a' });
    expect(new QueueBackendError({ message: 'down' })).toMatchObject({ _tag: 'QueueBackendError', message: 'down' });
    expect(new JobTimeoutError({ message: 'slow' })._tag).toBe('JobTimeoutError');
    expect(new JobStalledError({ message: 'stalled', queue: 'q', jobId: 'a' })).toMatchObject({
      _tag: 'JobStalledError',
      queue: 'q',
      jobId: 'a',
    });
    expect(new SandboxError({ reason: 'crashed', message: 'crashed' })._tag).toBe('SandboxError');
    for (const error of [
      new UnrecoverableError({ message: 'x' }),
      new RetryLaterError({ delay: 0 }),
      new RateLimitedError({ delay: 0 }),
      new LockLostError({ jobId: 'a' }),
      new QueueBackendError({ message: 'x' }),
      new SandboxError({ reason: 'failed', message: 'x' }),
    ]) {
      expect(error).toBeInstanceOf(Error);
    }
  });

  it.live(
    'runs the README flow end to end through the index alone',
    () => {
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
          Effect.repeat({
            schedule: Schedule.spaced('20 millis'),
            until: (found) => found.state === JobState.COMPLETED,
          }),
          Effect.timeout('5 seconds'),
        );
        expect(job.result).toEqual({ messageId: 'sent-to-ada@example.com' });
        expect(job.progress).toEqual({ step: 'sending' });
        expect(yield* EmailQueue.getCounts()).toEqual({ ...NO_JOBS, completed: 1 });
        expect((yield* QueueBackend).time).toBeInstanceOf(Function);
      });
      return program.pipe(Effect.provide(sendEmail.pipe(Layer.provideMerge(MemoryBackend.layer))), Effect.scoped);
    },
    10_000,
  );
});
