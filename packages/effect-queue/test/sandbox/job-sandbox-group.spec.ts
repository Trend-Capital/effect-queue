import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as QueueStore from '../../src/backend/queue-store.definition.ts';
import * as JobType from '../../src/job/job-type.definition.ts';
import { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as Sandbox from '../../src/sandbox/job.sandbox.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { defineGroup, ImageResize, ResizeRefusedError, TextCount } from '../fixture/group-sandbox.fixture.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { makeQueue, PLATFORMS } from './sandbox-platform.util.ts';

const DUE = new Date('2026-12-28T10:00:00.000Z');
const FAST = { blockTimeout: '200 millis', stalledInterval: '100 millis' } as const;

type Group = ReturnType<typeof defineGroup>;

function awaitEnd(group: Group, id: string) {
  return eventually(
    Effect.map(group.getJob(id), Option.getOrThrow),
    (job) => job.state === JobState.COMPLETED || job.state === JobState.FAILED,
    '10 seconds',
  );
}

for (const [platformName, platform] of Object.entries(PLATFORMS)) {
  describe(`Sandbox for a group on ${platformName}`, () => {
    function test(
      title: string,
      options: Partial<Sandbox.SandboxOptions> & Sandbox.SandboxGroupOptions<typeof ImageResize | typeof TextCount>,
      body: (group: Group) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      it.live(
        title,
        () => {
          const group = defineGroup(uniqueQueueName('sandbox-group'));
          const worker = Sandbox.layerGroup(group, { size: 1, ...FAST, ...options }).pipe(
            Layer.provide(platform.layer(platform.groupEntry)),
            Layer.provideMerge(MemoryBackend.layer),
          );
          return runTest(worker, body(group));
        },
        20_000,
      );
    }

    test('runs each type of job with its handler in the sandbox, and stores its result', {}, (group) =>
      Effect.gen(function* () {
        const image = yield* group.dispatch(ImageResize, { width: 4, due: DUE });
        const text = yield* group.dispatch(TextCount, { text: 'hello' });
        const resized = yield* awaitEnd(group, image.id);
        const counted = yield* awaitEnd(group, text.id);
        expect(resized).toMatchObject({
          name: 'image-resize',
          state: JobState.COMPLETED,
          result: { width: 8, at: new Date(DUE.getTime() + 1) },
        });
        const { pid, threadId } = resized.result as { pid: number; threadId: number };
        expect(platform.isProcess ? pid !== process.pid : threadId !== 0).toBe(true);
        expect(counted).toMatchObject({ name: 'text-count', state: JobState.COMPLETED, result: 5 });
        expect((yield* group.getLogs(image.id)).lines.map(({ text: line }) => line)).toEqual(['attempt 1']);
      }),
    );

    test('stores the typed error of a type, and fails at once on UnrecoverableError', {}, (group) =>
      Effect.gen(function* () {
        const refused = yield* group.dispatch(ImageResize, { width: -1, due: DUE });
        const hopeless = yield* group.dispatch(ImageResize, { width: 0, due: DUE });
        const untyped = yield* group.dispatch(TextCount, { text: '' });
        const last = yield* awaitEnd(group, refused.id);
        expect((yield* group.getAttempts(refused.id))[0]?.error).toMatchObject({
          tag: 'ResizeRefusedError',
          stack: expect.stringContaining('group-sandbox.fixture') as string,
        });
        expect(last).toMatchObject({
          state: JobState.FAILED,
          attemptsMade: 3,
          error: new ResizeRefusedError({ at: DUE }),
        });
        expect(yield* awaitEnd(group, hopeless.id)).toMatchObject({ state: JobState.FAILED, attemptsMade: 1 });
        const failed = yield* awaitEnd(group, untyped.id);
        expect(failed).toMatchObject({ state: JobState.FAILED, attemptsMade: 3, error: undefined });
        expect(failed.failedReason).toContain('no text');
      }),
    );

    const seen: Array<unknown> = [];
    test(
      'asks the backoff of the type that failed, with its payload and its error',
      {
        backoff: {
          'image-resize': ({ attempt, payload }, error) => {
            seen.push([attempt, payload, error]);
            return 5;
          },
        },
      },
      (group) =>
        Effect.gen(function* () {
          const refused = yield* group.dispatch(ImageResize, { width: -1, due: DUE });
          const untyped = yield* group.dispatch(TextCount, { text: '' });
          yield* awaitEnd(group, refused.id);
          yield* awaitEnd(group, untyped.id);
          const error = new ResizeRefusedError({ at: DUE });
          expect(seen).toEqual([
            [1, { width: -1, due: DUE }, error],
            [2, { width: -1, due: DUE }, error],
          ]);
        }),
    );

    it.live(
      'runs only the types in the sandbox that are given its handlers',
      () => {
        const group = defineGroup(uniqueQueueName('sandbox-group'));
        return runTest(
          Sandbox.layerPool({ size: 1 }).pipe(
            Layer.provide(platform.layer(platform.groupEntry)),
            Layer.provideMerge(MemoryBackend.layer),
          ),
          Effect.gen(function* () {
            const sandboxed = yield* Sandbox.handlerGroup(group);
            yield* JobWorker.makeGroup(
              group,
              { ...sandboxed, 'text-count': { handler: () => Effect.succeed(-1) } },
              FAST,
            );
            const image = yield* group.dispatch(ImageResize, { width: 4, due: DUE });
            const refused = yield* group.dispatch(ImageResize, { width: -1, due: DUE }, { attempts: 1 });
            const text = yield* group.dispatch(TextCount, { text: 'hello' });
            expect((yield* awaitEnd(group, image.id)).result).toMatchObject({ width: 8 });
            expect((yield* awaitEnd(group, refused.id)).error).toEqual(new ResizeRefusedError({ at: DUE }));
            expect((yield* awaitEnd(group, text.id)).result).toBe(-1);
          }),
        );
      },
      20_000,
    );

    test('puts back a job of a type that the group does not have, and fails one that cannot be read', {}, (group) =>
      Effect.gen(function* () {
        const Unknown = JobType.define({ name: 'video-cut', payload: Schema.Struct({ width: Schema.String }) });
        const Changed = JobType.define({ name: 'image-resize', payload: Schema.Struct({ width: Schema.String }) });
        const unknown = yield* JobQueue.group({ name: group.name, jobs: [Unknown] }).dispatch(Unknown, { width: '1' });
        const changed = yield* JobQueue.group({ name: group.name, jobs: [Changed] }).dispatch(Changed, { width: '1' });
        const backend = yield* eventually(
          group.getCounts(),
          (counts) => counts.delayed === 1 && counts.failed === 1,
          '10 seconds',
        );
        expect(backend).toMatchObject({ waiting: 0, active: 0 });
        const delayed = yield* group.getJobs(JobState.DELAYED);
        expect(delayed.unreadable.map(({ record }) => record.id)).toEqual([unknown.id]);
        const failed = yield* group.getJobs(JobState.FAILED);
        expect(failed.unreadable.map(({ record }) => record.id)).toEqual([changed.id]);
        expect(failed.unreadable[0]?.record.attemptsMade).toBe(1);
        expect(failed.unreadable[0]?.record.failedReason).toContain('invalid payload');
      }),
    );
  });
}

describe('the types of a sandboxed group', () => {
  it('has a handler for every type and no backoff', () => {
    const group = defineGroup('types');
    const count = { handler: () => Effect.succeed(1) };
    // @ts-expect-error -- `image-resize` has no handler
    expect(() => Sandbox.serveGroup(group, { 'text-count': count })).toThrow('no handler for image-resize');
    const resize = { handler: () => Effect.die('never run') };
    Sandbox.serveGroup(group, { 'image-resize': resize, 'text-count': count });
    // @ts-expect-error -- the worker decides on the backoff, not the thread
    Sandbox.serveGroup(group, { 'image-resize': resize, 'text-count': { ...count, backoff: () => 5 } });
  });
});

describe('Sandbox for queues in another store', () => {
  const platform = Object.values(PLATFORMS)[0];
  if (platform === undefined) {
    throw new Error('There is no platform');
  }

  it.live(
    'takes the jobs of a group and of a queue from the store that they are bound to',
    () => {
      const Images = QueueStore.named('sandbox-images');
      const group = JobQueue.group({
        name: uniqueQueueName('sandbox-stored'),
        jobs: [ImageResize, TextCount],
        store: Images,
      });
      const queue = JobQueue.define({ ...makeQueue(), store: Images });
      const workers = Layer.mergeAll(
        Sandbox.layerGroup(group, { size: 1, ...FAST }).pipe(Layer.provide(platform.layer(platform.groupEntry))),
        Sandbox.layer(queue, { size: 1, ...FAST }).pipe(Layer.provide(platform.layer())),
      );
      // Without a default store, whose need would be a type error.
      return runTest(
        workers.pipe(Layer.provideMerge(QueueStore.layer(Images, MemoryBackend.layer))),
        Effect.gen(function* () {
          const text = yield* group.dispatch(TextCount, { text: 'hello' });
          const task = yield* queue.dispatch({ kind: 'ok' });
          const isDone = ({ completed }: { readonly completed: number }) => completed === 1;
          yield* eventually(group.getCounts(), isDone, '10 seconds');
          yield* eventually(queue.getCounts(), isDone, '10 seconds');
          expect(Option.getOrThrow(yield* group.getJob(text.id)).result).toBe(5);
          expect(Option.getOrThrow(yield* queue.getJob(task.id)).attemptsStarted).toBe(1);
        }),
      );
    },
    20_000,
  );
});
