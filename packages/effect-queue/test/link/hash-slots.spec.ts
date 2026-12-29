import { describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Schema } from 'effect';
import type { Scope } from 'effect';
import { reporterQueue } from '../../src/backend/link.util.ts';
import { QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import type { RedisBackendOptions } from '../../src/backend/redis.backend.ts';
import { JobFlow, JobQueue, JobState, JobWorker, QueueBackend, QueueStore, StoreLink } from '../../src/index.ts';
import { newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { FAST, NO_JOBS } from '../support/job-test.util.ts';
import { awaitJob, newPrefix } from '../support/link-test.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

const Emails = QueueStore.named('emails');
const DEFAULTS = { attempts: 1, removeOnComplete: false, removeOnFail: false } as const;

function makeQueues() {
  const text = { payload: Schema.String, result: Schema.String, defaults: DEFAULTS };
  return {
    orders: JobQueue.define({ ...text, name: uniqueQueueName('order') }),
    emails: JobQueue.define({ ...text, name: uniqueQueueName('email'), store: Emails }),
  };
}

type Queues = ReturnType<typeof makeQueues>;
type Setup = { readonly parents: RedisBackendOptions; readonly children: RedisBackendOptions };

/** Two stores on one cluster. What a script may touch is checked by the backend, so a plain Redis will do. */
function test(
  title: string,
  setup: (prefix: string) => Setup,
  body: (
    queues: Queues,
  ) => Effect.Effect<void, unknown, QueueBackend | typeof Emails.Identifier | StoreLink | Scope.Scope>,
) {
  for (const [client, makeClient] of Object.entries(REDIS_CLIENTS)) {
    it.live(`${title} (${client})`, () => {
      const { children, parents } = setup(newPrefix());
      const stores = Layer.merge(
        RedisBackend.layer({ ...parents, isCluster: true }),
        QueueStore.layer(Emails, RedisBackend.layer({ ...children, isCluster: true })),
      ).pipe(Layer.provide(makeClient()));
      const layer = StoreLink.layer([QueueBackend, Emails]).pipe(Layer.provideMerge(stores));
      return runTest(
        layer,
        Effect.suspend(() => body(makeQueues())),
      );
    });
  }
}

const dispatchOrder = ({ emails, orders }: Queues) =>
  JobFlow.dispatch(
    JobFlow.job(orders, 'order', {
      options: { jobId: 'o' },
      children: [JobFlow.job(emails, 'a', { options: { jobId: 'a' } })],
    }),
  );

const runsBoth = (queues: Queues) =>
  Effect.gen(function* () {
    yield* dispatchOrder(queues);
    yield* Effect.forkScoped(JobWorker.run(queues.emails, () => Effect.succeed('sent'), FAST));
    yield* Effect.forkScoped(JobWorker.run(queues.orders, () => Effect.succeed('done'), FAST));
    yield* awaitJob(queues.orders, 'o', JobState.COMPLETED);
    expect(yield* JobFlow.getChildren(queues.orders, 'o', queues.emails)).toMatchObject([
      { state: 'completed', result: 'sent' },
    ]);
  });

describe('a flow over hash slots of a cluster', () => {
  test(
    'goes from one store in a slot to another',
    (prefix) => ({ parents: { prefix: `{${prefix}a}` }, children: { prefix: `{${prefix}b}` } }),
    runsBoth,
  );

  test(
    'needs only the queues of such flows in one slot, with those of the link',
    (prefix) => {
      const hashTag = (tag: string, name: string) => (queue: string) =>
        queue.startsWith('~') || queue.startsWith(name) ? tag : undefined;
      return {
        parents: { prefix: `${prefix}a`, hashTag: hashTag('orders', 'order') },
        children: { prefix: `${prefix}b`, hashTag: hashTag('emails', 'email') },
      };
    },
    runsBoth,
  );

  test(
    'is refused by the dispatch if the queue of the parent is in another slot than that of the link',
    (prefix) => ({ parents: { prefix: `${prefix}a` }, children: { prefix: `{${prefix}b}` } }),
    (queues) =>
      Effect.gen(function* () {
        const error = yield* Effect.flip(dispatchOrder(queues));
        expect(error).toBeInstanceOf(QueueBackendError);
        expect(error.message).toContain(`"${queues.orders.name}" and "~to/emails" are in different hash slots`);
        expect(error.message).toContain('linked');
        expect(yield* queues.orders.getCounts()).toEqual(NO_JOBS);
      }),
  );

  test(
    'fails with its reason if the queue of the child is in another slot than that of the link',
    (prefix) => ({ parents: { prefix: `{${prefix}a}` }, children: { prefix: `${prefix}b` } }),
    (queues) =>
      Effect.gen(function* () {
        yield* dispatchOrder(queues);
        const failed = yield* awaitJob(queues.orders, 'o', JobState.FAILED);
        expect(failed.failedReason).toContain('are in different hash slots');
        expect(yield* queues.emails.getCounts()).toEqual(NO_JOBS);
      }),
  );

  test(
    'is not added by a sender that comes too late',
    (prefix) => ({ parents: { prefix: `{${prefix}a}` }, children: { prefix: `{${prefix}b}` } }),
    ({ emails }) =>
      Effect.gen(function* () {
        const store = yield* Effect.service(Emails);
        const child = { queue: emails.name, job: newJob('a'), onFailure: 'ignore' as const, children: [] };
        const flow = { queue: reporterQueue('someone'), job: newJob('r'), children: [child] };
        const notAfter = (yield* store.time(emails.name)) - 1;
        expect((yield* Effect.flip(store.addFlows([flow], { notAfter })))._tag).toBe('QueueBackendError');
        expect(yield* emails.getCounts()).toEqual(NO_JOBS);
      }),
  );
});
