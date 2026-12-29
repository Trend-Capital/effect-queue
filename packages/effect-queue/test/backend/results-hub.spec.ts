import { describe, expect, it } from '@effect/vitest';
import { Context, Effect, Exit, Fiber, Queue, Scope } from 'effect';
import { TestClock } from 'effect/testing';
import type { JobEnd } from '../../src/backend/contract/results.type.ts';
import { QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import { makeResultOperations, RESULT_BATCH } from '../../src/backend/results-hub.util.ts';
import type { Answer, Mailbox, RegisteredWait } from '../../src/backend/results-hub.util.ts';
import { newJob } from '../support/backend-test.util.ts';

const QUEUE = 'queue';
const DONE: JobEnd = { state: 'completed', result: '1' };
const LATER: JobEnd = { state: 'completed', result: '2' };

type FakeStore = {
  /** What was asked of the store, in order. */
  readonly calls: Array<string>;
  readonly registered: Array<RegisteredWait>;
  readonly forgotten: Array<number>;
  /** What the next `collect` returns. */
  answers: ReadonlyArray<Answer>;
  readonly signals: Queue.Queue<void, QueueBackendError>;
  register: Mailbox['register'];
  add: Mailbox['add'];
};

const broken = new QueueBackendError({ message: 'no connection' });

/** The operations over a store that is nothing but what a test makes of it. */
function overFakeStore({ hasSignals = true }: { readonly hasSignals?: boolean } = {}) {
  return Effect.gen(function* () {
    const store: FakeStore = {
      calls: [],
      registered: [],
      forgotten: [],
      answers: [],
      signals: yield* Queue.unbounded<void, QueueBackendError>(),
      register: (_queue, waits) => Effect.succeed(waits.map(() => 'pending')),
      add: (_queue, job) => Effect.succeed({ added: { id: job.id, isDuplicate: false }, registration: 'pending' }),
    };
    const mailbox: Mailbox = {
      register: (queue, waits, isAgain) =>
        Effect.suspend(() => {
          store.calls.push(isAgain ? `again ${waits.length}` : `register ${waits.length}`);
          store.registered.push(...waits);
          return store.register(queue, waits, isAgain);
        }),
      add: (queue, job, nonce) =>
        Effect.suspend(() => {
          store.registered.push({ id: job.id, nonce });
          return store.add(queue, job, nonce);
        }),
      collect: (_queues, deliver) =>
        Effect.sync(() => {
          store.calls.push('collect');
          const { answers } = store;
          store.answers = [];
          deliver(answers);
          return answers.length;
        }),
      signals: hasSignals
        ? Effect.acquireRelease(
            Effect.sync(() => {
              store.calls.push('listen');
              return store.signals;
            }),
            () => Effect.sync(() => store.calls.push('stop listening')),
          )
        : undefined,
      forget: (waits) => {
        store.forgotten.push(...waits.map((wait) => wait.nonce));
      },
      close: () => Effect.sync(() => store.calls.push('close')),
    };
    const operations = yield* makeResultOperations(() => {
      store.calls.push('open');
      return mailbox;
    }, 'Fake');
    /** Lets a job end, as far as the store tells. */
    const end = (id: string, nonce: number, jobEnd: JobEnd = DONE) =>
      Effect.andThen(
        Effect.sync(() => {
          store.answers = [...store.answers, { queue: QUEUE, id, nonce, end: jobEnd }];
        }),
        Queue.offer(store.signals, undefined),
      );
    const wait = (id: string) => Effect.forkChild(operations.awaitResult(QUEUE, id), { startImmediately: true });
    return { ...operations, store, end, wait };
  });
}

/** Lets every fiber get as far as it can without the clock. */
const settle = TestClock.adjust(0);

describe('waiting for results through one mailbox', () => {
  it.effect('opens it once for all who wait, and closes it a while after the last', () =>
    Effect.gen(function* () {
      const { end, store, wait } = yield* overFakeStore();
      const fibers = yield* Effect.forEach(['a', 'b', 'a'], wait);
      yield* settle;
      expect(store.calls.filter((call) => call !== 'collect')).toEqual(['open', 'listen', 'register 2']);
      expect(store.registered).toEqual([
        { id: 'a', nonce: 3 },
        { id: 'b', nonce: 2 },
      ]);
      yield* end('a', 3);
      yield* end('b', 2, LATER);
      expect(yield* Fiber.joinAll(fibers)).toEqual([DONE, LATER, DONE]);
      expect(store.forgotten.toSorted()).toEqual([1, 2, 3]);
      yield* TestClock.adjust('4 seconds');
      expect(store.calls).not.toContain('close');
      yield* TestClock.adjust('10 seconds');
      expect(store.calls.slice(-2).toSorted()).toEqual(['close', 'stop listening']);
      const again = yield* wait('c');
      yield* settle;
      expect(store.calls.filter((call) => call === 'open')).toHaveLength(2);
      yield* Fiber.interrupt(again);
    }),
  );

  it.effect('registers many in batches', () =>
    Effect.gen(function* () {
      const { store, wait } = yield* overFakeStore();
      const count = RESULT_BATCH * 2 + 1;
      yield* Effect.forEach(
        Array.from({ length: count }, (_, i) => `job-${i}`),
        wait,
      );
      yield* settle;
      expect(store.calls.filter((call) => call.startsWith('register'))).toEqual([
        `register ${RESULT_BATCH}`,
        `register ${RESULT_BATCH}`,
        'register 1',
      ]);
    }),
  );

  it.effect('does not give a wait the answer to one before it', () =>
    Effect.gen(function* () {
      const { end, wait } = yield* overFakeStore();
      const first = yield* wait('a');
      yield* settle;
      const second = yield* wait('a');
      yield* settle;
      yield* end('a', 1);
      expect(yield* Fiber.join(first)).toEqual(DONE);
      yield* settle;
      expect(second.pollUnsafe()).toBeUndefined();
      yield* end('a', 2, LATER);
      expect(yield* Fiber.join(second)).toEqual(LATER);
    }),
  );

  it.effect('gives a dispatch the answer that came before the store said which job stands for it', () =>
    Effect.gen(function* () {
      const { addAwaited, end, store } = yield* overFakeStore();
      store.add = () =>
        Effect.gen(function* () {
          yield* end('holder', 1);
          yield* settle;
          return { added: { id: 'holder', isDuplicate: true }, registration: 'pending' as const };
        });
      const added = yield* addAwaited(QUEUE, newJob('own'));
      expect(added).toMatchObject({ id: 'holder', isDuplicate: true });
      expect(yield* added.end).toEqual(DONE);
    }),
  );

  it.effect('fails those whose registration fails, and nobody else', () =>
    Effect.gen(function* () {
      const { end, store, wait } = yield* overFakeStore();
      const first = yield* wait('a');
      yield* settle;
      store.register = () => Effect.fail(broken);
      expect(yield* Effect.flip(Fiber.join(yield* wait('b')))).toEqual(broken);
      store.register = () => Effect.die('a bug');
      expect(Exit.hasDies(yield* Fiber.await(yield* wait('c')))).toBe(true);
      yield* end('a', 1);
      expect(yield* Fiber.join(first)).toEqual(DONE);
    }),
  );

  it.effect('gives up on a store that does not answer a registration', () =>
    Effect.gen(function* () {
      const { store, wait } = yield* overFakeStore();
      store.register = () => Effect.never;
      const fiber = yield* wait('a');
      yield* TestClock.adjust('10 seconds');
      expect((yield* Effect.flip(Fiber.join(fiber))).message).toContain('does not answer');
    }),
  );

  it.effect('looks again and again without signals, and when they stop coming', () =>
    Effect.gen(function* () {
      const without = yield* overFakeStore({ hasSignals: false });
      const polled = yield* without.wait('a');
      yield* settle;
      without.store.answers = [{ queue: QUEUE, id: 'a', nonce: 1, end: DONE }];
      yield* TestClock.adjust('500 millis');
      expect(yield* Fiber.join(polled)).toEqual(DONE);

      const lossy = yield* overFakeStore();
      const unannounced = yield* lossy.wait('a');
      yield* settle;
      lossy.store.answers = [{ queue: QUEUE, id: 'a', nonce: 1, end: DONE }];
      yield* TestClock.adjust('5 seconds');
      expect(yield* Fiber.join(unannounced)).toEqual(DONE);
    }),
  );

  it.effect('listens again when the connection for that is lost, and polls until then', () =>
    Effect.gen(function* () {
      const { store, wait } = yield* overFakeStore();
      const fiber = yield* wait('a');
      yield* settle;
      yield* Queue.fail(store.signals, broken);
      yield* settle;
      store.answers = [{ queue: QUEUE, id: 'a', nonce: 1, end: DONE }];
      yield* TestClock.adjust('5 seconds');
      expect(yield* Fiber.join(fiber)).toEqual(DONE);
      expect(store.calls.filter((call) => call === 'listen').length).toBeGreaterThan(1);
    }),
  );

  it.effect('registers every wait again once in a while, and believes that a job is gone only without an answer', () =>
    Effect.gen(function* () {
      const { store, wait } = yield* overFakeStore();
      const [forgotten, gone, answered, waiting] = yield* Effect.all([
        wait('forgotten'),
        wait('gone'),
        wait('answered'),
        wait('waiting'),
      ]);
      yield* settle;
      store.register = (_queue, waits) =>
        Effect.sync(() => {
          store.answers = [{ queue: QUEUE, id: 'answered', nonce: 3, end: LATER }];
          return waits.map(({ id }) =>
            id === 'waiting' ? 'pending' : id === 'forgotten' ? DONE : { state: 'not-found' },
          );
        });
      yield* TestClock.adjust('29 seconds');
      expect(store.calls).not.toContain('again 4');
      yield* TestClock.adjust('6 seconds');
      expect(store.calls).toContain('again 4');
      expect(yield* Fiber.join(forgotten)).toEqual(DONE);
      expect(yield* Fiber.join(answered)).toEqual(LATER);
      expect(yield* Fiber.join(gone)).toEqual({ state: 'not-found' });
      expect(waiting.pollUnsafe()).toBeUndefined();
    }),
  );

  it.effect('fails everyone when the backend is closed', () =>
    Effect.gen(function* () {
      const scope = yield* Scope.make();
      const { awaitResult, store, wait } = yield* Effect.provideService(overFakeStore(), Scope.Scope, scope);
      const fiber = yield* wait('a');
      yield* settle;
      yield* Scope.close(scope, Exit.void);
      expect((yield* Effect.flip(Fiber.join(fiber))).message).toContain('was closed');
      expect((yield* Effect.flip(awaitResult(QUEUE, 'b'))).message).toContain('was closed');
      expect(store.calls).toContain('close');
    }),
  );

  it.effect('works with the context of the backend, not with that of whoever came first', () =>
    Effect.gen(function* () {
      const Tenant = Context.Reference<string>('Tenant', { defaultValue: () => 'nobody' });
      const seen: Array<string> = [];
      const { store, wait } = yield* overFakeStore();
      store.register = (_queue, waits) =>
        Effect.map(Effect.service(Tenant), (tenant) => {
          seen.push(tenant);
          return waits.map(() => 'pending' as const);
        });
      yield* Effect.provideService(wait('a'), Tenant, 'somebody');
      yield* settle;
      expect(seen).toEqual(['nobody']);
    }),
  );
});
