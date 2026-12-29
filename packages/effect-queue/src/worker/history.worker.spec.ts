import { describe, expect, it } from '@effect/vitest';
import { Context, Deferred, Effect, Logger } from 'effect';
import { TestClock } from 'effect/testing';
import { LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import { makeJobLog, makeLineBuffer } from './history.worker.ts';

const DOWN = new QueueBackendError({ message: 'down' });

/** A log that is written with `write`, which gets the number of the call, and what it stored. */
function makeLog(write: (call: number) => Effect.Effect<void, QueueBackendError | LockLostError>, keep = 100) {
  return Effect.map(Effect.context<never>(), (context) => {
    const stored: Array<string> = [];
    const calls = { count: 0 };
    const log = makeJobLog({
      context,
      keep,
      write: ({ lines }) =>
        Effect.suspend(() => write(++calls.count)).pipe(Effect.andThen(Effect.sync(() => stored.push(...lines)))),
    });
    return { log, stored, calls };
  });
}

/** Runs the fibers that have something to do. */
const settle = TestClock.adjust(0);

describe('makeJobLog', () => {
  // Regression: the sender that waited to try again was interrupted, and its lines were lost with it.
  it.effect('stores the lines of a job that ends while the store is left alone after a failure', () =>
    Effect.gen(function* () {
      const { calls, log, stored } = yield* makeLog((call) => (call === 1 ? Effect.fail(DOWN) : Effect.void));
      log.append('a');
      yield* settle;
      expect(calls.count).toBe(1);
      log.append('b');
      yield* log.flush;
      expect(stored).toEqual(['a', 'b']);
      expect(calls.count).toBe(2);
    }),
  );

  it.effect('tries again after a second while the job runs, also after a defect', () =>
    Effect.gen(function* () {
      const { calls, log, stored } = yield* makeLog((call) =>
        call === 1 ? Effect.die(new Error('driver')) : call === 2 ? Effect.fail(DOWN) : Effect.void,
      );
      log.append('a');
      yield* settle;
      yield* TestClock.adjust('1 second');
      expect([calls.count, stored]).toEqual([2, []]);
      expect(log.isStored()).toBe(false);
      yield* TestClock.adjust('1 second');
      expect([calls.count, stored]).toEqual([3, ['a']]);
      expect(log.isStored()).toBe(true);
    }),
  );

  it.effect('gives up after a few tries once the job has ended, and says how many lines are lost', () =>
    Effect.gen(function* () {
      const { calls, log } = yield* makeLog(() => Effect.die(new Error('driver')));
      const warnings: Array<string> = [];
      const logger = Logger.make(({ message }) => warnings.push(String(message)));
      log.append('a');
      log.append('b');
      const flushing = yield* log.flush.pipe(Effect.provide(Logger.layer([logger])), Effect.forkChild);
      yield* TestClock.adjust('10 seconds');
      expect(flushing.pollUnsafe()).toBeDefined();
      expect(warnings.join()).toContain('Lost the last 2 line(s)');
      expect(calls.count).toBeLessThan(10);
    }),
  );

  it.effect('sends nothing any more once it is closed, or the lock is lost', () =>
    Effect.gen(function* () {
      const failing = yield* makeLog(() => Effect.fail(DOWN));
      failing.log.append('a');
      yield* settle;
      failing.log.close();
      yield* TestClock.adjust('1 minute');
      expect(failing.calls.count).toBe(1);

      const lost = yield* makeLog(() => Effect.fail(new LockLostError({ jobId: 'a' })));
      lost.log.append('a');
      yield* settle;
      lost.log.append('b');
      yield* TestClock.adjust('1 minute');
      expect(lost.calls.count).toBe(1);
      expect(lost.log.isStored()).toBe(true);
    }),
  );

  it.effect('sends what is logged during a call together in the next', () =>
    Effect.gen(function* () {
      const answer = yield* Deferred.make<void>();
      const { calls, log, stored } = yield* makeLog((call) => (call === 1 ? Deferred.await(answer) : Effect.void));
      log.append('a');
      yield* settle;
      for (const line of ['b', 'c', 'd']) {
        log.append(line);
      }
      yield* settle;
      expect(calls.count).toBe(1);
      yield* Deferred.succeed(answer, undefined);
      yield* log.flush;
      expect([calls.count, stored]).toEqual([2, ['a', 'b', 'c', 'd']]);
    }),
  );

  it.effect('needs nothing but the context it is given', () =>
    Effect.sync(() => {
      const log = makeJobLog({ context: Context.empty(), keep: 0, write: () => Effect.die('not to be called') });
      log.append('a');
      expect(log.isStored()).toBe(true);
    }),
  );
});

describe('makeLineBuffer', () => {
  it('holds twice the lines that are kept, and counts the ones it leaves out', () => {
    const buffer = makeLineBuffer(10);
    for (let i = 1; i <= 1_005; i++) {
      buffer.add(String(i));
    }
    const { lines, skipped } = buffer.take();
    expect([skipped, lines[0], lines.at(-1), lines.length]).toEqual([995, '996', '1005', 10]);
    expect(buffer.isEmpty()).toBe(true);
  });

  it('leaves out the lines before a gap', () => {
    const buffer = makeLineBuffer(3);
    buffer.add('a');
    buffer.add('f', 4);
    expect(buffer.take()).toEqual({ lines: ['f'], skipped: 5 });
  });

  it('has what was put back before the lines that came since', () => {
    const buffer = makeLineBuffer(10);
    ['a', 'b', 'c'].forEach((line) => buffer.add(line));
    const batch = buffer.take(2);
    buffer.add('d');
    buffer.putBack(batch);
    expect(buffer.take()).toEqual({ lines: ['a', 'b', 'c', 'd'], skipped: 0 });
  });

  it('cuts a line at 4,000 bytes', () => {
    const buffer = makeLineBuffer(1);
    buffer.add('é'.repeat(5_000));
    expect(buffer.take().lines[0]).toMatch(/^é+… \[\d+ characters cut\]$/);
  });
});
