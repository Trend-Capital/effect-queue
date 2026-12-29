import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import type { Scope } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { finish, newJob } from '../support/backend-test.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { NO_JOBS } from '../support/job-test.util.ts';
import { probedBackend, REDIS_CLIENTS } from '../support/redis.util.ts';
import type { Probe } from '../support/redis.util.ts';

const HOUR = 3_600_000;
/** More than a script looks at. */
const MANY = 300;

describe('control in Redis while other clients use the queue between its scripts', () => {
  for (const [client, makeClient] of Object.entries(REDIS_CLIENTS)) {
    function test(
      title: string,
      body: (queue: string, probe: Probe) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>,
    ) {
      it.live(`${title} (${client})`, () => {
        const probe: Probe = { scripts: 0, before: Effect.void };
        return runTest(probedBackend(makeClient(), probe), body(uniqueQueueName('redis-control'), probe));
      });
    }

    /** Has `f` run before each script of `operation`, with how many there were. */
    const between = <A, E>(
      probe: Probe,
      operation: Effect.Effect<A, E>,
      f: (scripts: number) => Effect.Effect<unknown, unknown>,
    ) =>
      Effect.suspend(() => {
        let scripts = 0;
        const step: Probe['before'] = Effect.suspend(() => {
          probe.before = Effect.void;
          return f(scripts++).pipe(
            Effect.mapError((cause) => new Redis.RedisError({ cause })),
            Effect.andThen(
              Effect.sync(() => {
                probe.before = step;
              }),
            ),
          );
        });
        probe.before = step;
        return operation.pipe(
          Effect.ensuring(
            Effect.sync(() => {
              probe.before = Effect.void;
            }),
          ),
          Effect.map((result) => ({ result, scripts })),
        );
      });

    const jobs = (label: string, delayMs = 0) =>
      Array.from({ length: MANY }, (_, i) =>
        newJob(`${label}-${String(i).padStart(4, '0')}`, { delayMs, priority: i % 3, isLifo: i % 2 === 1 }),
      );

    test('drain and clean end, though more is dispatched than they remove', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        for (const delayMs of [0, HOUR]) {
          const state = delayMs === 0 ? JobState.WAITING : JobState.DELAYED;
          for (const [name, operation] of Object.entries({
            drain: backend.drain(queue, { delayed: true }),
            clean: backend.clean(queue, { state, olderThanMs: 0 }),
          })) {
            yield* backend.add(queue, [...jobs('old-1', delayMs), ...jobs('old-2', delayMs)]);
            const { result, scripts } = yield* between(probe, operation, (nth) =>
              nth === 0 ? Effect.void : backend.add(queue, jobs(`new-${nth}`, delayMs)),
            );
            expect([name, state, result]).toEqual([name, state, 2 * MANY]);
            expect(scripts).toBeLessThan(25);
            expect(yield* backend.getCounts(queue)).toEqual({ ...NO_JOBS, [state]: (scripts - 1) * MANY });
            yield* backend.drain(queue, { delayed: true });
          }
        }
      }));

    test('promoteAll ends, though later jobs keep coming', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [...jobs('old-1', HOUR), ...jobs('old-2', HOUR)]);
        const { result, scripts } = yield* between(probe, backend.promoteAll(queue), (nth) =>
          nth === 0 ? Effect.void : backend.add(queue, jobs(`new-${nth}`, 2 * HOUR)),
        );
        expect(result).toBe(2 * MANY);
        expect(scripts).toBeLessThan(10);
      }));

    test('promoteAll passes over no job when the one that it had got to moves', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(queue, [...jobs('old-1', HOUR), ...jobs('old-2', HOUR)]);
        const { result } = yield* between(probe, backend.promoteAll(queue), (nth) =>
          nth === 1
            ? // Due before the rest, and dispatched too late to be promoted: the next script looks at 250 of these.
              backend.add(queue, jobs('new', HOUR / 2))
            : nth === 2
              ? backend.changeDelay(queue, 'new-0249', 2 * HOUR)
              : Effect.void,
        );
        expect(result).toBe(2 * MANY);
      }));

    test('retryJobs leaves a job that was retried and failed again before its turn', (queue, probe) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        // First in line, so that it runs right after its retry.
        const last = 'last';
        const ids = [last, ...jobs('job').map((job) => job.id)];
        yield* backend.add(
          queue,
          ids.map((id) => newJob(id, { isLifo: id === last })),
        );
        for (const id of ids) {
          yield* finish(queue, id, { isFailure: true });
        }
        yield* backend.retryJob(queue, last);
        yield* finish(queue, last, { isFailure: true });
        const { result } = yield* between(probe, backend.retryJobs(queue, { state: JobState.FAILED }), (nth) =>
          nth === 1
            ? Effect.gen(function* () {
                yield* backend.retryJob(queue, last);
                yield* finish(queue, last, { isFailure: true });
              }).pipe(Effect.provideService(QueueBackend, backend))
            : Effect.void,
        );
        expect(result).toBe(MANY);
        expect((yield* backend.getCounts(queue)).failed).toBe(1);
      }));
  }
});
