import { describe, expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import type { JobRecord } from '../../src/job/job.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import { KEYS, LANES, makeDice, makeSteps, STATES } from '../support/differential-step.util.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { POSTGRES_BACKENDS } from '../support/postgres.util.ts';
import { REDIS_BACKENDS } from '../support/redis.util.ts';

// The differential test runs one operation after another. Here several callers make them at once on the same few jobs, so
// what each answers cannot be told. Instead none may fail, and what is stored has to agree with itself afterwards. In memory
// each of them is one step, so there is nothing to run at once.
//
// To look for longer: `CONCURRENT_FROM=5000 CONCURRENT_SEEDS=100 bun run test <this file>`.
const FROM = Number(process.env['CONCURRENT_FROM'] ?? 1);
const SEEDS = Number(process.env['CONCURRENT_SEEDS'] ?? 12);
const STORES = { ...REDIS_BACKENDS, ...POSTGRES_BACKENDS };
const CALLERS = 8;
const STEPS = 60;
const EVERYTHING = { offset: 0, limit: 1_000_000 };

/** The backend, with a list of the calls that failed because of the store. */
function noteFailures(backend: QueueBackendShape) {
  const failures: Array<string> = [];
  const noted = Object.entries(backend).map(([name, method]) => {
    if (typeof method !== 'function') {
      return [name, method];
    }
    const call = method as (...args: ReadonlyArray<unknown>) => unknown;
    return [
      name,
      (...args: ReadonlyArray<unknown>) => {
        const result = call(...args);
        return Effect.isEffect(result)
          ? Effect.tapError(result, (error) =>
              Effect.sync(() => {
                if (error instanceof QueueBackendError) {
                  failures.push(`${name}: ${error.message}: ${String(error.cause)}`);
                }
              }),
            )
          : result;
      },
    ];
  });
  return { backend: Object.fromEntries(noted) as QueueBackendShape, failures };
}

/** What does not fit together in the store, while nobody uses these queues. */
function findContradictions(backend: QueueBackendShape, queues: ReadonlyArray<string>) {
  return Effect.gen(function* () {
    const found: Array<string> = [];
    const jobs = new Map<string, JobRecord & { readonly queue: string }>();
    for (const queue of queues) {
      for (const state of STATES) {
        for (const job of yield* backend.getJobs(queue, state, EVERYTHING)) {
          if (jobs.has(`${queue}/${job.id}`)) {
            found.push(`${job.id} is in two states`);
          }
          jobs.set(`${queue}/${job.id}`, { ...job, queue });
        }
      }
    }
    for (const { id, queue, state } of jobs.values()) {
      const pending = (yield* backend.getChildren(queue, id)).filter((child) => child.state === 'pending');
      if (state === JobState.WAITING_CHILDREN && pending.length === 0) {
        found.push(`${id} waits for no child`);
      }
      for (const child of pending) {
        const job = jobs.get(`${child.queue}/${child.id}`);
        if (job?.parent?.id !== id || job.finishedAt !== undefined) {
          found.push(`${id} waits for ${child.id}, which is ${job?.state ?? 'gone'}`);
        }
      }
    }
    for (const queue of queues) {
      const own = [...jobs.values()].filter((job) => job.queue === queue);
      for (const lane of LANES) {
        const { active, waiting } = yield* backend.getLane(queue, lane);
        const countOf = (state: JobState) =>
          own.filter((job) => job.state === state && job.options.lane === lane).length;
        if (active !== countOf(JobState.ACTIVE) || waiting !== countOf(JobState.WAITING)) {
          found.push(`lane ${lane} counts ${waiting} waiting and ${active} active jobs that are not there`);
        }
      }
      const counts: Readonly<Record<string, number>> = yield* backend.getCounts(queue);
      for (const state of STATES) {
        if (counts[state] !== own.filter((job) => job.state === state).length) {
          found.push(`${counts[state]} jobs are counted as ${state}`);
        }
      }
    }
    return found;
  });
}

function runSeed(seed: number) {
  return Effect.gen(function* () {
    const { backend, failures } = noteFailures(yield* QueueBackend);
    // Named alike, so that they share a slot on a cluster: there are flows between them.
    const queue = uniqueQueueName('concurrent');
    const queues = [queue, `${queue}-b`];
    yield* Effect.forEach(
      Array.from({ length: CALLERS }, (_, caller) => makeDice(seed * 1_000 + caller)),
      (dice) =>
        makeSteps(
          dice,
          queues,
          { backend, setTime: () => Effect.void, batching: 'all', awaited: new Set(), linked: new Set(), ends: [] },
          STEPS,
        ),
      { concurrency: 'unbounded' },
    ).pipe(Effect.scoped);
    const found = [...failures, ...(yield* findContradictions(backend, queues))];
    yield* Effect.forEach(queues, (queue) => backend.obliterate(queue));
    for (const queue of queues) {
      for (const key of KEYS) {
        if ((yield* backend.getDeduplicationJob(queue, key)) !== undefined) {
          found.push(`${key} is held after obliterate`);
        }
      }
    }
    return found.map((line) => `seed ${seed}: ${line}`);
  });
}

describe.each(Object.entries(STORES))('operations at once on %s', (_, layer) => {
  it.live(
    'never fail, and leave jobs, flows, lanes and counts that agree',
    () =>
      runTest(
        layer,
        Effect.gen(function* () {
          const seeds = Array.from({ length: SEEDS }, (__, i) => FROM + i);
          expect((yield* Effect.forEach(seeds, runSeed)).flat().join('\n')).toBe('');
        }),
      ),
    60_000 + SEEDS * 5_000,
  );
});
