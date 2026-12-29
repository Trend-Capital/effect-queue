import { describe, expect, it } from '@effect/vitest';
import { Effect, Fiber } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import {
  claim,
  claimMany,
  expectClaimed,
  expectClaimedMany,
  fail,
  finish,
  getJobOrFail,
  newJob,
} from '../support/backend-test.util.ts';

const HOUR = 3_600_000;

describe('control in memory while other fibers use the queue between its batches', () => {
  // More than a batch. The last one goes first in line, so that it can run right after it is put there.
  const jobs = (delayMs: number) => [
    ...Array.from({ length: 1_200 }, (_, i) => newJob(`j${i}`, { delayMs })),
    newJob('last', { delayMs: delayMs === 0 ? 0 : delayMs + 1, isLifo: true }),
  ];

  it.effect('retryJobs leaves a job that was retried and failed again before its turn', () =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const ended = yield* backend.add('q', jobs(0));
      const { length: count } = expectClaimedMany(yield* claimMany('q', 't', ended.length));
      expect(count).toBe(ended.length);
      yield* Effect.forEach(ended, ({ id }) => fail('q', id, 't'));
      const retrying = yield* Effect.forkChild(backend.retryJobs('q', { state: JobState.FAILED }), {
        startImmediately: true,
      });
      expect((yield* backend.getCounts('q')).failed).toBe(201);
      expect(yield* backend.retryJob('q', 'last')).toBe('retried');
      yield* finish('q', 'last', { isFailure: true });
      expect(yield* Fiber.join(retrying)).toBe(1_200);
      expect((yield* getJobOrFail('q', 'last')).state).toBe(JobState.FAILED);
    }).pipe(Effect.provide(MemoryBackend.layer)),
  );

  it.effect('promoteAll leaves a job that ran and was put back for later before its turn', () =>
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* backend.add('q', jobs(HOUR));
      const promoting = yield* Effect.forkChild(backend.promoteAll('q'), { startImmediately: true });
      expect((yield* backend.getCounts('q')).delayed).toBe(201);
      expect(yield* backend.promote('q', 'last')).toBe('promoted');
      expect(expectClaimed(yield* claim('q', 't')).id).toBe('last');
      yield* backend.retry('q', { id: 'last', token: 't', delayMs: HOUR, reason: 'later', isAttempt: true });
      expect(yield* Fiber.join(promoting)).toBe(1_200);
      expect((yield* getJobOrFail('q', 'last')).state).toBe(JobState.DELAYED);
    }).pipe(Effect.provide(MemoryBackend.layer)),
  );
});
