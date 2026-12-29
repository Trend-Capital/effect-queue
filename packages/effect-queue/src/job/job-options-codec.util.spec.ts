import { describe, expect, it } from '@effect/vitest';
import { packJobOptions, packScheduleId, unpackJobOptions } from './job-options-codec.util.ts';
import { DEFAULT_JOB_OPTIONS } from './job.type.ts';
import type { StoredJobOptions } from './job.type.ts';

describe('packJobOptions', () => {
  it('writes the defaults in 32 characters', () => {
    expect(packJobOptions(DEFAULT_JOB_OPTIONS)).toBe('3;e1000;300000;0.25;1000/;5000/');
  });

  it.each<[string, StoredJobOptions]>([
    ['the defaults', DEFAULT_JOB_OPTIONS],
    [
      'fractions, zeros and booleans',
      {
        attempts: 1,
        backoff: { type: 'fixed', delay: 0.5, maxDelay: 0, jitter: 0 },
        removeOnComplete: true,
        removeOnFail: false,
      },
    ],
    [
      'the largest numbers',
      {
        attempts: Number.MAX_SAFE_INTEGER,
        backoff: { type: 'exponential', delay: 1e300, maxDelay: 1e-7, jitter: 1 / 3 },
        removeOnComplete: { count: 0, age: Number.MAX_SAFE_INTEGER },
        removeOnFail: { age: 0 },
      },
    ],
    [
      'limits left out',
      { attempts: 2, backoff: { type: 'fixed', delay: 10 }, removeOnComplete: {}, removeOnFail: { count: 1 } },
    ],
    ['a timeout', { ...DEFAULT_JOB_OPTIONS, timeoutMs: 1_500 }],
    ['what is kept of its runs', { ...DEFAULT_JOB_OPTIONS, recordAttempts: 'all', keepLogs: 0 }],
    [
      'the schedule of a job, whatever its id',
      { ...DEFAULT_JOB_OPTIONS, schedule: { id: 'a;b=c/d%2F ü😀', dueAt: 8.64e15 }, removeOnCancel: true },
    ],
    ['a lane, whatever its name', { ...DEFAULT_JOB_OPTIONS, lane: 'a;b=c/d%2F ü😀\n"' }],
    ['an option that few jobs have', { ...DEFAULT_JOB_OPTIONS, removeOnCancel: { count: 0, age: 5 } }],
  ])('gives back %s', (_, options) => {
    expect(unpackJobOptions(packJobOptions(options))).toEqual(options);
  });

  it('writes an option that few jobs have after the others, with its name', () => {
    const plain = packJobOptions(DEFAULT_JOB_OPTIONS);
    expect(packJobOptions({ ...DEFAULT_JOB_OPTIONS, removeOnCancel: true })).toBe(`${plain};cancel=1`);
    expect(packJobOptions({ ...DEFAULT_JOB_OPTIONS, removeOnCancel: undefined })).toBe(plain);
    // The scripts write this one themselves.
    const schedule = { id: 'a;b', dueAt: 60_000 };
    expect(packJobOptions({ ...DEFAULT_JOB_OPTIONS, schedule })).toBe(
      `${plain};schedule=60000/${packScheduleId('a;b')}`,
    );
  });

  it('ignores options it does not know, wherever they are', () => {
    const packed = `${packJobOptions(DEFAULT_JOB_OPTIONS)};newer=a/b=c;cancel=0;newest=`;
    expect(unpackJobOptions(packed)).toEqual({ ...DEFAULT_JOB_OPTIONS, removeOnCancel: false });
  });
});
