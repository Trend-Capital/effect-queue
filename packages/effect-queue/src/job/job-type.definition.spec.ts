import { describe, expect, it } from '@effect/vitest';
import { Schema } from 'effect';
import * as JobQueue from '../queue/job-queue.definition.ts';
import * as JobType from './job-type.definition.ts';

describe('JobType.define', () => {
  it('keeps the name, schemas and defaults it was given, with a void result by default', () => {
    const payload = Schema.Struct({ leadId: Schema.Number });
    const type = JobType.define({ name: 'lead-process', payload, defaults: { attempts: 4, priority: 100 } });
    expect(type.name).toBe('lead-process');
    expect(type.payload).toBe(payload);
    expect(type.result).toBe(Schema.Void);
    expect(type.defaults).toEqual({ attempts: 4, priority: 100 });
    expect(JobType.define({ name: 'tick', payload: Schema.Void }).defaults).toEqual({});
  });

  it('keeps its own types when it is defined inside a group', () => {
    const tick = JobQueue.group({ name: 'clock', jobs: [JobType.define({ name: 'tick', payload: Schema.Void })] })
      .jobs[0];
    // Without its `result`, a job has `void` and not `unknown`, which no handler of a promise would fit.
    const result: typeof Schema.Void | undefined = tick?.result;
    const error: typeof Schema.Never | undefined = tick?.error;
    expect([result, error]).toEqual([Schema.Void, Schema.Never]);
  });

  it('rejects an empty name and invalid defaults with a RangeError', () => {
    const define = (name: string, defaults?: JobType.JobTypeDefaults) => () =>
      JobType.define({ name, payload: Schema.Void, ...(defaults === undefined ? {} : { defaults }) });
    expect(define('')).toThrow(RangeError);
    expect(define('tick', { attempts: 0 })).toThrow(/tick.*attempts/);
    expect(define('tick', { priority: -1 })).toThrow(/priority/);
    expect(define('tick', { priority: 2 ** 21 })).toThrow(/priority/);
    expect(define('tick', { backoff: { type: 'fixed', delay: -1 } })).toThrow(/backoff.delay/);
  });
});
