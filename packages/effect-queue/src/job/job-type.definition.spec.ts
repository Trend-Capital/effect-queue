import { describe, expect, it } from '@effect/vitest';
import { Schema } from 'effect';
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

describe('withDefaults', () => {
  it('lets given options win, but not options that are present and undefined', () => {
    expect(JobType.withDefaults({ attempts: 3, priority: 5 }, { attempts: undefined, priority: 0 })).toEqual({
      attempts: 3,
      priority: 0,
    });
    expect(JobType.withDefaults({ attempts: 3 }, undefined)).toEqual({ attempts: 3 });
  });
});
