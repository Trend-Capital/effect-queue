import { describe, expect, expectTypeOf, it } from '@effect/vitest';
import { Result, Schema } from 'effect';
import * as Topic from './topic.definition.ts';

describe('Topic', () => {
  it('fills in parameters one by one, and reads them back', () => {
    const Step = Topic.make('runs.{run}.steps.{step}', { payload: Schema.String });
    expect(Step.pattern).toBe('runs.*.steps.*');
    expect(Step.with({ step: 3 }).pattern).toBe('runs.*.steps.3');
    const step = Step.with({ run: 'a.b' }).with({ step: 3 });
    expect(step.pattern).toBe('runs.a%2Eb.steps.3');
    expect(step.open).toEqual([]);
    expect(Step.paramsOf(step.pattern)).toEqual({ run: 'a.b', step: '3' });
    expectTypeOf(Step.paramsOf('')).toEqualTypeOf<{ readonly run: string; readonly step: string }>();
    expectTypeOf(step.open).toEqualTypeOf<ReadonlyArray<never>>();
    // @ts-expect-error -- it has no such parameter
    Step.with({ other: 1 });
    // @ts-expect-error -- it has a value already
    Step.with({ run: 1 }).with({ run: 2 });
  });

  it('takes a list for the end of a topic', () => {
    const Path = Topic.make('files.{path+}', { payload: Schema.Null });
    expect(Path.pattern).toBe('files.>');
    const topic = Path.with({ path: ['a', 'b.c'] });
    expect(topic.pattern).toBe('files.a.b%2Ec');
    expect(Path.paramsOf(topic.pattern)).toEqual({ path: ['a', 'b.c'] });
  });

  it('encodes with its schema', () => {
    const At = Topic.make('at', { payload: Schema.Struct({ at: Schema.Date }) });
    const data = Result.getOrThrow(At.encode({ at: new Date(0) }));
    expect(data).toBe('{"at":"1970-01-01T00:00:00.000Z"}');
    expect(Result.getOrThrow(At.decode(data))).toEqual({ at: new Date(0) });
    expect(Result.isFailure(At.decode('{'))).toBe(true);
  });

  it('refuses a name that is not one, and a retention that is not a time', () => {
    for (const name of ['', '.', 'a.', 'a b', 'a.*', '>', '$a', '{}', '{a+}.b', 'x{a}', '{a}.{a}', 'a%b']) {
      expect(() => Topic.make(name, { payload: Schema.Null })).toThrow(RangeError);
    }
    for (const retain of [0, -1, Number.NaN, Infinity]) {
      expect(() => Topic.make('a', { payload: Schema.Null, retain })).toThrow('retain');
    }
  });
});
