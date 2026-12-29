import { describe, expect, it } from '@effect/vitest';
import { Cause, Data, Effect, Exit, Redacted } from 'effect';
import { describeAs, describeFailure } from './job-error.util.ts';
import type { JobError } from './job-history.type.ts';
import { UnrecoverableError } from './job.error.ts';
import { byteLength } from './text.util.ts';

class PaymentError extends Data.TaggedError('PaymentError')<{ readonly message: string; readonly cause?: unknown }> {}

/** What a handler that ends with `effect` is recorded to have failed with. */
function failureOf(effect: Effect.Effect<unknown, unknown>) {
  return Effect.map(Effect.exit(effect), (exit) => {
    if (Exit.isSuccess(exit)) {
      throw new Error('it succeeded');
    }
    return describeFailure(exit.cause);
  });
}

function sizeOf({ cause, message, others = [], stack = '', tag = '' }: JobError): number {
  const inner = [...others, ...(cause === undefined ? [] : [cause])];
  return inner.reduce((sum, error) => sum + sizeOf(error), byteLength(tag + message + stack));
}

describe('describeFailure', () => {
  it.effect('has the tag, the message and a stack that points at the code that failed', () =>
    Effect.gen(function* () {
      const chargeCard = () => new PaymentError({ message: 'card expired' });
      const error = yield* failureOf(Effect.failSync(chargeCard).pipe(Effect.withSpan('charge')));
      expect(error).toMatchObject({ tag: 'PaymentError', message: 'card expired' });
      const frames = error?.stack?.split('\n') ?? [];
      expect(frames[0]).toMatch(/^at .*job-error\.util\.spec\.ts:\d+/);
      expect(frames.every((frame) => frame.startsWith('at '))).toBe(true);
      expect(error?.stack).not.toContain('card expired');
      expect(frames.at(-1)).toMatch(/^at charge \(.*job-error\.util\.spec\.ts:\d+/);
      expect(error?.stack).not.toMatch(/effect\/(src|dist)\/internal/);
    }),
  );

  it('has the chain of causes', () => {
    const error = describeFailure(
      Cause.fail(
        new PaymentError({ message: 'no payment', cause: new TypeError('bad reply', { cause: 'connection reset' }) }),
      ),
    );
    expect(error).toMatchObject({
      tag: 'PaymentError',
      message: 'no payment',
      cause: { tag: 'TypeError', message: 'bad reply', stack: expect.stringContaining('at ') as string },
    });
    expect(error?.cause?.cause).toEqual({ tag: undefined, message: 'connection reset', stack: undefined });
  });

  it('has what else failed, with the failure that `failedReason` is about first', () => {
    const cause = Cause.combine(Cause.die(new Error('defect')), Cause.fail(new Error('typed')));
    expect(describeFailure(Cause.combine(cause, Cause.interrupt()))).toMatchObject({
      message: 'typed',
      others: [{ message: 'defect' }],
    });
    expect(describeFailure(Cause.fail(new AggregateError([new Error('a'), 'b'], 'all failed')))).toMatchObject({
      tag: 'AggregateError',
      message: 'all failed',
      others: [{ tag: 'Error', message: 'a' }, { message: 'b' }],
    });
  });

  it('is undefined for a run that was only interrupted', () => {
    expect(describeFailure(Cause.interrupt())).toBeUndefined();
    expect(describeFailure(Cause.empty)).toBeUndefined();
  });

  it('takes whatever a handler can fail with', () => {
    const plain = (message: string) => ({ tag: undefined, message, stack: undefined });
    for (const make of [Cause.fail, Cause.die]) {
      expect(describeFailure(make('out of stock'))).toEqual(plain('out of stock'));
      expect(describeFailure(make(undefined))).toEqual(plain('undefined'));
      expect(describeFailure(make(null))).toEqual(plain('null'));
      expect(describeFailure(make(10n))).toEqual(plain('10'));
      expect(describeFailure(make(Symbol('odd')))).toEqual(plain('Symbol(odd)'));
      expect(describeFailure(make({ _tag: 'Gone', message: 'moved' }))).toEqual({ ...plain('moved'), tag: 'Gone' });
      const circular: Record<string, unknown> = { name: 'loop' };
      circular['self'] = circular;
      expect(describeFailure(make(circular))).toEqual(plain('{"name":"loop"}'));
      const selfCaused = new Error('mine');
      selfCaused.cause = selfCaused;
      expect(describeFailure(make(selfCaused))).toMatchObject({ message: 'mine' });
      expect(describeFailure(make(selfCaused))).not.toHaveProperty('cause');
    }
  });

  it('never throws, and loses no more than the part that cannot be read', () => {
    class Unreadable extends Error {
      public override get message(): string {
        throw new Error('no message');
      }
    }
    const withoutString = {
      toString: () => {
        throw new Error('no string');
      },
    };
    const proxy = Proxy.revocable({}, {});
    proxy.revoke();
    for (const value of [new Unreadable(), proxy.proxy]) {
      expect(describeFailure(Cause.fail(value))?.message).toContain('cannot be described');
    }
    expect(describeFailure(Cause.fail(withoutString))).toMatchObject({ message: '{}' });
    const outer = describeFailure(Cause.fail(new Error('outer', { cause: new Unreadable() })));
    expect(outer?.message).toBe('outer');
  });

  it('leaves out the fields of an error that has a message, and redacts those of one that has none', () => {
    const request = { headers: { authorization: 'Bearer hunter2' } };
    const error = Object.assign(new Error('503'), { request, env: { API_KEY: 'hunter2' } });
    expect(JSON.stringify(describeFailure(Cause.fail(new Error('outer', { cause: error }))))).not.toContain('hunter2');
    class LoginError extends Data.TaggedError('LoginError')<{ readonly password: Redacted.Redacted }> {}
    const login = describeFailure(Cause.fail(new LoginError({ password: Redacted.make('hunter2') })));
    expect(login?.message).toBe('LoginError: {"password":"<redacted>"}');
  });

  it('is bounded: the message, the stack, and all of it together', () => {
    const huge = new Error('😀'.repeat(100_000));
    const error = describeFailure(Cause.fail(huge));
    expect(byteLength(error?.message ?? '')).toBeLessThanOrEqual(2_000);
    expect(error?.message).toMatch(/^(😀)+… \[\d+ characters cut\]$/u);
    // The frames are not lost to the message, which is also at the top of the stack.
    expect(error?.stack).toMatch(/^at .*job-error\.util\.spec\.ts/);

    const deep = new Error('deep');
    deep.stack = `Error: deep\n${'    at somewhere (file.ts:1:1)\n'.repeat(1_000)}`;
    expect(byteLength(describeFailure(Cause.fail(deep))?.stack ?? '')).toBeLessThanOrEqual(4_000);

    const chain = Array.from({ length: 200 }).reduce<Error>(
      (cause, _, i) => new Error(`${i} ${'x'.repeat(5_000)}`, { cause }),
      new Error('root'),
    );
    const many = new AggregateError(
      Array.from({ length: 10_000 }, () => new Error('one of many')),
      'many',
    );
    class Unreadable extends Error {
      public override get message(): string {
        throw new Error('no message');
      }
    }
    const unreadable = new AggregateError(
      Array.from({ length: 10_000 }, () => new Unreadable()),
      'many',
    );
    const empty = new AggregateError(
      Array.from({ length: 10_000 }, () => ({ message: ' ' })),
      'many',
    );
    for (const value of [chain, many, unreadable, empty]) {
      const description = describeFailure(Cause.fail(value));
      expect(description === undefined ? 0 : sizeOf(description)).toBeLessThanOrEqual(8_100);
      expect(JSON.stringify(description).length).toBeLessThan(20_000);
    }
  });

  it('is quick for a cause that has the same objects in it many times over', () => {
    const shared = Array.from({ length: 40 }).reduce<unknown>((inner) => ({ left: inner, right: inner }), 'end');
    expect(describeFailure(Cause.fail(new Error('oops', { cause: shared })))).toMatchObject({
      message: 'oops',
      cause: { message: expect.stringContaining('{"left":') as string },
    });
  });

  it('answers the description that came with an error from another thread', () => {
    const thrown: JobError = { tag: 'RangeError', message: 'too big', stack: 'at handler (thread.ts:1:1)' };
    expect(describeFailure(Cause.fail(describeAs(new UnrecoverableError({ message: 'x' }), thrown)))).toEqual(thrown);
    expect(describeFailure(Cause.fail(describeAs(new Error('own'), undefined)))).toMatchObject({ message: 'own' });
  });
});
