import { describe, expect, it } from '@effect/vitest';
import { Cause, Data, Redacted } from 'effect';
import { describeCause, quickToRead } from './job-failure.util.ts';
import { RetryLaterError, UnrecoverableError } from './job.error.ts';

class PaymentDeclinedError extends Data.TaggedError('PaymentDeclinedError')<{ readonly message: string }> {}

describe('describeCause', () => {
  it('describes an Error by its name and message', () => {
    expect(describeCause(Cause.fail(new Error('connection reset')))).toBe('Error: connection reset');
    expect(describeCause(Cause.fail(new TypeError('not a function')))).toBe('TypeError: not a function');
  });

  it('describes a tagged error by its tag and message', () => {
    expect(describeCause(Cause.fail(new PaymentDeclinedError({ message: 'card expired' })))).toBe(
      'PaymentDeclinedError: card expired',
    );
    expect(describeCause(Cause.fail(new UnrecoverableError({ message: 'bad address' })))).toBe(
      'UnrecoverableError: bad address',
    );
  });

  it('describes an error without a message by its fields and cause', () => {
    class HttpError extends Data.TaggedError('HttpError')<{
      readonly status: number;
      readonly token: Redacted.Redacted;
    }> {}
    class DatabaseError extends Data.TaggedError('DatabaseError')<{ readonly cause: unknown }> {}
    class EmptyError extends Data.TaggedError('EmptyError') {}
    expect(describeCause(Cause.fail(new HttpError({ status: 503, token: Redacted.make('secret') })))).toBe(
      'HttpError: {"status":503,"token":"<redacted>"}',
    );
    expect(describeCause(Cause.fail(new DatabaseError({ cause: new Error('connection refused') })))).toBe(
      'DatabaseError: {"cause":{"name":"Error","message":"connection refused"}}',
    );
    expect(describeCause(Cause.fail(new RetryLaterError({ delay: '1 second' })))).toBe(
      'RetryLaterError: {"delay":"1 second"}',
    );
    expect(describeCause(Cause.fail(new EmptyError()))).toBe('EmptyError');
  });

  // Regression: the request of an HTTP client's error, with its credentials, became part of the reason.
  it('describes an error inside another by its name and message only', () => {
    const refused = Object.assign(new Error('503'), { request: { authorization: 'Bearer hunter2' } });
    class MailError extends Data.TaggedError('MailError')<{ readonly error: unknown }> {}
    for (const error of [new Error('', { cause: refused }), new MailError({ error: refused }), { errors: [refused] }]) {
      const reason = describeCause(Cause.fail(error));
      expect(reason).toContain('"message":"503"');
      expect(reason).not.toContain('hunter2');
    }
  });

  it('is quick for an object that has the same ones in it many times over', () => {
    // Written out in full, this one has 2^40 objects in it.
    const shared = Array.from({ length: 40 }).reduce<unknown>((inner) => ({ left: inner, right: inner }), 'end');
    expect(describeCause(Cause.fail(shared)).length).toBeLessThanOrEqual(4_001);
  });

  it('describes a non-Error failure as JSON', () => {
    expect(describeCause(Cause.fail('out of stock'))).toBe('"out of stock"');
    expect(describeCause(Cause.fail({ code: 42, retryable: false }))).toBe('{"code":42,"retryable":false}');
    expect(describeCause(Cause.fail(404))).toBe('404');
    expect(describeCause(Cause.fail(null))).toBe('null');
  });

  it('describes a failure JSON cannot serialise', () => {
    const circular: Record<string, unknown> = { name: 'loop' };
    circular['self'] = circular;
    expect(describeCause(Cause.fail(circular))).toBe('{"name":"loop"}');
    expect(describeCause(Cause.fail(10n))).toBe('10');
    expect(describeCause(Cause.fail({ code: 'overdrawn', amount: 10n }))).toBe('{"code":"overdrawn","amount":"10n"}');
    const withoutPrototype = Object.assign(Object.create(null) as object, { amount: 10n });
    expect(describeCause(Cause.fail(withoutPrototype))).toBe('{"amount":"10n"}');
  });

  it('does not throw for a failure or defect that throws when it is read', () => {
    class ThrowingError extends Error {
      public override get message(): string {
        throw new Error('no message');
      }
    }
    const proxy = Proxy.revocable({}, {});
    proxy.revoke();
    for (const value of [new ThrowingError(), proxy.proxy]) {
      expect(describeCause(Cause.fail(value))).toContain('cannot be described');
      expect(describeCause(Cause.die(value))).toContain('cannot be described');
    }
  });

  it('describes a defect with its message', () => {
    expect(describeCause(Cause.die(new Error('null pointer')))).toContain('null pointer');
    expect(describeCause(Cause.die('plain defect'))).toContain('plain defect');
  });

  // Regression: Effect writes an object once for every path to it, so these took hours and held up the whole process.
  it('is quick with a defect whose objects are reached by very many paths', () => {
    let node: Record<string, unknown> = { leaf: 'the leaf' };
    for (let depth = 0; depth < 40; depth++) {
      node = { depth, left: node, right: node };
    }
    const nested = new Error('outer', { cause: new Error('inner', { cause: node }) });
    expect(describeCause(Cause.die(node))).toContain('"depth":39');
    expect(describeCause(Cause.die(nested))).toMatch(/^Error: outer[\s\S]*Error: inner[\s\S]*"depth":39/);
    for (const cause of [Cause.die(node), Cause.fail<unknown>(node), Cause.fail<unknown>(nested)]) {
      expect(Cause.pretty(quickToRead(cause))).toContain('"depth":39');
    }
  });

  it('leaves a cause that is quick to read as it is', () => {
    const cause = Cause.combine(Cause.fail({ code: 42 }), Cause.die(new Error('defect', { cause: ['a'] })));
    expect(quickToRead(cause)).toBe(cause);
  });

  it('describes an interruption without throwing', () => {
    const reason = describeCause(Cause.interrupt());
    expect(typeof reason).toBe('string');
    expect(reason.toLowerCase()).toContain('interrupt');
  });

  it('prefers the failure over a defect in the same cause', () => {
    const cause = Cause.combine(Cause.die(new Error('defect')), Cause.fail(new Error('typed failure')));
    expect(describeCause(cause)).toBe('Error: typed failure');
  });

  it('keeps a reason of exactly 4,000 characters whole', () => {
    const message = 'x'.repeat(4_000 - 'Error: '.length);
    const reason = describeCause(Cause.fail(new Error(message)));
    expect(reason).toHaveLength(4_000);
    expect(reason.endsWith('…')).toBe(false);
  });

  it('truncates a longer reason to 4,000 characters and marks it', () => {
    const reason = describeCause(Cause.fail(new Error('x'.repeat(10_000))));
    expect(reason).toHaveLength(4_001);
    expect(reason.endsWith('…')).toBe(true);
    expect(reason.startsWith('Error: xxx')).toBe(true);
    expect(describeCause(Cause.fail('y'.repeat(10_000)))).toHaveLength(4_001);
    expect(describeCause(Cause.die(new Error('z'.repeat(10_000))))).toHaveLength(4_001);
  });

  // Regression: half a character is not valid JSON to Postgres, which could not settle the job.
  it('does not cut a character in half', () => {
    // At 4,000 characters it is halfway through an emoji for one of the two.
    for (const start of ['', 'x']) {
      const reason = describeCause(Cause.fail(new Error(start + '😀'.repeat(3_000))));
      expect(reason.isWellFormed()).toBe(true);
      expect(reason.endsWith('😀…')).toBe(true);
    }
  });
});
