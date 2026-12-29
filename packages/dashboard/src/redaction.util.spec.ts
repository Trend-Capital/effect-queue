import { describe, expect, it } from '@effect/vitest';
import { makeRedact, makeRedactor } from './redaction.util.ts';

const CONTEXT = { queue: 'q', part: 'payload', name: undefined } as const;

describe('redaction', () => {
  it('hides the default fields at any depth, in any case and spelling', () => {
    const redact = makeRedact();
    const value = {
      user: { Password: 'a', access_token: 'b', name: 'Ann' },
      list: [{ 'API-KEY': { deep: 1 } }],
      token: 0,
    };
    expect(redact(value, CONTEXT)).toEqual({
      user: { Password: '[redacted]', access_token: '[redacted]', name: 'Ann' },
      list: [{ 'API-KEY': '[redacted]' }],
      token: '[redacted]',
    });
  });

  it('takes a list of fields in place of the default one, and nothing with false', () => {
    expect(makeRedact(['iban'])({ iban: 'DE1', password: 'x' }, CONTEXT)).toEqual({
      iban: '[redacted]',
      password: 'x',
    });
    expect(makeRedact(false)({ password: 'x' }, CONTEXT)).toEqual({ password: 'x' });
  });

  it('keeps a field named __proto__ a field', () => {
    const value = JSON.parse('{"__proto__":{"password":"x"}}') as unknown;
    expect(JSON.stringify(makeRedact()(value, CONTEXT))).toBe('{"__proto__":{"password":"[redacted]"}}');
  });

  it('leaves a value out if the function throws, and passes it what the value is', () => {
    const seen: Array<unknown> = [];
    const redact = makeRedact((value, context) => {
      seen.push(context);
      if (context.part === 'log') {
        throw new Error('no');
      }
      return value;
    });
    const redactor = makeRedactor(redact, 'mail', 'welcome');
    expect(redactor.text('secret', 'log')).toBe('[left out: the redact function failed]');
    expect(redactor.json('{"a":1}', 'result')).toEqual({ a: 1 });
    expect(seen).toEqual([
      { queue: 'mail', part: 'log', name: 'welcome' },
      { queue: 'mail', part: 'result', name: 'welcome' },
    ]);
  });

  it('hides a value that is nested too deep to look through', () => {
    const value = JSON.parse('['.repeat(15_000) + '{"password":"x"}' + ']'.repeat(15_000)) as unknown;
    const text = (() => {
      try {
        return JSON.stringify(makeRedact()(value, CONTEXT));
      } catch {
        return '';
      }
    })();
    expect(text).not.toContain('"x"');
  });
});
