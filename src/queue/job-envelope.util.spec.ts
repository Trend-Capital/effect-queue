import { describe, expect, it } from '@effect/vitest';
import { envelopeName } from './job-envelope.util.ts';

describe('envelopeName', () => {
  it('reads the name of a stored group job, whatever its payload', () => {
    expect(envelopeName('{"name":"lead-process","payload":{"leadId":1}}')).toBe('lead-process');
    expect(envelopeName('{"name":"tick","payload":null}')).toBe('tick');
  });

  it.each([
    ['a payload without an envelope', '{"leadId":1}'],
    ['a plain payload that happens to have a name', '{"name":"Ada"}'],
    ['a name that is not a string', '{"name":1,"payload":{}}'],
    ['an array', '[1]'],
    ['null', 'null'],
    ['a string', '"lead-process"'],
    ['text that is not JSON', '{"name":'],
  ])('is undefined for %s', (_, data) => {
    expect(envelopeName(data)).toBeUndefined();
  });
});
