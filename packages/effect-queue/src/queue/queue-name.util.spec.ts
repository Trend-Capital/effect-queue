import { describe, expect, it } from '@effect/vitest';
import { invalidQueueName, MAX_QUEUE_NAME_LENGTH } from './queue-name.util.ts';

describe('invalidQueueName', () => {
  it.each([
    ['a plain name', 'email-send'],
    ['a name with colons, dots and slashes', 'billing:invoice.send/v2'],
    ['a name with spaces and pattern characters', 'a b*c?[d]\\e'],
    ['a name with non-ASCII characters', 'naïve-😀-очередь'],
    ['a name of the maximum length', 'q'.repeat(MAX_QUEUE_NAME_LENGTH)],
  ])('accepts %s', (_, name) => {
    expect(invalidQueueName(name)).toBeUndefined();
  });

  it.each([
    ['an empty name', '', /non-empty/],
    ['a name over the maximum length', 'q'.repeat(MAX_QUEUE_NAME_LENGTH + 1), /at most 255 characters, got 256/],
    ['a name with a lone surrogate', 'a\ud800', /well-formed/],
    ['a name with a NUL character', 'a\u0000b', /control characters/],
    ['a name with a newline', 'a\nb', /control characters/],
    ['a name with a DEL character', 'a\u007fb', /control characters/],
    ['a name with an opening brace', 'a{b', /\{ or \}/],
    ['a name that closes the Redis hash tag early', 'a}:job:{x', /\{ or \}/],
    ['a name for stand-ins', '~to/emails', /must not begin with ~to\//],
    ['a name for reporters', '~for/me', /must not begin with ~for\//],
    ['a name that is not a string', 42 as never, /non-empty string/],
  ])('rejects %s', (_, name, reason) => {
    expect(invalidQueueName(name)).toMatch(reason);
  });
});
