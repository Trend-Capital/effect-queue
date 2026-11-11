import { Effect, Schema } from 'effect';
import { JobQueue, RetryLaterError, UnrecoverableError } from '../../src/index.ts';
import type { JobContext } from '../../src/index.ts';

export const Email = Schema.Struct({ to: Schema.String, subject: Schema.String });
export const Receipt = Schema.Struct({ messageId: Schema.String });

export const EmailQueue = JobQueue.define({
  name: 'email-send',
  payload: Email,
  result: Receipt,
  defaults: { attempts: 5 },
});

/** Pretends to send an email. Runs inline in a worker, or in a sandbox thread. */
export function sendEmail({ attempt, payload, updateProgress }: JobContext<typeof Email.Type>) {
  return Effect.gen(function* () {
    if (!payload.to.includes('@')) {
      return yield* new UnrecoverableError({ message: `not an email address: ${payload.to}` });
    }
    if (payload.to.endsWith('@throttled.example') && attempt === 1 && Math.random() < 0.5) {
      return yield* new RetryLaterError({ delay: '200 millis', reason: 'provider rate limit' });
    }
    yield* updateProgress({ step: 'rendering' });
    yield* Effect.sleep('50 millis');
    yield* updateProgress({ step: 'sending' });
    return { messageId: `msg-${crypto.randomUUID()}` };
  });
}
