import { JobQueue, UnrecoverableError } from '@trendcapital/effect-queue';
import type { JobContext } from '@trendcapital/effect-queue';
import { Effect, Schema } from 'effect';
import { env } from './env.ts';

const Task = Schema.Struct({ value: Schema.Finite });

export const TaskQueue = JobQueue.define({
  name: `consumer-${env('RUN')}`,
  payload: Task,
  result: Schema.Struct({ double: Schema.Finite, thread: Schema.Boolean }),
  defaults: { attempts: 2, backoff: { type: 'fixed', delay: 10 } },
});

/** Doubles a number, on the second attempt for odd ones. Fails for good below zero. */
export function double(isThread: boolean) {
  return ({ attempt, payload: { value } }: JobContext<typeof Task.Type>) =>
    Effect.gen(function* () {
      if (value < 0) {
        return yield* new UnrecoverableError({ message: `below zero: ${value}` });
      }
      if (value % 2 === 1 && attempt === 1) {
        return yield* Effect.fail('odd');
      }
      return { double: value * 2, thread: isThread };
    });
}
