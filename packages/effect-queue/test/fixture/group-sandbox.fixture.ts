import { Effect, Schema } from 'effect';
import * as JobType from '../../src/job/job-type.definition.ts';
import { UnrecoverableError } from '../../src/job/job.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import type { SandboxGroupHandlers } from '../../src/sandbox/job.sandbox.ts';

export class ResizeRefusedError extends Schema.TaggedError<ResizeRefusedError>()('ResizeRefusedError', {
  at: Schema.Date,
}) {}

export const ImageResize = JobType.define({
  name: 'image-resize',
  payload: Schema.Struct({ width: Schema.Finite, due: Schema.Date }),
  result: Schema.Struct({ width: Schema.Finite, at: Schema.Date, threadId: Schema.Finite, pid: Schema.Finite }),
  error: ResizeRefusedError,
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 20 } },
});
export const TextCount = JobType.define({
  name: 'text-count',
  payload: Schema.Struct({ text: Schema.String }),
  result: Schema.Finite,
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 20 } },
});

export function defineGroup(name: string) {
  return JobQueue.group({ name, jobs: [ImageResize, TextCount] });
}

/** The group as the sandbox has it. The name is only used by the worker. */
export const SANDBOX_GROUP = defineGroup('sandbox-group');

export const handlers = {
  'image-resize': {
    handler: ({ attempt, log, payload }) =>
      Effect.gen(function* () {
        yield* log(`attempt ${attempt}`);
        if (payload.width < 0) {
          return yield* new ResizeRefusedError({ at: payload.due });
        }
        if (payload.width === 0) {
          return yield* new UnrecoverableError({ message: 'nothing to see' });
        }
        const { threadId } = yield* Effect.promise(async () => await import('node:worker_threads'));
        return { width: payload.width * 2, at: new Date(payload.due.getTime() + 1), threadId, pid: process.pid };
      }),
  },
  'text-count': {
    handler: ({ payload }) =>
      payload.text === '' ? Effect.fail(new Error('no text')) : Effect.succeed(payload.text.length),
  },
} satisfies SandboxGroupHandlers<typeof ImageResize | typeof TextCount>;
