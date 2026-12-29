import { JobQueue, JobType } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
// What `sandbox.spec.ts` and the threads that it starts share.
import { threadId } from 'node:worker_threads';

export const ImageResize = JobType.define({
  name: 'image-resize',
  payload: Schema.Struct({ width: Schema.Int, kind: Schema.optional(Schema.String) }),
  result: Schema.Struct({ width: Schema.Int, by: Schema.String }),
  defaults: { attempts: 1 },
});
export const ImageList = JobType.define({ name: 'image-list', payload: Schema.String, result: Schema.String });

/** The name does not matter to a thread: it gets jobs of any queue with these types. */
export const makeImages = (name = 'images') => JobQueue.group({ name, jobs: [ImageResize, ImageList] });

/** Which thread of which process this is. */
export const place = (): string => `${process.pid}/${threadId}`;
