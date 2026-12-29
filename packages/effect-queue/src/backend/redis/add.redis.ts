import { Effect } from 'effect';
import type { Context } from 'effect';
import { MAX_BATCH_SIZE } from '../backend.util.ts';
import type { AddResult, NewJob, QueueBackendError, QueueBackendShape } from '../queue-backend.service.ts';
import * as Lua from '../redis.lua.ts';
import type { RedisInternals } from './internal.redis.ts';
import { jobArgs } from './internal.redis.ts';

/** Jobs of several calls that one script adds: about half a millisecond of the server's time. */
const ADD_BATCH = 100;

type Results = ReadonlyArray<AddResult>;

type PendingCall = {
  readonly jobs: ReadonlyArray<NewJob>;
  readonly resume: (result: Effect.Effect<Results, QueueBackendError>) => void;
};

/** Calls that are yet to be sent, how many jobs they have together, and how many characters of data. */
type Batch = { readonly calls: Set<PendingCall>; count: number; size: number };

/**
 * Adds jobs. Calls that are made at the same moment, by many fibers that dispatch a job each, go out as one script, which
 * takes a fraction of the time for the server, the client and this process. Nobody waits for that: a batch is closed as
 * soon as the fibers that were already running have had their turn, before a client would write to its socket.
 */
export function makeAdd({ prefixOf, redis, run }: RedisInternals): QueueBackendShape['add'] {
  const script = redis.eval(Lua.add);
  /** What waits to be sent, by queue. */
  const batches = new Map<string, Batch>();

  const send = (queue: string, jobs: ReadonlyArray<NewJob>): Effect.Effect<Results, QueueBackendError> =>
    // Suspended, so that a queue whose keys cannot be named fails the calls and not the process.
    Effect.map(
      Effect.suspend(() => run(script(prefixOf(queue), jobArgs(jobs)), 'add jobs')),
      (reply) =>
        jobs.map((job, i) =>
          reply.length === 0
            ? { id: job.id, isDuplicate: false }
            : { id: String(reply[i * 2]), isDuplicate: Number(reply[i * 2 + 1]) === 1 },
        ),
    );

  function flush(queue: string, batch: Batch, context: Context.Context<never>): void {
    if (batches.get(queue) !== batch) {
      return;
    }
    batches.delete(queue);
    const calls = [...batch.calls];
    if (calls.length === 0) {
      return;
    }
    const sending = send(
      queue,
      calls.flatMap(({ jobs }) => jobs),
    ).pipe(
      Effect.matchCause({
        onSuccess: (results) => {
          let from = 0;
          for (const { jobs, resume } of calls) {
            resume(Effect.succeed(results.slice(from, from + jobs.length)));
            from += jobs.length;
          }
        },
        onFailure: (cause) => {
          for (const { resume } of calls) {
            resume(Effect.failCause(cause));
          }
        },
      }),
    );
    Effect.runForkWith(context)(sending);
  }

  return (queue, jobs) => {
    if (jobs.length === 0) {
      return Effect.succeed([]);
    }
    return Effect.withFiber(({ context }) => {
      const waiting = batches.get(queue);
      const size = jobs.reduce((sum, { data }) => sum + data.length, 0);
      if (waiting !== undefined && (waiting.count + jobs.length > ADD_BATCH || waiting.size + size > MAX_BATCH_SIZE)) {
        // First, so that jobs are in the order of the calls.
        flush(queue, waiting, context);
      }
      if (jobs.length > ADD_BATCH) {
        return send(queue, jobs);
      }
      return Effect.callback((resume) => {
        let batch = batches.get(queue);
        if (batch === undefined) {
          const opened: Batch = { calls: new Set(), count: 0, size: 0 };
          batches.set(queue, opened);
          queueMicrotask(() => flush(queue, opened, context));
          batch = opened;
        }
        const call: PendingCall = { jobs, resume };
        const { calls } = batch;
        calls.add(call);
        batch.count += jobs.length;
        batch.size += size;
        // One that is interrupted before it was sent is not sent.
        return Effect.sync(() => calls.delete(call));
      });
    });
  };
}
