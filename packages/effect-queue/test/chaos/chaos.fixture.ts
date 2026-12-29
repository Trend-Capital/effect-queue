/** What the processes of a chaos run share: their queues, what a job does, and the journal that every process keeps. */
import { Cause, Effect, Schema } from 'effect';
import fs from 'node:fs';
import * as JobFlow from '../../src/flow/job-flow.definition.ts';
import { RetryLaterError, UnrecoverableError } from '../../src/job/job.error.ts';
import type { JobState } from '../../src/job/job.type.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import type { JobContext } from '../../src/worker/job.worker.ts';

export type ChaosStore = 'redis' | 'postgres';

/** What a process of a run is started with, as JSON in `CHAOS`. */
export type ChaosConfig = {
  /** Starts the name of every queue. */
  readonly run: string;
  readonly seed: number;
  readonly process: number;
  readonly store: ChaosStore;
  readonly url: string;
  /** The file that this process, and its sandboxes, add their lines to. */
  readonly journal: string;
  /** When it stops producing, in epoch milliseconds. */
  readonly until: number;
  /** How far off this process's wall clock is. */
  readonly shiftMs: number;
  /** After how long the clock jumps back to the right time. */
  readonly shiftForMs: number;
  readonly sandbox: 'thread' | 'process';
  /** It uses `RedisEndpoint`, which notices a connection that has gone silent. */
  readonly hasEndpoint: boolean;
  /** It only works off what is there. */
  readonly isDraining: boolean;
};

/** How long a process that is asked to stop lets its jobs run on, in milliseconds. */
export const SHUTDOWN_MS = 2_000;

/** The wall clock before anything shifts it: the one that the lines of all processes are ordered by. */
export const realNow = Date.now.bind(Date);

export type JournalLine = { readonly at: number; readonly by: number } & (
  | {
      readonly type: 'start';
      readonly queue: string;
      readonly id: string;
      readonly run: number;
      readonly label: string;
    }
  | {
      readonly type: 'end';
      readonly queue: string;
      readonly id: string;
      readonly run: number;
      readonly how: 'done' | 'failed' | 'interrupted';
    }
  | {
      readonly type: 'settled';
      readonly queue: string;
      readonly id: string;
      readonly run: number;
      readonly state: JobState;
    }
  | { readonly type: 'dispatch'; readonly queue: string; readonly id: string }
  | { readonly type: 'dispatched'; readonly queue: string; readonly id: string }
  | {
      readonly type: 'control';
      readonly number: number;
      readonly what: string;
      readonly queue: string;
      readonly id: string;
    }
  | { readonly type: 'controlled'; readonly number: number; readonly answer: string }
  | { readonly type: 'await'; readonly number: number; readonly queue: string; readonly id: string }
  | {
      readonly type: 'awaited';
      readonly number: number;
      readonly answer: string;
      readonly echo?: string | undefined;
    }
  /** What one process allows its workers of these queues to run at once, from then on. */
  | { readonly type: 'slots'; readonly queues: ReadonlyArray<string>; readonly concurrency: number }
  /** Its worker of the queue claims no more, or may again. */
  | { readonly type: 'paused' | 'resumed'; readonly queue: string }
  | { readonly type: 'phase'; readonly name: 'up' | 'stopping' | 'stopped' | 'unhandled'; readonly detail?: string }
);

type Entry = JournalLine extends infer Line ? (Line extends unknown ? Omit<Line, 'at' | 'by'> : never) : never;

/** Written at once and in one piece, so whatever happens to the process afterwards, the line is there. */
export function makeJournal({ journal, process }: Pick<ChaosConfig, 'journal' | 'process'>): (entry: Entry) => void {
  return (entry) => {
    fs.appendFileSync(journal, `${JSON.stringify({ at: realNow(), by: process, ...entry })}\n`);
  };
}

export type Journal = ReturnType<typeof makeJournal>;

export const ChaosTask = Schema.Struct({
  /** Names the job in the journal, also one that gets its id from the library. */
  label: Schema.String,
  kind: Schema.Literals(['work', 'flaky', 'fatal', 'later', 'die', 'hang', 'family']),
  millis: Schema.Finite,
  /** For `flaky` and `later`: how many runs do not get through. */
  times: Schema.Finite,
  /** For `family`: what its two calls of `runChildren` add. */
  children: Schema.Array(Schema.Array(Schema.Literals(['work', 'flaky', 'fatal']))),
});
export type ChaosTask = typeof ChaosTask.Type;

export const ChaosResult = Schema.Struct({
  label: Schema.String,
  run: Schema.Finite,
  /** The states of the children that it waited for. */
  children: Schema.Array(Schema.String),
});

/** The lanes of the queue `lane`. The id of each of its jobs ends with its lane. */
export const LANES = ['a', 'b', 'c', 'd', 'e'] as const;
/** What each lane has running at once, except for the first, which has a limit of its own. */
export const LANE_CONCURRENCY = 2;
export const FIRST_LANE_LIMITS = { concurrency: 1, rate: { max: 10, duration: 1_000 } };

export const LIMITED_CONCURRENCY = 3;
export const LIMITED_RATE = { max: 20, duration: 1_000 };

export function chaosQueues(run: string) {
  // On a cluster a flow has to be in one slot.
  const define = (name: string, isKept: boolean) =>
    JobQueue.define({
      name: `${run}-${name}`,
      payload: ChaosTask,
      result: ChaosResult,
      defaults: {
        attempts: 4,
        backoff: { type: 'exponential', delay: 20, maxDelay: 500, jitter: 0.5 },
        // What ends `hang`, unless it is cancelled before.
        timeout: 1_500,
        removeOnComplete: !isKept,
        removeOnFail: false,
        recordAttempts: 'all',
      },
    });
  return {
    task: define('task', true),
    limited: define('limited', true),
    lane: define('lane', true),
    parent: define('parent', true),
    child: define('child', true),
    box: define('box', true),
    tick: define('tick', true),
    lease: define('lease', true),
    /** Its jobs are gone once they are completed. */
    call: define('call', false),
  };
}

export type ChaosQueues = ReturnType<typeof chaosQueues>;
export type ChaosQueueName = keyof ChaosQueues;

/** What every handler does: what the job says, with a line in the journal at each step. */
export function handleTask(journal: Journal, queues: ChaosQueues) {
  return (job: JobContext<ChaosTask>) => {
    const { id, payload, queue, record } = job;
    const run = record.attemptsStarted;
    const line = { queue, id, run };
    return Effect.gen(function* () {
      yield* Effect.sync(() => journal({ type: 'start', ...line, label: payload.label }));
      yield* Effect.sleep(payload.millis);
      const children: Array<string> = [];
      switch (payload.kind) {
        case 'work':
          yield* job.updateProgress({ run });
          yield* job.log(`run ${run}`);
          break;
        case 'flaky':
          if (job.attempt <= payload.times) {
            return yield* Effect.fail(new Error(`attempt ${job.attempt} fails`));
          }
          break;
        case 'fatal':
          return yield* new UnrecoverableError({ message: 'fatal' });
        case 'later':
          if (run - (record.options.startsBefore ?? 0) <= payload.times) {
            return yield* new RetryLaterError({ reason: 'later', delay: 50 });
          }
          break;
        case 'die':
          return yield* Effect.die(new Error('defect'));
        case 'hang':
          return yield* Effect.never;
        case 'family':
          for (const [stage, kinds] of payload.children.entries()) {
            const outcomes = yield* JobFlow.runChildren(
              job,
              `stage-${stage}`,
              kinds.map((kind, place) =>
                JobFlow.job(
                  queues.child,
                  {
                    label: `${id}/${record.options.startsBefore ?? 0}/${stage}/${place}`,
                    kind,
                    millis: payload.millis / 4,
                    times: 1,
                    children: [],
                  },
                  { onFailure: place % 2 === 0 ? 'ignore' : 'continue' },
                ),
              ),
              { mode: 'outcomes' },
            );
            children.push(...outcomes.map(({ state }) => state));
          }
      }
      return { label: payload.label, run, children };
    }).pipe(
      Effect.onExit((exit) =>
        Effect.sync(() => {
          const isInterrupted = exit._tag === 'Failure' && Cause.hasInterruptsOnly(exit.cause);
          journal({
            type: 'end',
            ...line,
            how: exit._tag === 'Success' ? 'done' : isInterrupted ? 'interrupted' : 'failed',
          });
        }),
      ),
    );
  };
}

/** A generator of numbers from 0 to 1 that a seed determines (mulberry32). */
export function seeded(seed: number): () => number {
  let state = seed;
  return () => {
    state = (state + 0x6d2b79f5) | 0;
    let mixed = Math.imul(state ^ (state >>> 15), 1 | state);
    mixed = (mixed + Math.imul(mixed ^ (mixed >>> 7), 61 | mixed)) ^ mixed;
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}
