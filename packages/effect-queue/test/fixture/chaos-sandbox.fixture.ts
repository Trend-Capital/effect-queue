import { Effect, Schema } from 'effect';
import fs from 'node:fs';
import { threadId } from 'node:worker_threads';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import type { JobContext } from '../../src/worker/job.worker.ts';

/** What the processes of the chaos tests find in their environment, and hand on to theirs. */
export type ChaosEnvironment = {
  readonly CHAOS_QUEUE: string;
  /** A file that every run of a job adds its lines to, whatever becomes of the thread afterwards. */
  readonly CHAOS_LEDGER: string;
  readonly CHAOS_PLATFORM: ChaosPlatform;
  /** The longest pause between two kills in milliseconds. 0 for none. */
  readonly CHAOS_KILL_MS: string;
};

export type ChaosPlatform = 'web-worker' | 'thread' | 'process';

export const ChaosTask = Schema.Struct({
  kind: Schema.Literals(['work', 'spin', 'sleep', 'out-of-memory']),
  millis: Schema.Finite,
});

export const ChaosResult = Schema.Struct({ run: Schema.Finite });

export function chaosQueue(name: string) {
  return JobQueue.define({
    name,
    payload: ChaosTask,
    result: ChaosResult,
    // Every thread that is killed costs its job an attempt.
    defaults: { attempts: 1_000, backoff: { type: 'fixed', delay: 5 }, recordAttempts: 'all' },
  });
}

const hoard: Array<unknown> = [];

/** Writes to the ledger as it goes, so that two runs of a job at the same time show. */
export function handleChaos({ id, log, payload, record, updateProgress }: JobContext<typeof ChaosTask.Type>) {
  const run = record.attemptsStarted;
  const write = (what: string) => {
    fs.appendFileSync(process.env['CHAOS_LEDGER'] ?? '', `${JSON.stringify([id, run, what, process.pid, threadId])}\n`);
  };
  const burn = (millis: number) => {
    const end = performance.now() + millis;
    while (performance.now() < end) {
      // Busy.
    }
  };
  return Effect.gen(function* () {
    write('start');
    switch (payload.kind) {
      case 'work':
        for (let step = 0; step < 4; step++) {
          burn(payload.millis / 8);
          yield* updateProgress({ step });
          yield* log(`step ${step}`);
          yield* Effect.sleep(payload.millis / 8);
          write('step');
        }
        break;
      case 'spin':
        for (const end = performance.now() + payload.millis; performance.now() < end;) {
          burn(50);
          write('step');
        }
        break;
      case 'sleep':
        for (let slept = 0; slept < payload.millis; slept += 50) {
          yield* Effect.sleep(50);
          write('step');
        }
        break;
      case 'out-of-memory':
        for (;;) {
          hoard.push(Array.from({ length: 10_000 }, (_, i) => ({ i })));
        }
    }
    write('end');
    return { run };
  }).pipe(Effect.onInterrupt(() => Effect.sync(() => write('interrupted'))));
}
