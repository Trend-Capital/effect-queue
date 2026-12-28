// Producer and worker in one process, on Redis via Bun's client.
//
//   bun run services:up
//   bun packages/effect-queue/examples/email/main.ts             # handler runs on the worker's thread
//   bun packages/effect-queue/examples/email/main.ts --sandbox   # handler runs in a pool of Bun worker threads
import { BunRedis, BunRuntime, BunWorker } from '@effect/platform-bun';
import { Effect, Layer, Schedule, Stream } from 'effect';
import { JobState, JobWorker } from '../../src/index.ts';
import { RedisBackend } from '../../src/redis.ts';
import { Sandbox } from '../../src/sandbox.ts';
import { EmailQueue, sendEmail } from './email.queue.ts';

const isSandboxed = process.argv.includes('--sandbox');
const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';

// Swap BunRedis.layer for NodeRedis.layer, or RedisBackend for MemoryBackend.layer: nothing else changes.
const Backend = RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL })));

const Worker = isSandboxed
  ? Sandbox.layer(EmailQueue, { size: 4 }).pipe(
      // Swap for NodeWorker.layer(() => new WorkerThreads.Worker(url)) on Node.
      Layer.provide(
        BunWorker.layer(() => new globalThis.Worker(new URL('./email-sandbox.entry.ts', import.meta.url).href)),
      ),
    )
  : JobWorker.layer(EmailQueue, sendEmail, { concurrency: 4 });

const program = Effect.gen(function* () {
  yield* EmailQueue.obliterate();
  yield* EmailQueue.events().pipe(
    Stream.runForEach((event) => Effect.logDebug(`${event.type} ${event.jobId ?? ''} ${event.detail ?? ''}`)),
    Effect.forkScoped,
  );

  const recipients = ['ada@example.com', 'grace@throttled.example', 'linus@example.com', 'not-an-address'];
  const added = yield* EmailQueue.dispatchMany(
    recipients.map((to) => ({ payload: { to, subject: 'Hello' }, options: { jobId: `welcome:${to}` } })),
  );
  yield* Effect.log(`Dispatched ${added.length} jobs (${isSandboxed ? 'sandboxed' : 'inline'})`);

  // Dispatching the same id again is a no-op.
  const again = yield* EmailQueue.dispatch(
    { to: 'ada@example.com', subject: 'Hello' },
    { jobId: 'welcome:ada@example.com' },
  );
  yield* Effect.log(`Re-dispatching welcome:ada@example.com: isDuplicate=${again.isDuplicate}`);

  yield* EmailQueue.getCounts().pipe(
    Effect.repeat({
      schedule: Schedule.spaced('100 millis'),
      until: (counts) => counts[JobState.COMPLETED] + counts[JobState.FAILED] === recipients.length,
    }),
    Effect.timeout('30 seconds'),
  );

  for (const state of [JobState.COMPLETED, JobState.FAILED]) {
    const page = yield* EmailQueue.getJobs(state);
    for (const job of page.jobs) {
      yield* Effect.log(
        `${job.state}: ${job.payload.to} after ${job.attemptsStarted} claim(s), ${job.attemptsMade} attempt(s)`,
        job.result ?? job.failedReason,
      );
    }
  }
});

BunRuntime.runMain(program.pipe(Effect.scoped, Effect.provide(Worker.pipe(Layer.provideMerge(Backend)))));
