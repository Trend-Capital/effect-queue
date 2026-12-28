// A flow on Redis: a report that is built once the exports it needs, jobs on another queue, have finished.
//
//   bun run services:up
//   bun packages/effect-queue/examples/report/main.ts
import { BunRedis, BunRuntime } from '@effect/platform-bun';
import { Effect, Layer, Option, Schedule } from 'effect';
import { JobFlow, JobState, JobWorker } from '../../src/index.ts';
import { RedisBackend } from '../../src/redis.ts';
import { buildReport, exportTable, ExportQueue, ReportQueue } from './report.queue.ts';

const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';

const Backend = RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL })));

const Workers = Layer.merge(
  JobWorker.layer(ExportQueue, exportTable, { concurrency: 2 }),
  JobWorker.layer(ReportQueue, buildReport),
);

const program = Effect.gen(function* () {
  // One atomic step: the report and its exports are all stored, or none of them.
  const { id } = yield* JobFlow.dispatch(
    JobFlow.job(
      ReportQueue,
      { month: '2026-12' },
      {
        children: [
          JobFlow.job(ExportQueue, { table: 'orders' }),
          JobFlow.job(ExportQueue, { table: 'customers' }),
          // The report can do without this one. By default a failed child fails its parent.
          JobFlow.job(ExportQueue, { table: 'refunds' }, { onFailure: 'ignore' }),
        ],
      },
    ),
  );
  const report = yield* ReportQueue.getJob(id).pipe(
    Effect.repeat({
      schedule: Schedule.spaced('100 millis'),
      until: (job) => Option.isSome(job) && [JobState.COMPLETED, JobState.FAILED].includes(job.value.state),
    }),
    Effect.timeout('30 seconds'),
  );
  yield* Effect.log(
    'Report',
    Option.map(report, (job) => job.result ?? job.failedReason),
  );
});

BunRuntime.runMain(program.pipe(Effect.scoped, Effect.provide(Workers.pipe(Layer.provideMerge(Backend)))));
