import { JobQueue, JobScheduler, JobWorker, MemoryBackend } from '@trendcapital/effect-queue';
// A dashboard over an app that works and sometimes fails, all in memory: `bun packages/dashboard/examples/main.ts`.
import { Data, Effect, Layer, Random, Schedule, Schema } from 'effect';
import { Dashboard } from '../src/index.ts';

const PORT = 4000;

const Email = JobQueue.define({
  name: 'email-send',
  payload: Schema.Struct({ to: Schema.String, password: Schema.String }),
  result: Schema.String,
  defaults: { attempts: 3, backoff: { type: 'fixed', delay: 2_000 } },
  index: ['customer'],
});
const Report = JobQueue.define({ name: 'report-build', payload: Schema.Struct({ month: Schema.String }) });

class MailError extends Data.TaggedError('MailError')<{ readonly message: string }> {}

const EmailWorker = JobWorker.layer(
  Email,
  (job) =>
    Effect.gen(function* () {
      yield* job.log(`connecting for ${job.payload.to}`);
      yield* Effect.sleep(yield* Random.nextIntBetween(50, 1_500));
      return (yield* Random.next) < 0.2 ? yield* new MailError({ message: 'the mail server hung up' }) : 'sent';
    }),
  { concurrency: 5, name: 'mailer' },
);

const Traffic = Effect.gen(function* () {
  yield* Email.keepMinuteCounts('1 day');
  yield* Report.dispatch({ month: '2026-12' });
  yield* Report.pause();
  yield* JobScheduler.upsert(Report, { id: 'monthly', cron: '0 6 1 * *', payload: { month: 'last' } });
  yield* Effect.forkScoped(
    Effect.gen(function* () {
      const customer = yield* Random.nextIntBetween(1, 50);
      yield* Email.dispatch(
        { to: `customer${customer}@example.com`, password: 'not shown' },
        { metadata: { customer: String(customer) } },
      );
    }).pipe(Effect.repeat(Schedule.spaced('300 millis'))),
  );
});

const App = Layer.mergeAll(EmailWorker, Layer.effectDiscard(Traffic)).pipe(Layer.provideMerge(MemoryBackend.layer));

// Open to anyone, so for this machine only.
const { fetch } = await Dashboard.open(App, { authorize: 'allow-anyone', title: 'Demo' });
Bun.serve({ port: PORT, hostname: 'localhost', routes: { '/queues': fetch, '/queues/*': fetch } });
process.stdout.write(`http://localhost:${PORT}/queues\n`);
