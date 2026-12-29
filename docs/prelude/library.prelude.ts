// What the examples of the library's README and of `docs/` use and do not show: queues, handlers and ids. An example
// that runs only uses what has a value here.
import { NodeRedis } from '@effect/platform-node';
import { PgClient } from '@effect/sql-pg';
import { JobQueue, JobType } from '@trendcapital/effect-queue';
import type { JobContext, QueueBackend } from '@trendcapital/effect-queue';
import { RedisBackend } from '@trendcapital/effect-queue/redis';
import { MemoryRelay, Relay } from '@trendcapital/effect-queue/relay';
import { TestQueue } from '@trendcapital/effect-queue/testing';
import { Data, Effect, Layer, Redacted, Schema } from 'effect';
import type { Duration, Scope } from 'effect';
import type { CircuitBreaker } from 'effect/persistence';
import type { SqlClient } from 'effect/sql';

export { NodeRedis, NodeRuntime } from '@effect/platform-node';
export { PgClient } from '@effect/sql-pg';
export { DateTime, Effect, ErrorReporter, Layer, Option, Redacted, References, Schedule, Schema, Stream } from 'effect';
export {
  JobFlow,
  JobQueue,
  JobScheduler,
  JobState,
  JobType,
  JobWorker,
  QueueBackend,
  QueueEventType,
  QueueMonitor,
  QueueStore,
  RateLimitedError,
  RetryLaterError,
  StoreLink,
  UnrecoverableError,
} from '@trendcapital/effect-queue';
export type { JobContext, NewJob } from '@trendcapital/effect-queue';
export { PostgresBackend } from '@trendcapital/effect-queue/postgres';
export { RedisBackend, RedisCluster } from '@trendcapital/effect-queue/redis';
export { Sandbox } from '@trendcapital/effect-queue/sandbox';
export { TestQueue } from '@trendcapital/effect-queue/testing';
export { Relay } from '@trendcapital/effect-queue/relay';
export { JobStepError, QueueWorkflowEngine } from '@trendcapital/effect-queue/workflow';
export { DurableDeferred, Workflow } from 'effect/workflow';
export { HttpServerResponse } from 'effect/http';
export { default as ChildProcess } from 'node:child_process';
export { fileURLToPath } from 'node:url';
export { default as WorkerThreads } from 'node:worker_threads';
export { NodeWorker } from '@effect/platform-node';
export { expect, it } from '@effect/vitest';

export class MailboxFullError extends Data.TaggedError('MailboxFullError') {}

export type Email = { readonly to: string; readonly subject: string };
export const Email = Schema.Struct({ to: Schema.String, subject: Schema.String });
export const EmailQueue = JobQueue.define({
  name: 'email-send',
  payload: Email,
  result: Schema.Struct({ messageId: Schema.String }),
});
export const email: Email = { to: 'ada@example.com', subject: 'Welcome' };
export const to = email.to;
export const subject = email.subject;
export const sendEmail = ({ id }: JobContext<Email>) => Effect.succeed({ messageId: `m-${id}` });
export const handler = sendEmail;
export declare const mailer: { readonly send: (email: Email) => Effect.Effect<string, MailboxFullError> };
export const user = { email: 'ada@example.com' };
export const users = [user];
export const userId = 'u-1';
export const SyncQueue = JobQueue.define({ name: 'user-sync', payload: Schema.Struct({ userId: Schema.String }) });

export const LeadProcess = JobType.define({ name: 'lead-process', payload: Schema.Struct({ leadId: Schema.Finite }) });
export const ClickCheck = JobType.define({ name: 'click-check', payload: Schema.Struct({ clickId: Schema.String }) });
export const leadId = 1;
export const processLead = (_leadId: number) => Effect.void;
export const checkClick = (_clickId: string) => Effect.void;
export const ScoreQueue = JobQueue.define({
  name: 'lead-score',
  payload: Schema.Struct({ leadId: Schema.Finite }),
  result: Schema.Struct({ score: Schema.Finite }),
});

export type Report = { readonly month: string };
export const Report = Schema.Struct({ month: Schema.String });
export const ReportQueue = JobQueue.define({ name: 'report-render', payload: Report });
export const makeReport = (_job: JobContext<Report>) => Effect.void;
export const sendReport = makeReport;
export const ExportQueue = JobQueue.define({
  name: 'table-export',
  payload: Schema.Struct({ table: Schema.String }),
  result: Schema.Struct({ url: Schema.String }),
});

export const MailQueue = JobQueue.group({
  name: 'mail',
  jobs: [
    JobType.define({ name: 'send-email', payload: Email }),
    JobType.define({ name: 'send-digest', payload: Schema.Struct({ day: Schema.String }) }),
  ],
});
export const sendDigest = (_job: { readonly payload: { readonly day: string } }) => Effect.void;

export type Order = { readonly sku: string };
export const Order = Schema.Struct({ sku: Schema.String });
export const order: Order = { sku: 'tea' };
export const StockQueue = JobQueue.define({
  name: 'stock-check',
  payload: Order,
  result: Schema.Struct({ parcels: Schema.Array(Schema.String) }),
});
export const PriceQueue = JobQueue.define({ name: 'price-check', payload: Order, result: Schema.Finite });
export const LabelQueue = JobQueue.define({
  name: 'label-print',
  payload: Schema.Struct({ parcel: Schema.String, price: Schema.Finite }),
  result: Schema.String,
});

/** The ids of jobs and lanes that a page speaks of. */
export const id = 'job-1';
export const childId = 'job-2';
export const tenantId = 'tenant-42';
export const yesterday = new Date(Date.now() - 86_400_000);
export declare const callProvider: (email: Email) => Effect.Effect<{ readonly messageId: string }, Error>;
// oxlint-disable-next-line effecttsgo/experimental-api-usage -- an example says how the two go together
export declare const breaker: CircuitBreaker.CircuitBreaker;
export declare const sentry: { readonly captureException: (error: unknown, context: object) => void };
export declare const retryAfter: Duration.Duration;
export declare const response: { readonly status: number };

export const DATABASE_URL = process.env['POSTGRES_URL'] ?? 'postgres://localhost:5432/postgres';
export declare const sql: SqlClient.SqlClient;
export const PostgresClient = PgClient.layer({ url: Redacted.make(DATABASE_URL) });
export const RedisClient = NodeRedis.layer({ url: process.env['REDIS_URL'] ?? 'redis://localhost:6379' });
export const Backend: Layer.Layer<QueueBackend> = Layer.orDie(RedisBackend.layer().pipe(Layer.provide(RedisClient)));

/** Runs an example that is a part of a generator, on a store in memory whose clock takes no time. */
export async function runExample<A, E>(example: Effect.Effect<A, E, QueueBackend | Relay | Scope.Scope>): Promise<A> {
  return await Effect.runPromise(
    TestQueue.fastForward(Effect.scoped(example)).pipe(
      Effect.provide([TestQueue.layer, Relay.layer().pipe(Layer.provide(MemoryRelay.layer))]),
    ),
  );
}
