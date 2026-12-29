import { JobState } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
import type { AnyJobType, ProcessorJob } from './job-processor.type.ts';

/** What the library gives a job that does not say. */
const DEFAULTS = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000 },
  removeOnComplete: false,
  removeOnFail: false,
} as const;

export type TestJobOptions = {
  readonly id?: string | undefined;
  readonly queue?: string | undefined;
  /** Defaults to the first of the attempts that the job type has by default. */
  readonly attempt?: number | undefined;
  readonly maxAttempts?: number | undefined;
  readonly metadata?: Readonly<Record<string, string>> | undefined;
  readonly schedule?: ProcessorJob<AnyJobType>['schedule'];
  /** Aborts the signal of the job, for a test of what the processor does then. */
  readonly signal?: AbortSignal | undefined;
};

/** A job for `processor.process(job)`, with what the processor did to it. */
export type TestJob<T extends AnyJobType> = ProcessorJob<T> & {
  /** The lines that it logged. */
  readonly logs: ReadonlyArray<string>;
  /** The progress that it reported, the latest last. */
  readonly progress: ReadonlyArray<unknown>;
};

/**
 * Makes a job of a type to call a processor with, without a queue or a worker:
 *
 * ```ts
 * const job = makeTestJob(LeadProcess, { leadId: 1 }, { attempt: 2 });
 * await new LeadProcessor(leads).process(job);
 * expect(job.logs).toEqual(['sold']);
 * ```
 *
 * Throws if the payload does not fit the schema. What the processor returns is not checked: see `useTestStore` for a test with all of it.
 */
export function makeTestJob<T extends AnyJobType>(
  type: T,
  payload: T['payload']['Type'],
  options: TestJobOptions = {},
): TestJob<T> {
  const json = Schema.fromJsonString(Schema.toCodecJson(type.payload));
  const data = Schema.encodeUnknownSync(json)(payload);
  const { attempts = DEFAULTS.attempts } = type.defaults;
  const { attempt = 1, id = 'test-job', maxAttempts = attempts, metadata, queue = 'test', schedule, signal } = options;
  const logs: Array<string> = [];
  const progress: Array<unknown> = [];
  const now = Date.now();
  const job: Omit<TestJob<AnyJobType>, 'payload'> = {
    id,
    name: type.name,
    queue,
    attempt,
    maxAttempts,
    schedule,
    record: {
      id,
      data,
      state: JobState.ACTIVE,
      priority: type.defaults.priority ?? 0,
      options: { ...DEFAULTS, attempts: maxAttempts },
      attemptsMade: attempt - 1,
      attemptsStarted: attempt,
      stalledCount: 0,
      createdAt: now,
      processAt: undefined,
      processedAt: now,
      finishedAt: undefined,
      result: undefined,
      failedReason: undefined,
      error: undefined,
      progress: undefined,
      traceContext: undefined,
      deduplicationId: undefined,
      metadata,
      parent: undefined,
    },
    signal: signal ?? new AbortController().signal,
    updateProgress: async (value) => {
      progress.push(value);
      await Promise.resolve();
    },
    log: (line) => {
      logs.push(line);
    },
    logs,
    progress,
  };
  // The payload of a job is what comes back from the store.
  return { ...job, payload: Schema.decodeSync(json)(data) } as TestJob<T>;
}
