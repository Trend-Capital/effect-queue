import { Cause, Effect, Exit, Fiber, Formatter, Logger, Schedule } from 'effect';
import type { Context } from 'effect';
import { LockLostError } from '../backend/queue-backend.service.ts';
import type { QueueBackendError } from '../backend/queue-backend.service.ts';
import { DEFAULT_KEEP_LOGS } from '../job/job-history.type.ts';
import { cutText } from '../job/text.util.ts';
import type { InFlight, WorkerInternals } from './internal.worker.ts';

const MAX_LINE_BYTES = 4_000;
/** Lines in one call to the store. */
const LINE_BATCH = 500;
/** How long to leave a store alone that could not take the lines, unless the job ends before. */
const RETRY_DELAY = '1 second';
/** How often the last lines of a job that ends are tried again, before it is settled without them. */
const LAST_RETRIES = 3;
/** Annotations that every line of a job would have. */
const KNOWN_ANNOTATIONS: ReadonlySet<string> = new Set(['queue', 'workerId', 'jobId', 'jobName']);

/** Lines on their way, and how many from before them were left out, because the log would not keep them. */
export type LogBatch = { readonly lines: ReadonlyArray<string>; readonly skipped: number };

/**
 * What a sandbox passes to a job's `log` next to a line, where nobody else passes one: how many lines it left out before
 * it. A class and not a number, because `Effect.forEach(lines, log)` passes the index of each line there.
 */
export class SkippedLines {
  public readonly count: number;

  constructor(count: number) {
    this.count = count;
  }
}

export type LineBuffer = {
  /** Adds a line, after `skipped` others that were left out. */
  readonly add: (line: string, skipped?: number) => void;
  /** Takes out the oldest lines: `count` of them, or all. */
  readonly take: (count?: number) => LogBatch;
  /** Puts back what was taken out last. */
  readonly putBack: (batch: LogBatch) => void;
  readonly isEmpty: () => boolean;
};

export type JobLog = {
  readonly append: (line: string, skipped?: number) => void;
  /** Whether there is nothing left to store. */
  readonly isStored: () => boolean;
  /** Stores the lines that are left, and closes the log. If the store does not take them they are lost, with a warning. */
  readonly flush: Effect.Effect<void>;
  /** Drops the lines that are left, and takes no more. */
  readonly close: () => void;
};

/** Holds the lines that wait for a job's log, of which no more than twice as many as the log keeps. */
export function makeLineBuffer(keep: number): LineBuffer {
  const waiting: Array<string> = [];
  let skipped = 0;

  /** Leaves out the lines before the last `keep`. */
  const skipOld = () => {
    skipped += waiting.splice(0, Math.max(0, waiting.length - keep)).length;
  };

  return {
    add: (line, before = 0) => {
      if (before > 0) {
        // As in the store: as many lines as it keeps come after those, so it would keep none from before.
        skipped += waiting.splice(0).length + before;
      }
      waiting.push(cutText(line, MAX_LINE_BYTES));
      if (waiting.length >= keep * 2) {
        skipOld();
      }
    },
    take: (count = Infinity) => {
      skipOld();
      const batch = { lines: waiting.splice(0, count), skipped };
      skipped = 0;
      return batch;
    },
    putBack: (batch) => {
      waiting.unshift(...batch.lines);
      skipped += batch.skipped;
    },
    isEmpty: () => waiting.length === 0,
  };
}

/**
 * The log of a job that runs. Lines are sent as they come, and those that come during a call to the store go together in
 * the next one: so a line is stored about a round trip after it was logged, and a loop that logs costs a call per round
 * trip and not one per line.
 */
export function makeJobLog<R>({
  context,
  keep,
  write,
}: {
  readonly context: Context.Context<R>;
  readonly keep: number;
  readonly write: (
    batch: LogBatch & { readonly keep: number },
  ) => Effect.Effect<void, QueueBackendError | LockLostError>;
}): JobLog {
  const buffer = makeLineBuffer(keep);
  let isClosed = keep < 1;
  let isEnding = false;
  let sending: Fiber.Fiber<void, unknown> | undefined;
  /** The fiber that sends waits to try again. */
  let isResting = false;

  const close = () => {
    isClosed = true;
    buffer.take();
    sending?.interruptUnsafe();
  };

  const send = Effect.gen(function* () {
    isResting = false;
    while (!buffer.isEmpty()) {
      const batch = buffer.take(LINE_BATCH);
      const exit = yield* Effect.exit(Effect.suspend(() => write({ ...batch, keep })));
      if (Exit.isSuccess(exit)) {
        continue;
      }
      const error = Cause.squash(exit.cause);
      if (error instanceof LockLostError) {
        // The job is not ours any more, which the worker finds out by itself.
        isClosed = true;
        buffer.take();
        return;
      }
      if (!isClosed) {
        buffer.putBack(batch);
      }
      isResting = true;
      return yield* Effect.fail(error);
    }
  });

  const sendInBackground = Effect.yieldNow.pipe(
    // Lines that are logged at once go in the first call already.
    Effect.andThen(send),
    Effect.retry({ schedule: Schedule.spaced(RETRY_DELAY), while: () => !isEnding && !isClosed }),
  );

  const flush = Effect.gen(function* () {
    isEnding = true;
    const background = sending;
    if (background !== undefined) {
      if (isResting) {
        background.interruptUnsafe();
      }
      yield* Fiber.await(background);
    }
    yield* Effect.retry(send, { schedule: Schedule.exponential('100 millis'), times: LAST_RETRIES });
  }).pipe(
    // Whatever it is: the job has to be settled, with or without its log.
    Effect.catchCause((cause) =>
      Effect.logWarning(`Lost the last ${buffer.take().lines.length} line(s) of the job's log`, cause),
    ),
    Effect.ensuring(Effect.sync(close)),
  );

  return {
    append: (line, skipped) => {
      if (isClosed) {
        return;
      }
      buffer.add(line, skipped);
      if (sending === undefined) {
        const fiber = Effect.runForkWith(context)(sendInBackground);
        sending = fiber;
        fiber.addObserver(() => {
          sending = undefined;
        });
      }
    },
    isStored: () => buffer.isEmpty() && sending === undefined,
    flush,
    close,
  };
}

/** What adds a line to the log of a job in flight, which it makes with the first one. */
export function logOf(
  { backend, context, queue }: WorkerInternals,
  job: InFlight,
): (line: string, skipped?: number) => void {
  return (line, skipped) => {
    if (job.isLockLost) {
      return;
    }
    job.log ??= makeJobLog({
      context,
      keep: job.record.options.keepLogs ?? DEFAULT_KEEP_LOGS,
      write: (batch) => backend.appendLogs(queue, { id: job.id, token: job.token, ...batch }),
    });
    job.log.append(line, skipped);
  };
}

/** The loggers of `capturingLogs`. */
const capturing = new WeakSet<Logger.Logger<unknown, unknown>>();

/** Whether a handler with these loggers was made to log to its job. A sandbox has to do that in the thread. */
export function isCapturing(loggers: ReadonlySet<Logger.Logger<unknown, unknown>>): boolean {
  for (const logger of loggers) {
    if (capturing.has(logger)) {
      return true;
    }
  }
  return false;
}

/** Makes `log` get what the handler logs with Effect, next to the loggers there are. */
export function capturingLogs(log: (line: string) => void) {
  const logger = Logger.map(Logger.formatStructured, ({ annotations, cause, level, message, spans }) => {
    const parts = [
      level,
      ...(Array.isArray(message) ? message : [message]).map(toText),
      ...Object.entries(annotations).flatMap(([name, value]) =>
        KNOWN_ANNOTATIONS.has(name) ? [] : [`${name}=${toText(value)}`],
      ),
      ...Object.entries(spans).map(([name, millis]) => `${name}=${millis}ms`),
    ];
    log(cause === undefined ? parts.join(' ') : `${parts.join(' ')}\n${cause}`);
  });
  capturing.add(logger);
  return <A, E, R>(handler: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    Effect.updateService(handler, Logger.CurrentLoggers, (loggers) => new Set([...loggers, logger]));
}

function toText(value: unknown): string {
  return typeof value === 'string' ? value : Formatter.formatJson(value);
}
