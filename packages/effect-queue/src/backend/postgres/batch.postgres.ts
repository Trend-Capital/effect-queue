import { Clock, Effect, Option } from 'effect';
import type { Cause, Fiber } from 'effect';
import type { SqlError } from 'effect/sql';
import type { JobMetadata, JobRecord, StoredJobOptions } from '../../job/job.type.ts';
import { JobState } from '../../job/job.type.ts';
import { splitBatch, whole } from '../backend.util.ts';
import type { ClaimResult, LockLostError, QueueBackendError, QueueBackendShape } from '../queue-backend.service.ts';
import { batchStatement, SETTLED_SETTING } from './batch-statement.util.ts';
import type { BatchParameters, BatchRow, RareColumns } from './batch-statement.util.ts';
import { channelOf, MAX_EVENTS, optionalNumber, pairKey, parseWaits, run } from './internal.postgres.ts';
import type { Int, PostgresInternals } from './internal.postgres.ts';
import { isRefused } from './refusal.util.ts';
import { makeStarts } from './scan-start.util.ts';

/** Jobs settled by one statement: a few milliseconds of the server's time. */
const SETTLE_BATCH = 100;
/** How often a batch lets other fibers go first, to give a worker the time to ask for its next jobs. */
const BATCH_YIELDS = 4;
/** Jobs that are settled one by one at a time, each on a connection of its own. */
const SINGLE_CONCURRENCY = 4;
/** Bounds what a process remembers of jobs that it claimed and may never settle. */
const MAX_REMEMBERED = 10_000;
const FIRST_PRIORITY = -1;
const NOTHING_RARE: RareColumns = [null, null, null, null, null, null, null, null, null, null, null];

type Failure = QueueBackendError | LockLostError;
type ClaimOptions = Parameters<QueueBackendShape['claim']>[1];
type CompleteOptions = Parameters<QueueBackendShape['complete']>[1];
type Place = { readonly priority: number; readonly sequence: string; readonly due: number };

type Completion = {
  readonly options: CompleteOptions;
  readonly resume: (result: Effect.Effect<JobState, Failure>) => void;
};

type PendingClaim = {
  readonly options: ClaimOptions;
  readonly resume: (result: Effect.Effect<ClaimResult, QueueBackendError>) => void;
};

/** The same operations in a transaction of several statements, for what does not go in a batch. */
export type SingleOperations = Pick<QueueBackendShape, 'claim' | 'complete'>;

/**
 * Completes jobs together with the others that finish at about the same time, and with the claim that a worker sends for
 * the slots they leave: one statement in one round trip for all of them. See `batchStatement` for what it leaves out.
 */
export function batchOperations(internals: PostgresInternals, single: SingleOperations): SingleOperations {
  const { counting, dueTrims, names, notifyLater, plans, sql, trimEvents, trimFinished, waitTable } = internals;
  const uncounted = batchStatement(names, false);
  const counted = batchStatement(names, true);

  /** What waits to be sent, by queue. */
  const batches = new Map<string, Array<Completion>>();
  /** What a batch would leave out, of the jobs that this process has claimed: whether only because someone waits for it. */
  const special = new Map<string, 'awaited' | 'linked'>();
  /** The queues that count the jobs that end, by what the last statement found. */
  const countedQueues = new Set<string>();
  const statementOf = (queue: string) => (countedQueues.has(queue) ? counted : uncounted);
  const starts = makeStarts<Place>();
  const optionsByText = new Map<string, StoredJobOptions>();

  /** Others must not end up in the transaction of the one who happens to send the batch. */
  const isInTransaction = Effect.map(Effect.serviceOption(sql.transactionService), Option.isSome);

  const complete: SingleOperations['complete'] = (queue, options) =>
    Effect.flatMap(isInTransaction, (isInside) => {
      const kind = special.get(pairKey(queue, options.id));
      if (isInside || options.note !== undefined || kind === 'linked') {
        special.delete(pairKey(queue, options.id));
        return single.complete(queue, options);
      }
      return Effect.withFiber((fiber) =>
        Effect.callback<JobState, Failure>((resume) => {
          const completion = { options, resume };
          const waiting = batches.get(queue);
          if (waiting !== undefined) {
            waiting.push(completion);
            return;
          }
          const batch = [completion];
          batches.set(queue, batch);
          sendUnclaimed(queue, batch, fiber, BATCH_YIELDS);
        }),
      );
    });

  /** Sends a batch that no claim has taken along by the time the fibers that are ready have had `yields` turns. */
  function sendUnclaimed(
    queue: string,
    batch: ReadonlyArray<Completion>,
    fiber: Fiber.Fiber<unknown, unknown>,
    yields: number,
  ): void {
    fiber.currentDispatcher.scheduleTask(() => {
      if (batches.get(queue) !== batch) {
        return;
      }
      if (yields > 1) {
        sendUnclaimed(queue, batch, fiber, yields - 1);
        return;
      }
      batches.delete(queue);
      Effect.runForkWith(fiber.context)(sendBatch(queue, batch, undefined));
    }, 0);
  }

  const claim: SingleOperations['claim'] = (queue, options) =>
    Effect.flatMap(isInTransaction, (isInside) => {
      if (isInside) {
        return single.claim(queue, options);
      }
      const batch = batches.get(queue) ?? [];
      batches.delete(queue);
      if (options.limiter !== undefined) {
        // It counts in the queue's row, and that takes a transaction.
        const settle = batch.length === 0 ? Effect.void : sendBatch(queue, batch, undefined);
        return Effect.uninterruptibleMask((restore) => Effect.andThen(settle, restore(single.claim(queue, options))));
      }
      let answer: Effect.Effect<ClaimResult, QueueBackendError> = Effect.succeed({
        _tag: 'Empty',
        nextDelayedInMs: undefined,
      });
      const send = sendBatch(queue, batch, {
        options,
        resume: (result) => {
          answer = result;
        },
      }).pipe(Effect.andThen(Effect.suspend(() => answer)));
      // A claim that is interrupted must not take the settlements with it.
      return batch.length === 0 ? send : Effect.uninterruptible(send);
    });

  /** Returns once the claim has its answer. The completions may get theirs later. */
  function sendBatch(
    queue: string,
    batch: ReadonlyArray<Completion>,
    pending: PendingClaim | undefined,
  ): Effect.Effect<void> {
    const plain = batch.filter(({ options }) => !special.has(pairKey(queue, options.id)));
    const awaited = batch.length === plain.length ? [] : batch.filter((completion) => !plain.includes(completion));
    const split = splitCompletions(plain);
    const parts = split.length === 0 && pending !== undefined ? [[]] : split;
    return Effect.gen(function* () {
      if (awaited.length > 0) {
        yield* Effect.forkDetach(
          Effect.forEach(splitCompletions(awaited), (part) => completeAwaited(queue, part), { discard: true }),
          { startImmediately: true },
        );
      }
      for (const [i, part] of parts.entries()) {
        yield* sendStatement(queue, part, i === parts.length - 1 ? pending : undefined);
      }
    });
  }

  function parametersOf(
    queue: string,
    batch: ReadonlyArray<Completion>,
    options: ClaimOptions | undefined,
    withAwaited: boolean,
    from: Place | undefined,
  ): BatchParameters {
    const input = batch.map(({ options: { id, result, retention, token } }, ord) => ({
      ord,
      id,
      token,
      result,
      gone: retention === true,
      one: 1,
    }));
    return [
      queue,
      JSON.stringify(input),
      options === undefined ? 0 : Math.max(1, Math.floor(options.count ?? 1)),
      options?.token ?? '',
      Math.max(1, whole(options?.lockMs ?? 0)),
      channelOf(names.prefix, queue),
      withAwaited,
      from?.priority ?? FIRST_PRIORITY,
      from?.sequence ?? '0',
      from?.due ?? 0,
    ];
  }

  function sendStatement(
    queue: string,
    batch: ReadonlyArray<Completion>,
    pending: PendingClaim | undefined,
  ): Effect.Effect<void> {
    const options = pending?.options;
    return Effect.gen(function* () {
      const from = options === undefined ? undefined : starts.next(queue, yield* Clock.currentTimeMillis);
      const rows = yield* sql.unsafe<BatchRow>(
        plans.current(statementOf(queue)),
        parametersOf(queue, batch, options, false, from),
      );
      const at = yield* Clock.currentTimeMillis;
      const [first] = rows;
      plans.note(first?.took ?? 0, at);
      const settling = finish(queue, batch, first);
      // The claim does not wait for what is left to do for the jobs before it, which may wait for a lock.
      yield* batch.length > 0 ? Effect.forkDetach(settling, { startImmediately: true }) : settling;
      if (pending !== undefined && options !== undefined && first !== undefined) {
        const head = first.id === null ? undefined : first;
        starts.note(queue, {
          at,
          tookMs: first.took,
          next:
            head === undefined
              ? undefined
              : { priority: head.priority, sequence: String(head.sequence), due: Number(head.now) },
        });
        const claimed = toClaim(queue, rows, first);
        if (from !== undefined && first.outcome === 'done' && claimed._tag === 'Empty') {
          // There may be jobs in front of where it started to look, such as those that are tried again.
          starts.forget(queue);
          return yield* sendStatement(queue, [], pending);
        }
        pending.resume(
          first.outcome === 'transaction' ? yield* Effect.exit(single.claim(queue, options)) : Effect.succeed(claimed),
        );
      }
    }).pipe(
      Effect.catchCause((cause) => {
        if (pending === undefined) {
          return settleFailed(queue, batch, cause);
        }
        // Without the completions, which may be what failed. A claim that failed by itself is not worth another try.
        const claiming =
          batch.length > 0 && isRefused(cause)
            ? single.claim(queue, pending.options)
            : run(Effect.failCause(cause), 'claim jobs');
        return Effect.andThen(
          Effect.map(Effect.exit(claiming), pending.resume),
          Effect.forkDetach(settleFailed(queue, batch, cause), { startImmediately: true }),
        );
      }),
    );
  }

  /** One job must not keep the others from being completed, so each is on its own once the server refused them together. */
  function settleFailed(
    queue: string,
    batch: ReadonlyArray<Completion>,
    cause: Cause.Cause<SqlError.SqlError>,
  ): Effect.Effect<void> {
    return isRefused(cause)
      ? settleEach(queue, batch)
      : Effect.sync(() => {
          for (const { resume } of batch) {
            resume(run(Effect.failCause(cause), 'complete a job'));
          }
        });
  }

  function settleEach(queue: string, batch: ReadonlyArray<Completion>): Effect.Effect<void> {
    return Effect.forEach(
      batch,
      ({ options, resume }) => {
        special.delete(pairKey(queue, options.id));
        return Effect.map(Effect.exit(single.complete(queue, options)), resume);
      },
      { concurrency: SINGLE_CONCURRENCY, discard: true },
    );
  }

  /** Completes jobs that somebody waits for, and answers those who do, in one transaction. */
  function completeAwaited(queue: string, batch: ReadonlyArray<Completion>): Effect.Effect<void> {
    const parameters = parametersOf(queue, batch, undefined, true, undefined);
    return sql
      .batch([
        sql.unsafe<BatchRow>(statementOf(queue), parameters),
        // In a statement of its own, which sees every wait that was registered before the job was locked.
        sql<{ readonly mailbox: string }>`
          WITH ended AS MATERIALIZED (
            SELECT i.id, i.result
            FROM unnest(string_to_array(current_setting(${SETTLED_SETTING}), ',')) AS settled
            JOIN json_to_recordset(${parameters[1]}::json) AS i(ord integer, id text, result text)
              ON i.ord = split_part(settled, ':', 1)::integer
          ),
          answered AS (
            UPDATE ${waitTable} AS w SET state = 'completed', value = ended.result FROM ended
            WHERE w.queue = ${queue} AND w.job_id = ended.id AND w.state IS NULL
            RETURNING w.mailbox
          )
          SELECT DISTINCT mailbox FROM answered
        `,
      ])
      .pipe(
        Effect.flatMap(([rows, mailboxes]) =>
          // After the commit: a transaction that notifies keeps every other one that does from committing meanwhile.
          Effect.andThen(notifyLater(mailboxes.map((row) => row.mailbox)), finish(queue, batch, rows[0])),
        ),
        Effect.catchCause((cause) => settleFailed(queue, batch, cause)),
      );
  }

  /** What is left to do for completions that were sent: to trim, to settle those that were left out, and to answer. */
  function finish(queue: string, batch: ReadonlyArray<Completion>, row: BatchRow | undefined): Effect.Effect<void> {
    const finishes = new Map(
      (row?.settled ?? '')
        .split(',')
        .filter((pair) => pair !== '')
        .map((pair) => pair.split(':'))
        .map(([ord, sequence]) => [Number(ord), sequence]),
    );
    const at = Number(row?.now ?? 0);
    const trims = batch.flatMap(({ options }, ord) =>
      finishes.has(ord)
        ? dueTrims(queue, JobState.COMPLETED, options.retention, { at, finish: finishes.get(ord), isAlone: true })
        : [],
    );
    // The last one with a count, and the shortest age, do what the others would.
    const counts = new Map(trims.flatMap((trim) => (trim.count === undefined ? [] : [[trim.count, trim]])));
    const [shortest] = trims
      .filter((trim) => trim.before !== undefined)
      .sort((a, b) => (b.before ?? 0) - (a.before ?? 0));
    const last = [...counts.values(), ...(shortest === undefined ? [] : [shortest])];
    const settled = batch.filter((_, ord) => finishes.has(ord));
    const left = batch.filter((_, ord) => !finishes.has(ord));
    if (row?.keeps_counts === true) {
      countedQueues.add(queue);
    } else {
      countedQueues.delete(queue);
    }
    return Effect.gen(function* () {
      if (row?.has_new_count === true) {
        yield* attempt(counting.tidy(queue, at), 'put its counts together');
      }
      yield* attempt(Effect.forEach(last, trimFinished, { discard: true }), 'trim finished jobs');
      for (const { options, resume } of settled) {
        special.delete(pairKey(queue, options.id));
        resume(Effect.succeed(JobState.COMPLETED));
      }
      yield* settleEach(queue, left);
      if (row?.trim_events === true) {
        yield* attempt(trimEvents(queue, MAX_EVENTS), 'trim events');
      }
    });
  }

  /** The jobs are settled already, and the next ones to finish trim what this one does not. */
  function attempt(effect: Effect.Effect<unknown, SqlError.SqlError>, action: string): Effect.Effect<void> {
    return Effect.catchCause(Effect.asVoid(effect), (cause) =>
      Effect.annotateLogs(Effect.logWarning(`Postgres backend failed to ${action}`, cause), {}),
    );
  }

  function toClaim(queue: string, rows: ReadonlyArray<BatchRow>, first: BatchRow): ClaimResult {
    const scheduleInMs = msUntil(first.schedule_in);
    const schedule = scheduleInMs === undefined ? {} : { nextScheduleInMs: scheduleInMs };
    if (first.outcome === 'paused') {
      return { _tag: 'Paused', ...schedule };
    }
    const [head, ...rest] = first.id === null ? [] : rows.map((row) => toJob(queue, row));
    if (head !== undefined) {
      return { _tag: 'Claimed', jobs: [head, ...rest], ...schedule };
    }
    return { _tag: 'Empty', nextDelayedInMs: msUntil(first.due_in), ...schedule };
  }

  function toJob(queue: string, row: BatchRow): JobRecord {
    const id = row.id ?? '';
    const [
      result,
      failedReason,
      error,
      progress,
      traceContext,
      deduplicationId,
      metadata,
      parentQueue,
      parentId,
      waits,
      isAwaited,
    ] = row.rare === null ? NOTHING_RARE : (JSON.parse(row.rare) as RareColumns);
    const isLinked = deduplicationId !== null || parentId !== null;
    if (isLinked || isAwaited === true) {
      if (special.size >= MAX_REMEMBERED) {
        special.clear();
      }
      special.set(pairKey(queue, id), isLinked ? 'linked' : 'awaited');
    }
    return {
      id,
      data: row.data,
      state: JobState.ACTIVE,
      priority: row.priority,
      options: parseOptions(row.options),
      attemptsMade: row.attempts_made,
      attemptsStarted: row.attempts_started,
      stalledCount: row.stalled_count,
      createdAt: Number(row.created_at),
      processAt: optionalNumber(row.process_at),
      processedAt: Number(row.processed_at),
      finishedAt: undefined,
      result: result ?? undefined,
      failedReason: failedReason ?? undefined,
      error: error ?? undefined,
      progress: progress ?? undefined,
      traceContext: traceContext ?? undefined,
      deduplicationId: deduplicationId ?? undefined,
      metadata: metadata === null ? undefined : (JSON.parse(metadata) as JobMetadata),
      parent: parentQueue === null || parentId === null ? undefined : { queue: parentQueue, id: parentId },
      waits: parseWaits(waits),
    };
  }

  /** The jobs of a queue mostly have the same options, so they are parsed once. */
  function parseOptions(text: string): StoredJobOptions {
    const known = optionsByText.get(text);
    if (known !== undefined) {
      return known;
    }
    const parsed = JSON.parse(text) as StoredJobOptions;
    if (optionsByText.size >= 100) {
      optionsByText.clear();
    }
    optionsByText.set(text, parsed);
    return parsed;
  }

  return { claim, complete };
}

function msUntil(difference: Int | null): number | undefined {
  return difference === null ? undefined : Math.max(0, Number(difference));
}

function splitCompletions(completions: ReadonlyArray<Completion>): ReadonlyArray<ReadonlyArray<Completion>> {
  return splitBatch(completions, SETTLE_BATCH, ({ options }) => options.result.length);
}
