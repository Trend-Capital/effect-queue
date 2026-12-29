import { Effect, Option } from 'effect';
import type { Scope } from 'effect';
import type { ChildRecord, LockLostError, QueueBackendError } from '../backend/queue-backend.service.ts';
import { generateJobId } from '../job/job-id.util.ts';
import { JobState } from '../job/job.type.ts';
import type { JobRecord } from '../job/job.type.ts';
import { ask, growing, handleBatches, idleMs } from './internal.link.ts';
import type { Link } from './internal.link.ts';
import { readReporter, REPORTER_OPTIONS, STAND_IN_OPTIONS } from './stand-in.util.ts';

/** The first pause before trying again with a stand-in that someone else had just then. */
const BUSY_MS = 100;

/** What became of a child, for its stand-in to become as well. `gone`: it was detached. */
type Outcome =
  | { readonly _tag: 'completed'; readonly result: string }
  | { readonly _tag: 'failed'; readonly reason: string; readonly error: string | undefined }
  | { readonly _tag: 'gone' };

/** What a reporter found. `pending`: its child was retried. */
type Report = { readonly reporter: JobRecord; readonly to: string; readonly outcome: Outcome | { _tag: 'pending' } };

type Ended = Report & { readonly outcome: Outcome };

/** Takes the outcomes of children back to the store of their parents. */
export function reportChildren(link: Link): Effect.Effect<void, never, Scope.Scope> {
  const { children, concurrency, parents, reporters, standIns, timing } = link;
  const token = generateJobId();

  const forEach = <A, B, E>(items: ReadonlyArray<A>, handle: (item: A) => Effect.Effect<B, E>) =>
    Effect.forEach(items, handle, { concurrency });

  const read = (reporter: JobRecord) =>
    Effect.map(
      ask(timing, children, (backend) => backend.getChildren(reporters, reporter.id)),
      ([child]): Report => {
        const { refused, to } = readReporter(reporter.data);
        return {
          reporter,
          to,
          outcome: refused === undefined ? outcomeOf(child) : { _tag: 'failed', reason: refused, error: undefined },
        };
      },
    );

  const claimStandIns = (to: string, ids: ReadonlyArray<string>) =>
    Effect.map(
      ask(timing, parents, (backend) => backend.claimJobs(to, ids, { token, lockMs: timing.lockMs })),
      (jobs) => new Set(jobs.map(({ id }) => id)),
    );

  /** Ends a stand-in that is claimed as its child has. In that step the parent learns of it. */
  const settle = (to: string, id: string, outcome: Exclude<Outcome, { _tag: 'gone' }>) =>
    ask(timing, parents, (backend) =>
      outcome._tag === 'completed'
        ? backend.complete(to, { id, token, result: outcome.result, retention: STAND_IN_OPTIONS.removeOnComplete })
        : backend.fail(to, {
            id,
            token,
            reason: outcome.reason,
            error: outcome.error,
            retention: STAND_IN_OPTIONS.removeOnFail,
          }),
    );

  /** Returns whether the parent's store has the outcome now. If not, someone else has the stand-in. */
  const tell = ({ outcome, reporter: { id }, to }: Ended, isClaimed: boolean) =>
    Effect.gen(function* () {
      if (outcome._tag === 'gone') {
        yield* ask(timing, parents, (backend) => backend.detachChild(to, id));
        return (yield* ask(timing, parents, (backend) => backend.remove(to, id))) !== 'active';
      }
      if (isClaimed) {
        yield* settle(to, id, outcome);
        return true;
      }
      const standIn = Option.getOrUndefined(yield* ask(timing, parents, (backend) => backend.getJob(to, id)));
      switch (standIn?.state) {
        // This was told before, or the child was cancelled with its parent.
        case undefined:
        case JobState.COMPLETED:
        case JobState.CANCELLED:
          return true;
        case JobState.FAILED:
          if (outcome._tag === 'failed') {
            return true;
          }
          // The child had failed, was retried, and has completed. So its parent waits for its children again.
          yield* ask(timing, parents, (backend) => backend.retryJob(to, id));
          return false;
        default:
          return false;
      }
    });

  /** Ends the claim of a reporter whose outcome has arrived. */
  const finish = ({ outcome, reporter: { id } }: Ended) =>
    Effect.gen(function* () {
      if (outcome._tag !== 'failed') {
        yield* ask(timing, children, (backend) =>
          backend.complete(reporters, { id, token, result: 'null', retention: REPORTER_OPTIONS.removeOnComplete }),
        );
        return;
      }
      yield* ask(timing, children, (backend) =>
        backend.fail(reporters, { id, token, reason: outcome.reason, retention: REPORTER_OPTIONS.removeOnFail }),
      );
      // The child may have been retried since it was read, and have completed. From now on a retry of it has the reporter
      // wait by itself.
      const [child] = yield* ask(timing, children, (backend) => backend.getChildren(reporters, id));
      if (child !== undefined && child.state !== 'failed') {
        yield* ask(timing, children, (backend) => backend.retryJob(reporters, id));
      }
    });

  const tryLater = ({ attemptsStarted, id }: JobRecord, pauseMs: number) =>
    ask(timing, children, (backend) =>
      backend.retry(reporters, {
        id,
        token,
        delayMs: growing(pauseMs, attemptsStarted, timing.maxPauseMs),
        reason: undefined,
        isAttempt: false,
      }),
    );

  const report = (ended: Ended, isClaimed: boolean): Effect.Effect<unknown, QueueBackendError | LockLostError> =>
    tell(ended, isClaimed).pipe(
      Effect.catchTag('LockLostError', () => Effect.succeed(false)),
      Effect.flatMap((isTold) => (isTold ? finish(ended) : tryLater(ended.reporter, BUSY_MS))),
    );

  /** Does what `handle` does for one reporter. If it fails, that one is tried again later, and the others go on. */
  const each = (
    reporter: JobRecord,
    handle: Effect.Effect<unknown, QueueBackendError | LockLostError>,
  ): Effect.Effect<void> =>
    handle.pipe(
      Effect.catchTag('QueueBackendError', (error) =>
        Effect.andThen(
          Effect.logWarning('Could not report the outcome of a child to another store; trying again', error),
          tryLater(reporter, timing.pauseMs),
        ),
      ),
      // Without an answer it is for the sweep to give it to someone else.
      Effect.ignore,
      Effect.annotateLogs({ jobId: reporter.id }),
    );

  const handleBatch = Effect.gen(function* () {
    // Before the claim, so that nothing is claimed that could not be told.
    yield* ask(timing, parents, (backend) => backend.time(standIns));
    const claimed = yield* ask(timing, children, (backend) =>
      backend.claim(reporters, { token, lockMs: timing.lockMs, count: timing.batch }),
    );
    if (claimed._tag !== 'Claimed') {
      return idleMs(claimed);
    }
    const ended: Array<Ended> = [];
    yield* forEach(claimed.jobs, (reporter) =>
      each(
        reporter,
        Effect.gen(function* () {
          const found = yield* read(reporter);
          if (isEnded(found)) {
            ended.push(found);
          } else {
            yield* ask(timing, children, (backend) =>
              backend.suspend(reporters, { id: reporter.id, token, key: 'retried', children: [] }),
            );
          }
        }),
      ),
    );
    for (const to of new Set(ended.map((one) => one.to))) {
      const own = ended.filter((one) => one.to === to);
      const ids = own.filter(({ outcome }) => outcome._tag !== 'gone').map(({ reporter }) => reporter.id);
      const claimedIds = yield* Effect.catchTag(claimStandIns(to, ids), 'QueueBackendError', (error) =>
        Effect.as(Effect.logWarning('Could not claim the stand-ins of children that have ended', error), undefined),
      );
      yield* forEach(own, (one) =>
        each(
          one.reporter,
          claimedIds === undefined
            ? tryLater(one.reporter, timing.pauseMs)
            : report(one, claimedIds.has(one.reporter.id)),
        ),
      );
    }
    return 0;
  });

  return handleBatches(link, children, reporters, handleBatch);
}

function isEnded(report: Report): report is Ended {
  return report.outcome._tag !== 'pending';
}

function outcomeOf(child: ChildRecord | undefined): Report['outcome'] {
  switch (child?.state) {
    case undefined:
      return { _tag: 'gone' };
    case 'pending':
      return { _tag: 'pending' };
    case 'completed':
      return { _tag: 'completed', result: child?.result ?? 'null' };
    case 'failed':
      return { _tag: 'failed', reason: child?.failedReason ?? '', error: child?.error };
  }
}
