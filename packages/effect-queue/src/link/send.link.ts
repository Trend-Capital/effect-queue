import { Effect } from 'effect';
import type { Scope } from 'effect';
import { cancelledReason } from '../backend/backend.util.ts';
import type { LockLostError, NewFlow, QueueBackendError } from '../backend/queue-backend.service.ts';
import { flowsIn } from '../flow/prepared-flow.util.ts';
import type { PreparedFlow } from '../flow/prepared-flow.util.ts';
import { generateJobId } from '../job/job-id.util.ts';
import type { JobRecord, JobReference } from '../job/job.type.ts';
import { ask, END, growing, handleBatches, identityOf, idleMs } from './internal.link.ts';
import type { Link } from './internal.link.ts';
import { readCancelNote, readStandIn, toRefusal, toReporter } from './stand-in.util.ts';

/** Longer than it can take to cancel what was just added, so that it is not reported as refused before. */
const CANCEL_GRACE_MS = 10 * 60_000;

/** A child to add, with its stand-in as it was claimed. */
type Sending = { readonly standIn: JobRecord; readonly child: PreparedFlow };

/** Takes children from the store of their parents to their own, and the cancelling of those that are there. */
export function sendChildren(link: Link): Effect.Effect<void, never, Scope.Scope> {
  const { children, concurrency, identity, parents, reporters, standIns, timing } = link;
  const token = generateJobId();

  /**
   * Adds children with their reporters. None is added twice: a reporter that is there stays. That holds for a sender that
   * was stopped for however long as well: nothing is added after `notAfter`, and a reporter is kept for longer than that.
   */
  const addAll = (sending: ReadonlyArray<Sending>, notAfter: number): Effect.Effect<void, QueueBackendError> =>
    Effect.gen(function* () {
      const flows = sending.map(({ child, standIn }) =>
        toReporter({ reporters, standIns, store: children.name }, standIn.id, child),
      );
      const added = yield* addFlows(flows, notAfter);
      if (added._tag === 'Added') {
        const again = sending.filter(({ standIn }, i) => added.isDuplicate[i] === true && standIn.attemptsStarted > 1);
        // It has reported, but that is not what its stand-in looks like: the parents' store went back in time.
        return yield* forEach(again, ({ standIn }) =>
          ask(timing, children, (backend) => backend.retryJob(reporters, standIn.id)),
        );
      }
      const [first] = sending;
      if (sending.length > 1 || first === undefined) {
        return yield* addEach(sending, notAfter);
      }
      yield* refuse(first.standIn, conflictReason(added), notAfter);
    });

  /** Has the child fail, unless it was sent before. */
  const refuse = (standIn: JobRecord, reason: string, notAfter: number) =>
    addFlows([toRefusal({ reporters, standIns }, standIn.id, reason, 0)], notAfter);

  const addFlows = (flows: ReadonlyArray<NewFlow>, notAfter?: number) =>
    ask(timing, children, (backend) => backend.addFlows(flows, { notAfter }));

  /** One by one, so that a child that cannot be added keeps none of the others. */
  const addEach = (sending: ReadonlyArray<Sending>, notAfter: number): Effect.Effect<void, QueueBackendError> =>
    forEach(sending, (one) =>
      addAll([one], notAfter).pipe(
        Effect.catchIf(
          (error) => error.isPermanent === true,
          (error) => refuse(one.standIn, error.message, notAfter),
        ),
        Effect.catchTag('QueueBackendError', (error) =>
          Effect.logError('Could not add a child in another store; trying again later', error).pipe(
            Effect.annotateLogs({ jobId: one.child.job.id, childQueue: one.child.queue }),
          ),
        ),
      ),
    );

  const send = (sending: ReadonlyArray<Sending>, notAfter: number): Effect.Effect<void, QueueBackendError> =>
    Effect.catchTag(addAll(sending, notAfter), 'QueueBackendError', (error) =>
      Effect.gen(function* () {
        yield* checkChildren.pipe(
          // It is down. This only saves time once it is back.
          Effect.tapError(() => sendSoon(sending.map(({ standIn }) => standIn))),
        );
        yield* Effect.logDebug('Adding children in another store one by one', error);
        yield* addEach(sending, notAfter);
      }),
    );

  /** Has those that were put off come up again right away. */
  const sendSoon = (jobs: ReadonlyArray<JobRecord>) =>
    forEach(jobs, ({ id }) =>
      Effect.ignore(ask(timing, parents, (backend) => backend.changeDelay(standIns, id, timing.pauseMs))),
    );

  /** Fails unless the store of the children answers, with its time. */
  const checkChildren = ask(timing, children, (backend) => backend.time(reporters));

  /**
   * Lets go of a stand-in before its child is sent, for the outcome of a fast child to find it free. It comes up again after
   * a while, in case the child was not sent after all.
   */
  const putOff = (standIn: JobRecord) =>
    ask(timing, parents, (backend) =>
      backend.retry(standIns, {
        id: standIn.id,
        token,
        delayMs: growing(timing.recheckMs, standIn.attemptsStarted, timing.maxRecheckMs),
        reason: undefined,
        isAttempt: false,
      }),
    );

  const passCancelOn = (standIn: JobRecord, note: string) =>
    Effect.gen(function* () {
      const reason = note === '' ? undefined : note;
      // If the child was not sent, this keeps it from being sent.
      yield* addFlows([toRefusal({ reporters, standIns }, standIn.id, cancelledReason(reason), CANCEL_GRACE_MS)]);
      yield* ask(timing, children, (backend) => backend.cancel(reporters, standIn.id, { children: true, reason }));
      yield* ask(timing, parents, (backend) =>
        backend.fail(standIns, { id: standIn.id, token, reason: cancelledReason(reason), retention: true }),
      );
    }).pipe(
      Effect.tapErrorTag('QueueBackendError', () =>
        Effect.ignore(
          ask(timing, parents, (backend) =>
            backend.retry(standIns, {
              id: standIn.id,
              token,
              delayMs: timing.pauseMs,
              reason: undefined,
              isAttempt: false,
            }),
          ),
        ),
      ),
      unlessLost,
    );

  const forEach = <A, B, E>(items: ReadonlyArray<A>, handle: (item: A) => Effect.Effect<B, E>) =>
    Effect.forEach(items, handle, { concurrency, discard: true });

  const handleBatch = Effect.gen(function* () {
    // Before the claim, so that nothing is claimed that could not be sent.
    const notAfter = (yield* checkChildren) + timing.sendMs;
    const claimed = yield* ask(timing, parents, (backend) =>
      backend.claim(standIns, { token, lockMs: timing.lockMs, count: timing.batch }),
    );
    if (claimed._tag !== 'Claimed') {
      return idleMs(claimed);
    }
    const toSend = claimed.jobs.filter((standIn) => readCancelNote(standIn.progress) === undefined);
    const isSame = Effect.map(identityOf(timing, parents), (now) => now === identity);
    // In the order that they were dispatched in, which is that of the claim.
    const prepare = Effect.forEach(toSend, (standIn) => Effect.as(putOff(standIn), standIn).pipe(unlessLost), {
      concurrency,
    });
    // Of what was claimed, not before: a store that has lost its data may have got new jobs since. Its reporters are to be
    // where every other link looks for them.
    const [isStillSame, ready] = yield* Effect.all([isSame, prepare], { concurrency: 2 });
    if (!isStillSame) {
      yield* sendSoon(claimed.jobs);
      return END;
    }
    yield* forEach(claimed.jobs, (standIn) => {
      const note = readCancelNote(standIn.progress);
      return note === undefined ? Effect.void : passCancelOn(standIn, note);
    });
    const sending = ready.flatMap((standIn) =>
      standIn === undefined ? [] : [{ standIn, child: readStandIn(standIn.data) }],
    );
    for (const group of withoutRepeats(sending)) {
      yield* send(group, notAfter);
    }
    return 0;
  });

  return handleBatches(link, parents, standIns, handleBatch);
}

/** Someone else has the stand-in by now, or it is no more. Then this is not for the caller to do. */
function unlessLost<A>(
  effect: Effect.Effect<A, QueueBackendError | LockLostError>,
): Effect.Effect<A | undefined, QueueBackendError> {
  return Effect.catchTag(effect, 'LockLostError', () => Effect.undefined);
}

/** Puts children in as few groups as it takes for no two jobs of a group to have the same id. */
function withoutRepeats(sending: ReadonlyArray<Sending>): ReadonlyArray<ReadonlyArray<Sending>> {
  const groups: Array<{ readonly jobs: Set<string>; readonly sending: Array<Sending> }> = [];
  for (const one of sending) {
    const keys = flowsIn([one.child]).map(({ job, queue }) => JSON.stringify([queue, job.id]));
    let group = groups.find(({ jobs }) => !keys.some((key) => jobs.has(key)));
    if (group === undefined) {
      group = { jobs: new Set(), sending: [] };
      groups.push(group);
    }
    keys.forEach((key) => group.jobs.add(key));
    group.sending.push(one);
  }
  return groups.map((group) => group.sending);
}

function conflictReason({ id, queue }: JobReference): string {
  return `a job with the id ${id} on ${queue} exists already`;
}
