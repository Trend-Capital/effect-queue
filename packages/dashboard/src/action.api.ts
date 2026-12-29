import { JobQueue, JobScheduler, QueueBackend } from '@trendcapital/effect-queue';
import type { LaneLimits } from '@trendcapital/effect-queue';
import { Effect, Fiber, Semaphore, Schema } from 'effect';
import type { Scope } from 'effect';
import { ActionRequest } from './action.definition.ts';
import type { OwnLimits } from './action.definition.ts';
import type { ActionResponse } from './api.type.ts';
import { canSee } from './dashboard-options.type.ts';
import type { DashboardAccess } from './dashboard-options.type.ts';
import { RefusedError } from './request.util.ts';

/** How long a request waits for an operation on many jobs, which then goes on without it. */
const BULK_WAIT = '15 seconds';
/** The operations on many jobs that this process has going at a time. */
const MAX_BULK = 2;

type Answer = Effect.Effect<ActionResponse, unknown, QueueBackend>;

/** Operations on many jobs, one at a time for each queue. */
type Bulk = (queue: string, effect: Effect.Effect<string | number, unknown, QueueBackend>) => Answer;

export type Act = (body: unknown, access: DashboardAccess) => Answer;

/** What carries out the actions. It ends with the scope, and so do the operations that are still going. */
export const makeAct: Effect.Effect<Act, never, Scope.Scope> = Effect.gen(function* () {
  const scope = yield* Effect.scope;
  const permits = yield* Semaphore.make(MAX_BULK);
  const busy = new Set<string>();

  const bulk: Bulk = (queue, effect) =>
    Effect.gen(function* () {
      if (busy.has(queue)) {
        return yield* new RefusedError({
          status: 409,
          message: 'an operation on many jobs of this queue is still going',
        });
      }
      busy.add(queue);
      const fiber = yield* effect.pipe(
        Semaphore.withPermits(permits, 1),
        Effect.tap((result) => Effect.logInfo('The dashboard finished an operation on many jobs', { result })),
        Effect.tapCause((cause) => Effect.logError('An operation of the dashboard on many jobs failed', cause)),
        Effect.annotateLogs({ queue }),
        Effect.ensuring(Effect.sync(() => busy.delete(queue))),
        // Not in the request's fiber: a browser that is closed, or a proxy that gives up, does not stop it half-way.
        Effect.forkIn(scope),
      );
      const exit = yield* Fiber.await(fiber).pipe(Effect.timeoutOption(BULK_WAIT));
      return exit._tag === 'None' ? { result: '', isUnfinished: true } : { result: yield* exit.value };
    });

  return (body, access) =>
    Effect.gen(function* () {
      const request = yield* Schema.decodeUnknownEffect(ActionRequest)(body).pipe(
        Effect.mapError(() => new RefusedError({ status: 400, message: 'this is not an action with its fields' })),
      );
      yield* checkAccess(request, access);
      const backend = yield* QueueBackend;
      // An operation on a queue that is not there would make one.
      if (!(yield* backend.getQueues).includes(request.queue)) {
        return yield* new RefusedError({ status: 404, message: 'there is no such queue' });
      }
      return yield* perform(request, bulk);
    });
});

function checkAccess(request: ActionRequest, access: DashboardAccess) {
  const { action, queue } = request;
  const { actions, canAccessQueue } = access;
  if (!canSee(access, queue)) {
    return Effect.fail(new RefusedError({ status: 404, message: 'there is no such queue' }));
  }
  if (actions?.includes(action) === false) {
    return Effect.fail(new RefusedError({ status: 403, message: `you may not do this: ${action}` }));
  }
  if (canAccessQueue !== undefined && 'children' in request && request.children === true) {
    const message = 'the jobs below this one can be on queues that you may not change';
    return Effect.fail(new RefusedError({ status: 403, message }));
  }
  return Effect.void;
}

function perform(request: ActionRequest, bulk: Bulk): Answer {
  // By its name alone it has every operation that does not read a payload, with the checks that go with them.
  const queue = JobQueue.define({ name: request.queue, payload: Schema.Unknown });
  const answer = (effect: Effect.Effect<string | number, unknown, QueueBackend>): Answer =>
    Effect.map(effect, (result) => ({ result }));
  const done = (effect: Effect.Effect<unknown, unknown, QueueBackend>) => answer(Effect.as(effect, 'done'));
  const found = (effect: Effect.Effect<boolean, unknown, QueueBackend>) =>
    answer(Effect.map(effect, (isFound) => (isFound ? 'done' : 'not-found')));

  switch (request.action) {
    case 'pause':
      return done(queue.pause());
    case 'resume':
      return done(queue.resume());
    case 'set-limits':
      return done(
        Effect.gen(function* () {
          const perLane =
            request.perLane === undefined ? (yield* queue.getLimits()).perLane : toLimits(request.perLane);
          yield* queue.setLimits({ ...toLimits(request), perLane });
        }),
      );
    case 'pause-lane':
      return done(queue.pause({ lane: request.lane }));
    case 'resume-lane':
      return done(queue.resume({ lane: request.lane }));
    case 'set-lane-limits':
      return done(
        queue.setLimits(request.limits === null ? undefined : toLimits(request.limits), { lane: request.lane }),
      );
    case 'keep-counts':
      return done(queue.keepMinuteCounts(request.keepForMs ?? false));
    case 'retry':
      return answer(queue.retryJob(request.id));
    case 'promote':
      return answer(queue.promote(request.id));
    case 'cancel':
      return answer(queue.cancel(request.id, { reason: request.reason, children: request.children }));
    case 'remove':
      return answer(queue.remove(request.id, { children: request.children }));
    case 'change-priority':
      return answer(queue.changePriority(request.id, request.priority));
    case 'change-delay':
      return answer(queue.changeDelay(request.id, request.delayMs));
    case 'copy':
      return copy(request.queue, request.id);
    case 'retry-all':
      return bulk(request.queue, queue.retryJobs({ state: request.state, limit: request.limit }));
    case 'promote-all':
      return bulk(request.queue, queue.promoteAll());
    case 'clean':
      return bulk(
        request.queue,
        queue.clean({ state: request.state, olderThan: request.olderThanMs, limit: request.limit }),
      );
    case 'drain':
      return bulk(request.queue, queue.drain({ delayed: request.delayed }));
    case 'trigger-schedule':
      return Effect.map(JobScheduler.trigger(queue, request.id), (added) =>
        added._tag === 'None' ? { result: 'not-found' } : { result: 'done', jobId: added.value.id },
      );
    case 'pause-schedule':
      return found(JobScheduler.pause(queue, request.id));
    case 'resume-schedule':
      return found(JobScheduler.resume(queue, request.id));
    case 'remove-schedule':
      return found(JobScheduler.remove(queue, request.id));
  }
}

function toLimits({ concurrency, rate }: OwnLimits): LaneLimits {
  return {
    concurrency: concurrency ?? undefined,
    rate: rate === null ? undefined : { max: rate.max, duration: rate.durationMs },
  };
}

function copy(queue: string, id: string): Answer {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const added = yield* backend.copyJob(queue, id, crypto.randomUUID());
    return added === undefined ? { result: 'not-found' } : { result: 'added', jobId: added.id };
  });
}

/** Whether a mistake of whoever asked is why an action failed, and then what to tell them. */
export function mistakeIn(error: unknown): string | undefined {
  const tag: unknown = typeof error === 'object' && error !== null ? Reflect.get(error, '_tag') : undefined;
  return error instanceof Error && typeof tag === 'string' && /^Invalid\w+Error$/.test(tag) ? error.message : undefined;
}
