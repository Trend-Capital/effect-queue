import { Cause, Effect } from 'effect';
import type { Scope } from 'effect';
import { reporterQueue } from '../backend/link.util.ts';
import type { ClaimResult, QueueBackendShape } from '../backend/queue-backend.service.ts';
import { QueueBackendError } from '../backend/queue-backend.service.ts';
import { generateJobId } from '../job/job-id.util.ts';
import { storeCaller } from '../outage.util.ts';
import { abandonable } from '../worker/internal.worker.ts';
import { makeResilientWaiter, passWakeOn } from '../worker/waiter.worker.ts';

export type LinkTiming = {
  /** Jobs claimed at once. */
  readonly batch: number;
  /** How long a batch may take. After a crash its jobs wait for this to lapse, and for the next sweep. */
  readonly lockMs: number;
  /** How often lapsed locks are looked for, and whether a store has lost its data. */
  readonly sweepMs: number;
  /** The longest wait for work without looking whether there is any. */
  readonly blockMs: number;
  /** How long a store has to answer. */
  readonly answerMs: number;
  /** How long after a batch was begun its children may still be added. */
  readonly sendMs: number;
  /** When to look again whether a child is there, after it was sent. Twice as long each time, up to `maxRecheckMs`. */
  readonly recheckMs: number;
  readonly maxRecheckMs: number;
  /** The first pause while a store is down. Twice as long each time, up to `maxPauseMs`. */
  readonly pauseMs: number;
  readonly maxPauseMs: number;
};

export const LINK_TIMING: LinkTiming = {
  batch: 100,
  lockMs: 30_000,
  sweepMs: 30_000,
  blockMs: 5_000,
  answerMs: 10_000,
  sendMs: 60_000,
  recheckMs: 60_000,
  maxRecheckMs: 30 * 60_000,
  pauseMs: 500,
  maxPauseMs: 15_000,
};

/** One of the two stores of a link. */
export type LinkedStore = { readonly name: string; readonly backend: QueueBackendShape };

/** What the parts of the link from the store of parents to a store of children share. */
export type Link = {
  readonly parents: LinkedStore;
  readonly children: LinkedStore;
  /** The queue of the children's stand-ins, in the store of the parents. */
  readonly standIns: string;
  /** Who the store of the parents was when the link was made. */
  readonly identity: string;
  /** The queue of the reporters, in the store of the children. */
  readonly reporters: string;
  readonly timing: LinkTiming;
  /** Calls to one store under way at once. */
  readonly concurrency: number;
};

/** The doubled `firstMs` of the try with this number, from 1. */
export function growing(firstMs: number, attempt: number, maxMs: number): number {
  return Math.min(maxMs, firstMs * 2 ** Math.min(30, Math.max(0, attempt - 1)));
}

/** Calls a store, and fails if it does not answer in time. It may have done as asked then, or still do so. */
export function ask<A, E>(
  { answerMs }: LinkTiming,
  store: LinkedStore,
  call: (backend: QueueBackendShape) => Effect.Effect<A, E>,
): Effect.Effect<A, E | QueueBackendError> {
  return Effect.timeoutOrElse(abandonable(Effect.suspend(() => call(store.backend))), {
    duration: answerMs,
    orElse: () =>
      Effect.fail(new QueueBackendError({ message: `The store ${store.name} did not answer in ${answerMs} ms` })),
  });
}

/** Where a store keeps who it is. No store has this identity. */
const IDENTITY_QUEUE = reporterQueue('identity');
export const IDENTITY = 'identity';

/** Who a store is: random, and gone with its data. */
export function identityOf(timing: LinkTiming, store: LinkedStore): Effect.Effect<string, QueueBackendError> {
  const read = Effect.map(
    ask(timing, store, (backend) => backend.getState(IDENTITY_QUEUE, IDENTITY, [IDENTITY])),
    ([entry]) => entry?.value,
  );
  return Effect.gen(function* () {
    const known = yield* read;
    if (known !== undefined) {
      return known;
    }
    const value = generateJobId();
    const isWritten = yield* ask(timing, store, (backend) =>
      backend.putState(IDENTITY_QUEUE, IDENTITY, { writes: [{ key: IDENTITY, value, ifVersion: 0 }] }),
    );
    return isWritten ? value : ((yield* read) ?? value);
  });
}

/** Goes on with something else after any failure or defect. An interruption is neither. */
export function orElse<B>(recover: (cause: Cause.Cause<unknown>) => Effect.Effect<B>) {
  return <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A | B, never, R> =>
    Effect.catchCause(effect, (cause) =>
      Cause.hasInterrupts(cause) ? Effect.failCause(cause as Cause.Cause<never>) : recover(cause),
    );
}

/** Waits before the next try. Logs once for an outage, however long it is. */
export function pauseAfter(timing: LinkTiming, failures: number, cause: Cause.Cause<unknown>): Effect.Effect<void> {
  const log =
    failures === 1
      ? Effect.logWarning('Could not reach a store for the flows between two; trying on', cause)
      : Effect.void;
  return Effect.andThen(log, Effect.sleep(growing(timing.pauseMs, failures, timing.maxPauseMs)));
}

/** How long there is nothing to do after a claim that got nothing, unless a waiter of the queue is woken. */
export function idleMs(result: Exclude<ClaimResult, { _tag: 'Claimed' }>): number {
  switch (result._tag) {
    case 'RateLimited':
      return result.retryInMs;
    case 'Paused':
      return Infinity;
    case 'Empty':
    case 'AtCapacity':
      return result.nextDelayedInMs ?? Infinity;
  }
}

export const END = 'end';

/**
 * Handles the jobs of a queue, batch after batch, whatever happens to the stores. `handleBatch` returns how long there is
 * nothing to do, or `END` for no more batches. It is not interrupted, so that a shutdown leaves no batch half done.
 */
export function handleBatches(
  { timing }: Link,
  store: LinkedStore,
  queue: string,
  handleBatch: Effect.Effect<number | typeof END, QueueBackendError>,
): Effect.Effect<void, never, Scope.Scope> {
  return Effect.gen(function* () {
    const caller = storeCaller(store.backend, { isSteady: true });
    yield* Effect.addFinalizer(() => Effect.sync(caller.forget));
    const waiter = yield* makeResilientWaiter(store.backend, queue, caller);
    let failures = 0;
    const turn = Effect.gen(function* () {
      const waitMs = yield* Effect.uninterruptible(handleBatch);
      if (waitMs === END) {
        return false;
      }
      if (failures > 0) {
        failures = 0;
        yield* Effect.logInfo('The flows between two stores go on');
      }
      if (waitMs > 0) {
        yield* waiter.await(Math.min(timing.blockMs, waitMs));
      }
      return true;
    }).pipe(
      orElse((cause) => {
        failures += 1;
        return Effect.as(pauseAfter(timing, failures, cause), true);
      }),
    );
    yield* Effect.repeat(turn, { while: (goesOn) => goesOn });
  }).pipe(Effect.ensuring(passWakeOn(store.backend, queue)), Effect.annotateLogs({ queue }));
}
