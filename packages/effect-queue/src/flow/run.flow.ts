import { Data, Effect } from 'effect';
import type { Schema } from 'effect';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import { nameOf, storeOf } from '../backend/queue-store.definition.ts';
import { invalidJobId } from '../job/job-id.util.ts';
import { WaitForChildrenError } from '../job/job.error.ts';
import type { ChildWait, JobReference } from '../job/job.type.ts';
import { childOf } from '../link/stand-in.util.ts';
import type { RemoteReference } from '../link/stand-in.util.ts';
import { InvalidJobOptionsError } from '../queue/invalid-job-options.error.ts';
import type { JobContext } from '../worker/job-worker.type.ts';
import { decodeChild, MAX_PAGE } from './child.flow.ts';
import type { FlowChild, OutcomeDecoder } from './child.flow.ts';
import type { AnyJobFlow, JobFlow, LinkFor } from './job-flow.definition.ts';
import { prepareChildren, repeatedId } from './prepared-flow.util.ts';

const MAX_KEY_LENGTH = 200;

/** A child that `runChildren` was to give the result of has none: its failure was ignored, or it was removed or detached. */
export class ChildResultMissingError extends Data.TaggedError('ChildResultMissingError')<{
  readonly message: string;
  /** The key of the wait. */
  readonly key: string;
  /** Undefined if the parent has forgotten it. */
  readonly child: JobReference | undefined;
}> {}

/** The job that a handler was given. */
type RunningJob<Store> = Pick<JobContext<unknown, Store>, 'id' | 'queue' | 'store' | 'record'>;

type ServicesOf<Child> = Child extends AnyJobFlow<infer R> ? R : never;
type DecodingServicesOf<Child> = Child extends JobFlow<unknown, unknown, unknown, infer R, unknown> ? R : never;

/** What became of one of the children: `FlowChild`, or `removed` if the parent has forgotten it. */
export type ChildOutcome<Result, E> = FlowChild<Result, E> | { readonly state: 'removed' };

export type RunChildrenOptions<Mode extends RunChildrenMode> = {
  /**
   * What to return once the children are done:
   *
   * - `results` (the default): the result of each, in order. Fails with `ChildResultMissingError` if one has none;
   * - `outcomes`: for each, whether it completed, with what result, or how it failed;
   * - `discard`: nothing. It reads nothing either, which is for children that are too many to keep in memory. See
   *   `streamChildren`.
   */
  readonly mode?: Mode | undefined;
};

export type RunChildrenMode = 'results' | 'outcomes' | 'discard';

/** What `runChildren` returns: for the children, in order, or nothing. */
export type RunChildrenOutput<
  Children extends ReadonlyArray<AnyJobFlow>,
  Mode extends RunChildrenMode,
> = Mode extends 'discard'
  ? void
  : {
      readonly [Place in keyof Children]: Children[Place] extends JobFlow<
        unknown,
        infer Result,
        infer E,
        unknown,
        unknown
      >
        ? Mode extends 'outcomes'
          ? ChildOutcome<Result, E>
          : Result
        : never;
    };

/**
 * Adds children to the job that a handler runs for, waits until they are done, and returns their results:
 *
 * ```ts
 * const handleOrder = (job: JobContext<Order>) =>
 *   Effect.gen(function* () {
 *     const [stock, price] = yield* JobFlow.runChildren(job, 'check', [
 *       JobFlow.job(StockQueue, job.payload.sku),
 *       JobFlow.job(PriceQueue, job.payload.sku),
 *     ]);
 *     const [label] = yield* JobFlow.runChildren(job, 'ship', [JobFlow.job(LabelQueue, { stock, price })]);
 *     return label;
 *   });
 * ```
 *
 * It waits by ending the run: the first time, it fails the handler with `WaitForChildrenError`. The job then holds no slot
 * and no lock until the children are done, and the handler runs again **from its start**. There, the `key` tells that these
 * children were added, so the call returns their results. So what comes before a call runs once more after it, and
 * must be safe to repeat. Whatever crashes or is retried, the children under a key are added once.
 *
 * Two calls in a handler wait one after the other, and need different keys, of 1 to 200 characters. The children of a
 * call have to be the same in every run, or at least on the same queues in the same order. Without children it
 * returns at once.
 *
 * A wait counts neither as an attempt nor for `maxAttemptsStarted`. If a child has an id that exists, no child is added and
 * the attempt fails.
 */
export function runChildren<
  const Children extends ReadonlyArray<AnyJobFlow>,
  const Mode extends RunChildrenMode = 'results',
  Store = QueueBackend,
>(
  job: RunningJob<Store>,
  key: string,
  children: Children,
  options: RunChildrenOptions<Mode> = {},
): Effect.Effect<
  RunChildrenOutput<Children, Mode>,
  | WaitForChildrenError
  | InvalidJobOptionsError
  | Schema.SchemaError
  | (Mode extends 'discard' ? never : QueueBackendError)
  | (Mode extends 'results' ? ChildResultMissingError : never),
  | ServicesOf<Children[number]>
  | LinkFor<Store, Children[number]>
  | (Mode extends 'discard' ? never : Store | DecodingServicesOf<Children[number]>)
> {
  // Typed for the caller above. TypeScript cannot follow the mode through the body.
  return runAny(job, key, children, options.mode ?? 'results') as never;
}

function runAny<Store>(
  job: RunningJob<Store>,
  key: string,
  children: ReadonlyArray<AnyJobFlow>,
  mode: RunChildrenMode,
): Effect.Effect<
  unknown,
  WaitForChildrenError | InvalidJobOptionsError | Schema.SchemaError | QueueBackendError | ChildResultMissingError,
  unknown
> {
  return Effect.gen(function* () {
    const wait = yield* findWait(job, key);
    if (wait === undefined) {
      if (children.length === 0) {
        return mode === 'discard' ? undefined : [];
      }
      const prepared = yield* prepareChildren(nameOf(storeOf(job)), children);
      const repeated = repeatedId(prepared);
      if (repeated !== undefined) {
        return yield* new InvalidJobOptionsError({ message: repeated });
      }
      return yield* new WaitForChildrenError({
        message: `waiting for ${prepared.length} child job(s) under the key ${key}`,
        key,
        children: prepared,
      });
    }
    if (mode === 'discard') {
      return undefined;
    }
    const outcomes = yield* readOutcomes(job, wait, children);
    return mode === 'outcomes'
      ? outcomes.map(({ outcome }) => outcome)
      : yield* Effect.forEach(outcomes, ({ child, outcome }) => resultOf(key, child, outcome));
  });
}

/**
 * Waits until no child of a handler's job is pending, whoever added them, by ending the run as `runChildren` does. In the
 * next run the call with the same `key` returns. That is for a job that runs while it has children: one with
 * `onFailure: 'continue'` has failed. If another such child fails meanwhile, the job runs then, with children still
 * pending; to wait for those takes another key.
 */
export function waitForChildren<Store = QueueBackend>(
  job: RunningJob<Store>,
  key: string,
): Effect.Effect<void, WaitForChildrenError | InvalidJobOptionsError> {
  return Effect.gen(function* () {
    if ((yield* findWait(job, key)) === undefined) {
      return yield* new WaitForChildrenError({ message: `waiting under the key ${key}`, key, children: [] });
    }
  });
}

function findWait(
  { record }: Pick<RunningJob<unknown>, 'record'>,
  key: string,
): Effect.Effect<ChildWait | undefined, InvalidJobOptionsError> {
  // Those of an id: Postgres cannot read the waits that a NUL or half a character is among.
  return invalidJobId(key) !== undefined || key.length > MAX_KEY_LENGTH
    ? Effect.fail(
        new InvalidJobOptionsError({
          message: `the key of a wait must have 1 to ${MAX_KEY_LENGTH} characters, all valid and none of them NUL`,
        }),
      )
    : Effect.succeed(record.waits?.find((wait) => wait.key === key));
}

type ReadOutcome = {
  readonly child: JobReference | undefined;
  readonly outcome: ChildOutcome<unknown, unknown>;
};

/** Reads the children of a wait, in order. What decodes each is what the handler has at its place. */
function readOutcomes<Store>(
  job: RunningJob<Store>,
  { count, from, key }: ChildWait,
  children: ReadonlyArray<AnyJobFlow>,
) {
  return Effect.gen(function* () {
    const backend = yield* Effect.service(storeOf(job));
    const store = nameOf(storeOf(job));
    const outcomes = Array.from({ length: count }, (): ReadOutcome => ({
      child: undefined,
      outcome: { state: 'removed' },
    }));
    const isOn = (place: Pick<RemoteReference, 'queue' | 'store'>) => (child: AnyJobFlow | undefined) =>
      child?.queue === place.queue && child.store === place.store;
    const decoderFor = (
      position: number,
      place: RemoteReference,
    ): OutcomeDecoder<unknown, unknown, unknown> | undefined =>
      (isOn(place)(children[position]) ? children[position] : children.find(isOn(place)))?.outcome;
    for (let at = 0; at < count; at += MAX_PAGE) {
      const page = yield* backend.getChildPage(job.queue, job.id, {
        from: from + at,
        limit: Math.min(MAX_PAGE, count - at),
      });
      for (const { position, record } of page.children) {
        const child = childOf(store, record);
        const decoder = decoderFor(position - from, child);
        if (decoder === undefined) {
          return yield* new InvalidJobOptionsError({
            message: `the children under the key ${key} are not those of the run that added them: none is on ${child.queue}`,
          });
        }
        outcomes[position - from] = {
          child: { queue: child.queue, id: child.id },
          outcome: yield* decodeChild(decoder, { ...record, id: child.id }),
        };
      }
    }
    return outcomes;
  });
}

function resultOf(
  key: string,
  child: JobReference | undefined,
  outcome: ChildOutcome<unknown, unknown>,
): Effect.Effect<unknown, ChildResultMissingError> {
  if (outcome.state === 'completed') {
    return Effect.succeed(outcome.result);
  }
  const what = child === undefined ? 'a child job' : `child job ${child.id} on ${child.queue}`;
  const why = outcome.state === 'failed' ? `failed: ${outcome.failedReason}` : `is ${outcome.state}`;
  return Effect.fail(new ChildResultMissingError({ message: `${what} has no result, it ${why}`, key, child }));
}
