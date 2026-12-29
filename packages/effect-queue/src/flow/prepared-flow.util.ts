import { Effect, Option } from 'effect';
import type { Schema } from 'effect';
import { DEFAULT_STORE } from '../backend/link.util.ts';
import { count } from '../job/job-metric.util.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import type { ChildFailurePolicy } from '../job/job.type.ts';
import { invalidRemoteChild } from '../link/stand-in.util.ts';
import { StoreLink } from '../link/store-link.service.ts';
import { InvalidJobOptionsError } from '../queue/invalid-job-options.error.ts';
import type { PreparedJob } from '../queue/job-queue.definition.ts';
import type { AnyJobFlow } from './job-flow.definition.ts';

/** A flow whose payloads are encoded. It survives JSON, which is how a sandbox sends one to its worker. */
export type PreparedFlow = PreparedJob & {
  /** The name of its store, unless that is the default one. */
  readonly store?: string | undefined;
  readonly onFailure: ChildFailurePolicy;
  readonly children: ReadonlyArray<PreparedFlow>;
};

export function flowsIn(flows: ReadonlyArray<PreparedFlow>): ReadonlyArray<PreparedFlow> {
  return flows.flatMap((flow) => [flow, ...flowsIn(flow.children)]);
}

/** Says which id two of the jobs have, if any do. The stores count on there being none. */
export function repeatedId(flows: ReadonlyArray<PreparedFlow>): string | undefined {
  const seen = new Set<string>();
  for (const { job, queue, store = DEFAULT_STORE } of flowsIn(flows)) {
    const key = JSON.stringify([store, queue, job.id]);
    if (seen.has(key)) {
      return `two jobs of the flow have the id ${job.id} on ${queue}`;
    }
    seen.add(key);
  }
  return undefined;
}

export function countDispatched(flows: ReadonlyArray<PreparedFlow>): Effect.Effect<void> {
  const totals = new Map<string, { attributes: Record<string, string>; total: number }>();
  for (const { jobName, queue } of flowsIn(flows)) {
    const attributes: Record<string, string> = jobName === undefined ? { queue } : { queue, job: jobName };
    const key = JSON.stringify([queue, jobName]);
    const entry = totals.get(key) ?? { attributes, total: 0 };
    entry.total += 1;
    totals.set(key, entry);
  }
  return Effect.forEach(totals.values(), ({ attributes, total }) => count(jobsDispatched, attributes, total), {
    discard: true,
  });
}

/**
 * Prepares the children of a job in `store`. One in another store takes a `StoreLink` between the two. The types say so, and
 * this does where they were not followed, or where the link is one of other stores.
 */
export function prepareChildren<R>(
  store: string,
  children: ReadonlyArray<AnyJobFlow<R>>,
): Effect.Effect<ReadonlyArray<PreparedFlow>, Schema.SchemaError | InvalidJobOptionsError, R> {
  return Effect.gen(function* () {
    if (children.some((child) => child.store !== store)) {
      const linked = Option.match(yield* Effect.serviceOption(StoreLink), {
        onNone: () => new Set<string>(),
        onSome: ({ stores }) => stores,
      });
      const lost = children.find((child) => child.store !== store && !(linked.has(store) && linked.has(child.store)));
      if (lost !== undefined) {
        return yield* new InvalidJobOptionsError({
          message: `the job on ${lost.queue} is in the store ${lost.store} and its parent in ${store}, which no StoreLink links`,
        });
      }
    }
    return yield* Effect.forEach(children, (child) =>
      Effect.tap(child.prepare, (prepared) => {
        const message = child.store === store ? undefined : invalidRemoteChild(prepared);
        return message === undefined ? Effect.void : Effect.fail(new InvalidJobOptionsError({ message }));
      }),
    );
  });
}
