import { Effect } from 'effect';
import type { NewFlow, NewFlowChild } from '../backend/queue-backend.service.ts';
import { count } from '../job/job-metric.util.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import type { ChildFailurePolicy } from '../job/job.type.ts';
import { InvalidJobOptionsError } from '../queue/job-queue.definition.ts';
import type { PreparedJob } from '../queue/job-queue.definition.ts';

/** A flow whose payloads are encoded. It survives JSON, which is how a sandbox sends one to its worker. */
export type PreparedFlow = PreparedJob & {
  readonly onFailure: ChildFailurePolicy;
  readonly children: ReadonlyArray<PreparedFlow>;
};

export function toNewFlow({ children, job, queue }: PreparedFlow): NewFlow {
  return { queue, job, children: toNewChildren(children) };
}

export function toNewChildren(children: ReadonlyArray<PreparedFlow>): ReadonlyArray<NewFlowChild> {
  return children.map((child) => ({ ...toNewFlow(child), onFailure: child.onFailure }));
}

export function flowsIn(flows: ReadonlyArray<PreparedFlow>): ReadonlyArray<PreparedFlow> {
  return flows.flatMap((flow) => [flow, ...flowsIn(flow.children)]);
}

/** Says which id two of the jobs have, if any do. The stores count on there being none. */
export function repeatedId(flows: ReadonlyArray<PreparedFlow>): string | undefined {
  const seen = new Set<string>();
  for (const { job, queue } of flowsIn(flows)) {
    const key = JSON.stringify([queue, job.id]);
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

type FlowPlace = { readonly store: string; readonly outcome: { readonly name: string } };

/** Refuses a job in another store than the jobs it is to be added with, which could not be one step. */
export function checkStore(
  store: string,
  flows: ReadonlyArray<FlowPlace>,
): Effect.Effect<void, InvalidJobOptionsError> {
  const other = flows.find((flow) => flow.store !== store);
  return other === undefined
    ? Effect.void
    : Effect.fail(
        new InvalidJobOptionsError({
          message: `the job on ${other.outcome.name} is in the store ${other.store}, and the flow in ${store}`,
        }),
      );
}
