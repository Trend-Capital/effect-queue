import { Option, Schema } from 'effect';
import { DEFAULT_STORE, isStandInQueue, standInQueue, storeOfStandIns } from '../backend/link.util.ts';
import type { ChildRecord, NewFlow, NewFlowChild, NewJob } from '../backend/queue-backend.service.ts';
import type { PreparedFlow } from '../flow/prepared-flow.util.ts';
import { generateJobId } from '../job/job-id.util.ts';
import type { StoredJobOptions } from '../job/job.type.ts';

/** Postgres holds an id of up to about 2,700 bytes. */
const MAX_ID_BYTES = 2_000;
const DAY_MS = 24 * 60 * 60_000;

/**
 * A stand-in is of no use once its child has completed. One whose child failed is kept as long as a retry of the child can
 * still make good what the failure did to the parent.
 */
export const STAND_IN_OPTIONS: StoredJobOptions = {
  attempts: 1,
  backoff: { type: 'fixed', delay: 0 },
  removeOnComplete: true,
  removeOnFail: { age: 7 * DAY_MS },
  removeOnCancel: true,
  recordAttempts: 'none',
  keepLogs: 0,
};

/**
 * A reporter has to outlast every sender that may still be about to add it: `addFlows` finds it then, and does not add the
 * child again.
 */
export const REPORTER_OPTIONS: StoredJobOptions = {
  attempts: 1,
  backoff: { type: 'fixed', delay: 0 },
  removeOnComplete: { age: 10 * 60_000 },
  removeOnFail: { age: 7 * DAY_MS },
  removeOnCancel: { age: 10 * 60_000 },
  recordAttempts: 'none',
  keepLogs: 0,
};

/** Where a child of a flow really is. */
export type RemoteReference = { readonly store: string; readonly queue: string; readonly id: string };

/** The id tells one adding of a child from every other, also of a child with the same id. */
function standInId({ job, queue }: PreparedFlow): string {
  return `${generateJobId()}{${queue}}${job.id}`;
}

/** Says why a child cannot have a parent in another store, or undefined if it can. */
export function invalidRemoteChild({ job, queue }: PreparedFlow): string | undefined {
  return new TextEncoder().encode(queue + job.id).length > MAX_ID_BYTES
    ? `the queue and the id of a child in another store must be at most ${MAX_ID_BYTES} bytes together`
    : undefined;
}

/** What to add to `store` for a flow whose root is kept there: the children in other stores as their stand-ins. */
export function toNewFlow(store: string, { children, job, queue }: PreparedFlow): NewFlow {
  return { queue, job, children: toNewChildren(store, children) };
}

export function toNewChildren(store: string, children: ReadonlyArray<PreparedFlow>): ReadonlyArray<NewFlowChild> {
  return children.map((child) => {
    const childStore = child.store ?? DEFAULT_STORE;
    return childStore === store
      ? { ...toNewFlow(store, child), onFailure: child.onFailure }
      : { queue: standInQueue(childStore), job: standInJob(child), children: [], onFailure: child.onFailure };
  });
}

function standInJob(child: PreparedFlow): NewJob {
  return { id: standInId(child), data: JSON.stringify(child), options: STAND_IN_OPTIONS, priority: 0, delayMs: 0 };
}

/** The child that a parent's record is about: itself, or the one in another store that it stands for. */
export function childOf(store: string, { id, queue }: Pick<ChildRecord, 'id' | 'queue'>): RemoteReference {
  if (!isStandInQueue(queue)) {
    return { store, queue, id };
  }
  const from = id.indexOf('{');
  const to = id.indexOf('}', from);
  return { store: storeOfStandIns(queue), queue: id.slice(from + 1, to), id: id.slice(to + 1) };
}

/** What a reporter has to know. */
type Reporter = {
  /** The queue of its stand-in, which has the same id. */
  readonly to: string;
  /** It has no child, because this is why the child was not added. */
  readonly refused?: string | undefined;
};

/** What to add to the store of a child, for the child to be reported on. It is known there by the id of its stand-in. */
export function toReporter(
  { reporters, standIns, store }: { readonly reporters: string; readonly standIns: string; readonly store: string },
  id: string,
  child: PreparedFlow,
): NewFlow {
  return {
    queue: reporters,
    job: reporterJob(id, { to: standIns }, 0),
    // Whatever becomes of the child is to be reported.
    children: [{ ...toNewFlow(store, child), onFailure: 'ignore' }],
  };
}

/** Takes the place of the reporter of a child that is not to be added, so that nobody adds it later. */
export function toRefusal(
  { reporters, standIns }: { readonly reporters: string; readonly standIns: string },
  id: string,
  refused: string,
  delayMs: number,
): NewFlow {
  return { queue: reporters, job: reporterJob(id, { to: standIns, refused }, delayMs), children: [] };
}

function reporterJob(id: string, reporter: Reporter, delayMs: number): NewJob {
  return { id, data: JSON.stringify(reporter), options: REPORTER_OPTIONS, priority: 0, delayMs };
}

const decodeReporter = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.Struct({ to: Schema.String, refused: Schema.optional(Schema.String) })),
);

export function readReporter(data: string): Reporter {
  return decodeReporter(data);
}

export function readStandIn(data: string): PreparedFlow {
  return JSON.parse(data) as PreparedFlow;
}

const decodeCancelNote = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Struct({ cancel: Schema.String })));

/** Why the child of a stand-in is to be cancelled, or undefined if it is not. */
export function readCancelNote(progress: string | undefined): string | undefined {
  return progress === undefined ? undefined : Option.getOrUndefined(decodeCancelNote(progress))?.cancel;
}
