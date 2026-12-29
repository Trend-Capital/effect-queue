import { Effect } from 'effect';
import type { Any as AnyJobType } from '../job/job-type.definition.ts';
import { envelopeName } from '../queue/job-envelope.util.ts';
import type { JobQueueGroup } from '../queue/job-queue.definition.ts';
import type {
  GroupHandler,
  GroupHandlers,
  GroupJobContext,
  HandlerServices,
  JobContext,
  JobHandler,
  JobNaming,
  JobWorkerOptions,
} from './job-worker.type.ts';

type Envelope<T extends AnyJobType> = JobQueueGroup<T>['queue']['payload']['Type'];
type ResultEnvelope<T extends AnyJobType> = JobQueueGroup<T>['queue']['result']['Type'];

/** How the jobs of a group are told apart. */
export function namingOf<T extends AnyJobType, Store>(
  group: JobQueueGroup<T, never, never, Store>,
): JobNaming<Envelope<T>> {
  const names = new Set<string>(group.jobs.map((type) => type.name));
  return {
    nameOf: (payload) => payload.name,
    storedNameOf: envelopeName,
    isKnown: (name) => names.has(name),
    toError: (name, error) => ({ name, error }),
  };
}

/** The job as its type has it, out of the group's envelope. */
export function toGroupContext<T extends AnyJobType, Store>(
  job: JobContext<Envelope<T>, Store>,
): GroupJobContext<T, Store> {
  return { ...job, name: job.payload.name, payload: job.payload.payload };
}

/**
 * One handler and backoff for a group's queue, out of those of its job types. Throws a RangeError if `handlers` does not
 * have exactly one per type.
 */
export function dispatchByName<T extends AnyJobType, Handlers extends GroupHandlers<T, Store>, Store>(
  group: JobQueueGroup<T, never, never, Store>,
  handlers: Handlers,
): {
  readonly handler: JobHandler<Envelope<T>, ResultEnvelope<T>, unknown, HandlerServices<Handlers>, Store>;
  readonly backoff: NonNullable<JobWorkerOptions<Envelope<T>>['backoff']>;
} {
  type Services = HandlerServices<Handlers>;
  const byName = new Map(
    Object.entries(handlers) as ReadonlyArray<[string, GroupHandler<T, unknown, Services, Store>]>,
  );
  const names = new Set<string>(group.jobs.map((type) => type.name));
  const problems = [
    ...[...names].filter((name) => !byName.has(name)).map((name) => `no handler for ${name}`),
    ...[...byName.keys()].filter((name) => !names.has(name)).map((name) => `${name} is not one of its job types`),
  ];
  if (problems.length > 0) {
    throw new RangeError(`JobWorker for the group ${group.name}: ${problems.join(', ')}`);
  }
  return {
    handler: (job): Effect.Effect<ResultEnvelope<T>, unknown, Services> => {
      const { name } = job.payload;
      const entry = byName.get(name);
      return entry === undefined
        ? Effect.die(new Error(`no handler for ${name}`))
        : Effect.map(entry.handler(toGroupContext(job)), (result) => ({ name, result }) as ResultEnvelope<T>);
    },
    backoff: (job, error) => byName.get(job.payload.name)?.backoff?.(toGroupContext(job), error),
  };
}
