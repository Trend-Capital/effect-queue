import { JobFlow } from '@trendcapital/effect-queue';
import type {
  AddResult,
  DetachResult,
  FlowChild,
  FlowChildPage,
  FlowChildPageOptions,
  FlowTree,
  FlowTreeOptions,
  JobQueueGroup,
  RunChildrenMode,
  RunChildrenOptions,
  RunChildrenOutput,
  StoreLink,
} from '@trendcapital/effect-queue';
import { Option } from 'effect';
import type { Effect } from 'effect';
import type { AnyJobType, ProcessorJob } from './job-processor.type.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { storeNameOf } from './token.util.ts';
import type { QueueReference } from './token.util.ts';

/** A flow in any store, or over several: `EffectQueueModule.link` is what that takes. */
type AnyFlow = JobFlow.JobFlow<StoreLink, unknown, unknown, unknown, unknown>;

/** What a processor is given, or as much of it as children need. */
type RunningJob = Pick<ProcessorJob<AnyJobType>, 'id' | 'queue' | 'record' | 'store'>;

/** A group in any store. */
type GroupOf<T extends AnyJobType> = JobQueueGroup<T, never, never, unknown>;

/** `JobFlow` with promises. `EffectQueueModule` makes it injectable everywhere. */
export class FlowService {
  constructor(private readonly runtime: QueueRuntime) {}

  /** Adds every job of a flow made with `JobFlow.job(Work.producer(LeadProcess), ...)`, or none of them. */
  public async dispatch(flow: AnyFlow): Promise<AddResult> {
    this.runtime.requireStore(flow.store);
    return await this.runtime.run(JobFlow.dispatch(flow));
  }

  /** Adds many flows, all of them or none. */
  public async dispatchMany(flows: ReadonlyArray<AnyFlow>): Promise<ReadonlyArray<AddResult>> {
    for (const { store } of flows) {
      this.runtime.requireStore(store);
    }
    return await this.runtime.run(JobFlow.dispatchMany(flows));
  }

  /**
   * Adds children to the job that a processor runs for, waits until they are done, and resolves to their results. It
   * waits by ending the run: the first time it rejects with `WaitForChildrenError`, which the processor must not catch.
   * Once the children are done the job is processed again from the start, and the call with the same `key` resolves. So
   * what comes before it has to be safe to repeat. See `JobFlow.runChildren`.
   */
  public async runChildren<
    const Children extends ReadonlyArray<AnyFlow>,
    const Mode extends RunChildrenMode = 'results',
  >(
    job: RunningJob,
    key: string,
    children: Children,
    options?: RunChildrenOptions<Mode>,
  ): Promise<RunChildrenOutput<Children, Mode>> {
    // Such children need no services, which TypeScript cannot see through the mode.
    // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion
    const run = JobFlow.runChildren(job, key, children, options) as Effect.Effect<
      RunChildrenOutput<Children, Mode>,
      unknown,
      unknown
    >;
    return await this.runtime.run(run);
  }

  /** Waits, in the way of `runChildren`, until no child of the processor's job is pending. */
  public async waitForChildren(job: RunningJob, key: string): Promise<void> {
    await this.runtime.run(JobFlow.waitForChildren(job, key));
  }

  /**
   * The children of a job on `parent` that are on the queue of `child`, with their results. A processor calls it with
   * its own job's id. The result of a child is `{ name, result }`, with the name of its job type.
   */
  public async getChildren<T extends AnyJobType>(
    parent: QueueReference,
    parentId: string,
    child: GroupOf<T>,
  ): Promise<
    ReadonlyArray<FlowChild<JobQueueGroup<T>['queue']['result']['Type'], JobQueueGroup<T>['queue']['error']['Type']>>
  > {
    this.runtime.requireStore(storeNameOf(parent));
    return await this.runtime.run(JobFlow.getChildren(parent, parentId, child.queue));
  }

  /** A page of `getChildren`, with the number of children in each state. Go on with `next` until it is undefined. */
  public async getChildrenPage<T extends AnyJobType>(
    parent: QueueReference,
    parentId: string,
    child: GroupOf<T>,
    options?: FlowChildPageOptions,
  ): Promise<FlowChildPage<JobQueueGroup<T>['queue']['result']['Type'], JobQueueGroup<T>['queue']['error']['Type']>> {
    this.runtime.requireStore(storeNameOf(parent));
    return await this.runtime.run(JobFlow.getChildrenPage(parent, parentId, child.queue, options));
  }

  /** A job with those below it, as they are stored, or undefined if it does not exist. */
  public async getFlow(queue: QueueReference, id: string, options?: FlowTreeOptions): Promise<FlowTree | undefined> {
    this.runtime.requireStore(storeNameOf(queue));
    return Option.getOrUndefined(await this.runtime.run(JobFlow.getFlow(queue, id, options)));
  }

  /** Makes a job independent of its parent, which forgets it. */
  public async detach(queue: QueueReference, id: string): Promise<DetachResult> {
    this.runtime.requireStore(storeNameOf(queue));
    return await this.runtime.run(JobFlow.detach(queue, id));
  }

  /** Removes the children of a job that no worker has started, and resolves to how many there were. */
  public async removeUnprocessedChildren(parent: QueueReference, parentId: string): Promise<number> {
    this.runtime.requireStore(storeNameOf(parent));
    return await this.runtime.run(JobFlow.removeUnprocessedChildren(parent, parentId));
  }
}
