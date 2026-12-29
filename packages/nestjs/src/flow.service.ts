import { JobFlow } from 'effect-queue';
import type { AddResult, FlowChild, JobQueueGroup } from 'effect-queue';
import type { AnyJobType } from './job-processor.type.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';

/** `JobFlow` with promises. `EffectQueueModule.forRoot` makes it injectable everywhere. */
export class FlowService {
  constructor(private readonly runtime: QueueRuntime) {}

  /** Adds every job of a flow made with `JobFlow.job(Work.producer(LeadProcess), ...)`, or none of them. */
  public async dispatch(flow: JobFlow.JobFlow): Promise<AddResult> {
    return await this.runtime.run(JobFlow.dispatch(flow));
  }

  /**
   * The children of a job on `parent` that are on the queue of `child`, with their results. A processor calls it with
   * its own job's id.
   */
  public async getChildren<T extends AnyJobType>(
    parent: { readonly name: string },
    parentId: string,
    child: JobQueueGroup<T>,
  ): Promise<
    ReadonlyArray<FlowChild<JobQueueGroup<T>['queue']['result']['Type'], JobQueueGroup<T>['queue']['error']['Type']>>
  > {
    return await this.runtime.run(JobFlow.getChildren(parent, parentId, child.queue));
  }
}
