import { QueueMonitor } from 'effect-queue';
import type { LiveWorker, MinuteCounts, QueueOverview, QueueSelection } from 'effect-queue';
import type { QueueRuntime } from './queue-runtime.service.ts';

/**
 * `QueueMonitor` with promises: every queue in the store, also those that this app does not register. Without `queues` a
 * method reads all of them. `EffectQueueModule.forRoot` makes it injectable everywhere.
 */
export class MonitorService {
  constructor(private readonly runtime: QueueRuntime) {}

  /** The names of the queues in the store, sorted. */
  public async getQueues(): Promise<ReadonlyArray<string>> {
    return await this.runtime.run(QueueMonitor.queues);
  }

  /** The counts and settings of each queue, and how long its jobs wait. */
  public async getOverviews(selection?: QueueSelection): Promise<ReadonlyArray<QueueOverview>> {
    return await this.runtime.run(QueueMonitor.overviews(selection));
  }

  /** The workers that are alive, in every process. */
  public async getWorkers(selection?: QueueSelection): Promise<ReadonlyArray<LiveWorker>> {
    return await this.runtime.run(QueueMonitor.workers(selection));
  }

  /** The jobs of a queue that ended, by the minute. Undefined if it does not count them. */
  public async getMinuteCounts(
    queue: string,
    options?: Parameters<typeof QueueMonitor.minuteCounts>[1],
  ): Promise<MinuteCounts | undefined> {
    return await this.runtime.run(QueueMonitor.minuteCounts(queue, options));
  }

  /** Text for Prometheus, to send with the content type `QueueMonitor.PROMETHEUS_CONTENT_TYPE`. */
  public async prometheus(selection?: QueueSelection): Promise<string> {
    return await this.runtime.run(QueueMonitor.prometheus(selection));
  }
}
