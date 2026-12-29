import { QueueBackend, QueueMonitor } from '@trendcapital/effect-queue';
import type { LiveWorker, MinuteCounts, QueueOverview, QueueSelection, QueueStore } from '@trendcapital/effect-queue';
import { Effect } from 'effect';
import type { QueueRuntime } from './queue-runtime.service.ts';
import { storeNameOf } from './token.util.ts';

/**
 * `QueueMonitor` with promises: every queue in the store, also those that this app does not register. Without `queues` a
 * method reads all of them. `EffectQueueModule` makes it injectable everywhere.
 */
export class MonitorService {
  constructor(
    private readonly runtime: QueueRuntime,
    private readonly store?: QueueStore.QueueStore<unknown>,
  ) {}

  /** The same for another store than the default one. */
  public in(store: QueueStore.QueueStore<unknown>): MonitorService {
    return new MonitorService(this.runtime, store);
  }

  /** The names of the queues in the store, sorted. */
  public async getQueues(): Promise<ReadonlyArray<string>> {
    return await this.read(QueueMonitor.queues);
  }

  /** The counts and settings of each queue, and how long its jobs wait. */
  public async getOverviews(selection?: QueueSelection): Promise<ReadonlyArray<QueueOverview>> {
    return await this.read(QueueMonitor.overviews(selection));
  }

  /** The workers that are alive, in every process. */
  public async getWorkers(selection?: QueueSelection): Promise<ReadonlyArray<LiveWorker>> {
    return await this.read(QueueMonitor.workers(selection));
  }

  /** The jobs of a queue that ended, by the minute. Undefined if it does not count them. */
  public async getMinuteCounts(
    queue: string,
    options?: Parameters<typeof QueueMonitor.minuteCounts>[1],
  ): Promise<MinuteCounts | undefined> {
    return await this.read(QueueMonitor.minuteCounts(queue, options));
  }

  /** Text for Prometheus, to send with the content type `QueueMonitor.PROMETHEUS_CONTENT_TYPE`. */
  public async prometheus(selection?: QueueSelection): Promise<string> {
    return await this.read(QueueMonitor.prometheus(selection));
  }

  private async read<A, E>(effect: Effect.Effect<A, E, QueueBackend>): Promise<A> {
    this.runtime.requireStore(storeNameOf({ store: this.store }));
    return await this.runtime.run(
      this.store === undefined ? effect : Effect.provideServiceEffect(effect, QueueBackend, Effect.service(this.store)),
    );
  }
}
