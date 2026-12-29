import { QueueBackend, QueueBackendError, QueueStore } from '@trendcapital/effect-queue';
import { Duration, Effect } from 'effect';
import type { QueueLifecycle, WorkerHealth } from './queue-lifecycle.service.ts';
import type { QueueRuntime } from './queue-runtime.service.ts';

const DEFAULT_TIMEOUT: Duration.Input = '3 seconds';

export type StoreHealth = {
  /** `default`, or the name of the store. */
  readonly name: string;
  readonly isReachable: boolean;
  /** How long it took to answer. */
  readonly latencyMs: number;
  /** Why it is not reachable. */
  readonly error?: string | undefined;
};

export type QueueHealth = {
  /** Whether every store answers and every worker of this app runs. A paused worker does. */
  readonly isHealthy: boolean;
  readonly stores: ReadonlyArray<StoreHealth>;
  readonly workers: ReadonlyArray<WorkerHealth>;
};

/**
 * Says whether the queues of this app work: for `@nestjs/terminus`, or a route of your own. `EffectQueueModule` makes it
 * injectable everywhere.
 */
export class QueueHealthService {
  constructor(
    private readonly runtime: QueueRuntime,
    private readonly lifecycle: QueueLifecycle,
  ) {}

  /** Asks every store for the time, and every worker of this app what it does. It does not reject. */
  public async check({ timeout = DEFAULT_TIMEOUT }: { readonly timeout?: Duration.Input } = {}): Promise<QueueHealth> {
    const [stores, workers] = await Promise.all([
      Promise.all(this.runtime.stores.map(async (name) => await this.ping(name, timeout))),
      this.lifecycle.reportWorkers(),
    ]);
    const isRunning = ({ status }: WorkerHealth) => status === 'running' || status === 'paused';
    return {
      isHealthy: stores.length > 0 && stores.every(({ isReachable }) => isReachable) && workers.every(isRunning),
      stores,
      workers,
    };
  }

  private async ping(name: string, timeout: Duration.Input): Promise<StoreHealth> {
    const store: QueueStore.QueueStore<unknown> = name === 'default' ? QueueBackend : QueueStore.named(name);
    const startedAt = performance.now();
    const latencyMs = () => Math.round(performance.now() - startedAt);
    try {
      await this.runtime.run(
        Effect.flatMap(Effect.service(store), (backend) => backend.time('health')).pipe(
          Effect.timeoutOrElse({
            duration: timeout,
            orElse: () =>
              Effect.fail(
                new QueueBackendError({
                  message: `no answer within ${Duration.format(Duration.fromInputUnsafe(timeout))}`,
                }),
              ),
          }),
        ),
      );
      return { name, isReachable: true, latencyMs: latencyMs() };
    } catch (error) {
      return {
        name,
        isReachable: false,
        latencyMs: latencyMs(),
        error: error instanceof Error ? error.message : String(error),
      };
    }
  }
}
