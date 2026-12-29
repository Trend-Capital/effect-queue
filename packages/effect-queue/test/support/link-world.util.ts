import { Context, Effect, Layer, Schema } from 'effect';
import type { Scope } from 'effect';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import { JobFlow, JobQueue, JobWorker, QueueStore, StoreLink } from '../../src/index.ts';
import type { AnyJobFlow } from '../../src/index.ts';
import { LINK_TIMING } from '../../src/link/internal.link.ts';
import { uniqueQueueName } from './effect-test.util.ts';
import { FAST } from './job-test.util.ts';
import { ownStore } from './link-test.util.ts';
import type { StoreKind } from './link-test.util.ts';

/** Every number is short, so that what waits for one of them does not take the test long. */
export const TIMING = {
  ...LINK_TIMING,
  lockMs: 150,
  sweepMs: 40,
  blockMs: 400,
  answerMs: 2_000,
  sendMs: 300,
  recheckMs: 100,
  maxRecheckMs: 200,
  pauseMs: 5,
  maxPauseMs: 40,
};

const DEFAULTS = { attempts: 1, removeOnComplete: false, removeOnFail: false } as const;

/** An application with two stores, in which only the queues of its own name are linked. */
export function makeWorld(parents: QueueBackendShape, children: QueueBackendShape) {
  const store = QueueStore.named(`c${crypto.randomUUID()}`);
  const name = QueueStore.nameOf(store);
  const base = { payload: Schema.String, result: Schema.String, defaults: DEFAULTS };
  const orders = JobQueue.define({ ...base, name: uniqueQueueName('order') });
  const parts = JobQueue.define({ ...base, name: uniqueQueueName('part'), store });
  /** How often the handler of each job was called. */
  const runs: Record<string, number> = {};
  const services = Context.make(QueueBackend, parents).pipe(Context.add(store, children));
  return {
    stores: new Map([
      ['default', parents],
      [name, children],
    ]),
    store,
    name,
    orders,
    parts,
    runs,
    services,
  };
}

export type World = ReturnType<typeof makeWorld>;
export type Services = QueueBackend | StoreLink | World['store']['Identifier'] | Scope.Scope;

export const idOf = (id: string) => ({ options: { jobId: id } });

/** Runs the jobs of both queues, and counts how often. What `fail` returns is what a job fails with. */
export function work({ orders, parts, runs }: World, fail: (id: string) => string | undefined = () => undefined) {
  const handler = (job: { readonly id: string }) =>
    Effect.suspend(() => {
      runs[job.id] = (runs[job.id] ?? 0) + 1;
      const failure = fail(job.id);
      return failure === undefined ? Effect.succeed(`did ${job.id}`) : Effect.fail(new Error(failure));
    });
  return Effect.all([
    Effect.forkScoped(JobWorker.run(orders, handler, FAST)),
    Effect.forkScoped(JobWorker.run(parts, handler, FAST)),
  ]);
}

/** Dispatches the order `o` with these children. */
export const dispatchOrder = ({ orders }: World, children: ReadonlyArray<AnyJobFlow>) =>
  JobFlow.dispatch(JobFlow.job(orders, 'order', { ...idOf('o'), children })) as Effect.Effect<
    unknown,
    unknown,
    Services
  >;

/** Gives `effect` what the application has: its stores, and what lets it dispatch over both. */
export function inWorld<A, E>(
  { services, stores }: World,
  effect: Effect.Effect<A, E, Services>,
): Effect.Effect<A, E, Scope.Scope> {
  return effect.pipe(
    Effect.provide(Layer.succeed(StoreLink, { stores: new Set(stores.keys()), backends: stores })),
    Effect.provideContext(services as Context.Context<QueueBackend>),
  ) as Effect.Effect<A, E, Scope.Scope>;
}

/** The stores of a test, that of the parents first. */
export const buildStores = ([parents, children]: readonly [StoreKind, StoreKind]) =>
  Effect.gen(function* () {
    const first = Context.get(yield* Layer.build(ownStore(parents)), QueueBackend);
    const second = Context.get(yield* Layer.build(ownStore(children)), QueueBackend);
    return [first, second] as const;
  });
