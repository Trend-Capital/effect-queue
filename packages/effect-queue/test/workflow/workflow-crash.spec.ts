import { describe, expect, it } from '@effect/vitest';
import { Cause, Effect, Equal, Exit, Latch, Layer, Option, References, Schema } from 'effect';
import type { Duration } from 'effect';
import { Activity, DurableClock, DurableDeferred, Workflow } from 'effect/workflow';
import type { WorkflowEngine } from 'effect/workflow';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { QueueBackendShape } from '../../src/backend/queue-backend.service.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import * as JobStep from '../../src/workflow/job-step.service.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { activityKey, isComplete } from '../../src/workflow/workflow-state.util.ts';
import { uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, eventually, FAST, NO_JOBS } from '../support/job-test.util.ts';
import {
  countsOf,
  engineLayer,
  startProcess,
  storeDown,
  storedExecution,
  storedValue,
  withBackend,
} from './workflow-test.util.ts';

/** The calls whose loss can matter. Claims and renewals come and go with time, so they cannot be counted. */
const COUNTED = [
  'add',
  'addFlow',
  'complete',
  'fail',
  'getChildren',
  'getState',
  'getStateGroup',
  'putState',
  'removeState',
  'retry',
] as const satisfies ReadonlyArray<keyof QueueBackendShape>;

const WAITED = [
  'claim',
  'extendLocks',
  'getCancelRequests',
  'getJob',
  'recoverStalled',
] as const satisfies ReadonlyArray<keyof QueueBackendShape>;

/**
 * What becomes of call number `at`:
 *
 * - `dies`: the store does what it asks for, and neither it nor any later call is answered;
 * - `is refused`: it fails before it happens, and so does the next one;
 * - `loses its answer`: it fails after it happened, and so does the next one.
 */
type Fate = 'dies' | 'is refused' | 'loses its answer';

/** The backend in context for a process whose store fails it at one call. */
function failingBackend(fate: Fate, at: number) {
  return Effect.gen(function* () {
    const real = yield* QueueBackend;
    const life = { calls: [] as Array<string>, isDead: fate === 'dies' && at === 0 };
    const isOver = yield* Latch.make(false);
    const alive = Effect.suspend(() => (life.isDead ? isOver.await : Effect.void));
    const guard = (name: string, isCounted: boolean) => {
      const call = Reflect.get(real, name) as (...args: ReadonlyArray<unknown>) => Effect.Effect<unknown, unknown>;
      return (...args: ReadonlyArray<unknown>) =>
        Effect.suspend(() => {
          if (life.isDead) {
            return Effect.andThen(isOver.await, call(...args));
          }
          if (isCounted) {
            life.calls.push(name);
            const since = life.calls.length - at;
            if (fate === 'dies') {
              life.isDead = since === 0;
            } else if (since === 0 || since === 1) {
              const failure = Effect.fail(storeDown(`the call ${fate}`));
              return fate === 'is refused' ? failure : Effect.andThen(call(...args), failure);
            }
          }
          return Effect.tap(call(...args), alive);
        });
    };
    const backend = {
      ...real,
      ...Object.fromEntries(COUNTED.map((name) => [name, guard(name, true)])),
      ...Object.fromEntries(WAITED.map((name) => [name, guard(name, false)])),
    } as QueueBackendShape;
    /** The case is over: what still waits goes on, so that the process can stop. */
    const bury = Effect.sync(() => {
      life.isDead = false;
      isOver.openUnsafe();
    });
    return { backend, life, bury };
  });
}

const DYING: QueueWorkflowEngineOptions = {
  worker: { blockTimeout: '50 millis', stalledInterval: '50 millis', lockDuration: '400 millis', shutdownTimeout: 0 },
};

const Order = Workflow.make('Order', {
  payload: { id: Schema.String },
  success: Schema.String,
  error: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Shipment = Workflow.make('Shipment', {
  payload: { id: Schema.String },
  success: Schema.String,
  idempotencyKey: ({ id }) => id,
});

const Approved = DurableDeferred.make('approved', { success: Schema.String });

function step(log: Array<string>, name: string) {
  return Activity.make({ name, success: Schema.String, execute: Effect.sync(() => (log.push(name), name)) });
}

function durableSleep(name: string, duration: Duration.Input) {
  return DurableClock.sleep({ name, duration, inMemoryThreshold: 0 });
}

type Scenario = {
  readonly title: string;
  readonly workflows: (
    log: Array<string>,
    queue: string,
  ) => Layer.Layer<never, never, WorkflowEngine.WorkflowEngine | JobStep.JobStepRunner>;
  /** What a client does to the execution once it waits. */
  readonly client: 'approve' | 'interrupt';
  readonly retention?: Duration.Input;
  readonly outcome: string;
  /** What has to run, each of them once, or twice for what the crash hit. */
  readonly steps: ReadonlyArray<string>;
  /** Each step with what undoes it. */
  readonly undo?: Readonly<Record<string, string>>;
};

const Work = (queue: string) =>
  JobQueue.define({ name: queue, payload: Schema.Struct({ id: Schema.String }), result: Schema.String });

const order: Omit<Scenario, 'title'> = {
  client: 'approve',
  outcome: 'success: grace label job',
  steps: ['reserve', 'left', 'right', 'label', 'ship'],
  workflows: (log, queue) =>
    Layer.mergeAll(
      Order.toLayer(({ id }) =>
        Effect.gen(function* () {
          yield* step(log, 'reserve');
          const done = yield* JobStep.run(Work(queue), { name: 'work', payload: { id } }).pipe(Effect.orDie);
          yield* Effect.all([step(log, 'left'), durableSleep('cool off', '20 millis'), step(log, 'right')], {
            concurrency: 'unbounded',
          });
          const by = yield* DurableDeferred.await(Approved);
          const label = yield* Shipment.execute({ id });
          yield* step(log, 'ship');
          return `${by} ${label} ${done}`;
        }),
      ),
      Shipment.toLayer(() =>
        Effect.gen(function* () {
          yield* durableSleep('pack', '20 millis');
          return yield* step(log, 'label');
        }),
      ),
    ),
};

/** Two steps with compensations, of which the first to run waits, and then `end`. */
const undone = (
  end: (id: string) => Effect.Effect<string, string, WorkflowEngine.WorkflowEngine | WorkflowEngine.WorkflowInstance>,
): Scenario['workflows'] => {
  return (log) =>
    Layer.mergeAll(
      Order.toLayer(({ id }) =>
        Effect.gen(function* () {
          yield* step(log, 'reserve').pipe(Workflow.withCompensation(() => Effect.asVoid(step(log, 'release'))));
          yield* step(log, 'charge').pipe(
            Workflow.withCompensation(() =>
              Effect.gen(function* () {
                yield* durableSleep('before refund', '20 millis');
                yield* step(log, 'refund');
              }),
            ),
          );
          return yield* end(id);
        }),
      ),
      Shipment.toLayer(() => DurableDeferred.await(Approved)),
    );
};

const UNDO = { reserve: 'release', charge: 'refund' };

const SCENARIOS: ReadonlyArray<Scenario> = [
  { ...order, title: 'an order with every kind of step' },
  // Shorter than it takes another process to notice the crash.
  { ...order, title: 'an order that is forgotten as soon as it is over', outcome: 'forgotten', retention: 1 },
  {
    title: 'an order that fails and compensates',
    client: 'approve',
    outcome: 'failure: out of stock',
    steps: ['reserve', 'charge', 'refund', 'release'],
    undo: UNDO,
    workflows: undone(() => Effect.flatMap(DurableDeferred.await(Approved), () => Effect.fail('out of stock'))),
  },
  {
    title: 'an order that is interrupted while it waits for a child, and compensates',
    client: 'interrupt',
    outcome: 'interrupted',
    steps: ['reserve', 'charge', 'refund', 'release'],
    undo: UNDO,
    workflows: undone((id) => Shipment.execute({ id })),
  },
];

function outcomeOf(exit: Exit.Exit<string, unknown>): string {
  if (Exit.isSuccess(exit)) {
    return `success: ${exit.value}`;
  }
  return Cause.hasInterruptsOnly(exit.cause) ? 'interrupted' : `failure: ${String(Cause.squash(exit.cause))}`;
}

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`a process whose store fails it at any one call, on ${backendName}`, () => {
    /**
     * Runs a scenario in a process whose store fails it at call number `at`. If that kills it, another process takes over.
     * Returns the calls that the first made, and what is wrong with the end.
     */
    function check(scenario: Scenario, fate: Fate, at: number) {
      const { client: what, outcome, retention, steps, undo = {}, workflows: make } = scenario;
      return Effect.gen(function* () {
        const engine = uniqueQueueName('crash');
        const log: Array<string> = [];
        const workflows = make(log, `${engine}-work`);
        const { backend, bury, life } = yield* failingBackend(fate, at);
        const client = yield* startProcess(engineLayer(engine));
        yield* JobWorker.run(Work(`${engine}-work`), () => Effect.succeed('job'), FAST).pipe(Effect.forkScoped);
        yield* startProcess(withBackend(engineLayer(engine, workflows, { ...DYING, retention }), backend));
        yield* Effect.addFinalizer(() => bury);

        const executionId = yield* client.run(Order.execute({ id: 'a' }, { discard: true }));
        const childId = yield* client.run(Shipment.executionId({ id: 'a' }));
        const orDead = <E, R>(state: Effect.Effect<boolean, E, R>) =>
          eventually(
            Effect.map(state, (isReached) => isReached || life.isDead),
            (isOver) => isOver,
            '10 seconds',
          );
        const outcomeNow = Effect.gen(function* () {
          if ((yield* storedExecution(engine, Order, executionId)) === undefined) {
            return 'forgotten';
          }
          const result = yield* client.run(Order.poll(executionId));
          return Option.isSome(result)
            ? result.value._tag === 'Complete'
              ? outcomeOf(result.value.exit)
              : 'suspended'
            : 'running';
        });
        yield* orDead(Effect.map(outcomeNow, (now) => now === 'suspended'));
        if (what === 'interrupt') {
          yield* client.run(Order.interrupt(executionId));
        } else {
          const token = DurableDeferred.tokenFromExecutionId(Approved, { workflow: Order, executionId });
          yield* client.run(DurableDeferred.succeed(Approved, { token, value: 'grace' }));
        }
        const isOver = Effect.map(outcomeNow, (now) => now !== 'suspended' && now !== 'running');
        yield* orDead(isOver);

        // Always, because the first process may die only after its workflow is over.
        if (fate === 'dies') {
          yield* startProcess(engineLayer(engine, workflows, { ...DYING, retention }));
        }
        yield* eventually(isOver, (over) => over, '10 seconds').pipe(Effect.ignore);
        const counts = yield* eventually(countsOf(engine), (now) => Equal.equals(now, NO_JOBS), '5 seconds').pipe(
          Effect.orElseSucceed(() => undefined),
        );
        const child = yield* storedExecution(engine, Shipment, childId);
        const now = yield* outcomeNow;
        const stored = Object.keys(undo).length === 0 ? steps : yield* storedSteps(engine, executionId, steps);
        const isUndone = (name: string) => log.includes(undo[name] ?? name) === stored.includes(name);
        const problems = [
          ...(now === outcome ? [] : [`it is ${now}`]),
          ...(what === 'interrupt' ? [] : steps.filter((name) => !log.includes(name)).map((name) => `no ${name}`)),
          ...Object.keys(undo)
            .filter((name) => !isUndone(name))
            .map((name) => `${name} without ${undo[name]}, or the other way round`),
          // Concurrent steps can both be cut short.
          ...(log.length <= new Set(log).size + 2 ? [] : [`ran ${log.join(', ')}`]),
          ...(counts === undefined ? [`jobs left: ${JSON.stringify(yield* countsOf(engine))}`] : []),
          ...(child === undefined || isComplete(child.result) ? [] : ['the child goes on']),
          ...(retention === undefined || child === undefined ? [] : ['the child is still there']),
        ];
        return { fate, at, calls: life.calls, problems };
      }).pipe(Effect.scoped, Effect.provide(backendLayer));
    }

    /** The activities of the execution whose result is stored: those that count as done. */
    const storedSteps = (engine: string, executionId: string, steps: ReadonlyArray<string>) =>
      Effect.map(
        Effect.forEach(steps, (name) =>
          Effect.map(storedValue(engine, Order, executionId, activityKey(name, 1)), (value) =>
            value === undefined ? [] : [name],
          ),
        ),
        (found) => found.flat(),
      );

    for (const scenario of SCENARIOS) {
      it.live(
        `completes ${scenario.title}, here or in the next process`,
        () =>
          Effect.gen(function* () {
            const whole = yield* check(scenario, 'dies', Infinity);
            expect(whole.problems).toEqual([]);
            // What the engine does about a failed call is the same on every store.
            const fates: ReadonlyArray<Fate> =
              backendName === 'memory' ? ['dies', 'is refused', 'loses its answer'] : ['dies'];
            const cases = fates.flatMap((fate) =>
              Array.from({ length: whole.calls.length + 1 }, (_, at) => [fate, at] as const),
            );
            // Each case has connections of its own, and Postgres takes 100 from all the tests that run at once.
            const concurrency = backendName === 'postgres' ? 4 : 12;
            const runs = yield* Effect.forEach(cases, ([fate, at]) => check(scenario, fate, at), { concurrency });
            expect(
              runs
                .filter(({ problems }) => problems.length > 0)
                .map(
                  ({ at, calls, fate, problems }) => `call ${at} (${calls[at - 1]}) ${fate}: ${problems.join('; ')}`,
                ),
            ).toEqual([]);
          }).pipe(Effect.provideService(References.MinimumLogLevel, 'None')),
        120_000,
      );
    }
  });
}
