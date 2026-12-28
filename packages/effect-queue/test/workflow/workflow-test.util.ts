import { Effect, Exit, Layer, Option, Scope } from 'effect';
import type { Duration } from 'effect';
import type { Workflow, WorkflowEngine } from 'effect/workflow';
import { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { NewJob, QueueBackendShape, StateWrite } from '../../src/backend/queue-backend.service.ts';
import type { JobCounts, JobState } from '../../src/job/job.type.ts';
import * as QueueWorkflowEngine from '../../src/workflow/queue-workflow.engine.ts';
import type { QueueWorkflowEngineOptions } from '../../src/workflow/queue-workflow.engine.ts';
import { clockJobId, EXECUTION_KEY, groupOf } from '../../src/workflow/workflow-state.util.ts';
import type { ExecutionRecord } from '../../src/workflow/workflow.type.ts';
import { eventually } from '../support/job-test.util.ts';

/** Engine options that keep idle waits and the stalled sweep short, so tests settle quickly. */
export const FAST_ENGINE: QueueWorkflowEngineOptions = {
  worker: { blockTimeout: '100 millis', stalledInterval: '100 millis' },
};

/**
 * One process of a workflow app: an engine named `name` on the backend in context, with `workflows` registered.
 * Each call builds its own engine, so two of them on one backend behave like two processes.
 */
export function engineLayer<R>(
  name: string,
  workflows: Layer.Layer<never, never, R | Engine> = Layer.empty,
  options: QueueWorkflowEngineOptions = {},
): EngineLayer<R> {
  return workflows.pipe(
    Layer.provideMerge(QueueWorkflowEngine.layer({ ...FAST_ENGINE, ...options, name })),
  ) as EngineLayer<R>;
}

type Engine = Layer.Success<ReturnType<typeof QueueWorkflowEngine.layer>>;
type EngineLayer<R> = Layer.Layer<Engine, never, QueueBackend | Exclude<R, Engine>>;

/** A process that can be stopped: its layer is built in a scope of its own, which `stop` closes. */
export function startProcess<E>(layer: Layer.Layer<WorkflowEngine.WorkflowEngine, E, QueueBackend>) {
  return Effect.gen(function* () {
    const scope = yield* Scope.make();
    const context = yield* Layer.buildWithScope(layer, scope);
    yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void));
    return {
      /** Runs `effect` as code of this process would, with its engine. */
      run: <A, E2, R>(effect: Effect.Effect<A, E2, R>) => Effect.provideContext(effect, context),
      stop: Scope.close(scope, Exit.void),
    };
  });
}

/** Polls an execution until it has a result with `tag`, and returns it. */
export function awaitResult<Success, Error, R>(
  poll: Effect.Effect<Option.Option<Workflow.Result<Success, Error>>, never, R>,
  tag: 'Complete' | 'Suspended',
  timeout: Duration.Input = '10 seconds',
) {
  return eventually(poll, (result) => Option.isSome(result) && result.value._tag === tag, timeout).pipe(
    Effect.map(Option.getOrThrow),
  );
}

export function countsOf(engineName: string): Effect.Effect<JobCounts, unknown, QueueBackend> {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getCounts(engineName));
}

/** The engine's record of an execution, as stored, or undefined when there is none. */
export function storedExecution(
  engineName: string,
  workflow: Workflow.Any,
  executionId: string,
): Effect.Effect<ExecutionRecord | undefined, unknown, QueueBackend> {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const [entry] = yield* backend.getState(engineName, groupOf(workflow._tag, executionId), [EXECUTION_KEY]);
    return entry === undefined ? undefined : (JSON.parse(entry.value) as ExecutionRecord);
  });
}

/** The stored value of one key of an execution's state group (`activity/<name>/<attempt>`, `deferred/<name>`, ...). */
export function storedValue(
  engineName: string,
  workflow: Workflow.Any,
  executionId: string,
  key: string,
): Effect.Effect<string | undefined, unknown, QueueBackend> {
  return Effect.map(
    Effect.flatMap(Effect.service(QueueBackend), (backend) =>
      backend.getState(engineName, groupOf(workflow._tag, executionId), [key]),
    ),
    ([entry]) => entry?.value,
  );
}

/** The id of the job that is the timer of an execution's sleep. It carries the id of the execution's record. */
export function clockJobIdOf(
  engineName: string,
  workflow: Workflow.Any,
  executionId: string,
  clockName: string,
): Effect.Effect<string, unknown, QueueBackend> {
  return Effect.map(storedExecution(engineName, workflow, executionId), (record) =>
    clockJobId(groupOf(workflow._tag, executionId), clockName, record?.id ?? ''),
  );
}

/** The ids of the engine's jobs in one state: `run/<generation>/<group>`, `clock/<group>/<name>/<record id>`, `expire/<group>/<record id>`. */
export function jobIdsOf(
  engineName: string,
  state: JobState,
): Effect.Effect<ReadonlyArray<string>, unknown, QueueBackend> {
  return Effect.map(
    Effect.flatMap(Effect.service(QueueBackend), (backend) =>
      backend.getJobs(engineName, state, { offset: 0, limit: 1_000 }),
    ),
    (jobs) => jobs.map((job) => job.id),
  );
}

export type StateWriteCall = {
  readonly queue: string;
  readonly group: string;
  readonly writes: ReadonlyArray<StateWrite>;
  readonly jobs: ReadonlyArray<NewJob>;
};

export type StateReadCall = {
  readonly queue: string;
  readonly group: string;
  readonly keys: ReadonlyArray<string>;
};

/**
 * Points where a test can step into what an engine does to the store. A hook that fails makes the call fail with
 * that error; a hook that waits holds the call. Hooks only see the calls of the engine they are given to.
 */
export type BackendHooks = {
  /** Before a state write reaches the store: fail it for a write that never happened, or wait to hold it back. */
  readonly beforePutState?: (call: StateWriteCall) => Effect.Effect<void, QueueBackendError>;
  /** After the store has applied a write: fail it for a write that happened and whose answer was lost. */
  readonly afterPutState?: (call: StateWriteCall, isWritten: boolean) => Effect.Effect<void, QueueBackendError>;
  readonly beforeGetState?: (call: StateReadCall) => Effect.Effect<void, QueueBackendError>;
  /** Before the read of everything an execution has stored, which starts a replay. */
  readonly beforeGetStateGroup?: (call: Omit<StateReadCall, 'keys'>) => Effect.Effect<void, QueueBackendError>;
  /** Before jobs are added outside a state write (timers). */
  readonly beforeAdd?: (queue: string, jobs: ReadonlyArray<NewJob>) => Effect.Effect<void, QueueBackendError>;
  /** Before held locks are renewed: fail it, or return every id as lost, to take a run's job away. */
  readonly beforeExtendLocks?: (queue: string) => Effect.Effect<void, QueueBackendError>;
  /** Before a job is completed. */
  readonly beforeComplete?: (queue: string, id: string) => Effect.Effect<void, QueueBackendError>;
};

/**
 * The backend in context with `hooks` around the calls an engine makes. Give it to one process with
 * `withBackend(layer, hooked)`; the test body and other processes keep the real backend.
 */
export function hookedBackend(hooks: BackendHooks): Effect.Effect<QueueBackendShape, never, QueueBackend> {
  // Asked again on every try of a call: the engine retries a failed call by running the same Effect once more.
  const run = (hook: () => Effect.Effect<void, QueueBackendError> | undefined) =>
    Effect.suspend(() => hook() ?? Effect.void);
  return Effect.map(Effect.service(QueueBackend), (backend) => ({
    ...backend,
    getState: (queue, group, keys) =>
      Effect.andThen(
        run(() => hooks.beforeGetState?.({ queue, group, keys })),
        backend.getState(queue, group, keys),
      ),
    getStateGroup: (queue, group) =>
      Effect.andThen(
        run(() => hooks.beforeGetStateGroup?.({ queue, group })),
        backend.getStateGroup(queue, group),
      ),
    putState: (queue, group, options) => {
      const call: StateWriteCall = { queue, group, writes: options.writes, jobs: options.jobs ?? [] };
      return run(() => hooks.beforePutState?.(call)).pipe(
        Effect.andThen(backend.putState(queue, group, options)),
        Effect.tap((isWritten) => run(() => hooks.afterPutState?.(call, isWritten))),
      );
    },
    add: (queue, jobs) =>
      Effect.andThen(
        run(() => hooks.beforeAdd?.(queue, jobs)),
        backend.add(queue, jobs),
      ),
    extendLocks: (queue, locks, lockMs) =>
      Effect.andThen(
        run(() => hooks.beforeExtendLocks?.(queue)),
        backend.extendLocks(queue, locks, lockMs),
      ),
    complete: (queue, options) =>
      Effect.andThen(
        run(() => hooks.beforeComplete?.(queue, options.id)),
        backend.complete(queue, options),
      ),
  }));
}

/** `layer` built on `backend` instead of the one in context. */
export function withBackend<A, E>(
  layer: Layer.Layer<A, E, QueueBackend>,
  backend: QueueBackendShape,
): Layer.Layer<A, E> {
  return Layer.provide(layer, Layer.succeed(QueueBackend, backend));
}

/** The execution record a state write stores, if it writes one. */
export function executionWritten(call: StateWriteCall): ExecutionRecord | undefined {
  const write = call.writes.find((candidate) => candidate.key === EXECUTION_KEY);
  return write === undefined ? undefined : (JSON.parse(write.value) as ExecutionRecord);
}

/** Whether a write stores the result of a run that suspended (and so ends the run's job). */
export function isSuspendedCommit(call: StateWriteCall): boolean {
  const record = executionWritten(call);
  return record?.run === undefined && tagOf(record?.result) === 'Suspended';
}

/** Whether a write stores an execution's final result. */
export function isCompleteCommit(call: StateWriteCall): boolean {
  return tagOf(executionWritten(call)?.result) === 'Complete';
}

function tagOf(result: unknown): unknown {
  return typeof result === 'object' && result !== null ? Reflect.get(result, '_tag') : undefined;
}

/** A failure of the store, for hooks. */
export function storeDown(message = 'the store is down'): QueueBackendError {
  return new QueueBackendError({ message });
}
