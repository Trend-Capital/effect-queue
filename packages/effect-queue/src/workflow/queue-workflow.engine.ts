import {
  Cause,
  Context,
  Deferred,
  Duration,
  Effect,
  Exit,
  Fiber,
  Formatter,
  Layer,
  Option,
  Schedule,
  Schema,
  Scope,
  Stream,
} from 'effect';
import { Workflow, WorkflowEngine } from 'effect/workflow';
import { QueueBackend } from '../backend/queue-backend.service.ts';
import type { NewJob, QueueBackendError, StateEntry, StateWrite } from '../backend/queue-backend.service.ts';
import { generateJobId } from '../job/job-id.util.ts';
import { count } from '../job/job-metric.util.ts';
import { toMillis } from '../job/job-options.util.ts';
import { RetryLaterError } from '../job/job.error.ts';
import { jobsDispatched } from '../job/job.metric.ts';
import { QueueEventType } from '../job/job.type.ts';
import { currentTraceContext } from '../job/trace-context.util.ts';
import * as JobQueue from '../queue/job-queue.definition.ts';
import * as JobWorker from '../worker/job.worker.ts';
import type { JobContext, JobWorkerOptions } from '../worker/job.worker.ts';
import { JobStepError } from './job-step.error.ts';
import { JobStepRunner } from './job-step.service.ts';
import {
  activityKey,
  CHILD_STARTED,
  childKeyOf,
  clockJobId,
  deferredKey,
  EXECUTION_KEY,
  executionOf,
  expireJobId,
  groupOf,
  groupOfRunJob,
  incarnationId,
  invalidName,
  isComplete,
  isUnwakeable,
  MAX_GROUP_LENGTH,
  MAX_NAME_LENGTH,
  mergeWake,
  PAYLOAD_KEY,
  runJobId,
  startedAtOf,
  statusOf,
  stepJobId,
} from './workflow-state.util.ts';
import { InterruptMode, WakeMode } from './workflow.type.ts';
import type { ExecutionRecord, ExecutionRef, ExecutionSummary } from './workflow.type.ts';

const DEFAULT_NAME = 'workflow';
const DEFAULT_CONCURRENCY = 100;
const DEFAULT_DEFECT_ATTEMPTS = 3;
const UNREGISTERED_DELAY = Duration.seconds(1);
const EVENT_RETRY_DELAY = Duration.seconds(1);
/** How old may be what a run knows of its execution's record for the next step to begin on it. */
const SEEN_FOR_MS = 50;

/** How often a busy run looks in the store for a deferred it waits on. */
const PREEMPT_INTERVAL = Duration.millis(250);
/**
 * How a caller waiting for a run looks at the store without being told that the run ended: soon at first, then less and
 * less often. Postgres reads its events by polling, and later still while a long transaction is open on the server.
 * This way a caller waits no more than about half as long again as the run took, on any store, for a few reads.
 */
const SETTLE_RECHECK = { firstMs: 10, growth: 1.5, maxMs: 5_000 } as const;
const PARENT_WAKE_CONCURRENCY = 10;
const LIST_PAGE_SIZE = 100;

/** How an unsafe interrupt looks whether a replay still gets on, and after how many looks without progress it does not. */
const REPLAY_CHECK = { intervalMs: 25, maxIdle: 10 } as const;

/** How long the engine keeps trying to reach the store from inside a run, where giving up would fail the workflow. */
const STORE_RETRY = Schedule.min([Schedule.exponential('200 millis', 1.5), Schedule.spaced('30 seconds')]);
/** The same for the read a run makes as it exits, where a long wait would hold up a shutdown. */
const EXIT_RETRY = Schedule.min([Schedule.exponential('200 millis', 1.5), Schedule.spaced('1 second')]);
const ABANDONED_CHECK = Duration.millis(100);

const WorkflowJob = Schema.Union([
  Schema.TaggedStruct('Run', {
    workflowName: Schema.String,
    executionId: Schema.String,
    generation: Schema.Finite,
  }),
  Schema.TaggedStruct('Clock', {
    workflowName: Schema.String,
    executionId: Schema.String,
    deferredName: Schema.String,
    /** The `id` of the execution record the timer was set for. */
    incarnation: Schema.String,
  }),
  /** The parent of a step's job, so it runs once that has finished. */
  Schema.TaggedStruct('Step', {
    workflowName: Schema.String,
    executionId: Schema.String,
    deferredName: Schema.String,
    incarnation: Schema.String,
    /** The queue of the step's job. Optional only for jobs stored before it existed. */
    jobQueue: Schema.optionalKey(Schema.String),
  }),
  Schema.TaggedStruct('Expire', {
    workflowName: Schema.String,
    executionId: Schema.String,
    /** The `id` of the execution record to remove. Optional only for jobs stored before it existed. */
    incarnation: Schema.optionalKey(Schema.String),
  }),
]);
type WorkflowJob = typeof WorkflowJob.Type;

const AnyOrVoid = Schema.Union([Schema.Undefined, Schema.Any]);
/**
 * An activity's exit reaches the engine with its success and error already encoded by the activity's schemas, and
 * its defects as thrown. This makes it text.
 */
const ActivityExitJson = Schema.fromJsonString(
  Schema.toCodecJson(Schema.Exit(Schema.Any, Schema.Any, Schema.Defect())),
);
/** A deferred's exit arrives with its defects encoded as well, so nothing in it is touched. */
const DeferredExitJson = Schema.fromJsonString(Schema.toCodecJson(Schema.Exit(Schema.Any, Schema.Any, Schema.Any)));
/** The same for the deferred of a job step, whose types are known. */
const StepExitJson = Schema.fromJsonString(Schema.toCodecJson(Schema.Exit(Schema.String, JobStepError, Schema.Any)));
/** Why a step fails whose job is no longer tied to the workflow. */
const DETACHED_REASON = 'the job was detached from the workflow';
type ExitCodec = typeof ActivityExitJson | typeof DeferredExitJson;
/** For a result the workflow's own schemas cannot produce: a run that died for good. */
const DefectResult = Schema.toCodecJson(Workflow.Result({ success: AnyOrVoid, error: AnyOrVoid }));

export type QueueWorkflowEngineOptions = {
  /**
   * Names the queue that carries the engine's runs and timers, and that its state is kept under. Engines with the
   * same name on the same backend are one engine: any of them can run or wait for any execution. Defaults to
   * `workflow`.
   */
  readonly name?: string | undefined;
  /** Workflow runs in progress at once in this process. A suspended execution holds no slot. Defaults to 100. */
  readonly concurrency?: number | undefined;
  /**
   * How long an execution's state is kept after it completes. Until then, executing the same payload again returns
   * the stored result; after, it starts over. Kept forever by default.
   */
  readonly retention?: Duration.Input | undefined;
  /**
   * How many times a run that dies is tried before the execution completes with the defect. Only a workflow with
   * `Workflow.CaptureDefects` off, or one whose result cannot be encoded, dies; a failed workflow is a result.
   * Defaults to 3.
   */
  readonly defectAttempts?: number | undefined;
  /** Options of the `JobWorker` that performs the runs. `maxStalledCount` defaults to no limit. */
  readonly worker?:
    | Pick<
        JobWorkerOptions,
        | 'lockDuration'
        | 'lockRenewInterval'
        | 'stalledInterval'
        | 'heartbeatInterval'
        | 'maxStalledCount'
        | 'blockTimeout'
        | 'shutdownTimeout'
      >
    | undefined;
};

type Execute = (
  payload: object,
  executionId: string,
) => Effect.Effect<unknown, unknown, WorkflowEngine.WorkflowInstance | WorkflowEngine.WorkflowEngine>;

type Registration = {
  readonly workflow: Workflow.Any;
  readonly execute: Execute;
  /** The services the workflow was registered with, which its schemas may need. */
  readonly context: Context.Context<never>;
};

/** The scope of a workflow or activity run, which can be told that the run does not count. */
type RunScope = {
  readonly scope: Scope.Closeable;
  /** Closing the scope releases what the run holds, and skips its workflow finalizers and compensations. */
  isAbandoned: boolean;
};

type LocalRun = {
  readonly instance: WorkflowEngine.WorkflowInstance['Service'];
  /** What the execution's record has as `run` while this one counts. */
  readonly token: string;
  /** The `id` of the execution's record. */
  readonly incarnation: string;
  /** Holds the scope of `instance`. */
  readonly runScope: RunScope;
  /** Interrupts the run's body for a deferred. One per run: Effect's keeps runs by execution id, whatever the workflow. */
  readonly deferredState: WorkflowEngine.DeferredState;
  /** Set once the run's fiber exists; the run is known here before its body starts. */
  fiber: Fiber.Fiber<unknown, unknown> | undefined;
  /** Deferred names the run's activities wait on. They do not interrupt the run, but they must wake it. */
  readonly activityAwaits: Map<string, number>;
  /** Deferred names the run looked for and did not find. One of them completing elsewhere must cut the run short. */
  readonly pending: Set<string>;
  /** Keys of the results that the body looked for and did not find. */
  readonly missing: Set<string>;
  /** `ExecutionRecord.withheld`: keys that the body must not find, whatever is stored under them by now. */
  readonly withheld: ReadonlySet<string>;
  /** The workflow's body is over. All that can still run is what its finalizers and compensations do. */
  isClosing: boolean;
  /** A finalizer or compensation looked for something it has to wait for. */
  isWaitingToClose: boolean;
  /**
   * What the execution had stored when the run began, read in one call, so that a replay does not ask the store for
   * each step it repeats. A step's result never changes, so one found here is right; one that is not may have been
   * stored since, and is looked for in the store.
   */
  readonly history: ReadonlyMap<string, StateEntry>;
  /** Keys of the results that the run has stored itself since. */
  readonly stored: Set<string>;
  /** The execution's record as the store had it a moment ago. See `takeSeen`. */
  seen: SeenExecution | undefined;
  /** Keys of `history` with a result that the run has not come to yet. */
  readonly unread: Set<string>;
  /** An unsafe interrupt came once the body was over. The run finishes what it is doing, and ends as interrupted. */
  isStoppedLate: boolean;
};

type SeenExecution = { readonly value: string; readonly at: number };

/** A job performing an execution's runs in this process. */
type LocalJob = {
  /** The run in progress, if one is. */
  run: LocalRun | undefined;
  /** An unsafe interrupt arrived: a run this job starts regardless is stopped at once. */
  isStopRequested: boolean;
};

type StoredExecution = {
  readonly record: ExecutionRecord;
  readonly version: number;
};

/** What a transaction on an execution decides after reading it. */
type Change<A> = {
  readonly result: A;
  /** The execution record to write, if it changes. It is only written if nobody wrote it since it was read. */
  readonly record?: ExecutionRecord | undefined;
  readonly writes?: ReadonlyArray<StateWrite> | undefined;
  readonly jobs?: ReadonlyArray<NewJob> | undefined;
};

type Begun =
  | { readonly _tag: 'Skip' }
  | { readonly _tag: 'Complete'; readonly record: ExecutionRecord }
  | { readonly _tag: 'Run'; readonly payload: string; readonly record: ExecutionRecord; readonly isReplay: boolean };

type Finished =
  | { readonly _tag: 'Superseded' | 'Done' }
  | { readonly _tag: 'Rerun' | 'Complete'; readonly record: ExecutionRecord };

/**
 * Effect's `WorkflowEngine` on a `QueueBackend`: durable, Temporal-style workflows with nothing to run but the
 * queue's own Redis or Postgres. Workflows are written with `effect/workflow` (`Workflow`, `Activity`,
 * `DurableClock`, `DurableDeferred`) and do not know which engine runs them.
 *
 * - An execution's state (payload, activity results, deferred results, latest result) lives in the backend's state
 *   store, and every change that needs a run is written together with the job that performs it.
 * - A run is a job. A process that stops mid-run releases it, and one that crashes loses its lock; either way
 *   another process replays the execution, and activities that already finished return their stored result.
 * - A suspended execution holds no worker: its run ends, and a timer, a completed deferred, a finished child, a
 *   resume or an interrupt adds the job for the next one.
 * - Any process with the engine can start, poll, resume, interrupt or wait for an execution. Runs are only claimed
 *   by processes that have registered workflows, so every process that registers workflows under one `name` should
 *   register the same ones. A run claimed where its workflow is missing is put back and tried again a second later.
 *
 * Throws a RangeError for invalid options.
 */
export function layer(
  options: QueueWorkflowEngineOptions = {},
): Layer.Layer<WorkflowEngine.WorkflowEngine | JobStepRunner, never, QueueBackend> {
  const retentionMs = options.retention === undefined ? undefined : toMillis(options.retention);
  if (options.retention !== undefined && retentionMs === undefined) {
    throw new RangeError(
      `QueueWorkflowEngine: retention must be a finite, non-negative duration, got ${Formatter.format(options.retention)}`,
    );
  }
  const queue = JobQueue.define({
    name: options.name ?? DEFAULT_NAME,
    payload: WorkflowJob,
    // Finished jobs are removed: a job id must be free again for the same clock or generation to be added later.
    defaults: {
      attempts: options.defectAttempts ?? DEFAULT_DEFECT_ATTEMPTS,
      removeOnComplete: true,
      removeOnFail: true,
    },
  });
  const workerOptions: JobWorkerOptions = {
    maxStalledCount: Number.MAX_SAFE_INTEGER,
    ...options.worker,
    concurrency: options.concurrency ?? DEFAULT_CONCURRENCY,
  };
  // Building a worker validates its options, so a bad one throws here and not when the first workflow registers.
  void JobWorker.run(queue, () => Effect.void, workerOptions);
  return Layer.effectContext(make(queue, workerOptions, retentionMs));
}

/**
 * The executions of an engine, newest first, read from the store a page at a time as the stream is consumed. It needs
 * only the backend, so any process can list them. Leave `workflow` out to list every workflow's. An execution that is
 * deleted by the engine's `retention` is no longer listed.
 *
 * `after` is the `cursor` of an execution to go on from, for the next page of a dashboard.
 */
export function listExecutions(
  options: {
    /** The engine's `name`. Defaults to `workflow`. */
    readonly name?: string | undefined;
    readonly workflow?: Workflow.Any | undefined;
    readonly after?: string | undefined;
  } = {},
): Stream.Stream<ExecutionSummary, QueueBackendError, QueueBackend> {
  const { after, name = DEFAULT_NAME, workflow } = options;
  return Stream.unwrap(
    Effect.map(Effect.service(QueueBackend), (backend) =>
      Stream.paginate(after, (cursor) =>
        Effect.map(
          backend.listState(name, {
            key: EXECUTION_KEY,
            prefix: workflow === undefined ? undefined : groupOf(workflow._tag, ''),
            after: cursor,
            limit: LIST_PAGE_SIZE,
          }),
          ({ groups, next }) =>
            [
              groups
                .map((entry): ExecutionSummary => {
                  const { record } = toExecution(entry);
                  return {
                    ...executionOf(entry.group, record),
                    status: statusOf(record),
                    startedAt: startedAtOf(record.id),
                    cursor: entry.cursor,
                  };
                })
                // `Order/1` as a workflow's name and `Order` with the id `1/...` start the same.
                .filter((execution) => workflow === undefined || execution.workflowName === workflow._tag),
              Option.fromUndefinedOr(next),
            ] as const,
        ),
      ),
    ),
  );
}

function make(
  queue: JobQueue.JobQueue<typeof WorkflowJob, typeof Schema.Void>,
  workerOptions: JobWorkerOptions,
  retentionMs: number | undefined,
): Effect.Effect<Context.Context<WorkflowEngine.WorkflowEngine | JobStepRunner>, never, QueueBackend | Scope.Scope> {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const scope = yield* Effect.scope;
    const context = yield* Effect.context<QueueBackend>();
    const voidExit = yield* encodeExit(DeferredExitJson, Exit.void);
    // Jobs are built by plain functions, and one that does not encode is a bug here, not an error to handle.
    // oxlint-disable-next-line effecttsgo/schema-sync-in-effect
    const encodeJob = Schema.encodeSync(Schema.fromJsonString(Schema.toCodecJson(WorkflowJob)));

    /** Registrations by workflow name, oldest first. The latest one runs the workflow. */
    const registrations = new Map<string, Array<Registration>>();
    /** Jobs performing runs in this process, by group. */
    const localJobs = new Map<string, LocalJob>();
    /** The run that a scope belongs to: its own, or that of one of its activities. */
    const runOfScope = new WeakMap<Scope.Scope, LocalRun>();
    /** Callers in this process waiting for an execution to complete, by group. */
    const waiters = new Map<string, Set<Deferred.Deferred<void>>>();
    const abandonedScope = yield* makeAbandonedScope;
    /** Interrupted when the engine shuts down, which interrupts every caller still waiting through it. */
    const shutdown = Deferred.makeUnsafe<never>();
    yield* Effect.addFinalizer(() => Deferred.interrupt(shutdown));
    let isWorking = false;
    let isWatching = false;

    function toJob(id: string, payload: WorkflowJob, delayMs = 0): NewJob {
      return { id, data: encodeJob(payload), options: queue.defaults, priority: 0, delayMs };
    }

    /**
     * Keeps from `effect` the services that the engine was built with, and leaves what the run added: its span, its log
     * annotations, its instance. Effect lets the context a workflow runs in win over the services it was registered
     * with, so the engine's would take the place of the workflow's own.
     */
    function withoutEngineServices<A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> {
      return Effect.updateContext(effect, (run: Context.Context<R>) =>
        Context.makeUnsafe<R>(
          new Map([...run.mapUnsafe].filter(([key, value]) => context.mapUnsafe.get(key) !== value)),
        ),
      );
    }

    function makeRunScope(): RunScope {
      const runScope: RunScope = {
        // `Workflow.addFinalizer` also skips its callback when the scope's parent was abandoned. That reaches the
        // callbacks added inside `DurableDeferred.into` and `raceAll`, which look at a copy of the instance.
        scope: Object.defineProperty(Scope.makeUnsafe(), 'parent', {
          get: () => (runScope.isAbandoned ? abandonedScope : undefined),
        }),
        isAbandoned: false,
      };
      return runScope;
    }

    /** `ref` may be a wider object (a job payload, say), so its two fields are copied by name. */
    function runJob(ref: ExecutionRef, generation: number): NewJob {
      return toJob(runJobId(groupOf(ref.workflowName, ref.executionId), generation), {
        _tag: 'Run',
        workflowName: ref.workflowName,
        executionId: ref.executionId,
        generation,
      });
    }

    function expireJob(ref: ExecutionRef, incarnation: string, delayMs: number): NewJob {
      return toJob(
        expireJobId(groupOf(ref.workflowName, ref.executionId), incarnation),
        { _tag: 'Expire', workflowName: ref.workflowName, executionId: ref.executionId, incarnation },
        Math.max(1, delayMs),
      );
    }

    /** The current span as a job stores it, so a run's span links back to whoever started or woke the execution. */

    /**
     * Reads the execution (and `keys` of its group), lets `decide` choose a change, and applies it in one atomic
     * write. If someone else wrote the execution in between, it starts over from a fresh read.
     *
     * A write can be applied and its answer lost. Whoever retries the returned Effect then reads the record this
     * wrote, and deciding again from it would decide something else (a run that stored its result would find itself
     * no longer running). So a write that got no answer is remembered, and finding exactly that on the next read means
     * that it went through. The record alone does not: two that complete a deferred each at the same time ask for a run in
     * the same words, and only one of them may have been heard. So `keys` has to have every key that is written, unless
     * the record itself is like no other.
     *
     * A change that leaves the record as it is depends on it all the same: a deferred that is stored for an execution
     * that is not there yet would not wake one that was started, and looked for it, in between.
     */
    function transact<A>(
      group: string,
      keys: ReadonlyArray<string>,
      decide: (execution: StoredExecution | undefined, others: ReadonlyArray<StateEntry | undefined>) => Change<A>,
    ): Effect.Effect<A, QueueBackendError> {
      let unanswered:
        | { readonly value: string; readonly writes: ReadonlyArray<StateWrite>; readonly result: A }
        | undefined;
      const isThere = ({ key, value }: StateWrite, others: ReadonlyArray<StateEntry | undefined>): boolean =>
        !keys.includes(key) || others[keys.indexOf(key)]?.value === value;
      return Effect.gen(function* () {
        const trace = yield* currentTraceContext;
        for (;;) {
          const [entry, ...others] = yield* backend.getState(queue.name, group, [EXECUTION_KEY, ...keys]);
          if (
            unanswered !== undefined &&
            entry?.value === unanswered.value &&
            unanswered.writes.every((write) => isThere(write, others))
          ) {
            return unanswered.result;
          }
          unanswered = undefined;
          const change = decide(entry === undefined ? undefined : toExecution(entry), others);
          const value = change.record === undefined ? undefined : JSON.stringify(change.record);
          const writes: ReadonlyArray<StateWrite> = [
            ...(value === undefined ? [] : [{ key: EXECUTION_KEY, value, ifVersion: entry?.version ?? 0 }]),
            ...(change.writes ?? []),
          ];
          const jobs = (change.jobs ?? []).map((job) => ({ ...job, traceContext: trace }));
          if (writes.length === 0 && jobs.length === 0) {
            return change.result;
          }
          const checks = value === undefined ? [{ key: EXECUTION_KEY, value: entry?.value }] : [];
          const isWritten = yield* backend.putState(queue.name, group, { writes, jobs, checks }).pipe(
            Effect.tapError(() =>
              Effect.sync(() => {
                unanswered =
                  value === undefined ? undefined : { value, writes: change.writes ?? [], result: change.result };
              }),
            ),
          );
          if (isWritten) {
            return change.result;
          }
        }
      });
    }

    function readExecution(group: string): Effect.Effect<StoredExecution | undefined, QueueBackendError> {
      return Effect.map(backend.getState(queue.name, group, [EXECUTION_KEY]), ([entry]) =>
        entry === undefined ? undefined : toExecution(entry),
      );
    }

    /** Whether the body of a run must not find what is stored under `key`: see `ExecutionRecord.withheld`. */
    function isWithheld(run: LocalRun | undefined, key: string): boolean {
      return run !== undefined && !run.isClosing && run.withheld.has(key);
    }

    /** Reads the result of a step from the run's history or the store. Of a known step nothing else is read. */
    function readStep(
      run: LocalRun | undefined,
      group: string,
      key: string,
      ...others: ReadonlyArray<string>
    ): Effect.Effect<ReadonlyArray<StateEntry | undefined>> {
      const known = run?.history.get(key);
      run?.unread.delete(key);
      return known === undefined
        ? durably(backend.getState(queue.name, group, [key, ...others]))
        : Effect.succeed([known]);
    }

    /**
     * The execution's record, if the run has just seen it in the store: when it began, or because a write went through
     * that checks the record. So a step can begin without asking the store first, which would only show what happened in
     * the moment since. Each sight is good for one step.
     *
     * Undefined also for a step whose result this run has stored, which it has to read.
     */
    function takeSeen(run: LocalRun | undefined, key: string): string | undefined {
      const seen = run?.seen;
      if (run === undefined || seen === undefined || run.stored.has(key) || run.history.has(key)) {
        return undefined;
      }
      run.seen = undefined;
      return performance.now() - seen.at < SEEN_FOR_MS ? seen.value : undefined;
    }

    /**
     * Stores what a step of a run came to, unless the store has a result of it, and returns the one that counts. A run
     * that was taken over while it ran an activity may come second, or first; every replay must see one result.
     *
     * It may also come so late that the execution was forgotten, and perhaps started again. Then nothing is stored: the
     * next execution would take it for its own. `execution` is the record as it was last read. If it has changed, which
     * any wake does, it is read again.
     */
    function storeStep(
      run: LocalRun | undefined,
      group: string,
      step: StateWrite,
      execution: Pick<StateEntry, 'value'> | undefined,
    ): Effect.Effect<string, QueueBackendError> {
      return Effect.gen(function* () {
        let current = execution;
        let { ifVersion } = step;
        for (;;) {
          if (run === undefined || (current !== undefined && isOwnRecord(run, toRecord(current)))) {
            const checks = current === undefined ? [] : [{ key: EXECUTION_KEY, value: current.value }];
            const at = performance.now();
            if (yield* backend.putState(queue.name, group, { writes: [{ ...step, ifVersion }], checks })) {
              if (run !== undefined && current !== undefined) {
                run.stored.add(step.key);
                run.seen = { value: current.value, at };
              }
              return step.value;
            }
          }
          const [stored, latest] = yield* backend.getState(queue.name, group, [step.key, EXECUTION_KEY]);
          if (stored !== undefined && stored.value !== CHILD_STARTED) {
            run?.stored.add(step.key);
            return stored.value;
          }
          if (run !== undefined && (latest === undefined || !isOwnRecord(run, toExecution(latest).record))) {
            return step.value;
          }
          current = latest;
          ifVersion = stored?.version ?? 0;
        }
      });
    }

    function noteWait(run: LocalRun | undefined): void {
      if (run?.isClosing === true) {
        run.isWaitingToClose = true;
      }
    }

    /**
     * Whether a run must not start anything new.
     *
     * - An interrupt is pending. It replays the workflow only to rebuild its compensations; what those start themselves
     *   has to run, also when the workflow failed before the interrupt.
     * - Another run has taken the execution over, or it is over and perhaps forgotten. What this run comes to is ignored.
     */
    function isHeld(
      run: LocalRun | undefined,
      instance: WorkflowEngine.WorkflowInstance['Service'],
      execution: Pick<StateEntry, 'value'> | undefined,
    ): boolean {
      const record = execution === undefined ? undefined : toRecord(execution);
      if (run !== undefined && (record?.run !== run.token || !isOwnRecord(run, record))) {
        noteWait(run);
        return true;
      }
      return record?.interrupt !== undefined && !instance.interrupted && run?.isClosing !== true;
    }

    /**
     * Asks for a run. The request and the job that serves it are written together, so neither exists without the
     * other. An execution that is complete, or that this kind of wake does not concern, is left alone. When `child`
     * completed, its result is noted in the same write.
     */
    function wake(
      ref: ExecutionRef,
      mode: WakeMode,
      child?: { readonly group: string; readonly result: string },
    ): Effect.Effect<void, QueueBackendError> {
      const keys = child === undefined ? [] : [childKeyOf(child.group)];
      return transact(groupOf(ref.workflowName, ref.executionId), keys, (execution, [noted]): Change<void> => {
        if (execution === undefined || isComplete(execution.record.result)) {
          return { result: undefined };
        }
        if (noted !== undefined && noted.value !== CHILD_STARTED) {
          // It was woken in the step that noted the result, or it is the execution that did, once it had seen it.
          return { result: undefined };
        }
        // Noted even if the execution is not woken: it may only look at the child once the child's state has expired.
        const writes =
          child === undefined
            ? []
            : [{ key: childKeyOf(child.group), value: child.result, ifVersion: noted?.version ?? 0 }];
        const record = execution.record;
        if (record.run === undefined && isUnwakeable(record.result, mode)) {
          return { result: undefined, writes };
        }
        const requested = mergeWake(record.wake, mode);
        // Adding the job again is a no-op while it exists, and brings it back if it was lost.
        const jobs = [runJob(ref, record.generation)];
        return requested === record.wake
          ? { result: undefined, writes, jobs }
          : { result: undefined, record: { ...record, wake: requested }, writes, jobs };
      });
    }

    /**
     * Stores a deferred's exit unless it has one, and wakes its execution. Returns whether it was stored. `isOwn`: the
     * execution's run completed it itself and waits on it nowhere, so it reads the exit back without a wake.
     * `incarnation`: the completion is a timer's or the run's own, for the execution with that record id only.
     */
    function completeDeferred(
      ref: ExecutionRef,
      deferredName: string,
      exit: string,
      options: { readonly isOwn?: boolean; readonly incarnation?: string | undefined } = {},
    ) {
      const key = deferredKey(deferredName);
      const { incarnation, isOwn = false } = options;
      return transact(groupOf(ref.workflowName, ref.executionId), [key], (execution, [existing]): Change<boolean> => {
        if (existing !== undefined) {
          return { result: false };
        }
        const writes = [{ key, value: exit, ifVersion: 0 }];
        const record = execution?.record;
        // A timer belongs to the execution that set it, and a run to the one it is of. What comes after that execution
        // completed, or was forgotten and perhaps started again, must leave nothing behind for the next one to find.
        if (
          incarnation !== undefined &&
          (record === undefined || isComplete(record.result) || incarnationOf(record) !== incarnation)
        ) {
          return { result: false };
        }
        if (
          isOwn ||
          record === undefined ||
          isComplete(record.result) ||
          (record.run === undefined && isUnwakeable(record.result, WakeMode.AUTOMATIC))
        ) {
          return { result: true, writes };
        }
        // The record is written even when it already asks for a run: that makes this fail and start over if a run
        // picked the request up in between, since that run may have looked for the deferred before it was stored.
        return {
          result: true,
          writes,
          record: { ...record, wake: mergeWake(record.wake, WakeMode.AUTOMATIC) },
          jobs: [runJob(ref, record.generation)],
        };
      });
    }

    function requestInterrupt(ref: ExecutionRef, mode: InterruptMode) {
      return transact(groupOf(ref.workflowName, ref.executionId), [], (execution): Change<boolean> => {
        if (execution === undefined || isComplete(execution.record.result)) {
          return { result: false };
        }
        const record = execution.record;
        return {
          result: true,
          record: {
            ...record,
            interrupt: record.interrupt === InterruptMode.UNSAFE ? record.interrupt : mode,
            wake: WakeMode.EXPLICIT,
          },
          jobs: [runJob(ref, record.generation)],
        };
      });
    }

    function notify(group: string): void {
      const waiting = waiters.get(group);
      if (waiting !== undefined) {
        waiters.delete(group);
        for (const waiter of waiting) {
          Deferred.doneUnsafe(waiter, Exit.void);
        }
      }
    }

    /** Runs finish as completed jobs, so the queue's events tell this process about runs that ended in another. */
    const watch = Effect.suspend(() => {
      if (isWatching) {
        return Effect.void;
      }
      isWatching = true;
      return Stream.unwrap(backend.subscribe(queue.name)).pipe(
        Stream.runForEach((event) =>
          Effect.sync(() => {
            const group =
              event.type === QueueEventType.COMPLETED && event.jobId !== undefined
                ? groupOfRunJob(event.jobId)
                : undefined;
            if (group !== undefined) {
              notify(group);
            }
          }),
        ),
        Effect.catchTag('QueueBackendError', (error) =>
          Effect.logError('Watching for finished workflow runs failed; retrying', error).pipe(
            Effect.andThen(Effect.sleep(EVENT_RETRY_DELAY)),
          ),
        ),
        Effect.forever,
        Effect.forkIn(scope),
        Effect.asVoid,
      );
    });

    /**
     * Cuts short a run of this process that waits on a deferred it looked for and did not find, and may now be busy
     * with something else while the deferred has a result. A run that has read the result since, one that only
     * looked without waiting, or a later run, is left alone. The wake is asked for first, so that the run finds it as it ends: the request stored with the deferred
     * may have been taken by this very run when it began.
     */
    const preempt = (ref: ExecutionRef, deferredName: string): Effect.Effect<void> =>
      Effect.suspend(() => {
        const group = groupOf(ref.workflowName, ref.executionId);
        const run = localJobs.get(group)?.run;
        const isParked = run?.pending.has(deferredName) === true && run.instance.awaitedDeferreds.has(deferredName);
        run?.pending.delete(deferredName);
        if (run === undefined || !isParked) {
          return Effect.void;
        }
        return Effect.andThen(
          durably(wake(ref, WakeMode.AUTOMATIC)),
          Effect.suspend(() =>
            localJobs.get(group)?.run === run
              ? run.deferredState.deferredDone(ref.executionId, deferredName)
              : Effect.void,
          ),
        );
      });

    const wakeParents = (group: string, { parents, result }: ExecutionRecord) =>
      Effect.forEach(
        parents,
        (parent) => durably(wake(parent, WakeMode.AUTOMATIC, { group, result: JSON.stringify(result) })),
        { concurrency: PARENT_WAKE_CONCURRENCY, discard: true },
      );

    /**
     * Waits until `read` finds what it looks for in the store, looking again each time a run of the execution ends,
     * here or in another process, and by `SETTLE_RECHECK` if `isRechecked`.
     */
    function awaitExecution<A>(
      group: string,
      read: Effect.Effect<Option.Option<A>>,
      isRechecked = false,
    ): Effect.Effect<A> {
      return Effect.gen(function* () {
        yield* watch;
        let recheckMs: number = SETTLE_RECHECK.firstMs;
        for (;;) {
          const signal = Deferred.makeUnsafe<void>();
          const waiting = waiters.get(group) ?? new Set();
          waiters.set(group, waiting.add(signal));
          const found = yield* read.pipe(
            Effect.tap((value) =>
              Option.isSome(value)
                ? Effect.void
                : isRechecked
                  ? Effect.timeoutOption(Deferred.await(signal), recheckMs)
                  : Deferred.await(signal),
            ),
            Effect.ensuring(
              Effect.sync(() => {
                waiting.delete(signal);
                if (waiting.size === 0 && waiters.get(group) === waiting) {
                  waiters.delete(group);
                }
              }),
            ),
          );
          if (Option.isSome(found)) {
            return found.value;
          }
          recheckMs = Math.min(recheckMs * SETTLE_RECHECK.growth, SETTLE_RECHECK.maxMs);
        }
      }).pipe(Effect.raceFirst(Deferred.await(shutdown)));
    }

    /**
     * Settles what the run comes to, once the workflow's body is over and before its finalizers run.
     *
     * Turns a pending interrupt into the run's outcome. A safe one only when the run would suspend (so a run that
     * can still finish does); an unsafe one whatever the run did. The run interrupts itself with `interrupted` set,
     * which `Workflow.intoResult` reports as a completed, interrupted workflow, after running its compensations.
     *
     * What the workflow had not found is stored first, if it has finalizers or compensations, which cannot be taken back
     * once they ran. If they wait, or the process stops, another run rebuilds them, and must come to the same end, though
     * what was missing has come by then: a signal, a timer, or the children, which are interrupted too.
     */
    function settleOutcome(
      group: string,
      run: LocalRun,
      exit: Exit.Exit<unknown, unknown>,
      hasFinalizers: boolean,
    ): Effect.Effect<void> {
      const { instance, missing, runScope, token } = run;
      if (instance.abandoned) {
        return Effect.void;
      }
      // Kept up until the store answers: giving up would die inside the run, and be recorded as the workflow's failure.
      // This runs while the run's fiber exits, where it cannot be interrupted, so it also gives up once the job is
      // taken away: that run is thrown away, and the one that replaces it reads the interrupt itself.
      const apply = transact(group, [], (execution): Change<'superseded' | 'none' | 'interrupted'> => {
        const record = execution?.record;
        if (record?.run !== token) {
          return { result: 'superseded' };
        }
        const isSuspending =
          Exit.isFailure(exit) &&
          (Cause.hasInterruptsOnly(exit.cause) ||
            Context.get(instance.workflow.annotations, Workflow.SuspendOnFailure));
        const isInterrupted =
          record.interrupt === InterruptMode.UNSAFE || (record.interrupt !== undefined && isSuspending);
        const isOver = isInterrupted || !isSuspending;
        return {
          result: isInterrupted ? 'interrupted' : 'none',
          record:
            isOver && hasFinalizers && missing.size > 0 && record.withheld === undefined
              ? { ...record, withheld: [...missing] }
              : undefined,
        };
      }).pipe(
        Effect.tapError((error) => Effect.logWarning('Workflow state is unreachable; retrying', error)),
        Effect.retry(EXIT_RETRY),
        Effect.orDie,
        unlessAbandoned(instance),
        Effect.map(Option.getOrElse(() => 'superseded' as const)),
      );
      return Effect.flatMap(apply, (outcome) => {
        if (outcome === 'superseded') {
          // Another job took the execution over while this run went on (its lock had lapsed). Its outcome will not
          // be stored, so it must not finalize or compensate either: the run that replaced it does.
          runScope.isAbandoned = true;
          return Effect.void;
        }
        if (outcome === 'none') {
          return Effect.void;
        }
        instance.interrupted = true;
        instance.suspended = false;
        return Effect.withFiber((fiber) => Effect.interruptible(Fiber.interrupt(fiber)));
      });
    }

    /** One run of the workflow, from the top. Returns its result, encoded for the store. */
    const runOnce = (
      registration: Registration,
      ref: ExecutionRef,
      payload: string,
      job: JobContext<WorkflowJob>,
      local: LocalJob,
      token: string,
      record: ExecutionRecord,
      isReplay: boolean,
    ): Effect.Effect<unknown> =>
      Effect.gen(function* () {
        const group = groupOf(ref.workflowName, ref.executionId);
        const workflow = registration.workflow;
        const runScope = makeRunScope();
        const instance = WorkflowEngine.WorkflowInstance.initial(workflow, ref.executionId, { scope: runScope.scope });
        const history: LocalRun['history'] = isReplay
          ? yield* durably(backend.getStateGroup(queue.name, group))
          : new Map();
        const run: LocalRun = {
          instance,
          token,
          incarnation: incarnationOf(record),
          runScope,
          deferredState: WorkflowEngine.makeDeferredState(),
          fiber: undefined,
          activityAwaits: new Map(),
          pending: new Set(),
          missing: new Set(),
          withheld: new Set(record.withheld),
          isClosing: false,
          isWaitingToClose: false,
          history,
          stored: new Set(),
          seen: isReplay ? undefined : { value: JSON.stringify(record), at: performance.now() },
          unread: resultKeysOf(history),
          isStoppedLate: false,
        };
        local.run = run;
        runOfScope.set(runScope.scope, run);
        const isRetried = (exit: Exit.Exit<unknown, unknown>): boolean =>
          Exit.isFailure(exit) &&
          Cause.hasDies(exit.cause) &&
          job.attempt < job.maxAttempts &&
          !Context.get(workflow.annotations, Workflow.CaptureDefects) &&
          !Context.get(workflow.annotations, Workflow.SuspendOnFailure);
        const fiber = yield* decodePayload(registration, payload).pipe(
          Effect.flatMap((decoded) => withoutEngineServices(registration.execute(decoded, ref.executionId))),
          Effect.onExit((exit) => {
            run.isClosing = true;
            if (isRetried(exit)) {
              // This try's outcome is thrown away and the run is tried again, so it must not compensate or finalize.
              runScope.isAbandoned = true;
              return Effect.void;
            }
            return settleOutcome(group, run, exit, closeUpToWait(run));
          }),
          // A deferred completed in this process interrupts only the workflow's body, so the run still reports that
          // it suspended.
          (body) => run.deferredState.trackRun(instance, body),
          Workflow.intoResult,
          Effect.provideService(WorkflowEngine.WorkflowInstance, instance),
          Effect.provideService(WorkflowEngine.WorkflowEngine, engine),
          Effect.flatMap((result) =>
            Effect.map(encodeResult(registration, result), (encoded) => ({ result, encoded })),
          ),
          Effect.forkChild({ startImmediately: true }),
        );
        run.fiber = fiber;
        if (local.isStopRequested) {
          yield* Effect.forkChild(stopRun(run, fiber));
        }
        // A deferred completed in this process cuts the run short at once. One completed in another process is only
        // in the store, so the run looks there for the ones it is waiting on.
        const watcher = yield* Effect.suspend(() => {
          const names = [...run.pending];
          if (names.length === 0) {
            return Effect.void;
          }
          return backend.getState(queue.name, group, names.map(deferredKey)).pipe(
            Effect.flatMap((entries) =>
              Effect.forEach(
                names.filter((_, i) => entries[i] !== undefined),
                (name) => preempt(ref, name),
                { discard: true },
              ),
            ),
            // The next look will do.
            Effect.ignore,
          );
        }).pipe(Effect.repeat(Schedule.spaced(PREEMPT_INTERVAL)), Effect.forkChild);
        const exit = yield* Fiber.await(fiber).pipe(
          // The job is being taken away (shutdown, a lost lock): this run is over without an outcome and another
          // replays it, so its compensations must not run here.
          Effect.onInterrupt(() => {
            instance.abandoned = true;
            runScope.isAbandoned = true;
            return Fiber.interrupt(fiber);
          }),
          Effect.ensuring(
            Effect.suspend(() => {
              local.run = undefined;
              return Fiber.interrupt(watcher);
            }),
          ),
        );
        if (run.isWaitingToClose && runScope.isAbandoned) {
          // A finalizer or compensation waits durably. Whatever the workflow came to, it is not over: the next run comes
          // to the same and carries the wait on.
          return yield* encodeResult(registration, new Workflow.Suspended({}));
        }
        if (Exit.isSuccess(exit)) {
          if (exit.value.result._tag === 'Suspended') {
            yield* releaseSuspended(runScope);
            return exit.value.encoded;
          }
          if (!run.isStoppedLate) {
            return exit.value.encoded;
          }
        } else if (Cause.hasInterruptsOnly(exit.cause) && instance.suspended) {
          yield* releaseSuspended(runScope);
          return yield* encodeResult(registration, new Workflow.Suspended({}));
        }
        // A try that will be made again compensated nothing. The next one applies the interrupt.
        if (Exit.isSuccess(exit) || (run.isStoppedLate && !runScope.isAbandoned)) {
          return yield* encodeResult(registration, new Workflow.Complete({ exit: Exit.interrupt() }));
        }
        if (Cause.hasInterruptsOnly(exit.cause)) {
          // An unsafe interrupt stopped the run before it could report, or the workflow interrupted itself. Either
          // way that is its outcome. Failing the job with it instead would look like a release to the worker, which
          // would hand the job straight back, for ever.
          return yield* encodeResult(registration, new Workflow.Complete({ exit: Exit.failCause(exit.cause) }));
        }
        if (job.attempt < job.maxAttempts) {
          // Fails the job, which the queue retries with its backoff. The next attempt takes this run over.
          return yield* Effect.failCause(exit.cause);
        }
        yield* Effect.logError(
          'A workflow run died on its last attempt; completing the execution with the defect',
        ).pipe(Effect.annotateLogs({ workflow: ref.workflowName, executionId: ref.executionId, cause: exit.cause }));
        return yield* Effect.orDie(
          Schema.encodeUnknownEffect(DefectResult)(new Workflow.Complete({ exit: Exit.die(Cause.squash(exit.cause)) })),
        );
      });

    /** Marks where the next run of this job starts, or finds there is nothing to run. */
    function beginRun(ref: ExecutionRef, generation: number, token: string) {
      return transact(
        groupOf(ref.workflowName, ref.executionId),
        [PAYLOAD_KEY],
        (execution, [payload]): Change<Begun> => {
          if (execution === undefined || payload === undefined) {
            return { result: { _tag: 'Skip' } };
          }
          const record = execution.record;
          if (isComplete(record.result)) {
            // Reached when the process that completed it stopped before waking the parents.
            return { result: { _tag: 'Complete', record } };
          }
          if (record.generation !== generation) {
            return { result: { _tag: 'Skip' } };
          }
          // A run token here belongs to a run that never finished: its process stopped or crashed.
          const mode = record.run === undefined ? record.wake : WakeMode.EXPLICIT;
          if (mode === undefined || isUnwakeable(record.result, mode)) {
            return {
              result: { _tag: 'Skip' },
              record: { ...record, wake: undefined, generation: record.generation + 1 },
            };
          }
          const begun: ExecutionRecord = { ...record, wake: undefined, run: token };
          return {
            result: {
              _tag: 'Run',
              payload: payload.value,
              record: begun,
              // The first run of an execution has nothing to read back.
              isReplay: record.generation > 0 || record.result !== undefined || record.run !== undefined,
            },
            record: begun,
          };
        },
      );
    }

    /** Stores a run's result. A run asked for while it ran is performed by the same job, so the job goes on. */
    function finishRun(ref: ExecutionRef, token: string, result: unknown) {
      const group = groupOf(ref.workflowName, ref.executionId);
      return transact(group, [], (execution): Change<Finished> => {
        const record = execution?.record;
        if (record === undefined || record.run !== token) {
          // Another job took the execution over while this one was thought dead. Its result is the one that counts.
          return { result: { _tag: 'Superseded' } };
        }
        if (isComplete(result)) {
          const completed: ExecutionRecord = { ...record, result, run: undefined, wake: undefined };
          return {
            result: { _tag: 'Complete', record: completed },
            record: completed,
            jobs: retentionMs === undefined ? [] : [expireJob(ref, incarnationOf(record), retentionMs)],
          };
        }
        if (record.wake !== undefined && !isUnwakeable(result, record.wake)) {
          const again: ExecutionRecord = { ...record, result, wake: undefined };
          return { result: { _tag: 'Rerun', record: again }, record: again };
        }
        return {
          result: { _tag: 'Done' },
          record: { ...record, result, run: undefined, wake: undefined, generation: record.generation + 1 },
        };
      });
    }

    const performRuns = (job: JobContext<WorkflowJob>, ref: ExecutionRef, generation: number) => {
      const group = groupOf(ref.workflowName, ref.executionId);
      const local: LocalJob = { run: undefined, isStopRequested: false };
      return Effect.gen(function* () {
        const registration = registrations.get(ref.workflowName)?.at(-1);
        if (registration === undefined) {
          return yield* new RetryLaterError({
            delay: UNREGISTERED_DELAY,
            reason: `workflow ${ref.workflowName} is not registered in this process`,
          });
        }
        // Registered before the run begins, so an unsafe interrupt cannot fall between a run starting and being known.
        localJobs.set(group, local);
        const token = generateJobId();
        const begun = yield* durably(beginRun(ref, generation, token));
        if (begun._tag === 'Skip') {
          return;
        }
        if (begun._tag === 'Complete') {
          return yield* wakeParents(group, begun.record);
        }
        for (let { isReplay, record } = begun; ; isReplay = true) {
          const result = yield* runOnce(registration, ref, begun.payload, job, local, token, record, isReplay);
          const finished = yield* durably(finishRun(ref, token, result));
          if (finished._tag === 'Complete') {
            return yield* wakeParents(group, finished.record);
          }
          if (finished._tag !== 'Rerun') {
            return;
          }
          ({ record } = finished);
        }
      }).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            if (localJobs.get(group) === local) {
              localJobs.delete(group);
            }
            // Whoever waits for this execution looks at the store again, whichever way the job ended.
            notify(group);
          }),
        ),
        Effect.annotateLogs({ workflow: ref.workflowName, executionId: ref.executionId }),
      );
    };

    /** Gives a step's workflow the outcome of its job. */
    const performStep = (jobId: string, step: Extract<WorkflowJob, { readonly _tag: 'Step' }>) =>
      Effect.gen(function* () {
        const [child] = yield* durably(backend.getChildren(queue.name, jobId));
        const exit =
          child?.state === 'completed'
            ? Exit.succeed(child.result ?? 'null')
            : Exit.fail(
                child === undefined
                  ? // The two have one id.
                    new JobStepError({ queue: step.jobQueue ?? '', jobId, reason: DETACHED_REASON })
                  : new JobStepError({ queue: child.queue, jobId: child.id, reason: child.failedReason ?? '' }),
              );
        const text = yield* Effect.orDie(Schema.encodeEffect(StepExitJson)(exit));
        const isNew = yield* durably(
          completeDeferred(step, step.deferredName, text, { incarnation: step.incarnation }),
        );
        if (isNew) {
          yield* preempt(step, step.deferredName);
        }
      });

    /**
     * Forgets a completed execution. Done again (the job is at-least-once), it may find one that was started since, which
     * it leaves alone. Its parents are woken first: the process that was to do it may have died, and the run that would
     * make up for it finds nothing any more.
     */
    const expire = (group: string, incarnation: string | undefined) =>
      Effect.gen(function* () {
        const [entry] = yield* backend.getState(queue.name, group, [EXECUTION_KEY]);
        const record = entry === undefined ? undefined : toExecution(entry).record;
        if (record === undefined || !isComplete(record.result) || (incarnation ?? record.id) !== record.id) {
          return;
        }
        yield* wakeParents(group, record);
        yield* backend.removeState(queue.name, group, { key: EXECUTION_KEY, value: entry?.value });
      });

    const handle = (job: JobContext<WorkflowJob>): Effect.Effect<void, RetryLaterError> => {
      const payload = job.payload;
      switch (payload._tag) {
        case 'Run':
          return performRuns(job, payload, payload.generation);
        case 'Clock':
          return durably(
            completeDeferred(payload, payload.deferredName, voidExit, { incarnation: payload.incarnation }),
          ).pipe(Effect.flatMap((isNew) => (isNew ? preempt(payload, payload.deferredName) : Effect.void)));
        case 'Step':
          return performStep(job.id, payload);
        case 'Expire':
          return durably(expire(groupOf(payload.workflowName, payload.executionId), payload.incarnation));
      }
    };

    /** The worker starts with the first registered workflow, so a process that only starts workflows claims no runs. */
    const startWorker = Effect.suspend(() => {
      if (isWorking) {
        return Effect.void;
      }
      isWorking = true;
      return JobWorker.run(queue, handle, workerOptions).pipe(
        // The first workflow to register starts it. Its services must not reach the runs of the others.
        Effect.updateContext((_: Context.Context<never>) => context),
        Effect.forkIn(scope),
        Effect.asVoid,
      );
    });

    const engine: WorkflowEngine.WorkflowEngine['Service'] = WorkflowEngine.makeUnsafe({
      register: (workflow, execute) =>
        Effect.gen(function* () {
          yield* groupFor(workflow._tag, 'execution');
          const registration: Registration = { workflow, execute, context: yield* Effect.context<never>() };
          registrations.set(workflow._tag, [...(registrations.get(workflow._tag) ?? []), registration]);
          yield* Effect.addFinalizer(() =>
            Effect.sync(() => {
              const remaining = (registrations.get(workflow._tag) ?? []).filter((other) => other !== registration);
              if (remaining.length === 0) {
                registrations.delete(workflow._tag);
              } else {
                registrations.set(workflow._tag, remaining);
              }
            }),
          );
          yield* startWorker;
        }),

      execute: (workflow, options) => {
        // Effect runs what this returns again and again for a caller that waits.
        let hasStarted = false;
        return Effect.gen(function* () {
          const ref: ExecutionRef = { workflowName: workflow._tag, executionId: options.executionId };
          const group = yield* groupFor(ref.workflowName, ref.executionId);
          // An execution that starts itself without waiting is not its own parent.
          const isOwnChild =
            options.parent?.workflow._tag === ref.workflowName && options.parent.executionId === ref.executionId;
          const parent: ExecutionRef | undefined =
            options.parent === undefined || options.detached === true || isOwnChild
              ? undefined
              : { workflowName: options.parent.workflow._tag, executionId: options.parent.executionId };
          // A workflow that starts a child notes it in its own state, with the child's result once it has seen it.
          // A child that completes notes its result there too. Replays read that note, so they do not depend on how long
          // the child's own state is kept.
          const caller = isOwnChild ? undefined : options.parent;
          const callerGroup = caller === undefined ? undefined : groupOf(caller.workflow._tag, caller.executionId);
          const callerRun = caller === undefined ? undefined : runOfScope.get(caller.scope);
          if (caller !== undefined && callerRun !== undefined && caller !== callerRun.instance) {
            shareInterrupted(caller, callerRun.instance);
          }
          const childKey = childKeyOf(group);
          if (isWithheld(callerRun, childKey)) {
            return (options.discard ? undefined : new Workflow.Suspended({})) as never;
          }
          // Until its result is seen, and before looking, because whoever looks may be cut short.
          callerRun?.missing.add(childKey);
          const [noted, callerExecution] =
            callerGroup === undefined ? [] : yield* readStep(callerRun, callerGroup, childKey, EXECUTION_KEY);
          if (noted !== undefined && (noted.value !== CHILD_STARTED || options.discard)) {
            const known: unknown = noted.value === CHILD_STARTED ? undefined : JSON.parse(noted.value);
            callerRun?.missing.delete(childKey);
            return (options.discard ? undefined : yield* decodeResult(workflow, known)) as never;
          }
          if (noted === undefined && caller !== undefined && isHeld(callerRun, caller, callerExecution)) {
            // It may be there all the same: its parent can die between starting it and noting it. It is interrupted then.
            return (options.discard ? undefined : new Workflow.Suspended({})) as never;
          }
          const payload = yield* encodePayload(workflow, options.payload);
          /** Returns the latest result, or undefined for an execution that is not there and may not be started. */
          const start = (canStart: boolean) =>
            persist(
              transact(group, [], (execution): Change<{ readonly latest: unknown } | undefined> => {
                if (execution === undefined) {
                  return canStart
                    ? {
                        result: { latest: undefined },
                        record: {
                          id: incarnationId(Date.now(), Math.random()),
                          workflowName: ref.workflowName,
                          parents: parent === undefined ? [] : [parent],
                          wake: WakeMode.EXPLICIT,
                          generation: 0,
                        },
                        writes: [{ key: PAYLOAD_KEY, value: payload }],
                        jobs: [runJob(ref, 0)],
                      }
                    : { result: undefined };
                }
                const record = execution.record;
                const result = { latest: record.result };
                if (isComplete(record.result)) {
                  return { result };
                }
                const isKnownParent =
                  parent === undefined ||
                  record.parents.some(
                    (known) => known.workflowName === parent.workflowName && known.executionId === parent.executionId,
                  );
                return {
                  result,
                  record: isKnownParent ? undefined : { ...record, parents: [...record.parents, parent] },
                  // Brings back the job of a run that is owed, should it have been lost.
                  jobs: record.wake === undefined && record.run === undefined ? [] : [runJob(ref, record.generation)],
                };
              }),
            );
          let started = yield* start(noted === undefined && !hasStarted);
          if (started === undefined && callerGroup !== undefined) {
            // It was started, and is gone: it completed and expired since this run read the note, which has its result.
            const [note] = yield* durably(backend.getState(queue.name, callerGroup, [childKey]));
            if (note !== undefined && note.value !== CHILD_STARTED) {
              return (yield* decodeResult(workflow, JSON.parse(note.value))) as never;
            }
            started = yield* start(true);
          }
          if (started === undefined) {
            // Starting it again would do all of it twice, and perhaps once more for as long as the caller waits.
            return yield* Effect.die(
              new Error(
                `${ref.workflowName}.execute: execution "${ref.executionId}" completed while the caller waited, and its result is no longer stored; the engine's retention is too short for this caller`,
              ),
            );
          }
          hasStarted = true;
          const stored = started.latest;
          if (callerGroup !== undefined) {
            const value = isComplete(stored) ? JSON.stringify(stored) : CHILD_STARTED;
            if (noted === undefined || value !== CHILD_STARTED) {
              // Another run of the caller, or the child, may note the same thing first.
              yield* durably(
                storeStep(
                  callerRun,
                  callerGroup,
                  { key: childKey, value, ifVersion: noted?.version ?? 0 },
                  callerExecution,
                ),
              );
            }
          }
          if (options.discard) {
            return undefined as never;
          }
          // A workflow that called this cannot hold its run for the child: it suspends, and the child wakes it. Any
          // other caller waits for the run that is owed or in progress, so it only sees `Suspended` from a run that
          // really suspended.
          const latest =
            options.parent !== undefined || isComplete(stored)
              ? stored
              : yield* awaitExecution(
                  group,
                  Effect.map(briefly(readExecution(group)), (execution) => {
                    const record = execution?.record;
                    const isSettled =
                      record === undefined ||
                      isComplete(record.result) ||
                      (record.wake === undefined && record.run === undefined);
                    return isSettled ? Option.some(record?.result) : Option.none();
                  }),
                  true,
                );
          const result = latest === undefined ? new Workflow.Suspended({}) : yield* decodeResult(workflow, latest);
          if (result._tag === 'Suspended') {
            noteWait(callerRun);
          } else {
            callerRun?.missing.delete(childKey);
          }
          return result as never;
        });
      },

      poll: (workflow, executionId) =>
        Effect.gen(function* () {
          const group = yield* groupFor(workflow._tag, executionId);
          const record = (yield* persist(readExecution(group)))?.record;
          // With a run requested or in progress, the stored result is the previous run's.
          if (record?.result === undefined || record.wake !== undefined || record.run !== undefined) {
            return Option.none();
          }
          return Option.some(yield* decodeResult(workflow, record.result));
        }),

      interrupt: (workflow, executionId) =>
        Effect.gen(function* () {
          yield* groupFor(workflow._tag, executionId);
          yield* persist(requestInterrupt({ workflowName: workflow._tag, executionId }, InterruptMode.SAFE));
        }),

      interruptUnsafe: (workflow, executionId) =>
        Effect.gen(function* () {
          const group = yield* groupFor(workflow._tag, executionId);
          if (!(yield* persist(requestInterrupt({ workflowName: workflow._tag, executionId }, InterruptMode.UNSAFE)))) {
            return;
          }
          // Looked up after the interrupt is stored: a run that begins from here on finds it there.
          const local = localJobs.get(group);
          if (local === undefined) {
            // A run in another process ends as interrupted when it next suspends or finishes.
            return;
          }
          local.isStopRequested = true;
          const run = local.run;
          if (run?.fiber === undefined) {
            return;
          }
          const stop = stopRun(run, run.fiber);
          const caller = yield* Effect.serviceOption(WorkflowEngine.WorkflowInstance);
          // A workflow that interrupts itself cannot wait for its own run to end.
          yield* Option.isSome(caller) && caller.value.executionId === executionId ? Effect.forkIn(stop, scope) : stop;
        }),

      resume: (workflow, executionId) =>
        Effect.gen(function* () {
          yield* groupFor(workflow._tag, executionId);
          yield* persist(wake({ workflowName: workflow._tag, executionId }, WakeMode.EXPLICIT));
        }),

      awaitComplete: (workflow, executionId) =>
        awaitExecution(
          groupOf(workflow._tag, executionId),
          readExecution(groupOf(workflow._tag, executionId)).pipe(
            Effect.map((execution) => (isComplete(execution?.record.result) ? Option.some(undefined) : Option.none())),
            // Left for the caller's own retry schedule: this must only return for a completed execution.
            Effect.catchTag('QueueBackendError', () => Effect.succeedNone),
          ),
        ),

      activityExecute: (activity, attempt) =>
        Effect.gen(function* () {
          const instance = yield* WorkflowEngine.WorkflowInstance;
          const group = yield* groupFor(instance.workflow._tag, instance.executionId);
          const key = yield* keyFor('activity', activity.name, (name) => activityKey(name, attempt));
          const run = runOfScope.get(instance.scope);
          const seen = takeSeen(run, key);
          const [stored, execution] =
            seen === undefined ? yield* readStep(run, group, key, EXECUTION_KEY) : [undefined, { value: seen }];
          if (stored !== undefined) {
            return new Workflow.Complete({ exit: yield* decodeExit(ActivityExitJson, stored.value) });
          }
          if (isHeld(run, instance, execution)) {
            return new Workflow.Suspended({});
          }
          // The activity's durable waits are noted on the run, so that completing one of them wakes the run.
          const runScope = makeRunScope();
          const activityInstance = WorkflowEngine.WorkflowInstance.initial(instance.workflow, instance.executionId, {
            scope: runScope.scope,
            awaitedDeferreds: run?.activityAwaits,
          });
          if (run !== undefined) {
            runOfScope.set(runScope.scope, run);
          }
          activityInstance.interrupted = instance.interrupted;
          const result: Workflow.Result<unknown, unknown> = yield* activity.executeEncoded.pipe(
            Workflow.intoResult,
            Effect.provideService(WorkflowEngine.WorkflowInstance, activityInstance),
          );
          // Only a finished activity is remembered: one that suspended or was cut short runs again on replay.
          if (result._tag !== 'Complete') {
            yield* releaseSuspended(runScope);
            return result;
          }
          const exit = yield* encodeExit(ActivityExitJson, result.exit);
          const first = yield* durably(storeStep(run, group, { key, value: exit, ifVersion: 0 }, execution));
          // The workflow gets what a replay will read back, not the exit in memory: a defect loses its class in the
          // store, and code that looks at one must not take a different path the second time.
          return new Workflow.Complete({ exit: yield* decodeExit(ActivityExitJson, first) });
        }),

      deferredResult: (deferred) =>
        Effect.gen(function* () {
          const instance = yield* WorkflowEngine.WorkflowInstance;
          const group = yield* groupFor(instance.workflow._tag, instance.executionId);
          const key = yield* keyFor('deferred', deferred.name, deferredKey);
          const run = runOfScope.get(instance.scope);
          if (isWithheld(run, key)) {
            return Option.none();
          }
          // Before looking, because whoever looks may be cut short.
          run?.missing.add(key);
          const [stored] = yield* readStep(run, group, key);
          if (stored === undefined) {
            noteWait(run);
            run?.pending.add(deferred.name);
            return Option.none();
          }
          run?.pending.delete(deferred.name);
          run?.missing.delete(key);
          return Option.some(yield* decodeExit(DeferredExitJson, stored.value));
        }),

      deferredDone: (options) =>
        Effect.gen(function* () {
          const group = yield* groupFor(options.workflowName, options.executionId);
          yield* keyFor('deferred', options.deferredName, deferredKey);
          const exit = yield* encodeExit(DeferredExitJson, options.exit);
          const caller = yield* Effect.serviceOption(WorkflowEngine.WorkflowInstance);
          const run = localJobs.get(group)?.run;
          // A run that completes one of its own deferreds (a race's winner, say) would otherwise ask for a replay it
          // does not need. It still needs one when it, or one of its activities, is already parked on that deferred.
          const isOwn =
            Option.isSome(caller) &&
            run?.instance === caller.value &&
            !run.instance.awaitedDeferreds.has(options.deferredName) &&
            !run.activityAwaits.has(options.deferredName);
          const own = isOwn ? { isOwn, incarnation: run?.incarnation } : {};
          if (!(yield* persist(completeDeferred(options, options.deferredName, exit, own)))) {
            return;
          }
          // The stored wake reaches the run wherever it is. This spares a run in this process the wait for activities
          // it no longer needs. A workflow cannot wait for its own run's cleanup, so its own is done on the side.
          const cutShort = preempt(options, options.deferredName);
          yield* Option.isSome(caller) && caller.value.executionId === options.executionId
            ? Effect.forkIn(cutShort, scope)
            : cutShort;
        }),

      scheduleClock: (workflow, options) =>
        Effect.gen(function* () {
          const group = yield* groupFor(workflow._tag, options.executionId);
          const deferredName = options.clock.deferred.name;
          const key = yield* keyFor('clock', deferredName, deferredKey);
          const delayMs = Duration.toMillis(options.clock.duration);
          const run = localJobs.get(group)?.run;
          const instance = run?.instance;
          if (isWithheld(run, key)) {
            return;
          }
          const step = yield* readStep(run, group, key, EXECUTION_KEY).pipe(unlessAbandoned(instance));
          const [fired, execution] = Option.getOrElse(step, () => []);
          // An endless sleep needs no timer. Otherwise the job id keeps the first deadline when a replay asks again.
          if (fired !== undefined || execution === undefined || !Number.isFinite(delayMs)) {
            return;
          }
          const { record } = toExecution(execution);
          if (run !== undefined && !isOwnRecord(run, record)) {
            return;
          }
          const incarnation = incarnationOf(record);
          const job = toJob(
            clockJobId(group, options.clock.name, incarnation),
            {
              _tag: 'Clock',
              workflowName: workflow._tag,
              executionId: options.executionId,
              deferredName,
              incarnation,
            },
            Math.max(1, Math.ceil(delayMs)),
          );
          yield* durably(backend.add(queue.name, [{ ...job, traceContext: yield* currentTraceContext }])).pipe(
            unlessAbandoned(instance),
          );
          // Not to be cut short: a sibling that suspends the run interrupts this one, and a sleep whose timer was
          // never set would only start counting in a later run.
        }).pipe(Effect.uninterruptible),
    });

    const jobStepRunner: JobStepRunner['Service'] = {
      start: ({ attempt, deferredName, name, prepare }) =>
        Effect.gen(function* () {
          const instance = yield* WorkflowEngine.WorkflowInstance;
          const { executionId } = instance;
          const workflowName = instance.workflow._tag;
          const group = yield* groupFor(workflowName, executionId);
          const run = runOfScope.get(instance.scope);
          const key = deferredKey(deferredName);
          if (isWithheld(run, key)) {
            return Option.none();
          }
          const [stored, execution] = yield* readStep(run, group, key, EXECUTION_KEY);
          if (stored !== undefined) {
            return Option.some(yield* Effect.orDie(Schema.decodeEffect(StepExitJson)(stored.value)));
          }
          if (execution === undefined || isHeld(run, instance, execution)) {
            return Option.none();
          }
          const incarnation = incarnationOf(toExecution(execution).record);
          const id = stepJobId(group, name, attempt, incarnation);
          const child = yield* prepare(id);
          const parent = toJob(id, {
            _tag: 'Step',
            workflowName,
            executionId,
            deferredName,
            incarnation,
            jobQueue: child.queue,
          });
          // The two jobs have fixed ids, so a replay that asks again while they exist adds nothing. The outcome is
          // stored before the parent goes, so a replay that finds neither job finds the outcome.
          const added = yield* durably(
            backend.addFlow({
              queue: queue.name,
              job: { ...parent, traceContext: yield* currentTraceContext },
              children: [{ queue: child.queue, job: child.job, onFailure: 'ignore', children: [] }],
            }),
          );
          if (added._tag === 'Added') {
            const { jobName, queue: childQueue } = child;
            yield* count(
              jobsDispatched,
              jobName === undefined ? { queue: childQueue } : { queue: childQueue, job: jobName },
            );
          }
          if (added._tag !== 'Conflict') {
            return Option.none();
          }
          // The step's job is there without the one that waits for it. That one is done, and has stored the outcome since
          // this looked, or someone removed it, and then nothing would ever tell how the step's job ends.
          const lost = new JobStepError({ queue: child.queue, jobId: id, reason: DETACHED_REASON });
          const text = yield* Effect.orDie(Schema.encodeEffect(StepExitJson)(Exit.fail(lost)));
          const first = yield* durably(storeStep(run, group, { key, value: text, ifVersion: 0 }, execution));
          return Option.some(yield* Effect.orDie(Schema.decodeEffect(StepExitJson)(first)));
        }),
    };

    return Context.make(WorkflowEngine.WorkflowEngine, engine).pipe(Context.add(JobStepRunner, jobStepRunner));
  });
}

function toRecord({ value }: Pick<StateEntry, 'value'>): ExecutionRecord {
  return JSON.parse(value) as ExecutionRecord;
}

function toExecution(entry: StateEntry): StoredExecution {
  return { record: toRecord(entry), version: entry.version };
}

/** The execution's state group, or a defect when its names cannot be stored. */
function groupFor(workflowName: string, executionId: string): Effect.Effect<string> {
  const group = groupOf(workflowName, executionId);
  const invalid = invalidName(group, MAX_GROUP_LENGTH);
  return invalid === undefined
    ? Effect.succeed(group)
    : Effect.die(new RangeError(`QueueWorkflowEngine: workflow name and execution id (${group}) ${invalid}`));
}

/** The state key built from a name, or a defect when the name cannot be stored. */
function keyFor(kind: string, name: string, toKey: (name: string) => string): Effect.Effect<string> {
  const invalid = invalidName(name, MAX_NAME_LENGTH);
  return invalid === undefined
    ? Effect.succeed(toKey(name))
    : Effect.die(new RangeError(`QueueWorkflowEngine: ${kind} name (${name}) ${invalid}`));
}

/** Tells one execution from an earlier one of the same id that was forgotten. Records from before it existed have none. */
function incarnationOf(record: ExecutionRecord): string {
  return record.id ?? '';
}

/** Whether a record is that of the execution a run is of, and not of one that was started since under the same id. */
function isOwnRecord(run: LocalRun, record: ExecutionRecord): boolean {
  return incarnationOf(record) === run.incarnation;
}

/**
 * A closed scope that Effect holds for abandoned, which it only does for the scope of an abandoned run. So this is such a
 * run, of nothing.
 */
const makeAbandonedScope: Effect.Effect<Scope.Scope> = Effect.gen(function* () {
  const workflow = Workflow.make('abandoned', { payload: {}, idempotencyKey: () => '' });
  const instance = WorkflowEngine.WorkflowInstance.initial(workflow, '');
  instance.abandoned = true;
  yield* Effect.exit(Workflow.intoResult(Effect.interrupt)).pipe(
    Effect.provideService(WorkflowEngine.WorkflowInstance, instance),
  );
  return instance.scope;
});

/**
 * Lets a call to the store that a run must not be interrupted in end, with None, once the run's job is taken away: a
 * store that went silent never answers it, and the run would hold up a shutdown and keep its worker's slot.
 */
function unlessAbandoned(instance: WorkflowEngine.WorkflowInstance['Service'] | undefined) {
  const isAbandoned = Effect.sync(() => instance?.abandoned === true);
  return <A>(effect: Effect.Effect<A>): Effect.Effect<Option.Option<A>> =>
    Effect.raceFirst(
      Effect.asSome(effect),
      Effect.sleep(ABANDONED_CHECK).pipe(
        Effect.andThen(isAbandoned),
        Effect.repeat({ until: (abandoned) => abandoned }),
        Effect.as(Option.none()),
      ),
    );
}

/**
 * Effect interrupts a child when the instance that started it is marked interrupted. Inside `DurableDeferred.into` and
 * `raceAll` that is a copy of the run's, which the engine marks, so the copy is made to follow it. An activity's instance
 * has a scope of its own, and is left alone.
 */
function shareInterrupted(
  copy: WorkflowEngine.WorkflowInstance['Service'],
  instance: WorkflowEngine.WorkflowInstance['Service'],
): void {
  if (copy.scope === instance.scope) {
    Object.defineProperty(copy, 'interrupted', { get: () => instance.interrupted, configurable: true });
  }
}

/** The keys of a run's history that hold the result of a step. */
function resultKeysOf(history: LocalRun['history']): Set<string> {
  return new Set(
    [...history]
      .filter(([key, { value }]) => key !== EXECUTION_KEY && key !== PAYLOAD_KEY && value !== CHILD_STARTED)
      .map(([key]) => key),
  );
}

/**
 * Stops a run for an unsafe interrupt, which is stored already. A replay first gets to the end of what the execution had
 * done, as only then are its compensations known. It starts nothing new meanwhile. Some results are never read again (the
 * activity that won a race, say), so it is also stopped once it gets no further. A run whose body is over is left to
 * finish its compensations.
 */
function stopRun(run: LocalRun, fiber: Fiber.Fiber<unknown, unknown>): Effect.Effect<void> {
  return Effect.gen(function* () {
    let left = run.unread.size;
    let idle = 0;
    while (left > 0 && idle < REPLAY_CHECK.maxIdle && !run.isClosing) {
      yield* Effect.sleep(REPLAY_CHECK.intervalMs);
      idle = run.unread.size === left ? idle + 1 : 0;
      left = run.unread.size;
    }
    // The step whose result was read last has its turn to register its compensation.
    yield* Effect.yieldNow;
    if (run.isClosing) {
      run.isStoppedLate = fiber.pollUnsafe() === undefined;
      yield* Fiber.await(fiber);
    } else {
      run.instance.interrupted = true;
      yield* Fiber.interrupt(fiber);
    }
  });
}

/**
 * Lets the run's finalizers and compensations go no further than the first one that waits durably. The ones after it are
 * left to the run that finishes it: running them now would run them in each run until then, and before their turn.
 * Returns whether there are any.
 */
function closeUpToWait(run: LocalRun): boolean {
  const { scope } = run.runScope;
  if (scope.state._tag !== 'Open') {
    return false;
  }
  const { finalizer, finalizerKey = {}, finalizers } = scope.state;
  const all = finalizers ?? (finalizer === undefined ? [] : [[finalizerKey, finalizer] as const]);
  const wrapped: NonNullable<Scope.State.Open['finalizers']> = new Map();
  for (const [key, finalize] of all) {
    wrapped.set(key, (exit) =>
      Effect.onExit(
        Effect.suspend(() => finalize(exit)),
        (end) =>
          Effect.sync(() => {
            if (run.isWaitingToClose && Exit.hasInterrupts(end)) {
              run.runScope.isAbandoned = true;
            }
          }),
      ),
    );
  }
  scope.state = { _tag: 'Open', finalizerKey: undefined, finalizer: undefined, finalizers: wrapped };
  return wrapped.size > 0;
}

/**
 * Keeps trying until the store answers. Used inside a run, where a defect would be recorded as the workflow's
 * outcome: while the store is down the run's lock lapses and the queue hands the job to whoever reaches it next.
 */
function durably<A>(effect: Effect.Effect<A, QueueBackendError>): Effect.Effect<A> {
  return effect.pipe(
    Effect.tapError((error) => Effect.logWarning('Workflow state is unreachable; retrying', error)),
    Effect.retry(STORE_RETRY),
    Effect.orDie,
  );
}

/** A few quick tries, then a defect: a caller outside any workflow should hear that the store is down. */
function briefly<A>(effect: Effect.Effect<A, QueueBackendError>): Effect.Effect<A> {
  return effect.pipe(Effect.retry({ times: 2, schedule: Schedule.exponential('100 millis') }), Effect.orDie);
}

function persist<A>(effect: Effect.Effect<A, QueueBackendError>): Effect.Effect<A> {
  return Effect.flatMap(Effect.serviceOption(WorkflowEngine.WorkflowInstance), (instance) =>
    Option.isSome(instance) ? durably(effect) : briefly(effect),
  );
}

/** `undefined` (a void success, an error of nothing) is stored as `null`: JSON has no other way to keep it. */
function encodeExit(codec: ExitCodec, exit: Exit.Exit<unknown, unknown>): Effect.Effect<string> {
  const storable = Exit.mapBoth(exit, { onSuccess: (value) => value ?? null, onFailure: (error) => error ?? null });
  return Effect.orDie(Schema.encodeUnknownEffect(codec)(storable));
}

function decodeExit(codec: ExitCodec, text: string): Effect.Effect<Exit.Exit<unknown, unknown>> {
  return Effect.orDie(Schema.decodeEffect(codec)(text)) as Effect.Effect<Exit.Exit<unknown, unknown>>;
}

/**
 * A workflow's schemas may need services. They are in the context of whoever registered or called the workflow,
 * which `WorkflowEngine.Encoded` does not show in its types.
 */
function withServices<A>(
  effect: Effect.Effect<A, Schema.SchemaError, unknown>,
  context?: Context.Context<never>,
): Effect.Effect<A> {
  const provided = context === undefined ? effect : Effect.provideContext(effect, context);
  // oxlint-disable-next-line effecttsgo/unsafe-effect-type-assertion -- see above
  return Effect.orDie(provided as Effect.Effect<A, Schema.SchemaError>);
}

function cached<A>(compute: (workflow: Workflow.Any) => A): (workflow: Workflow.Any) => A {
  const cache = new WeakMap<Workflow.Any, A>();
  return (workflow) => {
    let value = cache.get(workflow);
    if (value === undefined) {
      value = compute(workflow);
      cache.set(workflow, value);
    }
    return value;
  };
}

const payloadCodec = cached((workflow) => Schema.fromJsonString(Schema.toCodecJson(workflow.payloadSchema)));

const resultCodec = cached((workflow) =>
  Schema.toCodecJson(Workflow.Result({ success: workflow.successSchema, error: workflow.errorSchema })),
);

function encodePayload(workflow: Workflow.Any, payload: object): Effect.Effect<string> {
  return withServices(Schema.encodeUnknownEffect(payloadCodec(workflow))(payload));
}

function decodePayload(registration: Registration, text: string): Effect.Effect<object> {
  return withServices(
    Schema.decodeEffect(payloadCodec(registration.workflow))(text) as Effect.Effect<
      object,
      Schema.SchemaError,
      unknown
    >,
    registration.context,
  );
}

function encodeResult(registration: Registration, result: Workflow.Result<unknown, unknown>): Effect.Effect<unknown> {
  return withServices(Schema.encodeUnknownEffect(resultCodec(registration.workflow))(result), registration.context);
}

function decodeResult(workflow: Workflow.Any, encoded: unknown): Effect.Effect<Workflow.Result<unknown, unknown>> {
  return withServices(Schema.decodeUnknownEffect(resultCodec(workflow))(encoded));
}

/**
 * Ends a run, or an activity in it, that suspended. Whatever it holds in this process is released, but its workflow
 * finalizers and compensations are skipped: the execution is not over, and the run that completes it rebuilds them by
 * replaying.
 */
function releaseSuspended(runScope: RunScope): Effect.Effect<void> {
  return Effect.suspend(() => {
    runScope.isAbandoned = true;
    return Scope.close(runScope.scope, Exit.void);
  });
}
