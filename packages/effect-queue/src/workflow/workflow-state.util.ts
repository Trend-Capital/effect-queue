import { WakeMode } from './workflow.type.ts';
import type { ExecutionRecord, ExecutionRef, ExecutionStatus } from './workflow.type.ts';

export const EXECUTION_KEY = 'execution';
export const PAYLOAD_KEY = 'payload';

/**
 * Limits that keep every job id built from a group and a name under the 512 characters a job id may have. A name is
 * what the engine is given for an activity, a deferred or a clock: Effect derives some from the ones in user code
 * (`DurableClock/<name>`, `Activity.retry/<name>/<attempt>`), and 300 leaves room for those around a name of 255.
 */
export const MAX_GROUP_LENGTH = 200;
export const MAX_NAME_LENGTH = 300;

const INCARNATION_SUFFIX_LENGTH = 4;

const RUN_JOB = /^run\/(\d+)\/(.+)$/s;

/** The state group of an execution. Workflow names are part of it, so two workflows may use the same execution id. */
export function groupOf(workflowName: string, executionId: string): string {
  return `${workflowName}/${executionId}`;
}

export function activityKey(name: string, attempt: number): string {
  return `activity/${name}/${attempt}`;
}

export function deferredKey(name: string): string {
  return `deferred/${name}`;
}

/** Where a workflow notes, in its own group, a child it started. `childGroup` is the child's state group. */
export function childKeyOf(childGroup: string): string {
  return `child/${childGroup}`;
}

/** The note for a child that was started and whose result its parent has not seen yet. A result is never empty. */
export const CHILD_STARTED = '';

export function runJobId(group: string, generation: number): string {
  return `run/${generation}/${group}`;
}

/** The group a run job belongs to, or undefined when `jobId` is not a run job's. */
export function groupOfRunJob(jobId: string): string | undefined {
  return RUN_JOB.exec(jobId)?.[2];
}

/** `incarnation` is the id of the execution record, so a timer of a forgotten execution is not its successor's. */
export function clockJobId(group: string, clockName: string, incarnation: string): string {
  return `clock/${group}/${clockName}/${incarnation}`;
}

/** The id of a step's job, and of the engine's job that waits for it: they are on different queues. */
export function stepJobId(group: string, stepName: string, attempt: number, incarnation: string): string {
  return `step/${group}/${stepName}/${attempt}/${incarnation}`;
}

export function expireJobId(group: string, incarnation: string): string {
  return `expire/${group}/${incarnation}`;
}

/** Why `name` cannot be stored as (part of) a state key or job id, or undefined when it can. */
export function invalidName(name: string, maxLength: number): string | undefined {
  if (typeof name !== 'string' || name.length === 0 || !name.isWellFormed()) {
    return 'must be a non-empty, well-formed string';
  }
  if (name.length > maxLength) {
    return `must be at most ${maxLength} characters, got ${name.length}`;
  }
  if (name.includes('\u0000')) {
    return 'must not contain a NUL character';
  }
  return undefined;
}

/** An explicit wake outranks an automatic one. */
export function mergeWake(current: WakeMode | undefined, mode: WakeMode): WakeMode {
  return current === WakeMode.EXPLICIT ? current : mode;
}

/** Whether an encoded `Workflow.Result` is `Complete`: the execution is over and never runs again. */
export function isComplete(result: unknown): boolean {
  return tagOf(result) === 'Complete';
}

/**
 * Whether a wake of `mode` should leave an execution with this latest result alone: a complete one always, and one
 * that a failure suspended (`SuspendOnFailure`) unless someone asks for it explicitly.
 */
export function isUnwakeable(result: unknown, mode: WakeMode): boolean {
  if (isComplete(result)) {
    return true;
  }
  return mode === WakeMode.AUTOMATIC && tagOf(result) === 'Suspended' && Reflect.get(Object(result), 'failed') === true;
}

/**
 * The execution a state group is for. A workflow's name may contain the `/` that ends it, so the record says which it
 * is; without that, it is taken to end at the first.
 */
export function executionOf(group: string, record: ExecutionRecord): ExecutionRef {
  const workflowName = record.workflowName ?? group.slice(0, group.indexOf('/'));
  return { workflowName, executionId: group.slice(workflowName.length + 1) };
}

export function statusOf({ result, run, wake }: ExecutionRecord): ExecutionStatus {
  if (!isComplete(result)) {
    if (run !== undefined || wake !== undefined || result === undefined) {
      return 'running';
    }
    return isUnwakeable(result, WakeMode.AUTOMATIC) ? 'suspended-on-failure' : 'suspended';
  }
  const exit: unknown = Reflect.get(Object(result), 'exit');
  if (tagOf(exit) === 'Success') {
    return 'succeeded';
  }
  const cause: unknown = Reflect.get(Object(exit), 'cause');
  const isInterrupted =
    Array.isArray(cause) && cause.length > 0 && cause.every((reason) => tagOf(reason) === 'Interrupt');
  return isInterrupted ? 'interrupted' : 'failed';
}

/** An execution record's id: short, and unique among the executions that ever had one execution id. */
export function incarnationId(now: number, random: number): string {
  return `${now.toString(36)}${Math.floor(random * 36 ** INCARNATION_SUFFIX_LENGTH)
    .toString(36)
    .padStart(INCARNATION_SUFFIX_LENGTH, '0')}`;
}

/** The time an execution record's id was made. */
export function startedAtOf(id: string | undefined): number | undefined {
  const startedAt = Number.parseInt((id ?? '').slice(0, -INCARNATION_SUFFIX_LENGTH), 36);
  return Number.isNaN(startedAt) ? undefined : startedAt;
}

function tagOf(result: unknown): unknown {
  return typeof result === 'object' && result !== null ? Reflect.get(result, '_tag') : undefined;
}
