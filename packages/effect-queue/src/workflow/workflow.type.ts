/** Why an execution is asked to run again. */
export enum WakeMode {
  /** Someone asked for it: a start, a resume or an interrupt. It also re-runs an execution suspended by a failure. */
  EXPLICIT = 'explicit',
  /** Something the execution waits for finished: a timer, a deferred, a child. */
  AUTOMATIC = 'automatic',
}

export enum InterruptMode {
  /** Takes effect once the execution would suspend, and runs its compensations. */
  SAFE = 'safe',
  /** Takes effect at the end of the run, whatever its outcome. */
  UNSAFE = 'unsafe',
}

export type ExecutionRef = {
  readonly workflowName: string;
  readonly executionId: string;
};

/**
 * - `running`: a run is in progress, or asked for and not started yet.
 * - `suspended`: it waits for a timer, a deferred, a child or a job.
 * - `suspended-on-failure`: a `Workflow.SuspendOnFailure` workflow failed. It waits for a `resume`.
 * - `succeeded`, `failed`, `interrupted`: it is over.
 */
export type ExecutionStatus = 'running' | 'suspended' | 'suspended-on-failure' | 'succeeded' | 'failed' | 'interrupted';

export type ExecutionSummary = ExecutionRef & {
  readonly status: ExecutionStatus;
  /** When it was started, in epoch milliseconds by the clock of the process that did. */
  readonly startedAt: number | undefined;
  /** Pass it back as `after` to list the executions that were started before this one. */
  readonly cursor: string;
};

/** What the engine stores for one execution, under the `execution` key of its state group. */
export type ExecutionRecord = {
  /**
   * Made when the execution is first stored. An execution that is forgotten and started again gets another, which is
   * how a timer set for the earlier one is told apart. Optional only for records stored before it existed.
   */
  readonly id?: string | undefined;
  /** Tells where the workflow's name ends in the group's. Optional only for records stored before it existed. */
  readonly workflowName?: string | undefined;
  /** Executions woken when this one completes. */
  readonly parents: ReadonlyArray<ExecutionRef>;
  readonly interrupt?: InterruptMode | undefined;
  /**
   * Set once the workflow's body is over, or an interrupt took effect: the keys of the results that it had looked for in
   * vain. A later run, which rebuilds and carries on the finalizers and compensations, does not find them, whatever is
   * stored under them since. Otherwise the workflow would go on, and could succeed with some of its compensations done.
   */
  readonly withheld?: ReadonlyArray<string> | undefined;
  /** A run was asked for and no run has picked the request up yet. */
  readonly wake?: WakeMode | undefined;
  /**
   * Numbers the job that performs the execution's next runs. It moves on when a run ends with nothing left to do, so
   * a wake that arrives after that gets a new job instead of being taken for a duplicate of the one finishing.
   */
  readonly generation: number;
  /** Token of the run in progress. A job that finds one it does not own takes over from a run that never finished. */
  readonly run?: string | undefined;
  /** The latest run's `Workflow.Result`, JSON-encoded with the workflow's schemas. */
  readonly result?: unknown;
};
