import { JobFlow, JobQueue, JobState, QueueBackend, QueueMonitor } from '@trendcapital/effect-queue';
import type { FlowTree, JobRecord, QueueOverview, RecordSearch } from '@trendcapital/effect-queue';
import { Effect, Option, Schema, Stream } from 'effect';
import { DASHBOARD_ACTIONS } from './action.definition.ts';
import { condense, RANGES, sumSeries, toSeries } from './activity.util.ts';
import type {
  ActivityResponse,
  ConfigResponse,
  FlowNode,
  FlowResponse,
  JobResponse,
  JobsResponse,
  LanesResponse,
  OverviewResponse,
  QueueResponse,
  QueueRow,
  SchedulesResponse,
  WorkflowsResponse,
} from './api.type.ts';
import { canSee } from './dashboard-options.type.ts';
import type { DashboardAccess, Redact } from './dashboard-options.type.ts';
import {
  cut,
  nameOf,
  STORED_PARTS,
  toAttempt,
  toJobDetail,
  toJobRow,
  toScheduleRow,
  wholePart,
} from './job-view.util.ts';
import { RefusedError } from './request.util.ts';
import type { Query } from './request.util.ts';
import { fileResponse, jsonResponse } from './response.util.ts';
import type { SharedReads } from './shared-read.util.ts';

/** The most queues that one page shows and one request reads. Others are found by a part of their name. */
const MAX_QUEUES = 500;
const MAX_ACTIVE_SERIES = 200;
const SERIES_CONCURRENCY = 4;
/** What a page of jobs may read of payloads before it ends early. The store gives whole jobs, whatever their size. */
const MAX_PAGE_CHARACTERS = 2_000_000;
/** The jobs read first, to learn how big they are. */
const FIRST_JOBS = 10;
const MAX_JOBS = 100;
/** A search looks at 1,000 jobs at a time. This is how often one request goes on when it has not found enough. */
const MAX_SEARCHES = 5;
const MAX_LOG_LINES = 200;
const MAX_WORKERS = 200;
const PAGE_SIZE = 50;
const FLOW = { depth: 8, maxChildren: 50, maxJobs: 150 } as const;
const MAX_LEVELS_UP = 20;

const STATES = Object.values(JobState);

export type ReadContext = {
  readonly backend: QueueBackend['Service'];
  readonly reads: SharedReads;
  readonly redact: Redact;
  readonly access: DashboardAccess;
  readonly title: string;
  readonly refreshMs: number;
  readonly query: Query;
  readonly parameters: URLSearchParams;
};

type Read = (context: ReadContext) => Effect.Effect<Response, unknown>;

/** The queue that a request names, if it may see it. */
export function queueOf({ access }: Pick<ReadContext, 'access'>, name: string): string {
  if (!canSee(access, name)) {
    // As if there were none: it is not for them to know.
    throw new RefusedError({ status: 404, message: 'there is no such queue' });
  }
  return name;
}

/** Everything that the page can ask for, by the name after `api/`. */
export const READS: Readonly<Record<string, Read>> = {
  config: ({ access, refreshMs, title }) => {
    const config: ConfigResponse = { title, refreshMs, actions: access.actions ?? DASHBOARD_ACTIONS };
    return Effect.succeed(jsonResponse(config));
  },
  overview: (context) => Effect.map(readOverview(context), (overview) => jsonResponse(overview)),
  activity: (context) => Effect.map(readActivity(context), (activity) => jsonResponse(activity)),
  queue: (context) => shared(context, 'queue', readQueue),
  jobs: (context) => shared(context, 'jobs', readJobs),
  job: (context) => shared(context, 'job', readJob, hideParent),
  logs: (context) => shared(context, 'logs', readLogs),
  flow: (context) => Effect.map(readFlow(context), (flow) => jsonResponse(flow)),
  lanes: (context) => shared(context, 'lanes', readLanes),
  schedules: (context) => shared(context, 'schedules', readSchedules),
  workflows: (context) => shared(context, 'workflows', readWorkflows),
  value: downloadValue,
};

/**
 * Answers a request about one queue. What is read is the same for everyone who may ask it, but for what `restrict` leaves
 * out. `read` makes no shared read itself.
 */
function shared<A>(
  context: ReadContext,
  name: string,
  read: (context: ReadContext, queue: string) => Effect.Effect<A, unknown>,
  restrict: (value: A, access: DashboardAccess) => A = (value) => value,
): Effect.Effect<Response, unknown> {
  return Effect.suspend(() => {
    const queue = queueOf(context, context.query.required('queue'));
    context.parameters.sort();
    return Effect.map(
      context.reads.read(
        `${name}?${context.parameters.toString()}`,
        Effect.suspend(() => read(context, queue)),
      ),
      (value) => jsonResponse(restrict(value, context.access)),
    );
  });
}

/** The parent of a job can be on a queue that is not to be known of. */
function hideParent(response: JobResponse, access: DashboardAccess): JobResponse {
  const { parent } = response.job;
  return parent === undefined || canSee(access, parent.queue)
    ? response
    : { ...response, job: { ...response.job, parent: undefined } };
}

function withBackend<A, E>({ backend }: ReadContext, effect: Effect.Effect<A, E, QueueBackend>): Effect.Effect<A, E> {
  return Effect.provideService(effect, QueueBackend, backend);
}

/** The rows of the queues that a request may see and asks for, and how many more there are. */
function readRows(context: ReadContext) {
  return Effect.gen(function* () {
    const { access, backend, query, reads } = context;
    const all = yield* reads.read('queues', backend.getQueues);
    const filter = query.text('filter')?.toLowerCase() ?? '';
    const names = all.filter((name) => canSee(access, name) && name.toLowerCase().includes(filter));
    const selected = names.slice(0, MAX_QUEUES);
    const key = selected.length === all.length ? 'rows' : `rows:${selected.join('\n')}`;
    const { now, rows } = yield* reads.read(
      key,
      Effect.all({ rows: rowsOf(context, selected), now: timeOf(context, selected[0]) }, { concurrency: 2 }),
    );
    return { now, rows, omitted: names.length - selected.length };
  });
}

/** The store's time, which is not that of the browser. */
function timeOf({ backend }: ReadContext, queue: string | undefined) {
  return queue === undefined ? Effect.sync(() => Date.now()) : backend.time(queue);
}

function rowsOf(context: ReadContext, queues: ReadonlyArray<string>) {
  return Effect.gen(function* () {
    const [overviews, alive] = yield* withBackend(
      context,
      Effect.all([QueueMonitor.overviews({ queues }), QueueMonitor.workers({ queues })], { concurrency: 2 }),
    );
    const counts = new Map<string, number>();
    for (const { queue } of alive) {
      counts.set(queue, (counts.get(queue) ?? 0) + 1);
    }
    return overviews.map((overview) => toQueueRow(overview, counts.get(overview.queue) ?? 0));
  });
}

function toQueueRow(
  { counts, ended, isPaused, limits, oldestWaitingMs, queue, version }: QueueOverview,
  workers: number,
) {
  const row: QueueRow = {
    name: queue,
    counts,
    isPaused,
    limits,
    oldestWaitingMs,
    workers,
    isCounting: ended !== undefined,
    version,
  };
  return row;
}

function readOverview(context: ReadContext): Effect.Effect<OverviewResponse, unknown> {
  return Effect.map(readRows(context), ({ now, omitted, rows }) => ({
    now,
    queues: rows,
    omitted,
  }));
}

function readActivity(context: ReadContext): Effect.Effect<ActivityResponse, unknown> {
  return Effect.gen(function* () {
    const { rows } = yield* readRows(context);
    const counting = rows.filter(({ isCounting }) => isCounting).map(({ name }) => name);
    const selected = counting.slice(0, MAX_ACTIVE_SERIES);
    // One read for all of them: apart they would push each other, and everything else, out of what is kept.
    const series = yield* context.reads.read(
      `series:${selected.join('\n')}`,
      Effect.forEach(selected, (queue) => seriesOf(context, queue, 60), { concurrency: SERIES_CONCURRENCY }),
    );
    const present = series.flatMap((each, i) => (each === undefined ? [] : [[selected[i] ?? '', each] as const]));
    return {
      total: sumSeries(present.map(([, each]) => each)),
      queues: Object.fromEntries(present.map(([queue, { buckets }]) => [queue, condense(buckets, 5)])),
      omitted: counting.length - selected.length,
    };
  });
}

function seriesOf(context: ReadContext, queue: string, minutes: number) {
  return Effect.gen(function* () {
    const counts = yield* withBackend(context, QueueMonitor.minuteCounts(queue, { last: minutes * 60_000 }));
    const last = counts?.minutes.at(-1);
    return counts === undefined || last === undefined
      ? undefined
      : toSeries(counts, minutes, RANGES.get(minutes) ?? 1, last.startsAt);
  });
}

function readQueue(context: ReadContext, queue: string): Effect.Effect<QueueResponse, unknown> {
  return Effect.gen(function* () {
    const { backend, query } = context;
    const names = yield* backend.getQueues;
    if (!names.includes(queue)) {
      return yield* new RefusedError({ status: 404, message: 'there is no such queue' });
    }
    const range = query.integer('minutes', 60, 10_080);
    const { activity, lanes, now, overviews, rateLimitDelayMs, workers, workflows } = yield* Effect.all(
      {
        now: backend.time(queue),
        overviews: withBackend(context, QueueMonitor.overviews({ queues: [queue] })),
        workers: backend.getWorkers([queue]),
        rateLimitDelayMs: backend.getRateLimitDelay(queue),
        lanes: backend.listLanes(queue, { limit: 1 }),
        // The engine's name for the record of an execution.
        workflows: backend.listState(queue, { key: 'execution', limit: 1 }),
        activity: seriesOf(context, queue, RANGES.has(range) ? range : 60),
      },
      { concurrency: SERIES_CONCURRENCY },
    );
    const [overview] = overviews;
    if (overview === undefined) {
      return yield* Effect.die(new Error('the store has no overview of a queue that it lists'));
    }
    return {
      now,
      queue: toQueueRow(overview, workers.length),
      workers: workers.slice(0, MAX_WORKERS),
      rateLimitDelayMs,
      hasWorkflows: workflows.groups.length > 0,
      hasLanes: lanes.length > 0 || overview.limits.perLane !== undefined,
      activity,
      ended: overview.ended,
    };
  });
}

function readLanes(context: ReadContext, name: string): Effect.Effect<LanesResponse, unknown> {
  const queue = JobQueue.define({ name, payload: Schema.Unknown });
  const lane = context.query.text('lane');
  return withBackend<LanesResponse, unknown>(
    context,
    lane === undefined
      ? queue.listLanes({ after: context.query.text('cursor'), limit: PAGE_SIZE })
      : Effect.map(queue.getLane(lane), (found) => ({ lanes: [found], next: undefined })),
  );
}

/** What a request searches jobs by. */
function searchOf({ parameters, query }: ReadContext): Omit<RecordSearch, 'limit' | 'cursor' | 'order'> {
  const fields = parameters.getAll('metadata').map((pair): readonly [string, string] => {
    const at = pair.indexOf('=');
    if (at < 1) {
      throw new RefusedError({ status: 400, message: 'metadata must be field=value' });
    }
    return [pair.slice(0, at), pair.slice(at + 1)];
  });
  const name = query.text('name');
  return {
    state: query.oneOf('state', STATES),
    name: name === '' ? undefined : name,
    metadata: fields.length === 0 ? undefined : Object.fromEntries(fields),
    createdAfter: query.integer('after', undefined, Number.MAX_SAFE_INTEGER),
    createdBefore: query.integer('before', undefined, Number.MAX_SAFE_INTEGER),
  };
}

/** The states that are listed with the last to happen first. The others begin with the next to run. */
const NEWEST_FIRST: ReadonlySet<JobState | undefined> = new Set([
  undefined,
  JobState.COMPLETED,
  JobState.FAILED,
  JobState.CANCELLED,
]);

function readJobs(context: ReadContext, queue: string): Effect.Effect<JobsResponse, unknown> {
  return Effect.gen(function* () {
    const { backend, query, redact } = context;
    const search = searchOf(context);
    const hasIndex = search.name !== undefined || search.metadata !== undefined;
    const order =
      query.oneOf('order', ['asc', 'desc']) ?? (hasIndex || NEWEST_FIRST.has(search.state) ? 'desc' : 'asc');
    const wanted = Math.max(1, query.integer('limit', PAGE_SIZE, MAX_JOBS));
    const jobs: Array<JobRecord> = [];
    let cursor = query.text('cursor');
    let characters = 0;
    let limit = Math.min(FIRST_JOBS, wanted);
    for (let i = 0; i < MAX_SEARCHES; i++) {
      const page = yield* backend.search(queue, { ...search, order, limit, cursor });
      jobs.push(...page.jobs);
      cursor = page.next;
      characters += page.jobs.reduce((sum, { data, result = '' }) => sum + data.length + result.length, 0);
      if (cursor === undefined || jobs.length >= wanted || characters >= MAX_PAGE_CHARACTERS) {
        break;
      }
      const each = Math.max(1, characters / Math.max(1, jobs.length));
      limit = Math.max(1, Math.min(wanted - jobs.length, Math.floor((MAX_PAGE_CHARACTERS - characters) / each)));
    }
    return { now: yield* backend.time(queue), jobs: jobs.map((job) => toJobRow(job, queue, redact)), next: cursor };
  });
}

function getRecord({ backend }: ReadContext, queue: string, id: string) {
  return Effect.flatMap(
    backend.getJob(queue, id),
    Option.match({
      onNone: () => Effect.fail(new RefusedError({ status: 404, message: 'there is no such job' })),
      onSome: Effect.succeed,
    }),
  );
}

function readJob(context: ReadContext, queue: string): Effect.Effect<JobResponse, unknown> {
  return Effect.gen(function* () {
    const { backend, query, redact } = context;
    const id = query.required('id');
    const record = yield* getRecord(context, queue, id);
    const { attempts, children, first, now } = yield* Effect.all(
      {
        now: backend.time(queue),
        attempts: backend.getAttempts(queue, id),
        children: backend.getChildPage(queue, id, { from: 0, limit: 1 }),
        first: backend.getLogs(queue, id, { offset: 0, limit: 1 }),
      },
      { concurrency: SERIES_CONCURRENCY },
    );
    const { job, redactor } = toJobDetail(record, queue, redact);
    const offset = Math.max(0, first.total - MAX_LOG_LINES);
    const logs = first.total === 0 ? first : yield* backend.getLogs(queue, id, { offset, limit: MAX_LOG_LINES });
    return {
      now,
      job,
      attempts: attempts.map((attempt) => toAttempt(attempt, redactor)),
      logs: { ...logs, offset, lines: logs.lines.map((line) => ({ ...line, text: redactor.text(line.text, 'log') })) },
      children: children.counts,
    };
  });
}

function readLogs(context: ReadContext, queue: string) {
  return Effect.gen(function* () {
    const { backend, query, redact } = context;
    const id = query.required('id');
    const name = nameOf(yield* getRecord(context, queue, id));
    const offset = query.integer('offset', 0, Number.MAX_SAFE_INTEGER);
    const logs = yield* backend.getLogs(queue, id, { offset, limit: MAX_LOG_LINES });
    const lines = logs.lines.map((line) => {
      const text = redact(line.text, { queue, part: 'log', name });
      return { ...line, text: typeof text === 'string' ? text : '' };
    });
    return { ...logs, offset, lines };
  });
}

/** From a job up to the root of its flow, and down again to every job in it. */
function readFlow(context: ReadContext): Effect.Effect<FlowResponse, unknown> {
  return Effect.gen(function* () {
    const { backend, query, reads } = context;
    const queue = queueOf(context, query.required('queue'));
    const id = query.required('id');
    const { hasMoreAbove, tree } = yield* reads.read(
      `flow:${JSON.stringify([queue, id])}`,
      Effect.gen(function* () {
        let root = { queue, id };
        let { parent } = yield* getRecord(context, queue, id);
        for (let level = 0; parent !== undefined && level < MAX_LEVELS_UP; level++) {
          const above = Option.getOrUndefined(yield* backend.getJob(parent.queue, parent.id));
          if (above === undefined) {
            break;
          }
          root = parent;
          ({ parent } = above);
        }
        const found = yield* withBackend(context, JobFlow.getFlow({ name: root.queue }, root.id, FLOW));
        return { hasMoreAbove: parent !== undefined, tree: Option.getOrUndefined(found) };
      }),
    );
    if (tree === undefined) {
      return yield* new RefusedError({ status: 404, message: 'there is no such job' });
    }
    return { root: toFlowNode(context, tree), hasMoreAbove };
  });
}

function toFlowNode(context: ReadContext, tree: FlowTree): FlowNode {
  const { children, counts, id, job, outcome, queue } = tree;
  const isVisible = canSee(context.access, queue);
  const record = isVisible ? job : undefined;
  const name = record && nameOf(record);
  const reason = isVisible ? (record?.failedReason ?? outcome?.failedReason) : undefined;
  const text = reason === undefined ? undefined : context.redact(reason, { queue, part: 'reason', name });
  return {
    queue: isVisible ? queue : '',
    id: isVisible ? id : '',
    name,
    state: record?.state ?? (outcome?.state as FlowNode['state'] | undefined) ?? 'pending',
    onFailure: outcome?.onFailure,
    isStored: record !== undefined,
    failedReason: typeof text === 'string' ? cut(text, 300) : undefined,
    children: isVisible ? children.map((child) => toFlowNode(context, child)) : [],
    omitted: isVisible ? counts.pending + counts.completed + counts.failed - children.length : 0,
  };
}

function readSchedules(context: ReadContext, queue: string): Effect.Effect<SchedulesResponse, unknown> {
  return Effect.gen(function* () {
    const { backend, query, redact } = context;
    const records = yield* backend.listSchedules(queue, { after: query.text('cursor'), limit: PAGE_SIZE + 1 });
    const page = records.slice(0, PAGE_SIZE);
    return {
      now: yield* backend.time(queue),
      schedules: page.map((record) => toScheduleRow(record, queue, redact)),
      next: records.length > PAGE_SIZE ? page.at(-1)?.id : undefined,
    };
  });
}

function readWorkflows(context: ReadContext, queue: string): Effect.Effect<WorkflowsResponse, unknown> {
  return Effect.gen(function* () {
    // Loaded here because it brings Effect's workflow modules, which most stores have no use for.
    const { QueueWorkflowEngine } = yield* Effect.promise(
      async () => await import('@trendcapital/effect-queue/workflow'),
    );
    const found = yield* withBackend(
      context,
      QueueWorkflowEngine.listExecutions({ name: queue, after: context.query.text('cursor') }).pipe(
        Stream.take(PAGE_SIZE + 1),
        Stream.runCollect,
      ),
    );
    const page = found.slice(0, PAGE_SIZE);
    return {
      now: yield* context.backend.time(queue),
      executions: page.map(({ executionId, startedAt, status, workflowName }) => ({
        executionId,
        startedAt,
        status,
        workflowName,
      })),
      next: found.length > PAGE_SIZE ? page.at(-1)?.cursor : undefined,
    };
  });
}

/** A whole value of a job as a file. The page shows the start of a long one. */
function downloadValue(context: ReadContext): Effect.Effect<Response, unknown> {
  return Effect.gen(function* () {
    const queue = queueOf(context, context.query.required('queue'));
    const id = context.query.required('id');
    const part = context.query.oneOf('part', STORED_PARTS) ?? 'payload';
    const record = yield* getRecord(context, queue, id);
    const text = wholePart(record, part, queue, context.redact);
    return text === undefined
      ? yield* new RefusedError({ status: 404, message: `the job has no ${part}` })
      : fileResponse(text, `${id}-${part}.json`);
  });
}
