/** What must hold after a chaos run, from the store, its events and what the processes wrote down. */
import { RedisClient, SQL } from 'bun';
import { Effect, Option } from 'effect';
import type { Schema } from 'effect';
import fs from 'node:fs';
import path from 'node:path';
import type { QueueBackend, QueueBackendError } from '../../src/backend/queue-backend.service.ts';
import type { QueueEvent } from '../../src/job/job.type.ts';
import { JobState, QueueEventType } from '../../src/job/job.type.ts';
import {
  FIRST_LANE_LIMITS,
  LANE_CONCURRENCY,
  LANES,
  LIMITED_CONCURRENCY,
  LIMITED_RATE,
  SHUTDOWN_MS,
} from './chaos.fixture.ts';
import type { ChaosQueues, ChaosStore, JournalLine } from './chaos.fixture.ts';

export type ChaosReport = {
  readonly run: string;
  /** Empty if everything held. */
  readonly violations: ReadonlyArray<string>;
  readonly facts: Readonly<Record<string, unknown>>;
};

export type ChaosRemains = {
  readonly run: string;
  readonly store: ChaosStore;
  readonly url: string;
  readonly queues: ChaosQueues;
  readonly events: ReadonlyMap<string, ReadonlyArray<QueueEvent>>;
  readonly journals: string;
  readonly exits: ReadonlyArray<{ readonly process: number; readonly tookMs: number; readonly how: string }>;
  /** The processes that were there from the last fault to the end. */
  readonly survivors: ReadonlyArray<number>;
  readonly until: number;
  /** The server crashed and lost the history of events, which Postgres keeps in an unlogged table. */
  readonly hasLostEvents: boolean;
};

const ENDS: ReadonlySet<QueueEventType> = new Set([
  QueueEventType.COMPLETED,
  QueueEventType.FAILED,
  QueueEventType.CANCELLED,
]);
/** Of the same kind of finding, how many are listed. */
const LISTED = 5;
/** The keys on Redis of a queue whose jobs have all ended. The marker can have the wake-up that nobody was left for. */
const KEPT_KEYS: ReadonlySet<string> = new Set([
  'job:*',
  'logs:*',
  'attempts:*',
  'children:*',
  'completed',
  'failed',
  'cancelled',
  'events',
  'meta',
  'marker',
  // Limits stay for as long as the queue does.
  'lane-settings',
]);
/** Interrupting the jobs, telling the store, and closing the connections, while the store may be frozen. */
const MAX_STOP_MS = 20_000;

export function checkRun(
  remains: ChaosRemains,
): Effect.Effect<ChaosReport, QueueBackendError | Schema.SchemaError, QueueBackend> {
  const found = new Map<string, Array<string>>();
  const report = (kind: string, detail: string) => {
    const list = found.get(kind) ?? [];
    found.set(kind, list);
    list.push(detail);
  };
  const { events, exits, hasLostEvents, journals, queues, run } = remains;
  const lines = readJournals(journals);
  const facts: Record<string, unknown> = {};

  const finish = (): ChaosReport => {
    const violations = [...found].flatMap(([kind, details]) => [
      ...details.slice(0, LISTED).map((detail) => `${kind}: ${detail}`),
      ...(details.length > LISTED ? [`${kind}: ${details.length - LISTED} more`] : []),
    ]);
    return { run, violations, facts };
  };

  return Effect.gen(function* () {
    const byName = new Map(Object.entries(queues).map(([name, queue]) => [queue.name, name]));
    const nameOf = (queue: string) => byName.get(queue) ?? queue;

    if (!hasLostEvents) {
      checkEvents(events, nameOf, report);
      checkLimits(
        events.get(queues.limited.name) ?? [],
        { concurrency: LIMITED_CONCURRENCY, rate: LIMITED_RATE },
        'limited',
        report,
      );
      for (const lane of LANES) {
        checkLimits(
          (events.get(queues.lane.name) ?? []).filter(({ jobId }) => jobId?.endsWith(`-${lane}`)),
          lane === LANES[0] ? FIRST_LANE_LIMITS : { concurrency: LANE_CONCURRENCY },
          `lane ${lane}`,
          report,
        );
      }
      checkCompletions(lines, events, nameOf, report);
    }
    checkRuns(lines, nameOf, report);
    checkSlots(lines, nameOf, report);
    checkAwaits(remains, lines, nameOf, report);
    checkLogs(journals, facts, report);

    for (const { how, process, tookMs } of exits) {
      if (how === 'did not stop' || tookMs > MAX_STOP_MS) {
        report('slow to stop', `process ${process}: ${how} after ${tookMs} ms`);
      }
    }
    facts['longestStopMs'] = Math.max(0, ...exits.map(({ tookMs }) => tookMs));

    const ends = new Map<string, number>();
    for (const [queueName, queue] of Object.entries(queues)) {
      const counts = yield* queue.getCounts();
      for (const state of [JobState.WAITING, JobState.DELAYED, JobState.ACTIVE, JobState.WAITING_CHILDREN]) {
        if (counts[state] > 0) {
          const stuck = yield* queue.getJobs(state, { limit: 3 });
          for (const { id } of stuck.jobs) {
            const own = (events.get(queue.name) ?? []).filter(({ jobId }) => jobId === id);
            const history = own
              .map(({ detail, type }) => (detail === undefined ? type : `${type}(${detail})`))
              .join(' ');
            const paused = (yield* queue.isPaused()) ? ', and the queue is paused' : '';
            report('stuck', `${queueName} ${id} is ${state} (${counts[state]} are${paused}): ${history}`);
          }
        }
        ends.set(state, (ends.get(state) ?? 0) + counts[state]);
      }
      for (const state of [JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED]) {
        ends.set(state, (ends.get(state) ?? 0) + counts[state]);
      }
    }
    facts['jobs'] = Object.fromEntries(ends);

    // Every dispatch that was answered is stored in a final state, or is accounted for.
    const answered = new Set(lines.flatMap((line) => (line.type === 'dispatched' ? [`${line.queue} ${line.id}`] : [])));
    facts['dispatched'] = answered.size;
    let unanswered = 0;
    const removed = new Set(
      lines.flatMap((line) => (line.type === 'control' && line.what === 'remove' ? [`${line.queue} ${line.id}`] : [])),
    );
    for (const line of lines) {
      if (line.type !== 'dispatch') {
        continue;
      }
      const queue = Object.values(queues).find(({ name }) => name === line.queue);
      const job = Option.getOrUndefined(yield* (queue ?? queues.task).getJob(line.id));
      const own = (events.get(line.queue) ?? []).filter(({ jobId }) => jobId === line.id);
      const isRemoved =
        own.some(({ type }) => type === QueueEventType.REMOVED) || removed.has(`${line.queue} ${line.id}`);
      if (!answered.has(`${line.queue} ${line.id}`)) {
        unanswered++;
        continue;
      }
      if (job === undefined && !isRemoved) {
        report('lost job', `${nameOf(line.queue)} ${line.id}: ${own.map(({ type }) => type).join(' ')}`);
      }
      if (job?.state === JobState.COMPLETED && job.result !== undefined) {
        const { result } = job;
        if (result.label !== line.id) {
          report('wrong result', `${nameOf(line.queue)} ${line.id} has that of ${result.label}`);
        }
        const isDone = lines.some(
          (other) =>
            other.type === 'end' &&
            other.queue === line.queue &&
            other.id === line.id &&
            other.run === result.run &&
            other.how === 'done',
        );
        if (!isDone) {
          report('result of a run that did not end', `${nameOf(line.queue)} ${line.id}, run ${result.run}`);
        }
      }
    }
    facts['unanswered'] = unanswered;

    const left = yield* Effect.promise(async () => await listLeft(remains));
    facts['left'] = left.kinds;
    for (const strange of left.strange) {
      report('left behind', strange);
    }
    if (found.size > 0) {
      // Left for whoever looks into it.
      return finish();
    }
    yield* Effect.forEach(Object.values(queues), (queue) => queue.obliterate(), { discard: true });
    const after = yield* Effect.promise(async () => await listLeft(remains));
    if (Object.keys(after.kinds).some((kind) => !kind.startsWith('expiring '))) {
      report('left after obliterate', JSON.stringify(after.kinds));
    }

    return finish();
  });
}

type Report = (kind: string, detail: string) => void;
type NameOf = (queue: string) => string;

function readJournals(journals: string): ReadonlyArray<JournalLine> {
  return fs
    .readdirSync(journals)
    .filter((file) => file.endsWith('.journal'))
    .flatMap((file) => fs.readFileSync(path.join(journals, file), 'utf8').split('\n'))
    .filter((line) => line !== '')
    .map((line) => JSON.parse(line) as JournalLine)
    .toSorted((one, other) => one.at - other.at);
}

/** The events of a job have to be a way through the states: this finds two runs at once, and two ends of one job. */
function checkEvents(events: ChaosRemains['events'], nameOf: NameOf, report: Report): void {
  for (const [queue, list] of events) {
    const states = new Map<string, 'queued' | 'waits' | 'active' | 'ended' | 'removed'>();
    let last = '';
    for (const { id, jobId, type } of list) {
      if (id === last) {
        report('event twice', `${nameOf(queue)} ${id}`);
      }
      last = id;
      if (jobId === undefined) {
        continue;
      }
      const state = states.get(jobId);
      const isWrong = (allowed: ReadonlyArray<typeof state>) => {
        if (!allowed.includes(state)) {
          const history = list.filter((event) => event.jobId === jobId).map((event) => event.type);
          report('wrong step', `${nameOf(queue)} ${jobId}: ${type} when ${state ?? 'unknown'}: ${history.join(' ')}`);
        }
      };
      switch (type) {
        case QueueEventType.ADDED:
        case QueueEventType.DELAYED:
          states.set(jobId, 'queued');
          break;
        case QueueEventType.WAITING_CHILDREN:
          isWrong([undefined, 'removed', 'active', 'ended']);
          states.set(jobId, 'waits');
          break;
        case QueueEventType.ACTIVE:
          isWrong(['queued']);
          states.set(jobId, 'active');
          break;
        case QueueEventType.RETRYING:
        case QueueEventType.STALLED:
          isWrong(['active']);
          states.set(jobId, 'queued');
          break;
        case QueueEventType.COMPLETED:
          isWrong(['active']);
          states.set(jobId, 'ended');
          break;
        case QueueEventType.FAILED:
        case QueueEventType.CANCELLED:
          isWrong(['queued', 'waits', 'active']);
          states.set(jobId, 'ended');
          break;
        case QueueEventType.PROGRESS:
          isWrong(['active']);
          break;
        case QueueEventType.REMOVED:
          isWrong(['queued', 'waits', 'ended']);
          states.set(jobId, 'removed');
          break;
        default:
          break;
      }
    }
  }
}

function count(map: Map<string, number>, key: string): number {
  const next = (map.get(key) ?? 0) + 1;
  map.set(key, next);
  return next;
}

function checkRuns(lines: ReadonlyArray<JournalLine>, nameOf: NameOf, report: Report): void {
  const starts = new Map<string, number>();
  const settled = new Map<string, number>();
  const labels = new Map<string, string>();
  const completed = new Map<string, number>();
  const retries = new Map<string, number>();
  for (const line of lines) {
    if (line.type === 'start') {
      const key = `${nameOf(line.queue)} ${line.id} run ${line.run}`;
      if (count(starts, key) > 1) {
        report('run begun twice', key);
      }
      if (nameOf(line.queue) === 'child') {
        const known = labels.get(line.label);
        if (known !== undefined && known !== line.id) {
          report('child added twice', `${line.label}: ${known} and ${line.id}`);
        }
        labels.set(line.label, line.id);
      }
    }
    if (line.type === 'settled') {
      const key = `${nameOf(line.queue)} ${line.id} run ${line.run}`;
      if (count(settled, key) > 1) {
        report('run settled twice', key);
      }
      if (line.state === JobState.COMPLETED) {
        count(completed, `${line.queue} ${line.id}`);
      }
    }
    if (line.type === 'control' && line.what === 'retry') {
      count(retries, `${line.queue} ${line.id}`);
    }
  }
  for (const [key, times] of completed) {
    if (times > 1 + (retries.get(key) ?? 0)) {
      report('completed twice', `${key}: ${times} times, retried ${retries.get(key) ?? 0} times`);
    }
  }
}

/** What a worker was told has to be what the store has done. */
function checkCompletions(
  lines: ReadonlyArray<JournalLine>,
  events: ChaosRemains['events'],
  nameOf: NameOf,
  report: Report,
): void {
  const completions = new Map<string, number>();
  for (const line of lines) {
    if (line.type === 'settled' && line.state === JobState.COMPLETED) {
      count(completions, `${line.queue} ${line.id}`);
    }
  }
  for (const [queue, list] of events) {
    const completed = new Map<string, number>();
    const dues = new Map<string, number>();
    for (const { jobId = '', type } of list) {
      if (type === QueueEventType.COMPLETED) {
        count(completed, `${queue} ${jobId}`);
      }
      // The id of a scheduled job has the time that it was due.
      if (nameOf(queue) === 'tick' && type === QueueEventType.ADDED && count(dues, jobId) > 1) {
        report('due time fired twice', jobId);
      }
    }
    for (const [key, times] of completions) {
      if (key.startsWith(`${queue} `) && times > (completed.get(key) ?? 0)) {
        report('completed without an event', `${key}: ${times} told, ${completed.get(key) ?? 0} stored`);
      }
    }
  }
}

function checkLimits(
  events: ReadonlyArray<QueueEvent>,
  { concurrency, rate }: { readonly concurrency: number; readonly rate?: typeof LIMITED_RATE | undefined },
  where: string,
  report: Report,
): void {
  const active = new Set<string>();
  const starts: Array<number> = [];
  for (const { jobId = '', timestamp, type } of events) {
    if (type === QueueEventType.ACTIVE) {
      active.add(jobId);
      starts.push(timestamp);
      if (active.size > concurrency) {
        report('over the concurrency', `${where}: ${active.size} at ${timestamp}: ${[...active].join(' ')}`);
      }
      // Windows are fixed, so the end of one and the start of the next can be next to each other.
      const inWindow = rate === undefined ? 0 : starts.filter((at) => at > timestamp - rate.duration).length;
      if (rate !== undefined && inWindow > rate.max * 2) {
        report('over the rate', `${where}: ${inWindow} in the second before ${timestamp}`);
      }
    } else if (type !== QueueEventType.PROGRESS) {
      active.delete(jobId);
    }
  }
}

/** How long after the deadline of its shutdown a process may look as if it still started a job, in milliseconds. */
const STOP_MARGIN_MS = 1_000;

/**
 * No worker, nor several with a shared concurrency, runs more than it was told to, starts a job while it is paused, or after
 * the deadline of its shutdown.
 */
function checkSlots(lines: ReadonlyArray<JournalLine>, nameOf: NameOf, report: Report): void {
  const processes = new Map<number, Array<JournalLine>>();
  for (const line of lines) {
    const own = processes.get(line.by) ?? [];
    processes.set(line.by, own);
    own.push(line);
  }
  for (const [by, own] of processes) {
    const pools = new Map<string, { concurrency: number; readonly running: Set<string> }>();
    const paused = new Set<string>();
    let deadline = Infinity;
    for (const line of own) {
      if (line.type === 'phase' && line.name === 'stopping') {
        deadline = line.at + SHUTDOWN_MS;
      } else if (line.type === 'slots') {
        const running = pools.get(line.queues[0] ?? '')?.running ?? new Set();
        for (const queue of line.queues) {
          pools.set(queue, { concurrency: line.concurrency, running });
        }
      } else if (line.type === 'paused') {
        paused.add(line.queue);
      } else if (line.type === 'resumed') {
        paused.delete(line.queue);
      } else if (line.type === 'start') {
        const pool = pools.get(line.queue);
        const name = `process ${by}, ${nameOf(line.queue)}`;
        pool?.running.add(`${line.queue} ${line.id} ${line.run}`);
        if (pool !== undefined && pool.running.size > pool.concurrency) {
          report('over the slots', `${name}: ${pool.running.size} of ${pool.concurrency} at ${line.at}`);
        }
        if (line.at > deadline + STOP_MARGIN_MS) {
          report('started after its deadline', `${name} ${line.id}, by ${line.at - deadline} ms`);
        }
        if (paused.has(line.queue)) {
          report('started while paused', `${name} ${line.id} at ${line.at}`);
        }
      } else if (line.type === 'end') {
        pools.get(line.queue)?.running.delete(`${line.queue} ${line.id} ${line.run}`);
      }
    }
  }
}

function checkAwaits(
  { events, survivors }: ChaosRemains,
  lines: ReadonlyArray<JournalLine>,
  nameOf: NameOf,
  report: Report,
): void {
  const pending = new Map<string, JournalLine & { readonly type: 'await' }>();
  for (const line of lines) {
    if (line.type === 'await') {
      pending.set(`${line.by} ${line.number}`, line);
    } else if (line.type === 'awaited') {
      const key = `${line.by} ${line.number}`;
      const asked = pending.get(key);
      pending.delete(key);
      if (asked === undefined) {
        continue;
      }
      const what = `${nameOf(asked.queue)} ${asked.id}`;
      if (line.answer === 'result' && line.echo !== asked.id) {
        report('answer of another job', `${what}: ${line.echo}`);
      }
      if (line.answer === 'AwaitTimeoutError') {
        const end = (events.get(asked.queue) ?? []).findLast(({ jobId, type }) => jobId === asked.id && ENDS.has(type));
        if (end !== undefined && end.timestamp < line.at - 5_000) {
          report('answer missed', `${what} ended ${line.at - end.timestamp} ms before the wait for it did`);
        }
      }
    }
  }
  for (const [, { by, id, queue }] of pending) {
    const hasEnded = (events.get(queue) ?? []).some(({ jobId, type }) => jobId === id && ENDS.has(type));
    if (survivors.includes(by) && hasEnded) {
      report('never answered', `process ${by} waits for ${nameOf(queue)} ${id}`);
    }
  }
}

function checkLogs(journals: string, facts: Record<string, unknown>, report: Report): void {
  const messages = new Map<string, number>();
  let longest = 0;
  for (const file of fs.readdirSync(journals)) {
    if (file.endsWith('.journal')) {
      continue;
    }
    const own = fs.readFileSync(path.join(journals, file), 'utf8').split('\n');
    longest = Math.max(longest, own.length);
    for (const line of own) {
      const message = /^\[[\d:.]+\] (\w+) \(.*?\)(?: [\w ]+=\d+ms)*: (.*)$/.exec(line);
      if (message !== null) {
        const key = `${message[1]} ${(message[2] ?? '').replaceAll(/\d+/g, '#').slice(0, 90)}`;
        messages.set(key, (messages.get(key) ?? 0) + 1);
      }
    }
  }
  for (const line of readJournals(journals)) {
    if (line.type === 'phase' && line.name === 'unhandled') {
      report('unhandled', `process ${line.by}: ${line.detail?.slice(0, 600)}`);
    }
  }
  facts['longestLog'] = longest;
  facts['messages'] = Object.fromEntries([...messages].toSorted(([, one], [, other]) => other - one).slice(0, 25));
}

/** What the store still has of the run's queues, by kind, and what of it should not be there. */
async function listLeft({ run, store, url }: ChaosRemains) {
  const kinds: Record<string, number> = {};
  const strange: Array<string> = [];
  const add = (kind: string, count = 1) => {
    kinds[kind] = (kinds[kind] ?? 0) + count;
  };
  if (store === 'redis') {
    const redis = new RedisClient(url);
    let cursor = '0';
    do {
      const [next, keys] = (await redis.send('SCAN', [cursor, 'MATCH', `*${run}-*`, 'COUNT', '1000'])) as [
        string,
        Array<string>,
      ];
      cursor = next;
      for (const key of keys) {
        const [, queue = '', rest = ''] = /\{.*?-(\w+)\}:(.*)$/.exec(key) ?? [];
        const kind = rest.replace(/^([\w-]+):.*$/, '$1:*');
        // What a waiting process has goes by itself once that does not renew it.
        if (Number(await redis.pttl(key)) > 0) {
          add(`expiring ${kind}`);
        } else {
          add(kind);
          if (!KEPT_KEYS.has(kind)) {
            strange.push(`${queue}: ${rest}`);
          }
        }
      }
    } while (cursor !== '0');
    redis.close();
  } else {
    const sql = new SQL(url);
    const tables = (await sql`
      SELECT table_name AS name, array_agg(column_name::text) AS columns FROM information_schema.columns
      WHERE table_schema = 'public' AND table_name LIKE 'eq%' GROUP BY table_name
    `) as ReadonlyArray<{ readonly name: string; readonly columns: ReadonlyArray<string> }>;
    for (const { columns, name } of tables) {
      const column = ['queue', 'name'].find((candidate) => columns.includes(candidate));
      if (column !== undefined) {
        const [row] = (await sql.unsafe(
          `SELECT count(*)::int AS count FROM "${name}" WHERE "${column}" LIKE '${run}-%'`,
        )) as ReadonlyArray<{ readonly count: number }>;
        if (row !== undefined && row.count > 0) {
          add(name === 'eq_wait' ? 'expiring eq_wait' : name, row.count);
        }
      }
    }
    // What a waiting process has goes with its mailbox, once that has not been renewed for five minutes.
    const [lost] = (await sql.unsafe(`
      SELECT count(*)::int AS count FROM eq_wait AS w
      WHERE queue LIKE '${run}-%' AND NOT EXISTS (SELECT FROM eq_mailbox AS m WHERE m.id = w.mailbox)
    `)) as ReadonlyArray<{ readonly count: number }>;
    if (lost !== undefined && lost.count > 0) {
      strange.push(`${lost.count} waits without a mailbox`);
    }
    await sql.close();
  }
  return { kinds, strange };
}
