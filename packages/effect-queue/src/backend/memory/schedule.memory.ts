import type {
  DueSchedule,
  FiringOutcome,
  PutSchedulesResult,
  ScheduleOperations,
  ScheduleRecord,
} from '../contract/schedule.type.ts';
import type { NewJob } from '../queue-backend.service.ts';
import { compareCodePoints, pageStart, scheduleJobId } from '../schedule.util.ts';
import { addJobs, wakeForSchedule } from './internal.memory.ts';
import type { MemoryInternals, MemoryQueue } from './internal.memory.ts';

export function scheduleOperations({ withQueue }: MemoryInternals): ScheduleOperations {
  return {
    getSchedules: (name, ids, group) =>
      withQueue(name, (state, now) => ({
        now,
        schedules: ids.map((id) => state.schedules.get(id)),
        group:
          group === undefined
            ? undefined
            : {
                version: state.scheduleGroups.get(group),
                ids: [...state.schedules.values()].filter((other) => other.group === group).map(({ id }) => id),
              },
      })),

    listSchedules: (name, { after, group, limit }) =>
      withQueue(name, (state) =>
        [...state.schedules.values()]
          .filter(
            (schedule) =>
              (group === undefined || schedule.group === group) &&
              (after === undefined || compareCodePoints(schedule.id, after) > 0),
          )
          .sort((a, b) => compareCodePoints(a.id, b.id))
          .slice(0, limit),
      ),

    putSchedules: (name, puts, group) =>
      withQueue(name, (state, now): PutSchedulesResult => {
        const { schedules } = state;
        const stored = group === undefined ? undefined : state.scheduleGroups.get(group.name);
        if (group?.version !== undefined && stored !== undefined && stored > group.version) {
          return { _tag: 'Outdated' };
        }
        const isCurrent = puts.every(({ dueAt, id, ifRevision }) => {
          const current = schedules.get(id);
          const isPossible = typeof dueAt !== 'number' || dueAt > now || dueAt === current?.dueAt;
          return (current?.revision ?? 0) === ifRevision && isPossible;
        });
        if (!isCurrent) {
          return { _tag: 'Conflict' };
        }
        const names = new Set(puts.map(({ id }) => id));
        const removed =
          group === undefined
            ? []
            : [...schedules.values()].filter((other) => other.group === group.name && !names.has(other.id));
        for (const { id } of removed) {
          schedules.delete(id);
        }
        if (group !== undefined) {
          const version = group.version ?? stored;
          state.scheduleGroups.delete(group.name);
          if (puts.length > 0 || version !== undefined) {
            state.scheduleGroups.set(group.name, version);
          }
        }
        for (const { dueAt, ifRevision: _, ...put } of puts) {
          const current = schedules.get(put.id);
          schedules.set(put.id, {
            ...put,
            revision: ++state.scheduleRevision,
            group: group?.name ?? current?.group,
            dueAt: dueAt === 'now' ? now : dueAt,
            runs: current?.runs ?? 0,
            lastDueAt: current?.lastDueAt,
            createdAt: current?.createdAt ?? now,
          });
        }
        noteDue(state);
        wakeForSchedule(state);
        return { _tag: 'Stored', removed: removed.map(({ id }) => id).sort(compareCodePoints) };
      }),

    removeSchedule: (name, id) =>
      withQueue(name, (state) => {
        const isRemoved = state.schedules.delete(id);
        noteDue(state);
        return isRemoved;
      }),

    pauseSchedule: (name, id) =>
      withQueue(name, (state) => {
        const schedule = state.schedules.get(id);
        if (schedule === undefined) {
          return false;
        }
        const revision = ++state.scheduleRevision;
        state.schedules.set(id, { ...schedule, revision, isPaused: true, dueAt: undefined });
        noteDue(state);
        return true;
      }),

    triggerSchedule: (name, id, jobId) =>
      withQueue(name, (state, now) => {
        const schedule = state.schedules.get(id);
        return schedule === undefined ? undefined : addJobs(state, [toJob(schedule, jobId, now)], now)[0];
      }),

    getDueSchedules: (name, { limit, spread }) =>
      withQueue(name, (state, now) => {
        const due = [...state.schedules.values()]
          .filter((schedule): schedule is ScheduleRecord & DueSchedule => (schedule.dueAt ?? Infinity) <= now)
          .sort((a, b) => a.dueAt - b.dueAt || compareCodePoints(a.id, b.id));
        const start = pageStart(due.length, limit, spread);
        const schedules = due
          .slice(start, start + limit)
          .map(({ dueAt, id, jobName, revision, runs, timing }) => ({ id, revision, runs, timing, jobName, dueAt }));
        return { now, schedules, nextInMs: nextScheduleInMs(state, now) };
      }),

    fireSchedules: (name, firings) =>
      withQueue(name, (state, now) => {
        const outcomes = firings.map(({ dueAt, id, isSkipped, nextAt, revision }): FiringOutcome => {
          const schedule = state.schedules.get(id);
          if (schedule?.revision !== revision || schedule.dueAt !== dueAt) {
            return 'refused';
          }
          const next = { ...schedule, revision: ++state.scheduleRevision, dueAt: nextAt };
          if (isSkipped) {
            state.schedules.set(id, next);
            return 'skipped';
          }
          state.schedules.set(id, { ...next, runs: schedule.runs + 1, lastDueAt: dueAt });
          const [result] = addJobs(state, [toJob(schedule, scheduleJobId(id, dueAt), dueAt)], now);
          return result?.isDuplicate === false ? 'added' : 'absorbed';
        });
        noteDue(state);
        return { outcomes, nextInMs: nextScheduleInMs(state, now) };
      }),
  };
}

/** What a claim tells its worker. */
export function nextScheduleInMs({ scheduleDue }: MemoryQueue, now: number): number | undefined {
  return scheduleDue === undefined ? undefined : Math.max(0, scheduleDue - now);
}

function noteDue(state: MemoryQueue): void {
  let first = Infinity;
  for (const { dueAt } of state.schedules.values()) {
    first = Math.min(first, dueAt ?? Infinity);
  }
  state.scheduleDue = first === Infinity ? undefined : first;
}

function toJob(schedule: ScheduleRecord, jobId: string, dueAt: number): NewJob {
  const { data, deduplication, id, isLifo, options, priority, tags } = schedule;
  return {
    ...tags,
    id: jobId,
    data,
    options: { ...options, schedule: { id, dueAt } },
    priority,
    isLifo,
    delayMs: 0,
    deduplication,
  };
}
