import type { JobAttempt, JobError, JobRecord, ScheduleRecord } from '@trendcapital/effect-queue';
import type { AttemptView, Body, ErrorView, JobRow, ScheduleRow } from './api.type.ts';
import type { Redact, RedactedPart } from './dashboard-options.type.ts';
import { makeRedactor, parse } from './redaction.util.ts';
import type { Redactor } from './redaction.util.ts';

/** The characters of a value that a page of jobs shows, and that the page of one job does. */
const MAX_PREVIEW = 200;
const MAX_REASON = 300;
const MAX_BODY = 50_000;
const TOO_DEEP = '[too deep to show]';

/** Cuts a text without leaving half of a character. */
export function cut(text: string, max: number): string {
  return text.length <= max
    ? text
    : `${text
        .slice(0, max - 1)
        .toWellFormed()
        .replace(/\ufffd$/, '')}…`;
}

/** A job of a group is stored as `{ name, payload }`. Undefined for a payload that is anything else. */
function envelopeOf(data: unknown): { readonly name: string; readonly payload: unknown } | undefined {
  if (typeof data !== 'object' || data === null || Object.keys(data).length !== 2 || !Object.hasOwn(data, 'payload')) {
    return undefined;
  }
  const name: unknown = Reflect.get(data, 'name');
  return typeof name === 'string' ? { name, payload: Reflect.get(data, 'payload') } : undefined;
}

/** The name and the payload in stored data, and what redacts the job's other values. */
function open(data: string, queue: string, redact: Redact) {
  const decoded = parse(data);
  const envelope = envelopeOf(decoded);
  const name = envelope?.name;
  const payload = redact(envelope === undefined ? decoded : envelope.payload, { queue, part: 'payload', name });
  return { name, payload, redactor: makeRedactor(redact, queue, name) };
}

/** Beyond this depth a value is not indented: the spaces alone would take the square of its depth. */
const MAX_INDENTED_DEPTH = 100;

function isDeeperThan(value: unknown, depth: number): boolean {
  let level: ReadonlyArray<unknown> = [value];
  for (let i = 0; i <= depth && level.length > 0; i++) {
    level = level.flatMap((item) =>
      typeof item === 'object' && item !== null ? (Object.values(item) as ReadonlyArray<unknown>) : [],
    );
  }
  return level.length > 0;
}

function toText(value: unknown): string {
  try {
    return JSON.stringify(value, null, isDeeperThan(value, MAX_INDENTED_DEPTH) ? 0 : 2) ?? 'undefined';
  } catch {
    return TOO_DEEP;
  }
}

export function toBody(value: unknown): Body {
  const text = toText(value);
  return { text: text.length > MAX_BODY ? text.slice(0, MAX_BODY).toWellFormed() : text, length: text.length };
}

function toPreview(value: unknown): string {
  try {
    return cut(JSON.stringify(value) ?? '', MAX_PREVIEW);
  } catch {
    return TOO_DEEP;
  }
}

/** The name of the job's type, on a queue that holds several. */
export function nameOf(record: JobRecord): string | undefined {
  return envelopeOf(parse(record.data))?.name;
}

export function toJobRow(record: JobRecord, queue: string, redact: Redact): JobRow {
  const { name, payload, redactor } = open(record.data, queue, redact);
  return {
    ...commonOf(record, name, redactor),
    failedReason: record.failedReason && cut(redactor.text(record.failedReason, 'reason'), MAX_REASON),
    progress: record.progress === undefined ? undefined : toPreview(redactor.json(record.progress, 'progress')),
    preview: toPreview(payload),
  };
}

export function toJobDetail(record: JobRecord, queue: string, redact: Redact) {
  const { name, payload, redactor } = open(record.data, queue, redact);
  const body = (stored: string | undefined, part: RedactedPart) =>
    stored === undefined ? undefined : toBody(redactor.json(stored, part));
  const { options } = record;
  const job = {
    ...commonOf(record, name, redactor),
    queue,
    failedReason: redactor.optionalText(record.failedReason, 'reason'),
    attemptsStarted: record.attemptsStarted,
    stalledCount: record.stalledCount,
    payload: toBody(payload),
    result: body(record.result, 'result'),
    error: body(record.error, 'error'),
    progress: body(record.progress, 'progress'),
    traceContext: record.traceContext,
    deduplicationId: record.deduplicationId,
    parent: record.parent,
    schedule: options.schedule,
    backoff: options.backoff,
    timeoutMs: options.timeoutMs,
    recordAttempts: options.recordAttempts ?? 'failed',
    retention: {
      completed: options.removeOnComplete,
      failed: options.removeOnFail,
      cancelled: options.removeOnCancel ?? options.removeOnFail,
    },
  };
  return { job, redactor };
}

function commonOf(record: JobRecord, name: string | undefined, redactor: Redactor) {
  return {
    id: record.id,
    name,
    state: record.state,
    lane: record.options.lane,
    priority: record.priority,
    attemptsMade: record.attemptsMade,
    maxAttempts: record.options.attempts,
    createdAt: record.createdAt,
    processAt: record.processAt,
    processedAt: record.processedAt,
    finishedAt: record.finishedAt,
    metadata: redactor.metadata(record.metadata),
  };
}

export function toAttempt({ error, ...attempt }: JobAttempt, redactor: Redactor): AttemptView {
  return { ...attempt, error: error && toError(error, redactor) };
}

function toError(error: JobError, redactor: Redactor): ErrorView {
  return {
    tag: error.tag,
    message: redactor.text(error.message, 'reason'),
    stack: redactor.optionalText(error.stack, 'stack'),
    cause: error.cause && toError(error.cause, redactor),
    others: (error.others ?? []).map((other) => toError(other, redactor)),
  };
}

export function toScheduleRow(record: ScheduleRecord, queue: string, redact: Redact): ScheduleRow {
  const { data, dueAt, group, id, isPaused, lastDueAt, createdAt, runs, timing } = record;
  const { name, payload } = open(data, queue, redact);
  const { cron, endAt, everyMs, limit, startAt, timeZone } = timing;
  const times = { cron, endAt, everyMs, limit, startAt, timeZone };
  return { id, name, group, ...times, isPaused, dueAt, runs, lastDueAt, createdAt, preview: toPreview(payload) };
}

export const STORED_PARTS = ['payload', 'result', 'error', 'progress'] as const;
export type StoredPart = (typeof STORED_PARTS)[number];

/** A whole value of a job as indented JSON, redacted like the part of it that the page shows. */
export function wholePart(record: JobRecord, part: StoredPart, queue: string, redact: Redact): string | undefined {
  const { payload, redactor } = open(record.data, queue, redact);
  if (part === 'payload') {
    return toText(payload);
  }
  const stored = record[part];
  return stored === undefined ? undefined : toText(redactor.json(stored, part));
}
