import { Cause } from 'effect';
import { describeError, stringify, UNREADABLE_REASON } from './job-failure.util.ts';
import type { JobError } from './job-history.type.ts';
import { byteLength, cutText } from './text.util.ts';

/** What the text of an error takes at most, in bytes of UTF-8, with the ones below it. */
const MAX_ERROR_BYTES = 8_000;
const MAX_TAG_BYTES = 200;
const MAX_MESSAGE_BYTES = 2_000;
const MAX_STACK_BYTES = 4_000;
/** With less than this left, an error is not worth starting on. */
const MIN_ERROR_BYTES = 200;
/** What an error takes besides its text. */
const ERROR_OVERHEAD_BYTES = 50;

/** The errors of handlers that ran in another thread, as they were described there. */
const describedElsewhere = new WeakMap<object, JobError>();

/** Makes `describeFailure` answer `description` for `error`, which stands for one that was thrown in another thread. */
export function describeAs<E>(error: E, description: JobError | undefined): E {
  if (description !== undefined && typeof error === 'object' && error !== null) {
    describedElsewhere.set(error, description);
  }
  return error;
}

/**
 * What a run failed with, as data to store with the job. Undefined for one that was only interrupted. Never throws,
 * whatever the handler failed with.
 *
 * It has the tag, message, stack and causes of the error. Its other fields are left out, because an HTTP client's error
 * may carry a request with its credentials: only an error without a message is described by them, as in `failedReason`.
 */
export function describeFailure(cause: Cause.Cause<unknown>): JobError | undefined {
  const isFailure = (reason: Cause.Reason<unknown>) => reason._tag === 'Fail';
  const failures = cause.reasons.filter((reason) => reason._tag !== 'Interrupt');
  // The one that `failedReason` is about comes first.
  const [first, ...rest] = [...failures.filter(isFailure), ...failures.filter((reason) => !isFailure(reason))];
  if (first === undefined) {
    return undefined;
  }
  const budget: Budget = { left: MAX_ERROR_BYTES, seen: new Set() };
  const error = describeReason(first, budget);
  const others = rest.flatMap((reason) => (budget.left < MIN_ERROR_BYTES ? [] : [describeReason(reason, budget)]));
  return others.length === 0 ? error : { ...error, others: [...(error.others ?? []), ...others] };
}

/** An error that the worker itself knows all about. */
export function errorOf(message: string, tag?: string): JobError {
  return { tag, message: cutText(message, MAX_MESSAGE_BYTES) };
}

/** How many more bytes the description may take, and the errors that are in it. */
type Budget = { left: number; readonly seen: Set<unknown> };

function describeReason(reason: Cause.Fail<unknown> | Cause.Die, budget: Budget): JobError {
  const value = reason._tag === 'Fail' ? reason.error : reason.defect;
  const known = typeof value === 'object' && value !== null ? describedElsewhere.get(value) : undefined;
  if (known !== undefined) {
    return known;
  }
  budget.seen.add(value);
  budget.left -= ERROR_OVERHEAD_BYTES;
  const take = (text: string, maxBytes: number) => {
    const taken = cutText(text, Math.max(0, Math.min(maxBytes, budget.left)));
    budget.left -= byteLength(taken);
    return taken;
  };
  try {
    const { cause, errors, message, tag } = partsOf(value);
    const frames = framesOf(reason, value).join('\n');
    const error = {
      tag: tag === undefined ? undefined : take(tag, MAX_TAG_BYTES),
      message: take(message, MAX_MESSAGE_BYTES),
      stack: frames === '' ? undefined : take(frames, MAX_STACK_BYTES),
    };
    const describeInner = (inner: unknown) =>
      inner === undefined || budget.seen.has(inner) || budget.left < MIN_ERROR_BYTES
        ? []
        : [describeReason(Cause.makeDieReason(inner), budget)];
    const [inner] = describeInner(cause);
    const others = errors.flatMap(describeInner);
    return {
      ...error,
      ...(inner === undefined ? {} : { cause: inner }),
      ...(others.length === 0 ? {} : { others }),
    };
  } catch {
    // A getter or `toString` of the failure can throw.
    return { tag: undefined, message: take(UNREADABLE_REASON, MAX_MESSAGE_BYTES), stack: undefined };
  }
}

/** Reads what is described of a value, and nothing else of it. */
function partsOf(value: unknown): {
  readonly tag: string | undefined;
  readonly message: string;
  readonly cause: unknown;
  readonly errors: ReadonlyArray<unknown>;
} {
  if (typeof value !== 'object' || value === null) {
    return {
      tag: undefined,
      message: typeof value === 'string' ? value : stringify(value),
      cause: undefined,
      errors: [],
    };
  }
  const { _tag, cause, message, name } = value as Readonly<Record<string, unknown>>;
  const isError = value instanceof Error;
  const tag = typeof _tag === 'string' ? _tag : isError && typeof name === 'string' ? name : undefined;
  return {
    tag,
    message:
      typeof message === 'string' && message !== '' ? message : isError ? describeError(value) : stringify(value),
    cause: isError ? cause : undefined,
    errors: value instanceof AggregateError ? value.errors : [],
  };
}

/**
 * The frames of an error's stack down to where Effect ran the code, and then the spans it passed through. Without the
 * name and message above them: a long message would leave no room for them.
 */
function framesOf(reason: Cause.Fail<unknown> | Cause.Die, value: unknown): ReadonlyArray<string> {
  const { message, stack } = Object(value) as { readonly message?: unknown; readonly stack?: unknown };
  // The spans are on the reason, so that any value has them. Effect renders them for one that is quick to describe.
  const [spans] = Cause.prettyErrors(Cause.annotate(Cause.die(''), Cause.reasonAnnotations(reason)));
  return [...ownFrames(frameLines(stack, message)), ...frameLines(spans?.stack, '')];
}

function frameLines(stack: unknown, message: unknown): ReadonlyArray<string> {
  if (typeof stack !== 'string') {
    return [];
  }
  const messageStart = typeof message === 'string' ? stack.indexOf(message) : -1;
  const lines = stack.slice(messageStart === -1 ? 0 : messageStart + String(message).length).split('\n');
  const trimmed = lines.map((line) => line.trim());
  const first = trimmed.findIndex((line) => line.startsWith('at '));
  return first === -1 ? [] : trimmed.slice(first);
}

/** The frames before the ones of Effect's run loop: what comes after those is how Effect got there. */
function ownFrames(frames: ReadonlyArray<string>): ReadonlyArray<string> {
  const isOwn = (frame: string) =>
    !/node_modules[\\/]effect[\\/]|~effect\/(?:Effect|Utils)|Generator\.next/.test(frame);
  const end = frames.findIndex((frame) => !isOwn(frame));
  return end > 0 ? frames.slice(0, end) : frames.filter(isOwn);
}
