import { Cause, Formatter, Option, Redactable } from 'effect';

const MAX_REASON_LENGTH = 4_000;
/** The most values of an object that are written, counting those inside it. */
const MAX_NODES = 1_000;
export const UNREADABLE_REASON = 'a failure that cannot be described: reading it threw';

/** A short, storable description of why a job failed. Never throws, whatever the handler failed with. */
export function describeCause(cause: Cause.Cause<unknown>): string {
  const text = describe(cause);
  // Not between the halves of a surrogate pair: half a character is not valid JSON to Postgres.
  return text.length > MAX_REASON_LENGTH
    ? `${text.slice(0, MAX_REASON_LENGTH).replace(/[\ud800-\udbff]$/, '')}…`
    : text;
}

function describe(cause: Cause.Cause<unknown>): string {
  try {
    const error = Option.getOrUndefined(Cause.findErrorOption(cause));
    return error instanceof Error
      ? describeError(error)
      : error !== undefined
        ? stringify(error)
        : Cause.pretty(quickToRead(cause));
  } catch {
    // A getter or `toString` of the failure can throw. The job still has to be settled.
    return UNREADABLE_REASON;
  }
}

/** The name and message of an error. A tagged error often has no message: then its fields and cause say what happened. */
export function describeError(error: Error): string {
  if (error.message !== '') {
    return `${error.name}: ${error.message}`;
  }
  const { _tag, name: _name, ...fields } = error as Error & { readonly _tag?: unknown };
  const details = error.cause === undefined ? fields : { ...fields, cause: error.cause };
  return Object.keys(details).length === 0 ? error.name : `${error.name}: ${stringify(details)}`;
}

/** A value as JSON. Only the start of a very large one, and of an error in it no more than its name and message. */
export function stringify(value: unknown): string {
  // JSON has no BigInt; Effect's formatter does.
  return typeof value === 'object' && value !== null
    ? Formatter.formatJson(readablePart(value, { nodesLeft: MAX_NODES, ancestors: [] }))
    : (JSON.stringify(typeof value === 'bigint' ? undefined : value) ?? String(value));
}

/**
 * A copy of `value` to turn into JSON, with a bounded number of values in it: an object that is reached by many paths is
 * written once for each, which can take longer than the job's lock lasts. An HTTP client's error has the request with its
 * credentials, so an error in it is copied by its fields only if it has no message.
 */
function readablePart(
  value: unknown,
  state: { nodesLeft: number; readonly ancestors: ReadonlyArray<object> },
): unknown {
  state.nodesLeft--;
  if (state.nodesLeft < 0) {
    return '…';
  }
  if (typeof value !== 'object' || value === null) {
    return value;
  }
  if (state.ancestors.includes(value)) {
    return undefined;
  }
  const isError = value instanceof Error;
  if (isError && value.message !== '') {
    return { name: value.name, message: value.message };
  }
  if (!isError && (Redactable.isRedactable(value) || typeof Reflect.get(value, 'toJSON') === 'function')) {
    return value;
  }
  const ancestors = [...state.ancestors, value];
  const copy: Record<string, unknown> | Array<unknown> = Array.isArray(value)
    ? []
    : isError
      ? { name: value.name }
      : {};
  for (const key of Object.keys(value)) {
    if (state.nodesLeft <= 0) {
      break;
    }
    const inner = { nodesLeft: state.nodesLeft, ancestors };
    Reflect.set(copy, key, readablePart(Reflect.get(value, key), inner));
    state.nodesLeft = inner.nodesLeft;
  }
  if (isError && value.cause !== undefined && !Object.hasOwn(copy, 'cause')) {
    Reflect.set(copy, 'cause', readablePart(value.cause, { nodesLeft: state.nodesLeft, ancestors }));
  }
  return copy;
}

/**
 * The same cause for whoever writes it out as Effect does: in full, which for an object that is reached by many paths can
 * take longer than anybody waits. Such a one is stood in for by one with a message, which is the start of it.
 */
export function quickToRead<E>(cause: Cause.Cause<E>): Cause.Cause<E> {
  try {
    const reasons = cause.reasons.map((reason) => {
      if (reason._tag === 'Interrupt') {
        return reason;
      }
      const value = reason._tag === 'Fail' ? reason.error : reason.defect;
      const quick = quickValue(value, []);
      if (quick === value) {
        return reason;
      }
      const stand = reason._tag === 'Fail' ? Cause.fail(quick as E) : Cause.die(quick);
      return Cause.annotate(stand, Cause.reasonAnnotations(reason)).reasons[0] ?? reason;
    });
    return reasons.every((reason, i) => reason === cause.reasons[i]) ? cause : Cause.fromReasons(reasons);
  } catch {
    // A getter of the failure threw.
    return cause;
  }
}

function quickValue(value: unknown, seen: ReadonlyArray<unknown>): unknown {
  if (typeof value !== 'object' || value === null || seen.includes(value)) {
    return value;
  }
  const { cause, message } = value as { readonly cause?: unknown; readonly message?: unknown };
  const text = typeof message !== 'string' && isLarge(value) ? stringify(value) : undefined;
  const quickCause = quickValue(cause, [...seen, value]);
  return text === undefined && quickCause === cause
    ? value
    : (Object.create(value, {
        ...(text === undefined ? {} : { message: { value: text } }),
        cause: { value: quickCause },
      }) as unknown);
}

/** Whether JSON of a value would have more than `MAX_NODES` values, or no end. */
function isLarge(value: object): boolean {
  let left = MAX_NODES;
  const visit = (inner: unknown): void => {
    left--;
    if (typeof inner !== 'object' || inner === null || typeof Reflect.get(inner, 'toJSON') === 'function') {
      return;
    }
    for (const key of Object.keys(inner)) {
      if (left < 0) {
        return;
      }
      visit(Reflect.get(inner, key));
    }
  };
  visit(value);
  return left < 0;
}
