import { Cause, Formatter, Option } from 'effect';

const MAX_REASON_LENGTH = 4_000;
const UNREADABLE_REASON = 'a failure that cannot be described: reading it threw';

/** A short, storable description of why a job failed. Never throws, whatever the handler failed with. */
export function describeCause(cause: Cause.Cause<unknown>): string {
  const text = describe(cause);
  return text.length > MAX_REASON_LENGTH ? `${text.slice(0, MAX_REASON_LENGTH)}…` : text;
}

function describe(cause: Cause.Cause<unknown>): string {
  try {
    const error = Option.getOrUndefined(Cause.findErrorOption(cause));
    return error instanceof Error ? describeError(error) : error !== undefined ? stringify(error) : Cause.pretty(cause);
  } catch {
    // A getter or `toString` of the failure can throw. The job still has to be settled.
    return UNREADABLE_REASON;
  }
}

/** The name and message of an error. A tagged error often has no message: then its fields and cause say what happened. */
function describeError(error: Error): string {
  if (error.message !== '') {
    return `${error.name}: ${error.message}`;
  }
  const { _tag, name: _name, ...fields } = error as Error & { readonly _tag?: unknown };
  const details = error.cause === undefined ? fields : { ...fields, cause: error.cause };
  return Object.keys(details).length === 0 ? error.name : `${error.name}: ${Formatter.formatJson(details)}`;
}

function stringify(value: unknown): string {
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    // JSON has no BigInt and no circular references; Effect's formatter takes both.
    return typeof value === 'bigint' ? String(value) : Formatter.formatJson(value);
  }
}
