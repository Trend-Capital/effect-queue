import { Cause, Option } from 'effect';

const MAX_REASON_LENGTH = 4_000;

/** A short, storable description of why a job failed. */
export function describeCause(cause: Cause.Cause<unknown>): string {
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  const text =
    error instanceof Error
      ? `${error.name}: ${error.message}`
      : error !== undefined
        ? safeStringify(error)
        : Cause.pretty(cause);
  return text.length > MAX_REASON_LENGTH ? `${text.slice(0, MAX_REASON_LENGTH)}…` : text;
}

function safeStringify(value: unknown): string {
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return String(value);
  }
}
