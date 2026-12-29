import { Cause, Option, Predicate } from 'effect';
import type { SqlError } from 'effect/sql';

/** An SQLSTATE, and not the code of a failed system call, like `EPIPE`. */
const SQL_STATE = /^(?=.*\d)[0-9A-Z]{5}$/;
/** The connection is gone, the outcome is not known, or the server is going down. */
const LOST_STATES = /^(08|40003|57P)/;

/** Whether the server answered, and so has undone the statement. Without an answer it may have gone through. */
export function isRefused(cause: Cause.Cause<SqlError.SqlError>): boolean {
  const error = Option.getOrUndefined(Cause.findErrorOption(cause));
  if (error === undefined || error.reason._tag === 'ConnectionError') {
    return false;
  }
  // The client knows only some of the states by name, and data that does not fit is not among them.
  return error.reason._tag !== 'UnknownError' || isRefusal(error.reason.cause);
}

function isRefusal(reported: unknown): boolean {
  const code = Predicate.hasProperty(reported, 'code') ? reported.code : undefined;
  return typeof code === 'string' && SQL_STATE.test(code) && !LOST_STATES.test(code);
}
