import { Data, Effect } from 'effect';
import { JobState } from '../job/job.type.ts';
import type { JobOrder } from '../job/job.type.ts';
import type { RecordSearch } from './contract/search.type.ts';

/** A search that cannot be answered: by a field without an index, by nothing at all, or with a cursor that is not one. */
export class InvalidSearchError extends Data.TaggedError('InvalidSearchError')<{ readonly message: string }> {}

/** How many jobs one search looks at, at the most. */
export const SEARCH_SCAN = 1_000;

/** What the jobs of a search are ordered by: their creation, or what jobs in that state are listed by. */
export type SearchOrder = 'created' | JobState;

export function orderOf({ metadata = {}, name, state }: RecordSearch): Effect.Effect<SearchOrder, InvalidSearchError> {
  if (name !== undefined || Object.keys(metadata).length > 0) {
    return Effect.succeed('created');
  }
  return state === undefined
    ? Effect.fail(new InvalidSearchError({ message: 'a search needs a state, a name or an indexed metadata field' }))
    : Effect.succeed(state);
}

/** A place among the jobs of a search, as numbers, and last maybe a text. */
export function encodeCursor(order: SearchOrder, place: ReadonlyArray<string | number>): string {
  return [order, ...place].join(':');
}

/** The parts of a place that `encodeCursor` wrote for the same order. Only the last can be a text, if `hasText`. */
export function decodeCursor(
  cursor: string | undefined,
  order: SearchOrder,
  length: number,
  hasText = false,
): Effect.Effect<ReadonlyArray<string> | undefined, InvalidSearchError> {
  if (cursor === undefined) {
    return Effect.undefined;
  }
  const [kind, ...parts] = cursor.split(':');
  const place = [...parts.slice(0, length - 1), parts.slice(length - 1).join(':')];
  const numbers = hasText ? place.slice(0, -1) : place;
  const isValid =
    kind === order &&
    parts.length >= length &&
    place.at(-1) !== '' &&
    numbers.every((part) => /^-?\d+$/.test(part) && Number.isSafeInteger(Number(part)));
  return isValid
    ? Effect.succeed(place)
    : Effect.fail(new InvalidSearchError({ message: `not a cursor of this search: ${cursor}` }));
}

/** The direction in which `getJobs` lists a state when none is asked for. */
export function defaultOrder(state: JobState): JobOrder {
  return state === JobState.COMPLETED || state === JobState.FAILED || state === JobState.CANCELLED ? 'desc' : 'asc';
}
