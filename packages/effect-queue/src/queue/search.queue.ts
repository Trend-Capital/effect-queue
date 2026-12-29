import { DateTime, Effect, Formatter, Option } from 'effect';
import type { PriorityCount, RecordSearch } from '../backend/contract/search.type.ts';
import type { QueueBackend, QueueBackendError } from '../backend/queue-backend.service.ts';
import type { QueueStore } from '../backend/queue-store.definition.ts';
import { defaultOrder, InvalidSearchError } from '../backend/search.util.ts';
import { invalidMetadataValue } from '../job/job-metadata.util.ts';
import type { JobMetadata, JobOrder, JobPage, JobRecord, JobState } from '../job/job.type.ts';

const DEFAULT_LIMIT = 100;
const MAX_LIMIT = 1_000;

/** `never` without a field, so that a queue with an index is assignable where any queue of its payload is asked for. */
type MetadataFilter<Field extends string> = [Field] extends [never] ? never : { readonly [K in Field]?: string };

type SearchFilter<Field extends string, Name extends string> = {
  readonly state: JobState;
  /** The name of the job's type, on a group with `indexName`. */
  readonly name: Name;
  /** Values of fields in the definition's `index`. All of them have to be equal. */
  readonly metadata: MetadataFilter<Field>;
};

/** The three filters, of which one has to be given. */
type SomeFilter<Filter> = {
  [K in keyof Filter]: { readonly [P in K]: Filter[P] } & {
    readonly [P in Exclude<keyof Filter, K>]?: Filter[P] | undefined;
  };
}[keyof Filter];

/** What `search` looks for. Everything that is given has to hold, and at least a state, a name or a metadata field is. */
export type JobSearch<Field extends string = never, Name extends string = never> = SomeFilter<
  SearchFilter<Field, Name>
> &
  SearchPageOptions;

/** A search as untyped code may pass it. */
export type UncheckedSearch = Partial<SearchFilter<string, string>> & SearchPageOptions;

type SearchPageOptions = {
  /** Jobs created at this time or later: a `Date`, a `DateTime`, epoch milliseconds or an ISO string. */
  readonly createdAfter?: DateTime.DateTime.Input | undefined;
  /** Jobs created before this time. */
  readonly createdBefore?: DateTime.DateTime.Input | undefined;
  /**
   * With a `name` or `metadata`, jobs are in the order of their creation, `desc` by default: the newest first. With only a
   * `state` they are in the order of `getJobs`, and have its default.
   */
  readonly order?: JobOrder | undefined;
  /** The most jobs a page has: 1 to 1,000, 100 by default. */
  readonly limit?: number | undefined;
  /** The `next` of the page before. */
  readonly after?: string | undefined;
};

export type JobSearchPage<ReadableJob> = JobPage<ReadableJob> & {
  /** The `after` of the next page, or undefined after the last one. A page can be short, or empty, and still have one. */
  readonly next: string | undefined;
};

export type SearchMethods<Store = QueueBackend> = {
  /** How many jobs wait with each priority that any has, the first to run first. Delayed jobs are not among them. */
  readonly getCountsByPriority: () => Effect.Effect<ReadonlyArray<PriorityCount>, QueueBackendError, Store>;
};

export function searchMethods<Store>({
  name: queue,
  store,
}: {
  readonly name: string;
  readonly store: QueueStore<Store>;
}): SearchMethods<Store> {
  return {
    getCountsByPriority: () => Effect.flatMap(Effect.service(store), (backend) => backend.getCountsByPriority(queue)),
  };
}

/** Checks a search and runs it. `index` has the fields that can be searched by, and `isNamed` says if `name` can. */
export function searchRecords<Store>(
  {
    index,
    isNamed,
    queue,
    store,
  }: {
    readonly queue: string;
    readonly store: QueueStore<Store>;
    readonly index: ReadonlyArray<string>;
    readonly isNamed: boolean;
  },
  options: UncheckedSearch,
): Effect.Effect<
  { readonly jobs: ReadonlyArray<JobRecord>; readonly next: string | undefined },
  QueueBackendError | InvalidSearchError,
  Store
> {
  return Effect.gen(function* () {
    const { after, limit = DEFAULT_LIMIT, name, state } = options;
    const metadata = (options.metadata ?? {}) as JobMetadata;
    const invalid = (message: string) => new InvalidSearchError({ message: `searching ${queue}: ${message}` });
    const unindexed = Object.keys(metadata).find((field) => !index.includes(field));
    if (unindexed !== undefined) {
      return yield* invalid(`the metadata field ${unindexed} is not in the queue's \`index\``);
    }
    // A value that is undefined by mistake must not turn into a search for every value.
    const badValue = [...Object.entries(metadata), ['name', name ?? ''] as const].flatMap(([field, value]) => {
      const reason = invalidMetadataValue(value);
      return reason === undefined ? [] : [`${field}: ${reason}`];
    })[0];
    if (badValue !== undefined) {
      return yield* invalid(badValue);
    }
    if (name !== undefined && !isNamed) {
      return yield* invalid('names are not indexed: that takes a group with `indexName: true`');
    }
    if (!Number.isInteger(limit) || limit < 1 || limit > MAX_LIMIT) {
      return yield* invalid(`limit must be an integer in [1, ${MAX_LIMIT}], got ${limit}`);
    }
    const toMillis = (field: string, input: DateTime.DateTime.Input | undefined) =>
      input === undefined
        ? Effect.undefined
        : Option.match(DateTime.make(input), {
            onNone: () => Effect.fail(invalid(`${field} is not a time: ${Formatter.format(input)}`)),
            // Creation times are whole milliseconds.
            onSome: (time) => Effect.succeed(Math.ceil(time.epochMilliseconds)),
          });
    const isByCreation = name !== undefined || Object.keys(metadata).length > 0;
    const search: RecordSearch = {
      state,
      name,
      metadata,
      createdAfter: yield* toMillis('createdAfter', options.createdAfter),
      createdBefore: yield* toMillis('createdBefore', options.createdBefore),
      order: options.order ?? (isByCreation || state === undefined ? 'desc' : defaultOrder(state)),
      limit,
      cursor: after,
    };
    const backend = yield* Effect.service(store);
    return yield* backend.search(queue, search);
  });
}
