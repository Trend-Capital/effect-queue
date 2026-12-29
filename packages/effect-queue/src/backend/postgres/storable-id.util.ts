import { Effect } from 'effect';
import type { QueueBackendShape } from '../queue-backend.service.ts';
import { storable } from './sql-text.util.ts';

/** The operations that take the id of a job, a key or a schedule right after the queue. */
const BY_ID = [
  'awaitResult',
  'cancel',
  'cancelByDeduplication',
  'changeDelay',
  'changePriority',
  'clearLogs',
  'copyJob',
  'detachChild',
  'getAttempts',
  'getChildPage',
  'getChildren',
  'getDeduplicationJob',
  'getJob',
  'getLogs',
  'pauseSchedule',
  'promote',
  'releaseDeduplication',
  'remove',
  'removePendingChildren',
  'removeSchedule',
  'retryJob',
  'triggerSchedule',
  'updatePayload',
] as const satisfies ReadonlyArray<keyof QueueBackendShape>;

type ById = (queue: string, id: string, ...rest: ReadonlyArray<unknown>) => unknown;

/** `id`, or the empty text, which is no id, for one that Postgres cannot even compare with those it has. */
function storableId(id: string): string {
  return storable(id) === id ? id : '';
}

/**
 * An id can come from anywhere, as from a URL. Postgres refuses a statement with a NUL character in it, and with it all that
 * share the statement. Such an id is not found instead, as on the other backends.
 */
export function withStorableIds(backend: QueueBackendShape): QueueBackendShape {
  // oxlint-disable-next-line local/double-cast -- The entries are those of `BY_ID`, each as it was.
  const byId = Object.fromEntries(
    BY_ID.map((name) => {
      const operation = backend[name] as ById;
      return [name, (...[queue, id, ...rest]: Parameters<ById>) => operation(queue, storableId(id), ...rest)];
    }),
  ) as unknown as Pick<QueueBackendShape, (typeof BY_ID)[number]>;
  return {
    ...backend,
    ...byId,
    removeMany: (queue, ids) => backend.removeMany(queue, ids.map(storableId)),
    claimJobs: (queue, ids, options) => backend.claimJobs(queue, ids.map(storableId), options),
    getLane: (queue, lane) => Effect.map(backend.getLane(queue, storableId(lane)), (found) => ({ ...found, lane })),
    getSchedules: (queue, ids, group) => backend.getSchedules(queue, ids.map(storableId), group),
  };
}
