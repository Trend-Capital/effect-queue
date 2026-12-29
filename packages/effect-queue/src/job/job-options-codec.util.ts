import type { AttemptRecording } from './job-history.type.ts';
import type { JobScheduleReference, Retention, StoredJobOptions } from './job.type.ts';

type OptionalKey = {
  [K in keyof StoredJobOptions]-?: undefined extends StoredJobOptions[K] ? K : never;
}[keyof StoredJobOptions];

type Part<Value> = {
  readonly name: string;
  readonly pack: (value: Value) => string;
  readonly unpack: (text: string) => Value;
};

/**
 * The options that only some jobs have. Each is written as `name=value` after the six that every job has, and only when
 * it is set. The name has only letters, and the value no semicolon. In Lua, `optionIn(meta, name)` reads one.
 */
const OPTIONAL_PARTS: { readonly [K in OptionalKey]: Part<NonNullable<StoredJobOptions[K]>> } = {
  removeOnCancel: { name: 'cancel', pack: packRetention, unpack: unpackRetention },
  timeoutMs: { name: 'timeout', pack: String, unpack: Number },
  recordAttempts: { name: 'record', pack: String, unpack: (text) => text as AttemptRecording },
  keepLogs: { name: 'logs', pack: String, unpack: Number },
  schedule: { name: 'schedule', pack: packSchedule, unpack: unpackSchedule },
  // In Lua, `laneIn(meta)` unpacks it, so the keys of a lane have its name as it was given.
  lane: { name: 'lane', pack: encodeURIComponent, unpack: decodeURIComponent },
  startsBefore: { name: 'before', pack: String, unpack: Number },
};

const OPTIONAL_ENTRIES = Object.entries(OPTIONAL_PARTS) as ReadonlyArray<readonly [OptionalKey, Part<unknown>]>;

/**
 * Job options as one short string, for a store that keeps them with every job: `3;e1000;300000;0.25;1000/;5000/` in
 * place of 150 characters of JSON. Its first parts are attempts, backoff type and delay, maxDelay, jitter,
 * removeOnComplete and removeOnFail. Jobs are stored that way, so those stay as they are; what is new goes in
 * `OPTIONAL_PARTS`.
 */
export function packJobOptions(options: StoredJobOptions): string {
  const { delay, jitter, maxDelay, type } = options.backoff;
  const parts = [
    options.attempts,
    `${type === 'fixed' ? 'f' : 'e'}${delay}`,
    maxDelay ?? '',
    jitter ?? '',
    packRetention(options.removeOnComplete),
    packRetention(options.removeOnFail),
  ];
  for (const [key, { name, pack }] of OPTIONAL_ENTRIES) {
    if (options[key] !== undefined) {
      parts.push(`${name}=${pack(options[key])}`);
    }
  }
  return parts.join(';');
}

/** Leaves out what it does not know, which a newer version wrote. */
export function unpackJobOptions(packed: string): StoredJobOptions {
  const [attempts = '', backoff = '', maxDelay = '', jitter = '', removeOnComplete = '', removeOnFail = '', ...rest] =
    packed.split(';');
  const optional: Partial<StoredJobOptions> = Object.fromEntries(
    OPTIONAL_ENTRIES.flatMap(([key, { name, unpack }]) => {
      const part = rest.find((text) => text.startsWith(`${name}=`));
      return part === undefined ? [] : [[key, unpack(part.slice(name.length + 1))]];
    }),
  );
  return {
    attempts: Number(attempts),
    backoff: {
      type: backoff.startsWith('f') ? 'fixed' : 'exponential',
      delay: Number(backoff.slice(1)),
      ...(maxDelay === '' ? {} : { maxDelay: Number(maxDelay) }),
      ...(jitter === '' ? {} : { jitter: Number(jitter) }),
    },
    removeOnComplete: unpackRetention(removeOnComplete),
    removeOnFail: unpackRetention(removeOnFail),
    ...optional,
  };
}

/** `1` to remove, `0` to keep, or `count/age` with an empty part for an unset limit. */
function packRetention(retention: Retention): string {
  return typeof retention === 'boolean' ? String(Number(retention)) : `${retention.count ?? ''}/${retention.age ?? ''}`;
}

function unpackRetention(packed: string): Retention {
  const [count = '', age] = packed.split('/');
  if (age === undefined) {
    return packed === '1';
  }
  return { ...(count === '' ? {} : { count: Number(count) }), ...(age === '' ? {} : { age: Number(age) }) };
}

function packSchedule({ dueAt, id }: JobScheduleReference): string {
  return `${dueAt}/${packScheduleId(id)}`;
}

/** The Redis scripts write `;schedule=<due time>/<this>` after the options of a schedule's job. */
export function packScheduleId(id: string): string {
  return encodeURIComponent(id);
}

function unpackSchedule(packed: string): JobScheduleReference {
  const slash = packed.indexOf('/');
  return { id: decodeURIComponent(packed.slice(slash + 1)), dueAt: Number(packed.slice(0, slash)) };
}
