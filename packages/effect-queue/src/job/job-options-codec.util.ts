import type { Retention, StoredJobOptions } from './job.type.ts';

/**
 * Job options as one short string, for a store that keeps them with every job: `3;e1000;300000;0.25;1000/;5000/` in
 * place of 150 characters of JSON. Its parts are attempts, backoff type and delay, maxDelay, jitter, removeOnComplete and
 * removeOnFail, which comes last because a Redis script reads it.
 */
export function packJobOptions(options: StoredJobOptions): string {
  const { delay, jitter, maxDelay, type } = options.backoff;
  return [
    options.attempts,
    `${type === 'fixed' ? 'f' : 'e'}${delay}`,
    maxDelay ?? '',
    jitter ?? '',
    packRetention(options.removeOnComplete),
    packRetention(options.removeOnFail),
  ].join(';');
}

export function unpackJobOptions(packed: string): StoredJobOptions {
  const [attempts = '', backoff = '', maxDelay = '', jitter = '', removeOnComplete = '', removeOnFail = ''] =
    packed.split(';');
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
