import { Effect } from 'effect';
import { Redis } from 'effect/persistence';
import type { WakeOperations } from '../contract/wake.type.ts';
import { PRELUDE } from '../redis.lua.ts';
import type { RedisInternals } from './internal.redis.ts';

/** ARGV: prefix. */
const wakeScript = Redis.script((prefix: string) => [prefix, prefix], {
  numberOfKeys: 1,
  lua: `${PRELUDE}
if redis.call('EXISTS', key('ready'), key('delayed'), key('lane-turns'), key('lane-clock')) > 0 then
  wake()
end
`,
}).withReturnType<null>();

export function wakeOperations({ prefixOf, redis, run }: RedisInternals): WakeOperations {
  const wake = redis.eval(wakeScript);
  return {
    wake: (queue) => run(wake(prefixOf(queue)), 'wake a worker').pipe(Effect.asVoid),
  };
}
