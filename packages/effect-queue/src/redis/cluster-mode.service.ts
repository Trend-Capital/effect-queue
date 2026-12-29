import { Context } from 'effect';

/** Whether a script can only touch keys of one hash slot. `RedisCluster.layer` provides it along with `Redis.Redis`. */
export const IsRedisCluster = Context.Reference<boolean>('effect-queue/IsRedisCluster', { defaultValue: () => false });
