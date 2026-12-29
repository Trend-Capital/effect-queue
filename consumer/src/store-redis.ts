import { Layer } from 'effect';
import { RedisBackend } from 'effect-queue/redis';
import { env } from './env.ts';
import { platform } from './platform.ts';

export const Store = RedisBackend.layer().pipe(Layer.provide(platform.redis(env('REDIS_URL'))));
