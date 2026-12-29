import { RedisBackend } from '@trendcapital/effect-queue/redis';
import { Layer } from 'effect';
import { env } from './env.ts';
import { platform } from './platform.ts';

export const Store = RedisBackend.layer().pipe(Layer.provide(platform.redis(env('REDIS_URL'))));
