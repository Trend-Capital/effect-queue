import { redis } from '@effect-queue/nestjs/redis';
import { env } from './env.ts';

export const Store = redis({ url: env('REDIS_URL') });
