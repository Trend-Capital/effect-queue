import { postgres } from '@effect-queue/nestjs/postgres';
import { env } from './env.ts';

export const Store = postgres({ url: env('POSTGRES_URL') });
