import { postgres } from '@trendcapital/effect-queue-nestjs/postgres';
import { env } from './env.ts';

export const Store = postgres({ url: env('POSTGRES_URL') });
