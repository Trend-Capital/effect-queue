import { PgClient } from '@effect/sql-pg';
import { PostgresBackend } from '@trendcapital/effect-queue/postgres';
import { Layer, Redacted } from 'effect';
import { env } from './env.ts';

export const Store = PostgresBackend.layer().pipe(
  Layer.provide(PgClient.layer({ url: Redacted.make(env('POSTGRES_URL')) })),
);
