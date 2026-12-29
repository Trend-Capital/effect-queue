import { PgClient } from '@effect/sql-pg';
import { Layer, Redacted } from 'effect';
import { PostgresBackend } from 'effect-queue/postgres';
import { env } from './env.ts';

export const Store = PostgresBackend.layer().pipe(
  Layer.provide(PgClient.layer({ url: Redacted.make(env('POSTGRES_URL')) })),
);
