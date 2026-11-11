import { PgClient } from '@effect/sql-pg';
import { Layer, Redacted } from 'effect';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';

export const POSTGRES_URL = process.env['POSTGRES_URL'] ?? 'postgres://postgres:postgres@localhost:56391/postgres';

/** A pooled client. It provides both `PgClient` and the generic `SqlClient`, as the same object. */
export const POSTGRES_CLIENT = PgClient.layer({ url: Redacted.make(POSTGRES_URL) });

export const POSTGRES_BACKENDS = {
  postgres: PostgresBackend.layer().pipe(Layer.provide(POSTGRES_CLIENT)),
} as const;
