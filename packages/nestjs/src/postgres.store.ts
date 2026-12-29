import { PgClient } from '@effect/sql-pg';
import type { QueueBackend } from '@trendcapital/effect-queue';
import { PostgresBackend, PostgresRelay } from '@trendcapital/effect-queue/postgres';
import type { PostgresBackendOptions, PostgresRelayOptions } from '@trendcapital/effect-queue/postgres';
import type { RelayStore } from '@trendcapital/effect-queue/relay';
import { Layer, Redacted } from 'effect';

type ClientOptions = Omit<PgClient.PgPoolConfig, 'url' | 'password'>;

/** What `PgClient` of `@effect/sql-pg` takes, such as `host`, `ssl` or `maxConnections` (10 by default), and: */
export type PostgresConnectionOptions = ClientOptions & {
  /** `postgres://user:password@host:5432/database` */
  readonly url?: string | undefined;
  readonly password?: string | undefined;
};

export type PostgresStoreOptions = PostgresConnectionOptions & PostgresBackendOptions;

export type PostgresRelayStoreOptions = PostgresConnectionOptions & PostgresRelayOptions;

/**
 * Queues in Postgres: `EffectQueueModule.forRoot({ backend: postgres({ url }) })`. It creates its tables when the app starts, unless
 * `migrate` is false.
 */
export function postgres({
  migrate,
  pollInterval,
  prefix,
  ...options
}: PostgresStoreOptions): Layer.Layer<QueueBackend, unknown> {
  return Layer.provide(PostgresBackend.layer({ migrate, pollInterval, prefix }), client(options));
}

/** A relay over Postgres: `RelayModule.forRoot({ store: postgresRelay({ url }) })`. */
export function postgresRelay({
  migrate,
  pollInterval,
  prefix,
  ...options
}: PostgresRelayStoreOptions): Layer.Layer<RelayStore, unknown> {
  return Layer.provide(PostgresRelay.layer({ migrate, pollInterval, prefix }), client(options));
}

function client({ password, url, ...options }: PostgresConnectionOptions) {
  return PgClient.layer({
    ...options,
    ...(url === undefined ? {} : { url: Redacted.make(url) }),
    ...(password === undefined ? {} : { password: Redacted.make(password) }),
  });
}
