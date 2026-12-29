import { BunRedis } from '@effect/platform-bun';
import { PgClient } from '@effect/sql-pg';
import { MemoryBackend } from '@trendcapital/effect-queue';
import type { QueueBackend } from '@trendcapital/effect-queue';
import { PostgresBackend } from '@trendcapital/effect-queue/postgres';
import { RedisBackend } from '@trendcapital/effect-queue/redis';
import { Effect, Layer, Redacted, References } from 'effect';
import type { Scope } from 'effect';
import type { ActionRequest } from '../../src/action.definition.ts';
import type { ActionResponse, ErrorResponse } from '../../src/api.type.ts';

const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';
const POSTGRES_URL = process.env['POSTGRES_URL'] ?? 'postgres://postgres:postgres@localhost:56391/postgres';

export const BACKENDS: Readonly<Record<string, Layer.Layer<QueueBackend, unknown>>> = {
  memory: MemoryBackend.layer,
  redis: RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL }))),
  postgres: PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(POSTGRES_URL) }))),
};

/** Runs `body` with a store of its own connection, whose scope ends before the store closes, and without logs. */
export function runTest<E>(
  layer: Layer.Layer<QueueBackend, unknown>,
  body: Effect.Effect<void, E, QueueBackend | Scope.Scope>,
): Effect.Effect<void, unknown> {
  return body.pipe(Effect.scoped, Effect.provide(layer), Effect.provideService(References.MinimumLogLevel, 'None'));
}

export const ORIGIN = 'https://ops.example.com';
export const BASE = `${ORIGIN}/admin/queues`;

type Handler = (request: Request) => Promise<Response>;
type Fields = Readonly<Record<string, string | number>>;

export function readRequest(
  name: string,
  fields: Fields = {},
  headers: Readonly<Record<string, string>> = {},
): Request {
  const query = new URLSearchParams(
    Object.entries(fields).map(([field, value]): [string, string] => [field, String(value)]),
  );
  return new Request(`${BASE}/queue-api/${name}?${query.toString()}`, { headers });
}

export function actionRequest(body: unknown, headers: Readonly<Record<string, string>> = {}): Request {
  return new Request(`${BASE}/queue-api/action`, {
    method: 'POST',
    headers: { origin: ORIGIN, host: 'ops.example.com', 'content-type': 'application/json', ...headers },
    body: JSON.stringify(body),
  });
}

/** What the page does with a dashboard, in Effect. */
export function clientOf(fetch: Handler) {
  const answer = <A>(request: Request) =>
    Effect.promise(async () => {
      const response = await fetch(request);
      const body = (await response.json()) as A | ErrorResponse;
      if (!response.ok) {
        throw new Error(`${response.status}: ${(body as ErrorResponse).error}`);
      }
      return body as A;
    });
  return {
    read: <A>(name: string, fields?: Fields) => answer<A>(readRequest(name, fields)),
    act: (action: ActionRequest) => answer<ActionResponse>(actionRequest(action)),
    /** The status and the error of an answer that is not to be a success. */
    refusal: (request: Request) =>
      Effect.promise(async () => {
        const response = await fetch(request);
        const { error } = (await response.json()) as ErrorResponse;
        return `${response.status}: ${error}`;
      }),
  };
}
