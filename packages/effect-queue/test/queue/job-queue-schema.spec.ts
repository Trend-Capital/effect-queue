import { describe, expect, it } from '@effect/vitest';
import { Effect, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import * as MemoryBackend from '../../src/backend/memory.backend.ts';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { JobState } from '../../src/job/job.type.ts';
import { InvalidJobOptionsError } from '../../src/queue/invalid-job-options.error.ts';
import * as JobQueue from '../../src/queue/job-queue.definition.ts';
import * as JobWorker from '../../src/worker/job.worker.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { ALL_BACKENDS, awaitState, FAST, NO_JOBS } from '../support/job-test.util.ts';

const Order = Schema.Struct({
  id: Schema.Number,
  placedAt: Schema.Date,
  note: Schema.optional(Schema.String),
  coupon: Schema.NullOr(Schema.String),
  channel: Schema.Literals(['web', 'store']),
  customer: Schema.Struct({ name: Schema.String, tags: Schema.Array(Schema.String) }),
  lines: Schema.Array(Schema.Struct({ sku: Schema.String, quantity: Schema.Number, priceInCents: Schema.BigInt })),
  discount: Schema.Union([
    Schema.Struct({ kind: Schema.Literal('percent'), value: Schema.Number }),
    Schema.Struct({ kind: Schema.Literal('none') }),
  ]),
});
type Order = typeof Order.Type;

const Invoice = Schema.Struct({ number: Schema.String, issuedAt: Schema.Date, lines: Schema.Array(Schema.String) });

const ORDER: Order = {
  id: 42,
  placedAt: new Date('2026-02-28T23:59:59.999Z'),
  note: 'leave at the door',
  coupon: 'WELCOME',
  channel: 'web',
  customer: { name: 'Ada Lovelace', tags: ['vip', 'beta'] },
  lines: [
    { sku: 'book-1', quantity: 2, priceInCents: 1_999n },
    { sku: 'pen-7', quantity: 10, priceInCents: 9_007_199_254_740_993n },
  ],
  discount: { kind: 'percent', value: 12.5 },
};

/** Zeros, empty strings and arrays, null, and an omitted optional field: the values a lossy codec gets wrong. */
const EDGE_ORDER: Order = {
  id: 0,
  placedAt: new Date(0),
  coupon: null,
  channel: 'store',
  customer: { name: '', tags: [] },
  lines: [],
  discount: { kind: 'none' },
};

const UNICODE = 'naïve café — 日本語 😀 "quoted" \\ back\\slash \n newline \t tab ‮ rtl';

function makeOrderQueue() {
  return JobQueue.define({ name: uniqueQueueName('order-ship'), payload: Order, result: Invoice });
}

function onMemory(body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  return () => runTest(MemoryBackend.layer, body);
}

describe('JobQueue schemas', () => {
  it.live(
    'returns a payload with dates, bigints, unions and nested data exactly as dispatched',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const { id } = yield* queue.dispatch(ORDER);
        const job = Option.getOrThrow(yield* queue.getJob(id));
        expect(job.payload).toEqual(ORDER);
        expect(job.payload.placedAt).toBeInstanceOf(Date);
        expect(job.payload.lines[1]?.priceInCents).toBe(9_007_199_254_740_993n);
        const [listed] = (yield* queue.getJobs(JobState.WAITING)).jobs;
        expect(listed?.payload).toEqual(ORDER);
      }),
    ),
  );

  it.live(
    'keeps zeros, empty strings, empty arrays, null and an omitted optional field',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const { id } = yield* queue.dispatch(EDGE_ORDER);
        const { payload } = Option.getOrThrow(yield* queue.getJob(id));
        expect(payload).toEqual(EDGE_ORDER);
        expect(payload.id).toBe(0);
        expect(payload.customer.name).toBe('');
        expect(payload.coupon).toBeNull();
        expect('note' in payload && payload.note !== undefined).toBe(false);
        expect(payload.placedAt.getTime()).toBe(0);
      }),
    ),
  );

  it.live(
    'stores the payload as the JSON form of the schema, not of the value',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const backend = yield* QueueBackend;
        const { id } = yield* queue.dispatch(ORDER);
        const record = Option.getOrThrow(yield* backend.getJob(queue.name, id));
        const stored = JSON.parse(record.data) as {
          placedAt: unknown;
          lines: ReadonlyArray<{ priceInCents: unknown }>;
        };
        expect(stored.placedAt).toBe('2026-02-28T23:59:59.999Z');
        expect(stored.lines[1]?.priceInCents).toBe('9007199254740993');
      }),
    ),
  );

  it.live.each([
    ['a string', Schema.String, 'hello'],
    ['an empty string', Schema.String, ''],
    ['zero', Schema.Number, 0],
    ['a negative fraction', Schema.Number, -0.5],
    ['false', Schema.Boolean, false],
    ['null', Schema.Null, null],
    ['an empty array', Schema.Array(Schema.Number), []],
    ['an array', Schema.Array(Schema.Number), [3, 2, 1]],
    ['a date', Schema.Date, new Date('2026-11-24T12:00:00Z')],
    ['a tuple', Schema.Tuple([Schema.String, Schema.Number]), ['a', 1] as const],
    ['a record', Schema.Record(Schema.String, Schema.Number), { a: 1, b: 2 }],
  ] as ReadonlyArray<readonly [string, Schema.Codec<unknown, unknown>, unknown]>)(
    'round-trips %s as the whole payload',
    ([, schema, value]) => {
      const queue = JobQueue.define({ name: uniqueQueueName('value-store'), payload: schema });
      return runTest(
        MemoryBackend.layer,
        Effect.gen(function* () {
          const { id } = yield* queue.dispatch(value);
          expect(Option.getOrThrow(yield* queue.getJob(id)).payload).toEqual(value);
        }),
      );
    },
  );

  it('defaults the result schema to Void', () => {
    const queue = JobQueue.define({ name: 'cache-warm', payload: Schema.String });
    expect(queue.result).toBe(Schema.Void);
    expect(queue.payload).toBe(Schema.String);
    expect(queue.name).toBe('cache-warm');
  });

  it.live(
    'completes a job of a queue without a result schema with no result',
    onMemory(
      Effect.gen(function* () {
        const queue = JobQueue.define({ name: uniqueQueueName('cache-warm'), payload: Schema.String });
        yield* JobWorker.run(queue, () => Effect.void, FAST).pipe(Effect.forkScoped);
        const { id } = yield* queue.dispatch('home-page');
        const job = yield* awaitState(queue, id, JobState.COMPLETED);
        expect(job.result).toBeUndefined();
        expect(job.payload).toBe('home-page');
      }),
    ),
  );

  it.live(
    'leaves the result undefined until the job completes',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const { id } = yield* queue.dispatch(ORDER);
        const job = Option.getOrThrow(yield* queue.getJob(id));
        expect(job.result).toBeUndefined();
        expect(job.progress).toBeUndefined();
        expect(job.failedReason).toBeUndefined();
      }),
    ),
  );

  it.live(
    'fails dispatch with SchemaError for a payload the schema rejects, storing nothing',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const invalid: ReadonlyArray<unknown> = [
          { ...ORDER, id: 'forty-two' },
          { ...ORDER, placedAt: '2026-02-28' },
          { ...ORDER, channel: 'phone' },
          { ...ORDER, customer: { name: 'Ada' } },
          { ...ORDER, discount: { kind: 'percent' } },
          { ...ORDER, placedAt: new Date('not a date') },
          null,
          'an order',
        ];
        for (const payload of invalid) {
          const error = yield* Effect.flip(queue.dispatch(payload as Order));
          expect(Schema.isSchemaError(error)).toBe(true);
        }
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    ),
  );

  it.live(
    'enforces schema checks on dispatch',
    onMemory(
      Effect.gen(function* () {
        const queue = JobQueue.define({
          name: uniqueQueueName('page-render'),
          payload: Schema.Struct({ page: Schema.Int, slug: Schema.NonEmptyString }),
        });
        expect(Schema.isSchemaError(yield* Effect.flip(queue.dispatch({ page: 1.5, slug: 'a' })))).toBe(true);
        expect(Schema.isSchemaError(yield* Effect.flip(queue.dispatch({ page: 1, slug: '' })))).toBe(true);
        const { id } = yield* queue.dispatch({ page: 1, slug: 'a' });
        expect(Option.getOrThrow(yield* queue.getJob(id)).payload).toEqual({ page: 1, slug: 'a' });
        expect((yield* queue.getCounts()).waiting).toBe(1);
      }),
    ),
  );

  it.live(
    'stores none of a dispatchMany when one payload is invalid',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const error = yield* Effect.flip(
          queue.dispatchMany([
            { payload: ORDER, options: { jobId: 'first' } },
            { payload: { ...ORDER, id: 'two' } as unknown as Order },
            { payload: EDGE_ORDER, options: { jobId: 'third' } },
          ]),
        );
        expect(Schema.isSchemaError(error)).toBe(true);
        expect(yield* queue.getJob('first')).toEqual(Option.none());
        expect(yield* queue.getJob('third')).toEqual(Option.none());
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    ),
  );

  it.live(
    'stores none of a dispatchMany when one item has invalid options',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const error = yield* Effect.flip(
          queue.dispatchMany([
            { payload: ORDER, options: { jobId: 'first' } },
            { payload: ORDER, options: { jobId: 'second', delay: '1 minute' } },
            { payload: ORDER, options: { jobId: 'third', attempts: 0 } },
          ]),
        );
        expect(error).toBeInstanceOf(InvalidJobOptionsError);
        expect(yield* queue.getJob('first')).toEqual(Option.none());
        expect(yield* queue.getCounts()).toEqual(NO_JOBS);
      }),
    ),
  );

  it.live(
    'fails getJob with SchemaError when a stored payload no longer decodes',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const backend = yield* QueueBackend;
        const stale = { options: queue.defaults, priority: 0, delayMs: 0 };
        yield* backend.add(queue.name, [
          { id: 'old-shape', data: '{"orderId":42}', ...stale },
          { id: 'not-json', data: 'order 42', ...stale },
        ]);
        expect(Schema.isSchemaError(yield* Effect.flip(queue.getJob('old-shape')))).toBe(true);
        expect(Schema.isSchemaError(yield* Effect.flip(queue.getJob('not-json')))).toBe(true);
        // The jobs are still there for a definition that can read them, and counting never decodes.
        expect((yield* queue.getCounts()).waiting).toBe(2);
        expect(Option.isSome(yield* backend.getJob(queue.name, 'old-shape'))).toBe(true);
      }),
    ),
  );

  it.live(
    'fails getJob with SchemaError when a stored result no longer decodes, and lists the job as unreadable',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const backend = yield* QueueBackend;
        const { id } = yield* queue.dispatch(ORDER);
        yield* backend.claim(queue.name, { token: 'manual', lockMs: 5_000 });
        yield* backend.complete(queue.name, { id, token: 'manual', result: '{"number":7}', retention: false });
        expect(Schema.isSchemaError(yield* Effect.flip(queue.getJob(id)))).toBe(true);
        const page = yield* queue.getJobs(JobState.COMPLETED);
        expect(page.jobs).toEqual([]);
        expect(page.unreadable.map(({ record }) => [record.id, record.result])).toEqual([[id, '{"number":7}']]);
        expect(page.unreadable[0]?.error.message).toContain('Expected string');
      }),
    ),
  );

  it.live(
    'returns progress as parsed JSON, or as the raw string when it is not JSON',
    onMemory(
      Effect.gen(function* () {
        const queue = makeOrderQueue();
        const backend = yield* QueueBackend;
        const { id } = yield* queue.dispatch(ORDER);
        yield* backend.claim(queue.name, { token: 'manual', lockMs: 5_000 });
        const progressAfter = (progress: string) =>
          backend.updateProgress(queue.name, { id, token: 'manual', progress }).pipe(
            Effect.andThen(queue.getJob(id)),
            Effect.map((job) => Option.getOrThrow(job).progress),
          );
        expect(yield* progressAfter('{"percent":50}')).toEqual({ percent: 50 });
        expect(yield* progressAfter('75')).toBe(75);
        expect(yield* progressAfter('"halfway"')).toBe('halfway');
        expect(yield* progressAfter('false')).toBe(false);
        expect(yield* progressAfter('null')).toBeNull();
        expect(yield* progressAfter('almost there')).toBe('almost there');
      }),
    ),
  );

  it.effect('encodes and decodes payloads and results as the stored strings', () => {
    const queue = makeOrderQueue();
    return Effect.gen(function* () {
      const data = yield* queue.encodePayload(ORDER);
      expect(typeof data).toBe('string');
      expect((JSON.parse(data) as { placedAt: unknown }).placedAt).toBe('2026-02-28T23:59:59.999Z');
      expect(yield* queue.decodePayload(data)).toEqual(ORDER);

      const invoice = { number: 'INV-1', issuedAt: new Date('2026-03-01T00:00:00Z'), lines: ['book-1'] };
      const result = yield* queue.encodeResult(invoice);
      expect(JSON.parse(result)).toEqual({
        number: 'INV-1',
        issuedAt: '2026-03-01T00:00:00.000Z',
        lines: ['book-1'],
      });
      expect(yield* queue.decodeResult(result)).toEqual(invoice);

      expect(Schema.isSchemaError(yield* Effect.flip(queue.decodePayload('not json')))).toBe(true);
      expect(Schema.isSchemaError(yield* Effect.flip(queue.decodePayload('{"id":1}')))).toBe(true);
      expect(Schema.isSchemaError(yield* Effect.flip(queue.decodeResult('{"number":7}')))).toBe(true);
      expect(Schema.isSchemaError(yield* Effect.flip(queue.encodePayload({ id: 'x' } as unknown as Order)))).toBe(true);
      expect(
        Schema.isSchemaError(yield* Effect.flip(queue.encodeResult({ number: 7 } as unknown as typeof Invoice.Type))),
      ).toBe(true);
    });
  });
});

for (const [backendName, backendLayer] of Object.entries(ALL_BACKENDS)) {
  describe(`JobQueue schemas on ${backendName}`, () => {
    it.live(
      'carries dates, bigints and unicode through the store, into the handler and back as a result',
      () => {
        return runTest(
          backendLayer,
          Effect.gen(function* () {
            const queue = makeOrderQueue();
            const seen: Array<Order> = [];
            yield* JobWorker.run(
              queue,
              ({ payload }) =>
                Effect.sync(() => {
                  seen.push(payload);
                  return { number: `INV-${payload.id}`, issuedAt: payload.placedAt, lines: [payload.customer.name] };
                }),
              FAST,
            ).pipe(Effect.forkScoped);
            const order: Order = { ...ORDER, note: UNICODE, customer: { name: UNICODE, tags: ['é', '😀', ''] } };
            const [full, edge] = yield* queue.dispatchMany([{ payload: order }, { payload: EDGE_ORDER }]);

            const job = yield* awaitState(queue, full?.id ?? '', JobState.COMPLETED);
            expect(job.payload).toEqual(order);
            expect(job.result).toEqual({ number: 'INV-42', issuedAt: order.placedAt, lines: [UNICODE] });
            expect(job.result?.issuedAt).toBeInstanceOf(Date);
            expect((yield* awaitState(queue, edge?.id ?? '', JobState.COMPLETED)).payload).toEqual(EDGE_ORDER);
            expect(seen).toContainEqual(order);
            expect(seen).toContainEqual(EDGE_ORDER);

            const { jobs: completed } = yield* queue.getJobs(JobState.COMPLETED);
            expect(completed.map((listed) => listed.payload.id).sort()).toEqual([0, 42]);
          }),
        );
      },
      15_000,
    );
  });
}
