import { Effect } from 'effect';
import type { WorkerReport } from '../../backend/contract/workers.type.ts';
import { QueueBackend } from '../../backend/queue-backend.service.ts';
import { expect, uniqueQueueName } from './suite.util.ts';
import type { Suite } from './suite.util.ts';

const TTL = 30_000;

function report(id: string, overrides: Partial<WorkerReport> = {}): WorkerReport {
  return {
    id,
    name: undefined,
    host: 'host-1',
    processId: 42,
    version: '1.2.3',
    status: 'running',
    concurrency: 5,
    active: 0,
    ...overrides,
  };
}

const idsOf = (queue: string) =>
  Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.getWorkers([queue])).pipe(
    Effect.map((workers) => workers.map(({ id }) => id)),
  );

export function workersConformance({ describe, it, name }: Suite): void {
  describe(`live workers on ${name}`, () => {
    function test<E>(title: string, body: (queue: string) => Effect.Effect<void, E, QueueBackend>): void {
      it(
        title,
        Effect.suspend(() => body(uniqueQueueName('workers'))),
        20_000,
      );
    }

    test('are listed with what they last said, in the order in which they started', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        expect(yield* backend.getWorkers([queue])).toEqual([]);
        const unnamed = report('b', { host: undefined, processId: undefined });
        yield* backend.reportWorker(queue, unnamed, TTL);
        yield* Effect.sleep('5 millis');
        yield* backend.reportWorker(queue, report('a', { name: 'näme; "quoted"' }), TTL);
        const [first] = yield* backend.getWorkers([queue]);
        yield* Effect.sleep('5 millis');
        yield* backend.reportWorker(queue, { ...unnamed, status: 'paused', active: 3 }, TTL);

        const workers = yield* backend.getWorkers([queue]);
        expect(workers).toEqual([
          {
            ...unnamed,
            queue,
            status: 'paused',
            active: 3,
            startedAt: first?.startedAt,
            lastSeenAt: expect.any(Number) as number,
          },
          {
            ...report('a', { name: 'näme; "quoted"' }),
            queue,
            startedAt: expect.any(Number) as number,
            lastSeenAt: expect.any(Number) as number,
          },
        ]);
        expect(first?.startedAt).toBe(first?.lastSeenAt);
        expect(workers[0]?.lastSeenAt).toBeGreaterThan(first?.lastSeenAt ?? Infinity);
        expect(yield* idsOf(uniqueQueueName('workers'))).toEqual([]);
      }));

    test('are read for several queues at once, queue by queue', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const other = uniqueQueueName('workers');
        yield* backend.reportWorker(queue, report('a'), TTL);
        yield* backend.reportWorker(other, report('a'), TTL);
        yield* backend.reportWorker(other, report('b'), TTL);
        const workers = yield* backend.getWorkers([other, uniqueQueueName('workers'), queue]);
        expect(workers.map((worker) => worker.queue)).toEqual([other, other, queue]);
        expect(yield* backend.getWorkers([])).toEqual([]);
      }));

    test('are gone once they say so, or have said nothing for too long', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.reportWorker(queue, report('alive'), TTL);
        yield* backend.reportWorker(queue, report('stopped'), TTL);
        yield* backend.reportWorker(queue, report('crashed'), 100);
        expect((yield* idsOf(queue)).toSorted()).toEqual(['alive', 'crashed', 'stopped']);
        yield* backend.forgetWorker(queue, 'stopped');
        yield* backend.forgetWorker(queue, 'unknown');
        yield* Effect.sleep('120 millis');
        expect(yield* idsOf(queue)).toEqual(['alive']);
        // It was only slow. It starts again as far as anyone can tell.
        yield* backend.reportWorker(queue, report('crashed'), TTL);
        const workers = yield* backend.getWorkers([queue]);
        expect(workers.map(({ id }) => id)).toEqual(['alive', 'crashed']);
        expect(workers[1]?.startedAt).toBe(workers[1]?.lastSeenAt);
      }));

    test('are gone with the queue, until they report again', (queue) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.reportWorker(queue, report('a'), TTL);
        yield* backend.obliterate(queue);
        expect(yield* idsOf(queue)).toEqual([]);
        yield* backend.reportWorker(queue, report('a'), TTL);
        expect(yield* idsOf(queue)).toEqual(['a']);
      }));
  });
}
