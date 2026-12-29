import { expect, it } from '@effect/vitest';
import { Effect, Layer } from 'effect';
import { Redis } from 'effect/persistence';
import { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import type { NewJob } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import { newJob } from '../support/backend-test.util.ts';
import { runTest } from '../support/effect-test.util.ts';
import { REDIS_CLIENTS } from '../support/redis.util.ts';

function add(queue: string, id: string, overrides: Partial<NewJob> = {}) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) => backend.add(queue, [newJob(id, overrides)]));
}

for (const [name, makeClient] of Object.entries(REDIS_CLIENTS)) {
  it.live(`lists the queues that were made before queues were listed, with ${name}`, () => {
    const prefix = `old[*]${crypto.randomUUID()}`;
    return runTest(
      RedisBackend.layer({ prefix }).pipe(Layer.provideMerge(makeClient())),
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const redis = yield* Redis.Redis;
        yield* add('old', 'a');
        yield* add('older', 'a');
        yield* redis.send('DEL', `${prefix}:queues`);
        yield* add('new', 'a');
        expect(yield* backend.getQueues).toEqual(['new', 'old', 'older']);
        yield* backend.obliterate('old');
        expect(yield* backend.getQueues).toEqual(['new', 'older']);
        yield* backend.obliterate('older');
        yield* backend.obliterate('new');
        yield* redis.send('DEL', `${prefix}:queues-complete`);
      }),
    );
  });
}
