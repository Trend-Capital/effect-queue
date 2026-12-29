import { expect, it } from '@effect/vitest';
import { Effect } from 'effect';
import { makeHub } from './hub.relay.ts';
import type { RelayChange, RelayInbound, RelayRecord, RelayStoreShape } from './relay-store.service.ts';

const message = (id: number): RelayRecord => ({ id, at: 0, topic: 'a', data: `${id}`, isRetained: true });

it.live('does not go back to a retained value that a message has replaced, which came before the answer', () =>
  Effect.gen(function* () {
    const asked: Array<RelayChange> = [];
    let tell: (event: RelayInbound) => void = () => undefined;
    const store = {
      connect: (_namespace, { onEvent }) =>
        Effect.sync(() => {
          tell = onEvent;
          return { change: (changes) => Effect.sync(() => void asked.push(...changes)) };
        }),
    } as Partial<RelayStoreShape> as RelayStoreShape;
    const answer = (nth: number, event: Omit<Extract<RelayInbound, { _tag: 'Subscribed' }>, '_tag' | 'token'>) =>
      Effect.gen(function* () {
        yield* Effect.repeat(Effect.yieldNow, { until: () => asked.length > nth });
        const change = asked[nth];
        tell({ _tag: 'Subscribed', token: change?.type === 'subscribe' ? change.token : -1, ...event });
      });

    const subscribe = yield* makeHub(store, 'test', { name: undefined, resumeMs: 1_000 });
    const [take] = yield* Effect.all([subscribe('a', 1), answer(0, { asOf: 0, retained: [] })], {
      concurrency: 'unbounded',
    });
    tell({ _tag: 'Message', record: message(1) });
    tell({ _tag: 'Message', record: message(2) });
    // 1 was dropped, so the store is asked for the values again, and reads 2.
    expect(yield* take).toMatchObject([{ _tag: 'Gap' }, { _tag: 'Item', item: { id: 2 } }]);
    yield* Effect.repeat(Effect.yieldNow, { until: () => asked.length === 2 });
    tell({ _tag: 'Lost' });
    // It reads 3, and 4 is here before its answer.
    tell({ _tag: 'Message', record: message(4) });
    yield* answer(2, { asOf: 3, retained: [message(3)], replaced: new Map([['a', 4]]) });
    expect(yield* take).toMatchObject([
      { _tag: 'Gap', reason: 'interrupted' },
      { item: { id: 4 }, isRetained: false },
    ]);
    tell({ _tag: 'Message', record: message(5) });
    expect(yield* take).toMatchObject([{ item: { id: 5 }, isRetained: false }]);
  }).pipe(Effect.scoped),
);
