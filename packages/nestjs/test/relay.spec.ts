import { afterEach, describe, expect, it, vi } from '@effect/vitest';
import { Controller, Inject, Injectable, Logger, Sse } from '@nestjs/common';
import type { MessageEvent } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { ExpressAdapter } from '@nestjs/platform-express';
import { FastifyAdapter } from '@nestjs/platform-fastify';
import { LeaseHeldError, MemoryRelay, Topic } from '@trendcapital/effect-queue/relay';
import type { RelayMessage } from '@trendcapital/effect-queue/relay';
import { Effect, Layer, Schema } from 'effect';
import { firstValueFrom, map, take, toArray } from 'rxjs';
import type { Observable } from 'rxjs';
import { postgresRelay } from '../src/postgres.ts';
import { redisRelay } from '../src/redis.ts';
import { OnTopic, OnTopicGap, RelayModule, RelayService } from '../src/relay.ts';
import { closeApps, closeLater, makeModule, POSTGRES_URL, REDIS_URL, startModule } from './support/nest-app.util.ts';

const Progress = Topic.make('jobs.{id}.progress', { payload: Schema.Number, retain: '1 minute' });
const Changed = Topic.make('cache.changed', { payload: Schema.String });

const STORES = {
  // Built once, so that several apps can meet in it.
  memory: Layer.succeedContext(Effect.runSync(Effect.scoped(Layer.build(MemoryRelay.layer)))),
  Redis: redisRelay({ url: REDIS_URL }),
  Postgres: postgresRelay({ url: POSTGRES_URL, prefix: 'nest_' }),
};

afterEach(async () => {
  await closeApps();
  vi.restoreAllMocks();
});

for (const [storeName, store] of Object.entries(STORES)) {
  describe(`RelayModule on ${storeName}`, () => {
    const start = async (providers: Parameters<typeof makeModule>[0]['providers'] = [], namespace = makeNamespace()) =>
      await startModule(makeModule({ imports: [RelayModule.forRoot({ store, namespace })], providers }));

    it('publishes to subscribers, the retained value first', async () => {
      const relay = (await start()).get(RelayService);
      const own = Progress.with({ id: 7 });
      await relay.publish(own, 1);
      await using subscription = await relay.subscribe(own);
      await relay.publish(own, 2);
      const seen: Array<unknown> = [];
      for await (const event of subscription) {
        seen.push(event);
        if (seen.length === 2) {
          break;
        }
      }
      expect(seen).toMatchObject([
        { _tag: 'Message', params: { id: '7' }, payload: 1, isRetained: true },
        { payload: 2, isRetained: false },
      ]);
      expect((await relay.getRetained(Progress)).map(({ payload }) => payload)).toEqual([2]);
      expect(await relay.deleteRetained(own)).toBe(true);
      expect(await relay.getRetained(Progress)).toEqual([]);
    });

    it('ends a subscription when its signal aborts, when it is closed, and when the app does', async () => {
      const app = await start();
      const relay = app.get(RelayService);
      const readAll = async (options: { readonly signal?: AbortSignal } = {}) => {
        const subscription = await relay.subscribe(Changed, options);
        const seen: Array<unknown> = [];
        const ended = (async () => {
          for await (const event of subscription) {
            seen.push(event._tag === 'Message' ? event.payload : event);
          }
          return seen;
        })();
        return { close: subscription.close, ended, seen };
      };
      const controller = new AbortController();
      const [aborted, closed, open] = [await readAll({ signal: controller.signal }), await readAll(), await readAll()];
      await relay.publish(Changed, 'a');
      await vi.waitFor(() => expect([aborted.seen, closed.seen, open.seen]).toEqual([['a'], ['a'], ['a']]));
      controller.abort();
      expect(await aborted.ended).toEqual(['a']);
      await closed.close();
      expect(await closed.ended).toEqual(['a']);
      await relay.publish(Changed, 'b');
      await vi.waitFor(() => expect(open.seen).toEqual(['a', 'b']));
      await app.close();
      expect(await open.ended).toEqual(['a', 'b']);
      await expect(relay.publish(Changed, 'c')).rejects.toThrow(/closed its connection/);
      await expect(relay.subscribe(Changed, { signal: AbortSignal.abort() })).rejects.toThrow(/abort/i);
      const other = (await start()).get(RelayService);
      const early = new AbortController();
      const subscribing = other.subscribe(Changed, { signal: early.signal });
      early.abort();
      await expect(subscribing).rejects.toThrow(/abort/i);
    });

    it('is an Observable, for server-sent events, that lets go of the topic when nobody looks', async () => {
      const relay = (await start()).get(RelayService);
      const own = Progress.with({ id: 1 });
      await relay.publish(own, 1);
      const both = firstValueFrom(relay.observe(own).pipe(take(2), toArray()));
      await vi.waitFor(async () =>
        expect((await relay.getNodes()).map(({ patterns }) => patterns)).toEqual([[own.pattern]]),
      );
      await relay.publish(own, 2);
      expect(await both).toMatchObject([{ payload: 1 }, { payload: 2 }]);
      await vi.waitFor(
        async () => expect((await relay.getNodes()).flatMap(({ patterns }) => patterns)).toEqual([]),
        5_000,
      );
    });

    it('ends the responses that go on for ever before the server closes, which waits for them', async () => {
      for (const adapter of [new ExpressAdapter(), new FastifyAdapter()]) {
        const own = Progress.with({ id: 1 });
        @Controller()
        class Events {
          constructor(@Inject(RelayService) private readonly relay: RelayService) {}
          @Sse('progress')
          public progress(): Observable<MessageEvent> {
            return this.relay.observe(own).pipe(map((event) => ({ data: event })));
          }
        }
        const root = makeModule({
          imports: [RelayModule.forRoot({ store, namespace: makeNamespace() })],
          controllers: [Events],
        });
        const app = closeLater(await NestFactory.create(root, adapter, { logger: false }));
        await app.listen(0, '127.0.0.1');
        await app.get(RelayService).publish(own, 1);
        const response = await fetch(`${await app.getUrl()}/progress`);
        const reader = response.body?.pipeThrough(new TextDecoderStream()).getReader();
        let received = '';
        while (!received.includes('"payload":1')) {
          received += (await reader?.read())?.value ?? '';
        }
        await app.close();
        expect((await reader?.read())?.done).toBe(true);
      }
    });

    it('calls the methods with @OnTopic in every app, once they can use the rest of it', async () => {
      const heard: Array<string> = [];
      @Injectable()
      class Cache {
        private prefix = '';
        public onApplicationBootstrap(): void {
          this.prefix = 'heard ';
        }
        @OnTopic(Progress)
        public async onProgress({ params, payload }: RelayMessage<{ readonly id: string }, number>): Promise<void> {
          heard.push(`${this.prefix}${params.id} ${payload}`);
        }
        @OnTopic(Changed)
        public onChanged({ payload }: RelayMessage<object, string>): void {
          heard.push(`${this.prefix}${payload}`);
        }
      }
      const namespace = makeNamespace();
      const app = await start([Cache], namespace);
      await start([Cache], namespace);
      const relay = app.get(RelayService);
      await relay.publish(Progress.with({ id: 3 }), 50);
      await relay.publish(Changed, 'key');
      const expected = ['heard 3 50', 'heard 3 50', 'heard key', 'heard key'];
      await vi.waitFor(() => expect(heard.toSorted()).toEqual(expected), 5_000);
    });

    it('gives a lease to one at a time', async () => {
      const namespace = makeNamespace();
      const [one, other] = [await start([], namespace), await start([], namespace)].map((app) => app.get(RelayService));
      if (one === undefined || other === undefined) {
        throw new Error('two apps were started');
      }
      const lease = await one.lease('report');
      await lease.check();
      expect((await other.getLeases()).map(({ name }) => name)).toEqual(['report']);
      const refused = other.withLease('report', {}, async () => await Promise.resolve('no'));
      await expect(refused).rejects.toBeInstanceOf(LeaseHeldError);
      const waiting = other.withLease(
        'report',
        { wait: '10 seconds' },
        async ({ token }) => await Promise.resolve(token),
      );
      await lease.release();
      expect(lease.signal.aborted).toBe(true);
      expect(await waiting).toBeGreaterThan(lease.token);
      const failing = one.withLease('report', { wait: '10 seconds' }, async () => {
        throw new Error('the work failed');
      });
      await expect(failing).rejects.toThrow('the work failed');
      const controller = new AbortController();
      const stopped = one.withLease('report', { wait: '10 seconds', signal: controller.signal }, async ({ signal }) => {
        controller.abort(new Error('never mind'));
        await new Promise<void>((resolve) => signal.addEventListener('abort', () => resolve()));
      });
      await expect(stopped).rejects.toThrow('never mind');
      expect(await one.getLeases()).toEqual([]);
    });
  });
}

describe('RelayModule', () => {
  it('logs what a method throws, and a message that does not fit the topic', async () => {
    const [error, warn] = [vi.spyOn(Logger.prototype, 'error'), vi.spyOn(Logger.prototype, 'warn')];
    error.mockImplementation(() => undefined);
    warn.mockImplementation(() => undefined);
    @Injectable()
    class Clumsy {
      @OnTopic(Changed)
      public onChanged(): void {
        throw new Error('clumsy');
      }
      @OnTopicGap(Changed)
      public onGap(): void {}
    }
    const app = await startModule(
      makeModule({ imports: [RelayModule.forRoot({ store: MemoryRelay.layer })], providers: [Clumsy] }),
    );
    const relay = app.get(RelayService);
    await relay.publish(Changed, 'a');
    await relay.publish(Topic.make('cache.changed', { payload: Schema.Number }), 1);
    await vi.waitFor(() => expect(error).toHaveBeenCalledTimes(1));
    expect(error.mock.calls[0]?.[0]).toBe('@OnTopic Clumsy.onChanged failed');
    await vi.waitFor(() => expect(warn).toHaveBeenCalledTimes(1));
    expect(warn.mock.calls[0]?.[0]).toMatch(/does not fit the schema of its topic.*topic=cache\.changed/);
  });

  it('checks the method by the topic', () => {
    class Listener {
      // @ts-expect-error -- the payload is a string
      @OnTopic(Changed)
      public onChanged(_message: RelayMessage<object, number>): void {}
    }
    expect(Listener).toBeDefined();
  });
});

function makeNamespace(): string {
  return `nest-${crypto.randomUUID().slice(0, 20)}`;
}
