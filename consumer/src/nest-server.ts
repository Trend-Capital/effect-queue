// A NestJS app with a server, on Express and on Fastify: the dashboard behind a guard, a health check, server-sent events, and
// a worker with its processor in threads and in processes.
import 'reflect-metadata';
import { Controller, Get, Injectable, Module, Param, Post, Sse } from '@nestjs/common';
import type { CanActivate, ExecutionContext, INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { ExpressAdapter } from '@nestjs/platform-express';
import { FastifyAdapter } from '@nestjs/platform-fastify';
// oxlint-disable-next-line typescript/consistent-type-imports -- Nest injects by class, which the compiler writes down
import { HealthCheck, HealthCheckService, HealthIndicatorService, TerminusModule } from '@nestjs/terminus';
// oxlint-disable-next-line typescript/consistent-type-imports -- Nest injects by class, which the compiler writes down
import { EffectQueueModule, getQueueToken, InjectQueue, QueueHealthService } from '@trendcapital/effect-queue-nestjs';
import type { PromiseQueue } from '@trendcapital/effect-queue-nestjs';
import { DashboardModule } from '@trendcapital/effect-queue-nestjs/dashboard';
import { redisRelay } from '@trendcapital/effect-queue-nestjs/redis';
import { RelayModule, RelayService } from '@trendcapital/effect-queue-nestjs/relay';
import { sandbox } from '@trendcapital/effect-queue-nestjs/sandbox';
import { Topic } from '@trendcapital/effect-queue/relay';
import { Schema } from 'effect';
import assert from 'node:assert/strict';
import process from 'node:process';
import { map } from 'rxjs';
import { env } from './env.ts';
import { Store } from './nest-store.ts';
import { Images, Thumbnail } from './nest-thumbnail.ts';

// The part of the run that is a UUID, which without its dashes is as long as a namespace can be.
const NAMESPACE = env('RUN').slice(-36).replaceAll('-', '');
const Progress = Topic.make('progress.{id}', { payload: Schema.Finite, retain: '1 minute' });

@Injectable()
class TokenGuard implements CanActivate {
  public canActivate(context: ExecutionContext): boolean {
    const { headers } = context.switchToHttp().getRequest<{ readonly headers: { readonly authorization?: string } }>();
    return headers.authorization === 'Bearer let-me-in';
  }
}

@Controller()
class AppController {
  constructor(
    @InjectQueue(Images) private readonly images: PromiseQueue<typeof Images>,
    private readonly health: QueueHealthService,
    private readonly relay: RelayService,
    private readonly terminus: HealthCheckService,
    private readonly indicators: HealthIndicatorService,
  ) {}

  @Post('images/:name')
  public async shrink(@Param('name') name: string) {
    return await this.images.execute(Thumbnail, { url: name }, { waitTimeout: '20 seconds' });
  }

  @Sse('progress/:id')
  public progress(@Param('id') id: string) {
    return this.relay
      .observe(Progress.with({ id }))
      .pipe(map((event) => ({ data: event._tag === 'Message' ? { progress: event.payload } : {} })));
  }

  @Get('health')
  @HealthCheck()
  public async check() {
    return await this.terminus.check([
      async () => {
        const { isHealthy, stores, workers } = await this.health.check({ timeout: '5 seconds' });
        const indicator = this.indicators.check('queues');
        return isHealthy ? indicator.up({ stores, workers }) : indicator.down({ stores, workers });
      },
    ]);
  }
}

function makeModule(useProcesses: boolean) {
  // The entry file is `.ts` in the source and `.js` once it is compiled.
  const entry = new URL(import.meta.url.replace(/nest-server\.(\w+)$/, 'nest-thumbnail.entry.$1'));

  @Module({
    imports: [
      EffectQueueModule.forRoot({ backend: Store }),
      EffectQueueModule.forFeature([Images]),
      EffectQueueModule.worker(Images, { sandbox: sandbox({ entry, size: 1, useProcesses }) }),
      RelayModule.forRoot({ store: redisRelay({ url: env('REDIS_URL') }), namespace: NAMESPACE }),
      DashboardModule.forRoot({ path: 'admin/queues', guards: [TokenGuard] }),
      TerminusModule,
    ],
    controllers: [AppController],
  })
  class ServerModule {}
  return ServerModule;
}

async function checkServer(app: INestApplication, useProcesses: boolean): Promise<void> {
  const origin = await app.getUrl();
  const headers = { authorization: 'Bearer let-me-in', origin, connection: 'close' };
  const askJson = async (path: string, init: RequestInit = {}): Promise<unknown> => {
    const response = await fetch(`${origin}${path}`, { headers, ...init });
    const text = await response.text();
    assert.ok(response.ok, `${path}: ${response.status} ${text}`);
    return JSON.parse(text);
  };

  const { name, ...place } = (await askJson('/images/cat.png', { method: 'POST' })) as {
    readonly name: string;
    readonly isMainThread: boolean;
    readonly pid: number;
  };
  assert.equal(name, 'cat.png.small');
  assert.deepEqual([place.isMainThread, place.pid === process.pid], [useProcesses, !useProcesses]);

  assert.equal((await fetch(`${origin}/admin/queues`, { headers: { connection: 'close' } })).status, 403);
  const page = await fetch(`${origin}/admin/queues`, { headers });
  assert.match(await page.text(), /<script>/);
  const { jobs } = (await askJson(`/admin/queues/queue-api/jobs?queue=${Images.name}&state=completed`)) as {
    readonly jobs: ReadonlyArray<unknown>;
  };
  assert.equal(jobs.length, 1);
  const drain = { method: 'POST', body: JSON.stringify({ action: 'drain', queue: Images.name, delayed: true }) };
  const posted = { ...drain, headers: { ...headers, 'content-type': 'application/json' } };
  assert.deepEqual(await askJson('/admin/queues/queue-api/action', posted), { result: 0 });

  const { details, status } = (await askJson('/health')) as {
    readonly status: string;
    readonly details: { readonly queues: { readonly workers: ReadonlyArray<{ readonly status: string }> } };
  };
  assert.deepEqual([status, details.queues.workers.map((worker) => worker.status)], ['ok', ['running']]);

  await app.get(RelayService).publish(Progress.with({ id: 'cat' }), 0.5);
  const controller = new AbortController();
  const events = await fetch(`${origin}/progress/cat`, { headers, signal: controller.signal });
  let received = '';
  for await (const chunk of events.body ?? []) {
    received += Buffer.from(chunk as Uint8Array).toString();
    if (received.includes('data:')) {
      break;
    }
  }
  controller.abort();
  assert.match(received, /data: \{"progress":0\.5\}/);
}

for (const [adapter, useProcesses] of [
  [new ExpressAdapter(), false],
  [new FastifyAdapter(), true],
] as const) {
  const app = await NestFactory.create(makeModule(useProcesses), adapter, { logger: ['error', 'warn'] });
  await app.listen(0, '127.0.0.1');
  try {
    await checkServer(app, useProcesses);
    await app.get<PromiseQueue<typeof Images>>(getQueueToken(Images), { strict: false }).obliterate();
  } finally {
    await app.close();
  }
}
