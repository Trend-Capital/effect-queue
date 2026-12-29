import { afterEach, describe, expect, it } from '@effect/vitest';
import { ConsoleLogger, Inject, Injectable, UnauthorizedException, VersioningType } from '@nestjs/common';
import type { CanActivate, ExecutionContext, INestApplication } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { ExpressAdapter } from '@nestjs/platform-express';
import { FastifyAdapter } from '@nestjs/platform-fastify';
import { JobQueue, JobType, MemoryBackend, QueueStore } from '@trendcapital/effect-queue';
import { Schema } from 'effect';
import { DashboardModule } from '../src/dashboard.ts';
import { EffectQueueModule } from '../src/index.ts';
import { closeApps, closeLater, makeModule, queueOf, uniqueName } from './support/nest-app.util.ts';

const Task = JobType.define({ name: 'task', payload: Schema.String });
const Emails = QueueStore.named('emails');

type User = { readonly name: string; readonly isAdmin: boolean };
type NativeRequest = { readonly headers: { readonly authorization?: string }; user?: User };

@Injectable()
class Users {
  public find(token: string | undefined): User | undefined {
    return token === 'admin' || token === 'guest' ? { name: token, isAdmin: token === 'admin' } : undefined;
  }
}

@Injectable()
class UserGuard implements CanActivate {
  constructor(@Inject(Users) private readonly users: Users) {}

  public canActivate(context: ExecutionContext): boolean {
    const request = context.switchToHttp().getRequest<NativeRequest>();
    const user = this.users.find(request.headers.authorization);
    if (user === undefined) {
      throw new UnauthorizedException();
    }
    request.user = user;
    return true;
  }
}

const UsersModule = makeModule({ providers: [Users], exports: [Users] });

afterEach(closeApps);

for (const [name, makeAdapter] of Object.entries({
  Express: () => new ExpressAdapter(),
  Fastify: () => new FastifyAdapter(),
})) {
  describe(`DashboardModule on ${name}`, () => {
    const listen = async (
      imports: Parameters<typeof makeModule>[0]['imports'],
      configure: (app: INestApplication) => void = () => {},
    ) => {
      const root = makeModule({
        imports: [EffectQueueModule.forRoot({ backend: MemoryBackend.layer }), ...(imports ?? [])],
      });
      const app = closeLater(
        await NestFactory.create(root, makeAdapter(), {
          logger: new ConsoleLogger({ logLevels: ['warn', 'error', 'fatal'] }),
        }),
      );
      configure(app);
      await app.listen(0, '127.0.0.1');
      const origin = (await app.getUrl()).replace('[::1]', '127.0.0.1');
      const ask = async (path: string, token?: string, body?: object) =>
        await fetch(`${origin}${path}`, {
          headers: {
            origin,
            'content-type': 'application/json',
            ...(token === undefined ? {} : { authorization: token }),
          },
          ...(body === undefined ? {} : { method: 'POST', body: JSON.stringify(body) }),
        });
      return { app, ask };
    };

    it('shows the queues to whoever its guards let in, who may do what `authorize` says', async () => {
      const tasks = JobQueue.group({ name: uniqueName(), jobs: [Task] });
      const { app, ask } = await listen([
        EffectQueueModule.forFeature([tasks]),
        DashboardModule.forRoot({
          path: 'ops/queues',
          imports: [UsersModule],
          guards: [UserGuard],
          title: 'The queues of the shop',
          authorize: ({ user }: NativeRequest) => ({
            user: user?.name,
            ...(user?.isAdmin === true ? {} : { actions: [] }),
          }),
        }),
      ]);
      const { id } = await queueOf(app, tasks).dispatch(Task, 'one', { delay: '1 hour' });

      const page = await ask('/ops/queues', 'guest');
      expect(page.status).toBe(200);
      expect(page.headers.get('content-type')).toMatch(/text\/html/);
      expect(page.headers.get('content-security-policy')).toMatch(/default-src/);
      expect(await page.text()).toContain('<title>');
      expect((await ask('/ops/queues')).status).toBe(401);
      expect((await ask('/ops/queues/queue-api/overview')).status).toBe(401);
      expect((await ask('/ops/other', 'admin')).status).toBe(404);

      const jobs = await ask(`/ops/queues/queue-api/jobs?queue=${tasks.name}&state=delayed`, 'guest');
      expect(await jobs.json()).toMatchObject({ jobs: [{ id }] });
      const promote = { action: 'promote', queue: tasks.name, id };
      expect((await ask('/ops/queues/queue-api/action', 'guest', promote)).status).toBe(403);
      const answer = await ask('/ops/queues/queue-api/action', 'admin', promote);
      expect({ status: answer.status, body: await answer.json() }).toEqual({
        status: 200,
        body: { result: 'promoted' },
      });
      expect((await queueOf(app, tasks).getJob(id))?.state).toBe('waiting');
    });

    it('goes by the prefix, the versions and the CORS headers of the app, and has one for each store', async () => {
      const emails = JobQueue.group({ name: uniqueName(), jobs: [Task], store: Emails });
      const { app, ask } = await listen(
        [
          EffectQueueModule.forRoot({ store: Emails, backend: MemoryBackend.layer }),
          EffectQueueModule.forFeature([emails]),
          DashboardModule.forRoot({ authorize: 'allow-anyone' }),
          DashboardModule.forRootAsync({
            path: 'emails',
            store: Emails,
            useFactory: async () => await Promise.resolve({ authorize: () => true, readOnly: true }),
          }),
        ],
        (nest) => {
          nest.setGlobalPrefix('api');
          nest.enableVersioning({ type: VersioningType.URI, defaultVersion: '1' });
          nest.enableCors({ origin: 'https://shop.example.com' });
        },
      );
      const { id } = await queueOf(app, emails).dispatch(Task, 'one');
      const jobsAt = async (path: string): Promise<unknown> => {
        const response = await ask(`/api/${path}/queue-api/jobs?queue=${emails.name}&state=waiting`);
        return await response.json();
      };
      expect(await jobsAt('emails')).toMatchObject({ jobs: [{ id }] });
      expect(await jobsAt('queues')).not.toMatchObject({ jobs: [{ id }] });
      const page = await ask('/api/queues/');
      expect(page.status).toBe(200);
      expect(page.headers.get('access-control-allow-origin')).toBe('https://shop.example.com');
    });
  });
}

describe('DashboardModule', () => {
  it('is not open by mistake', async () => {
    expect(() => DashboardModule.forRoot({})).toThrow(/say who may see it/);
    expect(() => DashboardModule.forRoot({ guards: [] })).toThrow(/say who may see it/);
    // Nest 11.0 leaves out such a guard.
    const nameless = [
      class {
        public canActivate(): boolean {
          return false;
        }
      },
    ];
    expect(() => DashboardModule.forRoot({ guards: nameless })).toThrow(/give the class of the guard a name/);
    const root = makeModule({
      imports: [
        EffectQueueModule.forRoot({ backend: MemoryBackend.layer }),
        DashboardModule.forRootAsync({ useFactory: () => ({}) }),
      ],
    });
    const starting = NestFactory.createApplicationContext(root, { logger: false, abortOnError: false });
    await expect(starting).rejects.toThrow(/say who may see it/);
  });
});
