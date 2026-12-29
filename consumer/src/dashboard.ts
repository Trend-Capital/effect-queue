import { JobQueue } from '@trendcapital/effect-queue';
// The dashboard in a server of Node's, as Express and NestJS have it, asked for what its page asks for.
import { Dashboard } from '@trendcapital/effect-queue-dashboard';
import { toNodeHandler } from '@trendcapital/effect-queue-dashboard/node';
import { Effect, Schema } from 'effect';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { env } from './env.ts';
import { Store } from './store.ts';

const Report = JobQueue.define({ name: `consumer-dashboard-${env('RUN')}`, payload: Schema.String });

const dashboard = await Dashboard.open(Store, {
  authorize: (request) => request.headers.get('authorization') === 'Bearer let-me-in',
});
const server = http.createServer(toNodeHandler(dashboard.fetch));
await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
const ask = async (path: string, body?: object) =>
  await fetch(`${origin}/queues${path}`, {
    headers: { authorization: 'Bearer let-me-in', origin, 'content-type': 'application/json', connection: 'close' },
    ...(body === undefined ? {} : { method: 'POST', body: JSON.stringify(body) }),
  });
const answerOf = async (response: Response): Promise<unknown> => {
  const answer: unknown = await response.json();
  assert.equal(response.status, 200, JSON.stringify(answer));
  return answer;
};

await Effect.runPromise(Report.dispatch('sales').pipe(Effect.provide(Store)));
const query = new URLSearchParams({ queue: Report.name }).toString();

const page = await ask('');
const html = await page.text();
const script = /<script>(.*)<\/script>/s.exec(html)?.[1] ?? '';
assert.ok(script.length > 10_000, 'the page has its script');
const hash = createHash('sha256').update(script).digest('base64');
assert.ok(page.headers.get('content-security-policy')?.includes(`script-src 'sha256-${hash}'`), 'which is let in');

const jobs = (await answerOf(await ask(`/queue-api/jobs?${query}&state=waiting`))) as { jobs: ReadonlyArray<object> };
assert.equal(jobs.jobs.length, 1);
// Loads `@trendcapital/effect-queue/workflow`, which nothing else here does.
assert.deepEqual(
  ((await answerOf(await ask(`/queue-api/workflows?${query}`))) as { executions: unknown }).executions,
  [],
);
assert.deepEqual(
  await answerOf(await ask('/queue-api/action', { action: 'drain', queue: Report.name, delayed: true })),
  {
    result: 1,
  },
);
assert.equal((await fetch(`${origin}/queues`, { headers: { connection: 'close' } })).status, 403);

await Effect.runPromise(Report.obliterate().pipe(Effect.provide(Store)));
server.close();
await dashboard.close();
