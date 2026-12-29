import { describe, expect, it } from '@effect/vitest';
import { JobState, MemoryBackend, QueueBackend, QueueBackendError } from '@trendcapital/effect-queue';
import { Deferred, Effect, Fiber, Layer, Logger, Option, References } from 'effect';
import type { Scope } from 'effect';
import type {
  FlowResponse,
  ConfigResponse,
  JobResponse,
  JobsResponse,
  OverviewResponse,
  SchedulesResponse,
} from '../src/api.type.ts';
import { DASHBOARD_ACTIONS, Dashboard } from '../src/index.ts';
import type { AuthorizeResult, DashboardOptions } from '../src/index.ts';
import { actionRequest, BASE, clientOf, readRequest, runTest } from './support/dashboard-test.util.ts';
import { HOSTILE, job, process } from './support/demo.util.ts';

function test(title: string, body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
  it.live(title, () => runTest(MemoryBackend.layer, body));
}

const make = (options: DashboardOptions) =>
  Effect.map(Dashboard.make(options), ({ fetch }) => ({ fetch, ...clientOf(fetch) }));

const seed = Effect.gen(function* () {
  const backend = yield* QueueBackend;
  yield* backend.add('mail', [job('a', { password: 'hunter2', to: 'ann' }), job('b', {})]);
  yield* backend.add('secret-mail', [job('c', {})]);
  return backend;
});

describe('who gets in', () => {
  it('is something that has to be said', () => {
    expect(() => Dashboard.make({} as DashboardOptions)).toThrow(TypeError);
    expect(() => Dashboard.make({ authorize: true } as unknown as DashboardOptions)).toThrow('`authorize` must be');
    expect(() => Dashboard.layer({ path: '/q' } as unknown as DashboardOptions & { path: '/q' })).toThrow(TypeError);
  });

  test(
    'is asked for the page and for all that it reads and does',
    Effect.gen(function* () {
      const backend = yield* seed;
      const { refusal } = yield* make({ authorize: () => false });
      const requests = [
        new Request(BASE),
        ...['config', 'overview', 'activity', 'nothing'].map((name) => readRequest(name)),
        ...['queue', 'jobs', 'job', 'logs', 'flow', 'lanes', 'schedules', 'workflows', 'value'].map((name) =>
          readRequest(name, { queue: 'mail', id: 'a' }),
        ),
        actionRequest({ action: 'pause', queue: 'mail' }),
      ];
      for (const request of requests) {
        expect([request.url, yield* refusal(request)]).toEqual([request.url, '403: you may not see this']);
      }
      expect(yield* backend.isPaused('mail')).toBe(false);
    }),
  );

  // A session that is passed on by mistake is an object, and has nothing that would make it one of these.
  for (const [title, result] of Object.entries<unknown>({
    undefined,
    null: null,
    1: 1,
    yes: 'yes',
    'an array': [],
    'a session': { userId: 7, isAdmin: false },
    'a session with a user': { user: { id: 7, isAdmin: false } },
    'a list of actions that is none': { actions: 'pause' },
    'an Option': Option.none(),
    'fields that are close to right': { user: 'ann', action: [] },
  })) {
    test(
      `is nobody when \`authorize\` returns ${title}`,
      Effect.gen(function* () {
        const { refusal } = yield* make({ authorize: () => result as AuthorizeResult });
        expect(yield* refusal(readRequest('config'))).toBe('403: you may not see this');
      }),
    );
  }

  for (const [title, authorize] of Object.entries<DashboardOptions['authorize']>({
    throws: () => {
      throw new Error('session store at 10.0.0.1 is down');
    },
    rejects: async () => await Promise.reject(new Error('session store at 10.0.0.1 is down')),
    'fails as an Effect': () => Effect.fail('session store at 10.0.0.1 is down'),
    'dies as an Effect': () => Effect.die('session store at 10.0.0.1 is down'),
  })) {
    test(
      `is nobody when \`authorize\` ${title}`,
      Effect.gen(function* () {
        const { refusal } = yield* make({ authorize });
        expect(yield* refusal(readRequest('config'))).toBe('500: the request could not be authorized');
      }),
    );
  }

  test(
    'is whoever it says yes to, now, later or as an Effect',
    Effect.gen(function* () {
      for (const authorize of [() => true, async () => await Promise.resolve(true), () => Effect.succeed(true)]) {
        const { read } = yield* make({ authorize });
        expect((yield* read<ConfigResponse>('config')).actions).toEqual(DASHBOARD_ACTIONS);
      }
    }),
  );

  test(
    'can be sent to a login',
    Effect.gen(function* () {
      const { fetch } = yield* make({
        authorize: (request) =>
          request.headers.has('cookie') || new Response(null, { status: 302, headers: { location: '/login' } }),
      });
      const response = yield* Effect.promise(async () => await fetch(new Request(BASE)));
      expect([response.status, response.headers.get('location')]).toEqual([302, '/login']);
      const page = yield* Effect.promise(async () => await fetch(new Request(BASE, { headers: { cookie: 'a=b' } })));
      expect(page.status).toBe(200);
    }),
  );
});

describe('what one may do', () => {
  test(
    'is nothing on a read-only dashboard, whatever `authorize` says',
    Effect.gen(function* () {
      const backend = yield* seed;
      const { read, refusal } = yield* make({ authorize: () => ({ actions: ['pause'] }), readOnly: true });
      expect((yield* read<ConfigResponse>('config')).actions).toEqual([]);
      expect(yield* refusal(actionRequest({ action: 'pause', queue: 'mail' }))).toBe(
        '403: this dashboard is read-only',
      );
      expect(yield* backend.isPaused('mail')).toBe(false);
      expect((yield* read<JobsResponse>('jobs', { queue: 'mail', state: 'waiting' })).jobs).toHaveLength(2);
    }),
  );

  test(
    'is each action that is listed',
    Effect.gen(function* () {
      yield* seed;
      const { act, refusal } = yield* make({ authorize: () => ({ actions: ['pause'] }) });
      yield* act({ action: 'pause', queue: 'mail' });
      const bodies: Record<(typeof DASHBOARD_ACTIONS)[number], object> = {
        pause: {},
        resume: {},
        'set-limits': { concurrency: 1, rate: null },
        'pause-lane': { lane: 'acme' },
        'resume-lane': { lane: 'acme' },
        'set-lane-limits': { lane: 'acme', limits: null },
        'keep-counts': { keepForMs: 60_000 },
        retry: { id: 'a' },
        promote: { id: 'a' },
        cancel: { id: 'a' },
        remove: { id: 'a' },
        'change-priority': { id: 'a', priority: 1 },
        'change-delay': { id: 'a', delayMs: 1 },
        copy: { id: 'a' },
        'retry-all': { state: 'failed' },
        'promote-all': {},
        clean: { state: 'waiting', olderThanMs: 0 },
        drain: { delayed: true },
        'trigger-schedule': { id: 's' },
        'pause-schedule': { id: 's' },
        'resume-schedule': { id: 's' },
        'remove-schedule': { id: 's' },
      };
      for (const action of DASHBOARD_ACTIONS.filter((each) => each !== 'pause')) {
        const answer = yield* refusal(actionRequest({ action, queue: 'mail', ...bodies[action] }));
        expect(answer).toBe(`403: you may not do this: ${action}`);
      }
    }),
  );

  test(
    'is on no other queue than one may see, which one does not learn of',
    Effect.gen(function* () {
      const backend = yield* seed;
      yield* backend.addFlow({
        queue: 'secret-mail',
        job: job('parent', {}),
        children: [{ queue: 'mail', job: job('child', {}), children: [], onFailure: 'fail' }],
      });
      const { act, fetch, read, refusal } = yield* make({
        authorize: () => ({ canAccessQueue: (queue) => queue === 'mail' }),
      });
      expect((yield* read<OverviewResponse>('overview')).queues.map(({ name }) => name)).toEqual(['mail']);
      const text = yield* Effect.promise(async () => {
        const answers = await Promise.all(
          ['overview', 'activity', 'queue', 'jobs', 'job', 'flow'].map(async (name) => {
            const response = await fetch(readRequest(name, { queue: 'mail', id: 'child' }));
            return await response.text();
          }),
        );
        return answers.join('\n');
      });
      expect(text).toContain('child');
      expect(text).not.toMatch(/secret|parent"/);
      expect((yield* read<FlowResponse>('flow', { queue: 'mail', id: 'child' })).root).toMatchObject({
        queue: '',
        id: '',
      });
      for (const name of ['queue', 'jobs', 'job', 'logs', 'flow', 'lanes', 'schedules', 'workflows', 'value']) {
        expect(yield* refusal(readRequest(name, { queue: 'secret-mail', id: 'c' }))).toBe(
          '404: there is no such queue',
        );
      }
      expect(yield* refusal(actionRequest({ action: 'pause', queue: 'secret-mail' }))).toBe(
        '404: there is no such queue',
      );
      expect(yield* refusal(actionRequest({ action: 'cancel', queue: 'mail', id: 'a', children: true }))).toMatch(
        /^403/,
      );
      expect(yield* act({ action: 'cancel', queue: 'mail', id: 'a' })).toEqual({ result: 'cancelled' });
    }),
  );

  test(
    'does not carry over to who asks next, though they share what is read',
    Effect.gen(function* () {
      yield* seed;
      const { fetch } = yield* make({
        authorize: (request) =>
          request.headers.get('x-user') === 'all' || { canAccessQueue: (queue: string) => queue === 'mail' },
      });
      const status = (user: string) =>
        Effect.promise(
          async () => (await fetch(readRequest('queue', { queue: 'secret-mail' }, { 'x-user': user }))).status,
        );
      expect(yield* status('all')).toBe(200);
      expect(yield* status('some')).toBe(404);
      expect(yield* status('all')).toBe(200);
    }),
  );

  test(
    'is nothing when `canAccessQueue` gives a promise',
    Effect.gen(function* () {
      yield* seed;
      const canAccessQueue = (async () => await Promise.resolve(false)) as unknown as () => boolean;
      const { read, refusal } = yield* make({ authorize: () => ({ canAccessQueue }) });
      expect((yield* read<OverviewResponse>('overview')).queues).toEqual([]);
      expect(yield* refusal(actionRequest({ action: 'pause', queue: 'mail' }))).toMatch(/^404/);
    }),
  );
});

describe('a change', () => {
  const pause = { action: 'pause', queue: 'mail' };

  test(
    'is not taken from another site, or without a word of where it is from',
    Effect.gen(function* () {
      const backend = yield* seed;
      const { refusal } = yield* make({ authorize: 'allow-anyone' });
      expect(yield* refusal(actionRequest(pause, { origin: 'https://evil.example' }))).toMatch(
        /^403: the request comes from https:\/\/evil/,
      );
      expect(yield* refusal(actionRequest(pause, { 'sec-fetch-site': 'cross-site' }))).toBe(
        '403: the request comes from another site',
      );
      expect(yield* refusal(actionRequest(pause, { origin: 'null' }))).toMatch(/^403/);
      expect(yield* refusal(actionRequest(pause, { 'content-type': 'text/plain' }))).toMatch(/^415/);
      expect(yield* backend.isPaused('mail')).toBe(false);
    }),
  );

  test(
    'is only taken from the origins that are listed',
    Effect.gen(function* () {
      yield* seed;
      const { act, refusal } = yield* make({ authorize: 'allow-anyone', origins: ['https://ops.example.com'] });
      expect(yield* act({ action: 'pause', queue: 'mail' })).toEqual({ result: 'done' });
      expect(yield* refusal(actionRequest(pause, { origin: 'https://admin.example.com' }))).toMatch(/^403/);
    }),
  );

  test(
    'has the fields of its action, and is of a queue that is there',
    Effect.gen(function* () {
      const backend = yield* seed;
      const { refusal } = yield* make({ authorize: 'allow-anyone' });
      for (const body of [
        null,
        [],
        'pause',
        { action: 'pause' },
        { action: 'explode', queue: 'mail' },
        { action: 'constructor', queue: 'mail' },
        { action: 'retry', queue: 'mail' },
        { action: 'clean', queue: 'mail', state: 'waiting', olderThanMs: -1 },
        { action: 'clean', queue: 'mail', state: 'active', olderThanMs: 0 },
        { action: 'cancel', queue: 'mail', id: 'a', reason: 'x'.repeat(1_001) },
      ]) {
        expect([body, yield* refusal(actionRequest(body))]).toEqual([
          body,
          '400: this is not an action with its fields',
        ]);
      }
      expect(yield* refusal(actionRequest({ ...pause, reason: 'x'.repeat(70_000) }))).toMatch(/^413/);
      expect(yield* refusal(actionRequest({ action: 'pause', queue: 'mial' }))).toBe('404: there is no such queue');
      expect(yield* backend.getQueues).toEqual(['mail', 'secret-mail']);
      expect(
        yield* refusal(actionRequest({ action: 'change-priority', queue: 'mail', id: 'a', priority: 2 ** 30 })),
      ).toMatch(/^400: /);
    }),
  );

  it.live('is logged with who made it', () => {
    const lines: Array<string> = [];
    const logger = Logger.make(({ fiber, message }) => {
      lines.push(JSON.stringify([message, fiber.getRef(References.CurrentLogAnnotations)]));
    });
    return Effect.gen(function* () {
      yield* seed;
      const { act } = yield* make({ authorize: () => ({ user: 'ann' }) });
      yield* act({ action: 'cancel', queue: 'mail', id: 'a', reason: 'typo' });
      expect(lines.join('\n')).toMatch(/An action from the dashboard.*cancelled.*"user":"ann"/);
      expect(lines.join('\n')).toContain('"reason":"typo"');
    }).pipe(Effect.scoped, Effect.provide(Layer.merge(MemoryBackend.layer, Logger.layer([logger]))));
  });

  test(
    'of many jobs goes on when it takes long, one at a time for each queue',
    Effect.gen(function* () {
      const backend = yield* seed;
      const gate = yield* Deferred.make<void>();
      const slow = QueueBackend.of({
        ...backend,
        drain: (queue, options) => Effect.andThen(Deferred.await(gate), backend.drain(queue, options)),
      });
      const { act, refusal } = yield* make({ authorize: 'allow-anyone' }).pipe(
        Effect.provideService(QueueBackend, slow),
      );
      const drain = { action: 'drain', queue: 'mail', delayed: false } as const;
      const first = yield* Effect.forkChild(act(drain), { startImmediately: true });
      const second = refusal(actionRequest(drain));
      expect(yield* Effect.repeat(second, { until: (answer) => answer.startsWith('409'), times: 100 })).toBe(
        '409: an operation on many jobs of this queue is still going',
      );
      yield* Deferred.succeed(gate, undefined);
      expect(yield* Fiber.join(first)).toEqual({ result: 2 });
      expect(yield* act(drain)).toEqual({ result: 0 });
    }),
  );
});

describe('what comes out', () => {
  test(
    'is redacted wherever it is shown',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      yield* process(
        'mail',
        [job('a', { ssn: 'hunter2' }, { metadata: { tenant: 'acme', token: 'hunter2' } })],
        () => 'fail',
      );
      yield* process('mail', [job('b', { name: 'type', payload: { cvc: 'hunter2' } })], () => 'hold');
      yield* backend.putSchedules('mail', [
        {
          id: 's',
          ifRevision: 0,
          isPaused: false,
          dueAt: Date.now() + 60_000,
          timing: { everyMs: 60_000 },
          data: '{"password":"hunter2"}',
          options: job('x', {}).options,
          priority: 0,
        },
      ]);
      const { fetch, read } = yield* make({ authorize: 'allow-anyone' });
      const page = yield* read<JobsResponse>('jobs', { queue: 'mail', state: 'failed' });
      expect(page.jobs[0]).toMatchObject({
        preview: '{"ssn":"[redacted]"}',
        metadata: { tenant: 'acme', token: '[redacted]' },
      });
      const { schedules } = yield* read<SchedulesResponse>('schedules', { queue: 'mail' });
      expect(schedules[0]?.preview).toBe('{"password":"[redacted]"}');
      for (const request of [
        readRequest('job', { queue: 'mail', id: 'a' }),
        readRequest('value', { queue: 'mail', id: 'a' }),
        readRequest('job', { queue: 'mail', id: 'b' }),
        readRequest('value', { queue: 'mail', id: 'b' }),
      ]) {
        const text = yield* Effect.promise(async () => await (await fetch(request)).text());
        expect(text).toContain('[redacted]');
        expect(text).not.toContain('hunter2');
      }
    }),
  );

  test(
    'can be changed by a function, also stacks, reasons and logs',
    Effect.gen(function* () {
      yield* process('mail', [job('a', { to: 'ann@example.com' })], () => 'fail');
      const parts = new Set<string>();
      const { read } = yield* make({
        authorize: 'allow-anyone',
        redact: (_, { part }) => {
          parts.add(part);
          return part === 'payload' ? undefined : part;
        },
      });
      const { attempts, job: shown, logs } = yield* read<JobResponse>('job', { queue: 'mail', id: 'a' });
      expect(shown).toMatchObject({ failedReason: 'reason', payload: { text: 'undefined' } });
      expect(attempts[0]?.error).toMatchObject({ message: 'reason', stack: 'stack', cause: { message: 'reason' } });
      expect(logs.lines.map(({ text }) => text)).toEqual(['log', 'log']);
      expect([...parts].sort()).toEqual(['log', 'payload', 'reason', 'stack']);
    }),
  );

  test(
    'does not break on a payload that is nested very deep, or is no JSON',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const deep = '['.repeat(5_000) + ']'.repeat(5_000);
      yield* backend.add('mail', [
        { ...job('deep', null), data: deep },
        { ...job('broken', null), data: '{"a' },
      ]);
      const { read } = yield* make({ authorize: 'allow-anyone' });
      expect((yield* read<JobsResponse>('jobs', { queue: 'mail', state: 'waiting' })).jobs).toHaveLength(2);
      // Indented, its spaces alone would be 50 MB.
      expect((yield* read<JobResponse>('job', { queue: 'mail', id: 'deep' })).job.payload.length).toBe(10_000);
      expect((yield* read<JobResponse>('job', { queue: 'mail', id: 'broken' })).job.payload.text).toBe('"{\\"a"');
    }),
  );

  test(
    'is JSON that no browser takes for a page, whatever is in it',
    Effect.gen(function* () {
      yield* process('mail', [job(HOSTILE, { a: HOSTILE })], () => 'fail');
      const { fetch } = yield* make({ authorize: 'allow-anyone' });
      for (const name of ['jobs', 'job', 'value', 'nope']) {
        const response = yield* Effect.promise(
          async () => await fetch(readRequest(name, { queue: 'mail', id: HOSTILE, state: 'failed' })),
        );
        expect(response.headers.get('content-type')).toBe('application/json; charset=utf-8');
        expect(response.headers.get('x-content-type-options')).toBe('nosniff');
        expect(response.headers.get('content-disposition') ?? '').not.toMatch(/[<>']|"[^"]*"[^"]*"/);
      }
    }),
  );

  test(
    'does not have why the store failed, which can hold addresses and data',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      const broken = QueueBackend.of({
        ...backend,
        getQueues: Effect.fail(
          new QueueBackendError({ message: 'Failed to list queues', cause: 'postgres://user:pw@db' }),
        ),
      });
      const { refusal } = yield* make({ authorize: 'allow-anyone' }).pipe(Effect.provideService(QueueBackend, broken));
      const answer = yield* refusal(readRequest('overview'));
      expect(answer).toMatch(/^503: /);
      expect(answer).not.toContain('pw');
    }),
  );
});

describe('the work for the store', () => {
  test(
    'does not grow with the number of browsers',
    Effect.gen(function* () {
      const backend = yield* QueueBackend;
      // More than are kept at a time, if each were kept on its own.
      for (let i = 0; i < 150; i++) {
        yield* backend.keepMinuteCounts(`q${i}`, 60_000);
        yield* backend.add(`q${i}`, [job('a', {})]);
      }
      let calls = 0;
      // What is run counts, not what is only made.
      const count = (result: unknown): unknown =>
        Effect.isEffect(result)
          ? Effect.suspend(() => {
              calls += 1;
              return result;
            })
          : result;
      const counted = Object.fromEntries(
        Object.entries(backend).map(([name, operation]: [string, unknown]) => [
          name,
          typeof operation === 'function'
            ? (...parameters: ReadonlyArray<unknown>) => count(Reflect.apply(operation, backend, parameters))
            : count(operation),
        ]),
      ) as typeof backend;
      const { read } = yield* make({ authorize: 'allow-anyone', refreshInterval: '1 hour' }).pipe(
        Effect.provideService(QueueBackend, counted),
      );
      const look = Effect.all(
        [
          read('overview'),
          read('activity'),
          read('queue', { queue: 'q0' }),
          read('jobs', { queue: 'q0', state: JobState.WAITING }),
        ],
        { concurrency: 'unbounded' },
      );
      yield* look;
      const forOne = calls;
      yield* Effect.all(
        Array.from({ length: 200 }, () => look),
        { concurrency: 'unbounded' },
      );
      expect(forOne).toBeGreaterThan(0);
      expect(calls).toBe(forOne);
    }),
  );
});
