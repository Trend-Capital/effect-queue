import { describe, expect, it } from '@effect/vitest';
import { JobState, QueueBackend } from '@trendcapital/effect-queue';
import type { NewJob } from '@trendcapital/effect-queue';
import { QueueWorkflowEngine } from '@trendcapital/effect-queue/workflow';
import { Effect, Layer, Option, Schema } from 'effect';
import type { Scope } from 'effect';
import { Workflow } from 'effect/workflow';
import type {
  ActivityResponse,
  FlowResponse,
  JobResponse,
  JobsResponse,
  LanesResponse,
  LogsView,
  OverviewResponse,
  QueueResponse,
  SchedulesResponse,
  WorkflowsResponse,
} from '../src/api.type.ts';
import { Dashboard } from '../src/index.ts';
import type { DashboardOptions } from '../src/index.ts';
import { BACKENDS, clientOf, readRequest, runTest } from './support/dashboard-test.util.ts';
import { job, process } from './support/demo.util.ts';

const OPEN: DashboardOptions = { authorize: 'allow-anyone' };

const open = (options: DashboardOptions = OPEN) => Effect.map(Dashboard.make(options), ({ fetch }) => clientOf(fetch));

function jobs(count: number, prefix: string, overrides?: Partial<NewJob>) {
  return Array.from({ length: count }, (_, i) => job(`${prefix}${i}`, { n: i }, overrides));
}

for (const [backendName, layer] of Object.entries(BACKENDS)) {
  describe(`the API of the dashboard, on ${backendName}`, () => {
    /** `name` is a prefix that no other test's queues have, as they share a store. */
    function test(title: string, body: (name: string) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(title, () => runTest(layer, body(`dash-${crypto.randomUUID()}`)), 30_000);
    }

    test('lists every queue with what goes on in it', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const [busy, idle] = [`${name}-busy`, `${name}-idle`];
        yield* backend.keepMinuteCounts(busy, 86_400_000);
        yield* process(busy, jobs(5, 'j'), (_, i) => (i < 2 ? 'fail' : 'complete'));
        yield* backend.add(busy, jobs(3, 'w'));
        yield* backend.setLimits(busy, { concurrency: 7 });
        yield* backend.add(idle, jobs(1, 'd', { delayMs: 60_000 }));
        yield* backend.pause(idle);
        yield* backend.reportWorker(
          busy,
          {
            id: 'w1',
            name: undefined,
            host: 'h',
            processId: 1,
            version: '1',
            status: 'running',
            concurrency: 2,
            active: 0,
          },
          60_000,
        );
        const { read } = yield* open();
        const { omitted, queues } = yield* read<OverviewResponse>('overview', { filter: name.toUpperCase() });
        expect(omitted).toBe(0);
        expect(queues).toMatchObject([
          {
            name: busy,
            counts: { waiting: 3, completed: 3, failed: 2 },
            isPaused: false,
            limits: { concurrency: 7 },
            workers: 1,
            isCounting: true,
          },
          { name: idle, counts: { delayed: 1 }, isPaused: true, workers: 0, isCounting: false, oldestWaitingMs: 0 },
        ]);
        const activity = yield* read<ActivityResponse>('activity', { filter: name });
        expect(activity.total?.buckets).toHaveLength(60);
        const sum = (at: 0 | 1) => activity.total?.buckets.reduce((all, bucket) => all + bucket[at], 0);
        expect([sum(0), sum(1)]).toEqual([3, 2]);
        expect(Object.keys(activity.queues)).toEqual([busy]);

        const one = yield* read<QueueResponse>('queue', { queue: busy, minutes: 360 });
        expect(one).toMatchObject({
          queue: { name: busy },
          workers: [{ id: 'w1', status: 'running' }],
          activity: { bucketMs: 300_000 },
          ended: { total: { completed: 3, failed: 2, cancelled: 0 } },
          hasWorkflows: false,
        });
      }));

    test('lists the jobs of a state page by page', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(name, jobs(120, 'w'));
        const { read } = yield* open();
        const seen: Array<string> = [];
        let next: string | undefined;
        let pages = 0;
        do {
          const page: JobsResponse = yield* read<JobsResponse>('jobs', {
            queue: name,
            state: 'waiting',
            ...(next === undefined ? {} : { cursor: next }),
          });
          expect(page.jobs.length).toBeLessThanOrEqual(50);
          seen.push(...page.jobs.map(({ id }) => id));
          next = page.next;
          pages += 1;
        } while (next !== undefined && pages < 10);
        expect(seen).toEqual(jobs(120, 'w').map(({ id }) => id));
      }));

    test('finds jobs by metadata, type and time', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const indexed = (id: string, tenant: string, type: string) =>
          job(id, { name: type, payload: { id } }, { metadata: { tenant }, index: ['tenant'], name: type });
        yield* backend.add(name, [
          indexed('a', 'acme', 'mail'),
          indexed('b', 'globex', 'mail'),
          indexed('c', 'acme', 'sms'),
        ]);
        const { read, refusal } = yield* open();
        const ids = (fields: Record<string, string | number>) =>
          Effect.map(read<JobsResponse>('jobs', { queue: name, ...fields }), (page) =>
            page.jobs.map(({ id }) => id).sort(),
          );
        expect(yield* ids({ metadata: 'tenant=acme' })).toEqual(['a', 'c']);
        expect(yield* ids({ metadata: 'tenant=acme', name: 'mail', state: 'waiting' })).toEqual(['a']);
        expect(yield* ids({ state: 'waiting', after: Date.now() + 3_600_000 })).toEqual([]);
        expect(yield* ids({ state: 'waiting', before: Date.now() + 3_600_000 })).toEqual(['a', 'b', 'c']);
        const { jobs: rows } = yield* read<JobsResponse>('jobs', { queue: name, name: 'sms' });
        expect(rows).toMatchObject([{ id: 'c', name: 'sms', preview: '{"id":"c"}', metadata: { tenant: 'acme' } }]);
        expect(yield* refusal(readRequest('jobs', { queue: name, metadata: 'tenant' }))).toBe(
          '400: metadata must be field=value',
        );
        expect(yield* refusal(readRequest('jobs', { queue: name, state: 'gone' }))).toMatch(
          /^400: state must be one of/,
        );
        expect(yield* refusal(readRequest('jobs', { queue: name, cursor: 'x' }))).toMatch(/^400: /);
      }));

    test('ends a page early when the payloads are big', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(
          name,
          Array.from({ length: 30 }, (_, i) => job(`big${i}`, { text: 'x'.repeat(300_000) })),
        );
        const { read } = yield* open();
        const page = yield* read<JobsResponse>('jobs', { queue: name, state: 'waiting' });
        expect(page.jobs).toHaveLength(10);
        expect(page.next).toBeDefined();
        expect(page.jobs[0]?.preview).toHaveLength(200);
        expect(JSON.stringify(page).length).toBeLessThan(10_000);
      }));

    test('shows all there is to a job', (name) =>
      Effect.gen(function* () {
        const payload = { to: 'a@example.com', password: 'hunter2', big: 'y'.repeat(200_000) };
        yield* process(name, [job('ok', payload), job('bad', payload, { metadata: { tenant: 'acme' } })], (id) =>
          id === 'ok' ? 'complete' : 'fail',
        );
        const dashboard = yield* Dashboard.make(OPEN);
        const { read, refusal } = clientOf(dashboard.fetch);
        const ok = yield* read<JobResponse>('job', { queue: name, id: 'ok' });
        expect(ok.job).toMatchObject({
          state: 'completed',
          queue: name,
          attemptsMade: 1,
          result: { text: expect.stringContaining('messageId') as unknown },
        });
        expect(ok.job.payload.text).toHaveLength(50_000);
        expect(ok.job.payload.length).toBeGreaterThan(200_000);
        expect(ok.job.payload.text).toContain('"password": "[redacted]"');
        const bad = yield* read<JobResponse>('job', { queue: name, id: 'bad' });
        expect(bad.job).toMatchObject({
          state: 'failed',
          failedReason: expect.stringContaining('refused job bad') as unknown,
          metadata: { tenant: 'acme' },
        });
        expect(bad.logs).toMatchObject({
          total: 2,
          offset: 0,
          lines: [{ text: 'connecting' }, { text: 'refused with status 421' }],
        });
        expect(bad.attempts).toMatchObject([
          {
            number: 1,
            outcome: 'failed',
            worker: 'mailer-1',
            error: { stack: expect.stringContaining('handle49') as unknown, cause: { tag: 'SocketError' } },
          },
        ]);
        const file = yield* Effect.promise(
          async () => await dashboard.fetch(readRequest('value', { queue: name, id: 'ok', part: 'payload' })),
        );
        expect(file.headers.get('content-disposition')).toBe('attachment; filename="ok-payload.json"');
        const text = yield* Effect.promise(async () => await file.text());
        expect(text).toHaveLength(ok.job.payload.length);
        expect(text).not.toContain('hunter2');
        expect(yield* refusal(readRequest('job', { queue: name, id: 'nope' }))).toBe('404: there is no such job');
        expect(yield* refusal(readRequest('queue', { queue: `${name}-nope` }))).toBe('404: there is no such queue');
        expect(yield* refusal(readRequest('value', { queue: name, id: 'ok', part: 'progress' }))).toBe(
          '404: the job has no progress',
        );
      }));

    test('shows the last lines of a long log, and any before them', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(name, [job('a', {})]);
        yield* backend.claim(name, { token: 't', lockMs: 60_000 });
        const lines = Array.from({ length: 450 }, (_, i) => `line ${i}`);
        yield* backend.appendLogs(name, { id: 'a', token: 't', lines, keep: 1_000 });
        const { read } = yield* open();
        const { logs } = yield* read<JobResponse>('job', { queue: name, id: 'a' });
        expect(logs).toMatchObject({ total: 450, offset: 250 });
        expect(logs.lines.at(-1)?.text).toBe('line 449');
        const before = yield* read<LogsView>('logs', { queue: name, id: 'a', offset: 50 });
        expect(before.lines).toHaveLength(200);
        expect(before.lines[0]?.text).toBe('line 50');
      }));

    test('shows the whole flow of any job in it', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const child = (id: string, children: ReadonlyArray<never> | ReadonlyArray<unknown> = []) => ({
          queue: `${name}-part`,
          job: job(id, {}),
          children: children as [],
          onFailure: 'fail' as const,
        });
        yield* backend.addFlow({
          queue: name,
          job: job('root', {}),
          children: [child('left', [child('leaf')]), child('right')],
        });
        const { read } = yield* open();
        const flow = yield* read<FlowResponse>('flow', { queue: `${name}-part`, id: 'leaf' });
        expect(flow).toMatchObject({
          hasMoreAbove: false,
          root: {
            id: 'root',
            state: 'waiting-children',
            children: [
              { id: 'left', state: 'waiting-children', children: [{ id: 'leaf', state: 'waiting', children: [] }] },
              { id: 'right', state: 'waiting' },
            ],
          },
        });
      }));

    test('changes one job at a time', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* process(name, jobs(3, 'f'), () => 'fail');
        yield* backend.add(name, [job('w', { password: 'x' }), job('d', {}, { delayMs: 60_000 })]);
        const { act, refusal } = yield* open();
        const stateOf = (id: string) => Effect.map(backend.getJob(name, id), (found) => Option.getOrUndefined(found));
        expect(yield* act({ action: 'retry', queue: name, id: 'f0' })).toEqual({ result: 'retried' });
        expect((yield* stateOf('f0'))?.state).toBe(JobState.WAITING);
        expect(yield* act({ action: 'promote', queue: name, id: 'd' })).toEqual({ result: 'promoted' });
        expect((yield* stateOf('d'))?.state).toBe(JobState.WAITING);
        expect(yield* act({ action: 'change-delay', queue: name, id: 'd', delayMs: 60_000 })).toEqual({
          result: 'changed',
        });
        expect((yield* stateOf('d'))?.state).toBe(JobState.DELAYED);
        expect(yield* act({ action: 'change-priority', queue: name, id: 'w', priority: 9 })).toEqual({
          result: 'changed',
        });
        expect((yield* stateOf('w'))?.priority).toBe(9);
        const { jobId = '' } = yield* act({ action: 'copy', queue: name, id: 'w' });
        // The copy has the payload that is stored, not the one that is shown.
        expect((yield* stateOf(jobId))?.data).toBe('{"password":"x"}');
        expect(yield* act({ action: 'cancel', queue: name, id: 'w', reason: 'no need' })).toEqual({
          result: 'cancelled',
        });
        expect(yield* stateOf('w')).toMatchObject({ state: 'cancelled', failedReason: 'no need' });
        expect(yield* act({ action: 'remove', queue: name, id: 'f1' })).toEqual({ result: 'removed' });
        expect(yield* stateOf('f1')).toBeUndefined();
        expect(yield* act({ action: 'copy', queue: name, id: 'f1' })).toEqual({ result: 'not-found' });
        expect(yield* act({ action: 'retry', queue: name, id: 'f1' })).toEqual({ result: 'not-found' });
        expect(yield* refusal(new Request(readRequest('action')))).toBe('405: an action is a POST');
      }));

    test('changes a queue, and many of its jobs', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* process(name, jobs(6, 'f'), () => 'fail');
        yield* backend.add(name, jobs(2, 'd', { delayMs: 60_000 }));
        const { act, read } = yield* open();
        const summary = Effect.map(read<QueueResponse>('queue', { queue: name }), ({ queue }) => queue);
        expect((yield* summary).counts).toMatchObject({ failed: 6, delayed: 2 });
        yield* act({ action: 'pause', queue: name });
        expect((yield* summary).isPaused).toBe(true); // Although it was read a moment ago.
        yield* act({ action: 'resume', queue: name });
        yield* act({ action: 'set-limits', queue: name, concurrency: 3, rate: { max: 10, durationMs: 1_000 } });
        expect((yield* summary).limits).toEqual({ concurrency: 3, rate: { max: 10, duration: 1_000 } });
        yield* act({ action: 'set-limits', queue: name, concurrency: null, rate: null });
        expect((yield* summary).limits).toEqual({});
        yield* act({ action: 'keep-counts', queue: name, keepForMs: 3_600_000 });
        expect((yield* summary).isCounting).toBe(true);
        expect(yield* act({ action: 'retry-all', queue: name, state: JobState.FAILED, limit: 4 })).toEqual({
          result: 4,
        });
        expect(yield* act({ action: 'clean', queue: name, state: JobState.FAILED, olderThanMs: 3_600_000 })).toEqual({
          result: 0,
        });
        expect(yield* act({ action: 'clean', queue: name, state: JobState.FAILED, olderThanMs: 0 })).toEqual({
          result: 2,
        });
        expect(yield* act({ action: 'drain', queue: name, delayed: false })).toEqual({ result: 4 });
        expect(yield* act({ action: 'promote-all', queue: name })).toEqual({ result: 2 });
        expect((yield* summary).counts).toMatchObject({ waiting: 2, delayed: 0, failed: 0 });
      }));

    test('lists the executions of a workflow engine without its workflows', (name) =>
      Effect.gen(function* () {
        const Order = Workflow.make('Order', {
          payload: { id: Schema.String },
          success: Schema.String,
          idempotencyKey: ({ id }) => id,
        });
        const engine = Order.toLayer(({ id }) => Effect.succeed(id)).pipe(
          Layer.provideMerge(QueueWorkflowEngine.layer({ name })),
        );
        yield* Effect.forEach(['a', 'b'], (id) => Order.execute({ id })).pipe(Effect.provide(engine));
        const { read } = yield* open();
        expect((yield* read<QueueResponse>('queue', { queue: name })).hasWorkflows).toBe(true);
        const { executions, next } = yield* read<WorkflowsResponse>('workflows', { queue: name });
        expect(next).toBeUndefined();
        expect(executions).toMatchObject([
          { workflowName: 'Order', status: 'succeeded' },
          { workflowName: 'Order', status: 'succeeded' },
        ]);
      }));

    test('shows the lanes of a queue, and pauses and limits them', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const inLane = (lane: string, count: number): ReadonlyArray<NewJob> =>
          jobs(count, `${lane}-`).map((each) => ({ ...each, options: { ...each.options, lane } }));
        const { act, read } = yield* open();
        yield* backend.add(name, jobs(1, 'w'));
        expect((yield* read<QueueResponse>('queue', { queue: name })).hasLanes).toBe(false);
        yield* backend.add(name, [...inLane('acme', 3), ...inLane('globex', 1)]);
        yield* act({ action: 'pause-lane', queue: name, lane: 'acme' });
        const limits = { concurrency: 2, rate: null };
        yield* act({ action: 'set-lane-limits', queue: name, lane: 'globex', limits });
        yield* act({ action: 'set-limits', queue: name, concurrency: 9, rate: null, perLane: limits });

        const list = (parameters = {}) => read<LanesResponse>('lanes', { queue: name, ...parameters });
        expect(yield* list()).toEqual({
          lanes: [
            { lane: 'acme', waiting: 3, active: 0, isPaused: true, rateLimitDelay: 0 },
            { lane: 'globex', waiting: 1, active: 0, isPaused: false, limits: { concurrency: 2 }, rateLimitDelay: 0 },
          ],
        });
        expect(yield* list({ lane: 'nobody' })).toMatchObject({ lanes: [{ lane: 'nobody', waiting: 0 }] });
        const { job: shown } = yield* read<JobResponse>('job', { queue: name, id: 'acme-0' });
        expect(shown.lane).toBe('acme');

        yield* act({ action: 'resume-lane', queue: name, lane: 'acme' });
        yield* act({ action: 'set-lane-limits', queue: name, lane: 'globex', limits: null });
        const { lanes } = yield* list();
        expect(lanes.map((lane) => [lane.isPaused, lane.limits])).toEqual([
          [false, undefined],
          [false, undefined],
        ]);
      }));

    test('keeps the limits of each lane when those of the queue change', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        yield* backend.add(name, jobs(1, 'w'));
        yield* backend.setLimits(name, { concurrency: 5, perLane: { concurrency: 1 } });
        const { act, read } = yield* open();
        yield* act({ action: 'set-limits', queue: name, concurrency: null, rate: { max: 3, durationMs: 1_000 } });
        const { hasLanes, queue } = yield* read<QueueResponse>('queue', { queue: name });
        expect([hasLanes, queue.limits]).toEqual([
          true,
          { rate: { max: 3, duration: 1_000 }, perLane: { concurrency: 1 } },
        ]);
      }));

    test('shows and changes schedules', (name) =>
      Effect.gen(function* () {
        const backend = yield* QueueBackend;
        const { options } = job('x', {});
        yield* backend.putSchedules(name, [
          {
            id: 'nightly',
            ifRevision: 0,
            isPaused: false,
            dueAt: Date.now() + 3_600_000,
            timing: { cron: '0 3 * * *', timeZone: 'Europe/Berlin' },
            data: '{"report":"sales","token":"t"}',
            options,
            priority: 0,
          },
        ]);
        const { act, read } = yield* open();
        const list = Effect.map(read<SchedulesResponse>('schedules', { queue: name }), ({ schedules }) => schedules);
        expect(yield* list).toMatchObject([
          {
            id: 'nightly',
            cron: '0 3 * * *',
            timeZone: 'Europe/Berlin',
            isPaused: false,
            preview: '{"report":"sales","token":"[redacted]"}',
          },
        ]);
        const { jobId } = yield* act({ action: 'trigger-schedule', queue: name, id: 'nightly' });
        expect(yield* read<JobResponse>('job', { queue: name, id: jobId ?? '' })).toMatchObject({
          job: { schedule: { id: 'nightly' } },
        });
        yield* act({ action: 'pause-schedule', queue: name, id: 'nightly' });
        expect(yield* list).toMatchObject([{ isPaused: true }]);
        yield* act({ action: 'resume-schedule', queue: name, id: 'nightly' });
        expect(yield* list).toMatchObject([{ isPaused: false, dueAt: expect.any(Number) as unknown }]);
        expect(yield* act({ action: 'remove-schedule', queue: name, id: 'nightly' })).toEqual({ result: 'done' });
        expect(yield* list).toEqual([]);
        expect(yield* act({ action: 'remove-schedule', queue: name, id: 'nightly' })).toEqual({ result: 'not-found' });
      }));
  });
}
