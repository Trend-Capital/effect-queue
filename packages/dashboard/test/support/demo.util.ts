import { QueueBackend } from '@trendcapital/effect-queue';
import type { NewJob, StoredJobOptions } from '@trendcapital/effect-queue';
import { Effect } from 'effect';

// Stores with something to look at, written through the backend so that times and states can be anything.

const OPTIONS: StoredJobOptions = {
  attempts: 3,
  backoff: { type: 'exponential', delay: 1_000 },
  removeOnComplete: { count: 1_000 },
  removeOnFail: false,
};

/** What a job can hold to break a page: markup, quotes, addresses that run code, and a way out of a script. */
export const HOSTILE =
  '<img src=x onerror="globalThis.hacked=1"><script>globalThis.hacked=1</script></script><svg onload=globalThis.hacked=1>\'"`javascript:globalThis.hacked=1';

const STACK = Array.from(
  { length: 50 },
  (_, i) =>
    `at handle${i} (/app/node_modules/.pnpm/some-library@1.${i}.0/node_modules/some-library/dist/deep/file-${i}.js:${i}:17)`,
).join('\n');

export function job(id: string, payload: unknown, overrides: Partial<NewJob> = {}): NewJob {
  return { id, data: JSON.stringify(payload), options: OPTIONS, priority: 0, delayMs: 0, ...overrides };
}

type Outcome = 'complete' | 'fail' | 'retry' | 'hold';

/** Adds jobs and ends each as `outcomeOf` says. Those of `hold` stay active. */
export function process(queue: string, jobs: ReadonlyArray<NewJob>, outcomeOf: (id: string, i: number) => Outcome) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    yield* backend.add(queue, jobs);
    let at = 0;
    while (at < jobs.length) {
      const token = `demo-${at}`;
      const claimed = yield* backend.claim(queue, { token, lockMs: 3_600_000, count: 50 });
      if (claimed._tag !== 'Claimed') {
        return;
      }
      for (const { id } of claimed.jobs) {
        const lock = { id, token };
        const error = { tag: 'MailError', message: `the server at ${queue} refused job ${id}`, stack: STACK };
        const note = { worker: 'mailer-1', error: { ...error, cause: { tag: 'SocketError', message: 'ECONNRESET' } } };
        const outcome = outcomeOf(id, at++);
        const reason = `MailError: ${error.message}`;
        if (outcome === 'complete') {
          yield* backend.complete(queue, {
            ...lock,
            result: JSON.stringify({ messageId: `<${id}@example.com>` }),
            retention: false,
          });
        } else if (outcome === 'fail') {
          yield* backend.appendLogs(queue, { ...lock, lines: ['connecting', 'refused with status 421'], keep: 100 });
          yield* backend.fail(queue, { ...lock, reason, retention: false, note });
        } else if (outcome === 'retry') {
          yield* backend.retry(queue, { ...lock, delayMs: 600_000, reason, isAttempt: true, note });
        } else {
          yield* backend.updateProgress(queue, { ...lock, progress: '{"step":"sending","percent":40}' });
        }
      }
    }
  });
}

function worker(queue: string, i: number, active: number) {
  return Effect.flatMap(Effect.service(QueueBackend), (backend) =>
    backend.reportWorker(
      queue,
      {
        id: `worker-${queue}-${i}`,
        name: i === 0 ? 'mailer' : undefined,
        host: `app-7f9c${i}`,
        processId: 41 + i,
        version: '1.0.0',
        status: 'running',
        concurrency: 10,
        active,
      },
      3_600_000,
    ),
  );
}

/** A handful of queues as an app may have them. */
export const seedNormal = Effect.gen(function* () {
  const backend = yield* QueueBackend;
  for (const queue of ['email-send', 'image-resize', 'invoice-render', 'webhook-deliver']) {
    yield* backend.keepMinuteCounts(queue, 86_400_000);
  }
  const email = (from: number, count: number, overrides?: Partial<NewJob>) =>
    Array.from({ length: count }, (_, i) =>
      job(
        `email-${from + i}`,
        { to: `customer${from + i}@example.com`, subject: 'Your order has shipped', password: 'x' },
        {
          metadata: { tenant: i % 3 === 0 ? 'acme' : 'globex' },
          index: ['tenant'],
          ...overrides,
        },
      ),
    );
  yield* process('email-send', email(0, 120), (_, i) => (i % 17 === 0 ? 'fail' : 'complete'));
  yield* process('email-send', email(200, 3), () => 'hold');
  yield* process('email-send', email(300, 2), () => 'retry');
  yield* backend.add('email-send', email(400, 42, { priority: 5 }));
  yield* worker('email-send', 0, 3);
  yield* worker('email-send', 1, 0);
  yield* process(
    'image-resize',
    Array.from({ length: 60 }, (_, i) => job(`img-${i}`, { width: 100 + i })),
    () => 'complete',
  );
  yield* worker('image-resize', 0, 0);
  yield* backend.setLimits('image-resize', { concurrency: 5, rate: { max: 100, durationMs: 1_000 } });
  yield* backend.addFlow({
    queue: 'invoice-render',
    job: job('invoice-2026-12', { month: '2026-12' }),
    children: ['header', 'lines', 'total'].map((part) => ({
      queue: 'invoice-part',
      job: job(`2026-12/${part}`, { name: part, payload: { part } }),
      children: [],
      onFailure: 'fail' as const,
    })),
  });
  yield* backend.add('webhook-deliver', [job('hook-1', { url: 'https://example.com/hook' })]);
  yield* backend.pause('webhook-deliver');
  const { now } = yield* backend.getSchedules('email-send', []);
  yield* backend.putSchedules('email-send', [
    {
      id: 'weekly-digest',
      ifRevision: 0,
      isPaused: false,
      dueAt: now + 3_600_000,
      timing: { cron: '0 8 * * 1', timeZone: 'Europe/Berlin' },
      data: JSON.stringify({ to: 'everyone@example.com' }),
      options: OPTIONS,
      priority: 0,
    },
  ]);
});

/** What no app should have, and some app will: many queues, big payloads, deep stacks and strange names. */
export const seedExtreme = Effect.gen(function* () {
  const backend = yield* QueueBackend;
  yield* Effect.forEach(
    Array.from({ length: 196 }, (_, i) => `tenant-${String(i).padStart(3, '0')}-work`),
    (queue, i) =>
      Effect.gen(function* () {
        yield* backend.keepMinuteCounts(queue, 86_400_000);
        yield* process(
          queue,
          Array.from({ length: 1 + (i % 7) }, (_, n) => job(`j${n}`, { n })),
          (_, n) => (n % 3 === 2 ? 'fail' : 'complete'),
        );
      }),
    { concurrency: 4 },
  );
  const long = 'a-queue-with-a-name-that-goes-on-and-on-'.repeat(6).slice(0, 255);
  for (const queue of [long, HOSTILE.replaceAll(/[{}]/g, ''), 'näme mit/slash?&#%20 ✉️ 日本語', '../../etc/passwd']) {
    yield* backend.keepMinuteCounts(queue, 86_400_000);
    yield* process(
      queue,
      [
        job('big', { text: 'x'.repeat(1_000_000), list: [1, 2, 3] }),
        job(HOSTILE, { [HOSTILE]: HOSTILE }, { metadata: { tenant: HOSTILE } }),
        job(`id-${'0123456789'.repeat(50)}`, null),
        job('../..#?&%2F ✉️', 'text'),
      ],
      () => 'fail',
    );
    yield* backend.add(
      queue,
      Array.from({ length: 300 }, (_, i) => job(`w${i}`, { i })),
    );
  }
  yield* backend.add(long, [job('unread', { name: HOSTILE, payload: { deep: { deeper: [[[['x']]]] } } })]);
});
