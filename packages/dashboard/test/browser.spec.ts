import { afterAll, beforeAll, describe, expect, it } from '@effect/vitest';
import { JobState, MemoryBackend, QueueBackend } from '@trendcapital/effect-queue';
import { Effect, Layer, References } from 'effect';
import type { OverviewResponse } from '../src/api.type.ts';
import { Dashboard } from '../src/index.ts';
import type { DashboardOptions, OpenDashboard } from '../src/index.ts';
import { CHROME, launch } from './support/browser.util.ts';
import type { Browser } from './support/browser.util.ts';
import { HOSTILE, job, process } from './support/demo.util.ts';

const LONG = 'a-name-that-goes-on-and-on-'.repeat(9);
const PHONE = { width: 390, height: 844 };

/** Markup wherever a job, a schedule or a worker can have a text. */
const seedHostile = Effect.gen(function* () {
  const backend = yield* QueueBackend;
  yield* backend.keepMinuteCounts(HOSTILE, 3_600_000);
  const metadata = { [HOSTILE]: HOSTILE };
  yield* process(
    HOSTILE,
    [job(HOSTILE, { [HOSTILE]: HOSTILE }, { metadata }), job(LONG, LONG.repeat(5_000))],
    () => 'fail',
  );
  const claimed = [job('markup', { name: HOSTILE, payload: HOSTILE })];
  yield* backend.add(HOSTILE, claimed);
  yield* backend.claim(HOSTILE, { token: 't', lockMs: 3_600_000 });
  const lock = { id: 'markup', token: 't' };
  yield* backend.appendLogs(HOSTILE, { ...lock, lines: [HOSTILE], keep: 10 });
  yield* backend.updateProgress(HOSTILE, { ...lock, progress: JSON.stringify(HOSTILE) });
  const error = { tag: HOSTILE, message: HOSTILE, stack: `at ${HOSTILE}`, cause: { message: HOSTILE } };
  yield* backend.fail(HOSTILE, { ...lock, reason: HOSTILE, retention: false, note: { worker: HOSTILE, error } });
  const { options } = job('x', {});
  yield* backend.add(HOSTILE, [job('in a lane', {}, { options: { ...options, lane: HOSTILE } })]);
  yield* backend.addFlow({
    queue: HOSTILE,
    job: job('parent', {}),
    children: [{ queue: LONG, job: job(`child ${HOSTILE}`, {}), children: [], onFailure: 'fail' }],
  });
  yield* backend.putSchedules(HOSTILE, [
    {
      id: HOSTILE,
      ifRevision: 0,
      isPaused: false,
      dueAt: Date.now() + 3_600_000,
      timing: { everyMs: 60_000 },
      data: JSON.stringify(HOSTILE),
      options,
      priority: 0,
    },
  ]);
  yield* backend.reportWorker(
    HOSTILE,
    {
      id: HOSTILE,
      name: HOSTILE,
      host: HOSTILE,
      processId: 1,
      version: HOSTILE,
      status: 'running',
      concurrency: 1,
      active: 0,
    },
    3_600_000,
  );
});

const seedMail = Effect.gen(function* () {
  const backend = yield* QueueBackend;
  yield* backend.keepMinuteCounts('mail', 3_600_000);
  yield* process(
    'mail',
    Array.from({ length: 5 }, (_, i) => job(`f${i}`, { i })),
    () => 'fail',
  );
  yield* backend.add(
    'mail',
    Array.from({ length: 12 }, (_, i) => job(`w${i}`, { i })),
  );
  yield* backend.add('other', [job('o', {})]);
});

describe.skipIf(CHROME === undefined)('the page in a browser', () => {
  let browser: Browser;
  const running: Array<{ readonly dashboard: OpenDashboard; readonly server: Bun.Server<undefined> }> = [];

  beforeAll(async () => {
    browser = await launch();
  }, 90_000);
  afterAll(async () => {
    // Undefined if it did not start.
    await browser?.close();
    for (const { dashboard, server } of running) {
      await server.stop(true);
      await dashboard.close();
    }
  });

  /** A dashboard with its own store, and the address of its page. */
  async function serve(seed: Effect.Effect<void, unknown, QueueBackend>, options: Partial<DashboardOptions> = {}) {
    const store = Layer.effectDiscard(seed).pipe(
      Layer.provideMerge(MemoryBackend.layer),
      Layer.merge(Layer.succeed(References.MinimumLogLevel, 'None')),
    );
    const dashboard = await Dashboard.open(store, {
      authorize: 'allow-anyone',
      refreshInterval: '250 millis',
      ...options,
    });
    const server = Bun.serve({ port: 0, routes: { '/ops/*': dashboard.fetch } });
    running.push({ dashboard, server });
    const url = `http://localhost:${server.port}/ops/queues`;
    const overview = async () => (await (await fetch(`${url}/queue-api/overview`)).json()) as OverviewResponse;
    const countsOf = async (queue: string) => (await overview()).queues.find(({ name }) => name === queue)?.counts;
    return { url, countsOf };
  }

  const place = (...path: ReadonlyArray<string>) => `#/${path.map(encodeURIComponent).join('/')}`;
  const HOSTILE_PLACES: ReadonlyArray<readonly [name: string, hash: string, shows: string]> = [
    ['the overview', '', HOSTILE],
    ['failed jobs', place('queue', HOSTILE, 'failed'), HOSTILE],
    ['lanes', place('queue', HOSTILE, 'lanes'), HOSTILE],
    ['schedules', place('queue', HOSTILE, 'schedules'), HOSTILE],
    ['workers', place('queue', HOSTILE, 'workers'), HOSTILE],
    ['a job by its id', place('job', HOSTILE, HOSTILE), HOSTILE],
    ['a job by its name, error and log', place('job', HOSTILE, 'markup'), `at ${HOSTILE}`],
    ['a big job with a long id', place('job', HOSTILE, LONG), 'Download'],
    ['a flow', place('job', HOSTILE, 'parent'), `child ${HOSTILE}`],
    ['a job that is not there', place('job', HOSTILE, `not ${HOSTILE}`), 'There is no such job.'],
    ['a queue that is not there', place('queue', `not ${HOSTILE}`), 'There is no such queue.'],
  ];

  it('shows what is in jobs as text, on a wide screen and on a phone, and asks no one else', async () => {
    const { url } = await serve(seedHostile);
    for (const view of [{}, PHONE]) {
      const tab = await browser.open(url, view);
      for (const [name, hash, shows] of HOSTILE_PLACES) {
        await tab.goTo(hash);
        await tab.until(`document.body.innerText.includes(${JSON.stringify(shows)})`);
        // Every closed part too, such as the runs of a job.
        await tab.evaluate('document.querySelectorAll("details").forEach((each) => { each.open = true; })');
        const found = await tab.evaluate<object>(`({
          hacked: globalThis.hacked ?? null,
          images: document.querySelectorAll('img, iframe, object, main script, main style').length,
          handlers: [...document.querySelectorAll('*')].filter((each) => [...each.attributes].some(({ name }) => name.startsWith('on'))).length,
          addresses: [...document.querySelectorAll('[href]')].filter((each) => !/^(#|\\/ops\\/queues\\/queue-api\\/|data:,$)/.test(each.getAttribute('href'))).length,
          elsewhere: performance.getEntriesByType('resource').filter((each) => !each.name.startsWith(location.origin)).length,
          overflow: Math.max(0, document.documentElement.scrollWidth - innerWidth),
        })`);
        expect({ name, ...found }).toEqual({
          name,
          hacked: null,
          images: 0,
          handlers: 0,
          addresses: 0,
          elsewhere: 0,
          overflow: 0,
        });
      }
      // Chrome itself notes the two answers with a 404.
      expect(tab.complaints.filter((complaint) => !complaint.includes('status of 404'))).toEqual([]);
      await tab.close();
    }
  }, 60_000);

  it('has a name for everything that a screen reader stops at', async () => {
    const { url } = await serve(seedMail);
    const tab = await browser.open(url);
    await tab.until('document.querySelector(".cards")');
    expect(await tab.unnamed()).toEqual([]);
    await tab.goTo(place('queue', 'mail', JobState.FAILED));
    await tab.click('Search', 'main');
    expect(await tab.unnamed()).toEqual([]);
    for (const button of ['Clean…', 'Limits…', 'Retry all…']) {
      await tab.click(button);
      await tab.until('document.querySelector("dialog[open]")');
      expect([button, ...(await tab.unnamed())]).toEqual([button]);
      await tab.click('Cancel', 'dialog');
      await tab.until('!document.querySelector("dialog")');
    }
    await tab.goTo(place('queue', 'mail', 'lanes'));
    await tab.click('Limits of each lane…');
    await tab.until('document.querySelector("dialog[open]")');
    expect(await tab.unnamed()).toEqual([]);
    await tab.click('Cancel', 'dialog');
    await tab.goTo(place('job', 'mail', 'f0'));
    await tab.until('document.body.innerText.includes("Why it failed")');
    expect(await tab.unnamed()).toEqual([]);
    await tab.close();
  }, 30_000);

  it('would not run markup even if the script made a mistake', async () => {
    const { url } = await serve(seedMail);
    const tab = await browser.open(url);
    await tab.until('document.querySelector("h1")');
    for (const mistake of [
      `document.body.innerHTML = ${JSON.stringify(HOSTILE)}`,
      `document.body.append(Object.assign(document.createElement('script'), { textContent: 'globalThis.hacked = 1' }))`,
      `eval('globalThis.hacked = 1')`,
    ]) {
      await expect(tab.evaluate(`(async () => { ${mistake} })()`)).rejects.toThrow(/Trusted|unsafe-eval/i);
    }
    expect(await tab.evaluate('globalThis.hacked ?? null')).toBeNull();
    await tab.close();
  }, 30_000);

  it('asks before it drains, by the name of the queue and the number of jobs', async () => {
    const { countsOf, url } = await serve(seedMail);
    const tab = await browser.open(`${url}${place('queue', 'mail')}`);
    await tab.click('Drain…');
    await tab.until('document.querySelector("dialog[open]")');
    const text = await tab.evaluate<string>('document.querySelector("dialog").innerText');
    expect(text).toContain('all 12 jobs waiting in mail');
    // The focus is on the way out, so a hasty Enter does no harm.
    expect(await tab.evaluate('document.activeElement.textContent')).toBe('Cancel');
    await tab.press('Enter');
    await tab.until('!document.querySelector("dialog")');
    expect((await countsOf('mail'))?.waiting).toBe(12);
    await tab.click('Drain…');
    await tab.click('Drain mail', 'dialog');
    await tab.until('document.getElementById("toast").innerText.includes("12 jobs of mail removed")');
    await tab.until('document.querySelector(".tabs [data-key=waiting] .count").textContent === "0"');
    expect(await countsOf('mail')).toMatchObject({ waiting: 0, failed: 5 });
    expect(await countsOf('other')).toMatchObject({ waiting: 1 });
    await tab.close();
  }, 30_000);

  it('retries a job from the list, and all of them after a question', async () => {
    const { countsOf, url } = await serve(seedMail);
    const tab = await browser.open(`${url}${place('queue', 'mail', JobState.FAILED)}`);
    await tab.click('Retry', 'main tr');
    await tab.until('document.querySelectorAll(".cards tbody tr").length === 4');
    await tab.click('Retry all…');
    await tab.until('document.querySelector("dialog")?.innerText.includes("4 jobs in mail are failed")');
    await tab.click('Retry them', 'dialog');
    await tab.until('document.body.innerText.includes("There are no jobs here.")');
    expect(await countsOf('mail')).toMatchObject({ waiting: 17, failed: 0 });
    await tab.close();
  }, 30_000);

  it('works with the keyboard, and keeps the focus and what is typed while it refreshes', async () => {
    const { url } = await serve(seedMail);
    const tab = await browser.open(url);
    await tab.until('document.querySelector("input[type=search]")');
    await tab.evaluate('document.querySelector(".skip").focus()');
    const focused = async () => await tab.evaluate<string>('document.activeElement.textContent');
    const seen: Array<string> = [];
    for (let i = 0; i < 30 && !seen.includes('mail'); i++) {
      seen.push(await focused());
      await tab.press('Tab');
    }
    expect(seen).toEqual(expect.arrayContaining(['Skip to the content', 'Stop updates', 'mail']));
    await tab.evaluate(`(() => {
      const input = document.querySelector('input[type=search]');
      input.focus(); input.value = 'oth'; input.dispatchEvent(new Event('input', { bubbles: true }));
      globalThis.reads = performance.getEntriesByType('resource').length;
    })()`);
    await tab.until('performance.getEntriesByType("resource").length > globalThis.reads + 4');
    expect(
      await tab.evaluate('[document.activeElement.value, document.querySelectorAll("main .name a").length]'),
    ).toEqual(['oth', 1]);

    await tab.evaluate('document.querySelector(".plot svg").focus()');
    await tab.press('ArrowLeft');
    await tab.until('document.querySelector(".tooltip")?.innerText.includes("5 failed")');
    await tab.press('Escape');
    await tab.until('!document.querySelector(".tooltip")');
    await tab.close();
  }, 30_000);

  it('offers nothing that one may not do', async () => {
    const { url } = await serve(seedMail, { authorize: () => ({ actions: ['retry'] }) });
    const tab = await browser.open(`${url}${place('queue', 'mail', JobState.FAILED)}`);
    await tab.until('document.querySelector(".cards button")');
    const buttons = await tab.evaluate(
      '[...new Set([...document.querySelectorAll("main button")].map((each) => each.textContent))]',
    );
    expect(buttons).toEqual(['Search', 'Retry']);
    await tab.close();
  }, 30_000);

  it('says so when the server is gone, and goes on when it is back', async () => {
    let isDown = false;
    const { url } = await serve(seedMail, {
      authorize: () => (isDown ? new Response('gone', { status: 502 }) : true),
    });
    const tab = await browser.open(url);
    await tab.until('document.querySelector(".live").innerText === "Live"');
    isDown = true;
    await tab.until('document.querySelector(".live").innerText === "Not up to date"');
    // What was read stays in sight.
    expect(await tab.evaluate('document.querySelectorAll("main .name a").length')).toBe(2);
    isDown = false;
    await tab.until('document.querySelector(".live").innerText === "Live" && !document.querySelector("[role=alert]")');
    await tab.close();
  }, 30_000);
});
