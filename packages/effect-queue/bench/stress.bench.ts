// Stress test of every backend × handler runtime. Each (variant, scenario) runs in a fresh child process, so CPU and
// memory figures are its own and no JIT or metric state leaks between runs.
//
//   bun run services:up
//   bun run bench:stress                                       # everything
//   bun run bench:stress --backend memory,postgres --runtime inline --scenario drain
//
// Scenarios (no-op handler unless noted; `--workers` workers, each with concurrency / sandbox pool size `--concurrency`):
//   drain   pause, dispatch `--drain-jobs` in batches of 500, resume, process them all
//   cpu     the same with `--cpu-jobs` handlers that busy-spin for `--cpu-ms` each
//   steady  dispatch one job at a time at each `--rate` (jobs/s, comma-separated) for `--seconds`, worker running
//
// Writes bench/result/stress-<timestamp>.json (every number) and .md (summary tables).
import { BunRedis, BunWorker } from '@effect/platform-bun';
import { NodeRedis, NodeWorker } from '@effect/platform-node';
import { PgClient } from '@effect/sql-pg';
import { Data, Duration, Effect, Layer, Metric, Redacted, Ref, References, Schedule } from 'effect';
import type { Worker } from 'effect/workers';
import ChildProcess from 'node:child_process';
import Fs from 'node:fs';
import Os from 'node:os';
import Path from 'node:path';
import Util from 'node:util';
import WorkerThreads from 'node:worker_threads';
import * as MemoryBackend from '../src/backend/memory.backend.ts';
import * as PostgresBackend from '../src/backend/postgres.backend.ts';
import { QueueBackend } from '../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../src/backend/redis.backend.ts';
import { JobState } from '../src/job/job.type.ts';
import type { JobRecord } from '../src/job/job.type.ts';
import * as Sandbox from '../src/sandbox/job.sandbox.ts';
import * as JobWorker from '../src/worker/job.worker.ts';
import { defineStressQueue, handleStress } from './stress.fixture.ts';

const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:56390';
const POSTGRES_URL = process.env['POSTGRES_URL'] ?? 'postgres://postgres:postgres@localhost:56391/postgres';
const BUN_ENTRY = new URL('./bun-sandbox.entry.ts', import.meta.url);
const NODE_ENTRY = new URL('./node-sandbox.entry.ts', import.meta.url);
const RESULT_MARKER = 'STRESS_RESULT ';
const DISPATCH_BATCH = 500;
const RECORD_PAGE = 1_000;
const STEADY_PRODUCERS = 64;

const BACKENDS: Record<'memory' | 'redis-bun' | 'redis-node' | 'postgres', Layer.Layer<QueueBackend, unknown>> = {
  memory: MemoryBackend.layer,
  'redis-bun': RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL }))),
  'redis-node': RedisBackend.layer().pipe(Layer.provide(NodeRedis.layer({ url: REDIS_URL }))),
  postgres: PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(POSTGRES_URL) }))),
};

const SANDBOXES = {
  'bun-thread': BunWorker.layer(() => new globalThis.Worker(BUN_ENTRY.href)),
  'node-thread': NodeWorker.layer(() => new WorkerThreads.Worker(NODE_ENTRY)),
  'node-process': NodeWorker.layer(() => ChildProcess.fork(NODE_ENTRY.pathname)),
} as const satisfies Record<string, Layer.Layer<Worker.WorkerPlatform | Worker.Spawner>>;

type BackendName = keyof typeof BACKENDS;
type RuntimeName = 'inline' | keyof typeof SANDBOXES;
type ScenarioName = 'drain' | 'cpu' | 'steady';

class StressTimeout extends Data.TaggedError('StressTimeout')<{ readonly message: string }> {}

const BACKEND_NAMES = Object.keys(BACKENDS) as Array<BackendName>;
const RUNTIME_NAMES: Array<RuntimeName> = ['inline', 'bun-thread', 'node-thread', 'node-process'];
const SCENARIO_NAMES: Array<ScenarioName> = ['drain', 'cpu', 'steady'];

type Config = {
  readonly concurrency: number;
  /** Independent workers on the queue in the one process, each with `concurrency` slots and its own claim loop. */
  readonly workers: number;
  readonly warmup: number;
  readonly drainJobs: number;
  readonly cpuJobs: number;
  readonly cpuMs: number;
  readonly rates: ReadonlyArray<number>;
  readonly seconds: number;
  readonly timeoutSeconds: number;
};

type Variant = {
  readonly backend: BackendName;
  readonly runtime: RuntimeName;
  readonly scenario: ScenarioName;
  /** Jobs per second, for `steady`. */
  readonly rate?: number | undefined;
};

type Summary = {
  readonly count: number;
  readonly mean: number;
  readonly p50: number;
  readonly p90: number;
  readonly p99: number;
  readonly max: number;
};

type Check = {
  readonly expected: number;
  readonly completed: number;
  readonly failed: number;
  /** Jobs claimed more than once: a retry, a release or a stalled lock. */
  readonly redelivered: number;
  readonly isOk: boolean;
};

type Measured = {
  readonly jobs: number;
  /** Producer side: jobs added per second, as the client saw it. */
  readonly dispatch: { readonly ms: number; readonly perSecond: number; readonly callMs?: Summary };
  /** Consumer side, from store timestamps: first claim to last settlement. */
  readonly process: { readonly ms: number; readonly perSecond: number };
  /** Store timestamps per job, milliseconds. */
  readonly latency: {
    readonly claimToSettle: Summary;
    readonly createToClaim?: Summary;
    readonly createToSettle?: Summary;
  };
  readonly check: Check;
};

/** A run that got as far as measuring. `isOk` is false when a job failed or went missing. */
type MeasuredRun = Variant & {
  readonly isOk: boolean;
  readonly startupMs: number;
  readonly warmupMs: number;
  readonly measured: Measured;
  /** Effect metrics recorded during the measured phase (`JobMetric`), deltas by name and outcome. */
  readonly effectMetrics: Record<string, number>;
  /** Main process only; sandbox threads share it, sandbox child processes do not. */
  readonly mainProcess: { readonly cpuUserMs: number; readonly cpuSystemMs: number; readonly peakRssMb: number };
};

type FailedRun = Variant & { readonly isOk: false; readonly error: string };

type RunResult = MeasuredRun | FailedRun;

// --- child: one variant, one scenario -----------------------------------------------------------------------------

type StressQueue = ReturnType<typeof defineStressQueue>;

function workerLayer(runtime: RuntimeName, queue: StressQueue, concurrency: number) {
  const options = { concurrency, blockTimeout: '1 second' } as const;
  return runtime === 'inline'
    ? JobWorker.layer(queue, handleStress, options)
    : Sandbox.layer(queue, { size: concurrency, ...options }).pipe(Layer.provide(SANDBOXES[runtime]));
}

function runVariant(variant: Variant, config: Config) {
  return Effect.gen(function* () {
    const queue = defineStressQueue(`stress-${variant.scenario}-${crypto.randomUUID()}`);
    return yield* Effect.gen(function* () {
      const started = performance.now();
      for (let index = 0; index < config.workers; index++) {
        yield* Layer.build(workerLayer(variant.runtime, queue, config.concurrency));
      }
      const startupMs = performance.now() - started;

      const warmupStarted = performance.now();
      yield* queue.dispatchMany(Array.from({ length: config.warmup }, () => ({ payload: { cpuMs: 0 } })));
      yield* awaitFinished(queue, config.warmup, config);
      const warmupMs = performance.now() - warmupStarted;

      const metricsBefore = yield* metricTotals(queue.name);
      const cpuBefore = process.cpuUsage();
      const peakRss = yield* Ref.make(process.memoryUsage().rss);
      yield* Effect.sync(() => process.memoryUsage().rss).pipe(
        Effect.flatMap((rss) => Ref.update(peakRss, (peak) => Math.max(peak, rss))),
        Effect.repeat(Schedule.spaced('100 millis')),
        Effect.forkScoped,
      );

      const measured =
        variant.scenario === 'steady'
          ? yield* runSteady(queue, variant.rate ?? 200, config)
          : variant.scenario === 'cpu'
            ? yield* runDrain(queue, config.cpuJobs, config.cpuMs, config)
            : yield* runDrain(queue, config.drainJobs, 0, config);

      const cpu = process.cpuUsage(cpuBefore);
      const metricsAfter = yield* metricTotals(queue.name);
      return {
        ...variant,
        isOk: measured.check.isOk,
        startupMs: round(startupMs),
        warmupMs: round(warmupMs),
        measured,
        effectMetrics: diffTotals(metricsBefore, metricsAfter),
        mainProcess: {
          cpuUserMs: round(cpu.user / 1_000),
          cpuSystemMs: round(cpu.system / 1_000),
          peakRssMb: round((yield* Ref.get(peakRss)) / 2 ** 20),
        },
      } satisfies MeasuredRun;
    }).pipe(Effect.scoped, Effect.ensuring(Effect.ignore(queue.obliterate())));
  });
}

/** Pauses, dispatches `jobs` in batches, resumes, and waits for the worker to settle them all. */
function runDrain(queue: StressQueue, jobs: number, cpuMs: number, config: Config) {
  return Effect.gen(function* () {
    yield* queue.pause();
    const ids = new Set<string>();
    const started = performance.now();
    for (let offset = 0; offset < jobs; offset += DISPATCH_BATCH) {
      const size = Math.min(DISPATCH_BATCH, jobs - offset);
      const added = yield* queue.dispatchMany(Array.from({ length: size }, () => ({ payload: { cpuMs } })));
      for (const { id } of added) {
        ids.add(id);
      }
    }
    const dispatchMs = performance.now() - started;
    yield* queue.resume();
    yield* awaitFinished(queue, config.warmup + jobs, config);

    const records = yield* finishedRecords(queue.name, ids);
    const processMs = span(records);
    return {
      jobs,
      dispatch: { ms: round(dispatchMs), perSecond: perSecond(jobs, dispatchMs) },
      process: { ms: round(processMs), perSecond: perSecond(jobs, processMs) },
      latency: { claimToSettle: summarize(records.map((job) => (job.finishedAt ?? 0) - (job.processedAt ?? 0))) },
      check: check(jobs, records),
    } satisfies Measured;
  });
}

/** Dispatches one job at a time on a fixed schedule while the worker runs, like request-driven traffic. */
function runSteady(queue: StressQueue, rate: number, config: Config) {
  return Effect.gen(function* () {
    const jobs = Math.round(rate * config.seconds);
    const interval = 1_000 / rate;
    const ids = new Set<string>();
    const callMs: Array<number> = [];
    const started = performance.now();
    yield* Effect.forEach(
      Array.from({ length: jobs }, (_, index) => index),
      (index) =>
        Effect.gen(function* () {
          const wait = started + index * interval - performance.now();
          if (wait > 0) {
            yield* Effect.sleep(Duration.millis(wait));
          }
          const sent = performance.now();
          const { id } = yield* queue.dispatch({ cpuMs: 0 });
          callMs.push(performance.now() - sent);
          ids.add(id);
        }),
      { concurrency: STEADY_PRODUCERS, discard: true },
    );
    const dispatchMs = performance.now() - started;
    yield* awaitFinished(queue, config.warmup + jobs, config);

    const records = yield* finishedRecords(queue.name, ids);
    const processMs = span(records);
    return {
      jobs,
      dispatch: { ms: round(dispatchMs), perSecond: perSecond(jobs, dispatchMs), callMs: summarize(callMs) },
      process: { ms: round(processMs), perSecond: perSecond(jobs, processMs) },
      latency: {
        claimToSettle: summarize(records.map((job) => (job.finishedAt ?? 0) - (job.processedAt ?? 0))),
        createToClaim: summarize(records.map((job) => (job.processedAt ?? 0) - job.createdAt)),
        createToSettle: summarize(records.map((job) => (job.finishedAt ?? 0) - job.createdAt)),
      },
      check: check(jobs, records),
    } satisfies Measured;
  });
}

function awaitFinished(queue: StressQueue, total: number, config: Config) {
  return queue.getCounts().pipe(
    Effect.repeat({
      schedule: Schedule.spaced('50 millis'),
      until: (counts) => counts[JobState.COMPLETED] + counts[JobState.FAILED] >= total,
    }),
    Effect.timeoutOrElse({
      duration: Duration.seconds(config.timeoutSeconds),
      orElse: () =>
        Effect.flatMap(queue.getCounts(), (counts) =>
          Effect.fail(new StressTimeout({ message: `timed out waiting for ${total} jobs: ${JSON.stringify(counts)}` })),
        ),
    }),
  );
}

/** The finished records among `ids`, read straight from the backend so payloads are not decoded. */
function finishedRecords(queue: string, ids: ReadonlySet<string>) {
  return Effect.gen(function* () {
    const backend = yield* QueueBackend;
    const records: Array<JobRecord> = [];
    for (const state of [JobState.COMPLETED, JobState.FAILED]) {
      for (let offset = 0; ; offset += RECORD_PAGE) {
        const page = yield* backend.getJobs(queue, state, { offset, limit: RECORD_PAGE });
        records.push(...page.filter((job) => ids.has(job.id)));
        if (page.length < RECORD_PAGE) {
          break;
        }
      }
    }
    return records;
  });
}

/** Counters and histogram counts/sums of every `JobMetric` for `queue`, keyed `name{outcome}`. */
function metricTotals(queue: string) {
  return Effect.map(Metric.snapshot, (snapshots) => {
    const totals: Record<string, number> = {};
    for (const snapshot of snapshots) {
      if (snapshot.attributes?.['queue'] !== queue) {
        continue;
      }
      const outcome = snapshot.attributes['outcome'];
      const key = outcome === undefined ? snapshot.id : `${snapshot.id}{${outcome}}`;
      if (snapshot.type === 'Counter') {
        totals[key] = Number(snapshot.state.count);
      } else if (snapshot.type === 'Histogram') {
        totals[`${key}_count`] = snapshot.state.count;
        totals[`${key}_sum`] = snapshot.state.sum;
      }
    }
    return totals;
  });
}

function diffTotals(before: Record<string, number>, after: Record<string, number>): Record<string, number> {
  return Object.fromEntries(Object.entries(after).map(([key, value]) => [key, round(value - (before[key] ?? 0))]));
}

function check(expected: number, records: ReadonlyArray<JobRecord>): Check {
  const completed = records.filter((job) => job.state === JobState.COMPLETED).length;
  const failed = records.filter((job) => job.state === JobState.FAILED).length;
  const redelivered = records.filter((job) => job.attemptsStarted > 1).length;
  return { expected, completed, failed, redelivered, isOk: completed === expected && failed === 0 };
}

/** First claim to last settlement, in store time. */
function span(records: ReadonlyArray<JobRecord>): number {
  let first = Infinity;
  let last = -Infinity;
  for (const job of records) {
    first = Math.min(first, job.processedAt ?? Infinity);
    last = Math.max(last, job.finishedAt ?? -Infinity);
  }
  return Number.isFinite(first) && Number.isFinite(last) ? last - first : 0;
}

function summarize(values: ReadonlyArray<number>): Summary {
  const sorted = [...values].sort((a, b) => a - b);
  const at = (quantile: number) => sorted[Math.max(0, Math.ceil(quantile * sorted.length) - 1)] ?? 0;
  const mean = sorted.length === 0 ? 0 : sorted.reduce((sum, value) => sum + value, 0) / sorted.length;
  return {
    count: sorted.length,
    mean: round(mean),
    p50: round(at(0.5)),
    p90: round(at(0.9)),
    p99: round(at(0.99)),
    max: round(at(1)),
  };
}

function perSecond(jobs: number, ms: number): number {
  return ms > 0 ? Math.round((jobs / ms) * 1_000) : 0;
}

function round(value: number): number {
  return Math.round(value * 100) / 100;
}

async function runChild(variant: Variant, config: Config): Promise<void> {
  const program = runVariant(variant, config).pipe(
    Effect.provide(BACKENDS[variant.backend]),
    Effect.provideService(References.MinimumLogLevel, 'Error'),
  );
  const result: RunResult = await Effect.runPromise(
    program.pipe(
      Effect.catchCause((cause) => Effect.succeed({ ...variant, isOk: false, error: String(cause) } as const)),
    ),
  );
  process.stdout.write(`\n${RESULT_MARKER}${JSON.stringify(result)}\n`);
  // Sandbox pools and client sockets can outlive the scope by a tick; the result is out, so leave now.
  process.exit(0);
}

// --- parent: spawn one child per variant, then write the report ----------------------------------------------------

async function spawnChild(variant: Variant, config: Config): Promise<RunResult> {
  const child = Bun.spawn({
    cmd: [process.execPath, import.meta.path, '--child', JSON.stringify(variant), '--config', JSON.stringify(config)],
    stdout: 'pipe',
    stderr: 'pipe',
    // Startup, warmup, the run itself and teardown each get the scenario timeout.
    timeout: config.timeoutSeconds * 3 * 1_000,
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  const line = stdout.split('\n').find((text) => text.startsWith(RESULT_MARKER));
  if (line !== undefined) {
    return JSON.parse(line.slice(RESULT_MARKER.length)) as RunResult;
  }
  const tail = `${stdout}\n${stderr}`.trim().split('\n').slice(-15).join('\n');
  return { ...variant, isOk: false, error: `child exited with ${exitCode} and no result:\n${tail}` };
}

function parseList<T extends string>(value: string | undefined, all: ReadonlyArray<T>, flag: string): Array<T> {
  if (value === undefined) {
    return [...all];
  }
  const picked = value.split(',').map((item) => item.trim());
  const unknown = picked.filter((item) => !all.includes(item as T));
  if (unknown.length > 0) {
    throw new Error(`--${flag}: unknown ${unknown.join(', ')}; expected some of ${all.join(', ')}`);
  }
  return picked as Array<T>;
}

function parseArgs() {
  const { values } = Util.parseArgs({
    options: {
      child: { type: 'string' },
      config: { type: 'string' },
      backend: { type: 'string' },
      runtime: { type: 'string' },
      scenario: { type: 'string' },
      concurrency: { type: 'string', default: '8' },
      workers: { type: 'string', default: '1' },
      warmup: { type: 'string', default: '200' },
      'drain-jobs': { type: 'string', default: '10000' },
      'cpu-jobs': { type: 'string', default: '400' },
      'cpu-ms': { type: 'string', default: '10' },
      rate: { type: 'string', default: '200,1000' },
      seconds: { type: 'string', default: '10' },
      timeout: { type: 'string', default: '120' },
      out: { type: 'string', default: Path.join(import.meta.dir, 'result') },
    },
  });
  const config: Config = {
    concurrency: Number(values.concurrency),
    workers: Number(values.workers),
    warmup: Number(values.warmup),
    drainJobs: Number(values['drain-jobs']),
    cpuJobs: Number(values['cpu-jobs']),
    cpuMs: Number(values['cpu-ms']),
    rates: values.rate.split(',').map(Number),
    seconds: Number(values.seconds),
    timeoutSeconds: Number(values.timeout),
  };
  return {
    child: values.child === undefined ? undefined : (JSON.parse(values.child) as Variant),
    config: values.config === undefined ? config : (JSON.parse(values.config) as Config),
    backends: parseList(values.backend, BACKEND_NAMES, 'backend'),
    runtimes: parseList(values.runtime, RUNTIME_NAMES, 'runtime'),
    scenarios: parseList(values.scenario, SCENARIO_NAMES, 'scenario'),
    out: values.out,
  };
}

function environment(config: Config) {
  const git = (args: Array<string>) =>
    Bun.spawnSync(['git', ...args])
      .stdout.toString()
      .trim();
  const effectPackage = JSON.parse(
    Fs.readFileSync(Bun.resolveSync('effect/package.json', import.meta.dir), 'utf8'),
  ) as {
    version: string;
  };
  return {
    date: new Date().toISOString(),
    commit: git(['rev-parse', '--short', 'HEAD']),
    isDirty: git(['status', '--porcelain']).length > 0,
    bun: Bun.version,
    effect: effectPackage.version,
    platform: `${Os.type()} ${Os.release()} ${Os.arch()}`,
    cpu: Os.cpus()[0]?.model ?? 'unknown',
    cores: Os.cpus().length,
    memoryGb: Math.round(Os.totalmem() / 2 ** 30),
    redisUrl: REDIS_URL,
    postgresUrl: POSTGRES_URL.replace(/\/\/[^@]*@/, '//'),
    config,
  };
}

function fixed(value: number | undefined, digits = 0): string {
  return value === undefined ? '' : value.toFixed(digits);
}

function label(variant: Variant): string {
  const scenario = variant.rate === undefined ? variant.scenario : `${variant.scenario} ${variant.rate}/s`;
  return `${variant.backend} / ${variant.runtime} / ${scenario}`;
}

function markdownReport(env: ReturnType<typeof environment>, results: ReadonlyArray<RunResult>): string {
  const { config } = env;
  const lines = [
    `# Stress test, ${env.date}`,
    '',
    `Commit \`${env.commit}\`${env.isDirty ? ' (dirty)' : ''}, Bun ${env.bun}, effect ${env.effect}, ${env.cpu} ` +
      `(${env.cores} cores, ${env.memoryGb} GB), ${env.platform}. ${config.workers} worker(s), each with concurrency / ` +
      `sandbox pool size ${config.concurrency}, warmup ${config.warmup} jobs. Redis 7 and Postgres 17 in Docker on the same machine.`,
    '',
    'Throughput on the consumer side is first claim to last settlement, in store time. Latencies are per job, in ' +
      'store time (ms). CPU and RSS are the main process only: sandbox child processes are not counted.',
  ];
  const ok = (result: RunResult) => (result.isOk ? 'yes' : '**no**');

  const sections: ReadonlyArray<readonly [ScenarioName, number | undefined, string]> = [
    [
      'drain',
      undefined,
      `## drain: ${config.drainJobs} no-op jobs, dispatched in batches of ${DISPATCH_BATCH} while paused`,
    ],
    ['cpu', undefined, `## cpu: ${config.cpuJobs} jobs that each spin the CPU for ${config.cpuMs} ms`],
    ...config.rates.map(
      (rate) =>
        ['steady', rate, `## steady: ${rate} jobs/s for ${config.seconds} s, one \`dispatch\` per job`] as const,
    ),
  ];
  for (const [scenario, rate, title] of sections) {
    const rows = results.filter((result) => result.scenario === scenario && result.rate === rate);
    if (rows.length === 0) {
      continue;
    }
    lines.push('', title, '');
    if (scenario === 'steady') {
      lines.push(
        '| backend | runtime | achieved/s | dispatch p50 / p99 | create→claim p50 / p99 | create→settle p50 / p90 / p99 / max | CPU s | RSS MB | ok |',
        '| --- | --- | --: | --: | --: | --: | --: | --: | --- |',
      );
    } else {
      lines.push(
        '| backend | runtime | dispatch jobs/s | process jobs/s | claim→settle p50 / p99 / max | startup ms | CPU s | RSS MB | ok |',
        '| --- | --- | --: | --: | --: | --: | --: | --: | --- |',
      );
    }
    for (const result of rows) {
      if (!('measured' in result)) {
        lines.push(`| ${result.backend} | ${result.runtime} | | | | | | | **error** |`);
        continue;
      }
      const { measured, mainProcess } = result;
      const cpu = fixed((mainProcess.cpuUserMs + mainProcess.cpuSystemMs) / 1_000, 1);
      const rss = fixed(mainProcess.peakRssMb);
      const settle = measured.latency.claimToSettle;
      if (scenario === 'steady') {
        const call = measured.dispatch.callMs;
        const claim = measured.latency.createToClaim;
        const e2e = measured.latency.createToSettle;
        lines.push(
          `| ${result.backend} | ${result.runtime} | ${measured.dispatch.perSecond} | ` +
            `${fixed(call?.p50, 1)} / ${fixed(call?.p99, 1)} | ${fixed(claim?.p50)} / ${fixed(claim?.p99)} | ` +
            `${fixed(e2e?.p50)} / ${fixed(e2e?.p90)} / ${fixed(e2e?.p99)} / ${fixed(e2e?.max)} | ${cpu} | ${rss} | ${ok(result)} |`,
        );
      } else {
        lines.push(
          `| ${result.backend} | ${result.runtime} | ${measured.dispatch.perSecond} | ${measured.process.perSecond} | ` +
            `${fixed(settle.p50)} / ${fixed(settle.p99)} / ${fixed(settle.max)} | ${fixed(result.startupMs)} | ` +
            `${cpu} | ${rss} | ${ok(result)} |`,
        );
      }
    }
  }

  const problems = results.filter((result) => !result.isOk);
  if (problems.length > 0) {
    lines.push('', '## Problems', '');
    for (const result of problems) {
      const detail =
        'error' in result ? result.error.split('\n').slice(0, 6).join(' / ') : JSON.stringify(result.measured.check);
      lines.push(`- **${label(result)}**: ${detail}`);
    }
  }
  const redelivered = results.filter((result) => 'measured' in result && result.measured.check.redelivered > 0);
  if (redelivered.length > 0) {
    lines.push('', '## Redeliveries', '');
    for (const result of redelivered) {
      if ('measured' in result) {
        lines.push(
          `- ${label(result)}: ${result.measured.check.redelivered} jobs ` +
            `claimed more than once; metrics ${JSON.stringify(result.effectMetrics)}`,
        );
      }
    }
  }
  return `${lines.join('\n')}\n`;
}

async function main(): Promise<void> {
  const args = parseArgs();
  if (args.child !== undefined) {
    return await runChild(args.child, args.config);
  }
  const env = environment(args.config);
  const results: Array<RunResult> = [];
  const plan = args.scenarios.flatMap((scenario) =>
    (scenario === 'steady' ? args.config.rates : [undefined]).flatMap((rate) =>
      args.backends.flatMap((backend) =>
        args.runtimes.map((runtime): Variant => ({ backend, runtime, scenario, rate })),
      ),
    ),
  );
  for (const variant of plan) {
    process.stdout.write(`${label(variant).padEnd(44)}`);
    const started = performance.now();
    const result = await spawnChild(variant, args.config);
    results.push(result);
    const summary =
      'measured' in result
        ? `${result.measured.process.perSecond} jobs/s` +
          (result.measured.latency.createToSettle === undefined
            ? ''
            : `, e2e p99 ${result.measured.latency.createToSettle.p99} ms`)
        : 'error';
    process.stdout.write(
      ` ${result.isOk ? 'ok ' : 'BAD'} ${summary} (${((performance.now() - started) / 1_000).toFixed(1)} s)\n`,
    );
  }
  const stamp = env.date.replace(/[:.]/g, '-').slice(0, 19);
  Fs.mkdirSync(args.out, { recursive: true });
  const base = Path.join(args.out, `stress-${stamp}`);
  Fs.writeFileSync(`${base}.json`, `${JSON.stringify({ environment: env, results }, null, 2)}\n`);
  const report = markdownReport(env, results);
  Fs.writeFileSync(`${base}.md`, report);
  process.stdout.write(`\n${report}\nWrote ${base}.json and ${base}.md\n`);
}

await main();
