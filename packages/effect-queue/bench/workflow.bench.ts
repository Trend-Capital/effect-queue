// Measures `QueueWorkflowEngine` across hosts. Every host is a container of its own (own network stack, process tree
// and CPU limit), and so is the client that starts the workflows. They share nothing but the store. Each run gets
// its own Redis or Postgres and its own network, removed when it ends, so it needs Docker and nothing else.
//
//   bun run bench:workflow                                        # everything
//   bun run bench:workflow --backend redis --scenario load --hosts 1,4 --netem 1
//
// Scenarios:
//   load     start `--executions` three-activity workflows at once, and wait until every one has completed
//   steady   start `--rate` a second for `--seconds`, and time each `execute` from call to result
//   storm    `--executions` sleeps that all end at the same moment: how late does each one finish
//   replay   one execution with 10, 100 and 1000 finished activities is woken: how long until it completes
//   crash    `docker kill` a host in the middle of the work
//   freeze   `docker pause` a host until others have taken its work over, then let it go on
//   split    disconnect a host from the network until others have taken its work over, then reconnect it
//
// The last three check every execution against a ledger the activities write: it must complete, and everything that
// came after a step must have seen the one value stored for it. One host's clock is an hour fast in them.
// `--netem <ms>` delays every packet a host or the client sends, as a slower network would.
//
// Containers share this machine's kernel, disk and store, so this shows the engine's behaviour between hosts, not
// the capacity of a real cluster. Writes bench/result/workflow-<timestamp>.json and .md.
/* oxlint-disable no-console */
import { BunRedis, BunRuntime } from '@effect/platform-bun';
import { PgClient } from '@effect/sql-pg';
import { Deferred, Duration, Effect, Fiber, Layer, Option, Redacted, References, Schedule } from 'effect';
import { DurableDeferred } from 'effect/workflow';
import Fs from 'node:fs';
import Os from 'node:os';
import Path from 'node:path';
import Util from 'node:util';
import * as PostgresBackend from '../src/backend/postgres.backend.ts';
import { QueueBackend } from '../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../src/backend/redis.backend.ts';
import * as QueueWorkflowEngine from '../src/workflow/queue-workflow.engine.ts';
import { BenchWorkflow, benchWorkflowLayer, Signal } from './workflow.fixture.ts';

/** The repository, which holds the dependencies too, and this package inside it. */
const ROOT = Path.resolve(import.meta.dirname, '../../..');
const PACKAGE = Path.relative(ROOT, Path.resolve(import.meta.dirname, '..'));
const IMAGE = `oven/bun:${Bun.version}`;
const REDIS_URL = 'redis://redis:6379';
const POSTGRES_URL = 'postgres://postgres:postgres@postgres:5432/postgres';
const RESULT_MARKER = 'BENCH_RESULT ';
const STARTED_MARKER = 'BENCH_STARTED';
const CLIENT_CONCURRENCY = 200;
const REPLAY_STEPS = [10, 100, 1_000];
const SKEW_MS = 3_600_000;
const FAULT_LOCK = Duration.seconds(3);
/** Starts go on for longer than a host is away, so it comes back to a queue with work in it. */
const FAULT_SPREAD_MS = 20_000;

const BACKEND_NAMES = ['redis', 'postgres'] as const;
const FAULT_NAMES = ['crash', 'freeze', 'split'] as const;
const SCENARIO_NAMES = ['load', 'steady', 'storm', 'replay', ...FAULT_NAMES] as const;

type BackendName = (typeof BACKEND_NAMES)[number];
type ScenarioName = (typeof SCENARIO_NAMES)[number];

type Config = {
  readonly backend: BackendName;
  readonly scenario: ScenarioName;
  readonly hosts: number;
  readonly executions: number;
  readonly rate: number;
  readonly seconds: number;
  readonly netemMs: number;
  readonly concurrency: number;
  /** Whether to keep what the hosts log, from warnings up. */
  readonly isLogged: boolean;
  /** Names the engine, the ledger and the containers of this run. */
  readonly run: string;
};

type Summary = { readonly count: number; readonly p50: number; readonly p99: number; readonly max: number };

type LedgerEntry = {
  readonly host: string;
  readonly id: string;
  readonly activity: string;
  readonly value: string;
};

type Measured = {
  readonly isOk: boolean;
  /** What went wrong, a few examples at most. */
  readonly problems: ReadonlyArray<string>;
  readonly metrics: Record<string, number | Summary>;
};

type RunResult = Config & (Measured | { readonly isOk: false; readonly error: string });

// --- in the containers ---------------------------------------------------------------------------------------------

function backendLayer(name: BackendName): Layer.Layer<QueueBackend, unknown> {
  return name === 'redis'
    ? RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url: REDIS_URL })))
    : PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(POSTGRES_URL) })));
}

function engineLayer(config: Config) {
  const isFault = isFaultScenario(config.scenario);
  return QueueWorkflowEngine.layer({
    name: config.run,
    concurrency: config.concurrency,
    worker: isFault ? { lockDuration: FAULT_LOCK, stalledInterval: '1 second', blockTimeout: '1 second' } : undefined,
  }).pipe(Layer.provideMerge(backendLayer(config.backend)));
}

function isFaultScenario(scenario: ScenarioName): boolean {
  return (FAULT_NAMES as ReadonlyArray<string>).includes(scenario);
}

function keyOf(config: Config, name: string): string {
  return `workflow-bench:${config.run}:${name}`;
}

/** A process that runs workflows until its container is stopped. */
function runHost(config: Config, host: string, skewMs: number): void {
  if (skewMs !== 0) {
    const read = Date.now.bind(Date);
    Date.now = () => read() + skewMs;
  }
  const ledger = new Bun.RedisClient(REDIS_URL);
  const isRecorded = isFaultScenario(config.scenario);
  const workflows = benchWorkflowLayer((entry) =>
    isRecorded
      ? Effect.promise(
          async (): Promise<unknown> =>
            await ledger.send('RPUSH', [
              keyOf(config, 'ledger'),
              JSON.stringify({ host, ...entry } satisfies LedgerEntry),
            ]),
        ).pipe(
          // Long enough that a fault lands in the middle of activities, not only between them.
          Effect.andThen(Effect.sleep('50 millis')),
        )
      : Effect.void,
  );
  const ready = Layer.effectDiscard(
    Effect.promise(async (): Promise<unknown> => await ledger.send('SADD', [keyOf(config, 'ready'), host])),
  );
  Layer.launch(ready.pipe(Layer.provideMerge(workflows), Layer.provide(engineLayer(config)))).pipe(
    Effect.provideService(References.MinimumLogLevel, config.isLogged ? 'Warn' : 'Error'),
    BunRuntime.runMain,
  );
}

/** The process that starts the workflows. It registers none, so it runs none. */
async function runClient(config: Config): Promise<void> {
  const ledger = new Bun.RedisClient(REDIS_URL);
  const program = Effect.gen(function* () {
    yield* Effect.promise(async () => Number(await ledger.send('SCARD', [keyOf(config, 'ready')]))).pipe(
      Effect.repeat({ schedule: Schedule.spaced('50 millis'), until: (count) => count === config.hosts }),
      Effect.timeout('30 seconds'),
    );
    // The parent gives the word once every container's packets are delayed.
    yield* Effect.promise(async () => Number(await ledger.send('EXISTS', [keyOf(config, 'go')]))).pipe(
      Effect.repeat({ schedule: Schedule.spaced('50 millis'), until: (count) => count === 1 }),
      Effect.timeout('60 seconds'),
    );
    // Warms up every host and the client.
    yield* startAll(config, 'warmup', 200, { steps: 3, sleepMs: 0, hasSignal: false });
    yield* awaitIdle(config);
    switch (config.scenario) {
      case 'load':
        return yield* measureLoad(config);
      case 'steady':
        return yield* measureSteady(config);
      case 'storm':
        return yield* measureStorm(config);
      case 'replay':
        return yield* measureReplay(config);
      default:
        return yield* checkFault(config, ledger);
    }
  });
  const result = await Effect.runPromise(
    program.pipe(
      Effect.scoped,
      Effect.provide(engineLayer(config)),
      Effect.provideService(References.MinimumLogLevel, 'Error'),
      Effect.catchCause((cause) => Effect.succeed({ isOk: false, error: String(cause) })),
    ),
  );
  process.stdout.write(`\n${RESULT_MARKER}${JSON.stringify({ ...config, ...result })}\n`);
  process.exit(0);
}

type Shape = { readonly steps: number; readonly sleepMs: number; readonly hasSignal: boolean };

function idsOf(name: string, count: number): ReadonlyArray<string> {
  return Array.from({ length: count }, (_, index) => `${name}-${index}`);
}

function startAll(config: Config, name: string, count: number, shape: Shape) {
  return Effect.forEach(
    idsOf(`${config.run}-${name}`, count),
    (id) => BenchWorkflow.execute({ id, ...shape }, { discard: true }),
    { concurrency: CLIENT_CONCURRENCY },
  );
}

/** Until the engine has no job left to do: runs and timers are removed as they finish. */
function awaitIdle(config: Config, timeout: Duration.Input = '90 seconds') {
  return Effect.flatMap(QueueBackend, (backend) => backend.getCounts(config.run)).pipe(
    Effect.repeat({
      schedule: Schedule.spaced('25 millis'),
      until: (counts) => counts.waiting + counts.delayed + counts.active === 0,
    }),
    Effect.timeout(timeout),
  );
}

/** The result of every execution, with a problem noted for each one that has none or whose steps are not all there. */
function collect(executionIds: ReadonlyArray<string>, steps: number) {
  return Effect.gen(function* () {
    const problems: Array<string> = [];
    const results = yield* Effect.forEach(
      executionIds,
      (executionId) =>
        Effect.map(BenchWorkflow.poll(executionId), (polled) => {
          const result = Option.getOrUndefined(polled);
          if (result?._tag !== 'Complete' || result.exit._tag !== 'Success') {
            problems.push(`${executionId} is ${result === undefined ? 'unfinished' : JSON.stringify(result)}`);
            return undefined;
          }
          if (result.exit.value.values.length !== steps) {
            problems.push(`${executionId} has ${result.exit.value.values.length} of ${steps} values`);
          }
          return result.exit.value;
        }),
      { concurrency: CLIENT_CONCURRENCY },
    );
    return { problems, results };
  });
}

function measured(problems: ReadonlyArray<string>, metrics: Measured['metrics']): Measured {
  return { isOk: problems.length === 0, problems: problems.slice(0, 5), metrics };
}

function measureLoad(config: Config) {
  return Effect.gen(function* () {
    const started = performance.now();
    const ids = yield* startAll(config, 'load', config.executions, { steps: 3, sleepMs: 0, hasSignal: false });
    const startMs = performance.now() - started;
    yield* awaitIdle(config);
    const totalMs = performance.now() - started;
    const { problems } = yield* collect(ids, 3);
    return measured(problems, {
      startedPerSecond: perSecond(ids.length, startMs),
      completedPerSecond: perSecond(ids.length, totalMs),
      totalMs: Math.round(totalMs),
    });
  });
}

function measureSteady(config: Config) {
  return Effect.gen(function* () {
    const interval = 1_000 / config.rate;
    const latencies: Array<number> = [];
    const problems: Array<string> = [];
    const started = performance.now();
    yield* Effect.forEach(
      idsOf(`${config.run}-steady`, config.rate * config.seconds),
      (id, index) =>
        Effect.gen(function* () {
          yield* Effect.sleep(Duration.millis(Math.max(0, started + index * interval - performance.now())));
          const called = performance.now();
          const { values } = yield* BenchWorkflow.execute({ id, steps: 3, sleepMs: 0, hasSignal: false });
          latencies.push(performance.now() - called);
          if (values.length !== 3) {
            problems.push(`${id} has ${values.length} of 3 values`);
          }
        }),
      { concurrency: 'unbounded', discard: true },
    );
    return measured(problems, {
      executeMs: summarize(latencies),
      // The engine looks again every 5 s in case it missed an event; a latency near that means it did.
      missedEvents: latencies.filter((ms) => ms > 4_500).length,
    });
  });
}

function measureStorm(config: Config) {
  return Effect.gen(function* () {
    // Every sleep has the same length, so to end together they must start together: each is cut to what is left.
    const dueAt = Date.now() + 12_000;
    const ids = yield* Effect.forEach(
      idsOf(`${config.run}-storm`, config.executions),
      (id) =>
        Effect.suspend(() =>
          BenchWorkflow.execute({ id, steps: 1, sleepMs: dueAt - Date.now(), hasSignal: false }, { discard: true }),
        ),
      { concurrency: CLIENT_CONCURRENCY },
    );
    const startedInMs = Date.now() - (dueAt - 12_000);
    if (Date.now() > dueAt) {
      return measured([`starting took ${startedInMs} ms, longer than the sleep`], {});
    }
    yield* awaitIdle(config);
    const { problems, results } = yield* collect(ids, 1);
    const finished = results.flatMap((result) => (result === undefined ? [] : [result.finishedAt - dueAt]));
    return measured(problems, {
      // The sleep starts when its run reaches it, a little after `dueAt - sleepMs`: that delay is part of this.
      lateMs: summarize(finished),
      wokenPerSecond: perSecond(ids.length, Math.max(...finished)),
    });
  });
}

function measureReplay(config: Config) {
  return Effect.gen(function* () {
    const metrics: Record<string, number> = {};
    const problems: Array<string> = [];
    for (const steps of REPLAY_STEPS) {
      const id = `${config.run}-replay-${steps}`;
      const started = performance.now();
      const executionId = yield* BenchWorkflow.execute({ id, steps, sleepMs: 0, hasSignal: true }, { discard: true });
      yield* BenchWorkflow.poll(executionId).pipe(
        Effect.repeat({ schedule: Schedule.spaced('5 millis'), until: Option.isSome }),
      );
      metrics[`first run, ${steps} activities (ms)`] = Math.round(performance.now() - started);
      const token = DurableDeferred.tokenFromExecutionId(Signal, { workflow: BenchWorkflow, executionId });
      const woken = performance.now();
      yield* DurableDeferred.succeed(Signal, { token, value: 1 });
      const { values } = yield* BenchWorkflow.execute({ id, steps, sleepMs: 0, hasSignal: true });
      metrics[`replay, ${steps} activities (ms)`] = Math.round(performance.now() - woken);
      if (values.length !== steps) {
        problems.push(`${id} has ${values.length} of ${steps} values`);
      }
    }
    return measured(problems, metrics);
  });
}

/** Starts the work, tells the parent to break a host, and checks what is left once everything has finished. */
function checkFault(config: Config, ledger: Bun.RedisClient) {
  return Effect.gen(function* () {
    const isStarted = yield* Deferred.make<void>();
    const started = performance.now();
    // Starts are spread over the fault, so hosts are lost at every stage of an execution.
    const starting = yield* Effect.forEach(
      idsOf(`${config.run}-fault`, config.executions),
      (id, index) =>
        Effect.gen(function* () {
          yield* Effect.sleep(Duration.millis((index / config.executions) * FAULT_SPREAD_MS));
          if (index === Math.floor(config.executions / 8)) {
            process.stdout.write(`${STARTED_MARKER}\n`);
            yield* Deferred.succeed(isStarted, undefined);
          }
          return yield* BenchWorkflow.execute({ id, steps: 3, sleepMs: 1_000, hasSignal: false }, { discard: true });
        }),
      { concurrency: 'unbounded' },
    ).pipe(Effect.forkScoped);
    yield* Deferred.await(isStarted);
    const ids = yield* Fiber.join(starting);
    yield* awaitIdle(config, '60 seconds');
    const totalMs = performance.now() - started;
    // A host that comes back late gets the time to do damage before the check.
    yield* Effect.sleep('5 seconds');
    const { problems, results } = yield* collect(ids, 3);

    const entries = yield* Effect.promise(async () => {
      const lines = (await ledger.send('LRANGE', [keyOf(config, 'ledger'), '0', '-1'])) as Array<string>;
      return lines.map((line) => JSON.parse(line) as LedgerEntry);
    });
    const valuesById = new Map(
      idsOf(`${config.run}-fault`, config.executions).map((id, index) => [id, results[index]?.values.join(',')]),
    );
    const calls = new Map<string, number>();
    for (const { activity, id, value } of entries) {
      if (!valuesById.has(id)) {
        continue;
      }
      calls.set(`${id}/${activity}`, (calls.get(`${id}/${activity}`) ?? 0) + 1);
      // Whichever host ran it, a later step must have been given the values the execution ended with.
      if (activity === 'last' && value !== valuesById.get(id)) {
        problems.push(`${id}: the last step saw ${value}, the result has ${valuesById.get(id)}`);
      }
    }
    // The broken host is the first. It must have been at work, and for a freeze or a split it works again afterwards.
    const byBroken = entries.map((entry) => entry.host.endsWith('-host-0'));
    const missing = config.executions * 4 - calls.size;
    if (missing > 0) {
      problems.push(`${missing} activities never ran`);
    }
    return measured(problems, {
      executions: ids.length,
      totalMs: Math.round(totalMs),
      activities: calls.size,
      // Allowed (activities are at-least-once): how much of the work a lost host makes others repeat.
      activitiesRepeated: [...calls.values()].filter((count) => count > 1).length,
      activitiesOnBrokenHost: byBroken.filter(Boolean).length,
      activitiesOnOthersSinceItsLast: byBroken.length - 1 - byBroken.lastIndexOf(true),
    });
  });
}

function summarize(values: ReadonlyArray<number>): Summary {
  const sorted = [...values].sort((a, b) => a - b);
  const at = (quantile: number) => Math.round(sorted[Math.max(0, Math.ceil(quantile * sorted.length) - 1)] ?? 0);
  return { count: sorted.length, p50: at(0.5), p99: at(0.99), max: at(1) };
}

function perSecond(count: number, ms: number): number {
  return ms > 0 ? Math.round((count / ms) * 1_000) : 0;
}

// --- on this machine: containers, faults and the report ------------------------------------------------------------

async function docker(...args: ReadonlyArray<string>): Promise<string> {
  const child = Bun.spawn({ cmd: ['docker', ...args], stdout: 'pipe', stderr: 'pipe' });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (exitCode !== 0) {
    throw new Error(`docker ${args[0]} failed: ${stderr.trim()}`);
  }
  return stdout.trim();
}

function containerArgs(config: Config, name: string, cpus: number, role: ReadonlyArray<string>): Array<string> {
  return [
    ...['run', '--detach', '--name', name, '--hostname', name, '--network', config.run, '--cpus', String(cpus)],
    ...['--volume', `${ROOT}:/app:ro`, '--workdir', `/app/${PACKAGE}`, IMAGE],
    ...['bun', 'bench/workflow.bench.ts', '--config', JSON.stringify(config), ...role],
  ];
}

/** Delays what a container sends, from a helper that shares its network. */
async function delayPackets(name: string, ms: number): Promise<void> {
  const command = `apk add -q iproute2-tc && tc qdisc add dev eth0 root netem delay ${ms}ms`;
  await docker(
    ...['run', '--rm', '--network', `container:${name}`, '--cap-add', 'NET_ADMIN', 'alpine:3', 'sh', '-c', command],
  );
}

async function breakHost({ run, scenario }: Config, name: string): Promise<void> {
  // Several times the lock and the sweep, so its work has been taken over when it comes back.
  const awayMs = Duration.toMillis(FAULT_LOCK) * 3;
  switch (scenario) {
    case 'crash':
      await docker('kill', name);
      return;
    case 'freeze':
      await docker('pause', name);
      await Bun.sleep(awayMs);
      await docker('unpause', name);
      return;
    case 'split':
      await docker('network', 'disconnect', run, name);
      await Bun.sleep(awayMs);
      await docker('network', 'connect', run, name);
      return;
  }
}

/** Starts the stores of a run. Redis is always there: the hosts report to it, and write the ledger to it. */
async function startStores({ backend, run }: Config): Promise<void> {
  await docker('network', 'create', run);
  const start = ['run', '--detach', '--network', run];
  await docker(...start, '--name', `${run}-redis`, '--network-alias', 'redis', 'redis:7-alpine');
  await waitFor(`${run}-redis`, 'redis-cli', 'ping');
  if (backend === 'postgres') {
    await docker(
      ...[...start, '--name', `${run}-postgres`, '--network-alias', 'postgres'],
      ...['--env', 'POSTGRES_PASSWORD=postgres', 'postgres:17-alpine'],
    );
    // Over TCP: the server that the image runs its setup on listens on a socket only.
    await waitFor(`${run}-postgres`, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres');
  }
}

async function waitFor(container: string, ...command: ReadonlyArray<string>): Promise<void> {
  for (let attempt = 0; ; attempt++) {
    try {
      await docker('exec', container, ...command);
      return;
    } catch (error) {
      if (attempt === 100) {
        throw error;
      }
      await Bun.sleep(100);
    }
  }
}

async function runScenario(config: Config): Promise<RunResult> {
  const client = `${config.run}-client`;
  const hosts = Array.from({ length: config.hosts }, (_, index) => `${config.run}-host-${index}`);
  const isFault = isFaultScenario(config.scenario);
  try {
    await startStores(config);
    await Promise.all(
      hosts.map(async (host, index) => {
        const skewMs = isFault && index === 1 ? SKEW_MS : 0;
        await docker(...containerArgs(config, host, 1, ['--role', 'host', '--host', host, '--skew', String(skewMs)]));
      }),
    );
    await docker(...containerArgs(config, client, 2, ['--role', 'client']));
    if (config.netemMs > 0) {
      await Promise.all([client, ...hosts].map(async (name) => await delayPackets(name, config.netemMs)));
    }
    await docker('exec', `${config.run}-redis`, 'redis-cli', 'SET', keyOf(config, 'go'), '1');
    let broken: Promise<void> | undefined;
    const logs = Bun.spawn({ cmd: ['docker', 'logs', '--follow', client], stdout: 'pipe', stderr: 'pipe' });
    const timer = setTimeout(() => logs.kill(), 150_000);
    const decoder = new TextDecoder();
    let output = '';
    for await (const chunk of logs.stdout) {
      output += decoder.decode(chunk, { stream: true });
      if (isFault && broken === undefined && output.includes(STARTED_MARKER)) {
        broken = breakHost(config, hosts[0] ?? '');
      }
    }
    clearTimeout(timer);
    await broken;
    const line = output.split('\n').find((text) => text.startsWith(RESULT_MARKER));
    if (line !== undefined) {
      return JSON.parse(line.slice(RESULT_MARKER.length)) as RunResult;
    }
    const tail = `${output}\n${await new Response(logs.stderr).text()}`.trim().split('\n').slice(-15).join('\n');
    return { ...config, isOk: false, error: `the client ended without a result:\n${tail}` };
  } catch (error) {
    return { ...config, isOk: false, error: String(error) };
  } finally {
    if (config.isLogged) {
      const lines = await Promise.all(hosts.map(async (host) => await docker('logs', host).catch(String)));
      Fs.writeFileSync(Path.join(Os.tmpdir(), `${config.run}.log`), lines.join('\n--- next host\n'));
      console.log(`Host logs: ${Path.join(Os.tmpdir(), `${config.run}.log`)}`);
    }
    for (const name of [client, ...hosts, `${config.run}-redis`, `${config.run}-postgres`]) {
      await docker('rm', '--force', '--volumes', name).catch(() => undefined);
    }
    await docker('network', 'rm', config.run).catch(() => undefined);
  }
}

function pick<T extends string>(value: string | undefined, all: ReadonlyArray<T>, flag: string): ReadonlyArray<T> {
  const picked = value?.split(',') ?? all;
  const unknown = picked.filter((item) => !(all as ReadonlyArray<string>).includes(item));
  if (unknown.length > 0) {
    throw new Error(`--${flag}: unknown ${unknown.join(', ')}; expected some of ${all.join(', ')}`);
  }
  return picked as ReadonlyArray<T>;
}

function toMarkdown(results: ReadonlyArray<RunResult>): string {
  const rows = results.map((result) => {
    const outcome =
      'error' in result
        ? result.error.replaceAll('\n', ' ')
        : Object.entries(result.metrics)
            .map(([name, value]) =>
              typeof value === 'number'
                ? `${name} ${value}`
                : `${name} p50 ${value.p50}, p99 ${value.p99}, max ${value.max}`,
            )
            .concat('problems' in result ? result.problems : [])
            .join('; ');
    const cells = [result.scenario, result.backend, result.hosts, result.netemMs, result.isOk ? 'yes' : '**NO**'];
    return `| ${[...cells, outcome].join(' | ')} |`;
  });
  return [
    '# Workflow engine across hosts',
    '',
    `${new Date().toISOString()}, Bun ${Bun.version}, ${Os.cpus()[0]?.model ?? 'unknown CPU'}; one CPU per host.`,
    '',
    '| Scenario | Backend | Hosts | Packet delay (ms) | OK | Measured |',
    '| --- | --- | --- | --- | --- | --- |',
    ...rows,
    '',
  ].join('\n');
}

async function main(): Promise<void> {
  const { values } = Util.parseArgs({
    options: {
      config: { type: 'string' },
      role: { type: 'string' },
      host: { type: 'string' },
      skew: { type: 'string' },
      backend: { type: 'string' },
      scenario: { type: 'string' },
      hosts: { type: 'string', default: '1,2,4' },
      executions: { type: 'string', default: '3000' },
      rate: { type: 'string', default: '100' },
      seconds: { type: 'string', default: '10' },
      netem: { type: 'string', default: '0' },
      concurrency: { type: 'string', default: '100' },
      log: { type: 'boolean', default: false },
    },
  });
  if (values.config !== undefined) {
    const config = JSON.parse(values.config) as Config;
    if (values.role === 'host') {
      return runHost(config, values.host ?? 'host', Number(values.skew ?? 0));
    }
    return await runClient(config);
  }

  const results: Array<RunResult> = [];
  for (const scenario of pick(values.scenario, SCENARIO_NAMES, 'scenario')) {
    for (const backend of pick(values.backend, BACKEND_NAMES, 'backend')) {
      const isFault = isFaultScenario(scenario);
      // How far it scales is the point of `load` and `storm`. The others need one size: three hosts for a fault.
      const sizes = scenario === 'load' || scenario === 'storm' ? values.hosts.split(',').map(Number) : [3];
      for (const hosts of sizes) {
        const result = await runScenario({
          backend,
          scenario,
          hosts,
          executions: isFault ? 1_000 : Number(values.executions),
          rate: Number(values.rate),
          seconds: Number(values.seconds),
          netemMs: Number(values.netem),
          concurrency: Number(values.concurrency),
          isLogged: values.log,
          run: `eqbench-${crypto.randomUUID().slice(0, 8)}`,
        });
        results.push(result);
        console.log(toMarkdown([result]).split('\n').at(-2));
      }
    }
  }
  const stamp = new Date().toISOString().slice(0, 19).replaceAll(':', '-');
  const base = Path.join(import.meta.dirname, 'result', `workflow-${stamp}`);
  Fs.writeFileSync(`${base}.json`, `${JSON.stringify(results, null, 2)}\n`);
  Fs.writeFileSync(`${base}.md`, toMarkdown(results));
  console.log(`\nWrote ${Path.relative(process.cwd(), base)}.{json,md}`);
  process.exit(results.every((result) => result.isOk) ? 0 : 1);
}

await main();
