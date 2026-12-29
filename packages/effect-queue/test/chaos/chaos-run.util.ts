/** Starts the processes of a chaos run, does to them what the seed says, and hands on what is left for the check. */
import { BunRedis } from '@effect/platform-bun';
import { PgClient } from '@effect/sql-pg';
import { Data, Effect, Layer, Redacted, Schedule, Stream } from 'effect';
import type { Scope } from 'effect';
import { execFile, spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { promisify } from 'node:util';
import * as PostgresBackend from '../../src/backend/postgres.backend.ts';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import * as RedisBackend from '../../src/backend/redis.backend.ts';
import type { QueueEvent } from '../../src/job/job.type.ts';
import * as JobScheduler from '../../src/scheduler/job.scheduler.ts';
import { cutProxy } from '../support/cut-proxy.util.ts';
import { silentProxy } from '../support/silent-proxy.util.ts';
import { checkRun } from './chaos-check.util.ts';
import type { ChaosReport } from './chaos-check.util.ts';
import {
  chaosQueues,
  FIRST_LANE_LIMITS,
  LANE_CONCURRENCY,
  LANES,
  LIMITED_CONCURRENCY,
  LIMITED_RATE,
  seeded,
} from './chaos.fixture.ts';
import type { ChaosConfig, ChaosStore } from './chaos.fixture.ts';

export type ChaosRuntime = 'bun' | 'node';

export type ChaosOptions = {
  readonly seed: number;
  readonly store: ChaosStore;
  readonly url: string;
  /** Which one each process runs on, in turn. */
  readonly runtimes: ReadonlyArray<ChaosRuntime>;
  readonly processes: number;
  /** How long there are new jobs and faults. */
  readonly seconds: number;
  /** The Docker container of the store, if it may be killed and started again. */
  readonly container?: string | undefined;
  /** Where the journals and logs go, below the package. */
  readonly directory: string;
  readonly log: (line: string) => void;
};

export class ChaosError extends Data.TaggedError('ChaosError')<{ readonly message: string }> {}

/** How long the jobs that are left may take once everything works again. */
const DRAIN = '60 seconds';

/** What `RedisEndpoint` takes at most to notice that its connection is dead, and some time to connect. */
const ENDPOINT_NOTICES_MS = 45_000;

/** After how long the operating system gives up the silent connections of a process that is to stop. In life it is minutes. */
const SILENCE = '10 seconds';

/** The first `node` that is one: `bun run --bun` puts Bun itself before it, by that name. */
const NODE = (process.env['PATH'] ?? '')
  .split(path.delimiter)
  .filter((directory) => !directory.includes('bun-node'))
  .map((directory) => path.join(directory, 'node'))
  .find((file) => fs.existsSync(file));

/** Node has no enums and no path to the sources, so what the processes run is built first. */
export const buildChaos = (directory: string) =>
  Effect.promise(
    async () =>
      await Bun.build({
        entrypoints: ['chaos-process.entry.ts', 'chaos-box.entry.ts'].map((name) =>
          path.join(import.meta.dirname, name),
        ),
        outdir: directory,
        target: 'node',
        external: ['effect', '@effect/*'],
      }),
  );

export function chaosBackend(store: ChaosStore, url: string): Layer.Layer<QueueBackend, unknown> {
  return store === 'redis'
    ? RedisBackend.layer().pipe(Layer.provide(BunRedis.layer({ url })))
    : PostgresBackend.layer().pipe(Layer.provide(PgClient.layer({ url: Redacted.make(url) })));
}

export function runChaos(options: ChaosOptions): Effect.Effect<ChaosReport, unknown, Scope.Scope | QueueBackend> {
  const { directory, log, seconds, seed } = options;
  const run = `chaos-${options.store}-${seed}-${Date.now().toString(36)}`;
  const queues = chaosQueues(run);
  const random = seeded(seed);
  // On Postgres a crash empties the table of events, and most of the check goes by those.
  const isCrashing = options.store === 'redis' || random() < 0.3;
  const between = (from: number, to: number) => from + Math.floor(random() * (to - from + 1));
  const journals = path.join(directory, run);
  fs.mkdirSync(journals, { recursive: true });
  const began = Date.now();
  const until = began + seconds * 1_000;
  const say = (line: string) => {
    log(`${((Date.now() - began) / 1_000).toFixed(1).padStart(5)} ${line}`);
  };

  return Effect.gen(function* () {
    yield* queues.limited.setLimits({ concurrency: LIMITED_CONCURRENCY, rate: LIMITED_RATE });
    yield* queues.lane.setLimits({ perLane: { concurrency: LANE_CONCURRENCY } });
    yield* queues.lane.setLimits(FIRST_LANE_LIMITS, { lane: LANES[0] });
    const payload = { kind: 'work', millis: 10, times: 1, children: [] } as const;
    yield* JobScheduler.upsert(queues.tick, { id: 'half', every: 500, payload: { ...payload, label: 'half' } });
    yield* JobScheduler.upsert(queues.tick, {
      id: 'cron',
      cron: '* * * * * *',
      payload: { ...payload, label: 'cron' },
    });

    const events = new Map<string, Array<QueueEvent>>();
    for (const queue of Object.values(queues)) {
      const own: Array<QueueEvent> = [];
      events.set(queue.name, own);
      yield* Effect.forkScoped(
        Stream.runForEach(queue.events({ after: '0-0' }), (event) => Effect.sync(() => own.push(event))),
      );
    }

    const store = yield* silentProxy(options.url);
    let started = 0;
    const exits: Array<{ readonly process: number; readonly tookMs: number; readonly how: string }> = [];

    const start = (isDraining: boolean) =>
      Effect.gen(function* () {
        const number = ++started;
        const proxy = yield* cutProxy(store.url);
        const runtime = options.runtimes[number % options.runtimes.length] ?? 'bun';
        const config: ChaosConfig = {
          run,
          seed,
          process: number,
          store: options.store,
          url: proxy.url,
          journal: path.join(journals, `${number}.journal`),
          until,
          shiftMs: random() < 0.4 ? between(-3_600_000, 3_600_000) : 0,
          shiftForMs: between(5_000, 60_000),
          sandbox: random() < 0.5 ? 'thread' : 'process',
          hasEndpoint: options.store === 'redis' && number % 2 === 0,
          isDraining,
        };
        return yield* Effect.acquireRelease(
          Effect.sync(() => {
            const output = fs.openSync(path.join(journals, `${number}.log`), 'w');
            const child = spawn(
              runtime === 'bun' ? process.execPath : (NODE ?? 'node'),
              [path.join(directory, 'chaos-process.entry.js'), run],
              // In a group of its own, with its sandboxes.
              {
                env: { ...process.env, CHAOS: JSON.stringify(config) },
                detached: true,
                stdio: ['ignore', output, output],
              },
            );
            fs.closeSync(output);
            const exited = new Promise<string>((resolve) => {
              child.on('exit', (code, signal) => {
                state.isGone = true;
                resolve(signal ?? String(code));
              });
            });
            const signal = (name: NodeJS.Signals, target: 'process' | 'group' = 'process') => {
              if (child.pid !== undefined && !(state.isGone && target === 'process')) {
                try {
                  process.kill(target === 'group' ? -child.pid : child.pid, name);
                } catch {
                  // Gone already.
                }
              }
            };
            const state = { isGone: false, isBusy: false };
            return {
              number,
              runtime,
              proxy,
              hasEndpoint: config.hasEndpoint,
              signal,
              state,
              exited: Effect.promise(async () => await exited),
            };
          }),
          ({ signal }) =>
            Effect.sync(() => {
              signal('SIGCONT', 'group');
              signal('SIGKILL', 'group');
            }),
        );
      });
    type Process = Effect.Success<ReturnType<typeof start>>;

    let running: Array<Process> = [];
    /** Processes with connections that went silent and that nobody closes. */
    const silenced = new Set<number>();
    for (let i = 0; i < options.processes; i++) {
      running.push(yield* start(false));
    }

    /** Asks a process to stop, and takes the time. */
    const stop = (target: Process) =>
      Effect.gen(function* () {
        const asked = Date.now();
        target.signal('SIGTERM');
        // `PgClient` waits for a COMMIT for as long as the connection is there, also on one that has gone silent.
        const giveUp = Effect.sync(() => {
          target.proxy.cut();
          target.proxy.restore();
        });
        yield* Effect.forkScoped(Effect.delay(giveUp, SILENCE));
        const how = yield* Effect.timeoutOrElse(target.exited, {
          duration: '25 seconds',
          orElse: () => Effect.succeed('did not stop'),
        });
        target.signal('SIGKILL', 'group');
        exits.push({ process: target.number, tookMs: Date.now() - asked, how });
      });
    const replace = (target: Process) =>
      Effect.gen(function* () {
        running = running.filter((other) => other !== target);
        yield* Effect.sleep(between(0, 1_500));
        running.push(yield* start(false));
      });

    const faults: ReadonlyArray<
      readonly [weight: number, name: string, act: (target: Process) => Effect.Effect<unknown, unknown, Scope.Scope>]
    > = [
      [
        4,
        'kill',
        (target) =>
          Effect.gen(function* () {
            // Now and then only the process itself: its sandboxes have to notice.
            target.signal('SIGKILL', random() < 0.5 ? 'group' : 'process');
            yield* replace(target);
          }),
      ],
      [
        3,
        'freeze process',
        (target) =>
          Effect.gen(function* () {
            // The lock lasts 2 seconds.
            target.signal('SIGSTOP');
            yield* Effect.sleep(between(1_000, 5_000));
            target.signal('SIGCONT');
          }),
      ],
      [3, 'terminate', (target) => Effect.all([stop(target), replace(target)], { concurrency: 2 })],
      [
        3,
        'cut connections',
        ({ proxy }) =>
          Effect.gen(function* () {
            proxy.cut();
            yield* Effect.sleep(random() < 0.5 ? 0 : between(100, 4_000));
            proxy.restore();
          }),
      ],
      [
        2,
        'freeze connections',
        ({ hasEndpoint, number, proxy }) =>
          Effect.gen(function* () {
            proxy.freeze(random() < 0.5 ? 'all' : 'last');
            const quietMs = between(8_000, 20_000);
            // An ordinary Redis client notices when the operating system does, and an endpoint within 40 seconds.
            if (options.store === 'redis' && !(hasEndpoint && until - Date.now() > ENDPOINT_NOTICES_MS)) {
              yield* Effect.sleep(Math.min(quietMs, Math.max(0, until - Date.now())));
              proxy.cut();
              proxy.restore();
            } else if (options.store === 'postgres') {
              silenced.add(number);
            }
          }),
      ],
      [
        1,
        'freeze store',
        () =>
          Effect.gen(function* () {
            store.silence();
            yield* Effect.sleep(between(500, 4_000));
            store.restore();
          }),
      ],
      ...(options.container === undefined
        ? []
        : [
            [
              2,
              isCrashing ? 'kill store' : 'restart store',
              () => restartStore(options.container ?? '', isCrashing),
            ] as const,
          ]),
    ];
    const total = faults.reduce((sum, [weight]) => sum + weight, 0);

    // The first ones get some work done.
    yield* Effect.sleep(2_000);
    while (Date.now() < until) {
      let left = random() * total;
      const [, name, act] =
        faults.find(([weight]) => {
          left -= weight;
          return left < 0;
        }) ?? [];
      const free = running.filter(({ state }) => !state.isBusy);
      const target = free[between(0, free.length - 1)];
      if (target !== undefined && act !== undefined) {
        say(`${name} ${target.number} (${target.runtime})`);
        target.state.isBusy = true;
        yield* Effect.forkScoped(
          Effect.ensuring(
            act(target),
            Effect.sync(() => {
              target.state.isBusy = false;
            }),
          ),
        );
      }
      yield* Effect.sleep(between(200, 2_500));
    }

    // Every fault has ended by then.
    yield* Effect.sleep(7_000);
    say('no more faults');
    const extra = yield* start(true);
    yield* Effect.forEach(Object.values(queues), (queue) => queue.resume(), { discard: true });
    yield* Effect.forEach(LANES, (lane) => queues.lane.resume({ lane }), { discard: true });
    // The schedules go on for as long as there is a worker, so what they add last is not waited for.
    yield* JobScheduler.remove(queues.tick, 'half');
    yield* JobScheduler.remove(queues.tick, 'cron');
    const unfinished = Effect.map(
      Effect.forEach(Object.values(queues), (queue) => queue.getCounts()),
      (all) =>
        all.reduce(
          (sum, counts) => sum + counts.waiting + counts.delayed + counts.active + counts['waiting-children'],
          0,
        ),
    );
    const drained = yield* Effect.timeoutOrElse(
      Effect.repeat(unfinished, { until: (count) => count === 0, schedule: Schedule.spaced(250) }),
      { duration: DRAIN, orElse: () => unfinished },
    );
    say(`drained, ${drained} jobs left`);
    // Whoever still waits for a result gets it now. Those of jobs that never came to be give up after 40 seconds.
    yield* Effect.sleep(3_000);
    // Not those whose own calls can hang in `PgClient`, which waits for a COMMIT on a silent connection whatever the timeout.
    const survivors = running
      .filter(({ number, state }) => !state.isGone && !silenced.has(number))
      .map(({ number }) => number);
    yield* Effect.forEach([...running, extra], stop, { concurrency: 'unbounded', discard: true });
    say('stopped');
    // What the last events are read in.
    yield* Effect.sleep(1_000);
    const report = yield* checkRun({
      ...options,
      run,
      queues,
      events,
      journals,
      exits,
      survivors,
      until,
      hasLostEvents: options.store === 'postgres' && isCrashing && options.container !== undefined,
    });
    if (report.violations.length > 0) {
      for (const line of readPhases(journals, began)) {
        log(line);
      }
    }
    return report;
  });
}

/** When each process came up, was asked to stop and had stopped, by the seconds of the run. */
function readPhases(journals: string, began: number): ReadonlyArray<string> {
  return fs
    .readdirSync(journals)
    .filter((name) => name.endsWith('.journal'))
    .flatMap((name) => fs.readFileSync(path.join(journals, name), 'utf8').split('\n'))
    .filter((line) => line.includes('"type":"phase"'))
    .map((line) => {
      const { at, by, name } = JSON.parse(line) as { readonly at: number; readonly by: number; readonly name: string };
      return `${((at - began) / 1_000).toFixed(1).padStart(5)} process ${by} is ${name}`;
    });
}

/** Stops the store, or kills it without a chance to write anything down, and starts it again. */
function restartStore(container: string, isCrashing: boolean) {
  const docker = (...args: ReadonlyArray<string>) =>
    Effect.promise(async () => await promisify(execFile)('docker', [...args]));
  return isCrashing
    ? Effect.andThen(docker('kill', container), docker('start', container))
    : docker('restart', container);
}
