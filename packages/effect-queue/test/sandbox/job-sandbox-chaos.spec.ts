import { afterAll, beforeAll, describe, expect, it } from '@effect/vitest';
import { Effect, Layer, Option } from 'effect';
import type { Scope } from 'effect';
import { execFile, spawn } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { promisify } from 'node:util';
import type { QueueBackend } from '../../src/backend/queue-backend.service.ts';
import { AttemptOutcome } from '../../src/job/job-history.type.ts';
import { JobState } from '../../src/job/job.type.ts';
import { chaosQueue } from '../fixture/chaos-sandbox.fixture.ts';
import type { ChaosEnvironment, ChaosPlatform } from '../fixture/chaos-sandbox.fixture.ts';
import { runTest, uniqueQueueName } from '../support/effect-test.util.ts';
import { eventually } from '../support/job-test.util.ts';
import { REDIS_BACKENDS, REDIS_URL } from '../support/redis.util.ts';

/** Under the package, so that the libraries, which are not bundled, are found. */
const BUILD = path.join(import.meta.dirname, '../../.cache', `sandbox-chaos-${crypto.randomUUID()}`);

/** The first `node` that is one: `bun run --bun` puts Bun itself before it, by that name. */
const NODE = (process.env['PATH'] ?? '')
  .split(path.delimiter)
  .filter((directory) => !directory.includes('bun-node'))
  .map((directory) => path.join(directory, 'node'))
  .find((file) => fs.existsSync(file));

/** What `runMain` exits with when a signal has ended the program. */
const INTERRUPTED = 130;

const PLATFORMS: ReadonlyArray<readonly [runtime: 'bun' | 'node', platform: ChaosPlatform]> = [
  ['bun', 'web-worker'],
  ['bun', 'thread'],
  ['bun', 'process'],
  ['node', 'thread'],
  ['node', 'process'],
];

/** The processes that have the ledger's path in their command line, other than the worker itself. */
const listSandboxes = (ledger: string) =>
  Effect.map(
    Effect.promise(async () => await promisify(execFile)('ps', ['-axo', 'pid=,command='])),
    ({ stdout }) => stdout.split('\n').filter((line) => line.includes(ledger)),
  );

type Line = readonly [id: string, run: number, what: string, pid: number, threadId: number];

function readLedger(ledger: string): ReadonlyArray<Line> {
  return fs
    .readFileSync(ledger, 'utf8')
    .split('\n')
    .filter((line) => line !== '')
    .map((line) => JSON.parse(line) as Line);
}

/** The runs of each job that wrote something, in order. Fails if a run wrote after a later one had begun. */
function runsOf(lines: ReadonlyArray<Line>): Map<string, Array<{ readonly run: number; last: string }>> {
  const runs = new Map<string, Array<{ readonly run: number; last: string }>>();
  for (const [id, run, what] of lines) {
    const own = runs.get(id) ?? [];
    runs.set(id, own);
    const last = own.at(-1);
    if (last?.run === run) {
      expect(what, `run ${run} of ${id} began twice`).not.toBe('start');
      last.last = what;
    } else {
      expect(what, `run ${run} of ${id} goes on after run ${last?.run} has begun`).toBe('start');
      expect(run).toBeGreaterThan(last?.run ?? 0);
      own.push({ run, last: what });
    }
  }
  return runs;
}

beforeAll(async () => {
  // Node has no enums, and the tests run on Bun.
  const built = await Bun.build({
    entrypoints: ['chaos-worker.entry.ts', 'chaos-sandbox.entry.ts'].map((name) =>
      path.join(import.meta.dirname, '../fixture', name),
    ),
    outdir: BUILD,
    target: 'node',
    external: ['effect', '@effect/*'],
  });
  expect(built.success).toBe(true);
  expect(NODE, 'a Node on the PATH').toBeDefined();
});

afterAll(() => {
  fs.rmSync(BUILD, { recursive: true, force: true });
});

for (const [runtime, platform] of PLATFORMS) {
  describe(`a sandboxed worker on ${runtime} (${platform})`, () => {
    type Chaos = {
      readonly queue: ReturnType<typeof chaosQueue>;
      readonly ledger: string;
      /** Starts a process with a worker. It is killed with the scope, and what is left of it. */
      readonly startWorker: (options?: { readonly killMs?: number }) => Effect.Effect<Worker, never, Scope.Scope>;
    };
    type Worker = {
      readonly signal: (signal: NodeJS.Signals, target?: 'process' | 'group') => Effect.Effect<void>;
      readonly awaitExit: Effect.Effect<number | string | null>;
      readonly output: () => string;
    };

    function test(title: string, body: (chaos: Chaos) => Effect.Effect<void, unknown, QueueBackend | Scope.Scope>) {
      it.live(
        title,
        () => {
          const queue = chaosQueue(uniqueQueueName('chaos'));
          const ledger = path.join(BUILD, `${queue.name}.ledger`);
          fs.writeFileSync(ledger, '');
          const env = (killMs: number): ChaosEnvironment => ({
            CHAOS_QUEUE: queue.name,
            CHAOS_LEDGER: ledger,
            CHAOS_PLATFORM: platform,
            CHAOS_KILL_MS: String(killMs),
          });
          const startWorker: Chaos['startWorker'] = ({ killMs = 0 } = {}) =>
            Effect.acquireRelease(
              Effect.sync(() => {
                const child = spawn(
                  runtime === 'bun' ? process.execPath : (NODE ?? ''),
                  [path.join(BUILD, 'chaos-worker.entry.js')],
                  // In a process group of its own, as the shell starts one.
                  { env: { ...process.env, REDIS_URL, ...env(killMs) }, detached: true },
                );
                let output = '';
                for (const stream of [child.stdout, child.stderr]) {
                  stream.setEncoding('utf8').on('data', (chunk: string) => {
                    output += chunk;
                  });
                }
                const exited = new Promise<number | string | null>((resolve) => {
                  child.on('exit', (code, signal) => {
                    resolve(signal ?? code);
                  });
                });
                const worker: Worker = {
                  output: () => output,
                  awaitExit: Effect.promise(async () => await exited),
                  signal: (signal, target = 'process') =>
                    Effect.sync(() => {
                      if (child.pid === undefined) {
                        return;
                      }
                      try {
                        process.kill(target === 'group' ? -child.pid : child.pid, signal);
                      } catch {
                        // Gone already.
                      }
                    }),
                };
                return worker;
              }),
              ({ signal }) => signal('SIGKILL', 'group'),
            );
          return runTest(REDIS_BACKENDS['BunRedis'] ?? Layer.empty, body({ queue, ledger, startWorker }));
        },
        170_000,
      );
    }

    test('loses no job and runs none twice at a time while its threads are killed at random', (chaos) =>
      Effect.gen(function* () {
        const { ledger, queue, startWorker } = chaos;
        const jobs = yield* queue.dispatchMany(
          Array.from({ length: 150 }, (_, i) => ({
            payload: { kind: i % 5 === 0 ? 'spin' : 'work', millis: Math.random() * 120 },
          })),
        );
        const worker = yield* startWorker({ killMs: runtime === 'node' ? 800 : 400 });
        yield* eventually(
          queue.getCounts(),
          ({ completed, failed }) => completed + failed === jobs.length,
          '150 seconds',
        );
        yield* worker.signal('SIGTERM');
        expect(yield* worker.awaitExit).toBe(INTERRUPTED);
        expect(yield* listSandboxes(ledger)).toEqual([]);

        const runs = runsOf(readLedger(ledger));
        let crashes = 0;
        for (const { id } of jobs) {
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job.state).toBe(JobState.COMPLETED);
          const attempts = yield* queue.getAttempts(id);
          // Each run that began was the store's, the last of them completed the job, and nothing ran after that.
          expect(runs.get(id)?.at(-1)).toEqual({ run: job.attemptsStarted, last: 'end' });
          expect(job.result).toEqual({ run: job.attemptsStarted });
          // Releases in a row are one entry.
          expect(attempts.reduce((sum, { count }) => sum + count, 0)).toBe(job.attemptsStarted);
          for (const attempt of attempts.filter(({ outcome }) => outcome !== AttemptOutcome.COMPLETED)) {
            if (attempt.outcome === AttemptOutcome.RELEASED) {
              // There was no thread just then, and it did not run.
              expect(attempt.error?.message).toContain('the sandbox did not start');
              continue;
            }
            expect(attempt.outcome).toBe(AttemptOutcome.RETRIED);
            expect(attempt.error).toMatchObject({ tag: 'SandboxError' });
            expect(attempt.error?.message).toMatch(/^sandbox thread failed: (exited with code|was killed by SIG)/);
            crashes++;
          }
        }
        expect(worker.output()).toContain('@killed');
        expect(crashes).toBeGreaterThan(0);
      }));

    test('leaves nothing running when it is killed, and another worker takes over its jobs', (chaos) =>
      Effect.gen(function* () {
        const { ledger, queue, startWorker } = chaos;
        const first = yield* startWorker();
        const jobs = yield* queue.dispatchMany([
          // Longer than any test. One of them never lets its thread hear that the worker is gone.
          { payload: { kind: 'spin', millis: 1_000_000 } },
          { payload: { kind: 'sleep', millis: 1_000_000 } },
          { payload: { kind: 'sleep', millis: 1_000_000 } },
        ]);
        const started = () => readLedger(ledger).filter(([, , what]) => what === 'start');
        yield* eventually(Effect.sync(started), ({ length }) => length === 3, '20 seconds');
        yield* first.signal('SIGKILL');
        yield* first.awaitExit;
        yield* eventually(listSandboxes(ledger), ({ length }) => length === 0, '10 seconds');
        const { length } = readLedger(ledger);
        yield* Effect.sleep('200 millis');
        expect(readLedger(ledger)).toHaveLength(length);

        yield* startWorker();
        yield* eventually(Effect.sync(started), (lines) => lines.length === 6, '20 seconds');
        const runs = runsOf(readLedger(ledger));
        for (const { id } of jobs) {
          expect(runs.get(id)?.map(({ run }) => run)).toEqual([1, 2]);
        }
      }));

    test('lets a job end when the process group is told to stop, and then leaves nothing running', (chaos) =>
      Effect.gen(function* () {
        const { ledger, queue, startWorker } = chaos;
        const worker = yield* startWorker();
        const { id } = yield* queue.dispatch({ kind: 'sleep', millis: 1_000 });
        yield* eventually(
          Effect.sync(() => readLedger(ledger)),
          ({ length }) => length > 0,
          '20 seconds',
        );
        yield* worker.signal('SIGTERM', 'group');
        expect(yield* worker.awaitExit).toBe(INTERRUPTED);
        expect(yield* listSandboxes(ledger)).toEqual([]);
        const job = Option.getOrThrow(yield* queue.getJob(id));
        expect(job).toMatchObject({ state: JobState.COMPLETED, attemptsStarted: 1 });
      }));

    // Bun has no limit for the memory of a thread or a process.
    if (runtime === 'node') {
      test('fails only the job that runs out of memory', (chaos) =>
        Effect.gen(function* () {
          const { queue, startWorker } = chaos;
          yield* startWorker();
          const others = yield* queue.dispatchMany([
            { payload: { kind: 'sleep', millis: 2_000 } },
            { payload: { kind: 'sleep', millis: 2_000 } },
          ]);
          const { id } = yield* queue.dispatch({ kind: 'out-of-memory', millis: 0 }, { attempts: 1 });
          yield* eventually(queue.getCounts(), ({ completed, failed }) => completed + failed === 3, '30 seconds');
          const job = Option.getOrThrow(yield* queue.getJob(id));
          expect(job.state).toBe(JobState.FAILED);
          expect(job.failedReason).toContain('memory');
          for (const other of others) {
            expect(Option.getOrThrow(yield* queue.getJob(other.id))).toMatchObject({
              state: JobState.COMPLETED,
              attemptsStarted: 1,
            });
          }
        }));
    }
  });
}
