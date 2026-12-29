import { Clock, Context, Data, Duration, Effect, Exit } from 'effect';
import type { Scope } from 'effect';
import { Worker } from 'effect/workers';
import { describeAs } from '../job/job-error.util.ts';
import type { JobError } from '../job/job-history.type.ts';
import { RetryLaterError } from '../job/job.error.ts';
import type { FromThread, SandboxFailure, SandboxJob } from './sandbox-message.type.ts';
import { openThread } from './thread.sandbox.ts';
import type { ThreadEnd, ThreadPort } from './thread.sandbox.ts';

/** How long a killed thread may take to be gone. One that is inside a long native call only ends after it. */
const KILL_WAIT_MS = 1_000;
/** Before idle threads are replaced, so that a shutdown that ended them does not start others. */
const REFILL_DELAY_MS = 100;
/** The pause after a thread that did not start, which doubles with each one in a row. */
const MIN_RESTART_DELAY_MS = 100;
const MAX_RESTART_DELAY_MS = 30_000;

/** A sandboxed handler failed, or its thread did. */
export class SandboxError extends Data.TaggedError('SandboxError')<{
  readonly message: string;
  /**
   * - `failed`: the handler failed with an error that the queue's `error` schema does not have, or died. `thrown` has it.
   * - `crashed`: the thread or process ended while it ran the job.
   * - `not-started`: no thread could be started. Only a layer fails with this: jobs are put back.
   */
  readonly reason: 'failed' | 'crashed' | 'not-started';
  /** What the handler failed with, as data: it was thrown in another thread. */
  readonly thrown?: JobError | undefined;
  readonly cause?: unknown;
}> {}

export type PoolOptions = {
  readonly size: number;
  readonly minSize: number;
  readonly idleTimeoutMs: number;
  readonly killAfterMs: number;
  readonly startTimeoutMs: number;
  readonly maxJobsPerThread: number;
  readonly maxMemoryPerThread: number;
};

/** What a pool is doing. */
export type SandboxPoolState = {
  /** Threads that take jobs, or will once they have started. */
  readonly threads: number;
  readonly starting: number;
  readonly busy: number;
  readonly idle: number;
  /** Jobs that wait for a thread. */
  readonly waiting: number;
};

export type JobOutcome =
  | { readonly _tag: 'Done'; readonly result: string }
  | { readonly _tag: 'Failed'; readonly failure: SandboxFailure }
  | { readonly _tag: 'Lost'; readonly error: SandboxError | RetryLaterError };

/** A job as the pool sees it. */
export type PoolJob = {
  readonly message: SandboxJob;
  /** A thread has taken it, which may be long after it was handed in. */
  readonly onStart: () => void;
  /** Something the handler sent, other than its outcome. `reply` does nothing once the job is over. */
  readonly onMessage: (message: Extract<FromThread, readonly ['progress' | 'logs', ...unknown[]]>) => void;
  readonly onEnd: (outcome: JobOutcome) => void;
};

/** A job that was handed in, until it is over. */
export type PoolTicket = {
  readonly send: ThreadPort['send'];
  /** Interrupts the handler, and returns once it has ended or its thread was killed. Does nothing for a job that is over. */
  readonly interrupt: Effect.Effect<void>;
};

/** A pool of sandbox threads or processes, made by `Sandbox.layerPool`. */
export class SandboxPool extends Context.Service<
  SandboxPool,
  {
    /** The most threads there are at once. */
    readonly size: number;
    readonly state: Effect.Effect<SandboxPoolState>;
    /** Whether threads are to say how much memory they use. */
    readonly isMeasuring: boolean;
    readonly submit: (job: PoolJob) => PoolTicket;
  }
>()('effect-queue/SandboxPool') {}

type Ticket = {
  readonly job: PoolJob;
  thread: Thread | undefined;
  isOver: boolean;
  /** Set once the handler is interrupted. */
  onOver: (() => void) | undefined;
};

type Thread = {
  readonly id: number;
  port: ThreadPort | undefined;
  /** `ending` when it was asked to, or killed. It takes no more jobs. */
  status: 'starting' | 'idle' | 'busy' | 'ending';
  hasStarted: boolean;
  ticket: Ticket | undefined;
  /** The value of `failures` when it was started. */
  readonly failuresBefore: number;
  /** The jobs it has run. */
  jobs: number;
  idleSince: number;
  /** What it threw, by its own account. */
  crash: JobError | undefined;
  cancelTimer: (() => void) | undefined;
};

/**
 * Makes a pool that lives as long as the scope. Fails if none of its first `minSize` threads starts.
 *
 * Its state is changed by callbacks, not by fibers: every job passes through here twice, on the thread that the sandbox
 * is there to relieve.
 */
export function makePool(
  options: PoolOptions,
): Effect.Effect<SandboxPool['Service'], SandboxError, Scope.Scope | Worker.Spawner> {
  return Effect.gen(function* () {
    const spawn = yield* Worker.Spawner;
    const clock = yield* Clock.Clock;
    const run = Effect.runForkWith(yield* Effect.context());
    const now = () => clock.currentTimeMillisUnsafe();

    const threads = new Set<Thread>();
    /** The one that was busy last is at the end, and is taken first, so that the others can go. */
    const idle: Array<Thread> = [];
    const waiting = new Set<Ticket>();
    let nextId = 0;
    /** Times in a row that threads ended without having run a job. Those that were started together count once. */
    let failures = 0;
    let restartAt = 0;
    let isClosing = false;
    let cancelRefill: (() => void) | undefined;
    let cancelShrink: (() => void) | undefined;
    let onFirst: ((exit: Exit.Exit<void, SandboxError>) => void) | undefined;
    let onEmpty: (() => void) | undefined;

    const after = (millis: number, act: () => void) => {
      const fiber = run(Effect.andThen(Effect.sleep(millis), Effect.sync(act)));
      return () => {
        fiber.interruptUnsafe();
      };
    };
    const countBy = (status: Thread['status']) => {
      let count = 0;
      for (const thread of threads) {
        count += thread.status === status ? 1 : 0;
      }
      return count;
    };
    const countLive = () => threads.size - countBy('ending');

    /** Starts the threads that the waiting jobs and `minSize` ask for. */
    const refill = () => {
      if (isClosing) {
        return;
      }
      const wanted = Math.min(options.size, Math.max(options.minSize, countBy('busy') + waiting.size));
      let missing = wanted - countLive();
      if (missing <= 0) {
        return;
      }
      const delay = restartAt - now();
      if (delay > 0) {
        refillIn(delay);
        return;
      }
      for (; missing > 0; missing--) {
        start();
      }
    };
    const refillIn = (millis: number) => {
      cancelRefill ??= after(millis, () => {
        cancelRefill = undefined;
        refill();
      });
    };

    const start = () => {
      const thread: Thread = {
        id: nextId++,
        port: undefined,
        status: 'starting',
        hasStarted: false,
        ticket: undefined,
        failuresBefore: failures,
        jobs: 0,
        idleSince: 0,
        crash: undefined,
        cancelTimer: undefined,
      };
      threads.add(thread);
      let raw: unknown;
      try {
        raw = spawn(thread.id);
      } catch (cause) {
        // Not at once: whoever asked for a thread is not done yet.
        after(0, () => {
          onEnd(thread, { message: 'could not be started', cause });
        });
        return;
      }
      thread.port = openThread(raw, {
        onReady: () => {
          onReady(thread);
        },
        onMessage: (message) => {
          onMessage(thread, message);
        },
        onEnd: (end) => {
          onEnd(thread, end);
        },
        after,
      });
      thread.cancelTimer = after(options.startTimeoutMs, () => {
        thread.crash = {
          tag: undefined,
          message: `it did not call Sandbox.serve within ${Duration.format(Duration.millis(options.startTimeoutMs))}`,
        };
        kill(thread);
      });
    };

    const onReady = (thread: Thread) => {
      if (thread.status === 'starting') {
        thread.cancelTimer?.();
        thread.cancelTimer = undefined;
        thread.hasStarted = true;
        next(thread);
        onFirst?.(Exit.void);
      }
    };

    /** Gives the thread a job, or lets it wait for one. */
    const next = (thread: Thread) => {
      const [ticket] = waiting;
      if (ticket !== undefined) {
        waiting.delete(ticket);
        give(thread, ticket);
        return;
      }
      thread.status = 'idle';
      thread.idleSince = now();
      idle.push(thread);
      if (cancelShrink === undefined && threads.size > options.minSize) {
        shrinkIn(options.idleTimeoutMs);
      }
    };

    const give = (thread: Thread, ticket: Ticket) => {
      thread.status = 'busy';
      thread.ticket = ticket;
      ticket.thread = thread;
      thread.port?.run(ticket.job.message);
      ticket.job.onStart();
    };

    const shrinkIn = (millis: number) => {
      cancelShrink = after(millis, () => {
        cancelShrink = undefined;
        let extra = countLive() - options.minSize;
        const deadline = now() - options.idleTimeoutMs;
        while (extra > 0 && idle[0] !== undefined && idle[0].idleSince <= deadline) {
          close(idle[0]);
          extra--;
        }
        if (extra > 0 && idle[0] !== undefined) {
          shrinkIn(Math.max(1, idle[0].idleSince - deadline));
        }
      });
    };

    const onMessage = (thread: Thread, message: FromThread) => {
      switch (message[0]) {
        case 'done':
          onJobEnd(thread, { _tag: 'Done', result: message[1] }, message[2]);
          break;
        case 'failed':
          onJobEnd(thread, { _tag: 'Failed', failure: message[1] }, message[2]);
          break;
        case 'crashed':
          thread.crash = message[1];
          break;
        default:
          thread.ticket?.job.onMessage(message);
      }
    };

    const onJobEnd = (thread: Thread, outcome: JobOutcome, memory = 0) => {
      const { ticket } = thread;
      if (ticket === undefined) {
        return;
      }
      thread.ticket = undefined;
      thread.jobs++;
      failures = 0;
      if (thread.status === 'busy') {
        thread.cancelTimer?.();
        thread.cancelTimer = undefined;
        // Before the outcome is passed on, so that the thread is not idle meanwhile.
        if (isClosing || thread.jobs >= options.maxJobsPerThread || memory > options.maxMemoryPerThread) {
          close(thread);
          refill();
        } else {
          next(thread);
        }
      }
      finish(ticket, outcome);
    };

    const finish = (ticket: Ticket, outcome: JobOutcome) => {
      if (!ticket.isOver) {
        ticket.isOver = true;
        ticket.onOver?.();
        ticket.job.onEnd(outcome);
      }
    };

    /** The thread is gone, or as good as. */
    const onEnd = (thread: Thread, end: ThreadEnd) => {
      if (!threads.delete(thread)) {
        return;
      }
      thread.cancelTimer?.();
      const { hasStarted, ticket } = thread;
      const isAsked = thread.status === 'ending' && hasStarted;
      thread.status = 'ending';
      removeFrom(idle, thread);
      const cause = end.cause ?? thread.crash;
      const why = describeEnd(end, thread.crash);
      if (ticket !== undefined) {
        thread.ticket = undefined;
        const error = new SandboxError({ reason: 'crashed', message: `sandbox thread failed: ${why}`, cause });
        finish(ticket, { _tag: 'Lost', error: describeCrash(error, thread.crash) });
      } else if (!isAsked && !isClosing) {
        failures = Math.max(failures, thread.failuresBefore + 1);
        const delay = Math.min(MAX_RESTART_DELAY_MS, MIN_RESTART_DELAY_MS * 2 ** (failures - 1));
        restartAt = now() + delay;
        const message = hasStarted ? `an idle sandbox thread ended: ${why}` : `the sandbox did not start: ${why}`;
        // Otherwise the layer fails with it.
        if (onFirst === undefined || countLive() > 0) {
          run(hasStarted ? Effect.logWarning(message) : Effect.logError(message));
        }
        if (countLive() === 0) {
          const error = new SandboxError({ reason: 'not-started', message, cause });
          onFirst?.(Exit.fail(describeCrash(error, thread.crash)));
          // They have not run, so it costs them no attempt. The delay keeps the worker from claiming them again and again.
          for (const other of waiting) {
            waiting.delete(other);
            finish(other, {
              _tag: 'Lost',
              error: new RetryLaterError({ delay: Math.max(1_000, delay), reason: message }),
            });
          }
        }
      }
      if (threads.size === 0) {
        onEmpty?.();
      }
      if (waiting.size > 0) {
        refill();
      }
      if (!isClosing && countLive() < options.minSize) {
        refillIn(REFILL_DELAY_MS);
      }
    };

    /** Asks a thread without a job to end, and kills it if it does not. */
    const close = (thread: Thread) => {
      removeFrom(idle, thread);
      thread.status = 'ending';
      thread.port?.close();
      thread.cancelTimer = after(options.killAfterMs, () => {
        kill(thread);
      });
    };

    const kill = (thread: Thread) => {
      removeFrom(idle, thread);
      thread.status = 'ending';
      thread.cancelTimer?.();
      thread.cancelTimer = after(KILL_WAIT_MS, () => {
        run(
          Effect.logWarning(
            'A sandbox thread is still running although it was killed: it is in a call that cannot be interrupted',
          ),
        );
        onEnd(thread, { message: 'was killed' });
      });
      thread.port?.kill();
    };

    /** Kills the thread of a job unless that ends in time. */
    const interrupt = (ticket: Ticket) => {
      const { thread } = ticket;
      if (thread === undefined) {
        waiting.delete(ticket);
        ticket.isOver = true;
        return;
      }
      thread.port?.send(['interrupt']);
      thread.cancelTimer ??= after(options.killAfterMs, () => {
        run(
          Effect.logWarning(
            `Killing a sandbox thread that did not end its job within ${Duration.format(Duration.millis(options.killAfterMs))} of being interrupted`,
          ),
        );
        kill(thread);
      });
    };

    yield* Effect.addFinalizer(() =>
      Effect.callback<void>((resume) => {
        isClosing = true;
        onEmpty = () => {
          resume(Effect.void);
        };
        cancelRefill?.();
        cancelShrink?.();
        for (const ticket of waiting) {
          finish(ticket, {
            _tag: 'Lost',
            error: new RetryLaterError({ delay: 0, reason: 'the sandbox is shut down' }),
          });
        }
        waiting.clear();
        for (const thread of threads) {
          if (thread.status === 'idle') {
            close(thread);
          } else if (thread.status === 'starting') {
            kill(thread);
          } else if (thread.ticket !== undefined) {
            interrupt(thread.ticket);
          }
        }
        if (threads.size === 0) {
          onEmpty();
        }
      }),
    );

    if (options.minSize > 0) {
      yield* Effect.callback<void, SandboxError>((resume) => {
        onFirst = (exit) => {
          onFirst = undefined;
          resume(exit);
        };
        refill();
      });
    }

    return SandboxPool.of({
      size: options.size,
      isMeasuring: options.maxMemoryPerThread !== Infinity,
      state: Effect.sync(() => ({
        threads: countLive(),
        starting: countBy('starting'),
        busy: countBy('busy'),
        idle: idle.length,
        waiting: waiting.size,
      })),
      submit: (job) => {
        const ticket: Ticket = { job, thread: undefined, isOver: false, onOver: undefined };
        const thread = idle.pop();
        if (thread !== undefined) {
          give(thread, ticket);
        } else if (isClosing) {
          finish(ticket, {
            _tag: 'Lost',
            error: new RetryLaterError({ delay: 0, reason: 'the sandbox is shut down' }),
          });
        } else {
          waiting.add(ticket);
          refill();
        }
        return {
          send: (message) => {
            if (!ticket.isOver) {
              ticket.thread?.port?.send(message);
            }
          },
          interrupt: Effect.callback((resume) => {
            if (!ticket.isOver) {
              ticket.onOver = () => {
                resume(Effect.void);
              };
              interrupt(ticket);
            }
            if (ticket.isOver) {
              resume(Effect.void);
            }
          }),
        };
      },
    });
  });
}

/** What a thread ended with. It knows best itself, but only says so if it had the time. */
function describeEnd({ cause, message }: ThreadEnd, crash: JobError | undefined): string {
  if (crash !== undefined) {
    return `${message}: ${crash.tag === undefined ? '' : `${crash.tag}: `}${crash.message}`;
  }
  const detail = cause instanceof Error ? cause.message : typeof cause === 'string' ? cause : '';
  if (detail !== '') {
    return `${message}: ${detail}`;
  }
  return message === 'was killed by SIGABRT' ? `${message}, as when it runs out of memory` : message;
}

/** Makes `getAttempts` show what the thread threw below the crash. */
function describeCrash(error: SandboxError, crash: JobError | undefined): SandboxError {
  return crash === undefined ? error : describeAs(error, { tag: error._tag, message: error.message, cause: crash });
}

function removeFrom(threads: Array<Thread>, thread: Thread): void {
  const index = threads.indexOf(thread);
  if (index !== -1) {
    threads.splice(index, 1);
  }
}
