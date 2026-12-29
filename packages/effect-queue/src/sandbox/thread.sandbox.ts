import type { WorkerRunner } from 'effect/workers';
import type { FromThread, SandboxJob, ToThread } from './sandbox-message.type.ts';

/** How long a thread that is as good as gone has to say so itself, which it does in a few milliseconds if at all. */
const END_DELAY_MS = 1_000;

/** Why a thread is no more: how it ended, and what it threw if that is known. */
export type ThreadEnd = { readonly message: string; readonly cause?: unknown };

export type ThreadEvents = {
  /** It can take jobs. */
  readonly onReady: () => void;
  readonly onMessage: (message: FromThread) => void;
  /** It has ended, and nothing comes from it any more. Called once. */
  readonly onEnd: (end: ThreadEnd) => void;
  /** Calls `act` after a while, unless the function it returns is called first. */
  readonly after: (millis: number, act: () => void) => () => void;
};

/** A thread or process, whatever platform it is on. */
export type ThreadPort = {
  readonly run: (job: SandboxJob) => void;
  readonly send: (message: ToThread) => void;
  /** Asks it to end. It does so once its entry file has released what it holds. */
  readonly close: () => void;
  /** Ends it, whatever it is doing. */
  readonly kill: () => void;
};

type Listen = (event: string, listener: (...args: ReadonlyArray<never>) => void) => unknown;

/** What is used of a Node `worker_threads.Worker`, a Node `ChildProcess` and a web `Worker`, of which each has a part. */
type RawThread = {
  readonly on?: Listen;
  readonly addEventListener?: Listen;
  readonly postMessage?: (message: unknown) => void;
  readonly send?: (message: unknown, onSent: (error: unknown) => void) => void;
  readonly terminate?: () => unknown;
  readonly kill?: (signal: string) => unknown;
  readonly pid?: number | undefined;
  readonly connected?: boolean | undefined;
};

/** Listens to what a `Worker.Spawner` made, and speaks the framing of Effect's `WorkerRunner` with it. */
export function openThread(thread: unknown, events: ThreadEvents): ThreadPort {
  const raw = thread as RawThread;
  const isProcess = raw.postMessage === undefined;
  let cause: unknown;
  let exit: string | undefined;
  let isEnded = false;
  let cancelEnd: (() => void) | undefined;

  const end = () => {
    if (!isEnded) {
      isEnded = true;
      cancelEnd?.();
      events.onEnd({ message: exit ?? 'ended without saying why', cause });
    }
  };
  const endSoon = (act: () => void) => {
    if (!isEnded) {
      cancelEnd ??= events.after(END_DELAY_MS, act);
    }
  };
  const kill = () => {
    if (isProcess) {
      raw.kill?.('SIGKILL');
    } else {
      // Bun and Node also say when it has ended, so the promise that Node returns is not needed.
      void raw.terminate?.();
    }
  };
  const killAndEnd = () => {
    kill();
    end();
  };

  const onMessage = (message: readonly [0] | readonly [1, FromThread]) => {
    if (message[0] === 0) {
      events.onReady();
    } else {
      events.onMessage(message[1]);
    }
  };
  const onError = (error: unknown) => {
    cause ??= error;
    if (isProcess && raw.pid === undefined) {
      exit = 'could not be started';
      end();
      return;
    }
    // Its exit follows, except from a web worker outside Bun, which has none and could go on.
    endSoon(killAndEnd);
  };
  const onExit = (code: number | null | undefined, signal?: string | null) => {
    exit = typeof signal === 'string' ? `was killed by ${signal}` : `exited with code: ${code ?? 'unknown'}`;
    // What a process sent last, such as the result of its job, can still be on its way.
    if (isProcess && raw.connected === true) {
      endSoon(end);
    } else {
      end();
    }
  };

  if (raw.on !== undefined) {
    raw.on('message', onMessage);
    raw.on('error', onError);
    raw.on('messageerror', onError);
    raw.on('exit', onExit);
    raw.on('disconnect', () => {
      if (exit === undefined) {
        // Without its channel it is of no use, and may never end.
        endSoon(killAndEnd);
      } else {
        end();
      }
    });
  } else {
    raw.addEventListener?.('message', (event: { readonly data: Parameters<typeof onMessage>[0] }) => {
      onMessage(event.data);
    });
    raw.addEventListener?.('error', (event: { readonly error?: unknown; readonly message?: unknown }) => {
      onError(event.error ?? event.message);
    });
    raw.addEventListener?.('messageerror', () => {
      onError('it sent a message that cannot be read');
    });
    raw.addEventListener?.('close', (event: { readonly code?: number }) => {
      onExit(event.code);
    });
  }

  const post = (message: WorkerRunner.PlatformMessage<ToThread>) => {
    if (isEnded) {
      return;
    }
    if (isProcess) {
      // It fails if the process is gone, of which its exit tells.
      raw.send?.(message, () => undefined);
    } else {
      raw.postMessage?.(message);
    }
  };
  return {
    run: (job) => {
      post([0, ['run', isProcess ? job : JSON.stringify(job)]]);
    },
    send: (message) => {
      post([0, message]);
    },
    close: () => {
      post([1]);
    },
    kill,
  };
}
