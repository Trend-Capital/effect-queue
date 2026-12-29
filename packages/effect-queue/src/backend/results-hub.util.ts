import { Cause, Clock, Deferred, Effect, Queue } from 'effect';
import type { Context, Scope } from 'effect';
import { generateJobId } from '../job/job-id.util.ts';
import { storeCaller } from '../outage.util.ts';
import type { StoreCaller } from '../outage.util.ts';
import type { AwaitedJob, JobEnd, ResultOperations } from './contract/results.type.ts';
import { QueueBackendError } from './queue-backend.service.ts';
import type { AddResult, NewJob } from './queue-backend.service.ts';

/** How long the store keeps what was sent to a process that does not collect it. */
export const MAILBOX_TTL_MS = 5 * 60_000;
/** Waits registered, and answers collected, in one call. */
export const RESULT_BATCH = 500;
/**
 * How often waits are registered again. None should need it. It is there for what a store cannot promise: a worker of a
 * version that answers nobody, a process that slept, a failover that lost the last writes.
 */
const CHECK_INTERVAL_MS = 30_000;
/** Longest wait for a signal before the mailbox is looked into: a signal can be lost with its connection. */
const SIGNAL_TIMEOUT_MS = 5_000;
/** A connection for signals that lasts this long is there again. */
const STEADY_MS = 5_000;
/** The same while there is no connection to get signals on, because the pool has none left for example. */
export const POLL_INTERVAL_MS = 500;
/** How long the connection is kept once nobody waits. */
const LINGER_MS = 5_000;
/** How long a call may take before its connection counts as dead. */
const CALL_TIMEOUT_MS = 10_000;
const RETRY_DELAY_MS = 1_000;

/** A wait as the store knows it. Of several with the same id in one process, an answer to one is for all with a lower nonce. */
export type RegisteredWait = { readonly id: string; readonly nonce: number };

export type Answer = RegisteredWait & { readonly queue: string; readonly end: JobEnd };

/** What came of registering a wait: the job has ended already, or not yet. */
export type Registration = JobEnd | 'pending';

/**
 * Where the store puts the answers for one process, for as long as it waits for any. All of it may be called again after a
 * failure whose outcome is unknown.
 */
export type Mailbox = {
  readonly register: (
    queue: string,
    waits: ReadonlyArray<RegisteredWait>,
    /** They were registered before, and most still are. */
    isAgain: boolean,
  ) => Effect.Effect<ReadonlyArray<Registration>, QueueBackendError>;

  /** Adds a job and registers a wait for the one that stands for it, so that its end cannot be missed. */
  readonly add: (
    queue: string,
    job: NewJob,
    nonce: number,
  ) => Effect.Effect<{ readonly added: AddResult; readonly registration: Registration }, QueueBackendError>;

  /**
   * Delivers up to `RESULT_BATCH` answers per queue that it has not delivered before, and returns how many. The store may
   * only forget an answer that was delivered: if the call fails after that, it is lost to nobody.
   */
  readonly collect: (
    queues: ReadonlyArray<string>,
    deliver: (answers: ReadonlyArray<Answer>) => void,
  ) => Effect.Effect<number, QueueBackendError>;

  /** Yields something whenever an answer may have come. Undefined, at once or later, if the client cannot do that. */
  readonly signals: Effect.Effect<Queue.Dequeue<unknown, unknown> | undefined, unknown, Scope.Scope> | undefined;

  /** Nobody waits for these any more. */
  readonly forget: (waits: ReadonlyArray<RegisteredWait>) => void;

  readonly close: (queues: ReadonlyArray<string>) => Effect.Effect<void, QueueBackendError>;
};

type Wait = {
  readonly nonce: number;
  readonly queue: string;
  id: string;
  /** The store has it, or has said that it need not. */
  isRegistered: boolean;
  readonly end: Deferred.Deferred<JobEnd, QueueBackendError>;
};

type Session = {
  readonly mailbox: Mailbox;
  readonly waits: Map<string, Set<Wait>>;
  readonly queues: Set<string>;
  size: number;
  /** Not sent yet, by queue. */
  readonly unsent: Map<string, Array<Wait>>;
  /** The nonces of dispatches under way, lowest first, and the answers that came meanwhile and may be for them. */
  readonly adding: Set<number>;
  unmatched: ReadonlyArray<Answer>;
  /** When somebody last waited, by the clock of this process. */
  usedAt: number;
  readonly signal: Queue.Queue<void>;
};

/**
 * Shares one mailbox, and the connection that announces its answers, among everyone in this process who waits for a job.
 * It is open from the first wait until a few seconds after the last.
 */
export function makeResultOperations(
  openMailbox: (id: string) => Mailbox,
  store: string,
  pollMs = POLL_INTERVAL_MS,
): Effect.Effect<ResultOperations, never, Scope.Scope> {
  return Effect.gen(function* () {
    const scope = yield* Effect.scope;
    const context = yield* Effect.context<never>();
    /** Forks what is for everyone who waits: with the context of the layer, and not that of whoever came first. */
    const fork = (effect: Effect.Effect<unknown>) =>
      Effect.forkIn(
        Effect.updateContext(effect, (_: Context.Context<never>) => context),
        scope,
      );
    const collecting = storeCaller(openMailbox, { isSteady: true });
    const listening = storeCaller(openMailbox, { isSteady: false, level: 'Warn' });
    let nonce = 0;
    let current: Session | undefined;
    let isClosed = false;

    const closedError = () => new QueueBackendError({ message: `the ${store} backend was closed` });

    const enlist = (queue: string, id: string) =>
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        let session = current;
        while (session === undefined) {
          yield* openSession(now);
          session = current;
        }
        if (isClosed) {
          return yield* closedError();
        }
        const wait: Wait = { nonce: ++nonce, queue, id, isRegistered: false, end: Deferred.makeUnsafe() };
        session.usedAt = now;
        session.size += 1;
        session.queues.add(queue);
        track(session, wait);
        return { session, wait };
      });

    const openSession = (now: number) =>
      Effect.gen(function* () {
        const signal = yield* Queue.make<void>({ capacity: 1, strategy: 'dropping' });
        if (current !== undefined) {
          return;
        }
        const session: Session = {
          mailbox: openMailbox(generateJobId()),
          waits: new Map(),
          queues: new Set(),
          size: 0,
          unsent: new Map(),
          adding: new Set(),
          unmatched: [],
          usedAt: now,
          signal,
        };
        current = session;
        yield* fork(attend(session));
      });

    const drop = ({ session, wait }: { readonly session: Session; readonly wait: Wait }) =>
      Effect.sync(() => {
        if (untrack(session, wait)) {
          session.size -= 1;
          session.mailbox.forget([wait]);
        }
      });

    /** Sends the waits that are new in this turn of the fibers in as few calls as possible. */
    const register = (session: Session, wait: Wait) =>
      Effect.suspend(() => {
        const unsent = session.unsent.get(wait.queue);
        if (unsent !== undefined) {
          unsent.push(wait);
          return Effect.void;
        }
        session.unsent.set(wait.queue, [wait]);
        return Effect.suspend(() => {
          const waits = (session.unsent.get(wait.queue) ?? []).filter((each) => isTracked(session, each));
          session.unsent.delete(wait.queue);
          return Effect.forEach(
            inBatches(waits),
            (batch) =>
              sendWaits(session, wait.queue, batch, false).pipe(
                Effect.catchCause((cause) =>
                  Effect.sync(() => {
                    for (const each of batch) {
                      Deferred.doneUnsafe(each.end, Effect.failCause(cause));
                    }
                  }),
                ),
              ),
            { concurrency: 4, discard: true },
          );
        }).pipe((send) => fork(Effect.andThen(Effect.yieldNow, send)), Effect.asVoid);
      });

    const awaitResult = (queue: string, id: string) =>
      Effect.acquireUseRelease(
        enlist(queue, id),
        ({ session, wait }) => Effect.andThen(register(session, wait), Deferred.await(wait.end)),
        drop,
      );

    const addAwaited = (queue: string, job: NewJob): Effect.Effect<AwaitedJob, QueueBackendError, Scope.Scope> =>
      Effect.gen(function* () {
        const { session, wait } = yield* Effect.acquireRelease(enlist(queue, job.id), drop);
        session.adding.add(wait.nonce);
        const { added, registration } = yield* session.mailbox.add(queue, job, wait.nonce).pipe(
          Effect.tap((reply) => Effect.sync(() => rename(session, wait, reply.added.id))),
          Effect.ensuring(
            Effect.sync(() => {
              session.adding.delete(wait.nonce);
              session.unmatched = session.unmatched.filter((answer) => isForDispatch(session, answer));
            }),
          ),
        );
        wait.isRegistered = true;
        if (registration !== 'pending') {
          Deferred.doneUnsafe(wait.end, Effect.succeed(registration));
        }
        return { ...added, end: Deferred.await(wait.end) };
      });

    /** Collects a session's answers until nobody has waited for a while. */
    const attend = (session: Session): Effect.Effect<void> =>
      Effect.gen(function* () {
        const state = { isListening: false, checkedAt: session.usedAt };
        yield* Effect.forkChild(listen(session, state, listening));
        for (;;) {
          yield* Effect.timeoutOption(Queue.take(session.signal), state.isListening ? SIGNAL_TIMEOUT_MS : pollMs);
          const now = yield* Clock.currentTimeMillis;
          if (session.size === 0 && session.adding.size === 0 && now - session.usedAt >= LINGER_MS) {
            // In the same turn, so that a new wait opens a session of its own.
            current = current === session ? undefined : current;
            return;
          }
          const isCheckDue = Math.abs(now - state.checkedAt) >= CHECK_INTERVAL_MS;
          yield* (isCheckDue ? check(session) : collect(session)).pipe(
            Effect.andThen(collecting.worked),
            Effect.andThen(
              Effect.sync(() => {
                state.checkedAt = isCheckDue ? now : state.checkedAt;
              }),
            ),
            Effect.catchCause((cause) =>
              Cause.hasInterruptsOnly(cause)
                ? Effect.interrupt
                : collecting.failed('Collecting results failed; retrying', cause).pipe(
                    Effect.andThen(Effect.sleep(RETRY_DELAY_MS)),
                    Effect.andThen(
                      Effect.sync(() => {
                        state.checkedAt = Number.NEGATIVE_INFINITY;
                        Queue.offerUnsafe(session.signal, undefined);
                      }),
                    ),
                  ),
            ),
          );
        }
      }).pipe(
        Effect.ensuring(
          Effect.suspend(() => session.mailbox.close([...session.queues])).pipe(
            Effect.timeoutOption(RETRY_DELAY_MS),
            Effect.ignore,
          ),
        ),
      );

    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        isClosed = true;
        for (const wait of [...(current?.waits.values() ?? [])].flatMap((waits) => [...waits])) {
          Deferred.doneUnsafe(wait.end, Effect.fail(closedError()));
        }
      }),
    );
    return { awaitResult, addAwaited };
  });
}

/** Passes the store's signals on for as long as the fiber runs, over a new connection whenever one is lost. */
function listen(session: Session, state: { isListening: boolean }, caller: StoreCaller): Effect.Effect<void> {
  const { signals } = session.mailbox;
  if (signals === undefined) {
    return Effect.void;
  }
  return Effect.gen(function* () {
    const received = yield* signals;
    if (received === undefined) {
      return yield* Effect.never;
    }
    state.isListening = true;
    // A client may only find out after a while that it has no connection.
    yield* Effect.forkChild(Effect.delay(caller.worked, STEADY_MS));
    for (;;) {
      // First without one: an answer may have come before.
      Queue.offerUnsafe(session.signal, undefined);
      yield* Queue.takeAll(received);
    }
  }).pipe(
    Effect.scoped,
    Effect.catchCause((cause) => {
      state.isListening = false;
      return Cause.hasInterruptsOnly(cause)
        ? Effect.interrupt
        : caller.failed('Lost the connection that announces results; polling until it is back', cause);
    }),
    Effect.andThen(Effect.sleep(RETRY_DELAY_MS)),
    Effect.forever,
  );
}

/** Registers waits and gives those whose job has ended their answer. Returns those that have no job. */
function sendWaits(
  session: Session,
  queue: string,
  waits: ReadonlyArray<Wait>,
  isAgain: boolean,
): Effect.Effect<ReadonlyArray<RegisteredWait>, QueueBackendError> {
  // Of several waits for one job only the last is sent.
  const last = [...new Map(waits.map(({ id, nonce }) => [id, { id, nonce }])).values()];
  return bounded(session.mailbox.register(queue, last, isAgain)).pipe(
    Effect.map((registrations) => {
      for (const wait of waits) {
        wait.isRegistered = true;
      }
      const missing: Array<RegisteredWait> = [];
      last.forEach((wait, i) => {
        const registration = registrations[i] ?? 'pending';
        if (registration === 'pending') {
          return;
        }
        if (isAgain && registration.state === 'not-found') {
          missing.push(wait);
        } else {
          settle(session, { ...wait, queue, end: registration });
        }
      });
      return missing;
    }),
  );
}

function collect(session: Session): Effect.Effect<void, QueueBackendError> {
  const deliver = (answers: ReadonlyArray<Answer>) => {
    for (const answer of answers) {
      settle(session, answer);
    }
  };
  return Effect.suspend(() => bounded(session.mailbox.collect([...session.queues], deliver))).pipe(
    Effect.repeat({ while: (count) => count >= RESULT_BATCH }),
    Effect.asVoid,
  );
}

/** Registers every wait again. A job that is gone has answered its waits: only those without an answer are told so. */
function check(session: Session): Effect.Effect<void, QueueBackendError> {
  return Effect.gen(function* () {
    const byQueue = new Map<string, Array<Wait>>();
    for (const waits of session.waits.values()) {
      for (const wait of waits) {
        if (wait.isRegistered) {
          const known = byQueue.get(wait.queue) ?? [];
          byQueue.set(wait.queue, known);
          known.push(wait);
        }
      }
    }
    const missing: Array<Answer> = [];
    for (const [queue, waits] of byQueue) {
      for (const batch of inBatches(waits)) {
        const gone = yield* sendWaits(session, queue, batch, true);
        missing.push(...gone.map((wait) => ({ ...wait, queue, end: { state: 'not-found' } as const })));
      }
    }
    yield* collect(session);
    for (const answer of missing) {
      settle(session, answer);
    }
  });
}

/** Ends the waits that an answer is for. */
function settle(session: Session, answer: Answer): void {
  let isMatched = false;
  for (const wait of [...(session.waits.get(keyOf(answer.queue, answer.id)) ?? [])]) {
    if (wait.nonce <= answer.nonce) {
      isMatched = true;
      Deferred.doneUnsafe(wait.end, Effect.succeed(answer.end));
    }
  }
  if (!isMatched && isForDispatch(session, answer)) {
    session.unmatched = [...session.unmatched, answer];
  }
}

/** Whether a dispatch under way may turn out to be for the job of this answer. */
function isForDispatch({ adding }: Session, { nonce }: Answer): boolean {
  const [oldest = Infinity] = adding;
  return oldest <= nonce;
}

/** A dispatch can come to a job with another id than its own. */
function rename(session: Session, wait: Wait, id: string): void {
  if (wait.id === id) {
    return;
  }
  if (untrack(session, wait)) {
    wait.id = id;
    track(session, wait);
    for (const answer of session.unmatched.filter((each) => each.queue === wait.queue && each.id === id)) {
      settle(session, answer);
    }
  }
}

function track({ waits }: Session, wait: Wait): void {
  const key = keyOf(wait.queue, wait.id);
  const known = waits.get(key);
  if (known === undefined) {
    waits.set(key, new Set([wait]));
  } else {
    known.add(wait);
  }
}

function isTracked({ waits }: Session, wait: Wait): boolean {
  return waits.get(keyOf(wait.queue, wait.id))?.has(wait) === true;
}

function untrack({ waits }: Session, wait: Wait): boolean {
  const key = keyOf(wait.queue, wait.id);
  const known = waits.get(key);
  const isKnown = known?.delete(wait) === true;
  if (known?.size === 0) {
    waits.delete(key);
  }
  return isKnown;
}

/** A connection can die without a word. */
function bounded<A>(call: Effect.Effect<A, QueueBackendError>): Effect.Effect<A, QueueBackendError> {
  return Effect.timeoutOrElse(call, {
    duration: CALL_TIMEOUT_MS,
    orElse: () => Effect.fail(new QueueBackendError({ message: 'the store does not answer' })),
  });
}

function inBatches<A>(items: ReadonlyArray<A>): ReadonlyArray<ReadonlyArray<A>> {
  return Array.from({ length: Math.ceil(items.length / RESULT_BATCH) }, (_, i) =>
    items.slice(i * RESULT_BATCH, (i + 1) * RESULT_BATCH),
  );
}

/** Neither can hold a NUL character. */
function keyOf(queue: string, id: string): string {
  return `${queue}\u0000${id}`;
}
