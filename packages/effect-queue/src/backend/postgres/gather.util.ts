import { Effect, Exit } from 'effect';
import type { Cause, Fiber } from 'effect';

/** Calls sent together: more would hold up those that come after them. */
const MAX_TOGETHER = 500;
/** Characters sent together. */
const MAX_SIZE = 1_000_000;
/** Statements under way for one key. The calls that come meanwhile gather behind them. */
const MAX_IN_FLIGHT = 2;
/** What has gathered for this long is sent, however many statements are under way: one of them may be stuck. */
const MAX_WAIT_MS = 20;
/** Calls that are sent one by one at a time, after the server refused them together. */
const SINGLE_CONCURRENCY = 4;

type Call<Item, Answer, E> = {
  readonly item: Item;
  readonly resume: (answer: Effect.Effect<Answer, E>) => void;
  /** The statement that has it. */
  flight: Flight | undefined;
};

type Flight = {
  fiber: Fiber.Fiber<void> | undefined;
  /** Callers that still wait for it. */
  callers: number;
};

type Lane<Item, Answer, E> = {
  waiting: Array<Call<Item, Answer, E>>;
  inFlight: number;
  isScheduled: boolean;
  timer: Fiber.Fiber<void> | undefined;
};

export type GatherOptions<Item, Answer, E> = {
  /** Stores all or none of the items, and answers them in their order. */
  readonly send: (key: string, items: ReadonlyArray<Item>) => Effect.Effect<ReadonlyArray<Answer>, E>;
  /** Whether nothing was stored for sure, so that each item can be sent by itself. */
  readonly isRefused: (cause: Cause.Cause<E>) => boolean;
  readonly sizeOf: (item: Item) => number;
};

/**
 * Sends calls that come at about the same time in one statement, so that they share a round trip and a commit. A call
 * that comes alone does not wait for others: only those that find two statements under way do. No call can fail because
 * of what another one brings along: what is refused together is sent again one by one.
 */
export function makeGather<Item, Answer, E>(options: GatherOptions<Item, Answer, E>) {
  type OwnLane = Lane<Item, Answer, E>;
  type OwnCall = Call<Item, Answer, E>;
  const { isRefused, send, sizeOf } = options;
  /** Only of the keys that have something waiting or under way. */
  const lanes = new Map<string, OwnLane>();

  function laneOf(key: string): OwnLane {
    const known = lanes.get(key);
    if (known !== undefined) {
      return known;
    }
    const lane: OwnLane = { waiting: [], inFlight: 0, isScheduled: false, timer: undefined };
    lanes.set(key, lane);
    return lane;
  }

  function take(lane: OwnLane): ReadonlyArray<OwnCall> {
    let size = 0;
    const end = lane.waiting.findIndex((call, i) => {
      size += sizeOf(call.item);
      return i === MAX_TOGETHER || (i > 0 && size > MAX_SIZE);
    });
    return lane.waiting.splice(0, end === -1 ? lane.waiting.length : end);
  }

  function sendNext(key: string, lane: OwnLane, caller: Fiber.Fiber<unknown, unknown>): void {
    const calls = take(lane);
    if (calls.length === 0) {
      return;
    }
    const [first] = calls;
    if (first !== undefined && calls.length === 1) {
      // By itself, which spares it a fiber.
      first.resume(sendAlone(key, first.item, caller));
      return;
    }
    const flight: Flight = { fiber: undefined, callers: calls.length };
    calls.forEach((call) => {
      call.flight = flight;
    });
    lane.inFlight++;
    const sending = Effect.exit(
      send(
        key,
        calls.map((call) => call.item),
      ),
    ).pipe(
      Effect.flatMap((exit) => answer(key, calls, exit)),
      Effect.ensuring(
        Effect.sync(() => {
          lane.inFlight--;
          advance(key, lane, caller);
        }),
      ),
    );
    flight.fiber = Effect.runForkWith(caller.context)(sending);
  }

  /** For the fiber of the caller. */
  function sendAlone(key: string, item: Item, caller: Fiber.Fiber<unknown, unknown>): Effect.Effect<Answer, E> {
    return Effect.suspend(() => {
      const lane = laneOf(key);
      lane.inFlight++;
      return Effect.onExit(
        Effect.map(send(key, [item]), ([value]) => value as Answer),
        () =>
          Effect.sync(() => {
            lane.inFlight--;
            advance(key, lane, caller);
          }),
      );
    });
  }

  function answer(
    key: string,
    calls: ReadonlyArray<OwnCall>,
    exit: Exit.Exit<ReadonlyArray<Answer>, E>,
  ): Effect.Effect<void> {
    if (Exit.isSuccess(exit)) {
      return Effect.sync(() => {
        calls.forEach(({ resume }, i) => {
          const value = exit.value[i];
          resume(value === undefined ? Effect.die('a call sent with others got no answer') : Effect.succeed(value));
        });
      });
    }
    if (calls.length === 1 || !isRefused(exit.cause)) {
      return Effect.sync(() => {
        calls.forEach(({ resume }) => resume(Effect.failCause(exit.cause)));
      });
    }
    return Effect.forEach(
      calls,
      (call) => Effect.flatMap(Effect.exit(send(key, [call.item])), (single) => answer(key, [call], single)),
      { concurrency: SINGLE_CONCURRENCY, discard: true },
    );
  }

  /** Sends what has gathered if there is room for it, or once it has waited for long enough. */
  function advance(key: string, lane: OwnLane, caller: Fiber.Fiber<unknown, unknown>): void {
    if (lane.waiting.length === 0) {
      lane.timer?.interruptUnsafe();
      lane.timer = undefined;
      if (lane.inFlight === 0 && !lane.isScheduled) {
        lanes.delete(key);
      }
      return;
    }
    if (lane.inFlight < MAX_IN_FLIGHT) {
      sendNext(key, lane, caller);
      advance(key, lane, caller);
      return;
    }
    lane.timer ??= Effect.runForkWith(caller.context)(
      Effect.andThen(
        Effect.sleep(MAX_WAIT_MS),
        Effect.sync(() => {
          lane.timer = undefined;
          sendNext(key, lane, caller);
          advance(key, lane, caller);
        }),
      ),
    );
  }

  return (key: string, item: Item): Effect.Effect<Answer, E> =>
    Effect.withFiber((caller) =>
      Effect.callback<Answer, E>((resume) => {
        const lane = laneOf(key);
        const call: OwnCall = { item, resume, flight: undefined };
        lane.waiting.push(call);
        if (!lane.isScheduled) {
          lane.isScheduled = true;
          // Those that are ready to run get their turn first, and may bring more.
          caller.currentDispatcher.scheduleTask(() => {
            lane.isScheduled = false;
            advance(key, lane, caller);
          }, 0);
        }
        return Effect.sync(() => {
          const { flight } = call;
          if (flight === undefined) {
            lane.waiting = lane.waiting.filter((other) => other !== call);
            return;
          }
          flight.callers--;
          if (flight.callers === 0) {
            // Nobody waits for it any more, and it may be stuck on a connection.
            flight.fiber?.interruptUnsafe();
          }
        });
      }),
    );
}
