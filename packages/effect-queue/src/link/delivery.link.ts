import { Effect, Fiber } from 'effect';
import type { Scope } from 'effect';
import { reporterQueue, standInQueue } from '../backend/link.util.ts';
import type { QueueBackendError, QueueBackendShape } from '../backend/queue-backend.service.ts';
import { STORE_GRACE_MS } from '../worker/internal.worker.ts';
import { ask, IDENTITY, identityOf, LINK_TIMING, orElse, pauseAfter } from './internal.link.ts';
import type { Link, LinkedStore, LinkTiming } from './internal.link.ts';
import { reportChildren } from './report.link.ts';
import { sendChildren } from './send.link.ts';

const CONCURRENCY = 20;
/** A stand-in or a reporter ends by what it was made for, however often its holders crash. */
const NEVER_TOO_OFTEN = 1_000_000_000;

/** Kept with the stand-ins for a store: which one it was when last seen. */
const PEER_GROUP = 'peer';

/**
 * Takes the flows between each two of the stores from the one to the other, for as long as the scope is open. It fails for
 * nothing, and any number of programs can do it at once.
 */
export function deliverFlows(
  backends: ReadonlyMap<string, QueueBackendShape>,
  timing: LinkTiming = LINK_TIMING,
): Effect.Effect<void, never, Scope.Scope> {
  return Effect.gen(function* () {
    const stores = Array.from(backends, ([name, backend]): LinkedStore => ({ name, backend }));
    for (const parents of stores) {
      for (const children of stores.filter((store) => store !== parents)) {
        yield* Effect.acquireRelease(Effect.forkDetach(linkStores(parents, children, timing)), (fiber) =>
          // A batch is seen through. A store that does not answer does not keep the program from ending.
          Effect.timeoutOption(Fiber.interrupt(fiber), STORE_GRACE_MS),
        );
      }
    }
  });
}

function linkStores(parents: LinkedStore, children: LinkedStore, timing: LinkTiming): Effect.Effect<never> {
  const standIns = standInQueue(children.name);
  const whileSame = Effect.gen(function* () {
    const identity = yield* persistently(timing, identityOf(timing, parents));
    const reporters = reporterQueue(identity);
    const link: Link = { parents, children, standIns, identity, reporters, timing, concurrency: CONCURRENCY };
    // The sending ends by itself if the parents' store turns out to be another one.
    yield* Effect.raceAllFirst([sendChildren(link), reportChildren(link), sweep(link)]).pipe(Effect.scoped);
  });
  return Effect.forever(whileSame).pipe(Effect.annotateLogs({ parentStore: parents.name, childStore: children.name }));
}

/** Looks after what crashes have left, until the store of the parents is another one than it was. */
function sweep(link: Link): Effect.Effect<void> {
  const { children, identity, parents, reporters, standIns, timing } = link;
  const recover = (store: LinkedStore, queue: string) =>
    ask(timing, store, (backend) =>
      backend.recoverStalled(queue, { maxStalledCount: NEVER_TOO_OFTEN, intervalMs: timing.sweepMs }),
    );
  /** If the store of the children has lost its data, those that had not ended are to be sent again. */
  const checkPeer = Effect.gen(function* () {
    const peer = yield* identityOf(timing, children);
    const [known] = yield* ask(timing, parents, (backend) => backend.getState(standIns, PEER_GROUP, [IDENTITY]));
    if (known?.value === peer) {
      return;
    }
    if (known !== undefined) {
      yield* Effect.logWarning('The store of the children has lost its data; adding those again that had not ended');
      yield* parents.backend.promoteAll(standIns);
    }
    yield* ask(timing, parents, (backend) =>
      backend.putState(standIns, PEER_GROUP, {
        writes: [{ key: IDENTITY, value: peer, ifVersion: known?.version ?? 0 }],
      }),
    );
  });
  const isSame = Effect.map(identityOf(timing, parents), (now) => now === identity);
  // What goes wrong here is tried again next time, and that a store is down is said by those that need it now.
  const quietly = <A>(effect: Effect.Effect<A, QueueBackendError>, otherwise: A) =>
    orElse((cause) =>
      Effect.as(Effect.logDebug('Could not look after the flows between two stores', cause), otherwise),
    )(effect);
  const turn = Effect.gen(function* () {
    yield* quietly(Effect.asVoid(recover(parents, standIns)), undefined);
    yield* quietly(Effect.asVoid(recover(children, reporters)), undefined);
    yield* quietly(checkPeer, undefined);
    yield* Effect.sleep(timing.sweepMs);
    return yield* quietly(isSame, true);
  });
  return Effect.asVoid(Effect.repeat(turn, { while: (isStillSame) => isStillSame }));
}

function persistently<A>(timing: LinkTiming, effect: Effect.Effect<A, QueueBackendError>): Effect.Effect<A> {
  const attempt = (number: number): Effect.Effect<A> =>
    orElse((cause) => Effect.andThen(pauseAfter(timing, number, cause), attempt(number + 1)))(effect);
  return attempt(1);
}
