import { Effect } from 'effect';
import type { Layer, Scope } from 'effect';
import type { QueueBackend } from '../../backend/queue-backend.service.ts';

/** What a test runner has to know how to check. Vitest, Bun and Jest do, and so does the package `expect`. */
export type Matchers = {
  readonly not: Matchers;
  readonly toBe: (expected: unknown) => void;
  readonly toBeGreaterThan: (expected: number) => void;
  readonly toBeGreaterThanOrEqual: (expected: number) => void;
  readonly toBeInstanceOf: (expected: new (...args: ReadonlyArray<never>) => unknown) => void;
  readonly toBeLessThan: (expected: number) => void;
  readonly toBeLessThanOrEqual: (expected: number) => void;
  readonly toBeUndefined: () => void;
  readonly toContain: (expected: unknown) => void;
  readonly toContainEqual: (expected: unknown) => void;
  readonly toEqual: (expected: unknown) => void;
  readonly toHaveLength: (expected: number) => void;
  readonly toHaveProperty: (property: string) => void;
  readonly toMatch: (expected: RegExp | string) => void;
  readonly toMatchObject: (expected: object) => void;
};

type Patterns = {
  readonly any: (type: unknown) => unknown;
  readonly arrayContaining: (expected: ReadonlyArray<unknown>) => unknown;
  readonly objectContaining: (expected: object) => unknown;
  readonly stringContaining: (expected: string) => unknown;
};

/** The functions of a test runner that the suite is written with. */
export type TestRunner = {
  readonly describe: (title: string, body: () => void) => unknown;
  readonly it: (title: string, body: () => Promise<void>, timeoutMs: number) => unknown;
  readonly expect: ((actual: unknown) => unknown) & Record<keyof Patterns, unknown>;
};

/** What a part of the suite needs. `R` is what its layer provides besides the backend. */
export type Suite<R = never> = {
  /** The backend, in the titles of the tests. */
  readonly name: string;
  readonly describe: TestRunner['describe'];
  /** One test, with a backend of its own from `layer`. It fails if it takes over `timeoutMs`. */
  readonly it: (
    title: string,
    body: Effect.Effect<void, unknown, QueueBackend | Scope.Scope | R>,
    timeoutMs: number,
  ) => void;
};

let current: TestRunner['expect'] | undefined;

/** Makes `expect` below the one of a test runner. There is one runner in a process. */
export function useExpect(ofRunner: TestRunner['expect']): void {
  current = ofRunner;
}

function ofRunner(): ((actual: unknown) => Matchers) & Patterns {
  if (current === undefined) {
    throw new Error('No test runner was given');
  }
  return current as ((actual: unknown) => Matchers) & Patterns;
}

/** The `expect` of whichever test runner the suite runs in. */
export const expect: ((actual: unknown) => Matchers) & Patterns = Object.assign(
  (actual: unknown) => ofRunner()(actual),
  {
    any: (type: unknown) => ofRunner().any(type),
    arrayContaining: (expected: ReadonlyArray<unknown>) => ofRunner().arrayContaining(expected),
    objectContaining: (expected: object) => ofRunner().objectContaining(expected),
    stringContaining: (expected: string) => ofRunner().stringContaining(expected),
  },
);

export function makeSuite<R>(
  name: string,
  layer: Layer.Layer<QueueBackend | R, unknown>,
  { describe, expect: expectOfRunner, it }: TestRunner,
): Suite<R> {
  if (typeof expectOfRunner !== 'function') {
    throw new TypeError('testQueueBackend needs the expect of the test runner. Under bun test, take it from bun:test');
  }
  useExpect(expectOfRunner);
  return {
    name,
    describe,
    it: (title, body, timeoutMs) => {
      // The body's own scope closes first, so whatever it forked stops while the backend is still there.
      const test = body.pipe(Effect.scoped, Effect.provide(layer), Effect.timeout(timeoutMs));
      it(title, async () => await Effect.runPromise(test), timeoutMs + CLOSING_MS);
    },
  };
}

/** The time that closing a backend may take, on top of a test's own. */
const CLOSING_MS = 5_000;

export function uniqueQueueName(prefix: string): string {
  return `${prefix}-${crypto.randomUUID()}`;
}
