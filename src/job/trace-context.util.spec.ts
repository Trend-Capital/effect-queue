import { describe, expect, it } from '@effect/vitest';
import { Effect, Option, Tracer } from 'effect';
import { fromTraceContext, toTraceContext } from './trace-context.util.ts';

describe('trace context', () => {
  it.effect('round-trips a span through a traceparent', () =>
    Effect.gen(function* () {
      const span = yield* Effect.currentSpan.pipe(Effect.withSpan('dispatch'));
      const decoded = Option.getOrThrow(fromTraceContext(toTraceContext(span)));
      expect(decoded.traceId).toBe(span.traceId);
      expect(decoded.spanId).toBe(span.spanId);
      expect(decoded.sampled).toBe(true);
    }),
  );

  it.effect('encodes a span as a version-00 W3C traceparent', () =>
    Effect.gen(function* () {
      const span = yield* Effect.currentSpan.pipe(Effect.withSpan('dispatch'));
      expect(toTraceContext(span)).toMatch(/^00-[0-9a-f]{32}-[0-9a-f]{16}-01$/);
      expect(toTraceContext(span)).toBe(`00-${span.traceId}-${span.spanId}-01`);
    }),
  );

  it.effect('keeps an unsampled span unsampled', () =>
    Effect.gen(function* () {
      const span = yield* Effect.currentSpan.pipe(Effect.withSpan('dispatch', { sampled: false }));
      expect(span.sampled).toBe(false);
      const traceContext = toTraceContext(span);
      expect(traceContext.endsWith('-00')).toBe(true);
      expect(Option.getOrThrow(fromTraceContext(traceContext)).sampled).toBe(false);
    }),
  );

  it.effect('round-trips a nested span as itself, not as its parent', () =>
    Effect.gen(function* () {
      const [parent, child] = yield* Effect.gen(function* () {
        const outer = yield* Effect.currentSpan;
        const inner = yield* Effect.currentSpan.pipe(Effect.withSpan('dispatch'));
        return [outer, inner] as const;
      }).pipe(Effect.withSpan('http.request'));
      const decoded = Option.getOrThrow(fromTraceContext(toTraceContext(child)));
      expect(decoded.traceId).toBe(parent.traceId);
      expect(decoded.spanId).toBe(child.spanId);
      expect(decoded.spanId).not.toBe(parent.spanId);
    }),
  );

  it('decodes a traceparent written by another tracer as an external span', () => {
    const decoded = Option.getOrThrow(fromTraceContext('00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'));
    expect(decoded._tag).toBe('ExternalSpan');
    expect(decoded.traceId).toBe('0af7651916cd43dd8448eb211c80319c');
    expect(decoded.spanId).toBe('b7ad6b7169203331');
    expect(decoded.sampled).toBe(true);
    expect(Option.getOrThrow(fromTraceContext('00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00')).sampled).toBe(
      false,
    );
  });

  it('encodes an external span, padding a short trace id', () => {
    const external = Tracer.externalSpan({ traceId: 'abc123', spanId: 'b7ad6b7169203331' });
    // toTraceContext takes any span shape that carries ids; an external one has no parent to read.
    const traceContext = toTraceContext({ ...external, parent: Option.none() } as unknown as Tracer.Span);
    expect(traceContext).toBe(`00-${'abc123'.padStart(32, '0')}-b7ad6b7169203331-01`);
    expect(Option.getOrThrow(fromTraceContext(traceContext)).spanId).toBe('b7ad6b7169203331');
  });

  it.each([
    ['an unknown version', '01-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01'],
    ['a short trace id', '00-0af7651916cd43dd-b7ad6b7169203331-01'],
    ['a short span id', '00-0af7651916cd43dd8448eb211c80319c-b7ad6b71-01'],
    ['upper-case hex', '00-0AF7651916CD43DD8448EB211C80319C-B7AD6B7169203331-01'],
    ['an all-zero trace id', '00-00000000000000000000000000000000-b7ad6b7169203331-01'],
    ['an all-zero span id', '00-0af7651916cd43dd8448eb211c80319c-0000000000000000-01'],
    ['missing flags', '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331'],
    ['an extra field', '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01-ff'],
    ['non-hex flags', '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-zz'],
    ['surrounding whitespace only', '   '],
  ])('ignores a traceparent with %s', (_, traceContext) => {
    expect(Option.isNone(fromTraceContext(traceContext))).toBe(true);
  });

  it('ignores a missing or malformed traceparent', () => {
    expect(Option.isNone(fromTraceContext(undefined))).toBe(true);
    expect(Option.isNone(fromTraceContext(''))).toBe(true);
    expect(Option.isNone(fromTraceContext('not-a-traceparent'))).toBe(true);
  });
});
