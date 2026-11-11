import { describe, expect, it } from 'bun:test';
import { Effect, Option } from 'effect';
import { fromTraceContext, toTraceContext } from './trace-context.util.ts';

describe('trace context', () => {
  it('round-trips a span through a traceparent', async () => {
    const span = await Effect.runPromise(Effect.currentSpan.pipe(Effect.withSpan('dispatch')));
    const decoded = Option.getOrThrow(fromTraceContext(toTraceContext(span)));
    expect(decoded.traceId).toBe(span.traceId);
    expect(decoded.spanId).toBe(span.spanId);
    expect(decoded.sampled).toBe(true);
  });

  it('ignores a missing or malformed traceparent', () => {
    expect(Option.isNone(fromTraceContext(undefined))).toBe(true);
    expect(Option.isNone(fromTraceContext(''))).toBe(true);
    expect(Option.isNone(fromTraceContext('not-a-traceparent'))).toBe(true);
  });
});
