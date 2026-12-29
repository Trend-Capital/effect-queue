import { Effect, Option, Tracer } from 'effect';
// From their own modules: `effect/http` would load Effect's whole HTTP client and server in every app.
import * as Headers from 'effect/http/Headers';
import * as HttpTraceContext from 'effect/http/HttpTraceContext';

/** Encodes a span as a W3C `traceparent`, the form a job stores its dispatching span in. */
export function toTraceContext(span: Tracer.Span): string {
  return HttpTraceContext.toHeaders(span)['traceparent'] ?? '';
}

/** Decodes a stored `traceparent`. Anything that is not a valid W3C version-00 header yields none. */
export function fromTraceContext(traceContext: string | undefined): Option.Option<Tracer.ExternalSpan> {
  if (traceContext === undefined || traceContext === '') {
    return Option.none();
  }
  return HttpTraceContext.w3c(Headers.fromInput({ traceparent: traceContext }));
}

/**
 * The current span as jobs store it, or undefined outside a span. Also undefined without a tracer: there is no trace to
 * continue then, and storing one would only cost memory.
 */
export const currentTraceContext: Effect.Effect<string | undefined> = Effect.flatMap(Effect.tracer, (tracer) =>
  tracer === Tracer.nativeTracer
    ? Effect.undefined
    : Effect.map(Effect.option(Effect.currentSpan), (span) =>
        Option.isSome(span) ? toTraceContext(span.value) : undefined,
      ),
);
