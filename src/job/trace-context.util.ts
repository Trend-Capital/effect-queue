import { Option } from 'effect';
import type { Tracer } from 'effect';
import { Headers, HttpTraceContext } from 'effect/http';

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
