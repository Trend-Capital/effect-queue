import { Effect, Metric } from 'effect';

/** Adds `amount` to a counter under `attributes`. */
export function count(
  metric: Metric.Metric<number, unknown>,
  attributes: Readonly<Record<string, string>>,
  amount = 1,
): Effect.Effect<void> {
  return amount === 0 ? Effect.void : Metric.update(Metric.withAttributes(metric, attributes), amount);
}
