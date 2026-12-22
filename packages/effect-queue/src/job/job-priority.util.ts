/** The Redis score is `priority * 2^32 + sequence`, which this keeps exact in a double for 2^32 jobs per queue. */
export const MAX_PRIORITY = 2 ** 21 - 1;

/** Why `priority` cannot be a job's priority, or undefined when it can. */
export function invalidPriority(priority: number): string | undefined {
  return Number.isInteger(priority) && priority >= 0 && priority <= MAX_PRIORITY
    ? undefined
    : `priority must be an integer in [0, ${MAX_PRIORITY}], got ${priority}`;
}
