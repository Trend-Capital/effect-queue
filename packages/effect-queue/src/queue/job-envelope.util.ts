/**
 * The job type name in `data`, the stored payload of a job from a group: `{"name": ..., "payload": ...}`. Undefined
 * for anything else, such as a job a plain queue stored.
 */
export function envelopeName(data: string): string | undefined {
  let value: unknown;
  try {
    value = JSON.parse(data);
  } catch {
    return undefined;
  }
  if (typeof value !== 'object' || value === null || !Object.hasOwn(value, 'payload')) {
    return undefined;
  }
  const name: unknown = Reflect.get(value, 'name');
  return typeof name === 'string' ? name : undefined;
}
