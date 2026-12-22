export const MAX_JOB_ID_LENGTH = 512;

/**
 * Why `id` cannot be a job id, or undefined when it can. An id has to be storable by every backend: Postgres text
 * holds no NUL character, and a row of its primary key index is capped near 2,700 bytes.
 */
export function invalidJobId(id: string): string | undefined {
  if (typeof id !== 'string' || id.length === 0 || !id.isWellFormed()) {
    return 'jobId must be a non-empty, well-formed string';
  }
  if (id.length > MAX_JOB_ID_LENGTH) {
    return `jobId must be at most ${MAX_JOB_ID_LENGTH} characters, got ${id.length}`;
  }
  if (id.includes('\u0000')) {
    return 'jobId must not contain a NUL character';
  }
  return undefined;
}

/** A UUIDv7: time-ordered, so generated ids sort by creation time. */
export function generateJobId(now: number = Date.now()): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  let timestamp = now;
  for (let i = 5; i >= 0; i--) {
    bytes[i] = timestamp % 256;
    timestamp = Math.floor(timestamp / 256);
  }
  bytes[6] = 0x70 | ((bytes[6] ?? 0) & 0x0f);
  bytes[8] = 0x80 | ((bytes[8] ?? 0) & 0x3f);
  const hex = Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('');
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}
