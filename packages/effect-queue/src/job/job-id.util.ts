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

const ID_ALPHABET = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz';
const TIME_LENGTH = 8;
const RANDOM_LENGTH = 14;
const randomBytes = new Uint8Array(1024);
let nextByte = randomBytes.length;

/**
 * A 22-character id that starts with its creation time, so generated ids sort by it. The rest is 83 random bits, more
 * than a UUIDv7 has, in 14 characters fewer: a store keeps an id several times over.
 */
export function generateJobId(now: number = Date.now()): string {
  let time = '';
  for (let left = now; time.length < TIME_LENGTH; left = Math.floor(left / ID_ALPHABET.length)) {
    time = ID_ALPHABET.charAt(left % ID_ALPHABET.length) + time;
  }
  let random = '';
  while (random.length < RANDOM_LENGTH) {
    if (nextByte === randomBytes.length) {
      crypto.getRandomValues(randomBytes);
      nextByte = 0;
    }
    // The 6-bit numbers 62 and 63 have no character, which charAt turns into nothing.
    random += ID_ALPHABET.charAt((randomBytes[nextByte++] ?? 0) & 63);
  }
  return time + random;
}
