const encoder = new TextEncoder();
/** Room for the note that a text was cut. */
const NOTE_BYTES = 40;

/**
 * `text`, or as much of its start as fits in `maxBytes` of UTF-8 together with a note that says how much was cut. It
 * never cuts through a character.
 */
export function cutText(text: string, maxBytes: number): string {
  // A UTF-16 unit takes 3 bytes at most, so nearly every text is known to fit without encoding it.
  if (text.length * 3 <= maxBytes || encoder.encodeInto(text, new Uint8Array(maxBytes)).read === text.length) {
    return text;
  }
  const { read } = encoder.encodeInto(text, new Uint8Array(Math.max(0, maxBytes - NOTE_BYTES)));
  return `${text.slice(0, read)}… [${text.length - read} characters cut]`;
}

/** How many bytes of UTF-8 a text takes. */
export function byteLength(text: string): number {
  return encoder.encode(text).length;
}
