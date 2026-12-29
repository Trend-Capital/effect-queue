// The grammar of topics on the store. A topic is segments joined by dots. In a pattern a segment can be `*`, any one
// segment, or at the end `>`, one or more.

const LONGEST_TOPIC = 512;
/** Topics of the relay itself. No wildcard matches them, and no topic of an application can start with it. */
export const INTERNAL = '$';

/** Percent-encodes whatever could be mistaken for the grammar. The empty string becomes a lone `%`. */
export function encodeSegment(value: string): string {
  return value === ''
    ? '%'
    : encodeURIComponent(value.toWellFormed()).replace(
        /[.!~*'()]/g,
        (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`,
      );
}

export function decodeSegment(segment: string): string {
  return segment === '%' ? '' : decodeURIComponent(segment);
}

/** Why the store cannot take `pattern`, or undefined when it can. */
export function invalidPattern(pattern: string): string | undefined {
  if (pattern.split('.').includes('')) {
    return `a list for the end of the topic must have at least one value, got ${pattern}`;
  }
  return pattern.length > LONGEST_TOPIC
    ? `a topic must have at most ${LONGEST_TOPIC} characters, got ${pattern.length}`
    : undefined;
}

/**
 * Where a pattern has its wildcards, `-*-` for `jobs.*.progress`, or undefined if it has none. However many patterns there
 * are, they have few shapes, and for each shape a topic has one pattern that can match it. So finding the subscribers of a
 * topic takes one lookup per shape, not one comparison per pattern.
 */
export function shapeOf(pattern: string): string | undefined {
  if (!pattern.includes('*') && !pattern.endsWith('>')) {
    return undefined;
  }
  return pattern
    .split('.')
    .map((segment) => (segment === '*' || segment === '>' ? segment : '-'))
    .join('');
}

/** The one pattern of this shape that matches the topic, if there can be one. */
export function patternOfShape(shape: string, segments: ReadonlyArray<string>): string | undefined {
  const isOpen = shape.endsWith('>');
  if (isOpen ? segments.length < shape.length : segments.length !== shape.length) {
    return undefined;
  }
  let pattern = '';
  for (let i = 0; i < shape.length; i++) {
    const kind = shape[i];
    pattern += `${i === 0 ? '' : '.'}${kind === '-' ? segments[i] : kind}`;
  }
  return pattern;
}

/** What the topics that match a pattern with wildcards start with. */
export function literalPrefix(pattern: string): string {
  return /^[^*>]*/.exec(pattern)?.[0] ?? '';
}

/** A regular expression, in the syntax that Postgres shares with JavaScript, for the topics that match a pattern. */
export function patternRegex(pattern: string): string {
  const segments = pattern
    .split('.')
    .map((segment) => (segment === '*' ? '[^.]+' : segment === '>' ? '.+' : segment.replaceAll('$', '\\$')));
  return `^${segments.join('\\.')}$`;
}

/** The size of a text in UTF-8. */
export function utf8Length(text: string): number {
  return ENCODER.encode(text).length;
}

const ENCODER = new TextEncoder();
