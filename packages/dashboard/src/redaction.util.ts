import type { Redact, RedactedPart } from './dashboard-options.type.ts';

export const REDACTED = '[redacted]';
const FAILED = '[left out: the redact function failed]';

/** The fields whose values are not shown unless `redact` says otherwise. */
export const DEFAULT_REDACTED_FIELDS: ReadonlyArray<string> = [
  'password',
  'passwd',
  'secret',
  'clientSecret',
  'token',
  'accessToken',
  'refreshToken',
  'idToken',
  'apiKey',
  'privateKey',
  'authorization',
  'cookie',
  'cardNumber',
  'cvv',
  'cvc',
  'ssn',
];

/** One `Redact` for every form of the option. One that throws hides the value. */
export function makeRedact(option: ReadonlyArray<string> | Redact | false = DEFAULT_REDACTED_FIELDS): Redact {
  if (option === false) {
    return (value) => value;
  }
  const fields = new Set(typeof option === 'function' ? [] : option.map(normalize));
  const redact: Redact = typeof option === 'function' ? option : (value) => redactFields(value, fields);
  return (value, context) => {
    try {
      return redact(value, context);
    } catch {
      return FAILED;
    }
  };
}

/** `access_token`, `access-token` and `accessToken` are one name. */
function normalize(field: string): string {
  return field.toLowerCase().replaceAll(/[_-]/g, '');
}

function redactFields(value: unknown, fields: ReadonlySet<string>): unknown {
  if (Array.isArray(value)) {
    return value.map((item) => redactFields(item, fields));
  }
  if (typeof value !== 'object' || value === null) {
    return value;
  }
  // `fromEntries` defines each field, also one named `__proto__`.
  return Object.fromEntries(
    Object.entries(value).map(([field, item]) => [
      field,
      fields.has(normalize(field)) ? REDACTED : redactFields(item, fields),
    ]),
  );
}

export type Redactor = ReturnType<typeof makeRedactor>;

/** `redact` for the values of one job. */
export function makeRedactor(redact: Redact, queue: string, name: string | undefined) {
  const text = (value: string, part: RedactedPart): string => {
    const redacted = redact(value, { queue, part, name });
    return typeof redacted === 'string' ? redacted : redacted === undefined ? '' : JSON.stringify(redacted);
  };
  return {
    /** A stored JSON text, decoded and redacted. What is not JSON is taken for a text. */
    json: (stored: string, part: RedactedPart): unknown => redact(parse(stored), { queue, part, name }),
    text,
    optionalText: (value: string | undefined, part: RedactedPart): string | undefined =>
      value === undefined ? undefined : text(value, part),
    metadata: (value: Readonly<Record<string, string>> | undefined): Readonly<Record<string, string>> | undefined => {
      const redacted = value === undefined ? undefined : redact(value, { queue, part: 'metadata', name });
      return typeof redacted === 'object' && redacted !== null
        ? Object.fromEntries(Object.entries(redacted).map(([field, item]) => [field, String(item)]))
        : undefined;
    },
  };
}

export function parse(stored: string): unknown {
  try {
    return JSON.parse(stored);
  } catch {
    return stored;
  }
}
