import { Formatter, Schema } from 'effect';
import type { Duration, Result } from 'effect';
import { toMillis } from '../job/job-options.util.ts';
import { decodeSegment, encodeSegment } from './topic.util.ts';

const SEGMENT = /^(?:[A-Za-z0-9_:-]+|\{([A-Za-z_][A-Za-z0-9_]*)(\+?)\})$/;

type Merge<T> = { readonly [K in keyof T]: T[K] };

type SegmentParams<Segment extends string> = Segment extends `{${infer Name}+}`
  ? { readonly [K in Name]: readonly [string, ...ReadonlyArray<string>] }
  : Segment extends `{${infer Name}}`
    ? { readonly [K in Name]: string }
    : unknown;

type RawParams<Name extends string> = Name extends `${infer Segment}.${infer Rest}`
  ? SegmentParams<Segment> & RawParams<Rest>
  : SegmentParams<Name>;

/** What stands for the `{parameters}` in a topic's name: `{ id: string }` for `jobs.{id}.progress`. */
export type TopicParams<Name extends string> = Merge<RawParams<Name>>;

type ParamInputs<Params> = {
  readonly [K in keyof Params]: Params[K] extends string
    ? string | number
    : readonly [string | number, ...ReadonlyArray<string | number>];
};

/**
 * What a message is about, and what it carries. `Open` are the parameters without a value: a topic is published to when it
 * has none, and a subscription to one that has some gets the messages for every value of them.
 */
export type Topic<Params, P extends TopicSchema, Open extends keyof Params = keyof Params> = {
  readonly name: string;
  readonly payload: P;
  /** The topic on the store, with a wildcard for each open parameter. */
  readonly pattern: string;
  readonly open: ReadonlyArray<Open>;
  /** How long its last message is kept for new subscribers; 0 for not at all. */
  readonly retainMs: number;
  /** The topic with values for these parameters. Any text will do; it is encoded. */
  readonly with: <const Given extends Partial<Pick<ParamInputs<Params>, Open>>>(
    params: Given & { readonly [K in Exclude<keyof Given, Open>]: never },
  ) => Topic<Params, P, Exclude<Open, keyof Given>>;
  /** The parameters in a topic of the store that matches this one. */
  readonly paramsOf: (topic: string) => Params;
  readonly encode: (payload: P['Type']) => Result.Result<string, Schema.SchemaError>;
  readonly decode: (data: string) => Result.Result<P['Type'], Schema.SchemaError>;
};

/** A payload is encoded and decoded in one go, so its schema can need no services. */
export type TopicSchema = Schema.ConstraintCodec<unknown, unknown>;

export type TopicOptions<P extends TopicSchema> = {
  readonly payload: P;
  /**
   * Keeps the last message for this long as the topic's retained value, which every new subscriber gets first. Without it a
   * message only reaches those who are subscribed when it is published.
   */
  readonly retain?: Duration.Input | undefined;
};

/**
 * Defines a topic: dot-separated segments, some of them `{parameters}`. A last segment `{name+}` stands for one or more.
 *
 * ```ts
 * const Progress = Topic.make('jobs.{id}.progress', { payload: Schema.Number, retain: '1 hour' });
 * ```
 */
export function make<const Name extends string, P extends TopicSchema>(
  name: Name,
  options: TopicOptions<P>,
): Topic<TopicParams<Name>, P> {
  type Params = TopicParams<Name>;
  const parts = name.split('.').map((segment, i, segments) => {
    const match = SEGMENT.exec(segment);
    if (match === null || (match[2] === '+' && i < segments.length - 1)) {
      throw new RangeError(
        `Topic ${Formatter.format(name)}: a segment is letters, digits, "_", "-" and ":", or a {parameter}, and only the last can be {many+}`,
      );
    }
    return match[1] === undefined ? { text: segment } : { param: match[1], isRest: match[2] === '+' };
  });
  const names = parts.flatMap((part) => (part.param === undefined ? [] : [part.param]));
  if (new Set(names).size < names.length) {
    throw new RangeError(`Topic ${Formatter.format(name)}: a parameter is there twice`);
  }
  const retainMs = options.retain === undefined ? 0 : (toMillis(options.retain) ?? Number.NaN);
  if (options.retain !== undefined && !(retainMs >= 1)) {
    throw new RangeError(
      `Topic ${Formatter.format(name)}: retain must be a finite duration of at least 1ms, got ${Formatter.format(options.retain)}`,
    );
  }
  // fromJsonString over the JSON codec: one schema that parses, decodes, encodes and serialises the message.
  const json = Schema.fromJsonString(Schema.toCodecJson(options.payload));
  const encode = Schema.encodeUnknownResult(json) as (payload: P['Type']) => Result.Result<string, Schema.SchemaError>;
  const decode = Schema.decodeUnknownResult(json) as (data: string) => Result.Result<P['Type'], Schema.SchemaError>;

  type Given = Readonly<Record<string, string | number | ReadonlyArray<string | number>>>;

  function build<Open extends keyof Params>(given: Given): Topic<Params, P, Open> {
    const pattern = parts
      .map(({ isRest, param, text }) => {
        const value = param === undefined ? undefined : given[param];
        if (param === undefined) {
          return text;
        }
        if (value === undefined) {
          return isRest ? '>' : '*';
        }
        return [value]
          .flat()
          .map((item) => encodeSegment(String(item)))
          .join('.');
      })
      .join('.');
    return {
      name,
      payload: options.payload,
      pattern,
      open: names.filter((param): param is Open & string => given[param] === undefined),
      retainMs,
      with: (params) => build({ ...given, ...(params as Given) }),
      paramsOf: (topic) => {
        const segments = topic.split('.');
        const found = parts.flatMap(({ isRest, param }, i) =>
          param === undefined
            ? []
            : [[param, isRest ? segments.slice(i).map(decodeSegment) : decodeSegment(segments[i] ?? '%')] as const],
        );
        return Object.fromEntries(found) as Params;
      },
      encode,
      decode,
    };
  }

  return build({});
}
