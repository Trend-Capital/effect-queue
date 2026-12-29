import { Effect, Schema, SchemaIssue, SchemaTransformation } from 'effect';
import type { StandardSchema } from 'effect';

/** What a value is once it was JSON: `never` where it is something else then, or nothing. In a list `undefined` turns into null. */
type AsJson<T> =
  T extends ReadonlyArray<infer Item>
    ? undefined extends Item
      ? unknown extends Item
        ? T
        : never
      : { [Key in keyof T]: AsJson<T[Key]> }
    : AsJsonPart<T>;

type AsJsonPart<T> = T extends string | number | boolean | null | undefined
  ? T
  : T extends
        | bigint
        | symbol
        | Date
        | RegExp
        | Error
        | ReadonlyMap<unknown, unknown>
        | ReadonlySet<unknown>
        | ((...args: never) => unknown)
    ? never
    : T extends object
      ? { [Key in keyof T]: AsJson<T[Key]> }
      : T;

type Problem<T> = undefined extends T
  ? unknown extends T
    ? []
    : [problem: 'undefined is not JSON: use null']
  : [T] extends [AsJson<T>]
    ? []
    : [problem: 'something in this type is not the same after JSON, such as a Date: use a string'];

/**
 * A payload or result that is typed and not checked: what `JSON.stringify` makes of it is stored. For the types that an app has
 * already. A type that JSON changes, such as one with a `Date` in it, is a type error.
 */
export function json<T>(..._problem: Problem<T>): Schema.Codec<T, unknown> {
  return Schema.Any as Schema.Codec<T, unknown>;
}

/** What is stored of a value: JSON calls `toJSON`, which a `Date` has. */
type Stored<T> = T extends string | number | boolean | null | undefined
  ? T
  : T extends { readonly toJSON: (...args: never) => infer Json }
    ? Json
    : T extends object
      ? { [Key in keyof T]: Stored<T[Key]> }
      : T;

type OneWay<S extends StandardSchema.StandardSchemaV1> = [
  Stored<StandardSchema.StandardSchemaV1.InferOutput<S>>,
] extends [StandardSchema.StandardSchemaV1.InferInput<S>]
  ? []
  : [problem: 'the schema does not take what it makes, as JSON: a z.date() has to be a z.coerce.date()'];

/**
 * A payload or result that a schema of zod, valibot, arktype or any other library with a
 * [Standard Schema](https://standardschema.dev) checks: when the job is dispatched, and again when it runs. It checks what is
 * stored, so the JSON of the value. So a date is `z.coerce.date()`, which takes the text that a `Date` turns into, and a schema that
 * makes something it does not take itself, such as `z.string().transform(Number)`, is a type error.
 */
export function fromStandardSchema<S extends StandardSchema.StandardSchemaV1>(
  schema: S,
  ..._problem: OneWay<S>
): Schema.Codec<StandardSchema.StandardSchemaV1.InferOutput<S>, unknown> {
  type Output = StandardSchema.StandardSchemaV1.InferOutput<S>;
  const validate = (value: unknown): Effect.Effect<Output, SchemaIssue.Issue> =>
    Effect.gen(function* () {
      const outcome = schema['~standard'].validate(value);
      const result = outcome instanceof Promise ? yield* Effect.promise(async () => await outcome) : outcome;
      return result.issues === undefined
        ? (result.value as Output)
        : yield* Effect.fail(new SchemaIssue.InvalidValue({ message: result.issues.map(describeIssue).join('; ') }));
    });
  const checked = SchemaTransformation.transformEffect<Output, unknown>({
    decode: validate,
    encode: (value) => Effect.as(validate(toJson(value)), value),
  });
  return Schema.Any.pipe(Schema.decodeTo(Schema.Any as Schema.Codec<Output>, checked));
}

/** What will be read of `value`. */
function toJson(value: unknown): unknown {
  const text = JSON.stringify(value) as string | undefined;
  return text === undefined ? undefined : JSON.parse(text);
}

function describeIssue({ message, path = [] }: StandardSchema.StandardSchemaV1.Issue): string {
  const place = path.map((part) => String(typeof part === 'object' ? part.key : part)).join('.');
  return place === '' ? message : `${place}: ${message}`;
}
