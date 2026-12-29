import { Effect, Schema, SchemaIssue, SchemaTransformation } from 'effect';
import type { StandardSchema } from 'effect';

/** What a value is once it was JSON: `never` where it is something else then, or nothing. */
type AsJson<T> = T extends string | number | boolean | null | undefined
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

/**
 * A payload or result that a schema of zod, valibot, arktype or any other library with a
 * [Standard Schema](https://standardschema.dev) checks: when the job is dispatched, and again when it runs. It checks what is
 * stored, so the JSON of the value. So a date is `z.coerce.date()`, which takes the text that a `Date` turns into.
 */
export function fromStandardSchema<S extends StandardSchema.StandardSchemaV1>(
  schema: S,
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
