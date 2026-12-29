import { invalidJobId } from './job-id.util.ts';
import type { JobMetadata } from './job.type.ts';

const MAX_FIELDS = 32;
/** A field is part of a key on Redis, up to the colon before its value. */
const FIELD = /^[\w.-]{1,64}$/;

/** What `search` can find a job by, as a store sees it. */
export type JobTags = {
  readonly metadata?: JobMetadata | undefined;
  /** The fields of the metadata that are indexed. */
  readonly index?: ReadonlyArray<string> | undefined;
  /** The name of the job's type, if it is indexed. */
  readonly name?: string | undefined;
};

/** The field that a job's name is indexed under. No field of the metadata can have it. */
const NAME_FIELD = '';

/** Why the names of metadata fields cannot be used, or undefined when they can. */
export function invalidFields(fields: ReadonlyArray<string>): string | undefined {
  if (fields.length > MAX_FIELDS) {
    return `metadata can have at most ${MAX_FIELDS} fields, got ${fields.length}`;
  }
  const invalid = fields.find((field) => typeof field !== 'string' || !FIELD.test(field));
  return invalid === undefined
    ? undefined
    : `a metadata field is 1 to 64 letters, digits, underscores, dots and dashes, got ${JSON.stringify(invalid)}`;
}

/** Why `value` cannot be the value of a metadata field, or an indexed name, or undefined when it can. */
export function invalidMetadataValue(value: string): string | undefined {
  // As for an id, which has the same limits for the same reasons, but it can be empty.
  return value === '' ? undefined : invalidJobId(value)?.replace('jobId', 'it');
}

/** Why `metadata` cannot be stored, or undefined when it can. */
export function invalidMetadata(metadata: JobMetadata): string | undefined {
  const badField = invalidFields(Object.keys(metadata));
  if (badField !== undefined) {
    return badField;
  }
  for (const [field, value] of Object.entries(metadata)) {
    const badValue = invalidMetadataValue(value);
    if (badValue !== undefined) {
      return `metadata.${field}: ${badValue}`;
    }
  }
  return undefined;
}

/** The fields of `parts` that have a value, those of a later part over those of an earlier one. Undefined if none has. */
export function mergeMetadata(
  ...parts: ReadonlyArray<Readonly<Record<string, string | undefined>> | undefined>
): JobMetadata | undefined {
  const merged: Record<string, string> = {};
  let isEmpty = true;
  for (const part of parts) {
    for (const [field, value] of Object.entries(part ?? {})) {
      if (value !== undefined) {
        merged[field] = value;
        isEmpty = false;
      }
    }
  }
  return isEmpty ? undefined : merged;
}

/** The values that a job is indexed by: its indexed fields, and its name under the empty field. */
export function indexedValues({ index = [], metadata = {}, name }: JobTags): JobMetadata {
  const fields = index.filter((field) => metadata[field] !== undefined).map((field) => [field, metadata[field] ?? '']);
  return Object.fromEntries(name === undefined ? fields : [[NAME_FIELD, name], ...fields]) as JobMetadata;
}

/** The values that a job has to be indexed by for a search to find it. */
export function searchedValues({ metadata, name }: Pick<JobTags, 'metadata' | 'name'>): JobMetadata {
  return { ...(name === undefined ? {} : { [NAME_FIELD]: name }), ...metadata };
}

/**
 * A field and its value in one string, without the commas and semicolons that would end it where Redis stores it. It is
 * the name of an index too, so Lua never has to undo this.
 */
export function packTag(field: string, value: string): string {
  return `${field}:${value.replaceAll('%', '%25').replaceAll(',', '%2C').replaceAll(';', '%3B')}`;
}

/** A job's metadata and name as one string: `+tenant:acme,-source:import`, with a plus for what is indexed. */
export function packTags(tags: JobTags): string {
  const { index = [], metadata = {}, name } = tags;
  const fields = Object.entries(metadata).map(
    ([field, value]) => `${index.includes(field) ? '+' : '-'}${packTag(field, value)}`,
  );
  return (name === undefined ? fields : [`+${packTag(NAME_FIELD, name)}`, ...fields]).join(',');
}

/** What `packTags` wrote. Of the index, only the fields that have a value are in it. */
export function unpackTags(packed: string): JobTags {
  const indexed = packed.split(',').filter((tag) => tag.startsWith('+'));
  const nameTag = `+${NAME_FIELD}:`;
  const name = indexed.find((tag) => tag.startsWith(nameTag));
  return {
    metadata: unpackMetadata(packed),
    index: indexed.map((tag) => tag.slice(1, tag.indexOf(':'))).filter((field) => field !== NAME_FIELD),
    name: name === undefined ? undefined : unescapeValue(name.slice(nameTag.length)),
  };
}

/** The metadata in what `packTags` wrote. */
export function unpackMetadata(packed: string): JobMetadata | undefined {
  const fields = packed.split(',').flatMap((tag): ReadonlyArray<readonly [string, string]> => {
    const colon = tag.indexOf(':');
    const field = tag.slice(1, colon);
    return field === NAME_FIELD ? [] : [[field, unescapeValue(tag.slice(colon + 1))]];
  });
  return fields.length === 0 ? undefined : Object.fromEntries(fields);
}

function unescapeValue(value: string): string {
  return value.includes('%') ? value.replaceAll('%3B', ';').replaceAll('%2C', ',').replaceAll('%25', '%') : value;
}
