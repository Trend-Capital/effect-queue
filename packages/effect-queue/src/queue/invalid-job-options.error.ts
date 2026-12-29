import { Data } from 'effect';

/** Options of a dispatch, or of an operation on stored jobs, that the store cannot take. */
export class InvalidJobOptionsError extends Data.TaggedError('InvalidJobOptionsError')<{
  readonly message: string;
}> {}
