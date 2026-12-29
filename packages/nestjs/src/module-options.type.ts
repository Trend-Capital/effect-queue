import type { FactoryProvider, ModuleMetadata } from '@nestjs/common';

/** Options that a function makes from what it injects. */
export type Factory<Value> = Pick<ModuleMetadata, 'imports'> & {
  readonly inject?: FactoryProvider['inject'];
  // The arguments are whatever `inject` lists, which Nest's own types do not relate either.
  // oxlint-disable-next-line typescript/no-explicit-any
  readonly useFactory: (...args: Array<any>) => Value | Promise<Value>;
};
