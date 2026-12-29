import { SetMetadata } from '@nestjs/common';
import { Reflector } from '@nestjs/core';

type Method = (...args: never) => unknown;

/** A decorator that adds `value` to what the method is marked with under `key`, so that it can be used more than once. */
export function markMethod(key: string, value: unknown) {
  return <M extends Method>(target: object, name: string | symbol, descriptor: TypedPropertyDescriptor<M>): void => {
    const method = descriptor.value;
    if (method !== undefined) {
      SetMetadata(key, [...marksOf(key, method), value])(target, name, descriptor);
    }
  };
}

/** What `markMethod` marked a method with. */
export function marksOf<Value>(key: string, method: Method): ReadonlyArray<Value> {
  return new Reflector().get<ReadonlyArray<Value> | undefined>(key, method) ?? [];
}
