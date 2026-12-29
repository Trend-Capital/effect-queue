import { SetMetadata } from '@nestjs/common';
import { Reflector } from '@nestjs/core';

type Method = (...args: never) => unknown;

/** Decorates a method that can be called with `Args`. */
export type MethodMarker<Args extends ReadonlyArray<unknown>> = <M extends (...args: Args) => unknown>(
  target: object,
  name: string | symbol,
  descriptor: TypedPropertyDescriptor<M>,
) => void;

/** A decorator that adds `value` to what the method is marked with under `key`, so that it can be used more than once. */
export function markMethod<Args extends ReadonlyArray<unknown>>(key: string, value: unknown): MethodMarker<Args> {
  return (target, name, descriptor) => {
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
