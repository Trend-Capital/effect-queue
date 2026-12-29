import { SetMetadata } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import type { AnyJobType, JobProcessor } from './job-processor.type.ts';

const PROCESSOR_KEY = 'effect-queue:processor';

type ProcessorClass<T extends AnyJobType> = abstract new (...args: never) => JobProcessor<T>;

/**
 * Marks a class as the processor of one job type. The class must fit `JobProcessor<typeof type>`. It is a provider
 * like any other: list it in a module's `providers`, and `EffectQueueModule.worker` for the group finds it. Request-scoped, there is
 * an instance for each job, and injecting `REQUEST` gives it the `ProcessorJob`.
 */
export function Processor<T extends AnyJobType>(type: T): (target: ProcessorClass<T>) => void {
  return (target) => {
    SetMetadata(PROCESSOR_KEY, type)(target);
  };
}

/** The job type `target` was marked with, if any. */
export function processedType(target: abstract new (...args: never) => unknown): AnyJobType | undefined {
  return new Reflector().get<AnyJobType | undefined>(PROCESSOR_KEY, target);
}
