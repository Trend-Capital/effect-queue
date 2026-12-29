import type { OnApplicationBootstrap, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import type { QueueLifecycle } from './queue-lifecycle.service.ts';

/**
 * Has Nest start what the app does with its queues after everything else, and stop it first. Nothing may inject this: that would
 * change when Nest calls it, see `QueueHooksModule`.
 */
export class QueueHooks implements OnModuleInit, OnApplicationBootstrap, OnModuleDestroy {
  constructor(private readonly lifecycle: QueueLifecycle) {}

  public async onModuleInit(): Promise<void> {
    await this.lifecycle.prepare();
  }

  public async onApplicationBootstrap(): Promise<void> {
    await this.lifecycle.start();
  }

  public async onModuleDestroy(): Promise<void> {
    await this.lifecycle.stop();
  }
}
