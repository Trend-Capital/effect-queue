import { Injectable, Module } from '@nestjs/common';
import type { CanActivate } from '@nestjs/common';
import { JobQueue, JobType, QueueStore } from '@trendcapital/effect-queue';
// What the examples of the NestJS package's README use and do not show.
import { InjectQueue, json } from '@trendcapital/effect-queue-nestjs';
import type { JobWrapper, PromiseQueue } from '@trendcapital/effect-queue-nestjs';

export {
  EffectQueueModule,
  FlowService,
  InjectQueue,
  InjectWorker,
  json,
  MonitorService,
  OnQueueEvent,
  OnWorkerEvent,
  Processor,
  QueueHealthService,
} from '@trendcapital/effect-queue-nestjs';
export type {
  AnyJobType,
  JobProcessor,
  JobWrapper,
  ProcessorJob,
  PromiseQueue,
  PromiseWorker,
} from '@trendcapital/effect-queue-nestjs';
export { postgres } from '@trendcapital/effect-queue-nestjs/postgres';
export { redis } from '@trendcapital/effect-queue-nestjs/redis';
export { OnTopic, OnTopicGap, RelayModule, RelayService } from '@trendcapital/effect-queue-nestjs/relay';
export type { RelayMessage } from '@trendcapital/effect-queue/relay';
export { Controller, Get, Header, Injectable, Logger, Module, Param, Post, Res, Sse } from '@nestjs/common';
export type { MessageEvent, OnApplicationBootstrap } from '@nestjs/common';
export type { Response } from 'express';
export { ConfigModule, ConfigService } from '@nestjs/config';
export { HealthCheck, HealthCheckService, HealthIndicatorService } from '@nestjs/terminus';
export { Test } from '@nestjs/testing';
export { JobFlow, JobQueue, JobType, QueueEventType, QueueMonitor, QueueStore } from '@trendcapital/effect-queue';
export type { QueueEvent, QueueOverview } from '@trendcapital/effect-queue';
export { Topic } from '@trendcapital/effect-queue/relay';
export { map } from 'rxjs';
export type { Observable } from 'rxjs';
export { expect } from '@effect/vitest';

export const REDIS_URL = process.env['REDIS_URL'] ?? 'redis://localhost:6379';
export const DATABASE_URL = process.env['POSTGRES_URL'] ?? 'postgres://localhost:5432/postgres';
export const url = REDIS_URL;
export declare const password: string;
export declare const leadId: number;

export const LeadProcess = JobType.define({ name: 'lead-process', payload: json<{ readonly leadId: number }>() });
export const ReportSend = JobType.define({ name: 'report-send', payload: json<{ readonly month: string }>() });
export const Remind = JobType.define({ name: 'remind', payload: json<{ readonly user: string }>() });
export const OrderShip = JobType.define({
  name: 'order-ship',
  payload: json<{ readonly parcels: ReadonlyArray<string> }>(),
  result: json<{ readonly labels: ReadonlyArray<string> }>(),
});
export const LabelPrint = JobType.define({
  name: 'label-print',
  payload: json<{ readonly parcel: string }>(),
  result: json<string>(),
});
export const EmailSend = JobType.define({ name: 'email-send', payload: json<{ readonly to: string }>() });
export const Work = JobQueue.group({ name: 'work', jobs: [LeadProcess, ReportSend, Remind, OrderShip, LabelPrint] });
export const Emails = QueueStore.named('emails');
export const Images = JobQueue.group({
  name: 'image',
  jobs: [JobType.define({ name: 'image-resize', payload: json<{ readonly path: string }>() })],
});

@Injectable()
export class LeadService {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async process(leadId: number, _options: { readonly signal: AbortSignal }): Promise<void> {
    await this.queue.publishEvent(`lead ${leadId}`);
  }
}

@Injectable()
export class SignUpService {
  constructor(@InjectQueue(Work) private readonly queue: PromiseQueue<typeof Work>) {}

  public async signUp(user: string): Promise<void> {
    await this.queue.dispatch(Remind, { user }, { delay: '7 days' });
  }
}

@Injectable()
export class JobLogger implements JobWrapper {
  public async around<Result>(_job: unknown, next: () => Promise<Result>): Promise<Result> {
    return await next();
  }
}

export class AdminGuard implements CanActivate {
  public canActivate(): boolean {
    return true;
  }
}
export type AdminRequest = { readonly user: { readonly email: string; readonly isAdmin: boolean } };
export declare class Alerts {
  public send(message: string, error: unknown): void;
}
export declare class AuditLog {
  public add(line: string): Promise<void>;
}
export declare class Prices {}
export declare class PriceCache extends Map<string, number> {}

@Module({ providers: [LeadService, SignUpService] })
export class AppModule {}
@Module({})
export class ImageModule {}
