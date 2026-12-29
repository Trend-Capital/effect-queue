import { MemoryBackend } from '@trendcapital/effect-queue';
// What the examples of the dashboard's README use and do not show.
import { Dashboard } from '@trendcapital/effect-queue-dashboard';
import { Context } from 'effect';
import type { Express } from 'express';
import type { Hono } from 'hono';

export { Dashboard, DASHBOARD_ACTIONS } from '@trendcapital/effect-queue-dashboard';
export type { DashboardOptions } from '@trendcapital/effect-queue-dashboard';
export { Effect } from 'effect';
export { MemoryBackend } from '@trendcapital/effect-queue';
export { default as http } from 'node:http';

type User = { readonly email: string; readonly team: string; readonly isAdmin: boolean };

export declare const express: Express;
export declare const app: Hono & { readonly mount: (path: string, handler: typeof dashboard.fetch) => void };
export declare const sessionOf: (request: Request) => Promise<User | undefined>;
export const userOf = sessionOf;
export class Sessions extends Context.Service<Sessions, { readonly isAdmin: (cookie: string | null) => boolean }>()(
  'Sessions',
) {}
export const dashboard = await Dashboard.open(MemoryBackend.layer, { authorize: 'allow-anyone' });
