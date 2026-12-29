// `@trendcapital/effect-queue-nestjs/sandbox`: processors in threads or processes of their own. Needs `@effect/platform-node`, also on Bun.
export { sandbox } from './sandbox.worker.ts';
export type { SandboxConfig } from './sandbox.worker.ts';
export { serveProcessors } from './sandbox-entry.service.ts';
export type { ServeProcessorsOptions } from './sandbox-entry.service.ts';
