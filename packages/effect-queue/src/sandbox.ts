// `@trendcapital/effect-queue/sandbox`: sandboxed handlers in worker threads or processes. Kept off the root entry so that importing
// `@trendcapital/effect-queue` never loads `effect/workers`.
export * as Sandbox from './sandbox/job.sandbox.ts';
export type { SandboxedGroupHandlers, SandboxGroupOptions, SandboxOptions } from './sandbox/job.sandbox.ts';
export { SandboxError } from './sandbox/pool.sandbox.ts';
export type { SandboxPoolState } from './sandbox/pool.sandbox.ts';
export type { SandboxGroupHandlers } from './sandbox/serve.sandbox.ts';
