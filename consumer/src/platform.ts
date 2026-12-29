/** The runtime's own Redis client, threads and entry point. Everything else in this app is the same on both. */
export const platform =
  process.versions['bun'] === undefined ? await import('./platform-node.ts') : await import('./platform-bun.ts');
