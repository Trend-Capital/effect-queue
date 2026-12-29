import { MemoryBackend } from '@trendcapital/effect-queue';
import { testQueueBackend } from '@trendcapital/effect-queue/testing/conformance';
// The conformance suite of the package, for a backend that passes it, under the runner that comes with Bun.
// oxlint-disable-next-line no-restricted-imports -- the repo's own tests run on Vitest, this application's do not
import { describe, expect, it } from 'bun:test';

testQueueBackend({ name: 'memory', layer: MemoryBackend.layer, runner: { describe, expect, it } });
