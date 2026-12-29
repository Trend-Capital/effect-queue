// The conformance suite of the package, for a backend that passes it, under the runner that comes with Node.
import { MemoryBackend } from '@trendcapital/effect-queue';
import { testQueueBackend } from '@trendcapital/effect-queue/testing/conformance';
import { expect } from 'expect';
import { describe, it } from 'node:test';

testQueueBackend({ name: 'memory', layer: MemoryBackend.layer, runner: { describe, expect, it } });
