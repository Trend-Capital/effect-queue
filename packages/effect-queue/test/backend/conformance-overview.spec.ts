import { describe, expect, it } from '@effect/vitest';
import { testQueueBackend } from '../../src/testing/conformance.ts';
import { ALL_BACKENDS } from '../support/job-test.util.ts';

for (const [name, layer] of Object.entries(ALL_BACKENDS)) {
  testQueueBackend({ name, layer, runner: { describe, expect, it }, parts: ['overview'] });
}
