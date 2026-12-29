import { expect } from '@effect/vitest';
import { useExpect } from '../../src/testing/conformance/suite.util.ts';

// The steps that the conformance suite is written in, for the specs of one backend.

useExpect(expect);

export * from '../../src/testing/conformance/step.util.ts';
