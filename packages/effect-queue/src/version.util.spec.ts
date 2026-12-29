import { expect, it } from '@effect/vitest';
import packageJson from '../package.json' with { type: 'json' };
import { VERSION } from './version.util.ts';

it('is the version of the package', () => {
  expect(VERSION).toBe(packageJson.version);
});
