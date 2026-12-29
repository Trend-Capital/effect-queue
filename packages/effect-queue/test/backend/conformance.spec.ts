import { describe, expect, it } from '@effect/vitest';
import { Glob } from 'bun';
import path from 'node:path';
import { CONFORMANCE_PARTS } from '../../src/testing/conformance.ts';

const CONTRACT = path.join(import.meta.dirname, '../../src/backend/contract');

async function read(pattern: string, dir: string) {
  const files = await Array.fromAsync(new Glob(pattern).scan({ cwd: dir }));
  return await Promise.all(
    files.map(async (name) => ({ name, text: await Bun.file(path.join(dir, name)).text() }) as const),
  );
}

describe('the conformance suite', () => {
  it('has a part for each group of operations of the contract', async () => {
    const groups = await read('*.type.ts', CONTRACT);
    const parts = groups
      .filter(({ text }) => /^export type \w+Operations = \{$/m.test(text))
      .map(({ name }) => name.replace('.type.ts', ''));
    expect(['core', ...parts].toSorted()).toEqual(CONFORMANCE_PARTS.toSorted());
  });

  it('is what our own backends run, every part of it', async () => {
    const specs = await read('*.spec.ts', import.meta.dirname);
    const run = specs.flatMap(({ text }) => [
      ...[...text.matchAll(/testQueueBackend\(\{[^)]*parts: \['(\w+)'\]/g)].map(([, part]) => part),
      ...(text.includes('searchConformance(') ? ['search'] : []),
    ]);
    expect([...new Set(run)].toSorted()).toEqual(CONFORMANCE_PARTS.toSorted());
  });

  it('has every test that is for all backends', async () => {
    const specs = await read('*.spec.ts', import.meta.dirname);
    const own = specs.filter(({ text }) => text.includes('(ALL_BACKENDS)') && !text.includes('testQueueBackend('));
    expect(own.map(({ name }) => name)).toEqual([]);
  });
});
