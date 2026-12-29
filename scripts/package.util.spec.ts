import { describe, expect, it } from '@effect/vitest';
import fs from 'node:fs/promises';
import path from 'node:path';
import { packageImports, packageOf, publishedManifest, publishedDocument, readPackages } from './package.util.ts';
import type { Manifest } from './package.util.ts';

const MANIFEST: Manifest = {
  name: 'adapter',
  version: '1.2.0',
  private: true,
  exports: { '.': './src/index.ts', './extra': './src/extra.ts' },
  repository: { url: 'git+https://example.com/repo.git', directory: 'packages/adapter' },
  scripts: { typecheck: 'tsc' },
  peerDependencies: { effect: '^4.2.0', library: 'workspace:^' },
  devDependencies: { library: 'workspace:*' },
};

const packages = await readPackages();

describe('publishing a package', () => {
  it('points the exports at the build and drops what only the repo needs', () => {
    expect(publishedManifest(MANIFEST, new Map([['library', '1.2.0']]))).toEqual({
      name: 'adapter',
      version: '1.2.0',
      exports: { '.': './dist/index.js', './extra': './dist/extra.js', './package.json': './package.json' },
      repository: MANIFEST.repository,
      peerDependencies: { effect: '^4.2.0', library: '^1.2.0' },
    });
  });

  it('refuses an export that is not built, and a dependency that is not published', () => {
    expect(() => publishedManifest({ ...MANIFEST, exports: { '.': './lib/index.js' } }, new Map())).toThrow('./src/');
    expect(() => publishedManifest(MANIFEST, new Map())).toThrow('library, which is not a published package');
  });

  it("points a document's relative links at the repo", () => {
    expect(
      publishedDocument(
        '[a](../../docs/a.md) [b](test/b.ts) [c](#c) [d](https://example.com/d)',
        MANIFEST,
        'packages/adapter',
      ),
    ).toBe(
      '[a](https://example.com/repo/blob/v1.2.0/docs/a.md) ' +
        '[b](https://example.com/repo/blob/v1.2.0/packages/adapter/test/b.ts) [c](#c) [d](https://example.com/d)',
    );
  });
});

describe.each(packages)('$manifest.name', ({ dir, manifest }) => {
  const importsOf = async (file: string) => [...(await packageImports(path.join(dir, file)))];
  const peers = Object.keys(manifest.peerDependencies ?? {});
  const isOptional = (name: string) => manifest.peerDependenciesMeta?.[name]?.optional === true;

  it('declares every package it imports, and none of them as a dependency that could be a second copy', async () => {
    for (const file of Object.values(manifest.exports)) {
      const imported = (await importsOf(file)).filter((name) => !name.startsWith('node:')).map(packageOf);
      expect([...peers, ...Object.keys(manifest.dependencies ?? {})]).toEqual(expect.arrayContaining(imported));
    }
    expect(
      Object.keys(manifest.dependencies ?? {}).filter((name) =>
        /^effect$|^@effect\/|^@trendcapital\/effect-queue$/.test(name),
      ),
    ).toEqual([]);
  });

  it('requires the peers that its root imports, and has the others as optional ones', async () => {
    const root = new Set((await importsOf(manifest.exports['.'] ?? '')).map(packageOf));
    expect(peers.filter((name) => !isOptional(name)).sort()).toEqual(peers.filter((name) => root.has(name)).sort());
  });

  it('is described for npm', async () => {
    expect(manifest).toMatchObject({
      private: true, // Only what `bun run pack` makes is to be published.
      license: 'MIT',
      type: 'module',
      sideEffects: false,
      repository: { directory: path.relative(path.resolve(import.meta.dirname, '..'), dir) },
      publishConfig: { access: 'public' },
    });
    expect(await fs.readFile(path.join(dir, 'README.md'), 'utf8')).toContain(`# ${manifest.name}`);
    // One version for all packages, as the adapters ask for the library's.
    expect(manifest.version).toBe(packages[0]?.manifest.version);
  });
});

describe('the entry points of @trendcapital/effect-queue', () => {
  it('load what the README says, and nothing else', async () => {
    const library = packages.find(({ manifest }) => manifest.name === '@trendcapital/effect-queue');
    if (library === undefined) {
      throw new Error('@trendcapital/effect-queue is not among the packages');
    }
    const readme = await fs.readFile(path.join(library.dir, 'README.md'), 'utf8');
    // | `@trendcapital/effect-queue/redis` | `RedisBackend` | `effect/persistence` |
    const table = new Map(
      [...readme.matchAll(/^\| `@trendcapital\/effect-queue(\/[\w/-]+)?` *\|.*\|([^|]*)\|$/gm)].map(
        ([, subpath = '', loads = '']) => [
          `.${subpath}`,
          [...loads.matchAll(/`([^`]+)`/g)].map(([, name]) => name ?? ''),
        ],
      ),
    );
    const loadsOfRoot = table.get('.') ?? [];
    const actual = new Map<string, ReadonlyArray<string>>();
    for (const [subpath, file] of Object.entries(library.manifest.exports)) {
      const imported = [...(await packageImports(path.join(library.dir, file)))];
      // The table lists for a subpath only what comes on top of the root's.
      actual.set(subpath, imported.filter((name) => subpath === '.' || !loadsOfRoot.includes(name)).sort());
    }
    expect(Object.fromEntries(actual)).toEqual(
      Object.fromEntries([...table].map(([subpath, loads]) => [subpath, loads.toSorted()])),
    );
  });
});
