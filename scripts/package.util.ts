import fs from 'node:fs/promises';
import path from 'node:path';

export const ROOT = path.resolve(import.meta.dirname, '..');

/** The parts of a `package.json` that packing reads or changes. Any other field is published as it is. */
export type Manifest = {
  readonly name: string;
  readonly version: string;
  readonly private?: boolean;
  readonly exports: Readonly<Record<string, string>>;
  readonly repository?: { readonly url: string; readonly directory?: string };
  readonly scripts?: Readonly<Record<string, string>>;
  readonly dependencies?: Readonly<Record<string, string>>;
  readonly devDependencies?: Readonly<Record<string, string>>;
  readonly peerDependencies?: Readonly<Record<string, string>>;
  readonly peerDependenciesMeta?: Readonly<Record<string, { readonly optional?: boolean }>>;
};

export type WorkspacePackage = { readonly dir: string; readonly manifest: Manifest };

/** Every package in `packages/` that is to be published, each after the ones it depends on. */
export async function readPackages(): Promise<ReadonlyArray<WorkspacePackage>> {
  const packages: Array<WorkspacePackage> = [];
  for (const name of await fs.readdir(path.join(ROOT, 'packages'))) {
    const dir = path.join(ROOT, 'packages', name);
    const file = Bun.file(path.join(dir, 'package.json'));
    if ((await file.exists()) && (await Bun.file(path.join(dir, 'tsconfig.build.json')).exists())) {
      packages.push({ dir, manifest: (await file.json()) as Manifest });
    }
  }
  const ordered: Array<WorkspacePackage> = [];
  const visit = (item: WorkspacePackage) => {
    if (!ordered.includes(item)) {
      packages.filter(({ manifest }) => item.manifest.devDependencies?.[manifest.name] !== undefined).forEach(visit);
      ordered.push(item);
    }
  };
  packages.forEach(visit);
  return ordered;
}

/** `./src/redis.ts`, which the repo runs, to `./dist/redis.js`, which npm gets. Its `.d.ts` is found next to it. */
function builtPath(source: string): string {
  const [, name] = /^\.\/src\/(.+)\.ts$/.exec(source) ?? [];
  if (name === undefined) {
    throw new Error(`An export has to be a ./src/*.ts file: ${source}`);
  }
  return `./dist/${name}.js`;
}

/**
 * The manifest for npm. In the repo `exports` are the TypeScript source, so nothing has to be built to run the tests, and
 * `private` stops `npm publish` in the package's own folder, which would publish that.
 */
export function publishedManifest(manifest: Manifest, versions: ReadonlyMap<string, string>): Manifest {
  const { devDependencies: _dev, private: _private, scripts: _scripts, ...rest } = manifest;
  const resolved = (dependencies: Readonly<Record<string, string>>) =>
    Object.fromEntries(
      Object.entries(dependencies).map(([name, range]) => {
        if (!range.startsWith('workspace:')) {
          return [name, range];
        }
        const version = versions.get(name);
        if (version === undefined) {
          throw new Error(`${manifest.name} depends on ${name}, which is not a published package`);
        }
        return [name, range.slice('workspace:'.length).replace('*', '') + version];
      }),
    );
  return {
    ...rest,
    exports: {
      ...Object.fromEntries(Object.entries(manifest.exports).map(([subpath, file]) => [subpath, builtPath(file)])),
      './package.json': './package.json',
    },
    ...(rest.dependencies === undefined ? {} : { dependencies: resolved(rest.dependencies) }),
    ...(rest.peerDependencies === undefined ? {} : { peerDependencies: resolved(rest.peerDependencies) }),
  };
}

/**
 * Points links to files of the repo at the repo, for the version's tag, as npm has only the text. `directory` is where the
 * document lies in the repo.
 */
export function publishedDocument(text: string, manifest: Manifest, directory: string): string {
  const url = (manifest.repository?.url ?? '').replace(/^git\+|\.git$/g, '');
  return text.replace(
    /\]\((?!https?:|#)([^)]+)\)/g,
    (_, target: string) => `](${url}/blob/v${manifest.version}/${path.posix.join(directory, target)})`,
  );
}

/** Imports, exports and type imports at the start of a line, and dynamic imports. */
const IMPORT_SPECIFIER = /^(?:import|export)\s[^'";]*?\bfrom\s+'([^']+)'|^import\s+'([^']+)'|\bimport\('([^']+)'\)/gm;

/** What a source file imports from other packages, itself and through every file it reaches. */
export async function packageImports(entry: string): Promise<ReadonlySet<string>> {
  const files = new Set([entry]);
  const imports = new Set<string>();
  // A set also visits what is added to it during the loop.
  for (const file of files) {
    const source = await fs.readFile(file, 'utf8');
    for (const [, from, bare, dynamic] of source.matchAll(IMPORT_SPECIFIER)) {
      const specifier = from ?? bare ?? dynamic ?? '';
      if (specifier.startsWith('.')) {
        files.add(path.resolve(path.dirname(file), specifier));
      } else {
        imports.add(specifier);
      }
    }
  }
  return imports;
}

/** `@effect/sql-pg/PgClient` to `@effect/sql-pg`. */
export function packageOf(specifier: string): string {
  return specifier
    .split('/')
    .slice(0, specifier.startsWith('@') ? 2 : 1)
    .join('/');
}
