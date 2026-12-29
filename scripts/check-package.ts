// Installs the packed packages in an empty project outside the repo, with npm and with Bun, and uses them there as an
// application does: `bun run check:package [--peers lowest|newest] [--keep]`. Needs Redis and Postgres
// (`bun run services:up`), `node` on the PATH, and npm's registry to install the peers from.
import { $ } from 'bun';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { parseArgs } from 'node:util';
import { loadEnv } from 'vite';
import './pack.ts';
import { readPackages, ROOT } from './package.util.ts';

const { values: args } = parseArgs({
  options: { peers: { type: 'string', default: 'newest' }, keep: { type: 'boolean', default: false } },
});
if (args.peers !== 'newest' && args.peers !== 'lowest') {
  throw new Error(`--peers is lowest or newest, not ${args.peers}`);
}
const isLowest = args.peers === 'lowest';
// `@effect/sql-pg` 4.2.2, the first that is safe to use, asks for a later Effect than the lowest that the library runs on.
const hasPostgres = !isLowest;

const env = { ...process.env, ...loadEnv('test', ROOT, '') };
const work = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), 'effect-queue-check-')));
const packages = await readPackages();
const say = (line: string) => process.stdout.write(`${line}\n`);

/** What was started, to end it with this script: what one program throws does not wait for the others. */
const children = new Set<Bun.Subprocess>();

/** Runs a command and returns its output. Throws with that output if it fails or takes over a minute. */
async function run(cwd: string, command: ReadonlyArray<string>, extra: Record<string, string> = {}): Promise<string> {
  const child = Bun.spawn([...command], {
    cwd,
    env: { ...env, ...extra },
    stdout: 'pipe',
    stderr: 'pipe',
    timeout: 60_000,
  });
  children.add(child);
  const [out, error, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (code !== 0) {
    throw new Error(`${command.join(' ')} ended with ${child.signalCode ?? code} in ${cwd}\n${out}${error}`);
  }
  return out;
}

/** The lowest version that a peer range allows: `^4.2.0 || ^5.0.0` to `4.2.0`. */
const lowestOf = (range: string) => /\d+\.\d+\.\d+/.exec(range)?.[0] ?? range;

function tarballOf(name: string): string {
  const version = packages.find(({ manifest }) => manifest.name === name)?.manifest.version;
  return path.join(ROOT, 'out', `${name.replace('@', '').replace('/', '-')}-${version}.tgz`);
}

/** The manifest of `consumer/`, with the tarballs for the packages and the peers at one end of their ranges. */
async function consumerManifest() {
  const { dependencies } = (await Bun.file(path.join(ROOT, 'consumer/package.json')).json()) as {
    dependencies: Record<string, string>;
  };
  const { devDependencies } = (await Bun.file(path.join(ROOT, 'package.json')).json()) as {
    devDependencies: Record<string, string>;
  };
  const peers = Object.assign({}, ...packages.map(({ manifest }) => manifest.peerDependencies)) as Record<
    string,
    string
  >;
  const used = Object.entries(dependencies).filter(([name]) => hasPostgres || name !== '@effect/sql-pg');
  const ranged = used.map(([name, version]) => {
    if (packages.some(({ manifest }) => manifest.name === name)) {
      return [name, `file:${tarballOf(name)}`];
    }
    const range = peers[name];
    if (range !== undefined) {
      return [name, isLowest ? lowestOf(range) : range];
    }
    // Effect's platform packages are released with `effect` and ask for its version or a later one, and so are Nest's with it.
    const parent = peers[{ '@effect': 'effect', '@nestjs': '@nestjs/core' }[name.split('/')[0] ?? ''] ?? ''];
    if (parent === undefined || !isLowest) {
      return [name, parent ?? version];
    }
    // The very first of Nest's platforms for 11 asks for Nest 10.
    return [name, name.startsWith('@nestjs/') ? `^${lowestOf(parent)}` : lowestOf(parent)];
  });
  return {
    name: 'consumer',
    private: true,
    type: 'module',
    dependencies: Object.fromEntries(ranged) as Record<string, string>,
    devDependencies: { '@types/bun': devDependencies['@types/bun'], typescript: devDependencies['typescript'] },
  };
}

const STRICT = {
  strict: true,
  exactOptionalPropertyTypes: true,
  noUncheckedIndexedAccess: true,
  noImplicitOverride: true,
  noPropertyAccessFromIndexSignature: true,
  verbatimModuleSyntax: true,
  isolatedModules: true,
  skipLibCheck: false, // Our declarations are to be right in themselves too.
  experimentalDecorators: true,
  emitDecoratorMetadata: true,
  target: 'ES2024',
  lib: ['ES2024'],
  types: ['bun'],
};

/** `@trendcapital/effect-queue`, `@trendcapital/effect-queue/redis` and so on: everything that can be imported. */
const entryPoints = packages.flatMap(({ manifest }) =>
  Object.keys(manifest.exports)
    .map((subpath) => path.posix.join(manifest.name, subpath))
    // The adapter for NestJS makes the client itself, while `@trendcapital/effect-queue/postgres` leaves that to the app.
    .filter((name) => hasPostgres || name !== '@trendcapital/effect-queue-nestjs/postgres'),
);

/** Type checks the consumer and compiles it to `build/`, for each way of resolving modules. */
async function typeCheck(project: string) {
  const include = ['src'];
  const bundler = { ...STRICT, module: 'ESNext', moduleResolution: 'bundler', noEmit: true };
  const nodenext = { ...STRICT, module: 'NodeNext', rewriteRelativeImportExtensions: true };
  const configs = {
    bundler: { compilerOptions: { ...bundler, allowImportingTsExtensions: true }, include },
    nodenext: { compilerOptions: { ...nodenext, rootDir: 'src', outDir: 'build' }, include },
    // Our declarations alone, for an app that has no types of Bun.
    declarations: { compilerOptions: { ...bundler, types: ['node'] }, files: ['entry-points.ts'] },
  };
  const imports = entryPoints.map((name) => `import '${name}';\n`);
  await Bun.write(path.join(project, 'entry-points.ts'), imports.join(''));
  for (const [name, config] of Object.entries(configs)) {
    await Bun.write(path.join(project, `tsconfig.${name}.json`), JSON.stringify(config));
    const { exitCode, stdout } = await $`node_modules/.bin/tsc --pretty false -p tsconfig.${name}.json`
      .cwd(project)
      .nothrow()
      .quiet();
    // Effect's own declarations are only right with the DOM's types, which an app on a server does not have.
    const errors = stdout
      .toString()
      .split('\n')
      .filter((line) => line.includes('error TS') && !/^node_modules\/(?!@trendcapital\/)/.test(line));
    if (errors.length > 0 || exitCode > 2) {
      throw new Error(`tsc -p tsconfig.${name}.json ended with ${exitCode} in ${project}\n${errors.join('\n')}`);
    }
  }
  say('  type checks with moduleResolution bundler and nodenext, and without the types of Bun');
}

/** Runs a program that sends itself a signal, and checks what it says until that has ended it. */
async function runSignalled(command: ReadonlyArray<string>, extra: Record<string, string>, expected: string) {
  const child = Bun.spawn([...command], {
    env: { ...env, ...extra },
    stdout: 'pipe',
    stderr: 'inherit',
    timeout: 60_000,
  });
  children.add(child);
  const [output] = await Promise.all([new Response(child.stdout).text(), child.exited]);
  if (output !== expected || child.signalCode !== 'SIGTERM') {
    throw new Error(`${command.join(' ')} did not stop as it should, but with ${child.signalCode}:\n${output}`);
  }
}

/** What `nest-signal` says. */
const STOPPED_IN_ORDER = [
  'job done',
  'module destroyed',
  'global module destroyed, worker stopped',
  'SIGTERM, 1 job completed',
  '',
].join('\n');

/** Runs every program of the consumer on one runtime and one store. */
async function runPrograms(project: string, runtime: 'node' | 'bun', store: string) {
  const program = (name: string) => [runtime, path.join(project, `build/${name}.js`)];
  const on = (name: string) => ({ STORE: store, RUN: `${name}-${crypto.randomUUID()}` });
  const queue = async () => {
    const extra = on('queue');
    const worker = Bun.spawn(program('worker'), {
      cwd: project,
      env: { ...env, ...extra },
      stdout: 'pipe',
      stderr: 'inherit',
    });
    children.add(worker);
    try {
      await run(project, program('producer'), extra);
    } finally {
      worker.kill('SIGTERM');
    }
    const output = await new Response(worker.stdout).text();
    if (!output.includes('worker stopped')) {
      throw new Error(`The ${runtime} worker did not stop on SIGTERM as it should:\n${output}`);
    }
  };
  await Promise.all([
    queue(),
    runSignalled(program('nest-signal'), on('nest-signal'), STOPPED_IN_ORDER),
    ...['sandbox', 'workflow', 'nest', 'nest-server', 'dashboard'].map(
      async (name) => await run(project, program(name), on(name)),
    ),
  ]);
  say(`  ${runtime} on ${store}: producer and worker, sandbox, workflow, dashboard, NestJS with Express and Fastify`);
}

/**
 * Runs the NestJS programs on older versions of Nest, which have other orders for the hooks of modules: before 12.8 it is only the
 * distance from the root that counts.
 */
async function runOlderNests(project: string) {
  for (const version of ['12.7.6', '11.0.0']) {
    // The very first of Nest's platforms for 11 asks for Nest 10.
    const companions = ['platform-express', 'platform-fastify', 'testing', 'terminus'].map(
      (name) => `@nestjs/${name}@${version.startsWith('11.') ? '^11.0.0' : name === 'terminus' ? '^12.0.0' : version}`,
    );
    const wanted = [`@nestjs/common@${version}`, `@nestjs/core@${version}`, ...companions];
    await run(project, ['npm', 'install', '--ignore-scripts', '--no-audit', '--no-fund', ...wanted]);
    const on = (name: string) => ({ STORE: 'redis', RUN: `${name}-${crypto.randomUUID()}` });
    const program = (name: string) => ['node', path.join(project, `build/${name}.js`)];
    await Promise.all([
      runSignalled(program('nest-signal'), on('nest-signal'), STOPPED_IN_ORDER),
      ...['nest', 'nest-server'].map(async (name) => await run(project, program(name), on(name))),
    ]);
    say(`  node on redis: NestJS ${await versionIn(project, '@nestjs/core')} with Express and Fastify`);
  }
}

/** Runs the conformance suite that the package has for the authors of backends, on the test runner of the runtime. */
async function runConformance(project: string, runtime: 'node' | 'bun') {
  const file = `build/conformance-${runtime}.test.js`;
  // Bun reports on stderr.
  const report = await run(project, ['sh', '-c', runtime === 'node' ? `node --test ${file}` : `bun test ${file} 2>&1`]);
  const passed = /\bpass (\d+)|(\d+) pass\b/.exec(report)?.[0].replace(/\D/g, '') ?? '0';
  if (Number(passed) < 100) {
    throw new Error(`The conformance suite ran next to nothing on ${runtime}:\n${report}`);
  }
  say(`  ${runtime}: the conformance suite, ${passed} tests on the memory backend`);
}

/** Runs a test of an application, on the store and the clock that the package has for it. */
async function runTests(project: string, runtime: 'node' | 'bun') {
  const files = ['build/testing.test.js', 'build/nest.test.js'];
  await run(project, runtime === 'node' ? ['node', '--test', ...files] : ['bun', 'test', ...files]);
  say(`  ${runtime}: the tests of an application, and of one with NestJS`);
}

/** Checks what an app gets that uses only a part of the library, unbundled and bundled. */
async function checkParts(project: string) {
  const loaded = async (name: string) =>
    new Set((await run(project, ['node', path.join(project, 'build/loaded.js'), name])).trim().split('\n'));
  const effect = await loaded('effect');
  for (const name of [
    '@trendcapital/effect-queue',
    '@trendcapital/effect-queue-nestjs',
    '@trendcapital/effect-queue-dashboard',
  ]) {
    const files = await loaded(name);
    const extra = [...files].filter(
      (file) =>
        !effect.has(file) &&
        /\/effect\/dist\/(persistence|sql|rpc|workers|workflow)\/|\/effect-queue(-nestjs)?\/dist\/(redis|postgres|relay|sandbox|testing|workflow)\b|\/dist\/backend\/(redis|postgres)\b/.test(
          file,
        ),
    );
    if (extra.length > 0) {
      throw new Error(`Importing ${name} loads what only a subpath should:\n${extra.join('\n')}`);
    }
    say(`  importing ${name} loads ${files.size} modules, ${effect.size} of them for effect itself`);
  }

  const requires = entryPoints.map((name) => `require('${name}');`);
  await run(project, ['node', '--input-type=commonjs', '-e', requires.join('\n')]);
  say(`  require() works for ${entryPoints.join(', ')}`);

  await Bun.write(
    path.join(project, 'part.js'),
    "import { JobState } from '@trendcapital/effect-queue';\nconsole.log(JobState.WAITING);\n",
  );
  await run(project, ['bun', 'build', 'part.js', '--minify', '--target', 'node', '--outfile', 'bundle/part.js']);
  const { size } = Bun.file(path.join(project, 'bundle/part.js'));
  if (size > 5_000) {
    throw new Error(`A bundle that uses only JobState takes ${size} bytes: it keeps what it does not use`);
  }
  // `sideEffects: false` lets bundlers drop modules. A bundled app that still works shows that it is true.
  const { exitCode, stderr } =
    await $`bun build build/workflow.js --target node --external redis --external @effect/platform-bun --outdir bundle`
      .cwd(project)
      .nothrow()
      .quiet();
  if (exitCode !== 0) {
    throw new Error(stderr.toString());
  }
  await run(project, ['node', path.join(project, 'bundle/workflow.js')], { STORE: 'redis', RUN: crypto.randomUUID() });
  say(`  bundles: ${size} bytes for JobState alone, and a bundled workflow runs`);
}

/** Checks the files that are in an installed package, and says how many and how big they are. */
async function checkFiles(project: string, name: string) {
  const dir = path.join(project, 'node_modules', name);
  const sizes = new Map<string, { count: number; bytes: number }>();
  for await (const file of new Bun.Glob('**/*').scan({ cwd: dir, dot: true })) {
    if (
      !/^(dist\/.+\.(js|d\.ts)(\.map)?|src\/.+\.ts|package\.json|README\.md|CHANGELOG\.md|LICENSE)$/.test(file) ||
      file.includes('.spec.')
    ) {
      throw new Error(`${file} should not be in the package ${name}`);
    }
    if (file.endsWith('.map')) {
      const { sources } = (await Bun.file(path.join(dir, file)).json()) as { sources: ReadonlyArray<string> };
      for (const source of sources) {
        await fs.access(path.resolve(dir, path.dirname(file), source));
      }
    }
    const kind = file.includes('/') ? file.replace(/^(\w+)\/.*?((\.d)?\.\w+(\.map)?)$/, '$1/*$2') : file;
    const { bytes = 0, count = 0 } = sizes.get(kind) ?? {};
    sizes.set(kind, { count: count + 1, bytes: bytes + Bun.file(path.join(dir, file)).size });
  }
  for (const file of ['LICENSE', 'README.md', 'CHANGELOG.md']) {
    await fs.access(path.join(dir, file));
  }
  const kb = (bytes: number) => `${(bytes / 1000).toFixed(0)} kB`;
  const total = [...sizes.values()].reduce((sum, { bytes }) => sum + bytes, 0);
  say(`${name}: ${kb(Bun.file(tarballOf(name)).size)} packed, ${kb(total)} unpacked`);
  for (const [kind, { bytes, count }] of [...sizes].sort(([a], [b]) => a.localeCompare(b))) {
    say(`  ${kind.padEnd(14)} ${String(count).padStart(4)}  ${kb(bytes)}`);
  }
}

/** Every folder of an installed package, however deep. */
async function copiesOf(project: string, name: string) {
  const copies = [];
  for await (const file of new Bun.Glob(`**/node_modules/${name}/package.json`).scan({ cwd: project, dot: true })) {
    copies.push(file);
  }
  return copies;
}

async function versionIn(project: string, name: string): Promise<string> {
  const manifest = Bun.file(path.join(project, 'node_modules', name, 'package.json'));
  return ((await manifest.json()) as { version: string }).version;
}

async function check(project: string, runtime: 'node' | 'bun') {
  const manifest = await consumerManifest();
  await fs.cp(path.join(ROOT, 'consumer/src'), path.join(project, 'src'), { recursive: true });
  if (!hasPostgres) {
    const stub = "import '@trendcapital/effect-queue/postgres';\nexport { Store } from './store-redis.ts';\n";
    await Bun.write(path.join(project, 'src/store-postgres.ts'), stub);
    await Bun.write(
      path.join(project, 'src/nest-store-postgres.ts'),
      "export { Store } from './nest-store-redis.ts';\n",
    );
  }
  await Bun.write(path.join(project, 'package.json'), JSON.stringify(manifest, null, 2));
  await run(
    project,
    runtime === 'node'
      ? ['npm', 'install', '--ignore-scripts', '--no-audit', '--no-fund']
      : ['bun', 'install', '--ignore-scripts'],
  );
  const installed = ['effect', ...(hasPostgres ? ['@effect/sql-pg'] : []), '@nestjs/core', 'typescript'];
  const version = (await run(project, [runtime, '--version'])).trim();
  const versions = await Promise.all(installed.map(async (name) => `${name} ${await versionIn(project, name)}`));
  say(`${runtime} ${version}: ${versions.join(', ')}`);
  for (const name of ['effect', '@trendcapital/effect-queue']) {
    const copies = await copiesOf(project, name);
    if (copies.length !== 1) {
      throw new Error(`There should be one copy of ${name}, not ${copies.length}: ${copies.join(', ')}`);
    }
  }
  await typeCheck(project);
  const stores = hasPostgres ? ['redis', 'postgres'] : ['redis'];
  await Promise.all([
    ...stores.map(async (store) => await runPrograms(project, runtime, store)),
    runConformance(project, runtime),
    runTests(project, runtime),
  ]);
  if (runtime === 'node') {
    await checkParts(project);
    for (const { manifest } of packages) {
      await checkFiles(project, manifest.name);
    }
    if (!isLowest) {
      await runOlderNests(project);
    }
  }
}

try {
  for (const runtime of ['node', 'bun'] as const) {
    const project = path.join(work, runtime);
    await fs.mkdir(project);
    await check(project, runtime);
  }
} finally {
  for (const child of children) {
    child.kill();
  }
  if (args.keep) {
    say(`kept ${work}`);
  } else {
    await fs.rm(work, { recursive: true, force: true });
  }
}
