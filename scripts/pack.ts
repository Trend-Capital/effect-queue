// Builds the packages and packs them for npm into `out/*.tgz`: `bun run pack`. It publishes nothing.
import { $ } from 'bun';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import './build.ts';
import { publishedManifest, publishedReadme, readPackages, ROOT } from './package.util.ts';

const OUT = path.join(ROOT, 'out');
const packages = await readPackages();
const versions = new Map(packages.map(({ manifest }) => [manifest.name, manifest.version]));

await fs.rm(OUT, { recursive: true, force: true });
for (const { dir, manifest } of packages) {
  // Packed from a copy, so that a failure half-way does not leave a changed `package.json` in the repo.
  const stage = await fs.mkdtemp(path.join(os.tmpdir(), 'effect-queue-pack-'));
  try {
    await fs.cp(path.join(dir, 'dist'), path.join(stage, 'dist'), { recursive: true });
    // The source maps and "go to definition" lead to the source.
    await fs.cp(path.join(dir, 'src'), path.join(stage, 'src'), {
      recursive: true,
      filter: (file) => !file.endsWith('.spec.ts'),
    });
    await fs.copyFile(path.join(ROOT, 'LICENSE'), path.join(stage, 'LICENSE'));
    await fs.copyFile(path.join(ROOT, 'CHANGELOG.md'), path.join(stage, 'CHANGELOG.md'));
    const readme = await fs.readFile(path.join(dir, 'README.md'), 'utf8');
    await fs.writeFile(path.join(stage, 'README.md'), publishedReadme(readme, manifest));
    const published = publishedManifest(manifest, versions);
    await fs.writeFile(path.join(stage, 'package.json'), `${JSON.stringify(published, null, 2)}\n`);
    await $`bun pm pack --quiet --ignore-scripts --destination ${OUT}`.cwd(stage).quiet();
  } finally {
    await fs.rm(stage, { recursive: true, force: true });
  }
}
process.stdout.write(`${(await fs.readdir(OUT)).map((file) => `packed out/${file}`).join('\n')}\n`);
