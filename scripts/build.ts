// Compiles every package to `dist`: `bun run build`. The repo itself runs the TypeScript source and needs no build.
import { $ } from 'bun';
import path from 'node:path';
import { readPackages, ROOT } from './package.util.ts';

const tsc = path.join(ROOT, 'node_modules/.bin/tsc');

for (const { dir, manifest } of await readPackages()) {
  await $`rm -rf ${dir}/dist`;
  await $`${tsc} -p ${dir}/tsconfig.build.json`;
  process.stdout.write(`built ${manifest.name}\n`);
}
