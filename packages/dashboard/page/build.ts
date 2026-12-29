// Bundles the page into `src/page.asset.ts`: `bun run --cwd packages/dashboard page`. The result is committed, so that
// neither the build of the packages nor who installs one needs a bundler. A test compares its digest with the sources.
import path from 'node:path';
import { digest, sha256, sourceDigest } from './digest.ts';

const PAGE = import.meta.dirname;

async function bundle(entry: string): Promise<string> {
  const { outputs } = await Bun.build({
    entrypoints: [path.join(PAGE, entry)],
    minify: true,
    target: 'browser',
    format: 'iife',
  });
  const [output] = outputs;
  if (output === undefined) {
    throw new Error(`${entry} was not bundled`);
  }
  return (await output.text()).trim();
}

const script = await bundle('main.ts');
const style = await bundle('style.css');
if (/<\/(script|style)|<!--/i.test(script + style)) {
  throw new Error('The script or the style would end its own element');
}
const html = `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Queues</title><link rel="icon" href="data:,"><style>${style}</style></head><body><noscript>This page needs JavaScript.</noscript><script>${script}</script></body></html>`;

const asset = `// Made by \`bun run --cwd packages/dashboard page\` from \`page/\`. Do not edit.
import type { PageAsset } from './response.util.ts';

/** ${await sourceDigest()} */
export const PAGE: PageAsset = {
  scriptHash: '${sha256(script)}',
  styleHash: '${sha256(style)}',
  html: ${JSON.stringify(html)},
};
`;
const file = path.join(PAGE, '../src/page.asset.ts');
await Bun.write(file, asset);
const kb = (bytes: number) => `${(bytes / 1000).toFixed(1)} kB`;
process.stdout.write(
  `the page is ${kb(Buffer.byteLength(html))}, ${kb(Bun.gzipSync(html).byteLength)} with gzip (digest ${digest(html)})\n`,
);
