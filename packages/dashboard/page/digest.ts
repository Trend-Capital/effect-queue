import { createHash } from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';

const PAGE = import.meta.dirname;

/** As a Content-Security-Policy names a script or a style. */
export function sha256(text: string): string {
  return `sha256-${createHash('sha256').update(text).digest('base64')}`;
}

export function digest(text: string): string {
  return createHash('sha256').update(text).digest('hex').slice(0, 16);
}

/** Changes with every file that the page is made from. Not with the bundler, whose versions differ in what they write. */
export async function sourceDigest(): Promise<string> {
  const names = (await fs.readdir(PAGE)).filter((name) => /\.(ts|css)$/.test(name)).sort();
  const files = await Promise.all(names.map(async (name) => await fs.readFile(path.join(PAGE, name), 'utf8')));
  return digest(names.map((name, i) => `${name}\n${files[i]}`).join('\n'));
}
