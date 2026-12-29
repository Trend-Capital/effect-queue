import { describe, expect, it } from '@effect/vitest';
import fs from 'node:fs/promises';
import path from 'node:path';
import { sha256, sourceDigest } from '../page/digest.ts';
import { PAGE } from '../src/page.asset.ts';
import { pageResponse } from '../src/response.util.ts';

const ROOT = path.join(import.meta.dirname, '..');

describe('the page', () => {
  it('is built from the sources in `page/`; if not, run `bun run --cwd packages/dashboard page`', async () => {
    expect(await fs.readFile(path.join(ROOT, 'src/page.asset.ts'), 'utf8')).toContain(`/** ${await sourceDigest()} */`);
  });

  it('has no way to turn a text into HTML or code', async () => {
    const names = (await fs.readdir(path.join(ROOT, 'page'))).filter((name) => name.endsWith('.ts'));
    expect(names.length).toBeGreaterThan(5);
    for (const name of names.filter((each) => each !== 'build.ts')) {
      const text = await fs.readFile(path.join(ROOT, 'page', name), 'utf8');
      const sinks =
        /innerHTML|outerHTML|insertAdjacentHTML|document\.write|DOMParser|createContextualFragment|srcdoc|\beval\(|new Function|setHTMLUnsafe/;
      expect([name, sinks.exec(text)?.[0]]).toEqual([name, undefined]);
    }
  });

  it('has the script and the style that its Content-Security-Policy lets in, and asks nobody else', () => {
    const script = /<script>(.*)<\/script>/s.exec(PAGE.html)?.[1] ?? '';
    const style = /<style>(.*?)<\/style>/s.exec(PAGE.html)?.[1] ?? '';
    expect(sha256(script)).toBe(PAGE.scriptHash);
    expect(sha256(style)).toBe(PAGE.styleHash);
    const addresses = PAGE.html.match(/https?:\/\/[^\s"'`)]+/g) ?? [];
    expect(addresses.filter((address) => address !== 'http://www.w3.org/2000/svg')).toEqual([]);
    expect(style).not.toMatch(/url\(|@import/);
  });

  it('stays small', () => {
    expect(Buffer.byteLength(PAGE.html)).toBeLessThan(80_000);
  });

  it('comes with headers that allow nothing else', async () => {
    const response = pageResponse(PAGE, new Request('http://localhost/queues'));
    const policy = response.headers.get('content-security-policy');
    for (const rule of [
      "default-src 'none'",
      `script-src '${PAGE.scriptHash}'`,
      `style-src '${PAGE.styleHash}'`,
      "frame-ancestors 'none'",
      "base-uri 'none'",
      "form-action 'none'",
      "require-trusted-types-for 'script'",
    ]) {
      expect(policy?.split('; ')).toContain(rule);
    }
    expect(policy).not.toContain('unsafe');
    expect(response.headers.get('x-frame-options')).toBe('DENY');
    expect(response.headers.get('x-content-type-options')).toBe('nosniff');
    const again = pageResponse(
      PAGE,
      new Request('http://localhost/queues', { headers: { 'if-none-match': response.headers.get('etag') ?? '' } }),
    );
    expect(again.status).toBe(304);
    expect(await again.text()).toBe('');
  });
});
