import fs from 'node:fs/promises';
import path from 'node:path';
import { ROOT } from './package.util.ts';

/** What examples share, by the document they are in: the queues, handlers and ids that a page does not define again. */
const PRELUDES: Readonly<Record<string, string>> = {
  'packages/nestjs/README.md': 'nestjs',
  'packages/dashboard/README.md': 'dashboard',
};
/** The parts of a repo's documents that are not for its users, and have no examples to compile. */
const INTERNAL: ReadonlySet<string> = new Set(['docs/design.md', 'docs/release.md']);

/** The module that examples import from what they do not define, and what it exports. */
export type Prelude = { readonly file: string; readonly names: ReadonlyMap<string, string> };

export type DocumentLine = { readonly text: string; readonly line: number };

/** A block of TypeScript in a document. `setup` is code that only the check sees, with the block at the line `…`. */
export type Example = {
  readonly document: string;
  readonly line: number;
  readonly isRunnable: boolean;
  readonly lines: ReadonlyArray<DocumentLine>;
};

/** Every document of the repo that a user reads. */
export async function readDocuments(): Promise<ReadonlyMap<string, string>> {
  const documents = new Map<string, string>();
  for (const pattern of ['*.md', 'docs/**/*.md', 'packages/*/README.md']) {
    for await (const file of new Bun.Glob(pattern).scan({ cwd: ROOT })) {
      documents.set(file, await fs.readFile(path.join(ROOT, file), 'utf8'));
    }
  }
  return new Map([...documents].toSorted(([a], [b]) => a.localeCompare(b)));
}

export function preludeOf(document: string): string {
  return PRELUDES[document] ?? 'library';
}

/**
 * The examples of a document. A comment before a block has what the block leaves out:
 *
 * ```md
 * <!-- check run
 * class Orders {
 *   …
 * }
 * -->
 * ```
 *
 * The block goes to the line `…`, or after the comment if there is none. With `run` it is also run.
 */
export function examplesOf(document: string, text: string): ReadonlyArray<Example> {
  if (INTERNAL.has(document)) {
    return [];
  }
  const examples: Array<Example> = [];
  const lines = text.split('\n');
  let comment: { readonly isRunnable: boolean; readonly setup: ReadonlyArray<DocumentLine> } | undefined;
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i] ?? '';
    const [, flags] = /^\s*<!-- check\b(.*?)(?:-->)?$/.exec(line) ?? [];
    if (flags !== undefined) {
      const isOneLine = line.endsWith('-->');
      const end = isOneLine ? i : lines.findIndex((each, at) => at > i && each.trim() === '-->');
      const setup = lines.slice(i + 1, end).map((each, at) => ({ text: each, line: i + 2 + at }));
      comment = { isRunnable: flags.trim() === 'run', setup: isOneLine ? [] : setup };
      i = end;
      continue;
    }
    const [, indent] = /^(\s*)```ts$/.exec(line) ?? [];
    if (indent === undefined) {
      if (line.trim() !== '') {
        comment = undefined;
      }
      continue;
    }
    const end = lines.findIndex((each, at) => at > i && each === `${indent}\`\`\``);
    if (end === -1) {
      throw new Error(`${document}:${i + 1}: this block has no end`);
    }
    const block = lines.slice(i + 1, end).map((each, at) => ({ text: each.slice(indent.length), line: i + 2 + at }));
    const { isRunnable = false, setup = [] } = comment ?? {};
    const place = setup.findIndex(({ text: each }) => each.trim() === '…');
    examples.push({
      document,
      line: i + 1,
      isRunnable,
      lines: place === -1 ? [...setup, ...block] : [...setup.slice(0, place), ...block, ...setup.slice(place + 1)],
    });
    comment = undefined;
    i = end;
  }
  return examples;
}

/** `yield*` where a statement of the module begins. */
const TOP_LEVEL_YIELD = /^(?:(?:const|let)\s[^=]*?=\s*|return\s+)?yield\*/m;

/**
 * An example as a module of its own. What it uses and does not define, it imports from the prelude. If it is a part of a
 * generator, that generator is around it.
 */
export function moduleOf({ isRunnable, lines }: Example, prelude: Prelude): ReadonlyArray<DocumentLine> {
  const imports: Array<DocumentLine> = [];
  const body: Array<DocumentLine> = [];
  let isImport = false;
  for (const each of lines) {
    isImport ||= /^import\b(?!\()/.test(each.text);
    // A file next to the example's is one that the page has shown before.
    (isImport ? imports : body).push({ ...each, text: each.text.replace(/from '\.[^']*'/, `from '${prelude.file}'`) });
    isImport &&= !/;\s*(?:\/\/.*)?$/.test(each.text);
  }
  const code = body.map(({ text }) => text).join('\n');
  const isGenerator = TOP_LEVEL_YIELD.test(code) || (code.includes('yield*') && !code.includes('function*'));
  const source = lines.map(({ text }) => text).join('\n');
  const declared = new Set([
    ...[
      ...imports
        .map(({ text }) => text)
        .join('\n')
        .matchAll(/\b(\w+)\b(?!['/])/g),
    ].map(([, name]) => name ?? ''),
    ...[...code.matchAll(/^(?:export )?(?:abstract )?(?:const|let|class|function\*?|type|interface)\s+(\w+)/gm)].map(
      ([, name]) => name ?? '',
    ),
  ]);
  const used = new Set([...source.matchAll(/\b[A-Za-z_]\w*\b/g)].map(([name]) => name));
  if (isGenerator) {
    used.add('Effect');
  }
  if (isRunnable && isGenerator) {
    used.add('runExample');
  }
  const missing = [...prelude.names]
    .filter(([name]) => used.has(name) && !declared.has(name))
    .map(([, asImport]) => asImport);
  const at = lines[0]?.line ?? 1;
  const added = (text: string): DocumentLine => ({ text, line: at });
  return [
    ...imports,
    added(`import { ${missing.join(', ')} } from '${prelude.file}';`),
    ...(isGenerator
      ? [
          added('export const example = Effect.gen(function* () {'),
          ...body.map(({ line, text }) => ({ line, text: text.replace(/^export /, '') })),
          added('});'),
          ...(isRunnable ? [added('await runExample(example);')] : []),
        ]
      : [...body, added('export {};')]),
  ];
}

/** What a prelude exports: each name, with what an import of it has to say. */
export function exportsOf(source: string): ReadonlyMap<string, string> {
  const names = new Map<string, string>();
  for (const [, kind = '', name = ''] of source.matchAll(/^export (?:declare |async )?(\w+) (\w+)/gm)) {
    if (['const', 'class', 'function'].includes(kind) || (['type', 'interface'].includes(kind) && !names.has(name))) {
      names.set(name, kind === 'type' || kind === 'interface' ? `type ${name}` : name);
    }
  }
  for (const [, type = '', list = ''] of source.matchAll(/^export (type )?\{([^}]*)\}/gm)) {
    for (const item of list.split(',').filter((each) => each.trim() !== '')) {
      const name = item.trim().split(' ').at(-1) ?? '';
      names.set(name, `${type}${name}`);
    }
  }
  return names;
}

/** The id that GitHub gives to a heading. */
function anchorOf(heading: string): string {
  return heading
    .replaceAll(/\[([^\]]*)\]\([^)]*\)/g, '$1')
    .toLowerCase()
    .replaceAll(/[^\p{L}\p{N}\s_-]/gu, '')
    .trim()
    .replaceAll(' ', '-');
}

/** The links of the documents to files and headings that are not there, as `document:line: target`. */
export async function brokenLinks(documents: ReadonlyMap<string, string>): Promise<ReadonlyArray<string>> {
  const anchors = new Map(
    [...documents].map(([document, text]) => [
      document,
      new Set([...withoutCode(text).matchAll(/^#+ (.+)$/gm)].map(([, heading]) => anchorOf(heading ?? ''))),
    ]),
  );
  const broken: Array<string> = [];
  for (const [document, text] of documents) {
    const lines = withoutCode(text).split('\n');
    for (const [i, line] of lines.entries()) {
      for (const [, target = ''] of line.matchAll(/\]\((?!https?:)([^)\s]+)\)/g)) {
        const [file = '', anchor] = target.split('#');
        const linked = file === '' ? document : path.posix.join(path.posix.dirname(document), file);
        const isThere = await fs.stat(path.join(ROOT, linked)).then(
          () => true,
          () => false,
        );
        if (!isThere || (anchor !== undefined && anchors.get(linked)?.has(anchor) !== true)) {
          broken.push(`${document}:${i + 1}: ${target}`);
        }
      }
    }
  }
  return broken;
}

/** The text with its blocks of code emptied, so that every line keeps its number. */
function withoutCode(text: string): string {
  return text.replaceAll(/^( *)```[\s\S]*?^\1```$/gm, (block) => block.replaceAll(/[^\n]/g, ''));
}
