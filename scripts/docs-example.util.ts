import fs from 'node:fs/promises';
import path from 'node:path';
import { exportsOf, examplesOf, moduleOf, preludeOf } from './docs.util.ts';
import type { DocumentLine, Example, Prelude } from './docs.util.ts';
import { ROOT } from './package.util.ts';

const DOCS = path.join(ROOT, 'docs');
/** Where the examples become modules. Git ignores it. */
const EXAMPLES = path.join(DOCS, '.examples');

export type ExampleModule = {
  readonly example: Example;
  readonly file: string;
  /** Where each line of the module comes from. */
  readonly lines: ReadonlyArray<DocumentLine>;
};

/** Writes every example of the documents as a module that the compiler, and the tests, can read. */
export async function writeExamples(documents: ReadonlyMap<string, string>): Promise<ReadonlyArray<ExampleModule>> {
  await fs.rm(EXAMPLES, { recursive: true, force: true });
  await fs.mkdir(EXAMPLES, { recursive: true });
  const preludes = new Map<string, Prelude['names']>();
  const modules: Array<ExampleModule> = [];
  for (const [document, text] of documents) {
    const name = `${preludeOf(document)}.prelude.ts`;
    const names = preludes.get(name) ?? exportsOf(await fs.readFile(path.join(DOCS, 'prelude', name), 'utf8'));
    preludes.set(name, names);
    for (const example of examplesOf(document, text)) {
      const file = path.join(EXAMPLES, `${document.replaceAll(/[^\w-]+/g, '-')}-${example.line}.ts`);
      const lines = moduleOf(example, { file: `../prelude/${name}`, names });
      await fs.writeFile(file, `${lines.map((line) => line.text).join('\n')}\n`);
      modules.push({ example, file, lines });
    }
  }
  return modules;
}

/** What the compiler says about the examples, with the place in the document that each message is about. */
export async function typeCheckExamples(modules: ReadonlyArray<ExampleModule>): Promise<ReadonlyArray<string>> {
  const compiler = Bun.spawn(['bunx', 'effect-tsgo', 'tsc', '--noEmit', '--pretty', 'false'], {
    cwd: DOCS,
    stdout: 'pipe',
    stderr: 'inherit',
  });
  const output = await new Response(compiler.stdout).text();
  if ((await compiler.exited) === 0) {
    return [];
  }
  const byFile = new Map(modules.map((module) => [path.relative(DOCS, module.file), module]));
  return output
    .trimEnd()
    .split('\n')
    .map((message) => {
      const [, file = '', line, text] = /^(\.examples\/[^(]+)\((\d+),\d+\): (.*)$/.exec(message) ?? [];
      const module = byFile.get(file);
      return module === undefined
        ? message
        : `${module.example.document}:${module.lines[Number(line) - 1]?.line}: ${text}`;
    });
}

/** Runs an example as a program of its own, against the servers of the tests, and returns what it wrote. Fails if it does. */
export async function runExample({ example, file }: ExampleModule): Promise<string> {
  const source = await fs.readFile(file, 'utf8');
  const redisUrl = process.env['REDIS_URL'] ?? 'redis://localhost:56390';
  await fs.writeFile(file, source.replaceAll('redis://localhost:6379', redisUrl));
  const program = Bun.spawn(['bun', file], { stdout: 'pipe', stderr: 'pipe', timeout: 20_000 });
  const [output, errors] = await Promise.all([
    new Response(program.stdout).text(),
    new Response(program.stderr).text(),
  ]);
  if ((await program.exited) !== 0) {
    throw new Error(`${example.document}:${example.line} failed: ${errors.trim() || 'it did not end in 20 seconds'}`);
  }
  return output;
}
