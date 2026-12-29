import { describe, expect, it } from '@effect/vitest';
import { runExample, typeCheckExamples, writeExamples } from './docs-example.util.ts';
import { brokenLinks, examplesOf, exportsOf, moduleOf, readDocuments } from './docs.util.ts';

const PRELUDE = {
  file: '../prelude.ts',
  names: exportsOf('export const Queue = 1;\nexport type Job = {};\nexport { Effect };'),
};

/** The module that the only example of `text` becomes. */
function moduleIn(text: string): string {
  const [example] = examplesOf('docs/a.md', text);
  return moduleOf(example!, PRELUDE)
    .map((line) => line.text)
    .join('\n');
}

describe('examplesOf', () => {
  it('finds each block of TypeScript with the line that it begins at', () => {
    const text = [
      '# A',
      '```ts',
      'a();',
      '```',
      '',
      '- item',
      '',
      '  ```ts',
      '  b();',
      '  ```',
      '```js',
      'c();',
      '```',
    ];
    expect(examplesOf('docs/a.md', text.join('\n'))).toEqual([
      { document: 'docs/a.md', line: 2, isRunnable: false, lines: [{ text: 'a();', line: 3 }] },
      { document: 'docs/a.md', line: 8, isRunnable: false, lines: [{ text: 'b();', line: 9 }] },
    ]);
  });

  it('puts a block into the code of the comment before it', () => {
    const text = ['<!-- check run', 'class A {', '…', '}', '-->', '', '```ts', 'a = 1;', '```'].join('\n');
    expect(examplesOf('docs/a.md', text)).toEqual([
      {
        document: 'docs/a.md',
        line: 7,
        isRunnable: true,
        lines: [
          { text: 'class A {', line: 2 },
          { text: 'a = 1;', line: 8 },
          { text: '}', line: 4 },
        ],
      },
    ]);
  });

  it('does not take a comment for a block that comes after other text', () => {
    const text = ['<!-- check run -->', '', 'Some text.', '', '```ts', 'a();', '```'].join('\n');
    expect(examplesOf('docs/a.md', text)[0]?.isRunnable).toBe(false);
  });

  it('refuses a block without an end', () => {
    expect(() => examplesOf('docs/a.md', '```ts\na();')).toThrow('docs/a.md:1');
  });
});

describe('moduleOf', () => {
  it('imports what the example uses and does not define', () => {
    expect(moduleIn('```ts\nconst job: Job = Queue;\n```')).toBe(
      "import { Queue, type Job } from '../prelude.ts';\nconst job: Job = Queue;\nexport {};",
    );
    expect(moduleIn('```ts\nconst Queue = 2;\n```')).toContain("import {  } from '../prelude.ts'");
  });

  it('puts imports first, and takes a file next to the example from the prelude', () => {
    const text =
      "```ts\n// a comment\nimport { a } from 'a'; // why\nimport { Queue } from './queue.ts';\na(Queue);\n```";
    expect(moduleIn(text).split('\n').slice(0, 2)).toEqual([
      "import { a } from 'a'; // why",
      "import { Queue } from '../prelude.ts';",
    ]);
  });

  it('puts a part of a generator into one', () => {
    const text = '```ts\nconst a = yield* Queue;\n```';
    expect(moduleIn(text)).toContain('export const example = Effect.gen(function* () {\nconst a = yield* Queue;\n});');
    expect(moduleIn(`<!-- check run -->\n\n${text}`)).toContain('await runExample(example);');
    expect(moduleIn('```ts\nEffect.gen(function* () {\n  yield* Queue;\n});\n```')).not.toContain('example');
  });
});

describe('brokenLinks', () => {
  it('names the links to files and headings that are not there, and leaves code alone', async () => {
    const text = [
      '# The `first` page: a start',
      '[here](#the-first-page-a-start) [there](README.md#nothing) [gone](gone.md) [web](https://example.com)',
      '```md',
      '[code](code.md)',
      '```',
    ];
    expect(await brokenLinks(new Map([['CHANGELOG.md', text.join('\n')]]))).toEqual([
      'CHANGELOG.md:2: README.md#nothing',
      'CHANGELOG.md:2: gone.md',
    ]);
  });
});

describe('the documents', async () => {
  const examples = (await writeExamples(await readDocuments())).filter(({ example }) => example.isRunnable);

  it.concurrent.each(examples.map((module) => [`${module.example.document}:${module.example.line}`, module] as const))(
    'have an example that runs at %s',
    async (_, module) => {
      expect(await runExample(module)).toBeTypeOf('string');
    },
    30_000,
  );
});

// Last, since it writes other examples in the place of those above.
describe('typeCheckExamples', () => {
  it('says where in a document the compiler found what', async () => {
    const text = '# A\n\n```ts\nyield* EmailQueue.dispatch({ to });\n```\n';
    const problems = await typeCheckExamples(await writeExamples(new Map([['docs/a.md', text]])));
    expect(problems.join('\n')).toMatch(/^docs\/a\.md:4: error TS\d+: .*subject/);
  });
});
