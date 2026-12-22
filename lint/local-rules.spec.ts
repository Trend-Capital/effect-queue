import { describe, it } from '@effect/vitest';
import { RuleTester } from 'oxlint/plugins-dev';
import plugin from './local-rules.ts';

RuleTester.describe = describe;
RuleTester.it = it;
const tester = new RuleTester({ languageOptions: { parserOptions: { lang: 'ts' } } });

type Examples = { readonly valid: ReadonlyArray<string>; readonly invalid: ReadonlyArray<string> };

/** Each invalid example must be reported exactly once. */
function check(rule: string, { invalid, valid }: Examples): void {
  tester.run(rule, plugin.rules[rule]!, {
    valid: [...valid],
    invalid: invalid.map((code) => ({ code, errors: 1 })),
  });
}

check('interface-prefix', {
  valid: ['interface IClock {}', 'type Clock = {}'],
  invalid: ['interface Clock {}', 'interface Iclock {}', 'interface Item {}'],
});

check('enum-member-case', {
  valid: ["enum JobState { WAITING = 'waiting', TIMED_OUT = 'timed-out' }"],
  invalid: ["enum JobState { Waiting = 'waiting' }", "enum JobState { timedOut = 'timed-out' }"],
});

check('node-import', {
  valid: ["import crypto from 'node:crypto'", "import { join } from 'node:path'", "import * as Effect from 'effect'"],
  invalid: ["import * as crypto from 'node:crypto'"],
});

check('double-cast', {
  valid: ['const a = b as string', 'const a = b as unknown', 'const a = b as object as string'],
  invalid: ['const a = b as unknown as string'],
});

check('boolean-prefix', {
  valid: [
    'const isReady = a === b',
    'let hasRun = false',
    'let _isOpen: boolean',
    'const count = 1',
    'const name = a || b',
    'const found = items.find((item) => item === 1)',
    "const value: string | undefined = a ? 'x' : undefined",
  ],
  invalid: [
    'const ready = a === b',
    'let done = false',
    'let open: boolean',
    'const empty = !items.length',
    'const known = items.some((item) => item === 1)',
    'const both = a > 1 && isReady(b)',
    'const array = Array.isArray(a)',
    'const issue = a === b',
  ],
});

const inFile = (filename: string) => ({ code: '', filename: `/repo/${filename}`, cwd: '/repo' });
const FOLDER = 'packages/effect-queue/src';

tester.run('file-convention', plugin.rules['file-convention']!, {
  valid: ['job/job.worker.ts', 'job/job-id.util.spec.ts', 'index.ts', 'queue/queue.interface.ts'].map((name) =>
    inFile(`${FOLDER}/${name}`),
  ),
  invalid: [
    'jobWorker.ts',
    'JobQueue/index.ts',
    'job.types.ts',
    'job.utils.ts',
    'job.service.interface.ts',
    'redis-backend.ts',
    'job-worker.ts',
  ].map((name) => ({ ...inFile(`${FOLDER}/${name}`), errors: 1 })),
});
