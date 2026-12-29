import { recommended as effectRecommended } from '@effect/tsgo/oxlint-presets';
import { defineConfig } from 'oxlint';

// Effect's recommended rules, plus this repo's own.
export default defineConfig({
  extends: [effectRecommended],
  plugins: ['typescript', 'import', 'unicorn', 'oxc'],
  jsPlugins: ['./lint/local-rules.ts'],
  options: { typeAware: true, denyWarnings: true },
  categories: { correctness: 'error' },
  ignorePatterns: [
    'dist/',
    'node_modules/',
    'research/',
    'packages/*/test/upstream/effect/',
    'packages/dashboard/src/page.asset.ts',
  ],
  rules: {
    // A handler may fail with anything, so `unknown` errors are part of this library's contract.
    'effecttsgo/any-unknown-in-error-context': 'off',
    curly: 'error',
    eqeqeq: ['error', 'always', { null: 'ignore' }],
    'import/no-duplicates': 'off', // `import type` stays a statement of its own next to the value import.
    'local/boolean-prefix': 'error',
    'local/double-cast': 'error',
    'local/enum-member-case': 'error',
    'local/interface-prefix': 'error',
    'local/node-import': 'error',
    'no-array-constructor': 'error',
    'no-case-declarations': 'error',
    'no-console': 'error',
    'no-empty': 'error',
    'no-fallthrough': 'error',
    'no-prototype-builtins': 'error',
    'no-regex-spaces': 'error',
    'no-restricted-imports': [
      'error',
      {
        paths: [
          { name: 'bun:test', message: 'Import from @effect/vitest.' },
          { name: 'vitest', message: 'Import from @effect/vitest.' },
          { name: '@effect/vitest', importNames: ['test'], message: 'Use it, it.effect or it.live.' },
        ],
      },
    ],
    'no-return-assign': ['error', 'always'],
    'no-unused-vars': 'off', // TypeScript reports these.
    'no-var': 'error',
    'prefer-const': 'error',
    'prefer-rest-params': 'error',
    'prefer-spread': 'error',
    'typescript/ban-ts-comment': 'error',
    'typescript/consistent-type-definitions': ['error', 'type'],
    'typescript/consistent-type-imports': 'error',
    'typescript/explicit-member-accessibility': [
      'error',
      { accessibility: 'explicit', overrides: { constructors: 'no-public' } },
    ],
    'typescript/no-explicit-any': 'error',
    'typescript/no-floating-promises': ['error', { ignoreVoid: false }],
    'typescript/no-misused-promises': 'error',
    'typescript/no-namespace': 'error',
    'typescript/no-non-null-assertion': 'error',
    'typescript/no-require-imports': 'error',
    'typescript/no-unnecessary-type-constraint': 'error',
    'typescript/no-unsafe-argument': 'error',
    'typescript/no-unsafe-assignment': 'error',
    'typescript/no-unsafe-call': 'error',
    'typescript/no-unsafe-function-type': 'error',
    'typescript/no-unsafe-member-access': 'error',
    'typescript/no-unsafe-return': 'error',
    'typescript/prefer-readonly': 'error',
    'typescript/promise-function-async': 'error',
    'typescript/require-await': 'error',
    'typescript/restrict-template-expressions': 'error',
    'typescript/return-await': ['error', 'always'],
    'unicorn/no-useless-spread': 'off', // It reports copies made because the original changes during the loop.
    'unicorn/prefer-node-protocol': 'error',
  },
  overrides: [
    { files: ['**/*.interface.ts'], rules: { 'typescript/consistent-type-definitions': 'off' } },
    { files: ['packages/*/{src,test,examples,bench}/**/*.ts'], rules: { 'local/file-convention': 'error' } },
    {
      files: ['packages/*/test/**/*.ts', '**/*.spec.ts'],
      plugins: ['typescript', 'import', 'unicorn', 'oxc', 'vitest'],
      rules: {
        'vitest/consistent-test-it': ['error', { fn: 'it', withinDescribe: 'it' }],
        // These do not know `it.live` and `it.effect`, and report every `expect` inside one.
        'vitest/no-standalone-expect': 'off',
        'vitest/valid-title': 'off', // It takes a title held in a variable for a missing one.
        'local/double-cast': 'off',
        'no-console': 'off',
        'typescript/no-explicit-any': 'off',
        'typescript/no-non-null-assertion': 'off',
        'typescript/require-array-sort-compare': 'off',
        'typescript/require-await': 'off',
        // Tests fail with plain errors on purpose, and their schemas only live as long as the test.
        'effecttsgo/all-of-map-to-for-each': 'off', // Workflows are tested with both, as users write both.
        'effecttsgo/global-error-in-effect-failure': 'off',
        'effecttsgo/schema-class-missing-brand': 'off',
        'effecttsgo/schema-number': 'off',
      },
    },
  ],
});
