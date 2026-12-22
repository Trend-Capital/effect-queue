// The rules of this repo.
import js from '@eslint/js';
import vitest from '@vitest/eslint-plugin';
import { defineConfig } from 'eslint/config';
import prettier from 'eslint-config-prettier/flat';
import checkFile from 'eslint-plugin-check-file';
import importPlugin from 'eslint-plugin-import';
import globals from 'globals';
import tseslint from 'typescript-eslint';

const doubleCast = {
  selector: 'TSAsExpression > TSAsExpression.expression[typeAnnotation.type="TSUnknownKeyword"]',
  message: 'Avoid `as unknown as`; narrow or parse the value instead.',
};
const restrictedSyntax = [
  {
    selector: 'ForOfStatement[body.type!="BlockStatement"]',
    message: 'Wrap a for...of body in braces.',
  },
  {
    selector: 'ImportDeclaration[source.value=/^node:/] > ImportNamespaceSpecifier',
    message: "Default-import Node builtins: `import crypto from 'node:crypto'`.",
  },
];

export default defineConfig(
  { linterOptions: { reportUnusedDisableDirectives: 'off' } },
  {
    ignores: ['eslint.config.mjs', '**/dist/', 'research/', 'packages/*/test/upstream/effect/'],
  },
  js.configs.recommended,
  tseslint.configs.recommended,
  importPlugin.flatConfigs.recommended,
  importPlugin.flatConfigs.typescript,
  prettier,
  {
    languageOptions: {
      globals: globals.node,
      parserOptions: {
        projectService: true,
        tsconfigRootDir: import.meta.dirname,
      },
    },
    settings: {
      'import/resolver': { typescript: { alwaysTryTypes: true }, node: true },
    },
    rules: {
      '@typescript-eslint/no-unused-vars': 'off',
      '@typescript-eslint/no-empty-object-type': 'off',
      '@typescript-eslint/no-wrapper-object-types': 'off',
      'import/order': [
        'error',
        {
          alphabetize: { order: 'asc' },
          groups: [
            ['external', 'builtin'],
            ['internal', 'index', 'sibling', 'parent'],
          ],
        },
      ],
      'import/namespace': 'off',
      'import/no-unresolved': ['error', { ignore: ['^bun(:|$)'] }],
      'import/enforce-node-protocol-usage': ['error', 'always'],
      'no-return-assign': ['error', 'always'],
      'no-console': 'error',
      eqeqeq: ['error', 'always', { null: 'ignore' }],
    },
  },
  {
    files: ['**/*.ts'],
    rules: {
      '@typescript-eslint/no-floating-promises': 'error',
      '@typescript-eslint/no-misused-promises': 'error',
      '@typescript-eslint/promise-function-async': 'error',
      '@typescript-eslint/return-await': ['error', 'always'],
      'require-await': 'off',
      '@typescript-eslint/require-await': 'error',
      '@typescript-eslint/restrict-template-expressions': 'error',
      '@typescript-eslint/explicit-member-accessibility': [
        'error',
        { accessibility: 'explicit', overrides: { constructors: 'no-public' } },
      ],
      '@typescript-eslint/prefer-readonly': 'error',
      '@typescript-eslint/consistent-type-imports': 'error',
      '@typescript-eslint/consistent-type-definitions': ['error', 'type'],
      '@typescript-eslint/no-non-null-assertion': 'error',
      '@typescript-eslint/naming-convention': [
        'error',
        { selector: 'interface', format: ['PascalCase'], prefix: ['I'] },
        { selector: 'enumMember', format: ['UPPER_CASE'] },
        {
          selector: 'variable',
          types: ['boolean'],
          format: ['PascalCase'],
          prefix: ['is', 'has', 'can'],
          leadingUnderscore: 'allow',
        },
      ],
      'no-restricted-syntax': ['error', doubleCast, ...restrictedSyntax],
    },
  },
  {
    files: ['**/*.interface.ts'],
    rules: { '@typescript-eslint/consistent-type-definitions': 'off' },
  },
  {
    files: ['packages/*/{src,test,examples,bench}/**/*.ts'],
    plugins: { 'check-file': checkFile },
    rules: {
      'check-file/filename-naming-convention': ['error', { '**/*.ts': 'KEBAB_CASE' }, { ignoreMiddleExtensions: true }],
      'check-file/folder-naming-convention': ['error', { 'packages/*/{src,test,examples,bench}/**/': 'KEBAB_CASE' }],
      'check-file/filename-blocklist': [
        'error',
        {
          '**/*.types.ts': '*.type.ts',
          '**/*.service.interface.ts': '*.interface.ts',
          '**/*.utils.ts': '*.util.ts',
          '**/*-{service,worker,backend,schema,error}.ts': '*.<role>.ts',
        },
      ],
    },
  },
  {
    files: ['packages/*/test/**/*.ts', '**/*.spec.ts'],
    plugins: { vitest },
    rules: {
      'no-console': 'off',
      '@typescript-eslint/no-explicit-any': 'off',
      '@typescript-eslint/no-non-null-assertion': 'off',
      '@typescript-eslint/require-await': 'off',
      'no-restricted-syntax': ['error', ...restrictedSyntax],
      'vitest/consistent-test-it': ['error', { fn: 'it', withinDescribe: 'it' }],
    },
  },
);
