import { definePlugin, defineRule } from '@oxlint/plugins';
import type { ESTree } from '@oxlint/plugins';
import { basename, dirname, relative, sep } from 'node:path';

/** The rules this repo needs that Oxlint does not have. Each has passing and failing examples in the spec. */

const interfacePrefix = defineRule({
  create(context) {
    return {
      TSInterfaceDeclaration(node) {
        if (!/^I[A-Z]/.test(node.id.name)) {
          context.report({ node: node.id, message: 'Prefix interface names with I, for example IClock.' });
        }
      },
    };
  },
});

const enumMemberCase = defineRule({
  create(context) {
    return {
      TSEnumMember(node) {
        const name = node.id.type === 'Identifier' ? node.id.name : undefined;
        if (name !== undefined && !/^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$/.test(name)) {
          context.report({ node: node.id, message: `Name enum members in UPPER_CASE, not ${name}.` });
        }
      },
    };
  },
});

const nodeImport = defineRule({
  create(context) {
    return {
      ImportDeclaration(node) {
        if (
          node.source.value.startsWith('node:') &&
          node.specifiers.some((item) => item.type === 'ImportNamespaceSpecifier')
        ) {
          context.report({ node, message: "Default-import Node builtins: `import crypto from 'node:crypto'`." });
        }
      },
    };
  },
});

const doubleCast = defineRule({
  create(context) {
    return {
      TSAsExpression(node) {
        if (node.expression.type === 'TSAsExpression' && node.expression.typeAnnotation.type === 'TSUnknownKeyword') {
          context.report({ node, message: 'Avoid `as unknown as`; narrow or parse the value instead.' });
        }
      },
    };
  },
});

const COMPARISONS = new Set(['==', '!=', '===', '!==', '<', '<=', '>', '>=', 'in', 'instanceof']);
const PREDICATE_METHODS = new Set(['endsWith', 'every', 'has', 'includes', 'isArray', 'some', 'startsWith', 'test']);

/** Whether the expression is a boolean by its syntax alone: a plugin has no types to ask. */
function isBoolean(node: ESTree.Expression): boolean {
  switch (node.type) {
    case 'Literal':
      return typeof node.value === 'boolean';
    case 'UnaryExpression':
      return node.operator === '!';
    case 'BinaryExpression':
      return COMPARISONS.has(node.operator);
    case 'LogicalExpression':
      return isBoolean(node.right) && (node.operator === '??' || isBoolean(node.left));
    case 'ConditionalExpression':
      return isBoolean(node.consequent) && isBoolean(node.alternate);
    case 'ParenthesizedExpression':
      return isBoolean(node.expression);
    case 'CallExpression': {
      const { callee } = node;
      if (callee.type === 'Identifier') {
        return callee.name === 'Boolean' || /^(is|has|can)[A-Z]/.test(callee.name);
      }
      return (
        callee.type === 'MemberExpression' &&
        callee.property.type === 'Identifier' &&
        (PREDICATE_METHODS.has(callee.property.name) || /^(is|has|can)[A-Z]/.test(callee.property.name))
      );
    }
    default:
      return false;
  }
}

const booleanPrefix = defineRule({
  create(context) {
    return {
      VariableDeclarator(node) {
        if (node.id.type !== 'Identifier' || /^_?(is|has|can)[A-Z]/.test(node.id.name)) {
          return;
        }
        const annotation = node.id.typeAnnotation?.typeAnnotation;
        if (annotation ? annotation.type === 'TSBooleanKeyword' : node.init !== null && isBoolean(node.init)) {
          context.report({ node: node.id, message: `Name the boolean ${node.id.name} with an is, has or can prefix.` });
        }
      },
    };
  },
});

const KEBAB_CASE = /^[a-z0-9]+(-[a-z0-9]+)*$/;

const fileConvention = defineRule({
  create(context) {
    return {
      Program(node) {
        const path = relative(context.cwd, context.filename);
        const name = basename(path);
        for (const part of [...dirname(path).split(sep), name.replace(/\..*$/, '')]) {
          if (part !== '.' && !KEBAB_CASE.test(part)) {
            context.report({ node, message: `Use kebab-case for "${part}".` });
          }
        }
        const expected = name
          .replace(/-(service|worker|backend|schema|error)\.ts$/, '.$1.ts')
          .replace(/\.(type|util)s\.ts$/, '.$1.ts')
          .replace(/\.service\.interface\.ts$/, '.interface.ts');
        if (name !== expected) {
          context.report({ node, message: `Rename ${name} to ${expected}.` });
        }
      },
    };
  },
});

export default definePlugin({
  meta: { name: 'local' },
  rules: {
    'boolean-prefix': booleanPrefix,
    'double-cast': doubleCast,
    'enum-member-case': enumMemberCase,
    'file-convention': fileConvention,
    'interface-prefix': interfacePrefix,
    'node-import': nodeImport,
  },
});
