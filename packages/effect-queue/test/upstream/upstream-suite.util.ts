import path from 'node:path';

/**
 * Tests of Effect's engine suite that this engine fails on purpose, by test name, with the reason. Each one is run
 * as an expected failure, so the suite also fails if one of them starts passing.
 */
export const EXPECTED_FAILURES: Readonly<Record<string, string>> = {
  'layerMemory closes finalizers registered before suspension':
    "A suspended run's finalizers are skipped, not kept until the execution completes.",
  'layerMemory closes every suspended run scope and wakes its parent when a finalizer dies':
    "A suspended run's finalizers are skipped, so the one that dies never runs.",
  'layerMemory does not wake a caller from a run that died before a resume':
    'A run that dies is retried; the caller does not get the defect of the first run.',
  'layerMemory defers finalizers of a replay after a defect until completion':
    'A run that dies is retried, and suspended runs do not keep their finalizers.',
  'layerMemory runs compensations when the engine is shut down':
    'Shutting down hands the run to another process and compensates nothing.',
  'layerMemory reruns an activity interrupted by replay preemption':
    "Waits for a third run that only a timer's wake landing inside the replay's activity causes; here the replay " +
    'reads the stored timer and finishes in two.',
};

const UPSTREAM_DIRECTORY = path.join(import.meta.dirname, 'effect');
const ENGINE_IMPORT = /^(import \{[^}]*)\bWorkflowEngine\b([^}]*\} from "effect\/workflow")$/m;

type TransformPlugin = {
  readonly name: string;
  readonly enforce: 'pre';
  readonly transform: (code: string, id: string) => string | undefined;
};

/**
 * Runs Effect's own engine tests, which are copied unchanged into `test/upstream/effect`, against this engine: each
 * file's `WorkflowEngine.layerMemory` becomes the queue engine, and the tests in `EXPECTED_FAILURES` become expected
 * failures. It throws when a file no longer has what it rewrites, so a new copy of the tests cannot drift silently.
 */
export function upstreamSuite(): TransformPlugin {
  return {
    name: 'effect-queue:upstream-suite',
    enforce: 'pre',
    transform(code, id) {
      const file = id.split('?')[0] ?? id;
      if (!file.startsWith(UPSTREAM_DIRECTORY) || !file.endsWith('.test.ts')) {
        return undefined;
      }
      if (!ENGINE_IMPORT.test(code)) {
        throw new Error(`${file}: expected a named import of WorkflowEngine from "effect/workflow"`);
      }
      let rewritten = code.replace(
        ENGINE_IMPORT,
        [
          '$1WorkflowEngine as EffectWorkflowEngine$2',
          'import { layerMemory } from "../../queue-engine.fixture.ts"',
          'const WorkflowEngine = { ...EffectWorkflowEngine, layerMemory }',
        ].join('; '),
      );
      if (path.basename(file) === 'WorkflowEngine.test.ts') {
        for (const name of Object.keys(EXPECTED_FAILURES)) {
          const registration = `it.effect(${JSON.stringify(name)},`;
          if (rewritten.split(registration).length !== 2) {
            throw new Error(`${file}: expected exactly one test named ${JSON.stringify(name)}`);
          }
          rewritten = rewritten.replace(registration, `it.effect.fails(${JSON.stringify(name)},`);
        }
      }
      return rewritten;
    },
  };
}
