# Effect's own engine tests

`effect/` holds test files copied unchanged from [Effect](https://github.com/Effect-TS/effect) at `effect@4.2.0`
(MIT, see `effect/LICENSE`):

| File here                                | In the Effect repo                                     |
| ---------------------------------------- | ------------------------------------------------------ |
| `effect/workflow/WorkflowEngine.test.ts` | `packages/effect/test/workflow/WorkflowEngine.test.ts` |
| `effect/workflow/DurableQueue.test.ts`   | `packages/effect/test/workflow/DurableQueue.test.ts`   |
| `effect/utils/gc.ts`                     | `packages/effect/test/utils/gc.ts`                     |

They are written for Effect's in-memory `WorkflowEngine`. `bun run test:upstream` runs them against
`QueueWorkflowEngine` on the memory backend instead. Nothing in the files is edited: a Vite plugin
(`upstream-suite.util.ts`) rewrites them as they load, so that `WorkflowEngine.layerMemory` is the queue engine
(`queue-engine.fixture.ts`) and the tests this engine fails on purpose run as expected failures. Those tests and the
reasons are the `EXPECTED_FAILURES` list in `upstream-suite.util.ts`. A test on that list that starts passing fails
the suite, as does any other test that stops passing.

`bun run test:upstream:baseline` runs the same files on Effect's own engine, to tell a difference of this engine from
a test that does not pass in this setup at all. One test is skipped by Effect itself under Bun.

The files are outside lint, formatting and type checking. To update them, copy the three files again from the Effect
version the project installs and run both scripts; the plugin throws if a file no longer has the import or a test
name it rewrites.
