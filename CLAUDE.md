# effect-queue

An Effect-native job queue with swappable backends and processor runtimes. A Bun workspace: the library is in
`packages/effect-queue`, its NestJS adapter in `packages/nestjs`, its web dashboard in `packages/dashboard`; tooling,
tests' config and docs are shared at the root, and every command runs from there. Read
`packages/effect-queue/README.md` for the API, with a page per topic in `docs/`, `docs/design.md` for the architecture
and decisions, and `research/README.md` for the background research.

## Coding standards

Before writing or reviewing code, read `CODING_STANDARDS.md`. Lint is configured in `oxlint.config.ts` and
formatting in `.oxfmtrc.json`.

## Checks

Run all of these before calling work done:

```sh
bun run services:up # e2e tests need Redis on localhost:56390 and Postgres on localhost:56391
bun run test        # Vitest on the Bun runtime; not `bun test`, which is Bun's own runner and cannot run these files
bun run lint
bun run typecheck
bun run format:check
```

After a change to `exports`, dependencies, `tsconfig*.json` or `scripts/`, also run `bun run check:package`: it packs the
packages and tries them in an app outside the repo. A change that users notice gets a line in `CHANGELOG.md`
(`docs/release.md` says how).

The type checker and linter are TypeScript 7 and Oxlint with Effect's own diagnostics added by `effect-tsgo`, which
patches both in `node_modules`. `bun install` does that through the `prepare` script.

- If Oxlint reports an unknown `effecttsgo` plugin, run `bun run prepare`.
- `typescript`, `oxlint`, `oxlint-tsgolint` and `@effect/tsgo` are pinned together: `@effect/tsgo` only patches the
  versions it lists in its README. Keep `@oxlint/plugins` on Oxlint's version, and the version in `.zed/settings.json`
  on `@effect/tsgo`'s.
- Effect's diagnostics come from Oxlint only (`"diagnostics": false` in `tsconfig.base.json`), so an editor shows each
  one once. An unstable part of Effect that the library starts to use goes in `allowedUnstableApis` there.
- Rules that Oxlint lacks are in `lint/local-rules.ts`, each with passing and failing examples in its spec.
- Warnings fail the lint. Silence one with `// oxlint-disable-next-line <rule>` and the reason.
- Zed needs the Oxc and "Effect Language Service (tsgo)" extensions.

## Dashboard

The page's sources are in `packages/dashboard/page`. After a change there, run `bun run --cwd packages/dashboard page`, which bundles
them into `src/page.asset.ts`, and commit both. A test fails if they differ. Never build HTML from strings there.

- `bun run lint` also type checks the examples in the READMEs and `docs/` and follows their links (`check:docs`). What
  an example leaves out is in `docs/prelude/` or in a `<!-- check -->` comment before it. Those marked `check run` also
  run, with the tests in `scripts/`.
- `bun run check:package` packs the packages and runs an app on them, with Node and Bun. Run it after a change in what a
  package exports or needs.

## Bun

Default to Bun instead of Node.js.

- Use `bun <file>` instead of `node <file>` or `ts-node <file>`.
- Tests are Vitest with `@effect/vitest` (`it.effect`, `it.live`), which is what Effect documents and tests itself
  with. They run on the Bun runtime (`bun run --bun vitest`), because `BunRedis` and `BunWorker` need it;
  `vitest.config.ts` refuses to start on Node. Use `bun run test`, or `bun run test <file>` for one file.
- Use `bun install` / `bun add` instead of npm, yarn or pnpm.
- Use `bun run <script>` instead of `npm run <script>`, and `bunx <package> <command>` instead of `npx`.
- Bun automatically loads `.env`, and `vitest.config.ts` loads `.env.test` for the tests, so don't use dotenv.
- In library code, use Effect's portable services instead of Bun APIs (`Redis.Redis`, not `Bun.redis`), so the
  platform stays swappable. Bun APIs are fine in tests and examples.
