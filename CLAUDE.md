# effect-queue

An Effect-native job queue (BullMQ-like) with swappable backends and processor runtimes. Read `README.md` for the
API, `docs/design.md` for the architecture and decisions, and `research/README.md` for the background research.

## Coding standards

Before writing or reviewing code, read `CODING_STANDARDS.md`. Lint is in `eslint.config.mjs` and Prettier in `.prettierrc`.

## Checks

Run all of these before calling work done:

```sh
bun run redis:up    # e2e tests need Redis on localhost:56390 and Postgres on localhost:56391
bun test
bun run lint
bun run typecheck
bun run prettier:check
```

TypeScript is pinned to 6.0: `typescript-eslint` needs the TypeScript JS API, which TypeScript 7 (the Go compiler)
does not ship.

## Bun

Default to Bun instead of Node.js.

- Use `bun <file>` instead of `node <file>` or `ts-node <file>`.
- Use `bun test` instead of `jest` or `vitest`.
- Use `bun install` / `bun add` instead of npm, yarn or pnpm.
- Use `bun run <script>` instead of `npm run <script>`, and `bunx <package> <command>` instead of `npx`.
- Bun automatically loads `.env` (and `.env.test` under `bun test`), so don't use dotenv.
- In library code, use Effect's portable services instead of Bun APIs (`Redis.Redis`, not `Bun.redis`), so the
  platform stays swappable. Bun APIs are fine in tests and examples.
