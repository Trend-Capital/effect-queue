# Versions and releases

## What a version promises

- **All packages have the same version** and are released together. `@effect-queue/nestjs` asks for `effect-queue` of
  the same minor version while it is `0.x`.
- **Before 1.0, a minor version may break the API** (`0.2.0` to `0.3.0`), and a patch may not. From 1.0 on it is semver as usual.
- **The API is what the entry points in `exports` give you.** Other files of the package cannot be imported.
- **Stored data is part of the promise.** A version reads the jobs of every version before it since the last major one (before 1.0:
  of the last minor one), and upgrades a Postgres database itself. If it stores something that older workers cannot handle, the changelog
  says to upgrade all processes first, and it is only stored once the feature is used.
- **Peer ranges are tested at both ends.** `bun run check:package` installs the packages with the lowest versions that they allow and with the newest.
  Raising the lowest one is a minor version.

### Which Effect

`effect` `^4.2.0`. The whole test suite was run on both sides of that line on 2026-12-28:

| Effect | Result                                                                                                                                                   |
| ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 4.2.2  | passes                                                                                                                                                   |
| 4.2.0  | passes, but for a Postgres test of a shutdown while the server is silent. `@effect/sql-pg` 4.2.2 is the lowest for Postgres, and asks for `effect` 4.2.2 |
| 4.1.7  | fails: retries of workflow activities on a durable schedule (26 tests), and the same Postgres test                                                       |

`@effect/sql-pg` is an optional peer for that reason only: the library does not import it, but a package manager can now
warn about a version that is not safe to use.

## What is in a package

`bun run pack` builds the packages and packs them into `out/`. In the repo, `exports` lead to the TypeScript source, so tests,
examples and the packages among each other need no build. The packed `package.json` has them lead to `dist/`; it is written in a copy
of the package (`scripts/package.util.ts`). `"private": true` in the repo's own `package.json` files stops an `npm publish` in the
wrong folder, which would publish the source.

`bun run check:package` packs them and installs the tarballs in an empty project outside the repo, once with npm for Node and once
with Bun. There it type checks the app in `consumer/` with both ways of resolving modules, and runs it against Redis and
Postgres. `--peers lowest` does so with the lowest versions of the peers, and `--keep` leaves the project for a look.

A new package needs a `tsconfig.build.json`, and a new subpath only its line in `exports` and in the README's table of entry points.
`scripts/package.util.spec.ts` checks both, and the peers, with the other tests.

## The changelog

[`CHANGELOG.md`](../CHANGELOG.md) is written by hand, for users, and every package contains it. A change that they notice adds a line under
"Unreleased" in the same commit: what they can do now, or must do, not how it works inside. Put it under "Before you upgrade" if
it needs an order of steps, "Breaking" if working code has to change, else "Added", "Changed" or "Fixed". Only what was in
a release can be fixed: a bug that came and went between two of them has no line. To see what may be missing:

```sh
git log --oneline "$(git log -1 --format=%h -- CHANGELOG.md)"..HEAD -- packages/*/src
```

## Making a release

A person does this; nothing in the repo publishes.

1. Set the new version in every `packages/*/package.json` and in `packages/effect-queue/src/version.util.ts` (a test compares them), run `bun install`, and rename "Unreleased" in the changelog to the version and
   the date.
2. Commit, and run all checks of `CLAUDE.md` on that commit. Tag it `v<version>` and push the tag: the READMEs on npm link to files at that tag.
3. `bun run check:package`. It leaves the tarballs that it checked in `out/`.
4. `npm publish ./out/effect-queue-<version>.tgz`, then the same for `./out/effect-queue-nestjs-<version>.tgz` and
   `./out/effect-queue-dashboard-<version>.tgz`, which need the first. npm asks
   for the one-time password.
