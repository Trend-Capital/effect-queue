# effect-queue

An Effect-native job queue and durable workflow engine on Redis or Postgres.

- **Queues** with typed payloads and results, priorities, delays, retries, rate limits, deduplication and schedules.
- **Flows**: jobs that wait for other jobs, across queues.
- **Sandboxes**: handlers in worker threads or child processes.
- **Relay**: typed publish and subscribe between processes, with retained values and leases.
- **Workflows**: `effect/workflow` programs that survive restarts, with steps that can run as jobs on your queues.

| Package                                                                | What it is                                                           |
| ---------------------------------------------------------------------- | -------------------------------------------------------------------- |
| [`@trendcapital/effect-queue`](packages/effect-queue/README.md)        | The library: queues, flows, workers, schedules, sandboxes, workflows |
| [`@trendcapital/effect-queue-dashboard`](packages/dashboard/README.md) | Web dashboard: see and control the queues of a store, in any server  |
| [`@trendcapital/effect-queue-nestjs`](packages/nestjs/README.md)       | NestJS adapter: injectable queues, processor classes and lifecycle   |

Start with the [README of the library](packages/effect-queue/README.md). It leads to a page for each topic in [`docs/`](docs),
among them a [checklist for production](docs/production.md), a [comparison](docs/comparison.md) with BullMQ and
effect-mq, and how to come from [BullMQ](docs/migrate-from-bullmq.md) or [effect-mq](docs/migrate-from-effect-mq.md).

## Development

```sh
bun install
bun run services:up   # Redis 7 on localhost:56390 and Postgres 17 on localhost:56391 for the e2e tests
bun run test       # Vitest on Bun, about 6 minutes: unit, backend conformance (memory, BunRedis, NodeRedis, Postgres),
                   # worker, scheduler, sandbox (one file at a time), workflow (files in parallel), and Effect's
                   # own engine tests
bun run --bun vitest run --project workflow   # only the workflow tests
bun run test:upstream           # only Effect's engine tests, on this engine
bun run test:upstream:baseline  # the same tests on Effect's in-memory engine
bun run lint && bun run typecheck && bun run format:check   # lint also compiles the examples in the docs
bun run check:docs              # only those examples, and the links
bun run check:package           # packs the packages, installs them outside the repo and runs an app on them
bun run bench:workflow          # the workflow engine across hosts (containers), with faults and under load
bun packages/effect-queue/examples/email/main.ts [--sandbox]
bun packages/effect-queue/examples/report/main.ts          # a flow: a job that waits for others
bun packages/effect-queue/examples/order/main.ts           # a durable workflow; stop it mid-way and start it again
bun packages/dashboard/examples/main.ts                    # the dashboard on localhost:4000, over an app in memory
bun run --cwd packages/dashboard page                      # after a change in packages/dashboard/page
```

Design notes: [`docs/design.md`](docs/design.md). Background research: [`research/README.md`](research/README.md).

Changes: [`CHANGELOG.md`](CHANGELOG.md). Versions and releases: [`docs/release.md`](docs/release.md).

Licence: [MIT](LICENSE).
