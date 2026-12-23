# effect-queue

An Effect-native job queue and durable workflow engine on Redis or Postgres.

- **Queues** with typed payloads and results, priorities, delays, retries, rate limits, deduplication and schedules.
- **Flows**: jobs that wait for other jobs, across queues.
- **Sandboxes**: handlers in worker threads or child processes.
- **Workflows**: `effect/workflow` programs that survive restarts, with steps that can run as jobs on your queues.

| Package                                             | What it is                                                           |
| --------------------------------------------------- | -------------------------------------------------------------------- |
| [`effect-queue`](packages/effect-queue/README.md)   | The library: queues, flows, workers, schedules, sandboxes, workflows |
| [`@effect-queue/nestjs`](packages/nestjs/README.md) | NestJS adapter: injectable queues, processor classes and lifecycle   |

Design notes: [`docs/design.md`](docs/design.md). Background research: [`research/README.md`](research/README.md).

Licence: [MIT](LICENSE).
