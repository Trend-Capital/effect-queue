// Runs the Redis specs on other systems than plain Redis, each in a container of its own:
//
//   bun run test:redis-systems                     every system
//   bun run test:redis-systems dragonfly redis-8   some of them
//   bun run test:redis-systems redis-8 --keep      leaves the container there, and prints what to set to use it
//
// `--port` is the first of eight ports on this machine that it uses, `--prefix` what the containers' names begin with.
import { parseArgs } from 'node:util';
import { REDIS_SYSTEMS, startRedisSystem } from './redis-system.util.ts';
import type { RunningSystem } from './redis-system.util.ts';

const { positionals, values } = parseArgs({
  allowPositionals: true,
  options: {
    keep: { type: 'boolean', default: false },
    port: { type: 'string', default: '29200' },
    prefix: { type: 'string', default: 'effect-queue-system' },
  },
});

const TESTS = 'packages/effect-queue/test';
const say = (line: string) => process.stdout.write(`${line}\n`);

/** Runs specs on a system, only for the Redis clients and for flows between two stores on it, and returns what Vitest says of them at the end. */
async function test({ env }: RunningSystem, paths: ReadonlyArray<string>, extra: Record<string, string> = {}) {
  const child = Bun.spawn(
    ['bun', 'run', '--bun', 'vitest', 'run', '-t', 'Redis|redis to redis', ...paths.map((path) => `${TESTS}/${path}`)],
    { env: { ...process.env, ...env, ...extra }, stdout: 'pipe', stderr: 'inherit' },
  );
  const output = await new Response(child.stdout).text();
  const isPassed = (await child.exited) === 0;
  // What the failover specs have counted, or else everything.
  say(isPassed ? (output.match(/^.* jobs added.*$/gm) ?? []).join('\n') : output);
  return { isPassed, summary: /^\s+Tests\s+(.*)$/m.exec(output)?.[1] ?? 'did not run' };
}

const names = positionals.length > 0 ? positionals : Object.keys(REDIS_SYSTEMS);
const rows: Array<{ system: string; version: string; specs: string; result: string }> = [];
let hasFailed = false;
for (const name of names) {
  const started = await startRedisSystem(name, Number(values.port), values.prefix);
  try {
    if (values.keep) {
      say(
        Object.entries(started.env)
          .map(([key, value]) => `${key}=${value}`)
          .join(' '),
      );
      continue;
    }
    const system = REDIS_SYSTEMS[name];
    const runs: Array<readonly [ReadonlyArray<string>, Record<string, string>]> = [
      [['backend', 'link', 'relay'], {}],
      // Their flows are over queues with unrelated names, which share a slot only if all do.
      [['flow', 'queue', 'worker', 'scheduler', 'monitor', 'workflow'], { REDIS_HASH_TAG: 'all' }],
      ...(system?.topology === 'single' ? [] : [[['redis-system'], {}] as const]),
    ];
    for (const [paths, extra] of runs) {
      const wanted = paths.filter((path) => system?.skips?.includes(path) !== true);
      const { isPassed, summary } = await test(started, wanted, extra);
      hasFailed ||= !isPassed;
      rows.push({ system: name, version: started.version, specs: wanted.join(', '), result: summary });
      say(`${name} ${started.version}: ${wanted.join(', ')}: ${summary}`);
    }
  } finally {
    if (!values.keep) {
      await started.stop();
    }
  }
}
if (rows.length > 0) {
  // oxlint-disable-next-line no-console -- the result of a script
  console.table(rows);
}
process.exitCode = hasFailed ? 1 : 0;
