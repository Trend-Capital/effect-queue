import { Effect } from 'effect';
import { spawn } from 'node:child_process';
import path from 'node:path';
import { eventually } from './job-test.util.ts';

/** Starts a file of `test/fixture` with Bun, and kills it with the scope. `lines` are the JSON values it wrote so far. */
export function startProcess(entry: string, args: ReadonlyArray<string>) {
  return Effect.acquireRelease(
    Effect.sync(() => {
      const child = spawn(process.execPath, [path.join(import.meta.dirname, '../fixture', entry), ...args], {
        stdio: ['ignore', 'pipe', 'inherit'],
      });
      const lines: Array<unknown> = [];
      let rest = '';
      child.stdout.setEncoding('utf8');
      child.stdout.on('data', (chunk: string) => {
        const parts = (rest + chunk).split('\n');
        rest = parts.pop() ?? '';
        lines.push(...parts.flatMap((part) => (part.startsWith('[') ? [JSON.parse(part) as unknown] : [])));
      });
      return {
        lines,
        signal: (signal: NodeJS.Signals) =>
          Effect.sync(() => {
            child.kill(signal);
          }),
        awaitLines: (count: number) =>
          eventually(
            Effect.sync(() => lines.length),
            (length) => length >= count,
            '15 seconds',
          ),
      };
    }),
    ({ signal }) => signal('SIGKILL'),
  );
}
