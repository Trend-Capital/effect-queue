// Prints every file that importing the given package loads. On Node only.
import { registerHooks } from 'node:module';

registerHooks({
  load: (url, context, nextLoad) => {
    process.stdout.write(`${url}\n`);
    return nextLoad(url, context);
  },
});
await import(process.argv[2] ?? '');
