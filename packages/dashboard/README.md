# @trendcapital/effect-queue-dashboard

A web dashboard for [effect-queue](../effect-queue/README.md): see what your queues do and act on it, from one web handler
that you mount in the server you have. It needs no definitions of your queues, no database of its own and no build step.

```sh
npm install @trendcapital/effect-queue-dashboard @trendcapital/effect-queue effect
```

It works with every backend, on Node 22.19 and later and on Bun. Try it with `bun packages/dashboard/examples/main.ts` in the
repo.

## Mount it

<!-- check
const Store = MemoryBackend.layer;
-->

```ts
import { Dashboard } from '@trendcapital/effect-queue-dashboard';

const dashboard = await Dashboard.open(Store, {
  authorize: async (request) => (await sessionOf(request))?.isAdmin === true,
});
```

`Store` is the layer of your backend, such as `RedisBackend.layer()` with its client. `open` connects, and rejects if it cannot.
`dashboard.fetch` is `(request: Request) => Promise<Response>`, and `dashboard.close()` closes the connection.

It works under any path without being told which. Send it the path itself and everything below, with every method:

```ts
// Bun
Bun.serve({ routes: { '/queues': dashboard.fetch, '/queues/*': dashboard.fetch } });

// Hono
app.all('/queues/*', (context) => dashboard.fetch(context.req.raw));

// Elysia
app.mount('/queues', dashboard.fetch);
```

Node's own server and Express have another kind of request. `toNodeHandler` translates, with or without a body parser
in front:

<!-- check
const app = express;
-->

```ts
import { toNodeHandler } from '@trendcapital/effect-queue-dashboard/node';

// node:http
http.createServer(toNodeHandler(dashboard.fetch)).listen(3000);

// Express
app.use('/queues', toNodeHandler(dashboard.fetch));
```

In a NestJS app it is a [module](../nestjs/README.md#dashboard), `DashboardModule`, on Express or Fastify and behind the guards of the app.

In an Effect app it is a layer of routes. It uses the `QueueBackend` that the app has, and `authorize` may use its services:

```ts
const Routes = Dashboard.layer({
  path: '/queues',
  authorize: (request) => Effect.map(Sessions, (sessions) => sessions.isAdmin(request.headers.get('cookie'))),
});
```

`Dashboard.make(options)` is the same as an Effect that gives `{ fetch }` and lives as long as its scope.

A dashboard shows one store. For an app that keeps queues in [several](../../docs/several-stores.md), open one for each,
with the layer of its backend and a path and `title` of its own.

## Who may see it

**The dashboard has no login. `authorize` is required**, and is asked about every request, the page included. Without it, `open`,
`make` and `layer` throw. It returns, now, as a promise or as an Effect:

| Answer                              | What happens                                                            |
| ----------------------------------- | ----------------------------------------------------------------------- |
| `true`                              | They see and do everything                                              |
| `{ actions, canAccessQueue, user }` | They see and do a part. What you leave out is not restricted            |
| a `Response`                        | It is sent: a redirect to your login, or a 401 that asks for a password |
| anything else                       | 403. Also for a session or an `Option` that was returned by mistake     |
| it throws, rejects or fails         | 500, and the log says why                                               |

<!-- check
const options: DashboardOptions = {
…
};
-->

```ts
authorize: async (request) => {
  const user = await userOf(request);
  if (user === undefined) {
    return Response.redirect('https://app.example.com/login');
  }
  return {
    user: user.email, // logged with every action
    actions: user.isAdmin ? DASHBOARD_ACTIONS : ['retry', 'promote'],
    canAccessQueue: (queue) => user.isAdmin || queue.startsWith(`${user.team}-`),
  };
},
```

- With `actions: []` they can only look. `readOnly: true` does that for everyone, whatever `authorize` says.
- A queue that they may not access is not listed, and asking for it answers as if it did not exist. In a flow, its jobs are shown
  as jobs that they may not see. They cannot cancel or remove a job "with those below it", as these can be on any queue.
- `authorize: 'allow-anyone'` leaves the dashboard open to whoever can reach the server. On a developer's machine, bind the
  server to `localhost` and set `origins` too: without it, a site whose name is made to point to your machine can act on it.

## What it does for safety

- **Changes only come from its own page.** A request that changes something is refused if another site may have made it: by the
  browser's `Sec-Fetch-Site`, or else by comparing `Origin` with `Host`. Behind a proxy that changes `Host`, and without TLS,
  neither works; say `origins: ['http://ops.internal']` then. With `origins`, only these are taken.
- **What is in a job stays text.** The page builds no HTML from strings, and its Content-Security-Policy lets the browser run
  the page's one script and nothing else, load nothing from elsewhere, and refuses to be framed. Trusted Types make the
  browser itself refuse to turn a text into HTML.
- **Secrets are hidden before they leave the server.** Fields named like `password`, `token`, `apiKey` or `cardNumber` are shown
  as `[redacted]`, at any depth, in payloads, results, errors, progress and metadata (`DEFAULT_REDACTED_FIELDS`). Give `redact` a list
  of your own, or `false`. A list does not search texts such as logs, stacks and reasons; a function gets those too:

  <!-- check
  const options: Partial<DashboardOptions> = {
  …
  };
  -->

  ```ts
  redact: (value, { queue, part, name }) => (part === 'log' || part === 'stack' ? undefined : value),
  ```

- **A request has a limit to what it can cost**: 50 jobs or about 2 MB of payloads for a page of jobs, 500 queues, 150 jobs of
  a flow, 200 lines of a log, a body of 64 kB, 20 seconds.
- Every action is logged with its fields and `user`. An error of the store is logged, and the browser gets only its short message.

## What it shows

- **Every queue** with its counts, longest wait, workers, limits, and what completed and failed in the last hour. Filter by name,
  sort by any column.
- **One queue**: completed and failed over 1 hour, 6 hours, 24 hours or 7 days, its live workers, its schedules, and its jobs by
  state, 50 at a time. Search them by type, indexed metadata and time.
- **Its lanes**, if it has any: what waits and runs in each, its limits and whether it is paused. The list has the lanes with
  waiting jobs; any other is found by its name.
- **One job**: payload, result, error with stack and causes, its attempts, log, progress, a timeline, and the flow that it is
  part of. Long values are cut, with a download of the whole.
- **Workflow executions**, on the queue of a workflow engine, with their status.

The charts need the store to count, which is off until you ask for it: `queue.keepMinuteCounts('14 days')`, or the button on the
queue's page.

And what it can do, if `authorize` permits it. The names are those of `actions`:

| On         | Actions                                                                           |
| ---------- | --------------------------------------------------------------------------------- |
| a queue    | `pause`, `resume`, `set-limits`, `keep-counts`                                    |
| a lane     | `pause-lane`, `resume-lane`, `set-lane-limits`                                    |
| a job      | `retry`, `promote`, `cancel`, `remove`, `change-priority`, `change-delay`, `copy` |
| many jobs  | `retry-all`, `promote-all`, `clean`, `drain`                                      |
| a schedule | `trigger-schedule`, `pause-schedule`, `resume-schedule`, `remove-schedule`        |

- Whatever deletes something or is for many jobs asks first, with the name of the queue and the number of jobs.
- An action for many jobs that takes over 15 seconds goes on in the background, one at a time for each queue. It stops if the
  server does; what is done by then stays done.
- `copy` adds a new job with the stored payload, options and metadata, without the deduplication key, the schedule or the flow.

## The load on your store

The page asks every 2 seconds (`refreshInterval`), and not while its tab is hidden. All browsers share each read, so a hundred
of them cost the store what one does, and nobody looking costs nothing. A read that takes long is made less often, so that it
takes at most a tenth of the time.

Two things to know:

- The store hands out whole jobs, so a page of jobs with payloads of 1 MB reads the first 10 of them, however little it shows.
- On Postgres, counts read the rows of a queue. With hundreds of thousands of stored jobs, set a longer `refreshInterval`.

## Options

| Option            | Default                   | What it does                                       |
| ----------------- | ------------------------- | -------------------------------------------------- |
| `authorize`       | required                  | Who may see and do what                            |
| `readOnly`        | `false`                   | Refuses every action                               |
| `redact`          | `DEFAULT_REDACTED_FIELDS` | Names of fields to hide, a function, or `false`    |
| `origins`         | that of the request       | The origins that changes are taken from            |
| `title`           | `'Queues'`                | The heading of the page                            |
| `refreshInterval` | `'2 seconds'`             | The least time between two reads of the same thing |

The page is one document of 53 kB (19 kB compressed; the handler does not compress it, your server or proxy can). It has a dark
and a light look, works on a phone and with the keyboard, names everything for screen readers, and asks nobody but your server. The JSON under
`queue-api/` is for the page and can change with any version.
