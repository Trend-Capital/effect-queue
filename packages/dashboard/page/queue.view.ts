import { JobState } from '@trendcapital/effect-queue';
import type { LaneOverview, StoredLaneLimits } from '@trendcapital/effect-queue';
import type { OwnLimits } from '../src/action.definition.ts';
import type {
  JobRow,
  JobsResponse,
  LanesResponse,
  QueueResponse,
  ScheduleRow,
  SchedulesResponse,
  WorkflowsResponse,
} from '../src/api.type.ts';
import { actionButton, confirmAction, named, run } from './act.ts';
import { url } from './api.ts';
import { charts } from './chart.ts';
import { h } from './dom.ts';
import type { Child } from './dom.ts';
import { absolute, duration, many, number, short, toLocalInput } from './format.ts';
import { currentRoute, jobLink, link, linkWith, queueLink } from './route.ts';
import { can } from './state.ts';
import {
  badge,
  button,
  durationField,
  durationIn,
  field,
  notice,
  splitDuration,
  stateName,
  table,
  time,
} from './ui.ts';
import type { View } from './view.type.ts';

const TABS = [
  JobState.WAITING,
  JobState.ACTIVE,
  JobState.DELAYED,
  JobState.WAITING_CHILDREN,
  JobState.COMPLETED,
  JobState.FAILED,
  JobState.CANCELLED,
] as const;
type FinishedState = JobState.COMPLETED | JobState.FAILED | JobState.CANCELLED;
const FINISHED: ReadonlySet<string> = new Set([JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED]);
const RANGES = [
  [60, '1 hour'],
  [360, '6 hours'],
  [1_440, '24 hours'],
  [10_080, '7 days'],
] as const;
const COUNTS_KEPT_MS = 14 * 86_400_000;

/** The fields that jobs are searched by, as they are in the address of the view. */
type Search = {
  readonly name: string;
  readonly metadata: ReadonlyArray<string>;
  readonly after: string;
  readonly before: string;
};

function currentSearch(): Search {
  const { query } = currentRoute();
  const text = (name: string) => query.get(name) ?? '';
  return {
    name: text('name'),
    metadata: text('metadata')
      .split('\n')
      .filter((pair) => pair !== ''),
    after: text('after'),
    before: text('before'),
  };
}

export function queueView(queue: string, tab: string = JobState.WAITING): View {
  const { query } = currentRoute();
  const cursor = query.get('cursor') ?? undefined;
  const summary = url('queue', { queue, minutes: query.get('minutes') ?? undefined });
  const search = currentSearch();
  const list = {
    schedules: url('schedules', { queue, cursor }),
    lanes: url('lanes', { queue, cursor, lane: query.get('lane') ?? undefined }),
    workflows: url('workflows', { queue, cursor }),
    workers: undefined,
  }[tab];
  const jobs =
    tab in { lanes: 1, schedules: 1, workflows: 1, workers: 1 }
      ? undefined
      : url('jobs', { queue, state: tab === 'any' ? undefined : tab, ...search, cursor });
  return {
    title: queue,
    needs: () => [summary, ...(list === undefined ? [] : [list]), ...(jobs === undefined ? [] : [jobs])],
    render: (data) => {
      const found = data<QueueResponse>(summary);
      return (
        found && [
          header(found),
          activity(found),
          tabs(found, tab, search),
          h(
            'section',
            { 'data-key': `tab-${tab}`, 'aria-label': tab === 'any' ? 'Jobs in any state' : stateName(tab) },
            jobs !== undefined && jobList(found, tab, search, data<JobsResponse>(jobs)),
            tab === 'lanes' && list !== undefined && lanes(found, data<LanesResponse>(list)),
            tab === 'schedules' && list !== undefined && schedules(queue, data<SchedulesResponse>(list)),
            tab === 'workflows' && list !== undefined && workflows(data<WorkflowsResponse>(list)),
            tab === 'workers' && workers(found),
          ),
        ]
      );
    },
  };
}

function header({ queue, rateLimitDelayMs }: QueueResponse): Child {
  const { counts, isPaused, limits, name, workers: alive } = queue;
  const limitTexts = [
    ...textsOf(limits),
    ...(limits.perLane === undefined ? [] : textsOf(limits.perLane).map((text) => `${text} in each lane`)),
  ];
  return [
    h('nav', { class: 'crumbs', 'aria-label': 'Where you are' }, h('a', { href: link([]) }, 'All queues')),
    h(
      'div',
      { class: 'heading' },
      h('h1', { tabindex: -1 }, name, ' ', isPaused && badge('paused', 'Paused')),
      h(
        'div',
        { class: 'buttons' },
        isPaused
          ? actionButton('resume', 'Resume', () => run({ action: 'resume', queue: name }))
          : actionButton('pause', 'Pause', () => run({ action: 'pause', queue: name })),
        actionButton('set-limits', 'Limits…', () => askLimits(queue)),
        actionButton('drain', 'Drain…', () => askDrain(queue), true),
      ),
    ),
    limitTexts.length > 0 && h('p', { class: 'quiet' }, `Limits: ${limitTexts.join(', ')}.`),
    rateLimitDelayMs > 0 &&
      notice('info', `A rate limit holds this queue up for another ${duration(rateLimitDelayMs)}.`),
    isPaused && notice('warning', 'This queue is paused. Its workers finish what they have, and start nothing new.'),
    !isPaused &&
      alive === 0 &&
      counts.waiting > 0 &&
      notice('warning', `${many(counts.waiting, 'job waits', 'jobs wait')}, and no worker of this queue is alive.`),
  ];
}

function textsOf({ concurrency, rate }: StoredLaneLimits): ReadonlyArray<string> {
  return [
    ...(concurrency === undefined ? [] : [`at most ${number(concurrency)} at once`]),
    ...(rate === undefined ? [] : [`at most ${number(rate.max)} started in ${duration(rate.duration)}`]),
  ];
}

function activity({ activity: series, ended, queue }: QueueResponse): Child {
  if (series === undefined) {
    return h(
      'p',
      { class: 'quiet', 'data-key': 'no-counts' },
      'This queue does not count its jobs over time. ',
      can('keep-counts') &&
        button('Count from now on', () => run({ action: 'keep-counts', queue: queue.name, keepForMs: COUNTS_KEPT_MS })),
    );
  }
  const current = Number(currentRoute().query.get('minutes') ?? 60);
  return h(
    'section',
    { 'aria-label': 'Jobs that ended', 'data-key': 'activity' },
    h(
      'nav',
      { class: 'ranges', 'aria-label': 'Time' },
      RANGES.map(([minutes, name]) =>
        h(
          'a',
          {
            href: linkWith({ minutes: minutes === 60 ? undefined : String(minutes) }),
            'aria-current': minutes === current ? 'true' : undefined,
          },
          name,
        ),
      ),
    ),
    charts('queue', series),
    ended !== undefined &&
      h(
        'p',
        { class: 'quiet' },
        `Since ${absolute(ended.since)}: ${number(ended.total.completed)} completed, ${number(ended.total.failed)} failed, ${number(ended.total.cancelled)} cancelled.`,
      ),
  );
}

function tabs({ hasLanes, hasWorkflows, queue }: QueueResponse, tab: string, search: Search): Child {
  const hasIndexed = search.name !== '' || search.metadata.length > 0;
  const { query } = currentRoute();
  const keep = new URLSearchParams(query);
  keep.delete('cursor');
  keep.delete('lane');
  const item = (name: string, text: string, count?: number) =>
    h(
      'a',
      {
        href: link(['queue', queue.name, name], keep),
        'aria-current': name === tab ? 'page' : undefined,
        'data-key': name,
      },
      text,
      count !== undefined && h('span', { class: count === 0 ? 'count zero' : 'count' }, short(count)),
    );
  return h(
    'nav',
    { class: 'tabs', 'aria-label': 'Jobs by state, and more' },
    (hasIndexed || tab === 'any') && item('any', 'Any state'),
    TABS.map((state) => item(state, stateName(state), queue.counts[state])),
    (hasLanes || tab === 'lanes') && item('lanes', 'Lanes'),
    item('schedules', 'Schedules'),
    item('workers', 'Workers', queue.workers),
    (hasWorkflows || tab === 'workflows') && item('workflows', 'Workflows'),
  );
}

function jobList(found: QueueResponse, tab: string, search: Search, response: JobsResponse | undefined): Child {
  const { queue } = found;
  const isSearched = Object.values(search).some((value) => value.length > 0);
  const hasCursor = currentRoute().query.has('cursor');
  return [
    h(
      'div',
      { class: 'heading' },
      searchForm(queue.name, tab, search),
      h('div', { class: 'buttons' }, bulkButtons(found, tab)),
    ),
    response !== undefined &&
      (response.jobs.length === 0
        ? h(
            'p',
            { class: 'quiet' },
            response.next !== undefined
              ? 'None of the jobs looked at so far match. There are more to look at.'
              : isSearched
                ? 'No job matches. By type and metadata, only jobs are found whose queue has an index of them.'
                : hasCursor
                  ? 'There are no more jobs.'
                  : 'There are no jobs here.',
          )
        : table(
            'Jobs',
            [
              { name: 'Job', class: 'main is-wide' },
              ...(tab === 'any' ? [{ name: 'State' }] : []),
              { name: timeColumn(tab) },
              { name: 'Attempts', class: 'number' },
              { name: '', class: 'actions' },
            ],
            response.jobs.map((job) => jobRow(queue.name, tab, job, response.now)),
          )),
    pager(response?.next),
  ];
}

function timeColumn(tab: string): string {
  switch (tab) {
    case JobState.ACTIVE:
      return 'Started';
    case JobState.DELAYED:
      return 'Due';
    case JobState.COMPLETED:
    case JobState.FAILED:
    case JobState.CANCELLED:
      return 'Ended';
    default:
      return 'Added';
  }
}

function timeOf(tab: string, job: JobRow): number | undefined {
  switch (tab) {
    case JobState.ACTIVE:
      return job.processedAt;
    case JobState.DELAYED:
      return job.processAt;
    case JobState.COMPLETED:
    case JobState.FAILED:
    case JobState.CANCELLED:
      return job.finishedAt;
    default:
      return job.createdAt;
  }
}

function jobRow(queue: string, tab: string, job: JobRow, now: number) {
  const {
    attemptsMade,
    failedReason,
    finishedAt,
    id,
    lane,
    maxAttempts,
    metadata,
    name,
    preview,
    priority,
    processedAt,
    progress,
    state,
  } = job;
  const action =
    state === JobState.FAILED || state === JobState.CANCELLED
      ? actionButton('retry', 'Retry', () => run({ action: 'retry', queue, id }))
      : state === JobState.DELAYED && actionButton('promote', 'Run now', () => run({ action: 'promote', queue, id }));
  const ran = finishedAt !== undefined && processedAt !== undefined ? finishedAt - processedAt : undefined;
  return {
    key: id,
    cells: [
      h(
        'div',
        { class: 'job' },
        h(
          'div',
          null,
          name !== undefined && h('strong', null, name, ' '),
          h('a', { href: jobLink(queue, id), class: 'id', title: id }, id),
          priority > 0 && h('small', null, ` priority ${number(priority)}`),
          lane !== undefined && h('small', null, ` lane ${lane}`),
        ),
        (state === JobState.FAILED || state === JobState.CANCELLED || attemptsMade > 0) &&
          failedReason !== undefined &&
          h('div', { class: 'reason' }, failedReason),
        progress !== undefined && state === JobState.ACTIVE && h('div', { class: 'preview' }, `Progress: ${progress}`),
        h('div', { class: 'preview' }, preview),
        tags(metadata),
      ),
      ...(tab === 'any' ? [badge(state)] : []),
      h(
        'span',
        null,
        time(timeOf(tab, job), now),
        ran !== undefined && h('small', { class: 'ran' }, ` ran ${duration(ran)}`),
      ),
      `${number(attemptsMade)} of ${number(maxAttempts)}`,
      action,
    ],
  };
}

export function tags(metadata: Readonly<Record<string, string>> | undefined): Child {
  const fields = Object.entries(metadata ?? {});
  return (
    fields.length > 0 &&
    h(
      'ul',
      { class: 'tags', 'aria-label': 'Metadata' },
      fields.map(([name, value]) => h('li', null, h('span', null, `${name}: `), value)),
    )
  );
}

function pager(next: string | undefined): Child {
  const hasCursor = currentRoute().query.has('cursor');
  return (
    (next !== undefined || hasCursor) &&
    h(
      'nav',
      { class: 'pager', 'aria-label': 'Pages' },
      hasCursor && h('a', { href: linkWith({ cursor: undefined }) }, 'First page'),
      next !== undefined && h('a', { href: linkWith({ cursor: next }) }, 'Next page'),
    )
  );
}

function searchForm(queue: string, tab: string, search: Search): Child {
  const isSearched = Object.values(search).some((value) => value.length > 0);
  const atTime = (value: string) => (value === '' ? '' : toLocalInput(Number(value)));
  const onsubmit = (event: SubmitEvent) => {
    event.preventDefault();
    const values = new FormData(event.target as HTMLFormElement);
    const text = (name: string) => ((values.get(name) as string | null) ?? '').trim();
    const at = (name: string) => (text(name) === '' ? '' : String(new Date(text(name)).getTime()));
    const metadata = text('metadata')
      .split(/[\n,]/)
      .map((pair) => pair.trim())
      .filter((pair) => pair.includes('='))
      .join('\n');
    location.hash = linkWith({
      name: text('name'),
      metadata,
      after: at('after'),
      before: at('before'),
      cursor: undefined,
    });
  };
  return h(
    'details',
    { class: 'search', open: isSearched, 'data-key': 'search' },
    h('summary', null, 'Search'),
    h(
      'form',
      { onsubmit },
      field('Type', h('input', { name: 'name', value: search.name, autocomplete: 'off' })),
      field(
        'Metadata',
        h('input', {
          name: 'metadata',
          value: search.metadata.join(', '),
          placeholder: 'tenant=acme',
          autocomplete: 'off',
        }),
      ),
      field('Added from', h('input', { name: 'after', type: 'datetime-local', value: atTime(search.after) })),
      field('Added before', h('input', { name: 'before', type: 'datetime-local', value: atTime(search.before) })),
      h('button', { type: 'submit', class: 'primary' }, 'Search'),
      isSearched && h('a', { href: queueLink(queue, tab === 'any' ? undefined : tab) }, 'Clear'),
    ),
  );
}

function bulkButtons({ queue }: QueueResponse, tab: string): Child {
  const count = tab in queue.counts ? queue.counts[tab as JobState] : 0;
  if (count === 0) {
    return undefined;
  }
  return [
    FINISHED.has(tab) &&
      actionButton('retry-all', 'Retry all…', () => askRetryAll(queue.name, tab as FinishedState, count)),
    tab === JobState.DELAYED && actionButton('promote-all', 'Run all now…', () => askPromoteAll(queue.name, count)),
    tab !== JobState.ACTIVE &&
      tab !== 'any' &&
      actionButton(
        'clean',
        'Clean…',
        () => askClean(queue.name, tab as Exclude<JobState, JobState.ACTIVE>, count),
        true,
      ),
  ];
}

function askRetryAll(queue: string, state: FinishedState, count: number): void {
  confirmAction({
    title: `Retry the ${state} jobs of ${queue}?`,
    body: [
      h(
        'p',
        null,
        `${many(count, 'job')} in `,
        named(queue),
        ` ${count === 1 ? 'is' : 'are'} ${state}. They run again as if they were new.`,
      ),
      field(
        'How many at most',
        h('input', { name: 'limit', type: 'number', min: 1, value: count, required: true }),
        'Those that ended first go first.',
      ),
    ],
    confirm: 'Retry them',
    request: (values) => ({ action: 'retry-all', queue, state, limit: Number(values.get('limit')) }),
    countText: (done) => `${many(done, 'job')} of ${queue} in line again.`,
  });
}

function askPromoteAll(queue: string, count: number): void {
  confirmAction({
    title: `Run the delayed jobs of ${queue} now?`,
    body: [
      h(
        'p',
        null,
        `${many(count, 'job')} in `,
        named(queue),
        ` ${count === 1 ? 'goes' : 'go'} in line at once, whenever they were due.`,
      ),
    ],
    confirm: `Run ${many(count, 'job')} now`,
    request: () => ({ action: 'promote-all', queue }),
    countText: (done) => `${many(done, 'job')} of ${queue} in line now.`,
  });
}

function askClean(queue: string, state: Exclude<JobState, JobState.ACTIVE>, count: number): void {
  const isFinished = FINISHED.has(state);
  confirmAction({
    title: `Remove ${stateName(state).toLowerCase()} jobs of ${queue}?`,
    body: [
      h(
        'p',
        null,
        `There ${count === 1 ? 'is' : 'are'} ${many(count, `${stateName(state).toLowerCase()} job`)} in `,
        named(queue),
        '. Those removed are gone for good.',
      ),
      field(
        isFinished ? 'Remove those that ended longer ago than' : 'Remove those that were added longer ago than',
        durationField('age', '', 'hours'),
        `With 0 it removes all ${number(count)}.`,
      ),
    ],
    confirm: 'Remove them',
    isDangerous: true,
    request: (values) => ({ action: 'clean', queue, state, olderThanMs: durationIn(values, 'age') }),
    countText: (done) => `${many(done, 'job')} of ${queue} removed.`,
  });
}

function askDrain({ counts, name }: QueueResponse['queue']): void {
  confirmAction({
    title: `Drain ${name}?`,
    body: [
      h(
        'p',
        null,
        `This removes ${counts.waiting === 1 ? 'the 1 job' : `all ${number(counts.waiting)} jobs`} waiting in `,
        named(name),
        ' for good. Jobs that run or have ended stay.',
      ),
      h(
        'label',
        { class: 'check' },
        h('input', { name: 'delayed', type: 'checkbox' }),
        `Remove the ${number(counts.delayed)} delayed ${counts.delayed === 1 ? 'job' : 'jobs'} too`,
      ),
    ],
    confirm: `Drain ${name}`,
    isDangerous: true,
    request: (values) => ({ action: 'drain', queue: name, delayed: values.has('delayed') }),
    countText: (done) => `${many(done, 'job')} of ${name} removed.`,
  });
}

function limitFields({ concurrency, rate }: StoredLaneLimits): ReadonlyArray<Child> {
  const [every, unit] = splitDuration(rate?.duration ?? 1_000);
  return [
    field(
      'Jobs that run at once',
      h('input', { name: 'concurrency', type: 'number', min: 1, value: concurrency ?? '' }),
    ),
    field('Jobs that start', h('input', { name: 'max', type: 'number', min: 1, value: rate?.max ?? '' })),
    field('in each', durationField('every', every, unit, false)),
  ];
}

function limitsIn(values: FormData): OwnLimits {
  const integer = (name: string) => (values.get(name) === '' ? null : Number(values.get(name)));
  const max = integer('max');
  return {
    concurrency: integer('concurrency'),
    rate: max === null ? null : { max, durationMs: durationIn(values, 'every') },
  };
}

function askLimits({ limits, name }: QueueResponse['queue']): void {
  confirmAction({
    title: `Limits of ${name}`,
    body: [
      h('p', null, 'They hold for all workers of the queue together, from now on. Leave a field empty for no limit.'),
      ...limitFields(limits),
    ],
    confirm: 'Set the limits',
    request: (values) => ({ action: 'set-limits', queue: name, ...limitsIn(values) }),
  });
}

function askLimitsPerLane({ limits, name }: QueueResponse['queue']): void {
  confirmAction({
    title: `Limits of each lane of ${name}`,
    body: [
      h('p', null, 'They hold for every lane that has no limits of its own. Leave a field empty for no limit.'),
      ...limitFields(limits.perLane ?? {}),
    ],
    confirm: 'Set the limits',
    request: (values) => ({
      action: 'set-limits',
      queue: name,
      concurrency: limits.concurrency ?? null,
      rate: limits.rate === undefined ? null : { max: limits.rate.max, durationMs: limits.rate.duration },
      perLane: limitsIn(values),
    }),
  });
}

function askLaneLimits({ limits: ofQueue, name }: QueueResponse['queue'], { lane, limits }: LaneOverview): void {
  confirmAction({
    title: 'Limits of this lane',
    body: [
      h('p', null, named(lane), ' in ', named(name), '. Leave a field empty for no limit.'),
      ...limitFields(limits ?? ofQueue.perLane ?? {}),
      limits !== undefined &&
        h(
          'label',
          { class: 'check' },
          h('input', { name: 'reset', type: 'checkbox' }),
          'Go back to the limits of all lanes instead',
        ),
    ],
    confirm: 'Set the limits',
    request: (values) => ({
      action: 'set-lane-limits',
      queue: name,
      lane,
      limits: values.has('reset') ? null : limitsIn(values),
    }),
  });
}

function lanes({ queue }: QueueResponse, response: LanesResponse | undefined): Child {
  const wanted = currentRoute().query.get('lane') ?? '';
  const onsubmit = (event: SubmitEvent) => {
    event.preventDefault();
    const lane = new FormData(event.target as HTMLFormElement).get('lane') as string;
    location.hash = linkWith({ lane, cursor: undefined });
  };
  return [
    h(
      'div',
      { class: 'heading' },
      h(
        'div',
        { class: 'search' },
        h(
          'form',
          { onsubmit },
          field('Lane', h('input', { name: 'lane', value: wanted, autocomplete: 'off' })),
          h('button', { type: 'submit' }, 'Find'),
          wanted !== '' && h('a', { href: linkWith({ lane: undefined }) }, 'All lanes'),
        ),
      ),
      h(
        'div',
        { class: 'buttons' },
        actionButton('set-limits', 'Limits of each lane…', () => askLimitsPerLane(queue)),
      ),
    ),
    response !== undefined &&
      (response.lanes.length === 0
        ? h('p', { class: 'quiet' }, 'No lane has waiting jobs. One without them can be found by its name.')
        : table(
            'Lanes',
            [
              { name: 'Lane', class: 'main' },
              { name: 'Waiting', class: 'number' },
              { name: 'Active', class: 'number' },
              { name: 'Limits' },
              { name: '', class: 'actions' },
            ],
            response.lanes.map((lane) => laneRow(queue, lane)),
          )),
    pager(response?.next),
  ];
}

function laneRow(queue: QueueResponse['queue'], overview: LaneOverview) {
  const { active, isPaused, lane, limits, rateLimitDelay, waiting } = overview;
  const texts = textsOf(limits ?? queue.limits.perLane ?? {});
  const text = texts.length === 0 ? 'none' : texts.join(', ');
  return {
    key: lane,
    cells: [
      h(
        'div',
        { class: 'job' },
        h('div', null, h('span', { class: 'id' }, lane), ' ', isPaused && badge('paused', 'Paused')),
      ),
      number(waiting),
      number(active),
      h(
        'span',
        null,
        limits === undefined ? text : `${text} (its own)`,
        rateLimitDelay > 0 && h('small', null, ` held up for another ${duration(rateLimitDelay)}`),
      ),
      h(
        'div',
        { class: 'buttons' },
        isPaused
          ? actionButton('resume-lane', 'Resume', () => run({ action: 'resume-lane', queue: queue.name, lane }))
          : actionButton('pause-lane', 'Pause', () => run({ action: 'pause-lane', queue: queue.name, lane })),
        actionButton('set-lane-limits', 'Limits…', () => askLaneLimits(queue, overview)),
      ),
    ],
  };
}

function workers({ now, workers: alive }: QueueResponse): Child {
  return alive.length === 0
    ? h('p', { class: 'quiet' }, 'No worker of this queue is alive.')
    : table(
        'Workers',
        [
          { name: 'Worker', class: 'main' },
          { name: 'Status' },
          { name: 'Jobs', class: 'number' },
          { name: 'Started' },
          { name: 'Last seen' },
          { name: 'Version' },
        ],
        alive.map((worker) => ({
          key: worker.id,
          cells: [
            h(
              'div',
              { class: 'job' },
              h(
                'div',
                null,
                worker.name !== undefined && h('strong', null, worker.name, ' '),
                h('span', { class: 'id' }, worker.id),
              ),
              worker.host !== undefined &&
                h(
                  'small',
                  null,
                  `${worker.host}${worker.processId === undefined ? '' : `, process ${worker.processId}`}`,
                ),
            ),
            badge(worker.status === 'running' ? 'active' : 'paused', worker.status),
            `${number(worker.active)} of ${number(worker.concurrency)}`,
            time(worker.startedAt, now),
            time(worker.lastSeenAt, now),
            worker.version,
          ],
        })),
      );
}

function schedules(queue: string, response: SchedulesResponse | undefined): Child {
  return (
    response && [
      response.schedules.length === 0
        ? h('p', { class: 'quiet' }, 'This queue has no stored schedules.')
        : table(
            'Schedules',
            [
              { name: 'Schedule', class: 'main' },
              { name: 'When' },
              { name: 'Next run' },
              { name: 'Last run' },
              { name: 'Runs', class: 'number' },
              { name: '', class: 'actions' },
            ],
            response.schedules.map((schedule) => scheduleRow(queue, schedule, response.now)),
          ),
      pager(response.next),
    ]
  );
}

function scheduleRow(queue: string, schedule: ScheduleRow, now: number) {
  const { cron, dueAt, endAt, everyMs, group, id, isPaused, lastDueAt, limit, name, preview, runs, startAt, timeZone } =
    schedule;
  const details = [
    ...(startAt === undefined ? [] : [`from ${absolute(startAt)}`]),
    ...(endAt === undefined ? [] : [`until ${absolute(endAt)}`]),
  ];
  return {
    key: id,
    cells: [
      h(
        'div',
        { class: 'job' },
        h('div', null, name !== undefined && h('strong', null, name, ' '), h('span', { class: 'id' }, id)),
        group !== undefined && h('small', null, `declared in ${group}`),
        h('div', { class: 'preview' }, preview),
      ),
      h(
        'span',
        null,
        cron === undefined ? `every ${duration(everyMs ?? 0)}` : [h('code', null, cron), ` ${timeZone ?? 'UTC'}`],
        details.length > 0 && h('small', null, ` ${details.join(', ')}`),
      ),
      isPaused ? badge('paused', 'Paused') : dueAt === undefined ? 'has ended' : time(dueAt, now),
      time(lastDueAt, now),
      limit === undefined ? number(runs) : `${number(runs)} of ${number(limit)}`,
      h(
        'div',
        { class: 'buttons' },
        actionButton('trigger-schedule', 'Run now', () => run({ action: 'trigger-schedule', queue, id })),
        isPaused
          ? actionButton('resume-schedule', 'Resume', () => run({ action: 'resume-schedule', queue, id }))
          : dueAt !== undefined &&
              actionButton('pause-schedule', 'Pause', () => run({ action: 'pause-schedule', queue, id })),
        actionButton(
          'remove-schedule',
          'Remove…',
          () =>
            confirmAction({
              title: 'Remove this schedule?',
              body: [
                h('p', null, named(id), ' in ', named(queue), ' makes no more jobs. Those that it made stay.'),
                group !== undefined &&
                  h('p', null, 'It is declared in the code of an app, which adds it again when it next starts.'),
              ],
              confirm: 'Remove the schedule',
              isDangerous: true,
              request: () => ({ action: 'remove-schedule', queue, id }),
            }),
          true,
        ),
      ),
    ],
  };
}

function workflows(response: WorkflowsResponse | undefined): Child {
  return (
    response && [
      response.executions.length === 0
        ? h('p', { class: 'quiet' }, 'There are no executions of workflows here.')
        : table(
            'Workflow executions',
            [{ name: 'Execution', class: 'main' }, { name: 'Status' }, { name: 'Started' }],
            response.executions.map(({ executionId, startedAt, status, workflowName }) => ({
              key: `${workflowName}/${executionId}`,
              cells: [
                h(
                  'div',
                  { class: 'job' },
                  h('div', null, h('strong', null, workflowName, ' '), h('span', { class: 'id' }, executionId)),
                ),
                badge(status),
                time(startedAt, response.now),
              ],
            })),
          ),
      pager(response.next),
    ]
  );
}
