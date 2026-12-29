import { JobState } from '@trendcapital/effect-queue';
import type { ActivityResponse, OverviewResponse, QueueRow } from '../src/api.type.ts';
import { url } from './api.ts';
import { charts, sparkline } from './chart.ts';
import { h } from './dom.ts';
import type { Child } from './dom.ts';
import { duration, many, number, short } from './format.ts';
import { currentRoute, linkWith, queueLink } from './route.ts';
import { config } from './state.ts';
import { badge, notice, table } from './ui.ts';
import type { Column } from './ui.ts';
import type { Data, View } from './view.type.ts';

type Sort = { readonly name: string; readonly text: string; readonly of: (queue: QueueRow) => number };

const SORTS: ReadonlyArray<Sort> = [
  { name: 'waiting', text: 'Waiting', of: ({ counts }) => counts.waiting },
  { name: 'oldest', text: 'Longest wait', of: ({ oldestWaitingMs }) => oldestWaitingMs },
  { name: 'active', text: 'Active', of: ({ counts }) => counts.active },
  { name: 'delayed', text: 'Delayed', of: ({ counts }) => counts.delayed },
  { name: 'failed', text: 'Failed', of: ({ counts }) => counts.failed },
  { name: 'completed', text: 'Completed', of: ({ counts }) => counts.completed },
  { name: 'workers', text: 'Workers', of: ({ workers }) => workers },
];

export function overviewView(): View {
  const { query } = currentRoute();
  const filter = query.get('filter') ?? '';
  // The server only has to look for a name if there are more queues than it sends.
  const overview = url('overview', { filter: query.get('on') === 'server' ? filter : undefined });
  const activity = url('activity', { filter: query.get('on') === 'server' ? filter : undefined });
  return {
    title: config.title,
    needs: () => [overview, activity],
    render: (data) => render(data, { overview, activity, filter }),
  };
}

function render(
  data: Data,
  from: { readonly overview: string; readonly activity: string; readonly filter: string },
): Child {
  const overview = data<OverviewResponse>(from.overview);
  const activity = data<ActivityResponse>(from.activity);
  if (overview === undefined) {
    return undefined;
  }
  const { omitted, queues } = overview;
  const filter = from.filter.toLowerCase();
  const shown = sorted(queues.filter(({ name }) => name.toLowerCase().includes(filter)));
  if (queues.length === 0 && filter === '') {
    return notice(
      'info',
      'There is no queue in this store yet. One appears once it has had a job, a worker or a schedule.',
    );
  }
  return [
    h('h1', { tabindex: -1 }, 'Overview'),
    tiles(shown),
    activity?.total === undefined
      ? activity !== undefined &&
        h(
          'p',
          { class: 'quiet' },
          'No queue counts its jobs over time yet. You can turn that on from the page of a queue.',
        )
      : h(
          'section',
          { 'aria-label': 'The last hour' },
          h('h2', null, 'The last hour ', h('small', null, 'jobs per minute, of all queues that count them')),
          charts('all', activity.total),
        ),
    h(
      'section',
      { 'aria-label': 'Queues' },
      h(
        'div',
        { class: 'heading' },
        h(
          'h2',
          null,
          'Queues ',
          h(
            'small',
            null,
            filter === '' ? number(queues.length) : `${number(shown.length)} of ${number(queues.length)}`,
          ),
        ),
        h('input', {
          type: 'search',
          'aria-label': 'Filter by name',
          placeholder: 'Filter by name',
          value: from.filter,
          oninput: (event: Event) => {
            const { value } = event.target as HTMLInputElement;
            // Not a step in the history for each letter.
            location.replace(
              linkWith({ filter: value, on: omitted > 0 || query('on') === 'server' ? 'server' : undefined }),
            );
          },
        }),
      ),
      omitted > 0 &&
        notice('info', `There are ${many(omitted, 'more queue')} than are shown here. Filter by name to find them.`),
      shown.length === 0
        ? h('p', { class: 'quiet' }, 'No queue has a name like this.')
        : table(
            'Queues',
            columns(),
            shown.map((queue) => row(queue, activity)),
          ),
    ),
  ];
}

function query(name: string): string | null {
  return currentRoute().query.get(name);
}

function tiles(queues: ReadonlyArray<QueueRow>): Child {
  const sum = (of: (queue: QueueRow) => number) => queues.reduce((all, queue) => all + of(queue), 0);
  const oldest = queues.reduce<QueueRow | undefined>(
    (first, queue) => (queue.oldestWaitingMs > (first?.oldestWaitingMs ?? 0) ? queue : first),
    undefined,
  );
  const tile = (name: string, value: Child, note?: Child) =>
    h(
      'div',
      { class: 'tile' },
      h('dt', null, name),
      h('dd', null, value, note !== undefined && h('small', null, note)),
    );
  return h(
    'dl',
    { class: 'tiles' },
    tile('Waiting', short(sum(({ counts }) => counts.waiting))),
    tile(
      'Longest wait',
      duration(oldest?.oldestWaitingMs ?? 0),
      oldest && h('a', { href: queueLink(oldest.name, JobState.WAITING) }, oldest.name),
    ),
    tile('Active', short(sum(({ counts }) => counts.active))),
    tile('Delayed', short(sum(({ counts }) => counts.delayed))),
    tile('Failed', short(sum(({ counts }) => counts.failed)), 'stored now'),
    tile('Workers', short(sum(({ workers }) => workers))),
  );
}

/** The name and the direction that the queues are sorted by. By name unless the address says otherwise. */
function sorting() {
  const sort = SORTS.find(({ name }) => name === query('sort'));
  return { sort, isAscending: sort === undefined ? query('order') !== 'desc' : query('order') === 'asc' };
}

function sorted(queues: ReadonlyArray<QueueRow>): ReadonlyArray<QueueRow> {
  const { isAscending, sort } = sorting();
  const direction = isAscending ? 1 : -1;
  // The server has them by name already.
  const byName = (a: QueueRow, b: QueueRow) => (a.name < b.name ? -1 : 1);
  return queues.toSorted((a, b) =>
    sort === undefined ? direction * byName(a, b) : direction * (sort.of(a) - sort.of(b)) || byName(a, b),
  );
}

function columns(): ReadonlyArray<Column> {
  const { isAscending, sort } = sorting();
  const heading = (name: string | undefined, text: string): Column => {
    const isSorted = sort?.name === name;
    // A first click on a number has the largest on top, and on the name the first.
    const isNextAscending = isSorted ? !isAscending : name === undefined;
    return {
      name: h(
        'a',
        {
          href: linkWith({
            sort: name,
            order: name === undefined ? (isNextAscending ? undefined : 'desc') : isNextAscending ? 'asc' : undefined,
          }),
        },
        text,
        isSorted && h('span', { 'aria-hidden': 'true' }, isAscending ? ' ↑' : ' ↓'),
      ),
      class: name === undefined ? 'main' : 'number',
      ...(isSorted ? { sort: isAscending ? 'ascending' : 'descending' } : {}),
    };
  };
  return [
    heading(undefined, 'Queue'),
    ...SORTS.map(({ name, text }) => heading(name, text)),
    { name: 'Last hour', class: 'spark' },
  ];
}

function row(queue: QueueRow, activity: ActivityResponse | undefined) {
  const { counts, isPaused, limits, name, oldestWaitingMs, workers } = queue;
  const count = (value: number, state: JobState) =>
    value === 0
      ? h('span', { class: 'zero' }, '0')
      : h(
          'a',
          { href: queueLink(name, state), class: state === JobState.FAILED ? 'has-failed' : undefined },
          short(value),
        );
  const buckets = activity !== undefined && Object.hasOwn(activity.queues, name) ? activity.queues[name] : undefined;
  return {
    key: name,
    cells: [
      h(
        'span',
        { class: 'name' },
        h('a', { href: queueLink(name), title: name }, name),
        isPaused && badge('paused', 'Paused'),
        counts.waiting > 0 && workers === 0 && !isPaused && badge('warning', 'No worker'),
        limits.concurrency !== undefined && h('small', null, `at most ${number(limits.concurrency)} at once`),
      ),
      count(counts.waiting, JobState.WAITING),
      oldestWaitingMs === 0 ? h('span', { class: 'zero' }, '–') : duration(oldestWaitingMs),
      count(counts.active, JobState.ACTIVE),
      count(counts.delayed, JobState.DELAYED),
      count(counts.failed, JobState.FAILED),
      count(counts.completed, JobState.COMPLETED),
      workers === 0 ? h('span', { class: 'zero' }, '0') : number(workers),
      buckets === undefined ? h('span', { class: 'zero' }, '–') : sparkline(buckets),
    ],
  };
}
