import type { ActivitySeries, Bucket } from '../src/api.type.ts';
import { h, morph, svg } from './dom.ts';
import type { Child } from './dom.ts';
import { clockTime, duration, number, short } from './format.ts';

/** In units of the drawing, which are about pixels, so that the text is not scaled down on a narrow screen. */
const chartWidth = () => (innerWidth <= 800 ? Math.max(260, innerWidth - 66) : 600);
const HEIGHT = 120;
const TOP = 8;
const LEFT = 44;
const BOTTOM = 20;
const PLOT_HEIGHT = HEIGHT - TOP - BOTTOM;
const GAP = 2;
const DAY_MS = 86_400_000;

type ChartOptions = {
  readonly id: string;
  readonly title: string;
  /** Which count of a bucket is drawn: 0 for completed, 1 for failed. */
  readonly field: 0 | 1;
  readonly series: ActivitySeries;
};

/** The bucket that the pointer or the keyboard is at, by the group of charts that share it. */
let hovered: number | undefined;
/** Draws every chart on the page again, for a change of `hovered`. */
const drawn = new Map<string, ChartOptions>();

function hover(at: number | undefined): void {
  if (at === hovered) {
    return;
  }
  hovered = at;
  for (const [id, options] of drawn) {
    const figure = document.getElementById(id);
    if (figure === null) {
      drawn.delete(id);
    } else {
      morph(figure, chart(options));
    }
  }
}

/** The least of 1, 2, 5, 10, 20, ... that is not below `value`, so that the axis has a round number and its half. */
function ceiling(value: number): number {
  const power = 10 ** Math.floor(Math.log10(Math.max(1, value)));
  return [1, 2, 4, 10].map((step) => step * power).find((step) => step >= value) ?? 10 * power;
}

/** A column with a rounded top, that stands on the axis. */
function column(x: number, height: number, width: number): string {
  const radius = Math.min(3, width / 2, height);
  const bottom = TOP + PLOT_HEIGHT;
  const top = bottom - height;
  return `M${x} ${bottom}V${top + radius}q0 ${-radius} ${radius} ${-radius}h${width - 2 * radius}q${radius} 0 ${radius} ${radius}V${bottom}Z`;
}

function label(series: ActivitySeries, i: number): string {
  const from = series.startsAt + i * series.bucketMs;
  const hasDay = series.buckets.length * series.bucketMs > DAY_MS;
  return series.bucketMs === 60_000
    ? clockTime(from)
    : `${clockTime(from, hasDay)} to ${clockTime(from + series.bucketMs)}`;
}

/** Jobs over time, one count of them. Two of these stand side by side, as failures would not be seen next to thousands. */
export function chart(options: ChartOptions): HTMLElement {
  const { field, id, series, title } = options;
  const { bucketMs, buckets, countedFrom, startsAt } = series;
  drawn.set(id, options);
  const values = buckets.map((bucket) => bucket[field]);
  const total = values.reduce((sum, value) => sum + value, 0);
  const max = ceiling(Math.max(...values));
  const fullWidth = chartWidth();
  const slot = (fullWidth - LEFT) / buckets.length;
  const width = Math.min(24, Math.max(slot - GAP, slot * 0.6));
  const at = hovered === undefined ? undefined : Math.min(hovered, buckets.length - 1);
  const point = at === undefined ? undefined : buckets[at];
  const y = (value: number) => TOP + PLOT_HEIGHT * (1 - value / max);
  const span = buckets.length * bucketMs;
  const ticks = (fullWidth < 480 ? [0, 0.5] : [0, 0.25, 0.5, 0.75]).map((part) => Math.round(part * buckets.length));
  const uncounted = Math.min(buckets.length, Math.max(0, Math.floor((countedFrom - startsAt) / bucketMs)));

  const move = (event: PointerEvent) => {
    const box = (event.currentTarget as Element).getBoundingClientRect();
    const x = ((event.clientX - box.left) / box.width) * fullWidth - LEFT;
    hover(Math.max(0, Math.min(buckets.length - 1, Math.floor(x / slot))));
  };
  const step = (event: KeyboardEvent) => {
    const from = hovered ?? buckets.length;
    const to = { ArrowLeft: from - 1, ArrowRight: from + 1, Home: 0, End: buckets.length - 1 }[event.key];
    if (to !== undefined) {
      event.preventDefault();
      hover(Math.max(0, Math.min(buckets.length - 1, to)));
    } else if (event.key === 'Escape') {
      hover(undefined);
    }
  };

  return h(
    'figure',
    { id, class: 'chart', 'data-key': id },
    h('figcaption', null, h('span', { class: 'chart-title' }, title), h('strong', null, number(total))),
    h(
      'div',
      { class: 'plot' },
      svg(
        'svg',
        {
          viewBox: `0 0 ${fullWidth} ${HEIGHT}`,
          role: 'img',
          tabindex: 0,
          'aria-label': `${title} in the last ${duration(span)}: ${number(total)}, at most ${number(Math.max(...values))} in ${duration(bucketMs)}. Use the arrow keys to read each bar.`,
          onpointermove: move,
          onpointerleave: () => hover(undefined),
          onkeydown: step,
          onblur: () => hover(undefined),
        },
        [max, max / 2].map((value) => [
          svg('line', { class: 'grid', x1: LEFT, x2: fullWidth, y1: y(value), y2: y(value) }),
          svg(
            'text',
            { x: LEFT - 6, y: y(value) + 4, 'text-anchor': 'end' },
            Number.isInteger(value) ? short(value) : '',
          ),
        ]),
        svg('text', { x: LEFT - 6, y: y(0) + 4, 'text-anchor': 'end' }, '0'),
        uncounted > 0 &&
          svg('rect', { class: 'uncounted', x: LEFT, y: TOP, width: uncounted * slot, height: PLOT_HEIGHT }),
        at !== undefined &&
          svg('rect', { class: 'crosshair', x: LEFT + at * slot, y: TOP, width: slot, height: PLOT_HEIGHT }),
        values.map(
          (value, i) =>
            value > 0 &&
            svg('path', {
              class: field === 0 ? 'completed' : 'failed',
              'data-key': `${startsAt + i * bucketMs}`,
              d: column(LEFT + i * slot + (slot - width) / 2, Math.max(2, (PLOT_HEIGHT * value) / max), width),
            }),
        ),
        svg('line', { class: 'axis', x1: LEFT, x2: fullWidth, y1: y(0), y2: y(0) }),
        ticks.map((i) =>
          svg('text', { x: LEFT + i * slot, y: HEIGHT - 4 }, clockTime(startsAt + i * bucketMs, span > DAY_MS)),
        ),
      ),
      at !== undefined &&
        point !== undefined &&
        h(
          'div',
          { class: `tooltip ${at > buckets.length / 2 ? 'left' : 'right'}`, role: 'status' },
          h('div', null, label(series, at)),
          countsOf(point).map(([value, name]) => h('div', null, h('strong', null, number(value)), ` ${name}`)),
          at < uncounted && h('div', null, 'not counted yet'),
        ),
    ),
  );
}

function countsOf([completed, failed, cancelled]: Bucket): ReadonlyArray<readonly [number, string]> {
  return [[completed, 'completed'], [failed, 'failed'], ...(cancelled > 0 ? [[cancelled, 'cancelled'] as const] : [])];
}

/** The two charts of a series, with the same numbers as a table. */
export function charts(id: string, series: ActivitySeries): Child {
  const rows = series.buckets
    .map((bucket, i) => ({ bucket, i }))
    .filter(({ bucket }) => bucket.some((value) => value > 0))
    .toReversed();
  return [
    h(
      'div',
      { class: 'charts' },
      chart({ id: `${id}-completed`, title: 'Completed', field: 0, series }),
      chart({ id: `${id}-failed`, title: 'Failed', field: 1, series }),
    ),
    series.countedFrom > series.startsAt &&
      h('p', { class: 'quiet', 'data-key': `${id}-uncounted` }, 'Gray: before the jobs were counted.'),
    h(
      'details',
      { class: 'as-table', 'data-key': `${id}-table` },
      h('summary', null, 'Show as a table'),
      rows.length === 0
        ? h('p', null, 'No job ended in this time.')
        : h(
            'div',
            { class: 'scroll', tabindex: 0, role: 'region', 'aria-label': 'Jobs that ended, by time' },
            h(
              'table',
              { class: 'plain' },
              h(
                'thead',
                null,
                h(
                  'tr',
                  null,
                  ['Time', 'Completed', 'Failed', 'Cancelled'].map((name) => h('th', { scope: 'col' }, name)),
                ),
              ),
              h(
                'tbody',
                null,
                rows.map(({ bucket, i }) =>
                  h(
                    'tr',
                    { 'data-key': i },
                    h('th', { scope: 'row' }, label(series, i)),
                    bucket.map((value) => h('td', null, number(value))),
                  ),
                ),
              ),
            ),
          ),
    ),
  ];
}

/** What a queue did in the last hour, in the height of a line. */
export function sparkline(buckets: ReadonlyArray<Bucket>): SVGElement {
  const totals = buckets.map(([completed, failed, cancelled]) => completed + failed + cancelled);
  const max = Math.max(1, ...totals);
  const sum = (field: 0 | 1) => buckets.reduce((all, bucket) => all + bucket[field], 0);
  const size = 20;
  return svg(
    'svg',
    {
      class: 'sparkline',
      viewBox: `0 0 ${buckets.length * 7} ${size}`,
      role: 'img',
      'aria-label': `${number(sum(0))} completed and ${number(sum(1))} failed in the last hour`,
    },
    svg('title', null, `${number(sum(0))} completed and ${number(sum(1))} failed in the last hour`),
    svg('line', { class: 'axis', x1: 0, x2: buckets.length * 7, y1: size - 0.5, y2: size - 0.5 }),
    buckets.map(([, failed], i) => {
      const height = ((totals[i] ?? 0) / max) * (size - 2);
      const failedHeight = failed === 0 ? 0 : Math.max(2, (failed / max) * (size - 2));
      return [
        height > 0 &&
          svg('rect', {
            class: 'completed',
            x: i * 7,
            y: size - height - 1,
            width: 5,
            height: Math.max(0, height - failedHeight),
          }),
        failedHeight > 0 &&
          svg('rect', { class: 'failed', x: i * 7, y: size - failedHeight - 1, width: 5, height: failedHeight }),
      ];
    }),
  );
}
