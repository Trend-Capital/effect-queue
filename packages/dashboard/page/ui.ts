import { JobState } from '@trendcapital/effect-queue';
import { h } from './dom.ts';
import type { Child, Props } from './dom.ts';
import { absolute, relative } from './format.ts';

/** A sign and a word for each state, so that none is told by its color alone. */
const STATES: Readonly<Record<string, readonly [sign: string, name: string]>> = {
  [JobState.WAITING]: ['○', 'Waiting'],
  [JobState.ACTIVE]: ['▶', 'Active'],
  [JobState.DELAYED]: ['◷', 'Delayed'],
  [JobState.WAITING_CHILDREN]: ['⋔', 'Waiting for children'],
  [JobState.COMPLETED]: ['✓', 'Completed'],
  [JobState.FAILED]: ['✕', 'Failed'],
  [JobState.CANCELLED]: ['⊘', 'Cancelled'],
  pending: ['○', 'Not finished'],
  running: ['▶', 'Running'],
  suspended: ['◷', 'Suspended'],
  'suspended-on-failure': ['✕', 'Suspended by a failure'],
  succeeded: ['✓', 'Succeeded'],
  interrupted: ['⊘', 'Interrupted'],
  retried: ['↻', 'Failed, tried again'],
  released: ['↩', 'Put back'],
  stalled: ['✕', 'Stalled'],
};

export function stateName(state: string): string {
  return STATES[state]?.[1] ?? state;
}

export function badge(state: string, text = stateName(state)): HTMLElement {
  return h(
    'span',
    { class: `badge is-${state}` },
    h('span', { 'aria-hidden': 'true' }, STATES[state]?.[0] ?? '•'),
    text,
  );
}

export function time(at: number | undefined, now: number): Child {
  return at === undefined
    ? '–'
    : h('time', { datetime: new Date(at).toISOString(), title: absolute(at) }, relative(at, now));
}

export type Column = { readonly name: Child; readonly class?: string; readonly sort?: 'ascending' | 'descending' };
export type Row = { readonly key: string; readonly cells: ReadonlyArray<Child>; readonly class?: string };

/**
 * A table that becomes a list of cards on a narrow screen. That takes `display: block`, which takes the meaning away from
 * the elements of a table for screen readers, so the roles say it again.
 */
export function table(label: string, columns: ReadonlyArray<Column>, rows: ReadonlyArray<Row>): HTMLElement {
  return h(
    'table',
    { class: 'cards', role: 'table', 'aria-label': label },
    h(
      'thead',
      { role: 'rowgroup' },
      h(
        'tr',
        { role: 'row' },
        columns.map((column) =>
          h('th', { role: 'columnheader', scope: 'col', class: column.class, 'aria-sort': column.sort }, column.name),
        ),
      ),
    ),
    h(
      'tbody',
      { role: 'rowgroup' },
      rows.map((row) =>
        h(
          'tr',
          { role: 'row', 'data-key': row.key, class: row.class },
          row.cells.map((cell, i) => {
            const column = columns[i];
            const name =
              typeof column?.name === 'string'
                ? column.name
                : ((column?.name as Element | undefined)?.textContent ?? '');
            return h('td', { role: 'cell', class: column?.class, 'data-label': name }, cell);
          }),
        ),
      ),
    ),
  );
}

export function button(text: Child, onclick: () => void, props: Props = {}): HTMLButtonElement {
  return h('button', { type: 'button', ...props, onclick }, text);
}

export function notice(kind: 'info' | 'warning' | 'error', ...children: ReadonlyArray<Child>): HTMLElement {
  return h('div', { class: `notice is-${kind}`, role: kind === 'error' ? 'alert' : undefined }, children);
}

let toastTimer: ReturnType<typeof setTimeout> | undefined;

/** Says what came of something, for a few seconds. */
export function toast(text: string, isError = false): void {
  const element = document.getElementById('toast');
  if (element !== null) {
    element.textContent = text;
    element.className = isError ? 'is-error is-shown' : 'is-shown';
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => element.removeAttribute('class'), isError ? 10_000 : 5_000);
  }
}

/** As a sentence. The server starts its messages in lower case and leaves out the period, as errors in code do. */
export function messageOf(error: unknown): string {
  const text = error instanceof Error ? error.message : String(error);
  return `${text.charAt(0).toUpperCase()}${text.slice(1)}${/[.?!]$/.test(text) ? '' : '.'}`;
}

/** A form in a dialog. `run` gets the values of its fields, and what it throws is shown in the dialog, which stays open. */
export function ask(options: {
  readonly title: string;
  readonly body: ReadonlyArray<Child>;
  readonly confirm: string;
  readonly isDangerous?: boolean;
  readonly run: (values: FormData) => Promise<void>;
}): void {
  const { body, confirm, isDangerous = false, run, title } = options;
  const error = h('p', { class: 'form-error', role: 'alert' });
  const submit = h('button', { type: 'submit', class: isDangerous ? 'danger' : 'primary' }, confirm);
  const cancel = button('Cancel', () => dialog.close());
  const dialog = h('dialog', { 'aria-labelledby': 'dialog-title' });
  const form = h(
    'form',
    {
      onsubmit: (event: SubmitEvent) => {
        event.preventDefault();
        const values = new FormData(form);
        submit.disabled = true;
        error.textContent = '';
        run(values).then(
          () => dialog.close(),
          (reason: unknown) => {
            error.textContent = messageOf(reason);
            submit.disabled = false;
          },
        );
      },
    },
    h('h2', { id: 'dialog-title' }, title),
    ...body,
    error,
    h('div', { class: 'buttons' }, cancel, submit),
  );
  dialog.append(form);
  dialog.addEventListener('close', () => dialog.remove());
  document.body.append(dialog);
  dialog.showModal();
  if (isDangerous) {
    cancel.focus(); // In place of the first field, where Enter would confirm.
  }
}

export function field(label: string, input: Child, hint?: string): HTMLElement {
  return h('label', { class: 'field' }, h('span', null, label), input, hint !== undefined && h('small', null, hint));
}

const UNITS = [
  ['seconds', 1_000],
  ['minutes', 60_000],
  ['hours', 3_600_000],
  ['days', 86_400_000],
] as const;

/** A number and its unit. `durationIn` reads what was entered. */
export function durationField(
  name: string,
  value: number | '',
  unit: (typeof UNITS)[number][0],
  isRequired = true,
): Child {
  return h(
    'span',
    { class: 'duration' },
    h('input', { name, type: 'number', min: 0, step: 'any', value, required: isRequired, inputmode: 'decimal' }),
    h(
      'select',
      { name: `${name}-unit`, 'aria-label': 'Unit' },
      UNITS.map(([each, size]) => h('option', { value: size, selected: each === unit }, each)),
    ),
  );
}

export function durationIn(values: FormData, name: string): number {
  return Math.round(Number(values.get(name)) * Number(values.get(`${name}-unit`)));
}

/** A number in milliseconds as what `durationField` starts with. */
export function splitDuration(ms: number): readonly [number, (typeof UNITS)[number][0]] {
  const [unit, size] = UNITS.findLast(([, each]) => ms >= each && ms % each === 0) ?? UNITS[0];
  return [ms / size, unit];
}
