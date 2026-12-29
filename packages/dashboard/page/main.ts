import type { ConfigResponse } from '../src/api.type.ts';
import { onAction } from './act.ts';
import { ApiError, read, url } from './api.ts';
import { h, morphChildren } from './dom.ts';
import type { Child } from './dom.ts';
import { jobView } from './job.view.ts';
import { overviewView } from './overview.view.ts';
import { queueView } from './queue.view.ts';
import { currentRoute, link } from './route.ts';
import { config, setConfig } from './state.ts';
import { messageOf, notice } from './ui.ts';
import type { View } from './view.type.ts';

/** After a failure it is asked again less and less often, up to this. */
const MAX_RETRY_MS = 30_000;
const CONFIG_INTERVAL_MS = 60_000;

/** What was read, by its address. Only what the current view needs is kept. */
const cache = new Map<string, unknown>();
let failure: { readonly error: unknown; readonly since: number } | undefined;
let failures = 0;
let isLive = true;
/** Counts up with each view and each refresh, so that an answer that comes too late is dropped. */
let turn = 0;
let timer: ReturnType<typeof setTimeout> | undefined;
let configuredAt = 0;

const app = h('main', { id: 'main', tabindex: -1 });
const status = h('span', { class: 'live' });

function currentView(): View {
  const { path } = currentRoute();
  const [kind, queue, rest] = path;
  if (kind === 'queue' && queue !== undefined) {
    return queueView(queue, rest);
  }
  if (kind === 'job' && queue !== undefined && rest !== undefined) {
    return jobView(queue, rest);
  }
  return overviewView();
}

const data = <A>(address: string): A | undefined => cache.get(address) as A | undefined;

function render(): void {
  const view = currentView();
  const content = view.render(data);
  const children: ReadonlyArray<Child> = [
    failure !== undefined &&
      h(
        'div',
        { 'data-key': 'failure-notice' },
        notice('error', failureText(failure, content !== undefined && content !== false)),
      ),
    content,
  ];
  if (content === undefined && failure === undefined) {
    return; // The first answer is on its way. What is there stays until then.
  }
  morphChildren(app, Array.from(h('div', null, ...children).childNodes));
  showCurrentTab();
  document.title = view.title === config.title ? config.title : `${view.title} – ${config.title}`;
}

let shownTab: string | undefined;

/** On a narrow screen the tabs scroll, and the current one can be out of sight. */
function showCurrentTab(): void {
  const tab = app.querySelector<HTMLElement>('.tabs [aria-current]');
  const row = tab?.parentElement;
  if (tab?.textContent !== undefined && row && tab.dataset['key'] !== shownTab) {
    row.scrollLeft = tab.offsetLeft - (row.clientWidth - tab.offsetWidth) / 2;
  }
  shownTab = tab?.dataset['key'];
}

function failureText({ error, since }: NonNullable<typeof failure>, hasContent: boolean): Child {
  return [
    messageOf(error),
    hasContent && ` What you see is from ${new Date(since).toLocaleTimeString()}.`,
    ' ',
    error instanceof ApiError && error.status === 404 && h('a', { href: link([]) }, 'All queues'),
  ];
}

async function load(mine: number): Promise<void> {
  if (Date.now() - configuredAt > CONFIG_INTERVAL_MS) {
    setConfig((await read(url('config'))) as ConfigResponse);
    configuredAt = Date.now();
  }
  const view = currentView();
  const fresh = new Map<string, unknown>();
  const get = <A>(address: string) => (fresh.get(address) ?? cache.get(address)) as A | undefined;
  // The second time there can be more to read, as the first answers have shown.
  for (let i = 0; i < 2; i++) {
    const missing = view.needs(get).filter((address) => !fresh.has(address));
    const answers = await Promise.all(missing.map(read));
    missing.forEach((address, at) => fresh.set(address, answers[at]));
  }
  if (mine === turn) {
    cache.clear();
    fresh.forEach((value, address) => cache.set(address, value));
  }
}

let lastLoadedAt = Date.now();

function refresh(): void {
  clearTimeout(timer);
  const mine = ++turn;
  load(mine)
    .then(
      () => {
        if (mine === turn) {
          failure = undefined;
          failures = 0;
          lastLoadedAt = Date.now();
        }
      },
      (error: unknown) => {
        if (mine === turn) {
          failure = { error, since: lastLoadedAt };
          failures += 1;
        }
      },
    )
    .then(() => {
      if (mine === turn) {
        render();
        schedule();
      }
    })
    .catch((error: unknown) => {
      // A mistake in the page. It says so, in place of standing still.
      app.replaceChildren(notice('error', `The page failed: ${messageOf(error)}`));
    });
}

function schedule(): void {
  clearTimeout(timer);
  showStatus();
  if (isLive && !document.hidden) {
    timer = setTimeout(refresh, Math.min(MAX_RETRY_MS, config.refreshMs * 2 ** Math.min(failures, 6)));
  }
}

function showStatus(): void {
  status.textContent = failure !== undefined ? 'Not up to date' : isLive ? 'Live' : 'Stopped';
  status.className = `live ${failure !== undefined ? 'is-failing' : isLive ? 'is-live' : ''}`;
}

function navigate(): void {
  const { path } = currentRoute();
  const place = path.join('\n');
  const isSamePlace = place === app.dataset['place'];
  app.dataset['place'] = place;
  // What the new view has in common with the old one is shown at once, such as the head of a queue under another tab.
  if (failure !== undefined) {
    failure = undefined;
  }
  render();
  refresh();
  if (!isSamePlace) {
    scrollTo(0, 0);
    document.getElementById('main')?.focus({ preventScroll: true });
  }
}

const THEMES = ['system', 'light', 'dark'] as const;

function applyTheme(theme: string): void {
  document.documentElement.dataset['theme'] = theme;
}

function storedTheme(): string {
  try {
    return localStorage.getItem('effect-queue-theme') ?? 'system';
  } catch {
    return 'system'; // Storage can be forbidden.
  }
}

function pageHeader(): HTMLElement {
  const toggle = h(
    'button',
    {
      type: 'button',
      onclick: () => {
        isLive = !isLive;
        toggle.textContent = isLive ? 'Stop updates' : 'Update';
        if (isLive) {
          refresh();
        } else {
          schedule();
        }
      },
    },
    'Stop updates',
  );
  const theme = h(
    'select',
    {
      'aria-label': 'Colors',
      onchange: (event: Event) => {
        const { value } = event.target as HTMLSelectElement;
        applyTheme(value);
        try {
          localStorage.setItem('effect-queue-theme', value);
        } catch {
          // Then it is for this visit only.
        }
      },
    },
    THEMES.map((name) =>
      h('option', { value: name, selected: name === storedTheme() }, `${name[0]?.toUpperCase()}${name.slice(1)}`),
    ),
  );
  return h(
    'header',
    null,
    h('a', { class: 'home', href: link([]) }, config.title),
    h('div', { class: 'tools' }, status, toggle, theme),
  );
}

applyTheme(storedTheme());
onAction(refresh);
read(url('config'))
  .then((answer) => {
    setConfig(answer as ConfigResponse);
    configuredAt = Date.now();
  })
  .catch(() => undefined) // `refresh` asks again, and shows why it failed.
  .then(() => {
    document.body.replaceChildren(
      h('a', { class: 'skip', href: '#main', onclick: skip }, 'Skip to the content'),
      pageHeader(),
      app,
      h('div', { id: 'toast', role: 'status' }),
    );
    showStatus();
    navigate();
    addEventListener('hashchange', navigate);
    document.addEventListener('visibilitychange', () => (document.hidden ? schedule() : isLive && refresh()));
  })
  .catch((error: unknown) => {
    document.body.textContent = messageOf(error);
  });

/** The part after `#` is the view, so the link does not go there. */
function skip(event: MouseEvent): void {
  event.preventDefault();
  app.focus();
}
