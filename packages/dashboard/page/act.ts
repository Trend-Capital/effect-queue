import type { ActionRequest, DashboardAction } from '../src/action.definition.ts';
import { act } from './api.ts';
import { h } from './dom.ts';
import type { Child } from './dom.ts';
import { many } from './format.ts';
import { can } from './state.ts';
import { ask, button, messageOf, toast } from './ui.ts';

/** What the operations answer, for people. A number is how many jobs it was for. */
const ANSWERS: Readonly<Record<string, string>> = {
  done: 'Done.',
  added: 'A new job was added.',
  retried: 'The job is in line again.',
  promoted: 'The job is in line now.',
  changed: 'The job was changed.',
  cancelled: 'The job was cancelled.',
  requested: 'The job runs, and its worker was told to stop it.',
  removed: 'The job was removed.',
  unfinished: 'Nothing was done: the job has not finished.',
  'failed-by-child': 'Nothing was done: a job below this one failed. Retry that one.',
  'not-delayed': 'Nothing was done: the job is not delayed.',
  finished: 'Nothing was done: the job has finished.',
  active: 'Nothing was done: the job, or one below it, is running.',
  'not-found': 'Nothing was done: it does not exist any more.',
};

let refresh: () => void = () => undefined;

/** What to call after something changed. */
export function onAction(callback: () => void): void {
  refresh = callback;
}

/** Carries out an action, says what came of it, and shows the page as it is then. */
export async function perform(request: ActionRequest, countText = (count: number) => `Done: ${many(count, 'job')}.`) {
  const answer = await act(request);
  refresh();
  if (answer.isUnfinished === true) {
    toast('This takes a while and goes on in the background.');
  } else {
    toast(typeof answer.result === 'number' ? countText(answer.result) : (ANSWERS[answer.result] ?? answer.result));
  }
  return answer;
}

/** `perform` for a button without a dialog. */
export function run(request: ActionRequest): void {
  perform(request).catch((error: unknown) => toast(messageOf(error), true));
}

/** A button for an action, or nothing if it is not permitted. */
export function actionButton(action: DashboardAction, text: string, onclick: () => void, isDangerous = false): Child {
  return can(action) && button(text, onclick, { class: isDangerous ? 'danger-text' : undefined });
}

/** Asks before it does something, with the names and the numbers it is about. */
export function confirmAction(options: {
  readonly title: string;
  readonly body: ReadonlyArray<Child>;
  readonly confirm: string;
  readonly isDangerous?: boolean;
  readonly request: (values: FormData) => ActionRequest;
  readonly countText?: (count: number) => string;
  readonly then?: () => void;
}): void {
  const { countText, request, then, ...dialog } = options;
  ask({
    ...dialog,
    run: async (values) => {
      await perform(request(values), countText);
      then?.();
    },
  });
}

/** The name of a queue or the id of a job, in a sentence. */
export function named(text: string): Child {
  return h('code', null, text);
}
