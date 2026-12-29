import { JobState } from '@trendcapital/effect-queue';
import type { AttemptView, Body, ErrorView, FlowNode, FlowResponse, JobResponse, LogsView } from '../src/api.type.ts';
import { actionButton, confirmAction, named, perform, run } from './act.ts';
import { url } from './api.ts';
import { h } from './dom.ts';
import type { Child } from './dom.ts';
import { absolute, duration, many, number, preciseTime } from './format.ts';
import { tags } from './queue.view.ts';
import { currentRoute, jobLink, link, linkWith, queueLink } from './route.ts';
import { badge, button, durationField, durationIn, field, messageOf, time, toast } from './ui.ts';
import type { View } from './view.type.ts';

type JobView = JobResponse['job'];

const FINISHED: ReadonlySet<string> = new Set([JobState.COMPLETED, JobState.FAILED, JobState.CANCELLED]);

export function jobView(queue: string, id: string): View {
  const address = url('job', { queue, id });
  const flow = url('flow', { queue, id });
  const offset = currentRoute().query.get('logs') ?? undefined;
  const logs = offset === undefined ? undefined : url('logs', { queue, id, offset });
  return {
    title: `${id} in ${queue}`,
    needs: (data) => {
      const found = data<JobResponse>(address);
      const hasFlow = found !== undefined && (found.job.parent !== undefined || countChildren(found) > 0);
      return [address, ...(hasFlow ? [flow] : []), ...(logs === undefined ? [] : [logs])];
    },
    render: (data) => {
      const found = data<JobResponse>(address);
      if (found === undefined) {
        return undefined;
      }
      const { attempts, job, now } = found;
      return [
        header(found),
        facts(found),
        failure(job, attempts),
        body(job, 'payload', 'Payload', job.payload),
        body(job, 'result', 'Result', job.result),
        body(job, 'error', 'Typed error', job.error),
        body(job, 'progress', 'Progress', job.progress),
        flowSection(data<FlowResponse>(flow), found),
        timeline(found),
        attemptList(attempts, now),
        logList(logs === undefined ? found.logs : data<LogsView>(logs)),
      ];
    },
  };
}

function countChildren({ children }: JobResponse): number {
  return children.pending + children.completed + children.failed;
}

function header(found: JobResponse): Child {
  const { job } = found;
  const { id, name, queue, state } = job;
  const isFinished = FINISHED.has(state);
  const isMovable = state === JobState.WAITING || state === JobState.DELAYED || state === JobState.WAITING_CHILDREN;
  return [
    h(
      'nav',
      { class: 'crumbs', 'aria-label': 'Where you are' },
      h('a', { href: link([]) }, 'All queues'),
      ' / ',
      h('a', { href: queueLink(queue, state) }, queue),
    ),
    h(
      'div',
      { class: 'heading' },
      h('h1', { tabindex: -1 }, name !== undefined && `${name} `, h('span', { class: 'id' }, id), ' ', badge(state)),
      h(
        'div',
        { class: 'buttons' },
        isFinished && actionButton('retry', 'Retry', () => run({ action: 'retry', queue, id })),
        state === JobState.DELAYED && actionButton('promote', 'Run now', () => run({ action: 'promote', queue, id })),
        isMovable && actionButton('change-delay', 'Delay…', () => askDelay(job)),
        isMovable && actionButton('change-priority', 'Priority…', () => askPriority(job)),
        actionButton('copy', 'Dispatch a copy', () => dispatchCopy(job)),
        !isFinished && actionButton('cancel', 'Cancel…', () => askCancel(found), true),
        state !== JobState.ACTIVE && actionButton('remove', 'Remove…', () => askRemove(found), true),
      ),
    ),
  ];
}

function dispatchCopy({ id, queue }: JobView): void {
  perform({ action: 'copy', queue, id }).then(
    ({ jobId }) => {
      if (jobId !== undefined) {
        location.hash = jobLink(queue, jobId);
      }
    },
    (error: unknown) => toast(messageOf(error), true),
  );
}

function askDelay({ id, queue }: JobView): void {
  confirmAction({
    title: 'Change when this job runs',
    body: [
      h('p', null, named(id), ' in ', named(queue)),
      field('Due from now in', durationField('delay', 5, 'minutes'), 'With 0 it goes in line now.'),
    ],
    confirm: 'Change the delay',
    request: (values) => ({ action: 'change-delay', queue, id, delayMs: durationIn(values, 'delay') }),
  });
}

function askPriority({ id, priority, queue }: JobView): void {
  confirmAction({
    title: 'Change the priority of this job',
    body: [
      h('p', null, named(id), ' in ', named(queue)),
      field(
        'Priority',
        h('input', { name: 'priority', type: 'number', min: 0, max: 2 ** 21 - 1, value: priority, required: true }),
        'A lower number runs first. 0 is the first.',
      ),
    ],
    confirm: 'Change the priority',
    request: (values) => ({ action: 'change-priority', queue, id, priority: Number(values.get('priority')) }),
  });
}

function childrenCheck(found: JobResponse, text: string): Child {
  return (
    countChildren(found) > 0 && h('label', { class: 'check' }, h('input', { name: 'children', type: 'checkbox' }), text)
  );
}

function askCancel(found: JobResponse): void {
  const { id, queue, state } = found.job;
  confirmAction({
    title: 'Cancel this job?',
    body: [
      h(
        'p',
        null,
        named(id),
        ' in ',
        named(queue),
        state === JobState.ACTIVE
          ? ' is running. Its handler is interrupted, and it does not run again.'
          : ' will not run.',
      ),
      field(
        'Reason',
        h('input', { name: 'reason', maxlength: 1_000, autocomplete: 'off' }),
        'It is kept with the job.',
      ),
      childrenCheck(found, 'Cancel the unfinished jobs below it too'),
    ],
    confirm: 'Cancel the job',
    isDangerous: true,
    request: (values) => {
      const reason = values.get('reason') as string;
      return {
        action: 'cancel',
        queue,
        id,
        ...(reason === '' ? {} : { reason }),
        ...(values.has('children') ? { children: true } : {}),
      };
    },
  });
}

function askRemove(found: JobResponse): void {
  const { id, queue } = found.job;
  confirmAction({
    title: 'Remove this job?',
    body: [
      h('p', null, named(id), ' in ', named(queue), ' is removed for good, with its attempts and its log.'),
      childrenCheck(found, 'Remove the jobs below it too'),
    ],
    confirm: 'Remove the job',
    isDangerous: true,
    request: (values) => ({ action: 'remove', queue, id, ...(values.has('children') ? { children: true } : {}) }),
  });
}

function fact(name: string, value: Child): Child {
  return value !== undefined && h('div', null, h('dt', null, name), h('dd', null, value));
}

function retention(value: JobView['retention']['completed']): string {
  if (typeof value === 'boolean') {
    return value ? 'removed at once' : 'kept forever';
  }
  const parts = [
    ...(value.count === undefined ? [] : [`the last ${number(value.count)}`]),
    ...(value.age === undefined ? [] : [`for ${duration(value.age)}`]),
  ];
  return parts.length === 0 ? 'kept forever' : `kept: ${parts.join(', ')}`;
}

function facts({ job, now }: JobResponse): Child {
  const {
    attemptsMade,
    backoff,
    deduplicationId,
    finishedAt,
    lane,
    maxAttempts,
    metadata,
    parent,
    priority,
    processAt,
    processedAt,
    schedule,
    stalledCount,
    state,
    timeoutMs,
    traceContext,
  } = job;
  const isRunning = state === JobState.ACTIVE;
  const { [state as 'completed']: kept } = job.retention as Partial<JobView['retention']>;
  return [
    h(
      'dl',
      { class: 'facts' },
      fact('Added', time(job.createdAt, now)),
      state === JobState.DELAYED && fact('Due', time(processAt, now)),
      isRunning && processedAt !== undefined && fact('Runs for', duration(now - processedAt)),
      finishedAt !== undefined && fact('Ended', time(finishedAt, now)),
      finishedAt !== undefined &&
        processedAt !== undefined &&
        fact('Last run took', duration(finishedAt - processedAt)),
      fact('Attempts', `${number(attemptsMade)} of ${number(maxAttempts)}`),
      fact(
        'Between attempts',
        `${duration(backoff.delay)}${backoff.type === 'exponential' ? ', then longer each time' : ''}`,
      ),
      fact('Priority', number(priority)),
      lane !== undefined &&
        fact('Lane', h('a', { href: link(['queue', job.queue, 'lanes'], { lane }), class: 'id' }, lane)),
      stalledCount > 0 && fact('Stalled', many(stalledCount, 'time')),
      timeoutMs !== undefined && fact('Timeout', duration(timeoutMs)),
      deduplicationId !== undefined && fact('Deduplication key', h('span', { class: 'id' }, deduplicationId)),
      schedule !== undefined && fact('Schedule', h('a', { href: queueLink(job.queue, 'schedules') }, schedule.id)),
      parent !== undefined &&
        fact('Parent', h('a', { href: jobLink(parent.queue, parent.id) }, `${parent.id} in ${parent.queue}`)),
      traceContext !== undefined && fact('Trace', h('span', { class: 'id' }, traceContext.split('-')[1])),
      kept !== undefined && fact('After it ended', retention(kept)),
    ),
    tags(metadata),
  ];
}

/** Why the job failed, or last did, with the stack of that run. */
function failure(job: JobView, attempts: ReadonlyArray<AttemptView>): Child {
  if (job.failedReason === undefined) {
    return undefined;
  }
  const last = attempts.findLast(({ error }) => error !== undefined);
  const isOver = job.state === JobState.FAILED || job.state === JobState.CANCELLED;
  return h(
    'section',
    { class: isOver ? 'failure' : undefined, 'data-key': 'failure' },
    h(
      'h2',
      null,
      job.state === JobState.CANCELLED
        ? 'Why it was cancelled'
        : job.state === JobState.FAILED
          ? 'Why it failed'
          : 'Last failure',
    ),
    h('p', { class: 'reason-full' }, job.failedReason),
    last?.error !== undefined && errorView(last.error, true),
  );
}

function errorView(error: ErrorView, isStackOnly = false): Child {
  return h(
    'div',
    { class: 'error' },
    !isStackOnly && h('p', null, error.tag !== undefined && h('strong', null, `${error.tag} `), error.message),
    error.stack !== undefined && h('pre', { tabindex: 0, class: 'stack', 'aria-label': 'Stack' }, error.stack),
    error.cause !== undefined && [h('h3', null, 'Caused by'), errorView(error.cause)],
    error.others.length > 0 && [h('h3', null, 'Also failed'), error.others.map((other) => errorView(other))],
  );
}

function body(job: JobView, part: string, title: string, value: Body | undefined): Child {
  if (value === undefined) {
    return undefined;
  }
  const { length, text } = value;
  const isCut = length > text.length;
  const file = url('value', { queue: job.queue, id: job.id, part });
  return h(
    'section',
    { 'data-key': part },
    h(
      'div',
      { class: 'heading' },
      h(
        'h2',
        null,
        title,
        ' ',
        isCut && h('small', null, `the first ${number(text.length)} of ${number(length)} characters`),
      ),
      h(
        'div',
        { class: 'buttons' },
        button('Copy', () => copyText(file, value)),
        h('a', { class: 'button', href: file, download: '' }, 'Download'),
      ),
    ),
    h('pre', { tabindex: 0, 'aria-label': title }, text),
  );
}

function copyText(file: string, { length, text }: Body): void {
  const whole =
    length > text.length ? fetch(file).then(async (response) => await response.text()) : Promise.resolve(text);
  whole
    .then(async (value) => await navigator.clipboard.writeText(value))
    .then(
      () => toast('Copied.'),
      () => toast('The browser does not allow to copy here. It does over HTTPS.', true),
    );
}

function flowSection(flow: FlowResponse | undefined, found: JobResponse): Child {
  return (
    flow !== undefined &&
    h(
      'section',
      { 'data-key': 'flow' },
      h('h2', null, 'Flow'),
      flow.hasMoreAbove && h('p', { class: 'quiet' }, 'The jobs above this one are gone, or are more than are shown.'),
      h('ul', { class: 'tree' }, flowNode(flow.root, found.job)),
    )
  );
}

function flowNode(node: FlowNode, current: JobView): Child {
  const { children, failedReason, id, isStored, name, omitted, onFailure, queue, state } = node;
  const isCurrent = id === current.id && queue === current.queue;
  const isHidden = id === '';
  return h(
    'li',
    { 'data-key': isHidden ? undefined : `${queue}/${id}` },
    h(
      'div',
      { class: isCurrent ? 'node is-current' : 'node', 'aria-current': isCurrent ? 'true' : undefined },
      badge(state),
      h(
        'span',
        null,
        name !== undefined && h('strong', null, name, ' '),
        isHidden
          ? 'a job that you may not see'
          : isStored && !isCurrent
            ? h('a', { class: 'id', href: jobLink(queue, id) }, id)
            : h('span', { class: 'id' }, id),
        !isHidden && h('small', null, ` in ${queue}`, !isStored && ', removed'),
        onFailure !== undefined && onFailure !== 'fail' && h('small', null, `, if it fails: ${onFailure}`),
      ),
      failedReason !== undefined && h('span', { class: 'reason' }, failedReason),
    ),
    (children.length > 0 || omitted > 0) &&
      h(
        'ul',
        null,
        children.map((child) => flowNode(child, current)),
        omitted > 0 && h('li', { class: 'quiet' }, `and ${many(omitted, 'more job')}`),
      ),
  );
}

function timeline({ attempts, job, now }: JobResponse): Child {
  const { attemptsStarted, createdAt, finishedAt, processAt, processedAt, state } = job;
  const isRecorded = attempts.some(({ startedAt }) => startedAt === processedAt);
  const events: Array<readonly [number, Child]> = [
    [createdAt, 'Added'],
    ...attempts.flatMap(
      ({ count, endedAt, number: run, outcome, startedAt, worker }): Array<readonly [number, Child]> => [
        [startedAt, `Run ${number(run)} started${worker === undefined ? '' : ` on ${worker}`}`],
        [
          endedAt,
          [`Run ${number(run)} ended: `, badge(outcome), count > 1 && ` the last of ${number(count)} in a row`],
        ],
      ],
    ),
    // The last run is not among the attempts if it still goes, or if it completed.
    ...(processedAt === undefined || isRecorded
      ? []
      : [[processedAt, `Run ${number(attemptsStarted)} started`] as const]),
    ...(finishedAt === undefined ? [] : [[finishedAt, badge(state)] as const]),
    ...(processAt !== undefined && processAt > now ? [[processAt, 'Due'] as const] : []),
  ];
  const sorted = events.toSorted(([a], [b]) => a - b);
  return h(
    'section',
    { 'data-key': 'timeline' },
    h('h2', null, 'Timeline'),
    h(
      'ol',
      { class: 'timeline' },
      sorted.map(([at, text], i) => {
        const before = sorted[i - 1]?.[0];
        return h(
          'li',
          null,
          h('time', { datetime: new Date(at).toISOString() }, absolute(at)),
          h('span', { class: 'since' }, before === undefined ? '' : `+${duration(at - before)}`),
          h('span', null, text),
        );
      }),
    ),
  );
}

function attemptList(attempts: ReadonlyArray<AttemptView>, now: number): Child {
  return (
    attempts.length > 0 &&
    h(
      'section',
      { 'data-key': 'attempts' },
      h(
        'h2',
        null,
        'Attempts ',
        h('small', null, 'the last ones that did not complete, and others if the job records them'),
      ),
      attempts
        .toReversed()
        .map(({ count, endedAt, error, number: run, outcome, startedAt, worker }) =>
          h(
            'details',
            { 'data-key': run, class: 'attempt' },
            h(
              'summary',
              null,
              `Run ${number(run)} `,
              badge(outcome),
              h('span', null, ` ${error?.message ?? ''}`),
              h(
                'small',
                null,
                ' ',
                time(startedAt, now),
                `, took ${duration(endedAt - startedAt)}`,
                count > 1 && `, ${number(count)} in a row`,
              ),
            ),
            worker !== undefined && h('p', null, 'Worker ', h('span', { class: 'id' }, worker)),
            error === undefined ? h('p', { class: 'quiet' }, 'No error was recorded.') : errorView(error),
          ),
        ),
    )
  );
}

function logList(logs: LogsView | undefined): Child {
  if (logs === undefined || (logs.total === 0 && logs.dropped === 0)) {
    return undefined;
  }
  const { dropped, lines, offset, total } = logs;
  return h(
    'section',
    { 'data-key': 'logs' },
    h(
      'h2',
      null,
      'Log ',
      h('small', null, `${number(offset + 1)} to ${number(offset + lines.length)} of ${many(total, 'line')}`),
    ),
    dropped > 0 &&
      h(
        'p',
        { class: 'quiet' },
        `${many(dropped, 'older line was', 'older lines were')} dropped, as the job logged more than it keeps.`,
      ),
    h(
      'ol',
      { class: 'log', tabindex: 0, 'aria-label': 'Log' },
      lines.map(({ at, attempt, text }, i) =>
        h(
          'li',
          { 'data-key': offset + i },
          h(
            'time',
            { datetime: new Date(at).toISOString(), title: `${absolute(at)}, run ${attempt}` },
            preciseTime(at),
          ),
          h('span', null, text),
        ),
      ),
    ),
    (offset > 0 || offset + lines.length < total) &&
      h(
        'nav',
        { class: 'pager', 'aria-label': 'Pages of the log' },
        offset > 0 && h('a', { href: linkWith({ logs: String(Math.max(0, offset - 200)) }) }, 'Older lines'),
        offset + lines.length < total && h('a', { href: linkWith({ logs: undefined }) }, 'Newest lines'),
      ),
  );
}
