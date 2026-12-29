import type { AttemptOutcome, JobAttempt } from '../job/job-history.type.ts';
import type { AttemptNote } from './contract/history.type.ts';

/**
 * The stores keep a run as one string: `<number>;<outcome>;<startedAt>;<endedAt>;<count>;<note>`. All but the note is
 * known to the store alone, in the step that ends the run, so its script or statement writes it. The note is JSON, which
 * no store reads.
 */
const ENTRY = /^(\d+);([a-z]+);(\d*);(\d+);(\d+);(.*)$/s;

export function packNote({ error, worker }: AttemptNote = {}): string {
  return worker === undefined && error === undefined ? '' : JSON.stringify({ worker, error });
}

export function parseAttempt(entry: string): JobAttempt {
  const [, number, outcome, startedAt, endedAt, count, note = ''] = ENTRY.exec(entry) ?? [];
  const { error, worker } = (note === '' ? {} : JSON.parse(note)) as AttemptNote;
  return {
    number: Number(number),
    outcome: outcome as AttemptOutcome,
    startedAt: Number(startedAt),
    endedAt: Number(endedAt),
    worker,
    error,
    count: Number(count),
  };
}
