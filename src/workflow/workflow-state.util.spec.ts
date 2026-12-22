import { describe, expect, it } from '@effect/vitest';
import {
  activityKey,
  childKeyOf,
  clockJobId,
  deferredKey,
  expireJobId,
  groupOf,
  groupOfRunJob,
  invalidName,
  isComplete,
  isUnwakeable,
  MAX_GROUP_LENGTH,
  MAX_NAME_LENGTH,
  mergeWake,
  runJobId,
} from './workflow-state.util.ts';
import { WakeMode } from './workflow.type.ts';

describe('workflow state names', () => {
  it('builds a group from the workflow name and execution id', () => {
    expect(groupOf('Order', 'abc')).toBe('Order/abc');
  });

  it('builds state keys per activity attempt and per deferred', () => {
    expect(activityKey('charge', 2)).toBe('activity/charge/2');
    expect(deferredKey('approval')).toBe('deferred/approval');
  });

  it('keeps the note of a child within the length of a state key, whatever the child', () => {
    expect(childKeyOf('Shipment/abc')).toBe('child/Shipment/abc');
    expect(invalidName(childKeyOf('x'.repeat(MAX_GROUP_LENGTH)), MAX_NAME_LENGTH)).toBeUndefined();
  });

  it('reads the group back from a run job id', () => {
    expect(groupOfRunJob(runJobId('Order/abc', 0))).toBe('Order/abc');
    expect(groupOfRunJob(runJobId('ns/Order/a/b\nc', 12))).toBe('ns/Order/a/b\nc');
  });

  it('finds no group in the id of a job that is not a run', () => {
    expect(groupOfRunJob(clockJobId('Order/abc', 'wait', 'm3k9a1b2'))).toBeUndefined();
    expect(groupOfRunJob(expireJobId('Order/abc'))).toBeUndefined();
    expect(groupOfRunJob('run/x/Order/abc')).toBeUndefined();
    expect(groupOfRunJob('019a-plain-id')).toBeUndefined();
  });

  it('gives the timers of two executions that had one id different job ids', () => {
    expect(clockJobId('Order/abc', 'wait', 'm3k9a1b2')).toBe('clock/Order/abc/wait/m3k9a1b2');
    expect(clockJobId('Order/abc', 'wait', 'm3k9a1b2')).not.toBe(clockJobId('Order/abc', 'wait', 'm3k9zzzz'));
  });

  it('gives each generation of an execution its own job id', () => {
    expect(runJobId('Order/abc', 0)).not.toBe(runJobId('Order/abc', 1));
  });
});

describe('invalidName', () => {
  it('accepts an ordinary name', () => {
    expect(invalidName('Order/abc', 200)).toBeUndefined();
  });

  it('rejects an empty name, a lone surrogate, a NUL and a name over the limit', () => {
    expect(invalidName('', 200)).toContain('non-empty');
    expect(invalidName('a\ud800', 200)).toContain('well-formed');
    expect(invalidName('a\u0000b', 200)).toContain('NUL');
    expect(invalidName('x'.repeat(201), 200)).toContain('at most 200');
    expect(invalidName('x'.repeat(200), 200)).toBeUndefined();
  });
});

describe('mergeWake', () => {
  it('keeps an explicit wake over a later automatic one', () => {
    expect(mergeWake(WakeMode.EXPLICIT, WakeMode.AUTOMATIC)).toBe(WakeMode.EXPLICIT);
  });

  it('takes the new mode otherwise', () => {
    expect(mergeWake(undefined, WakeMode.AUTOMATIC)).toBe(WakeMode.AUTOMATIC);
    expect(mergeWake(WakeMode.AUTOMATIC, WakeMode.EXPLICIT)).toBe(WakeMode.EXPLICIT);
    expect(mergeWake(WakeMode.AUTOMATIC, WakeMode.AUTOMATIC)).toBe(WakeMode.AUTOMATIC);
  });
});

describe('isComplete and isUnwakeable', () => {
  const complete = { _tag: 'Complete', exit: { _tag: 'Success' } };
  const suspended = { _tag: 'Suspended' };
  const failed = { _tag: 'Suspended', failed: true };

  it('tells a complete result from a suspended or missing one', () => {
    expect(isComplete(complete)).toBe(true);
    expect(isComplete(suspended)).toBe(false);
    expect(isComplete(undefined)).toBe(false);
    expect(isComplete('Complete')).toBe(false);
  });

  it('never wakes a complete execution', () => {
    expect(isUnwakeable(complete, WakeMode.EXPLICIT)).toBe(true);
    expect(isUnwakeable(complete, WakeMode.AUTOMATIC)).toBe(true);
  });

  it('wakes an execution suspended by a failure only explicitly', () => {
    expect(isUnwakeable(failed, WakeMode.AUTOMATIC)).toBe(true);
    expect(isUnwakeable(failed, WakeMode.EXPLICIT)).toBe(false);
  });

  it('wakes a suspended or never-run execution either way', () => {
    for (const mode of [WakeMode.EXPLICIT, WakeMode.AUTOMATIC]) {
      expect(isUnwakeable(suspended, mode)).toBe(false);
      expect(isUnwakeable(undefined, mode)).toBe(false);
    }
  });
});
