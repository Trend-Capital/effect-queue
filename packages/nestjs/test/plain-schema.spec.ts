import { afterEach, describe, expect, it } from '@effect/vitest';
import { Injectable } from '@nestjs/common';
import { JobQueue, JobType } from 'effect-queue';
import * as v from 'valibot';
import * as z from 'zod';
import { EffectQueueModule, fromStandardSchema, json, Processor } from '../src/index.ts';
import type { JobProcessor, ProcessorJob } from '../src/index.ts';
import { closeApps, FAST, queueOf, startApp, uniqueName } from './support/nest-app.util.ts';

afterEach(closeApps);

/** Runs `type` in an app, with a processor that answers what `answer` makes of the payload. */
async function appWith<T extends JobType.Any & Parameters<typeof Processor>[0]>(
  type: T,
  answer: (payload: T['payload']['Type']) => T['result']['Type'],
) {
  @Injectable()
  @Processor(type)
  class Answering implements JobProcessor<T> {
    public async process(job: ProcessorJob<T>): Promise<T['result']['Type']> {
      return await Promise.resolve(answer(job.payload));
    }
  }
  const group = JobQueue.group({ name: uniqueName(), jobs: [type] });
  const app = await startApp({
    imports: [EffectQueueModule.worker(group, FAST), EffectQueueModule.forFeature([group])],
    providers: [Answering],
  });
  return queueOf(app, group);
}

describe('json', () => {
  // oxlint-disable-next-line typescript/consistent-type-definitions, local/interface-prefix -- interfaces are what most apps have, and they have no index signature
  interface Lead {
    readonly leadId: number;
    readonly note?: string | undefined;
    readonly tags: ReadonlyArray<string>;
  }

  it('is a payload and a result of a type, as JSON has them', async () => {
    const LeadProcess = JobType.define({
      name: 'lead-process',
      payload: json<Lead>(),
      result: json<{ readonly sold: ReadonlyArray<number> } | null>(),
    });
    const queue = await appWith(LeadProcess, (lead) => ('note' in lead ? null : { sold: [lead.leadId] }));
    // JSON has no undefined.
    expect(await queue.execute(LeadProcess, { leadId: 1, note: undefined, tags: ['a'] })).toEqual({ sold: [1] });
    expect(await queue.execute(LeadProcess, { leadId: 1, note: 'x', tags: [] })).toBe(null);
  });

  it('does not take a type that JSON changes', () => {
    // @ts-expect-error -- a Date comes back as a string
    expect(json<{ readonly at: Date }>()).toBeDefined();
    // @ts-expect-error -- undefined is not JSON
    expect(json<Lead | undefined>()).toBeDefined();
    expect([json<unknown>(), json<Record<string, number>>(), json<readonly [number, string]>()]).toHaveLength(3);
  });
});

describe('fromStandardSchema', () => {
  it('checks a payload with zod when it is dispatched, and gives the processor what that makes of it', async () => {
    const Remind = JobType.define({
      name: 'remind',
      payload: fromStandardSchema(z.object({ to: z.email(), at: z.coerce.date() })),
      result: fromStandardSchema(z.number()),
    });
    const queue = await appWith(Remind, ({ at }) => at.getTime());
    expect(await queue.execute(Remind, { to: 'ada@example.com', at: new Date(5) })).toBe(5);
    await expect(queue.dispatch(Remind, { to: 'ada', at: new Date(5) })).rejects.toThrow(/to: Invalid email/);
    // A plain date would never be read again, so it is refused at once.
    const Plain = JobType.define({ name: 'plain', payload: fromStandardSchema(z.object({ at: z.date() })) });
    const plain = await appWith(Plain, () => undefined);
    await expect(plain.dispatch(Plain, { at: new Date(5) })).rejects.toThrow(/at: Invalid input: expected date/);
  });

  it('works with valibot, and with checks that are async', async () => {
    const Rename = JobType.define({
      name: 'rename',
      payload: fromStandardSchema(
        v.objectAsync({
          name: v.pipeAsync(
            v.string(),
            v.checkAsync(async (name) => await Promise.resolve(name !== 'taken'), 'the name is taken'),
          ),
        }),
      ),
      result: fromStandardSchema(v.string()),
    });
    const queue = await appWith(Rename, ({ name }) => name.toUpperCase());
    expect(await queue.execute(Rename, { name: 'ada' })).toBe('ADA');
    await expect(queue.dispatch(Rename, { name: 'taken' })).rejects.toThrow(/name: the name is taken/);
  });
});
