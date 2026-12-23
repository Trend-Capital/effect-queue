import { Effect, Schema } from 'effect';
import { JobFlow, JobQueue, UnrecoverableError } from '../../src/index.ts';
import type { JobContext } from '../../src/index.ts';

const Export = Schema.Struct({ table: Schema.String });
const Report = Schema.Struct({ month: Schema.String });

export const ExportQueue = JobQueue.define({
  name: 'table-export',
  payload: Export,
  result: Schema.Struct({ rowCount: Schema.Finite }),
});

export const ReportQueue = JobQueue.define({
  name: 'report-build',
  payload: Report,
  result: Schema.Struct({ rowCount: Schema.Finite, missing: Schema.Array(Schema.String) }),
});

/** Pretends to export a table. */
export function exportTable({ payload }: JobContext<typeof Export.Type>) {
  return Effect.gen(function* () {
    if (payload.table === 'refunds') {
      return yield* new UnrecoverableError({ message: 'no such table: refunds' });
    }
    yield* Effect.sleep('100 millis');
    return { rowCount: payload.table.length * 100 };
  });
}

/** Runs once every export has finished, and reads how each of them ended. */
export function buildReport({ id }: JobContext<typeof Report.Type>) {
  return Effect.gen(function* () {
    const exports = yield* JobFlow.getChildren(ReportQueue, id, ExportQueue);
    return {
      rowCount: exports.reduce((sum, child) => sum + (child.state === 'completed' ? child.result.rowCount : 0), 0),
      missing: exports.flatMap((child) => (child.state === 'failed' ? [child.failedReason] : [])),
    };
  });
}
