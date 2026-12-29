import { describe, expect, it } from '@effect/vitest';
import { Cause } from 'effect';
import { SqlError } from 'effect/sql';
import { isRefused } from './refusal.util.ts';

function failedWith(
  Reason: typeof SqlError.UnknownError | typeof SqlError.ConnectionError | typeof SqlError.DeadlockError,
  code?: string,
) {
  return Cause.fail(new SqlError.SqlError({ reason: new Reason({ cause: Object.assign(new Error('no'), { code }) }) }));
}

describe('isRefused', () => {
  it('is true for what the server answers, whether the client knows the state or not', () => {
    expect(isRefused(failedWith(SqlError.DeadlockError, '40P01'))).toBe(true);
    for (const code of ['22P05', '22003', '54000', 'XX000', 'P0001']) {
      expect(isRefused(failedWith(SqlError.UnknownError, code))).toBe(true);
    }
  });

  it('is false when the statement may have gone through', () => {
    expect(isRefused(failedWith(SqlError.ConnectionError, '08006'))).toBe(false);
    for (const code of [undefined, 'EPIPE', 'ECONNRESET', '40003', '57P01', '08000']) {
      expect(isRefused(failedWith(SqlError.UnknownError, code))).toBe(false);
    }
    expect(isRefused(Cause.die('a bug'))).toBe(false);
  });
});
