import type { SqlClient, Statement } from 'effect/sql';
import { SLOW_MS } from './scan-start.util.ts';
import { quoteIdentifier } from './sql-text.util.ts';

const MIN_PAUSE_MS = 1_000;
const MAX_PAUSE_MS = 300_000;

/**
 * Lets the statements of this process be planned again.
 *
 * Postgres plans a prepared statement a few times, and then keeps a plan for as long as the connection lives or until the
 * table is analyzed. For a table that is small, that is often to read all of it, which is what it goes on doing when
 * thousands of jobs are added at once. A statement with another text is another statement, with a plan for the table as it
 * is now. So when one turns slow, all of them get a new number.
 */
export function makePlans() {
  let number = 0;
  let pauseMs = MIN_PAUSE_MS;
  let nextAt = Number.NEGATIVE_INFINITY;
  const comment = () => (number === 0 ? '' : ` /* ${number} */`);
  return {
    /** The text of a statement, with the number that is current. */
    current: (statement: string): string => (number === 0 ? statement : `${statement}${comment()}`),

    /** The name of a table, with the number that is current when a statement is made with it. */
    fresh: (sql: SqlClient.SqlClient, table: string): Statement.Fragment => {
      const name = quoteIdentifier(table);
      let current = sql.literal(name);
      let currentNumber = 0;
      return Object.defineProperty(sql.literal(name), 'segments', {
        get: () => {
          if (currentNumber !== number) {
            currentNumber = number;
            current = sql.literal(`${name}${comment()}`);
          }
          return current.segments;
        },
      });
    },

    /** Notes how long a statement took on the server. If a new plan did not help, the next one is made later. */
    note: (tookMs: number, at: number): void => {
      if (tookMs <= SLOW_MS || at < nextAt) {
        return;
      }
      pauseMs = at - nextAt > 10 * pauseMs ? MIN_PAUSE_MS : Math.min(MAX_PAUSE_MS, pauseMs * 2);
      nextAt = at + pauseMs;
      number++;
    },
  };
}
