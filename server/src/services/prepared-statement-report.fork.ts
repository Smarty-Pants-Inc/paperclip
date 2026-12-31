import { preparedStatementStats, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";

const DEFAULT_INTERVAL_MS = 10 * 60_000;

/**
 * Fork. One log line every ten minutes with each database client's counts for prepared statements: the places taken,
 * and since the process started the calls that went without one. A client's private pools share its places; a client
 * without prepared statements reads null. Counts only, never a statement's text or values. It reads memory, so it sends
 * the database nothing. Returns the function that stops it.
 */
export function startPreparedStatementReport(main: Db, migration: Db): () => void {
  const clients = Object.entries(migration === main ? { main } : { main, migration });
  const set = Number(process.env.PAPERCLIP_PREPARED_STATEMENT_REPORT_INTERVAL_MS) || DEFAULT_INTERVAL_MS;
  // A timer cannot wait longer than 2^31-1 ms: Node would run it every millisecond instead.
  const intervalMs = Math.min(2 ** 31 - 1, Math.max(1_000, set));
  let timer: ReturnType<typeof setTimeout>;
  // One pending unref'd timeout, re-armed after each line, as the event-loop stall monitor does.
  const arm = () => {
    timer = setTimeout(() => {
      logger.info({ preparedStatements: Object.fromEntries(clients.map(([name, db]) => [name, preparedStatementStats(db)])) },
        "prepared statement counts");
      arm();
    }, intervalMs);
    (timer as Partial<NodeJS.Timeout>).unref?.();
  };
  arm();
  return () => clearTimeout(timer);
}
