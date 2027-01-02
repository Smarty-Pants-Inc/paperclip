import { preparedPinHint } from "@paperclipai/db";
import { sql, type AnyColumn, type SQL } from "drizzle-orm";

/**
 * Hot selects that hold a prepared-statement slot of their own, beside the first-come texts (doc/DATABASE.md). A
 * process prepares the first 1,000 texts it meets and never evicts one, so a hot select first met later would be
 * planned on every call. Each name is one call site whose text is fixed in the marked shape (no list whose length
 * varies); one name holds at most eight texts, and all names share 64 slots (PREPARED_QUERY_PIN_LIMIT).
 */
export type PreparedPin =
  | "assigned-work.issue-list"
  | "chat.native-progress-page"
  | "chat.run-origin-walk"
  | "heartbeat.settled-hold-wakes"
  | "execution-blocker.verify-candidate"
  | "github.publications-due"
  | "github.publications-next"
  | "github.response-run-state"
  | "github.terminal-by-issue"
  | "native.response-presentation"
  | "native.run-projection"
  | "native.tool-binding"
  | "recovery.assigned-batch"
  | "recovery.dispositions";

/** The mark itself, for a statement that is written out: right after its first SELECT, WITH or WITH RECURSIVE. */
export function pinned(name: PreparedPin): SQL {
  return sql.raw(preparedPinHint(name));
}

/** The first selected column, marked so that the statement holds a pinned prepared slot. */
export function pinnedColumn<Column extends AnyColumn>(name: PreparedPin, column: Column) {
  return sql`${sql.raw(preparedPinHint(name))} ${column}`.mapWith(column) as SQL<Column["_"]["data"]>;
}

/**
 * A limit that is part of the statement's text, for a number that never changes at its call site. Drizzle hands a limit
 * over as a parameter. PostgreSQL then plans the kept statement for a tenth of all rows, because it does not know the
 * number, finds that plan too dear and makes a new one at every call. Not for a limit that varies: each number would be a
 * text of its own.
 */
export function fixedLimit(limit: number): number {
  if (!Number.isSafeInteger(limit) || limit < 0) throw new Error(`invalid fixed limit: ${limit}`);
  return sql.raw(String(limit)) as unknown as number;
}

/**
 * Rows made of lists of equal length, one list for each column, with their position from 1 as `ordinal`. With one entry the row stands
 * in the statement's text: PostgreSQL takes a list that is a parameter for ten rows, finds the plan it could keep too dear and makes a new
 * one at every call. With more entries it is one text for every length, as before.
 */
export function rowsOfLists(alias: string, columns: ReadonlyArray<{ name: string; type: "uuid" | "text"; values: readonly unknown[] }>): SQL {
  const names = sql.join([...columns.map(({ name }) => sql.identifier(name)), sql.identifier("ordinal")], sql`, `);
  if (columns.every(({ values }) => values.length === 1)) {
    return sql`(values (${sql.join(columns.map(({ type, values }) => sql`${sql.param(values[0])}::${sql.raw(type)}`), sql`, `)}, 1::bigint)) as ${sql.identifier(alias)}(${names})`;
  }
  return sql`unnest(${sql.join(columns.map(({ type, values }) => sql`${sql.param([...values])}::${sql.raw(type)}[]`), sql`, `)}) with ordinality as ${sql.identifier(alias)}(${names})`;
}
