import { preparedPinHint } from "@paperclipai/db";
import { sql, type AnyColumn, type SQL } from "drizzle-orm";

/**
 * Hot selects that hold a prepared-statement slot of their own, beside the first-come texts (doc/DATABASE.md). A
 * process prepares the first 1,000 texts it meets and never evicts one, so a hot select first met later would be
 * planned on every call. Each name is one call site whose text is fixed in the marked shape (no list whose length
 * varies); one name holds at most four texts, and all names share 32 slots.
 */
export type PreparedPin =
  | "deferred-wake.pause-lifted"
  | "deferred-wake.stranded-queue"
  | "deferred-wake.settled-hold"
  | "recovery.native-recovery-open"
  | "recovery.external-conversation-state"
  | "chat.external-settlement-binding"
  | "muse.terminal-bindings";

/** The first selected column, marked so that the statement holds a pinned prepared slot. */
export function pinnedColumn<Column extends AnyColumn>(name: PreparedPin, column: Column) {
  return sql`${sql.raw(preparedPinHint(name))} ${column}`.mapWith(column) as SQL<Column["_"]["data"]>;
}

/** The first selected expression, marked as pinnedColumn marks a column. */
export function pinnedExpression<Value>(name: PreparedPin, expression: SQL<Value>): SQL<Value> {
  return sql<Value>`${sql.raw(preparedPinHint(name))} ${expression}`;
}
