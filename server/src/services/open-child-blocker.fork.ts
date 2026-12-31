import { sql } from "drizzle-orm";
import { issues } from "@paperclipai/db";

// A module with no imports of our own: the sign's SQL needs this predicate while `issues.ts` loads, and an import that
// leads back to `issues.ts` would make that load fail.

/** Canonical open non-hidden child-blocker predicate shared between the probe and BFS. */
export function openChildBlockerCondition(tableAlias?: "child") {
  if (tableAlias) {
    return sql`${sql.raw(tableAlias)}.hidden_at is null and ${sql.raw(tableAlias)}.status not in ('done', 'cancelled')`;
  }
  return sql`${issues.hiddenAt} is null and ${issues.status} not in ('done', 'cancelled')`;
}
