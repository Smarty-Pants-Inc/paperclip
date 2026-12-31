import { sql } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { postgresErrorCode } from "./transient-lock-contention.js";

const settings = { idleMs: "idle_in_transaction_session_timeout", lockMs: "lock_timeout", statementMs: "statement_timeout" } as const;

/** Lets PostgreSQL end this transaction by itself: when it stays open without a statement, waits for a lock or
 * runs one statement for too long. Local to the transaction, never looser than a limit the session already has. */
export async function limitTransaction(tx: Pick<Db, "execute">, limits: { [K in keyof typeof settings]?: number }) {
  const chosen = (Object.keys(settings) as Array<keyof typeof settings>).filter(key => limits[key] !== undefined).map(key => {
    const limit = `${limits[key]}ms`;
    return sql`set_config(${settings[key]}, case when current_setting(${settings[key]})::interval
      between interval '1 millisecond' and ${limit}::interval then current_setting(${settings[key]}) else ${limit} end, true)`;
  });
  await tx.execute(sql`select ${sql.join(chosen, sql`, `)}`);
}

/** The transaction reached one of those limits. After the idle limit the connection is gone, too. */
export function reachedTransactionLimit(error: unknown): boolean {
  if (["55P03", "57014", "25P03"].includes(postgresErrorCode(error) ?? "")) return true;
  for (let value = error, depth = 0; value && typeof value === "object" && depth < 4; depth += 1) {
    if ((value as { code?: unknown }).code === "CONNECTION_CLOSED") return true;
    value = (value as { cause?: unknown }).cause;
  }
  return false;
}
