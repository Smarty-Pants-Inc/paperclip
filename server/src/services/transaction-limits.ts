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

const sessionSettings = sql`('lock_timeout', 'idle_in_transaction_session_timeout', 'idle_session_timeout')`;

/** The same for a dedicated session that holds a lock outside a transaction. Idle counts there between transactions, too.
 * Give the session back with `liftSessionLimits`. */
export async function limitSession(session: Pick<Db, "execute">, limits: { lockMs: number; idleMs: number }) {
  await session.execute(sql`select set_config(name, least(nullif(setting::bigint, 0),
      case name when 'lock_timeout' then ${limits.lockMs}::bigint else ${limits.idleMs}::bigint end)::text, false)
    from pg_settings where name in ${sessionSettings}`);
}

export async function liftSessionLimits(session: Pick<Db, "execute">) {
  await session.execute(sql`select set_config(name, reset_val, false) from pg_settings where name in ${sessionSettings}`);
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
