import { and, eq, sql } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";
import { preparedStatement, supportsPreparedStatements } from "./prepared-statements.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

export const COORDINATOR_BUSY_MESSAGE = "Waiting for the previous run to finish recovery. Your message will start automatically.";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

const lockSourceCoordinatorStatement = preparedStatement((tx: Transaction) =>
  tx.select()
    .from(nativeRunFinalizations)
    .where(and(
      eq(nativeRunFinalizations.companyId, sql.placeholder("companyId")),
      eq(nativeRunFinalizations.runId, sql.placeholder("runId")),
    ))
    .for("update", { noWait: true })
    .prepare("source_coordinator_lock_for_update_nowait"),
);

export async function lockSourceCoordinator(db: Db, companyId: string, runId: string) {
  try {
    const [coordinator] = await db.transaction(savepoint =>
      supportsPreparedStatements(savepoint)
        ? lockSourceCoordinatorStatement(savepoint).execute({ companyId, runId })
        : savepoint.select().from(nativeRunFinalizations).where(and(
            eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
          )).for("update", { noWait: true }),
    );
    return { busy: false as const, coordinator };
  } catch (error) {
    if (postgresErrorCode(error) === "55P03") return { busy: true as const, coordinator: undefined };
    throw error;
  }
}

/** Fork: another transaction holds the run's coordinator. It carries the code of a lock that wasn't free, so callers try again later. */
export class CoordinatorHeldError extends Error {
  readonly code = "55P03";
  constructor() { super("The run's coordinator is held by another transaction"); }
}

/** Fork: the status commit, the final answer and the save of a conversation lock a run's coordinator before its task. Claims and
 * recoveries lock the task first. So an attempt that holds the task never waits for the coordinator: it throws CoordinatorHeldError,
 * which lets go of the task. This waits until the holder is done, with nothing else locked, and begins the attempt again. */
export async function besideCoordinatorFirstWriters<T>(db: Db, run: { id: string; companyId: string }, attempt: () => Promise<T>): Promise<T> {
  for (let tries = 1; ; tries++) {
    try { return await attempt(); }
    catch (error) { if (!(error instanceof CoordinatorHeldError) || tries === 3) throw error; }
    await db.transaction(async tx => {
      await tx.execute(sql`select set_config('lock_timeout', '1000', true)`);
      await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id))).for("update");
    });
  }
}
