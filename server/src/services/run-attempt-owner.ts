import { AsyncLocalStorage } from "node:async_hooks";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";

/** The controller that claimed a remote native run: the run's coordinator names this boot and generation. */
export type RunAttemptOwner = { authorityRunId: string; bootId: string; generation: number };

const attemptScope = new AsyncLocalStorage<{ owner?: RunAttemptOwner }>();

/**
 * Runs one execution attempt in its own scope. Once the attempt claims a remote run with cross-process work,
 * writes for that run made inside the scope (run events, instruction copy saves) require that the run's
 * coordinator still names the attempt's boot and generation, in the same statement.
 */
export function runInRunAttemptScope<T>(fn: () => Promise<T>): Promise<T> {
  return attemptScope.run({}, fn);
}

/** Binds the current attempt scope to the owner its claim committed. */
export function bindRunAttemptOwner(owner: RunAttemptOwner): void {
  const scope = attemptScope.getStore();
  if (scope) scope.owner = owner;
}

/** The owner the current attempt holds for this run, if it claimed one. */
export function runAttemptOwner(runId: string): RunAttemptOwner | undefined {
  const owner = attemptScope.getStore()?.owner;
  return owner?.authorityRunId === runId ? owner : undefined;
}

/** A write of an attempt that no longer owns its run: another controller holds it. */
export class RunAttemptOwnerLostError extends Error {
  constructor() { super("native_session_lease_lost"); }
}

/** After a guarded write matched no row: refuse further writes when the coordinator no longer names the owner. */
export async function assertRunAttemptOwnerHeld(db: Db, owner: RunAttemptOwner, companyId: string): Promise<void> {
  const [held] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, owner.authorityRunId), eq(nativeRunFinalizations.companyId, companyId),
    eq(nativeRunFinalizations.controllerBootId, owner.bootId),
    eq(nativeRunFinalizations.controllerGeneration, owner.generation))).limit(1);
  if (!held) throw new RunAttemptOwnerLostError();
}

/** True while the run's coordinator names the owner; locks that row FOR SHARE so a takeover waits or refuses. */
export function runAttemptOwnerHeldSql(owner: RunAttemptOwner, companyId: string): SQL {
  return sql`exists (select 1 from native_run_finalizations owner_row
    where owner_row.run_id = ${owner.authorityRunId}::uuid and owner_row.company_id = ${companyId}::uuid
      and owner_row.controller_boot_id = ${owner.bootId}::text
      and owner_row.controller_generation = ${owner.generation}::integer for share)`;
}
