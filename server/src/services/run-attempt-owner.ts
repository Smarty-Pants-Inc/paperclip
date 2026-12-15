import { AsyncLocalStorage } from "node:async_hooks";
import { and, eq, isNull, sql, type SQL } from "drizzle-orm";
import { nativeRunFinalizations, type Db } from "@paperclipai/db";

/**
 * The controller that claimed a remote native run: the run's coordinator names this boot and generation. A null
 * boot is a coordinator that named no boot when the writer read it (a shutdown hand-off of an unclaimed run).
 */
export type RunAttemptOwner = { authorityRunId: string; bootId: string | null; generation: number };

/** The coordinator row's boot as the owner read it: that boot, or none. */
export function ownerBootHeldSql(bootId: string | null): SQL {
  return bootId === null ? sql`owner_row.controller_boot_id is null` : sql`owner_row.controller_boot_id = ${bootId}::text`;
}

const attemptScope = new AsyncLocalStorage<{ owner?: RunAttemptOwner }>();
// Covers executor entry/exit gaps too, after active execution teardown and before a same-wake
// handoff. A terminal row alone doesn't prove its wake's owner is gone.
const activeRunEntryScopes = new Map<string, number>();

export function hasLocalRunAttempt(runId: string) {
  return activeRunEntryScopes.has(runId);
}

// A run's retry successor has committed: the attempt's held terminal wake no longer needs to wait for the
// rest of the attempt (run-completion.ts withRunCompletionHandoff).
const retryCommittedHooks = new Map<string, () => Promise<void>>();

export function onRunRetryCommitted(runId: string, hook: () => Promise<void>) {
  retryCommittedHooks.set(runId, hook);
  return () => { if (retryCommittedHooks.get(runId) === hook) retryCommittedHooks.delete(runId); };
}

export async function runRetryCommitted(runId: string) {
  await retryCommittedHooks.get(runId)?.();
}

/**
 * Runs one execution attempt in its own scope. Once the attempt claims a remote run with cross-process work,
 * writes for that run made inside the scope (run events, instruction copy saves) require that the run's
 * coordinator still names the attempt's boot and generation, in the same statement.
 */
export async function runInRunAttemptScope<T>(runId: string, fn: () => Promise<T>): Promise<T> {
  activeRunEntryScopes.set(runId, (activeRunEntryScopes.get(runId) ?? 0) + 1);
  try {
    return await attemptScope.run({}, fn);
  } finally {
    const remaining = (activeRunEntryScopes.get(runId) ?? 1) - 1;
    if (remaining) activeRunEntryScopes.set(runId, remaining);
    else activeRunEntryScopes.delete(runId);
  }
}

/**
 * Work the current attempt leaves behind (its instruction copy's save receipt, its trace's span rows) can run
 * later, from a warm session's close or a deferred drain in another context. Run it through the returned
 * function: it re-enters this attempt's scope, so once the attempt's claim bound an owner, the work's run writes
 * require that owner, as they would inside the attempt. Outside an attempt scope the work runs as called.
 */
export function captureRunAttemptScope(): <T>(fn: () => Promise<T>) => Promise<T> {
  const scope = attemptScope.getStore();
  return scope ? fn => attemptScope.run(scope, fn) : fn => fn();
}

/** Runs `fn` as the controller the run's coordinator named: its run writes require that owner. */
export function runAsRunAttemptOwner<T>(owner: RunAttemptOwner, fn: () => Promise<T>): Promise<T> {
  return attemptScope.run({ owner }, fn);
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
    owner.bootId === null ? isNull(nativeRunFinalizations.controllerBootId) : eq(nativeRunFinalizations.controllerBootId, owner.bootId),
    eq(nativeRunFinalizations.controllerGeneration, owner.generation))).limit(1);
  if (!held) throw new RunAttemptOwnerLostError();
}

/** True while the run's coordinator names the owner; locks that row FOR SHARE so a takeover waits or refuses. */
export function runAttemptOwnerHeldSql(owner: RunAttemptOwner, companyId: string): SQL {
  return sql`exists (select 1 from native_run_finalizations owner_row
    where owner_row.run_id = ${owner.authorityRunId}::uuid and owner_row.company_id = ${companyId}::uuid
      and ${ownerBootHeldSql(owner.bootId)}
      and owner_row.controller_generation = ${owner.generation}::integer for share)`;
}
