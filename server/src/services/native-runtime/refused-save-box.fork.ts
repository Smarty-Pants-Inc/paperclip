// Fork: a stopped sandbox lets its warm owner go. When the files of that owner's finished turn could never be saved, the
// sandbox holds their only copy and has just refused to give it out: the next turn there would be lost the same way, and
// its message put to the model again elsewhere.
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { runPreparationSignal } from "../adapter-execution-control.js";
import { immutableRemoteWorkspaceRecoveryAttachment, verifiedWorkspaceRepairReceipt } from "../workspace-recovery-receipt.js";
import { readReplaceBeforeReuseMarker, REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA, type ReplaceBeforeReuseMarker } from "./predecessor-retirement.js";

type Owner = { companyId: string; issueId: string; runId: string; providerLeaseId?: string | null };

/**
 * Before a warm owner is let go because its sandbox was stopped. True: keep it, since a run this server prepares for the
 * task may have taken the sandbox already; that run retires the owner itself, and then asks for another sandbox. False: let
 * it go. The sandbox of a finished turn that could not be saved is marked first, so that the next run leaves it alone.
 * Once the server's own recovery has the files, the sandbox is as good as before and is not marked.
 */
export async function keepOwnerOfRefusedSave(db: Db, owner: Owner): Promise<boolean> {
  if (!owner.providerLeaseId) return false;
  // Read the holder and the proof of exhaustion in one snapshot. An ordinary stop needs no marker.
  const [task] = await db.select({ holder: issues.executionRunId, exhausted: sql<boolean>`exists (
    select 1 from ${nativeRunFinalizations} f where f.company_id = ${owner.companyId} and f.issue_id = ${owner.issueId}
      and f.run_id = ${owner.runId} and f.phase = 'terminal_failure' and f.failure_code = 'native_workspace_sync_out_retry_exhausted'
      and f.result_id is not null and f.lease_owner is null)` }).from(issues)
    .where(and(eq(issues.companyId, owner.companyId), eq(issues.id, owner.issueId)));
  if (!task?.exhausted) return false;
  if (await filesRecovered(db, owner.companyId, owner.runId)) return false;
  if (task.holder && task.holder !== owner.runId && runPreparationSignal(task.holder)) return true;
  const marker: ReplaceBeforeReuseMarker = { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: owner.runId,
    predecessorRunId: owner.runId, recordedAt: new Date().toISOString(), refusedSave: true };
  // An earlier mark stays: its time is the one that counts.
  await db.update(environmentLeases).set({
    metadata: sql`${JSON.stringify({ [REPLACE_BEFORE_REUSE_KEY]: marker })}::jsonb || coalesce(${environmentLeases.metadata}, '{}'::jsonb)`,
  }).where(and(eq(environmentLeases.companyId, owner.companyId), eq(environmentLeases.issueId, owner.issueId),
    eq(environmentLeases.heartbeatRunId, owner.runId), eq(environmentLeases.providerLeaseId, owner.providerLeaseId)));
  return false;
}

/**
 * Whether the server's own recovery has saved the files of this run, by its receipt. The next run reserves the work folder
 * before it chooses a sandbox, and the folder's receipt (verifiedWorkspaceRepairReceipt) ends with that. That receipt let the
 * run in. Here only the question is left whether those files exist elsewhere, and for that the lasting one is enough.
 */
async function filesRecovered(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  return !!run && (await verifiedWorkspaceRepairReceipt(db, run) !== null || await immutableRemoteWorkspaceRecoveryAttachment(db, run) !== null);
}

/**
 * The mark that keeps the next run out of this sandbox, or null. Read when that run chooses its sandbox. The mark above counts
 * only as long as its run's files are nowhere else: a verified recovery of that very run takes it back, and the sandbox is
 * resumed with all that the agent left in it. The other mark, that the session of the run before could not be closed, stays.
 */
export async function markThatCounts(db: Db, lease: EnvironmentLease): Promise<ReplaceBeforeReuseMarker | null> {
  const mark = readReplaceBeforeReuseMarker(lease.metadata);
  if (!mark?.refusedSave) return mark;
  if (!await filesRecovered(db, lease.companyId, mark.runId)) return mark;
  await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - ${REPLACE_BEFORE_REUSE_KEY}::text` })
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id),
      sql`${environmentLeases.metadata}->${REPLACE_BEFORE_REUSE_KEY}::text = ${JSON.stringify(mark)}::jsonb`));
  // The provider gets the lease's record with the wake, and can hand it back for the next lease.
  lease.metadata = Object.fromEntries(Object.entries(lease.metadata!).filter(([key]) => key !== REPLACE_BEFORE_REUSE_KEY));
  return null;
}
