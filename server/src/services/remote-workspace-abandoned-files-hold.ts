import { and, eq, inArray, or, sql, type SQL } from "drizzle-orm";
import { companies, environmentLeases, executionWorkspaces, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { logActivity } from "./activity-log.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { reusableSandboxNotKeptAfterReplacementSql, reusableSandboxRetiredSql } from "./reusable-sandbox-kept-marker.js";
import { ABANDONED_WORKSPACE_FILES_PARKED_KEY } from "./remote-execution-termination.js";
import {
  ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE, abandonedWorkspaceFilesHeldByReceipt, abandonedWorkspaceFilesReceiptHeldSql,
} from "./remote-workspace-epoch-abandonment.js";

export { ABANDONED_WORKSPACE_FILES_PARKED_KEY };
export const ABANDONED_WORKSPACE_FILES_PARKED_REASON = "abandoned_workspace_files_held";
export const ABANDONED_WORKSPACE_FILES_RELEASED_REASON = "abandoned_workspace_files_released";
export const ABANDONED_WORKSPACE_FILES_RELEASE_KEY = "abandonedWorkspaceFilesRelease";

async function existingIssueId(db: Db, companyId: string, issueId: string | null): Promise<string | null> {
  if (!issueId) return null;
  const [issue] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  return issue?.id ?? null;
}

async function existingRunId(db: Db, companyId: string, runId: string | null | undefined): Promise<string | undefined> {
  if (!runId) return undefined;
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  return run?.id;
}

/** Time is no reason: set-aside files stay held, whatever their age, until somebody releases them. */
export type AbandonedWorkspaceFilesReleaseReason = "recovered" | "discarded";

type HoldLease = Pick<typeof environmentLeases.$inferSelect, "companyId" | "provider" | "providerLeaseId">;

/** The sandbox holds set-aside files that nobody released. The workspace keeps only its last released entries, so a lease
 * that an earlier version let go because of their age says it by itself, too. */
export function abandonedWorkspaceFilesHeldSql(companyId: SQL | string, providerLeaseId: SQL | string): SQL {
  return sql`(exists (select 1 from execution_workspaces held_workspace
    cross join lateral jsonb_array_elements(case when jsonb_typeof(held_workspace.metadata->'remoteWorkspaceAbandonedEpochs') = 'array'
      then held_workspace.metadata->'remoteWorkspaceAbandonedEpochs' else '[]'::jsonb end) held_receipt
    where held_workspace.company_id = ${companyId}
      and held_workspace.metadata ? 'remoteWorkspaceAbandonedEpochs'
      and held_receipt->'location'->>'providerLeaseId' = ${providerLeaseId}
      and ${abandonedWorkspaceFilesReceiptHeldSql(sql`held_receipt`)})
    or exists (select 1 from environment_leases aged_lease
      where aged_lease.company_id = ${companyId} and aged_lease.provider_lease_id = ${providerLeaseId}
        and aged_lease.metadata->${ABANDONED_WORKSPACE_FILES_RELEASE_KEY}->>'reason' = ${ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE}
        and coalesce(aged_lease.metadata#>>'{remoteExecutionTermination,state}', '') <> 'destroyed'))`;
}

export function abandonedWorkspaceFilesHeldOnLeaseRowSql(): SQL {
  return sql`(${environmentLeases.providerLeaseId} is not null and coalesce(${environmentLeases.provider}, 'local') <> 'local'
    and ${abandonedWorkspaceFilesHeldSql(sql`${environmentLeases.companyId}`, sql`${environmentLeases.providerLeaseId}`)})`;
}

export async function abandonedWorkspaceFilesHeldOnLease(db: Pick<Db, "select">, lease: HoldLease): Promise<boolean> {
  if (!lease.providerLeaseId || !lease.provider || lease.provider === "local") return false;
  const [row] = await db.select({ held: sql<boolean>`${abandonedWorkspaceFilesHeldSql(sql`${companies.id}`, lease.providerLeaseId)}` })
    .from(companies).where(eq(companies.id, lease.companyId)).limit(1);
  return row?.held === true;
}

export function abandonedWorkspaceFilesParked(lease: { metadata?: Record<string, unknown> | null }): boolean {
  return lease.metadata?.[ABANDONED_WORKSPACE_FILES_PARKED_KEY] != null;
}

export async function parkAbandonedWorkspaceFilesLease(db: Db, lease: Pick<typeof environmentLeases.$inferSelect,
  "id" | "companyId" | "heartbeatRunId">, statuses: string[]): Promise<boolean> {
  const now = new Date();
  const parked = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: "retained", cleanupStatus: "failed", failureReason: ABANDONED_WORKSPACE_FILES_PARKED_REASON, updatedAt: now,
    metadata: sql`(case when jsonb_typeof(${environmentLeases.metadata}) = 'object' then ${environmentLeases.metadata} else '{}'::jsonb end)
      || ${JSON.stringify({ [ABANDONED_WORKSPACE_FILES_PARKED_KEY]: { parkedAt: now.toISOString() }, pendingCleanupInFlight: false })}::jsonb`,
  }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
    inArray(environmentLeases.status, statuses),
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') != 'true'`,
    abandonedWorkspaceFilesHeldOnLeaseRowSql())).returning({ id: environmentLeases.id }),
  { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined, leaseId: lease.id });
  return parked.length > 0;
}

export async function releaseAbandonedWorkspaceFiles(db: Db, input: {
  companyId: string; workspaceId: string; epoch: number; reason: AbandonedWorkspaceFilesReleaseReason;
  actorType: "system" | "user" | "agent"; actorId: string; now?: Date;
}): Promise<boolean> {
  const now = input.now ?? new Date();
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(
      eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).for("update");
    const receipts = Array.isArray(workspace?.metadata?.remoteWorkspaceAbandonedEpochs)
      ? workspace!.metadata!.remoteWorkspaceAbandonedEpochs as unknown[] : [];
    const target = receipts.filter(abandonedWorkspaceFilesHeldByReceipt).find(receipt => receipt.epoch === input.epoch);
    if (!workspace || !target) return false;
    const released = { reason: input.reason, releasedAt: now.toISOString(), actorType: input.actorType, actorId: input.actorId };
    await tx.update(executionWorkspaces).set({ updatedAt: now, metadata: { ...workspace.metadata,
      remoteWorkspaceAbandonedEpochs: receipts.map(receipt => receipt === target ? { ...target, released } : receipt) } })
      .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, workspace.id)));
    const { providerLeaseId } = target.location;
    const recordedRunId = typeof target.runId === "string" ? target.runId : undefined;
    const [run] = recordedRunId ? await tx.select({ id: heartbeatRuns.id, issueId: heartbeatRuns.issueId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, recordedRunId))) : [];
    const runId = run?.id;
    const issueId = await existingIssueId(tx, input.companyId, workspace.sourceIssueId ?? run?.issueId ?? null);
    const keptDays = Math.max(1, Math.round((now.getTime() - Date.parse(String(target.abandonedAt ?? now.toISOString()))) / 86_400_000));
    const marker = { issueId, workspaceId: workspace.id, abandonedEpoch: input.epoch, reason: input.reason, keptDays, runId: runId ?? null };
    // This decision takes the place of an earlier release by age on the sandbox's leases.
    await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      [ABANDONED_WORKSPACE_FILES_RELEASE_KEY]: marker })}::jsonb` }).where(and(
      eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.providerLeaseId, providerLeaseId),
      sql`${environmentLeases.metadata}->${ABANDONED_WORKSPACE_FILES_RELEASE_KEY} @> ${JSON.stringify({
        reason: ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE, workspaceId: workspace.id, abandonedEpoch: input.epoch })}::jsonb`));
    const unparked = await writeEnvironmentCleanup(tx, write => write.update(environmentLeases).set({
      status: "pending_cleanup", cleanupStatus: "failed", failureReason: ABANDONED_WORKSPACE_FILES_RELEASED_REASON,
      releasedAt: now, updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - ${ABANDONED_WORKSPACE_FILES_PARKED_KEY})
        || ${JSON.stringify({ [ABANDONED_WORKSPACE_FILES_RELEASE_KEY]: marker })}::jsonb`,
    }).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.providerLeaseId, providerLeaseId),
      eq(environmentLeases.status, "retained"), sql`${environmentLeases.metadata} ? ${ABANDONED_WORKSPACE_FILES_PARKED_KEY}`,
      // Fork: a sandbox parked while it was replaced goes too. This hold was all that kept it.
      sql`not ${abandonedWorkspaceFilesHeldOnLeaseRowSql()}`,
      or(reusableSandboxNotKeptAfterReplacementSql(), reusableSandboxRetiredSql()))).returning({ id: environmentLeases.id }),
    { companyId: input.companyId });
    const scheduled = unparked.length > 0;
    const summary = input.reason === "discarded"
      ? `Unsaved files from an interrupted run were discarded.${scheduled ? " They are scheduled for removal." : ""}`
      : "Unsaved files from an interrupted run were saved to the task's recovered files.";
    logger.info({ companyId: input.companyId, workspaceId: workspace.id, abandonedEpoch: input.epoch, reason: input.reason,
      actorType: input.actorType, actorId: input.actorId, leasesHandedToCleanup: unparked.length, issueId, runId: runId ?? null,
      summary }, "abandoned workspace files released");
    if (issueId) await logActivity(tx, { companyId: input.companyId, actorType: input.actorType, actorId: input.actorId,
      action: "workspace.abandoned_files_released", entityType: "issue", entityId: issueId, runId,
      details: { summary, reason: input.reason, workspaceId: workspace.id, abandonedEpoch: input.epoch,
        leasesHandedToCleanup: unparked.length } });
    return true;
  });
}

export async function recordAbandonedWorkspaceFilesRemoved(db: Db, lease: Pick<typeof environmentLeases.$inferSelect,
  "id" | "companyId" | "metadata">): Promise<void> {
  const marker = lease.metadata?.[ABANDONED_WORKSPACE_FILES_RELEASE_KEY] as {
    issueId?: string | null; workspaceId?: string; abandonedEpoch?: number; reason?: string; keptDays?: number; runId?: string | null;
  } | undefined;
  if (!marker || (marker.reason !== ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE && marker.reason !== "discarded")) return;
  const issueId = await existingIssueId(db, lease.companyId, marker.issueId ?? null);
  const runId = await existingRunId(db, lease.companyId, marker.runId);
  const summary = marker.reason === ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE
    ? "Unsaved files from an interrupted run have now been removed."
    : "Discarded unsaved files from an interrupted run have now been removed.";
  logger.info({ companyId: lease.companyId, leaseId: lease.id, workspaceId: marker.workspaceId, issueId, summary },
    "abandoned workspace files removed");
  if (!issueId) return;
  await logActivity(db, { companyId: lease.companyId, actorType: "system", actorId: "workspace-retention",
    action: "workspace.abandoned_files_removed", entityType: "issue", entityId: issueId, runId,
    details: { summary, reason: marker.reason, workspaceId: marker.workspaceId, abandonedEpoch: marker.abandonedEpoch, leaseId: lease.id } });
}
