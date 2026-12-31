import { and, eq, sql, type SQL } from "drizzle-orm";
import { executionWorkspaces, issues, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { initialRecipe, recipeOwnsSource } from "./remote-workspace-initial-recipe.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { notifyStallGateRelease } from "./issue-recovery-notifications.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
export const REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA = "paperclip.remote-workspace-abandoned-epoch.v1";
/** Released receipts that a workspace keeps. A held one is an obligation and is never dropped. */
export const ABANDONED_EPOCH_HISTORY = 20;
/** Written by earlier versions when a set-aside entry reached its age limit. Nobody decided that, so it ends no hold. */
export const ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE = "retention_expired";

type AbandonedReceipt = Record<string, unknown> & { epoch?: unknown; runId?: unknown; abandonedAt?: unknown;
  location: { providerLeaseId: string; remoteCwd?: unknown } };

/** Whether set-aside files are still held: until a release that somebody decided, however old they are. */
export function abandonedWorkspaceFilesHeldByReceipt(receipt: unknown): receipt is AbandonedReceipt {
  const value = receipt as { schema?: unknown; released?: { reason?: unknown } | null; location?: { providerLeaseId?: unknown } } | null;
  return value?.schema === REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA && typeof value.location?.providerLeaseId === "string"
    && (value.released == null || value.released.reason === ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE);
}

/** The same question in SQL, for one element of `remoteWorkspaceAbandonedEpochs`. */
export function abandonedWorkspaceFilesReceiptHeldSql(receipt: SQL): SQL {
  return sql`(${receipt}->>'schema' = ${REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA}
    and (coalesce(jsonb_typeof(${receipt}->'released'), 'null') = 'null' or ${receipt}->'released'->>'reason' = ${ABANDONED_WORKSPACE_FILES_RELEASED_BY_AGE}))`;
}

/**
 * Ends an epoch whose unsaved files cannot be verified, without applying them.
 * The last committed save stays the workspace's content. The writer, its dirty
 * flag and its location are cleared and the epoch advances, so the old writer
 * can no longer publish. The published root and any migration root are
 * forgotten, so the next preparation restores the saved version into a new
 * directory and never reuses or overwrites the root that holds the unverified
 * files. The caller holds the task, run and recovery locks; this locks the
 * workspace last.
 */
export async function abandonUnverifiedRemoteWorkspaceEpoch(tx: Transaction, input: {
  companyId: string; workspaceId: string; runId: string; epoch: number; snapshotId: string | null;
  location: NonNullable<RemoteWorkspaceAuthority["location"]>;
}) {
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.id, input.workspaceId),
    eq(executionWorkspaces.companyId, input.companyId))).for("update");
  const current = workspace ? readRemoteWorkspaceAuthority(workspace.metadata) : null;
  const location = current?.location;
  if (!workspace || !current || !location || current.writerRunId !== input.runId || current.epoch !== input.epoch
    || current.snapshotId !== input.snapshotId
    || (["environmentId", "leaseId", "providerLeaseId", "remoteCwd"] as const).some(key => location[key] !== input.location[key])) {
    throw new Error("remote_workspace_authority_changed");
  }
  const next: RemoteWorkspaceAuthority = { ...current, epoch: current.epoch + 1, writerRunId: null, dirty: false, location: null };
  const prior = Array.isArray(workspace.metadata?.remoteWorkspaceAbandonedEpochs)
    ? workspace.metadata.remoteWorkspaceAbandonedEpochs as unknown[] : [];
  const abandoned = { schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA, epoch: current.epoch, runId: input.runId,
    snapshotId: current.snapshotId, location, providerRef: workspace.providerRef,
    ...(workspace.metadata?.nativeWorkspaceMigration !== undefined ? { nativeWorkspaceMigration: workspace.metadata.nativeWorkspaceMigration } : {}),
    abandonedAt: new Date().toISOString() };
  const held = abandonedWorkspaceFilesHeldByReceipt;
  const sameRoot = (receipt: unknown) => held(receipt)
    && receipt.location.providerLeaseId === location.providerLeaseId && receipt.location.remoteCwd === location.remoteCwd;
  const kept = [...prior.filter(receipt => !sameRoot(receipt)), abandoned];
  // Fork: the oldest are forgotten here. What that means for their folders' names is decided where a name is used again (`folderNameTaken`).
  const releasedHistory = kept.filter(receipt => !held(receipt)).slice(-ABANDONED_EPOCH_HISTORY);
  const metadata: Record<string, unknown> = { ...workspace.metadata, remoteWorkspace: next,
    remoteWorkspaceAbandonedEpochs: kept.filter(receipt => held(receipt) || releasedHistory.includes(receipt)) };
  // The migration receipt names the old root as the next preparation's root.
  delete metadata.nativeWorkspaceMigration;
  await notifyStallGateRelease(tx, workspace.companyId, { workspaceId: workspace.id });
  const [saved] = await tx.update(executionWorkspaces).set({ providerRef: null, cwd: `/workspaces/${workspace.id}`, metadata,
    updatedAt: new Date() }).where(and(eq(executionWorkspaces.id, workspace.id), eq(executionWorkspaces.companyId, input.companyId))).returning();
  await persistActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "system", actorId: "remote-workspaces",
    action: "workspace.remote_epoch_abandoned", entityType: "execution_workspace", entityId: workspace.id, runId: input.runId,
    details: { abandonedEpoch: current.epoch, epoch: next.epoch, snapshotId: next.snapshotId } });
  // The epoch transition is the once-only loss decision. The notice commits with it,
  // before any replacement can try the recorded commits (which may no longer exist).
  const recipe = current.snapshotId === null ? initialRecipe(workspace) : null;
  const fromRecipe = !!recipe?.sealedAt && recipeOwnsSource(recipe, current);
  if (fromRecipe) {
    const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, recipe.issueId)));
    if (!task) throw new Error("remote_workspace_run_binding_changed");
    const { issueService } = await import("./issues.js");
    await issueService(tx as unknown as Db).addComment(task.id,
      "The first turn's workspace edits were not saved. Recovery will use the original repository commits and rerun provisioning. "
      + "If those commits are unavailable, recovery will stop rather than substitute newer files.", {},
      { authorType: "system", presentation: systemNoticePresentation({ tone: "warning", title: "Workspace changes not saved" }) });
  }
  return { workspace: saved!, authority: next, fromRecipe };
}
