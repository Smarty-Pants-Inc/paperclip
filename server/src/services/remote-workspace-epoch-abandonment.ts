import path from "node:path";
import { and, eq } from "drizzle-orm";
import { executionWorkspaces, issues, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { persistActivity } from "./activity-log.js";
import { initialRecipe, recipeOwnsSource } from "./remote-workspace-initial-recipe.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { notifyStallGateRelease } from "./issue-recovery-notifications.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
export const REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA = "paperclip.remote-workspace-abandoned-epoch.v1";
export const ABANDONED_WORKSPACE_FILES_RETENTION_DAYS = 30;
export const ABANDONED_WORKSPACE_FILES_RETENTION_MS = ABANDONED_WORKSPACE_FILES_RETENTION_DAYS * 24 * 60 * 60 * 1000;

/** Whether this is a folder that Paperclip made for the workspace in a sandbox. One that was taken over from an older kind of workspace is the sandbox's own root. */
export function isPublishedWorkspacePath(workspaceId: string, root: string): boolean {
  const directory = path.posix.basename(root), suffix = directory.slice(workspaceId.length);
  return path.posix.isAbsolute(root) && path.posix.basename(path.posix.dirname(root)) === ".paperclip-workspaces" && directory.startsWith(workspaceId)
    && (suffix === "" || /^-[1-9][0-9]*-[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(suffix));
}

/** Longer than any of these sandboxes lives: nothing but a person ends it. */
const KEPT_FOR_A_PERSON_MS = 100 * 365 * 24 * 60 * 60 * 1000;

/**
 * Ends an epoch whose unsaved files cannot be verified, without applying them.
 * The last committed save stays the workspace's content. The writer, its dirty
 * flag and its location are cleared and the epoch advances, so the old writer
 * can no longer publish. The published root and any migration root are
 * forgotten, so the next preparation restores the saved version into a new
 * directory and never reuses or overwrites the root that holds the unverified
 * files. The caller holds the task, run and recovery locks; this locks the
 * workspace last.
 *
 * Fork: `keepPath` only when the provider no longer has that sandbox. Then no
 * folder is left to protect, the next sandbox has none at that path, and a
 * saved conversation opens at its own path only. And only a folder that Paperclip
 * made: every later start would refuse another root.
 * `keepSandbox`: a person went on without these files, and nobody knows that the
 * sandbox is gone. No cleanup may take it.
 */
export async function abandonUnverifiedRemoteWorkspaceEpoch(tx: Transaction, input: {
  companyId: string; workspaceId: string; runId: string; epoch: number; snapshotId: string | null;
  location: NonNullable<RemoteWorkspaceAuthority["location"]>; keepPath?: boolean; keepSandbox?: boolean;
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
    abandonedAt: new Date().toISOString(), retainUntil: new Date(Date.now() + (input.keepSandbox ? KEPT_FOR_A_PERSON_MS : ABANDONED_WORKSPACE_FILES_RETENTION_MS)).toISOString() };
  const held = (receipt: unknown) => {
    const value = receipt as { schema?: unknown; released?: unknown; location?: { providerLeaseId?: unknown } } | null;
    return value?.schema === REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA && value.released == null
      && typeof value.location?.providerLeaseId === "string";
  };
  const sameRoot = (receipt: unknown) => {
    const value = receipt as { location?: { providerLeaseId?: unknown; remoteCwd?: unknown } };
    return held(receipt) && value.location?.providerLeaseId === location.providerLeaseId && value.location?.remoteCwd === location.remoteCwd;
  };
  const kept = [...prior.filter(receipt => !sameRoot(receipt)), abandoned];
  const releasedHistory = kept.filter(receipt => !held(receipt)).slice(-20);
  const metadata: Record<string, unknown> = { ...workspace.metadata, remoteWorkspace: next,
    remoteWorkspaceAbandonedEpochs: kept.filter(receipt => held(receipt) || releasedHistory.includes(receipt)) };
  // The migration receipt names the old root as the next preparation's root.
  delete metadata.nativeWorkspaceMigration;
  await notifyStallGateRelease(tx, workspace.companyId, { workspaceId: workspace.id });
  const [saved] = await tx.update(executionWorkspaces).set({ providerRef: input.keepPath && isPublishedWorkspacePath(workspace.id, location.remoteCwd) ? location.remoteCwd : null, cwd: `/workspaces/${workspace.id}`, metadata,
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
