// Fork: a conversation belongs to the folder it ran in, by name. When a run's folder is given up and its conversation is
// kept, the next start gets a folder of the same name in another sandbox. The given-up folder keeps its unverified files:
// its name is never used again in the sandbox that holds them.
import path from "node:path";
import { and, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, issueRecoveryActions, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA, type ReplaceBeforeReuseMarker } from "./native-runtime/predecessor-retirement.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "./remote-workspace-epoch-abandonment.js";

type Receipt = { epoch: unknown; runId: unknown; snapshotId: unknown; released?: unknown; location: { providerLeaseId: string; remoteCwd: string } };

function abandonedFolders(metadata: Record<string, unknown> | null | undefined): Receipt[] {
  const receipts = metadata?.remoteWorkspaceAbandonedEpochs;
  return (Array.isArray(receipts) ? receipts as Array<Partial<Receipt> & { schema?: unknown }> : []).filter((receipt): receipt is Receipt & { schema: string } =>
    receipt?.schema === REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA && typeof receipt.location?.providerLeaseId === "string"
      && typeof receipt.location.remoteCwd === "string");
}

/** Whether the system marked the task's conversation as kept when it settled this run. */
export async function conversationWasKept(db: Db, input: { companyId: string; issueId: string; afterRunId: unknown }): Promise<boolean> {
  if (typeof input.afterRunId !== "string") return false;
  const [kept] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${input.afterRunId}`,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,session}' = 'kept'`)).limit(1);
  return kept !== undefined;
}

/** Whether this sandbox has, or had, unverified files of this workspace in a folder of this name. A released receipt counts too. */
export function folderHoldsAbandonedFiles(metadata: Record<string, unknown> | null | undefined, providerLeaseId: string | null, directory: string): boolean {
  return abandonedFolders(metadata).some(({ location }) => location.providerLeaseId === providerLeaseId
    && path.posix.basename(location.remoteCwd) === directory);
}

/**
 * After `abandonUnverifiedRemoteWorkspaceEpoch`, in the same transaction, once the conversation is known to be kept: names the
 * given-up folder for the next epoch, without a location, and asks for another sandbox. Changes nothing unless the workspace
 * still stands exactly as that abandonment of this run left it, and the saved conversation can be opened in another sandbox.
 * False: the next start gets a new name, as it does without this.
 */
export async function keepAbandonedFolderName(tx: Db, input: { companyId: string; issueId: string; workspaceId: string; runId: string;
  /** The earlier run whose saved conversation the next start goes on from. */
  writerRunId: string; sessionId: string }): Promise<boolean> {
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.id, input.workspaceId),
    eq(executionWorkspaces.companyId, input.companyId))).for("update");
  const authority = workspace ? readRemoteWorkspaceAuthority(workspace.metadata) : null;
  const given = abandonedFolders(workspace?.metadata).at(-1);
  if (!workspace || !authority || !given || given.runId !== input.runId || given.released != null || given.epoch !== authority.epoch - 1
    || !authority.snapshotId || given.snapshotId !== authority.snapshotId
    || authority.location || authority.writerRunId || authority.dirty || workspace.providerRef !== null) return false;
  // Only a folder this server named: a migrated workspace's root is its sandbox's own directory.
  const { providerLeaseId, remoteCwd } = given.location;
  if (path.posix.basename(path.posix.dirname(remoteCwd)) !== ".paperclip-workspaces" || !path.posix.basename(remoteCwd).startsWith(workspace.id)) return false;
  // Without a save that another sandbox may open, the same name would turn the next start's new conversation into a refused start.
  const { savedConversationOpensElsewhere } = await import("./native-runtime/native-retired-backup-source.js");
  if (!await savedConversationOpensElsewhere(tx, input)) return false;
  await tx.update(executionWorkspaces).set({ providerRef: remoteCwd, cwd: remoteCwd, updatedAt: new Date() })
    .where(and(eq(executionWorkspaces.id, workspace.id), eq(executionWorkspaces.companyId, input.companyId)));
  // A lease that is being released is locked by that release, which may wait for this workspace: never wait for it here.
  const leases = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.executionWorkspaceId, workspace.id),
    isNotNull(environmentLeases.providerLeaseId), eq(environmentLeases.providerLeaseId, providerLeaseId),
    sql`not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? ${REPLACE_BEFORE_REUSE_KEY})`)).for("update", { skipLocked: true });
  if (leases.length) {
    const marker: ReplaceBeforeReuseMarker = { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: input.runId, predecessorRunId: null,
      recordedAt: new Date().toISOString() };
    await tx.update(environmentLeases).set({ updatedAt: new Date(),
      metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [REPLACE_BEFORE_REUSE_KEY]: marker })}::jsonb`,
    }).where(inArray(environmentLeases.id, leases.map(lease => lease.id)));
  }
  return true;
}
