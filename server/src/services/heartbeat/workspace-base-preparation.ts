import { and, eq } from "drizzle-orm";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agentWakeupRequests, executionWorkspaces, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { environmentService } from "../environments.js";
import { saveRemoteWorkspace } from "../remote-workspaces.js";

/**
 * Ours: a BASE PREPARATION run, which only the board may ask for (POST /agents/:id/wakeup with workspaceBasePreparation).
 * It prepares its task's workspace as any run does (restore, provision command, first save) and then ends, succeeded,
 * before any runtime selection or agent turn: its writer is released with the folder unchanged. Its first saved version
 * is then a clean preparation that a project workspace may name as its base (remote-workspace-base.ts).
 */
export const WORKSPACE_BASE_PREPARATION_KEY = "workspaceBasePreparation";

/** Whether a run is a base preparation: its OWN wake (never one coalesced into it) was asked for by a user, with the flag. */
export async function isWorkspaceBasePreparationRun(db: Db, run: { companyId: string; wakeupRequestId: string | null }) {
  if (!run.wakeupRequestId) return false;
  const [wake] = await db.select({ actorType: agentWakeupRequests.requestedByActorType, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId)));
  return wake?.actorType === "user" && wake.payload?.[WORKSPACE_BASE_PREPARATION_KEY] === true;
}

/**
 * The end of a base preparation, after its workspace is prepared: the folder is saved at the final boundary, which finds
 * it unchanged since the first save, keeps that version and releases this run's writer. Only a workspace kept in remote
 * storage has a saved version to name as a base; any other workspace refuses, and the run fails before any agent turn.
 */
export async function saveWorkspaceBasePreparation(db: Db, input: {
  run: { id: string; companyId: string }; workspaceId: string | null | undefined; target: AdapterExecutionTarget | null | undefined; assertOwned: () => Promise<void>;
}) {
  const unavailable = () => new Error("workspace_base_preparation_requires_remote_workspace");
  if (!input.workspaceId) throw unavailable();
  const read = async () => (await db.select().from(executionWorkspaces).where(and(
    eq(executionWorkspaces.id, input.workspaceId!), eq(executionWorkspaces.companyId, input.run.companyId))))[0];
  const workspace = await read();
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!workspace || !authority?.location || authority.writerRunId !== input.run.id) throw unavailable();
  const lease = await environmentService(db).getLeaseById(authority.location.leaseId);
  if (!lease || lease.companyId !== input.run.companyId || lease.heartbeatRunId !== input.run.id) throw unavailable();
  await saveRemoteWorkspace({ db, workspace, runId: input.run.id, lease, target: input.target ?? null,
    assertOwned: input.assertOwned, boundary: "final" });
  const saved = readRemoteWorkspaceAuthority((await read())?.metadata);
  return { workspaceId: workspace.id, snapshotId: saved?.snapshotId ?? null, unchanged: saved?.snapshotId === authority.snapshotId };
}
