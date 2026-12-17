import { and, eq, inArray, ne, notInArray, or, sql } from "drizzle-orm";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agentWakeupRequests, executionWorkspaces, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { conflict, notFound, unprocessable } from "../../errors.js";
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

/** Whether a run's context is a base preparation's (set by admission only), which no other wake joins. */
export function isWorkspaceBasePreparationContext(context: unknown) {
  return typeof context === "object" && context !== null && (context as Record<string, unknown>)[WORKSPACE_BASE_PREPARATION_KEY] === true;
}

/**
 * Whether a run is a base preparation: its OWN wake was asked for by a user, with the flag, and no other wake is bound to
 * the run. A run that took other wakes too (merged or coalesced into it) runs them as usual: it never ends their work early.
 */
export async function isWorkspaceBasePreparationRun(db: Db, run: { id: string; companyId: string; wakeupRequestId: string | null }) {
  if (!run.wakeupRequestId) return false;
  const [wake] = await db.select({ actorType: agentWakeupRequests.requestedByActorType, payload: agentWakeupRequests.payload })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId)));
  if (wake?.actorType !== "user" || wake.payload?.[WORKSPACE_BASE_PREPARATION_KEY] !== true) return false;
  const [other] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.runId, run.id), ne(agentWakeupRequests.id, run.wakeupRequestId))).limit(1);
  return !other;
}

const TERMINAL_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];
const OPEN_WAKE_STATUSES = ["queued", "claimed", "deferred_issue_execution", "retrying", "scheduled_retry"];

/**
 * A base preparation starts its own run on an idle task: one with no run in progress or queued and no wake waiting for it.
 * Otherwise it would be deferred or merged with other work, so it is refused (409) and the board asks again later. Admission
 * reads it again under the issue lock, which decides between competing admissions.
 */
export async function assertWorkspaceBasePreparationTaskIdle(db: Db, issueId: string | null) {
  if (!issueId) throw unprocessable("A workspace base preparation needs a task (payload.issueId).");
  const [issue] = await db.select({ companyId: issues.companyId, executionRunId: issues.executionRunId }).from(issues).where(eq(issues.id, issueId));
  if (!issue) throw notFound("Task not found");
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, issue.companyId),
    notInArray(heartbeatRuns.status, TERMINAL_RUN_STATUSES), or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${issueId}`))).limit(1);
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), inArray(agentWakeupRequests.status, OPEN_WAKE_STATUSES),
    sql`${agentWakeupRequests.payload} ->> 'issueId' = ${issueId}`)).limit(1);
  if (issue.executionRunId || run || wake) {
    throw conflict("This task has work in progress or waiting. Ask for a workspace base preparation on a task with none.",
      { code: "workspace_base_preparation_task_busy" });
  }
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
