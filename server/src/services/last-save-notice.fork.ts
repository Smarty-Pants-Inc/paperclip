// Fork: where Retry goes on in the task's own folder from its last save, although the last run's files could not be recovered,
// the card says so before, the notice after it, and the agent hears it in that turn. The notice comes from the start that has
// the restored folder: until then nobody knows whether the save can be opened.
import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaces, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { CONTINUED_FROM_LAST_SAVE_NOTICE, readRemoteWorkspaceAuthority, UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { remoteWorkspaceLeavesSaveNextAction } from "./recovery/stranded-notice.js";
import { REMOTE_WORKSPACE_RESTORE_FAILED_CODE } from "./remote-workspace-transport.js";
import { RETRY_FROM_LAST_SAVE_KEY, savedFilesUnrecoverable, unrecoverableSavedFilesNotice, type SystemRecoveryState } from "./system-recovery-state.js";
import type { WorkspaceRecoverySourceIdentity } from "./workspace-recovery-source.js";

/** Whether a Retry now would go on from the task's last save, decided as its admission decides it. For the card only. */
export async function retryContinuesFromLastSave(db: Db, source: WorkspaceRecoverySourceIdentity, state: SystemRecoveryState): Promise<Record<string, boolean>> {
  if (!savedFilesUnrecoverable(state)) return {};
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, source.companyId), eq(heartbeatRuns.id, source.runId)));
  if (!run) return {};
  const { ownSavedRemoteWorkspace, sourceAllowsOwnFolder } = await import("./fresh-workspace-continuation.js");
  const own = await ownSavedRemoteWorkspace(db, { companyId: source.companyId, issueId: source.issueId, agentId: run.agentId, runId: run.id, source: run, retry: true });
  const { heldSourceEpoch } = await import("./fresh-continuation-fallback.js");
  return { [RETRY_FROM_LAST_SAVE_KEY]: own !== null && (own.writerRunId !== run.id || await heldSourceEpoch(db, run) !== null)
    && await sourceAllowsOwnFolder(db, run, own, own.writerRunId === run.id) };
}

/** What the card says after a start that did no work, once the next Retry goes on without the task's last save, because starts could not
 * open it. The last start need not be one of them: it asks what Retry asks. Null: the usual words. */
export async function leavesSaveNextAction(db: Pick<Db, "select">, input: { companyId: string; issueId: string;
  run: { errorCode?: string | null; resultJson?: unknown } | null | undefined }): Promise<string | null> {
  const { errorCode, resultJson } = input.run ?? {};
  const nothingDone = (resultJson as { executionRecovery?: { providerWorkStarted?: unknown } } | null | undefined)?.executionRecovery?.providerWorkStarted === false;
  if (errorCode !== REMOTE_WORKSPACE_RESTORE_FAILED_CODE && !nothingDone) return null;
  // A shared workspace cannot be taken over by one task when it leaves the save.
  const [bound] = await db.select({
    id: executionWorkspaces.id, metadata: executionWorkspaces.metadata,
    shared: sql<boolean>`(${executionWorkspaces.mode} = 'shared_workspace' and ${executionWorkspaces.projectWorkspaceId} is not null)
      or exists (select 1 from ${issues} other where other.company_id = ${issues.companyId}
        and other.execution_workspace_id = ${executionWorkspaces.id} and other.id <> ${issues.id})`,
  }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.companyId, issues.companyId), eq(executionWorkspaces.id, issues.executionWorkspaceId)))
    .where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1);
  const snapshotId = bound && readRemoteWorkspaceAuthority(bound.metadata)?.snapshotId;
  if (!snapshotId) return null;
  const { saveNextRetryLeaves } = await import("./remote-workspace-snapshot-storage.js");
  const left = await saveNextRetryLeaves(db as Db, { companyId: input.companyId, issueId: input.issueId, workspaceId: bound.id, snapshotId });
  return left && remoteWorkspaceLeavesSaveNextAction(left.savedAt, left.canOpen, bound.shared);
}

type Unrecoverable = Parameters<typeof unrecoverableSavedFilesNotice>[0];
type Owed = { sourceRunId: string; workspaceId: string; failure: Unrecoverable };
const OWED_KEY = "lastSaveNotice";
/** The row that names the run whose files are missing. The agent's own word about them is found by it (filesNotBroughtOver). */
const STOPPED_RUN = "Stopped run";
/** On the settled hold: the notice waits for a start that has the task's files. */
export const lastSaveNoticeOwed = (owed: Owed) => ({ [OWED_KEY]: owed });

/** Once, by the first start whose folder stands. If that is another folder after all, the person hears that instead. */
export async function sayWhatFilesTheTurnHas(db: Db, input: { companyId: string; issueId: string; runId: string; workspaceId: string }) {
  await db.transaction(async tx => {
    const [action] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence} ? ${OWED_KEY}`)).limit(1).for("update");
    if (!action) return;
    const { [OWED_KEY]: value, ...evidence } = action.evidence, owed = value as Owed, lastSave = owed.workspaceId === input.workspaceId;
    const { issueService } = await import("./issues.js");
    await issueService(tx as unknown as Db).addComment(input.issueId, lastSave ? CONTINUED_FROM_LAST_SAVE_NOTICE : unrecoverableSavedFilesNotice(owed.failure), {}, {
      authorType: "system",
      presentation: { ...systemNoticePresentation({ tone: "warning", title: "Some files were not recovered" }), detailsDefaultOpen: true },
      // Without `sourceRunId`: the page hides a notice about a run once a newer one is there, and here one always is.
      metadata: { version: 1, kind: UNRECOVERED_FILES_NOTICE_KIND, successorRunId: input.runId,
        sections: [{ title: "Recovery", rows: [
          { type: "run_link", label: STOPPED_RUN, runId: owed.sourceRunId, title: "Earlier work" },
          { type: "run_link", label: "Continuing run", runId: input.runId, title: lastSave ? "Last save" : "New workspace" },
          { type: "key_value", label: "Recovery reason", value: owed.failure.code },
        ] }] },
    }, tx);
    await tx.update(issueRecoveryActions).set({ evidence, updatedAt: new Date(), nextAction: lastSave
      ? "Continued from the last save. Files changed since then may be missing." : unrecoverableSavedFilesNotice(owed.failure) }).where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, action.id)));
  });
}

/** What the agent hears in the turn that the notice is about, also when a start of that turn failed before. */
export async function filesNotBroughtOver(db: Pick<Db, "select">, input: { companyId: string; issueId: string; context: Record<string, unknown>;
  /** This start left an earlier turn's unsaved files behind. */
  leftUnsaved?: boolean }): Promise<string | null> {
  const said = "The files changed after the last save were not brought over; do again what you need.";
  if (input.leftUnsaved) return said;
  // Only a continuation that a person asked for is about files that were given up.
  const continues = input.context.explicitUserContinuation as { previousRunId?: unknown } | null | undefined;
  if (!continues) return null;
  // Its prompt is written before the folder stands, so the person's notice can still be owed.
  const [owed] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), sql`${issueRecoveryActions.evidence} ? ${OWED_KEY}`)).limit(1);
  if (owed) return said;
  const from = continues.previousRunId;
  if (typeof from !== "string") return null;
  const [notice] = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId),
    eq(issueComments.issueId, input.issueId), eq(issueComments.authorType, "system"), eq(issueComments.body, CONTINUED_FROM_LAST_SAVE_NOTICE),
    sql`${issueComments.metadata}->>'kind' = ${UNRECOVERED_FILES_NOTICE_KIND} 
      and ${issueComments.metadata} @> ${JSON.stringify({ sections: [{ rows: [{ type: "run_link", label: STOPPED_RUN, runId: from }] }] })}::jsonb`)).limit(1);
  return notice ? said : null;
}
