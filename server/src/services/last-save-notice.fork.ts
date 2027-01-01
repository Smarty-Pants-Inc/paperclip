// Fork: where Retry goes on in the task's own folder from its last save, although the last run's files could not be recovered,
// the card says so before, the notice after it, and the agent hears it in that turn. The notice comes from the start that has
// the restored folder: until then nobody knows whether the save can be opened.
import { and, desc, eq, inArray, ne, sql } from "drizzle-orm";
import { activityLog, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { CONTINUED_FROM_LAST_SAVE_NOTICE, readRemoteWorkspaceAuthority, UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { remoteWorkspaceLeavesSaveNextAction, remoteWorkspaceLeftSaveNextAction, savedOn } from "./recovery/stranded-notice.js";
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

/** On a card that says what Retry does with a save that starts could not open: which save. Always written, so that later words clear it. */
const CARD_SAVE_KEY = "leavesSave";
type CardSave = { workspaceId: string; snapshotId: string };
export const leavesSaveEvidence = (leaves: { save: CardSave } | null) => ({ [CARD_SAVE_KEY]: leaves?.save ?? null });

/** What the card says after a start that did no work, once a next Retry goes on without the task's last save, because starts could not
 * open it. The last start need not be one of them: it asks what Retry asks. Null: the usual words. */
export async function leavesSaveNextAction(db: Pick<Db, "select">, input: { companyId: string; issueId: string;
  run: { errorCode?: string | null; resultJson?: unknown } | null | undefined }): Promise<{ nextAction: string; save: CardSave } | null> {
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
  return left && { nextAction: remoteWorkspaceLeavesSaveNextAction(left, bound.shared), save: { workspaceId: bound.id, snapshotId } };
}

/** The task's open card that asks what to do with a save that no sandbox took. `runId`: the start that it is about. */
export async function asksAboutLeftSave(db: Pick<Db, "select">, scope: { companyId: string; issueId: string }) {
  const [card] = await db.select({ id: issueRecoveryActions.id, save: sql<CardSave>`${issueRecoveryActions.evidence}->${CARD_SAVE_KEY}`,
    boundTo: issues.executionWorkspaceId, runId: sql<string | null>`coalesce(${issueRecoveryActions.evidence}->>'latestRunId', ${issueRecoveryActions.evidence}->>'runId')`,
  }).from(issueRecoveryActions).innerJoin(issues, eq(issues.id, issueRecoveryActions.sourceIssueId))
    .where(and(eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
      inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`jsonb_typeof(${issueRecoveryActions.evidence}->${CARD_SAVE_KEY}) = 'object'`)).limit(1);
  return card ?? null;
}

/** The agent has answered, so that card has nothing left to ask: with the files it is settled, and without them it only says what is kept.
 * The caller holds the task. */
export async function settleLeavesSaveCard(tx: Db, scope: { companyId: string; issueId: string }, card: NonNullable<Awaited<ReturnType<typeof asksAboutLeftSave>>>) {
  if (card.boundTo === card.save.workspaceId) {
    const { issueRecoveryActionService } = await import("./issue-recovery-actions.js");
    await issueRecoveryActionService(tx).resolveActiveForIssue({ companyId: scope.companyId, sourceIssueId: scope.issueId, actionId: card.id,
      status: "resolved", outcome: "restored", resolutionNote: "A later start put the saved files back, and the agent answered." }, tx);
    return;
  }
  const [saved] = await tx.select({ at: executionWorkspaceSnapshots.createdAt }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, scope.companyId), sql`${executionWorkspaceSnapshots.id}::text = ${card.save.snapshotId}`));
  const [lost] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(leftSave(scope), sql`${activityLog.details}->>'snapshotId' = ${card.save.snapshotId}`,
    sql`${activityLog.details}->>'reason' = ${SAVE_NEVER_OPENS}`)).limit(1);
  if (saved) await tx.update(issueRecoveryActions).set({ nextAction: remoteWorkspaceLeftSaveNextAction(saved.at, !lost), updatedAt: new Date() })
    .where(and(eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.id, card.id)));
}

/** Why `verifyRetryWorkspace` left a save: it is gone or damaged; or it is whole, and no sandbox took it, at the person's second Retry either. */
export const SAVE_NEVER_OPENS = "save_never_opens", SAVE_REFUSED_AGAIN = "save_refused_again";
const leftSave = (scope: { companyId: string; issueId: string }) => and(eq(activityLog.companyId, scope.companyId), eq(activityLog.entityType, "issue"),
  eq(activityLog.entityId, scope.issueId), eq(activityLog.action, "issue.retry_workspace_left"));
/** What the agent hears in its first turn without the task's files, as long as no turn has ended there. */
export async function savedFilesLeftBehind(db: Pick<Db, "select">, input: { companyId: string; issueId: string }): Promise<string | null> {
  const [left] = await db.select({ savedAt: executionWorkspaceSnapshots.createdAt }).from(activityLog)
    .innerJoin(executionWorkspaceSnapshots, and(eq(executionWorkspaceSnapshots.companyId, input.companyId),
      sql`${executionWorkspaceSnapshots.id}::text = ${activityLog.details}->>'snapshotId'`))
    .innerJoin(issues, and(eq(issues.id, input.issueId), eq(issues.companyId, input.companyId), ne(issues.executionWorkspaceId, executionWorkspaceSnapshots.executionWorkspaceId)))
    .where(and(leftSave(input), sql`${activityLog.details}->>'reason' = ${SAVE_REFUSED_AGAIN}`,
      sql`not exists (select 1 from ${heartbeatRuns} ended where ended.company_id = ${input.companyId} and ended.native_issue_id = ${input.issueId}
        and ended.status = 'succeeded' and (ended.id = ${activityLog.runId} or ended.created_at > ${activityLog.createdAt}))`))
    .orderBy(desc(activityLog.createdAt)).limit(1);
  return left ? `Why this conversation is new: no sandbox took the task's saved files, so you work in a new folder without them. The person has been told so. `
    + `The task is the same, but its files are missing here. Nobody deleted them, and the save of ${savedOn(left.savedAt)} is good and is kept. `
    + "If the task needs them, tell the person before you make them anew. The history below is what is left of the conversation before." : null;
}

type Unrecoverable = Parameters<typeof unrecoverableSavedFilesNotice>[0];
type Owed = { sourceRunId: string; workspaceId: string; failure: Unrecoverable };
const OWED_KEY = "lastSaveNotice";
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
      metadata: { version: 1, kind: UNRECOVERED_FILES_NOTICE_KIND, sourceRunId: owed.sourceRunId, successorRunId: input.runId,
        sections: [{ title: "Recovery", rows: [
          { type: "run_link", label: "Stopped run", runId: owed.sourceRunId, title: "Earlier work" },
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
    sql`${issueComments.metadata}->>'kind' = ${UNRECOVERED_FILES_NOTICE_KIND} and ${issueComments.metadata}->>'sourceRunId' = ${from}`)).limit(1);
  return notice ? said : null;
}
