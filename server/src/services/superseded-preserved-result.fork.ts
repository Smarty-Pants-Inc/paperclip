// Fork: a saved answer behind a newer turn is history, not work to replay.
import { and, eq, isNull, ne, or, sql } from "drizzle-orm";
import {
  chatConversations, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueAccessGrants,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, type Db,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { redactNativeResultText } from "../redaction.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { newerResultAttempt } from "./preserved-result-finalization.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { createRunSecretRedactionRegistry } from "./run-secret-redaction.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { RUN_ANSWER_COPIES_DELETED_MARKER, RUN_CONTENT_DELETED_MARKER } from "./tool-access/connections/run-session-reset.js";
import { completedWorkspaceRecoveryCondition, immutableRemoteWorkspaceRecoveryAttachment } from "./workspace-recovery-receipt.js";

type Task = typeof issues.$inferSelect;
type Source = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "issueId" | "nativeIssueId" | "contextSnapshot" | "runnerProfileJson" | "createdAt">;

// Discovery only. A different workspace wait keeps its ordinary resumer.
// The locked admission must still retire an actual saved result.
export async function hasOvertakenResultHold(db: Db, companyId: string, issueId: string, agentId: string) {
  const candidates = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`))))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      sql`${nativeRunFinalizations.resultId} is not null`, eq(nativeRunFinalizations.failureCode, issueRecoveryActions.cause)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.cause} in ('native_workspace_sync_out_unrecoverable','native_workspace_sync_out_retry_exhausted')`,
      sql`${issueRecoveryActions.evidence}->'explicitUserContinuation' is null`,
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete'`));
  for (const row of candidates) if (await newerResultAttempt(db, companyId, issueId, row)) return true;
  return false;
}

// The caller locks the task, action, coordinator and source. This proves
// preservation only. It does not make an old epoch usable for execution.
export async function savedResultRetirementProof(db: Db, issueId: string, run: Source,
  action: { id?: string; evidence: Record<string, unknown> }, newer: { id: string; createdAt: Date }, resultId: string) {
  const { companyId } = run;
  const recovery = readSystemRecovery(action.evidence);
  if (!action.id || recovery?.state !== "complete" || recovery.sourceRunId !== run.id || newer.createdAt <= run.createdAt) return null;
  const [settled] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.id, action.id), isNull(issueRecoveryActions.ownerUserId),
    completedWorkspaceRecoveryCondition(run.id, { copybackOnly: true })));
  if (!settled) return null;
  const saved = await immutableRemoteWorkspaceRecoveryAttachment(db, run);
  if (!saved || !recovery.preservationOperationIds.includes(saved.operationId)) return null;
  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.sourceIssueId, issueId),
    eq(executionWorkspaces.id, saved.workspaceId))).for("share");
  const current = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!current?.snapshotId || current.dirty || current.writerRunId) return null;
  const [snapshot] = await db.select({ generation: executionWorkspaceSnapshots.generation, epoch: executionWorkspaceSnapshots.epoch })
    .from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.companyId, companyId),
      eq(executionWorkspaceSnapshots.executionWorkspaceId, saved.workspaceId), eq(executionWorkspaceSnapshots.id, current.snapshotId),
      eq(executionWorkspaceSnapshots.status, "committed"))).for("share");
  if (!snapshot || snapshot.epoch > current.epoch || (current.snapshotId !== saved.snapshotId && snapshot.generation <= saved.generation)) return null;
  return { runId: run.id, resultId, newerRunId: newer.id, actionId: action.id, saved, committedSnapshotId: current.snapshotId,
    committedGeneration: snapshot.generation, epoch: current.epoch };
}
export type SavedResultRetirement = NonNullable<Awaited<ReturnType<typeof savedResultRetirementProof>>>;

// Never turn an old answer into a reply to a new message. Only the notice's
// body enters turn history; the private answer, when allowed, is a UI detail.
async function earlierAnswer(db: Db, task: Task, actorId: string, proof: SavedResultRetirement) {
  const { companyId, id: issueId } = task;
  const [row] = await db.select({ run: heartbeatRuns, accepted: nativeRunResults }).from(heartbeatRuns)
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId),
      eq(nativeRunResults.runId, heartbeatRuns.id), eq(nativeRunResults.id, proof.resultId), eq(nativeRunResults.schemaStatus, "accepted")))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, proof.runId)));
  if (!row) return;
  const { run, accepted } = row;
  if (run.contextSnapshot?.skipIssueComment === true || run.resultJson?.[RUN_CONTENT_DELETED_MARKER]
    || run.resultJson?.[RUN_ANSWER_COPIES_DELETED_MARKER] || accepted.resultJson[RUN_CONTENT_DELETED_MARKER]
    || run.errorCode === "native_run_secret_protection_failed") return;
  const key = `earlier-result:${accepted.id}`;
  // Include tombstones: deleting a reply is not an invitation to post it again.
  const [posted] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
    or(eq(issueComments.createdByRunId, run.id), eq(issueComments.clientRequestId, key)))).limit(1);
  if (posted) return;
  const result = accepted.resultJson.result as { summary?: unknown } | undefined;
  if (typeof result?.summary !== "string" || !result.summary.trim()) return;
  let text: string | undefined;
  if (task.scope === "chat" && task.visibility === "private" && task.privacyRootIssueId === task.id && !task.privacyParentIssueId
      && !task.channelId && !task.projectId && task.conversationAgentId === run.agentId && task.conversationUserId === actorId
      && run.responsibleUserId === actorId && task.responsibleUserId === actorId
      && task.conversationSessionGeneration === run.contextSnapshot?.conversationSessionGeneration) {
    const [external] = await db.select({ id: chatConversations.id }).from(chatConversations).where(and(
      eq(chatConversations.companyId, companyId), eq(chatConversations.issueId, issueId))).limit(1);
    const [shared] = await db.select({ id: issueAccessGrants.id }).from(issueAccessGrants).where(and(
      eq(issueAccessGrants.issueId, issueId), isNull(issueAccessGrants.revokedAt), or(
        and(eq(issueAccessGrants.subjectType, "user"), ne(issueAccessGrants.subjectId, actorId)),
        and(eq(issueAccessGrants.subjectType, "agent"), ne(issueAccessGrants.subjectId, run.agentId))))).limit(1);
    if (!external && !shared) {
      const { acceptedResponseDigestMatches } = await import("./native-runtime/native-run-finalizer.js");
      if (await acceptedResponseDigestMatches(db, run, accepted)) {
        const mask = await createRunSecretRedactionRegistry(db).registeredValuesRedactorForRun(companyId, run.id);
        text = redactNativeResultText(mask(result.summary));
      }
    }
  }
  await insertIssueComment(db, { companyId, issueId, authorType: "system", noSync: true, clientRequestId: key,
    body: "An earlier answer was not shown because its files could not be saved at the time. The files have since been saved. This is not a reply to your latest message.",
    presentation: { ...systemNoticePresentation({ tone: "info", title: "An earlier answer was not shown" }), detailsDefaultOpen: true },
    metadata: { version: 1, sections: [{ title: "Earlier answer", rows: [
      { type: "run_link", runId: run.id, title: "Earlier run" }, ...(text ? [{ type: "text" as const, text }] : []),
    ] }] } });
}

// Only after all normal admission (including every other hold and Stop) passed.
export async function retireSavedResult(db: Db, task: Task, actorId: string, proof: SavedResultRetirement) {
  const { NATIVE_FINALIZATION_SUPERSEDED } = await import("./native-runtime/native-run-finalizer.js");
  const [retired] = await db.update(nativeRunFinalizations).set({ failureCode: NATIVE_FINALIZATION_SUPERSEDED,
    nextAttemptAt: null, updatedAt: new Date(), failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb)
      || jsonb_build_object('savedResultSuperseded', ${JSON.stringify(proof)}::jsonb)` })
    .where(and(eq(nativeRunFinalizations.companyId, task.companyId), eq(nativeRunFinalizations.issueId, task.id),
      eq(nativeRunFinalizations.runId, proof.runId), eq(nativeRunFinalizations.resultId, proof.resultId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.leaseOwner),
      sql`${nativeRunFinalizations.failureCode} is distinct from ${NATIVE_FINALIZATION_SUPERSEDED}`))
    .returning({ id: nativeRunFinalizations.runId });
  if (retired) await earlierAnswer(db, task, actorId, proof);
}
