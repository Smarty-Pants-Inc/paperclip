// Fork: a saved answer behind a newer turn is history, not work to replay.
import { and, asc, eq, isNull, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, type Db,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { DEFERRED_WAKE_CONTEXT_KEY } from "../lib/queued-comment-context.js";
import { readObject } from "../lib/objects.js";
import { PersistedExecutionWaitRefusal } from "./deferred-execution-wait.js";
import type { createHeartbeatQueue } from "./heartbeat/queue.js";
import type { WakeupOptions } from "./heartbeat/run-preparation.js";
import { readQueuedInteractionResponse } from "./queued-interaction-response.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { newerResultAttempt } from "./preserved-result-finalization.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { heldPersonDecision, savedReceiptCurrent } from "./saved-receipt-authority.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { RUN_ANSWER_COPIES_DELETED_MARKER, RUN_CONTENT_DELETED_MARKER } from "./tool-access/connections/run-session-reset.js";
import { completedWorkspaceRecoveryCondition, immutableRemoteWorkspaceRecoveryAttachment } from "./workspace-recovery-receipt.js";

type Task = typeof issues.$inferSelect;
type Source = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "issueId" | "nativeIssueId" | "contextSnapshot" | "runnerProfileJson" | "createdAt">;

// Discovery only. A different workspace wait keeps its ordinary resumer.
// The locked admission must still retire an actual saved result.
async function hasOvertakenResultHold(db: Db, companyId: string, issueId: string, agentId: string) {
  const [oldest] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`))))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      sql`${nativeRunFinalizations.resultId} is not null`, eq(nativeRunFinalizations.failureCode, issueRecoveryActions.cause)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.cause} in ('native_workspace_sync_out_unrecoverable','native_workspace_sync_out_retry_exhausted')`,
      sql`${issueRecoveryActions.evidence}->'explicitUserContinuation' is null`,
      sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete'`))
    .orderBy(asc(heartbeatRuns.createdAt)).limit(1);
  return Boolean(oldest && await newerResultAttempt(db, companyId, issueId, oldest));
}

type Wake = typeof agentWakeupRequests.$inferSelect;
function waitingAnswer(wake: Wake) {
  const wait = readObject(wake.payload?.executionWait);
  return wake.payload?.mutation === "interaction" && wake.payload.interactionStatus === "answered"
    && wake.idempotencyKey === `question-response:${wake.payload.interactionId}`
    && (wait?.reason === "finalizing_saved_result" || wait?.reason === "workspace_repair_required");
}

// Answers have no comment id. Both deferred delivery and Retry use the
// oldest person's receipt. A later Retry by the same person is retired by
// ordinary admission; never combine the input or authority of two people.
export async function resumeEarlierSavedAnswer(db: Db, issueId: string, trigger: Wake,
  enqueueWakeup: ReturnType<typeof createHeartbeatQueue>["enqueueWakeup"]) {
  if (trigger.requestedByActorType !== "user" || !trigger.requestedByActorId ||
      (trigger.reason !== "task_retry" && !waitingAnswer(trigger))) return false;
  const { wakeDispatchOrder } = await import("../modules/wake-queue/index.js");
  const { companyId, agentId } = trigger;
  const [first] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`))
    .orderBy(...wakeDispatchOrder).limit(1);
  if (!first || !waitingAnswer(first) || first.requestedByActorId !== trigger.requestedByActorId || first.payload?.queuedCommentInterrupt
      || (trigger.reason !== "task_retry" && trigger.id !== first.id) || !await hasOvertakenResultHold(db, companyId, issueId, agentId)) return false;
  const answer = await readQueuedInteractionResponse(db, companyId, issueId, first.payload);
  if (answer?.source.interactionKind !== "ask_user_questions" || answer.toolActionOutcome || answer.comment.authorUserId !== first.requestedByActorId) return false;
  await enqueueWakeup(agentId, {
    source: first.source as WakeupOptions["source"], triggerDetail: first.triggerDetail as WakeupOptions["triggerDetail"],
    reason: "issue_commented", payload: first.payload ?? undefined, contextSnapshot: readObject(first.payload?.[DEFERRED_WAKE_CONTEXT_KEY]) ?? {},
    requestedByActorType: "user", requestedByActorId: first.requestedByActorId, queuedCommentRequestId: first.id,
    idempotencyKey: first.idempotencyKey ?? undefined, allowRunCoalescing: false,
  }, first.id, first.payload?.interactionOrigin).catch(err => {
    if (!(err instanceof PersistedExecutionWaitRefusal)) throw err;
  });
  // A refused answer is still queued. It cannot consume a person's Retry:
  // that click may have a fresh-workspace strategy the answer did not.
  const [after] = await db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.id, first.id)));
  return Boolean(after?.runId && after.status !== "deferred_issue_execution");
}

// Only called under the admission lock, after binding the actual primary
// receipt. A stale claim can now hand it back via the resolved recovery.
export async function bindSavedAnswer(db: Db, task: Parameters<typeof heldPersonDecision>[1] | null,
  run: Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "id" | "agentId" | "wakeupRequestId">,
  recoveryActionId: string, lifted: boolean) {
  const { companyId, id, agentId, wakeupRequestId } = run;
  const wait = { reason: "execution_recovery", recoveryActionId,
    message: "The task changed before the turn could start. Your answer is saved." };
  if (!task || !wakeupRequestId) throw new Error("Missing saved answer binding");
  const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, agentId), eq(agentWakeupRequests.runId, id), eq(agentWakeupRequests.id, wakeupRequestId)));
  const saved = wake && await heldPersonDecision(db, task, { ...wake, payload: { ...wake.payload, executionWait: wait } });
  if (saved?.kind !== "answer" || !await savedReceiptCurrent(db, task, agentId, saved, id))
    throw new PersistedExecutionWaitRefusal(wait.message);
  if (lifted) saved.liftedForAnswer = true;
  const [bound] = await db.update(heartbeatRuns).set({
    contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot}, '{savedPersonDecision}', ${JSON.stringify(saved)}::jsonb)`,
  }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, id),
    eq(heartbeatRuns.wakeupRequestId, wakeupRequestId), eq(heartbeatRuns.status, "queued")))
    .returning({ context: heartbeatRuns.contextSnapshot });
  if (!bound?.context) throw new Error("Missing queued answer");
  return bound.context;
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
  if (!current?.snapshotId) return null;
  // An exhausted later writer may still own a dirty epoch. The earlier
  // snapshot proves only the earlier save; require separate isolation of
  // that exact later writer before admission can use this proof.
  const isolateWriter = current.dirty && current.writerRunId === newer.id;
  if ((current.dirty || current.writerRunId) && !isolateWriter) return null;
  const [snapshot] = await db.select({ generation: executionWorkspaceSnapshots.generation, epoch: executionWorkspaceSnapshots.epoch })
    .from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.companyId, companyId),
      eq(executionWorkspaceSnapshots.executionWorkspaceId, saved.workspaceId), eq(executionWorkspaceSnapshots.id, current.snapshotId),
      eq(executionWorkspaceSnapshots.status, "committed"))).for("share");
  if (!snapshot || snapshot.epoch > current.epoch || (current.snapshotId !== saved.snapshotId && snapshot.generation <= saved.generation)) return null;
  return { runId: run.id, resultId, newerRunId: newer.id, actionId: action.id, saved, committedSnapshotId: current.snapshotId,
    committedGeneration: snapshot.generation, epoch: current.epoch, ...(isolateWriter ? { isolatedWriterId: newer.id } : {}) };
}
export type SavedResultRetirement = NonNullable<Awaited<ReturnType<typeof savedResultRetirementProof>>>;

// Link to the original run. A private chat can be shared later, so even
// its notice metadata must not contain another copy of the answer.
async function earlierAnswer(db: Db, task: Task, proof: SavedResultRetirement) {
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
  await insertIssueComment(db, { companyId, issueId, authorType: "system", noSync: true, clientRequestId: key,
    body: "An earlier answer was not shown because its files could not be saved at the time. The files have since been saved. This is not a reply to your latest message.",
    presentation: { ...systemNoticePresentation({ tone: "info", title: "An earlier answer was not shown" }), detailsDefaultOpen: true },
    metadata: { version: 1, sections: [{ title: "Earlier answer", rows: [
      { type: "run_link", runId: run.id, title: "Earlier run" },
    ] }] } });
}

// Only after all normal admission (including every other hold and Stop) passed.
export async function retireSavedResult(db: Db, task: Task, proof: SavedResultRetirement) {
  const { NATIVE_FINALIZATION_SUPERSEDED } = await import("./native-runtime/native-run-finalizer.js");
  const [retired] = await db.update(nativeRunFinalizations).set({ failureCode: NATIVE_FINALIZATION_SUPERSEDED,
    nextAttemptAt: null, updatedAt: new Date(), failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb)
      || jsonb_build_object('savedResultSuperseded', ${JSON.stringify(proof)}::jsonb)` })
    .where(and(eq(nativeRunFinalizations.companyId, task.companyId), eq(nativeRunFinalizations.issueId, task.id),
      eq(nativeRunFinalizations.runId, proof.runId), eq(nativeRunFinalizations.resultId, proof.resultId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.leaseOwner),
      sql`${nativeRunFinalizations.failureCode} is distinct from ${NATIVE_FINALIZATION_SUPERSEDED}`))
    .returning({ id: nativeRunFinalizations.runId });
  if (retired) await earlierAnswer(db, task, proof);
}
