import { and, asc, desc, eq, gt, inArray, isNotNull, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { isPreDispatchResourceWait } from "./pre-dispatch-execution-evidence.js";
import { readTaskRetryIntent } from "./task-retry.js";
import { isPersonOwnWake } from "./person-own-wake.js";
import { NativeTurnPromptExceedsCommandBoundError, nativeInputRevision } from "./native-runtime/native-turn-budget.js";
import { queuedCommentIdsFromWakePayload } from "./issue-queued-comment-queue.js";
import { deriveCommentId } from "../modules/run-dispatch/domain/wake-context.js";

type Scope = { companyId: string; issueId: string };
const object = (value: unknown): Record<string, unknown> => value !== null && typeof value === "object" && !Array.isArray(value)
  ? value as Record<string, unknown> : {};
export function isNativeInputSizeRefusal(code: string | null | undefined): boolean {
  return code === "native_turn_prompt_exceeds_command_bound" || code === "command_payload_too_large";
}
async function currentInputRevision(db: Db, scope: Scope) {
  const [issue] = await db.select({ title: issues.title, description: issues.description }).from(issues)
    .where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId)));
  if (!issue) return null;
  const messages = await db.select({ id: issueComments.id, authorType: issueComments.authorType,
    authorUserId: issueComments.authorUserId, createdByRunId: issueComments.createdByRunId,
    updatedAt: issueComments.updatedAt, deletedAt: issueComments.deletedAt }).from(issueComments)
    .where(and(eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId)))
    .orderBy(asc(issueComments.id));
  return nativeInputRevision(issue, messages.map(message => ({ ...message,
    authorType: message.authorType ?? (message.authorUserId ? "user" : "system"),
    updatedAt: message.updatedAt.toISOString(), deleted: message.deletedAt !== null })));
}
/** Persist the attempted revisions, never a person's later repair. Late command
 * guards use the revision carried by the run before consulting current input. */
export async function nativeInputRefusalEvidence(db: Db, run: { companyId: string; issueId?: string | null;
  nativeIssueId?: string | null; contextSnapshot: unknown }, error: unknown, code: string) {
  if (!isNativeInputSizeRefusal(code)) return {};
  const issueId = run.nativeIssueId ?? run.issueId ?? object(run.contextSnapshot).issueId;
  const carriedRevision = object(run.contextSnapshot).nativeInputRevision;
  const revision = error instanceof NativeTurnPromptExceedsCommandBoundError && error.inputRevision
    ? error.inputRevision : carriedRevision ?? (typeof issueId === "string" ? await currentInputRevision(db, { companyId: run.companyId, issueId }) : null);
  return revision ? { nativeTurnPromptRefusalInput: revision } : {};
}
// Preserve native/legacy/context precedence and the existing task indexes.
const taskRuns = (scope: Scope) => and(eq(heartbeatRuns.companyId, scope.companyId),
  or(eq(heartbeatRuns.nativeIssueId, scope.issueId),
    and(isNull(heartbeatRuns.nativeIssueId), eq(heartbeatRuns.issueId, scope.issueId)),
    and(isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${scope.issueId}`)));
async function latestSizeRefusal(db: Db, scope: Scope) {
  const [run] = await db.select({ id: heartbeatRuns.id, createdAt: heartbeatRuns.createdAt,
    refusedAt: sql<Date>`coalesce(${heartbeatRuns.finishedAt}, ${heartbeatRuns.createdAt})`.mapWith(heartbeatRuns.createdAt) })
    .from(heartbeatRuns).where(and(taskRuns(scope), eq(heartbeatRuns.status, "failed"),
      inArray(heartbeatRuns.errorCode, ["native_turn_prompt_exceeds_command_bound", "command_payload_too_large"])))
    .orderBy(sql`coalesce(${heartbeatRuns.finishedAt}, ${heartbeatRuns.createdAt}) desc`, desc(heartbeatRuns.id)).limit(1);
  return run;
}
/** Batched candidate read only; acceptance still belongs to the exact hold. */
export async function nativeInputSizeRefusalTaskIds(db: Db, companyId: string, issueIds: string[]): Promise<Set<string>> {
  if (!issueIds.length) return new Set();
  const key = sql<string>`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
    ${heartbeatRuns.contextSnapshot}->>'issueId')`;
  const rows = await db.selectDistinct({ issueId: key }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "failed"), inArray(key, issueIds),
    inArray(heartbeatRuns.errorCode, ["native_turn_prompt_exceeds_command_bound", "command_payload_too_large"])));
  return new Set(rows.map(row => row.issueId));
}
/** Compatibility name: both existing askers now ask the same lifecycle question. */
export const latestTaskRunIsNativeInputSizeRefusal = hasUnchangedNativeInputRefusal;
/** A comment changes input, not the stop. Witnessed task work or a succeeded,
 * committed answer clears it; a pre-turn failure cannot erase it. */
export async function hasUnchangedNativeInputRefusal(db: Db, scope: Scope): Promise<boolean> {
  const refusal = await latestSizeRefusal(db, scope);
  if (!refusal) return false;
  // Older producers did not persist the current turn witness. A committed
  // answer is stronger evidence; success without a result is not enough.
  const [answered] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
      eq(nativeRunFinalizations.issueId, scope.issueId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(taskRuns(scope), gt(heartbeatRuns.createdAt, refusal.createdAt),
      gt(heartbeatRuns.finishedAt, refusal.refusedAt), eq(heartbeatRuns.status, "succeeded"),
      or(and(eq(heartbeatRuns.runtimeMode, "native"), eq(nativeRunFinalizations.phase, "committed"),
        isNotNull(nativeRunFinalizations.resultId)),
      and(eq(heartbeatRuns.runtimeMode, "legacy"), isNotNull(heartbeatRuns.resultJson))))).limit(1);
  if (answered) return false;
  const rows = await db.select({ event: heartbeatRunEvents, runId: heartbeatRuns.id,
    sessionId: heartbeatRuns.nativeSessionId, sourceId: heartbeatRuns.runnerInstanceId, cursors: heartbeatRuns.nativeSourceCursors,
    context: heartbeatRuns.contextSnapshot, profile: heartbeatRuns.runnerProfileJson })
    .from(heartbeatRunEvents).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, heartbeatRunEvents.runId),
      eq(heartbeatRuns.companyId, heartbeatRunEvents.companyId))).where(and(taskRuns(scope),
      gt(heartbeatRuns.createdAt, refusal.createdAt),
      inArray(heartbeatRunEvents.eventType, ["turn.submitted", "turn.accepted", "turn.started"])))
    .orderBy(asc(heartbeatRunEvents.runId), asc(heartbeatRunEvents.seq));
  const submissions = new Map<string, { turnId: unknown; task: boolean }>();
  for (const row of rows) {
    const event = object(object(row.event.payload).prpEvent), payload = object(event.payload);
    if (!row.sourceId || !row.sessionId || event.runId !== row.runId || event.normalizedSessionId !== row.sessionId ||
        event.sourceKind !== "runner" || event.sourceInstanceId !== row.sourceId || row.event.sourceInstanceId !== row.sourceId ||
        !row.event.sourceSeq || Number(row.cursors?.[row.sourceId] ?? 0) < row.event.sourceSeq) continue;
    const key = `${row.runId}:${row.sourceId}`;
    if (row.event.eventType === "turn.submitted") {
      let envelope: Record<string, unknown> = {};
      try { envelope = object(JSON.parse(String(payload.text))); } catch { /* Unknown input never clears a stop. */ }
      const prompt = object(envelope.task).prompt;
      const task = (typeof prompt === "string" && /^paperclip\.native-model-envelope\.v[123]$/.test(String(envelope.schema)) &&
        !prompt.startsWith("Paperclip semantic-result recovery for a prior completed provider turn.")) ||
        (envelope.schema === "paperclip.native-continuation.v1" && typeof envelope.events === "string");
      submissions.set(key, { turnId: event.turnId, task });
      continue;
    }
    const submitted = submissions.get(key), context = object(row.context);
    const checkpoint = object(object(row.profile).sessionCheckpoint);
    if (!submitted?.task || typeof event.turnId !== "string" || !event.turnId ||
        (submitted.turnId != null && submitted.turnId !== event.turnId) ||
        context.contextCompactionRequestId || context.runnerGoalControl ||
        checkpoint.dispositionOnlyRecoveryTurnId === event.turnId) continue;
    // Use the source time, not replay/persistence time; older accepted work
    // cannot clear a later refusal even if it is projected after the refusal.
    if (Date.parse(String(event.emittedAt)) > refusal.refusedAt.getTime()) return false;
  }
  return true;
}
/** The queue bypass belongs only to a NEW person's own act, never to delivery
 * time of saved input, system-rewritten receipts, or an agent's comment. */
export async function nativeInputRefusalAllowsPersonWake(db: Db, scope: Scope, input: {
  actorType?: string | null; actorId?: string | null; commentId?: string | null; retryRequestId?: string | null;
  idempotencyKey?: string | null; payload: unknown;
}): Promise<boolean> {
  if (!input.actorId || !isPersonOwnWake({ id: "", companyId: scope.companyId,
    requestedByActorType: input.actorType ?? null, idempotencyKey: input.idempotencyKey ?? null, payload: input.payload })) {
    // A system retry may carry the SAME unused admission, never a new act.
    // Re-read its pre-dispatch ancestry and original user receipt; inherited
    // comment text/actor labels alone are not authorization.
    if (input.actorType !== "system") return false;
    const context = object(object(input.payload)._paperclipWakeContext);
    let parentId: unknown = context.retryOfRunId ?? object(input.payload).retryOfRunId;
    const seen = new Set<string>();
    while (typeof parentId === "string" && isUuidLike(parentId) && !seen.has(parentId)) {
      seen.add(parentId);
      const [parent] = await db.select().from(heartbeatRuns).where(and(taskRuns(scope), eq(heartbeatRuns.id, parentId)));
      if (!parent || !isPreDispatchResourceWait(parent)) return false;
      const [wake] = parent.wakeupRequestId ? await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.id, parent.wakeupRequestId))) : [];
      if (wake && isPersonOwnWake(wake)) {
        const sourceId = deriveCommentId(object(object(wake.payload)._paperclipWakeContext), object(wake.payload));
        const ids = [...new Set([...queuedCommentIdsFromWakePayload(wake.payload), ...(sourceId ? [sourceId] : [])])];
        for (const commentId of ids.length ? ids : [null]) {
          if (await nativeInputRefusalAllowsPersonWake(db, scope, { actorType: wake.requestedByActorType,
            actorId: wake.requestedByActorId, commentId, retryRequestId: readTaskRetryIntent(wake.payload) ? wake.id : null,
            idempotencyKey: wake.idempotencyKey, payload: wake.payload })) return true;
        }
        return false;
      }
      parentId = parent.retryOfRunId ?? object(parent.contextSnapshot).retryOfRunId;
    }
    return false;
  }
  const refusal = await latestSizeRefusal(db, scope);
  if (!refusal) return true;
  // Called under the task's existing admission/promotion lock: all messages
  // already waiting when the last attempt was admitted share that attempt.
  const attempts = await db.select().from(heartbeatRuns).where(and(taskRuns(scope),
    gt(heartbeatRuns.createdAt, refusal.createdAt))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
  const attempt = attempts.find(run => !isPreDispatchResourceWait(run));
  const after = Math.max(refusal.refusedAt.getTime(), attempt?.createdAt.getTime() ?? 0);
  if (input.retryRequestId) {
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, scope.companyId),
      eq(agentWakeupRequests.id, input.retryRequestId), eq(agentWakeupRequests.requestedByActorId, input.actorId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`));
    return !!wake && isPersonOwnWake(wake) && !!readTaskRetryIntent(wake.payload) &&
      wake.createdAt.getTime() > after;
  }
  if (!input.commentId) return false;
  const [comment] = await db.select({ createdAt: issueComments.createdAt }).from(issueComments).where(and(
    eq(issueComments.companyId, scope.companyId), eq(issueComments.issueId, scope.issueId), eq(issueComments.id, input.commentId),
    eq(issueComments.authorUserId, input.actorId), isNull(issueComments.authorAgentId)));
  return !!comment && comment.createdAt.getTime() > after;
}
/** Promotion already owns the task lock. Read the original receipt before its
 * reason/status is rewritten; delivery never manufactures a new person's act. */
export async function nativeInputRefusalHoldsDeferredWake(db: Db, companyId: string, wakeId: string): Promise<boolean> {
  const [wake] = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wakeId)));
  const issueId = object(wake?.payload).issueId;
  if (!wake || typeof issueId !== "string" || !await hasUnchangedNativeInputRefusal(db, { companyId, issueId })) return false;
  const sourceCommentId = deriveCommentId(object(object(wake.payload)._paperclipWakeContext), object(wake.payload));
  const commentIds = [...new Set([...queuedCommentIdsFromWakePayload(wake.payload), ...(sourceCommentId ? [sourceCommentId] : [])])];
  const retryRequestId = readTaskRetryIntent(wake.payload) ? wake.id : undefined;
  for (const commentId of commentIds.length ? commentIds : [null]) {
    if (await nativeInputRefusalAllowsPersonWake(db, { companyId, issueId }, {
      actorType: wake.requestedByActorType ?? undefined, actorId: wake.requestedByActorId ?? undefined,
      commentId, retryRequestId, idempotencyKey: wake.idempotencyKey ?? undefined, payload: wake.payload,
    })) return false;
  }
  return true;
}
export async function saveNativeInputRefusalWake(db: Db, wake: typeof agentWakeupRequests.$inferInsert,
  existingRequestId?: string) {
  if (!existingRequestId) await db.insert(agentWakeupRequests).values({ ...wake, status: "deferred_issue_execution",
    payload: { ...object(wake.payload), nativeInputRefusalHold: true } }).onConflictDoNothing();
  return { kind: "deferred" as const };
}
