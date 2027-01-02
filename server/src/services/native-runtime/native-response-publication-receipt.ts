import { and, eq, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, type Db } from "@paperclipai/db";
import { logActivity, type ActivityPublication } from "../activity-log.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";

/**
 * Durable, bounded publication of an accepted native task reply.
 *
 * The status decision for an accepted result commits independently of the
 * final reply comment. When publication is refused or fails, the attempt is
 * recorded on the run and retried with backoff. Exhausted retries leave a
 * named failure with an owner on the run and the task instead of a silent
 * done. The comment write itself stays idempotent through the presentation
 * decision's `commentId`, so retries never double-post.
 */
export const NATIVE_RESPONSE_PUBLICATION_SCHEMA = "paperclip.native_response_publication.v1";
export const NATIVE_RESPONSE_PUBLICATION_FAILED = "native_response_publication_failed";
export const NATIVE_RESPONSE_PUBLICATION_MAX_ATTEMPTS = 6;
const BASE_DELAY_MS = 30_000;
const MAX_DELAY_MS = 300_000;

export type NativeResponsePublicationReason = "publication_refused" | "publication_error";

type Receipt = {
  schema: typeof NATIVE_RESPONSE_PUBLICATION_SCHEMA;
  state: "retrying" | "failed" | "resolved";
  attempts: number;
  firstAttemptAt: string;
  lastAttemptAt: string;
  lastReason: NativeResponsePublicationReason;
  lastError?: string | null;
  nextAttemptAt?: string | null;
  reasonCode?: string;
  owner?: { kind: "agent"; agentId: string };
  failedAt?: string;
  resolvedAt?: string;
};

export function nativeResponsePublicationDelayMs(attempts: number) {
  return Math.min(MAX_DELAY_MS, BASE_DELAY_MS * 2 ** Math.max(0, attempts - 1));
}

function readReceipt(resultJson: unknown): Receipt | null {
  if (!resultJson || typeof resultJson !== "object") return null;
  const receipt = (resultJson as Record<string, unknown>).responsePublication;
  return receipt && typeof receipt === "object" ? receipt as Receipt : null;
}

function errorText(error: unknown) {
  if (!error) return null;
  const text = error instanceof Error ? error.message : String(error);
  return text.slice(0, 500);
}

/** Fork: after a day an answer isn't posted any more, because it would read as said today. */
export const LATE_ANSWER_WINDOW_MS = 24 * 60 * 60_000;
export const ANSWER_TOO_OLD = "answer_too_old";
/** Fork: every way that posts an answer newly asks this, with the time at which it was written: the accepted result's. The run's end doesn't
 * tell it, because a rescue of the turn's files sets a new one. */
export const tooOldToPost = (writtenAt: Date) => writtenAt.getTime() < Date.now() - LATE_ANSWER_WINDOW_MS;

/** Fork: the run keeps why its answer was not posted, once, and every later pass leaves it alone. The page goes on showing the run as before.
 * The caller holds the run's lock. */
export async function recordAnswerNotPosted(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "resultJson">, reasonCode: string) {
  const previous = readReceipt(run.resultJson);
  if (previous?.state === "failed") return;
  const now = new Date().toISOString();
  const [updated] = await patchReceipt(tx, run.id, { schema: NATIVE_RESPONSE_PUBLICATION_SCHEMA, state: "failed", attempts: previous?.attempts ?? 0,
    firstAttemptAt: previous?.firstAttemptAt ?? now, lastAttemptAt: now, lastReason: "publication_refused", lastError: null, nextAttemptAt: null, reasonCode, failedAt: now });
  if (updated) await appendHeartbeatRunEvent(tx, { companyId: run.companyId, runId: run.id, agentId: run.agentId, eventType: "lifecycle",
    stream: "system", level: "warn", message: "The run's answer was not posted", payload: { reason: reasonCode } });
}

function patchReceipt(tx: Db, runId: string, receipt: Receipt) {
  // Never overwrite a materialized reply's run record with retry bookkeeping.
  return tx.update(heartbeatRuns).set({
    resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || jsonb_build_object('responsePublication', ${JSON.stringify(receipt)}::jsonb)`,
    updatedAt: new Date(),
  }).where(and(eq(heartbeatRuns.id, runId),
    sql`jsonb_typeof(${heartbeatRuns.resultJson} #> '{presentationDecision,commentId}') is distinct from 'string'`))
    .returning({ id: heartbeatRuns.id });
}

/** Record one unsuccessful attempt. Returns the next due time, or null once
 * the bounded retry is exhausted and the failure has been recorded. */
export async function recordNativeResponsePublicationAttempt(db: Db, input: {
  companyId: string; issueId: string; runId: string;
  reason: NativeResponsePublicationReason; error?: unknown;
}): Promise<{ state: "retrying"; nextAttemptAt: number } | { state: "failed" } | null> {
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [run] = await tx.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId, resultJson: heartbeatRuns.resultJson })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId)))
      .for("update");
    if (!run) return null;
    const previous = readReceipt(run.resultJson);
    if (previous?.state === "failed") return { state: "failed" as const };
    const now = new Date();
    // Another worker already counted this due attempt and saved the next
    // deadline. Keep its schedule instead of counting the attempt twice.
    const scheduled = previous?.state === "retrying" && previous.nextAttemptAt ? Date.parse(previous.nextAttemptAt) : NaN;
    if (Number.isFinite(scheduled) && scheduled > now.getTime()) return { state: "retrying" as const, nextAttemptAt: scheduled };
    const attempts = (previous?.state === "retrying" ? previous.attempts : 0) + 1;
    const base = {
      schema: NATIVE_RESPONSE_PUBLICATION_SCHEMA as typeof NATIVE_RESPONSE_PUBLICATION_SCHEMA,
      attempts,
      firstAttemptAt: previous?.state === "retrying" ? previous.firstAttemptAt : now.toISOString(),
      lastAttemptAt: now.toISOString(),
      lastReason: input.reason,
      lastError: errorText(input.error),
    };
    if (attempts < NATIVE_RESPONSE_PUBLICATION_MAX_ATTEMPTS) {
      const nextAttemptAt = new Date(now.getTime() + nativeResponsePublicationDelayMs(attempts));
      const [updated] = await patchReceipt(tx, run.id, { ...base, state: "retrying", nextAttemptAt: nextAttemptAt.toISOString() });
      if (!updated) return null;
      await appendHeartbeatRunEvent(tx, {
        companyId: input.companyId, runId: run.id, agentId: run.agentId,
        eventType: "run.response_publication.retrying", stream: "system", level: "warn",
        message: `Final reply publication ${input.reason === "publication_error" ? "failed" : "was refused"}; retry ${attempts + 1} of ${NATIVE_RESPONSE_PUBLICATION_MAX_ATTEMPTS} is scheduled`,
        payload: { attempts, reason: input.reason, nextAttemptAt: nextAttemptAt.toISOString() },
      });
      return { state: "retrying" as const, nextAttemptAt: nextAttemptAt.getTime() };
    }
    const owner = { kind: "agent" as const, agentId: run.agentId };
    const [updated] = await patchReceipt(tx, run.id, { ...base, state: "failed", nextAttemptAt: null,
      reasonCode: NATIVE_RESPONSE_PUBLICATION_FAILED, owner, failedAt: now.toISOString() });
    if (!updated) return null;
    await appendHeartbeatRunEvent(tx, {
      companyId: input.companyId, runId: run.id, agentId: run.agentId,
      eventType: "run.response_publication.failed", stream: "system", level: "error",
      message: `The accepted final reply could not be published to the task after ${attempts} attempts`,
      payload: { reasonCode: NATIVE_RESPONSE_PUBLICATION_FAILED, attempts, lastReason: input.reason, owner },
    });
    await logActivity(tx, {
      companyId: input.companyId, actorType: "system", actorId: "native-response-publication",
      action: "issue.response_publication_failed", entityType: "issue", entityId: input.issueId,
      agentId: run.agentId, runId: run.id,
      details: { runId: run.id, reasonCode: NATIVE_RESPONSE_PUBLICATION_FAILED, attempts, lastReason: input.reason,
        lastError: base.lastError, owner },
    });
    return { state: "failed" as const };
  });
}

/** Announce the saved reply so the page rereads its end time. Reannounce a note only as a final message.
 * Recovery queues publication until commit: a preview cut through an emoji would roll back the reply. */
export async function announceRunReply(db: Db, run: { id: string; companyId: string; agentId: string },
  issue: { id: string; identifier?: string | null; title?: string | null }, comment: { id: string; body: string; snippetOverride?: string },
  authorizationReason: string | null | undefined, presentationSource: string, recoveryQueue?: ActivityPublication[]) {
  const [announced] = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, run.companyId), eq(activityLog.runId, run.id), eq(activityLog.action, "issue.comment_added"),
    sql`${activityLog.details} ->> 'commentId' = ${comment.id} and (${activityLog.details} ->> 'source' = 'run_presentation_resolver' or ${presentationSource !== "final_agent_message"})`)).limit(1);
  if (announced) return;
  await logActivity(db, {
    companyId: run.companyId, actorType: "agent", actorId: run.agentId, agentId: run.agentId, runId: run.id,
    issueId: issue.id, action: "issue.comment_added", entityType: "issue", entityId: issue.id,
    details: { commentId: comment.id, authorizationReason, source: "run_presentation_resolver", presentationSource,
      ...(recoveryQueue ? {} : { bodySnippet: comment.snippetOverride ?? comment.body.slice(0, 120),
        identifier: issue.identifier ?? null, issueTitle: issue.title ?? null }) },
  }, recoveryQueue);
}

/** JSON object to merge into `result_json` in the same write that records a
 * published reply's `commentId`. It settles an open retry receipt atomically
 * with publication, and is empty when no retry is open. */
export function settledResponsePublicationSql() {
  return sql`(case when ${heartbeatRuns.resultJson} #>> '{responsePublication,state}' = 'retrying'
    then jsonb_build_object('responsePublication', ((${heartbeatRuns.resultJson} -> 'responsePublication') - 'nextAttemptAt')
      || jsonb_build_object('state', 'resolved', 'resolvedAt', ${new Date().toISOString()}::text))
    else '{}'::jsonb end)`;
}
