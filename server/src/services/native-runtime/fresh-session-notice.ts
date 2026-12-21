import { and, eq, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { issueCommentMetadataSchema, type IssueCommentMetadata } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { persistActivity, type ActivityPublication } from "../activity-log.js";
import { keyValueRow, runLinkRow } from "../recovery/notice-format.js";
import { NATIVE_FRESH_SESSION_MARKER } from "./continued-session.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

/** Both writers MUST hold the issue's NO KEY UPDATE lock before inspecting markers.
 * The detached writer locks run -> issue; the port reads the run under its issue lock.
 * The descriptor and confirmed-start port share one dedupe set and one row format.
 * A soft-deleted marker remains the run's marker; deletion is not a retry.
 */
export async function writeFreshSessionMarker(tx: Transaction, input: {
  issue: typeof issues.$inferSelect;
  run: typeof heartbeatRuns.$inferSelect;
  mayInsert: boolean;
  upgradeBase?: boolean;
  /** Receipt time of the run's real session.started event. */
  startedAt: Date;
}): Promise<ActivityPublication | null> {
  const { issue, run } = input;
  const freshContinuity = parseObject(parseObject(run.runnerProfileJson).sessionContinuity);
  const namedFresh = freshContinuity.freshWithPriorConversation === true;
  const sections: NonNullable<IssueCommentMetadata["sections"]> = namedFresh ? [{ title: "Conversation", rows: [
    keyValueRow("Reason", String(freshContinuity.reason)),
    runLinkRow("Run", { id: run.id, status: run.status, agentId: run.agentId }),
  ] }] : [];
  const [marker] = await tx.select({ id: issueComments.id, metadata: issueComments.metadata }).from(issueComments).where(and(
    eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
    sql`${issueComments.conversationSessionGeneration} is not null`,
    sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
    sql`${issueComments.metadata}->>'sourceRunId' = ${run.id}`)).limit(1);
  let markerId = marker?.id;
  let publication: ActivityPublication | null = null;
  if (input.mayInsert && !marker) {
    const context = parseObject(run.contextSnapshot);
    const continuity = issueCommentMetadataSchema.shape.workspaceContinuity.safeParse(context.workspaceContinuity);
    const workspaceContinuity: NonNullable<IssueCommentMetadata["workspaceContinuity"]> =
      continuity.success && continuity.data ? continuity.data
        : { mode: "unknown", sourceRunId: null, contentOrigin: "unknown" };
    const [comment] = await insertIssueComment(tx, {
      companyId: issue.companyId, issueId: issue.id, authorType: "system",
      authorAgentId: null, authorUserId: null, createdByRunId: null,
      conversationSessionGeneration: issue.conversationSessionGeneration,
      body: NATIVE_FRESH_SESSION_MARKER,
      presentation: { kind: "system_notice", tone: "neutral", detailsDefaultOpen: false },
      metadata: { version: 1, sourceRunId: run.id, workspaceContinuity, sections }, createdAt: input.startedAt,
    });
    markerId = comment!.id;
    publication = (await persistActivity(tx as unknown as Db, {
      companyId: issue.companyId, actorType: "system", actorId: "conversation",
      action: "issue.conversation_session_started", entityType: "issue", entityId: issue.id, runId: run.id,
      details: { automatic: true, source: "session.started", generation: issue.conversationSessionGeneration,
        commentId: comment!.id, sourceRunId: run.id, workspaceContinuity },
    })).publication;
  } else if (marker && namedFresh && input.upgradeBase && marker.metadata?.sections?.length === 0) {
    // Upgrade only the very same base row. Preserve its id, body, timestamps,
    // deletion state and other metadata; no second comment or start activity.
    const [upgraded] = await tx.update(issueComments).set({ metadata: sql`jsonb_set(${issueComments.metadata},
      '{sections}', ${JSON.stringify(sections)}::jsonb)` }).where(and(
      eq(issueComments.id, marker.id), eq(issueComments.companyId, issue.companyId),
      eq(issueComments.issueId, issue.id), sql`${issueComments.metadata}->>'sourceRunId' = ${run.id}`,
      sql`${issueComments.metadata}->'sections' = '[]'::jsonb`)).returning({ id: issueComments.id });
    if (upgraded) {
      // The original start already has an activity. Enrich that same receipt and
      // return it to the caller's post-commit publishActivity path, so open pages
      // invalidate comments without falsely recording another session start.
      // The empty-sections transition above is the durable publication dedupe.
      const [activity] = await tx.update(activityLog).set({
        details: sql`coalesce(${activityLog.details}, '{}'::jsonb) || ${JSON.stringify({ reason: freshContinuity.reason })}::jsonb`,
      }).where(and(eq(activityLog.companyId, issue.companyId), eq(activityLog.runId, run.id),
        eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id),
        eq(activityLog.action, "issue.conversation_session_started"),
        sql`${activityLog.details}->>'commentId' = ${marker.id}`)).returning();
      if (activity) publication = {
        companyId: activity.companyId,
        payload: { issueId: issue.id, actorType: activity.actorType, actorId: activity.actorId,
          action: activity.action, entityType: activity.entityType, entityId: activity.entityId,
          agentId: activity.agentId, runId: activity.runId, responsibleUserId: activity.responsibleUserId,
          details: activity.details },
        pluginEvent: null, // This activity action has no plugin-domain event.
      };
    }
  }
  if (namedFresh && markerId && freshContinuity.noticeId !== markerId) await tx.update(heartbeatRuns).set({
    runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{sessionContinuity,noticeId}', ${JSON.stringify(markerId)}::jsonb)`,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)));
  return publication;
}
