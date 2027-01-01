import { and, asc, desc, eq, inArray, lt, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { issueCommentMetadataSchema, type IssueCommentMetadata } from "@paperclipai/shared";
import { parseObject } from "../../adapters/utils.js";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { insertIssueComment } from "../issue-comment-writes.js";
import { persistActivity, type ActivityPublication } from "../activity-log.js";
import { keyValueRow, runLinkRow } from "../recovery/notice-format.js";
import { nativeFreshSessionMarker } from "./continued-session.js";
import { UNSAVED_LAST_TURN_REASON } from "./unsaved-last-turn.fork.js";

/** Ours: the run keeps the selection's own code (session-continuity.ts); the person reads what it means. */
const PLAIN_REASONS: Readonly<Record<string, string>> = {
  task_row_missing: "no saved conversation was found for this task",
  task_session_empty: "no saved conversation was found for this task",
  last_run_missing: "the saved conversation's last turn could not be found",
  resume_source_unavailable: "the saved conversation's last turn could not be found",
  checkpoint_rejected: "the saved conversation could not be verified",
  same_run_last_run: "the saved conversation could not be verified",
  non_native_session_id: "the saved conversation could not be verified",
  bound_native_session_priority: "the saved conversation could not be verified",
  persisted_input_without_checkpoint: "this turn was started again without its saved conversation",
  other: "the saved conversation could not be continued",
};
const reasonForPerson = (reason: string) => Object.hasOwn(PLAIN_REASONS, reason) ? PLAIN_REASONS[reason]! : reason;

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
  /** Fork: the reason, where the run's own selection named none. */
  reason?: string;
}): Promise<ActivityPublication | null> {
  const { issue, run } = input;
  const freshContinuity = parseObject(parseObject(run.runnerProfileJson).sessionContinuity);
  const namedFresh = freshContinuity.freshWithPriorConversation === true;
  // Fork: a last turn that was never saved comes first here too, as in the notice's own text. The page shows this row, not that text.
  const unsaved = parseObject(run.contextSnapshot).unsavedOwnerHandoffRunId === run.id;
  const sections: NonNullable<IssueCommentMetadata["sections"]> = namedFresh || unsaved || input.reason ? [{ title: "Conversation", rows: [
    keyValueRow("Reason", unsaved ? UNSAVED_LAST_TURN_REASON : reasonForPerson(namedFresh ? String(freshContinuity.reason) : input.reason!)),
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
    const wakeIds = [...new Set([...queuedCommentIdsFromRunContext(context),
      ...[context.wakeCommentId, context.commentId].filter((id): id is string => typeof id === "string" && id.length > 0)])];
    const [wake] = wakeIds.length ? await tx.select({ createdAt: issueComments.createdAt }).from(issueComments)
      .where(and(eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
        inArray(issueComments.id, wakeIds)))
      .orderBy(asc(issueComments.createdAt), asc(issueComments.id)).limit(1) : [];
    let markerAt = run.createdAt;
    if (wake) {
      const [previous] = await tx.select({ createdAt: issueComments.createdAt }).from(issueComments)
        .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, issueComments.createdByRunId))
        .where(and(eq(issueComments.companyId, issue.companyId), eq(issueComments.issueId, issue.id),
          eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, run.agentId),
          eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.runtimeMode, "native"),
          lt(heartbeatRuns.createdAt, run.createdAt)))
        .orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1);
      // Strict millisecond gaps avoid depending on the thread's UUID tie-breaker.
      markerAt = new Date(Math.max(wake.createdAt.getTime() - 1,
        previous ? previous.createdAt.getTime() + 1 : -Infinity));
    }
    const [comment] = await insertIssueComment(tx, {
      companyId: issue.companyId, issueId: issue.id, authorType: "system",
      authorAgentId: null, authorUserId: null, createdByRunId: null,
      conversationSessionGeneration: issue.conversationSessionGeneration,
      body: nativeFreshSessionMarker(run.id, context),
      presentation: { kind: "system_notice", tone: "neutral", detailsDefaultOpen: false },
      metadata: { version: 1, sourceRunId: run.id, workspaceContinuity, sections }, createdAt: markerAt,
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
