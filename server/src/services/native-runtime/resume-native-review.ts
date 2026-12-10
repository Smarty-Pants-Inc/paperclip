import { agentWakeupRequests, heartbeatRuns, issueThreadInteractions, issues, type Db } from "@paperclipai/db";
import { and, desc, eq, sql } from "drizzle-orm";
import { conflict, forbidden, notFound } from "../../errors.js";
import { getNativeReviewAssignment } from "./native-review-participant.js";

/** Read-only eligibility; the action repeats it under the issue -> interaction locks. */
export async function nativeReviewResumeFacts(db: Db, input: {
  companyId: string; issueId: string; interactionId: string;
}) {
  const [interaction] = await db.select().from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
    eq(issueThreadInteractions.id, input.interactionId),
  ));
  const target = (interaction?.payload as { target?: { type?: string; key?: string; revisionId?: string } } | undefined)?.target;
  if (interaction?.status !== "pending" || interaction.kind !== "request_confirmation"
    || !interaction.addresseeAgentId || target?.type !== "custom"
    || target.key !== "native_completion_review" || !target.revisionId) return null;
  const context = { nativeReviewInteractionId: interaction.id, nativeReviewDecisionId: target.revisionId };
  if (!await getNativeReviewAssignment(db, { ...input, agentId: interaction.addresseeAgentId, contextSnapshot: context })) return null;
  const runs = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, interaction.addresseeAgentId),
    sql`${heartbeatRuns.contextSnapshot}->>'nativeReviewInteractionId' = ${interaction.id}`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id));
  const latest = runs[0];
  if (!latest || latest.runtimeMode !== "native" || latest.status !== "succeeded"
    || !latest.finishedAt || !latest.resultJson?.personStop || typeof latest.resultJson.personStop !== "object"
    || latest.nativeIssueId !== input.issueId
    || latest.contextSnapshot?.nativeReviewDecisionId !== target.revisionId
    || runs.some(run => run.status === "queued" || run.status === "running" || run.status === "scheduled_retry")) return null;
  const [live] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, interaction.addresseeAgentId),
    sql`${heartbeatRuns.status} in ('queued', 'running', 'scheduled_retry')`,
    sql`(${heartbeatRuns.nativeIssueId} = ${input.issueId} or ${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId})`,
  )).limit(1);
  if (live) return null;
  const wakes = await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, interaction.addresseeAgentId),
    eq(agentWakeupRequests.reason, "native_completion_review"),
    sql`${agentWakeupRequests.payload}->>'nativeReviewInteractionId' = ${interaction.id}`,
  ));
  return { interaction, context, latest, wakes };
}

type ResumeFacts = NonNullable<Awaited<ReturnType<typeof nativeReviewResumeFacts>>>;

/**
 * What a deliberate Resume could do now, from facts already read. `offer` names that one
 * opportunity: the stopped reviewer run and which resume of this review it would be.
 */
function resumeOpportunity(facts: ResumeFacts, interactionId: string) {
  const originalWakes = facts.wakes.filter(wake => wake.requestedByActorId === "native-status-committer");
  const key = (n: number | string) => `native-review:${interactionId}:resume:${n}`;
  // A dispatch skipped before creating a run did not consume its Stop. A later
  // explicit press may try again; do not report a skipped intent as a resume.
  const consumed = (wake: ResumeFacts["wakes"][number]) => wake.status !== "skipped" || wake.runId !== null;
  // Both simultaneous clicks and a lost response reuse the intent for this Stop.
  const existing = originalWakes.find(wake => wake.payload?.resumeFromRunId === facts.latest.id && consumed(wake));
  const queued = facts.wakes.some(wake => ["queued", "claimed", "deferred_issue_execution"].includes(wake.status));
  const n = originalWakes.filter(wake => wake.idempotencyKey?.startsWith(key(""))).length + 1;
  return { originalWakes, key, consumed, existing, queued, n, offer: `${facts.latest.id}:${n}` };
}

/**
 * Names the Resume a person may press now, or null when there is none. A read that carries the
 * same name describes the same offer, so a page that has had one acknowledged can tell it from
 * the next. A wake that a press would only replay is not offered as a new opportunity.
 */
export async function nativeReviewResumeOffer(db: Db, input: Parameters<typeof nativeReviewResumeFacts>[1]): Promise<string | null> {
  const facts = await nativeReviewResumeFacts(db, input);
  if (!facts) return null;
  const now = resumeOpportunity(facts, input.interactionId);
  return now.queued || now.existing ? null : now.offer;
}

/**
 * An explicit person action, never an automatic retry or a new review decision. A page that
 * sends the offer it pressed is held to it: only that offer is admitted, under the locks.
 */
export async function resumeNativeReview(db: Db, input: Parameters<typeof nativeReviewResumeFacts>[1] & {
  offer?: string;
  authorize?: (facts: {
    issue: typeof issues.$inferSelect;
    interaction: typeof issueThreadInteractions.$inferSelect;
  }) => Promise<boolean>;
}) {
  return db.transaction(async tx => {
    const [issue] = await tx.select().from(issues).where(and(
      eq(issues.companyId, input.companyId), eq(issues.id, input.issueId),
    )).for("update");
    if (!issue) throw notFound("Issue not found");
    await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.id, input.interactionId),
    )).for("update");
    const facts = await nativeReviewResumeFacts(tx as unknown as Db, input);
    if (!facts) throw conflict("This review cannot be resumed. Refresh the task to see its current state.");
    if (input.authorize && !await input.authorize({ issue, interaction: facts.interaction })) {
      throw forbidden("You can no longer act on this review card.");
    }
    const now = resumeOpportunity(facts, input.interactionId);
    if (input.offer === undefined) {
      // A page from before offers had names sends none: it is answered as it always was.
      if (now.existing) return { wakeId: now.existing.id };
    } else {
      // A repeat of the offer already admitted for this Stop gets that same wake back.
      const at = input.offer.lastIndexOf(":");
      const admitted = input.offer.slice(0, at) === facts.latest.id
        ? now.originalWakes.find(wake => wake.idempotencyKey === now.key(input.offer!.slice(at + 1))
          && wake.payload?.resumeFromRunId === facts.latest.id && now.consumed(wake))
        : undefined;
      if (admitted) return { wakeId: admitted.id };
    }
    if (now.queued) {
      throw conflict("A reviewer attempt is already queued. Refresh the task to see its progress.");
    }
    // Any other offer than the one open now is stale: it starts nothing, for this Stop or the next.
    if (input.offer !== undefined && (input.offer !== now.offer || now.existing)) {
      throw conflict("This review cannot be resumed. Refresh the task to see its current state.");
    }
    // Lazy import keeps read-time projection independent of the committer's interaction service.
    const { enqueueWake } = await import("./status-decision-committer.js");
    const wakeId = await enqueueWake({ tx: tx as unknown as Db, companyId: input.companyId,
      issueId: input.issueId, agentId: facts.interaction.addresseeAgentId!,
      originRunId: facts.interaction.sourceRunId ?? undefined,
      reason: "native_completion_review", idempotencyKey: now.key(now.n),
      payload: { ...facts.context, resumeFromRunId: facts.latest.id },
      contextSnapshot: { ...facts.context, forceFreshSession: true },
    });
    return { wakeId };
  });
}
