import { and, asc, desc, eq, inArray, isNull, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, assets, documentRevisions, heartbeatRuns, issueAttachments, issueDocuments, issueThreadInteractions, issueWorkProducts, statusDecisionEffects, statusDecisions, workAssessments, type Db } from "@paperclipai/db";
import { notifyAttentionRetentionWork } from "../retention-work-notifications.js";
import { enqueueTerminalIssueInteractionChatPublications } from "../chat-interaction-publications.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { canonicalizeStoredResolverPolicy } from "../issue-thread-interaction-resolution.js";
import { persistActivity, type ActivityPublication } from "../activity-log.js";
import { ARTIFACT_REVIEW_DOCUMENT_KEY_PREFIX, SYSTEM_ISSUE_DOCUMENT_KEYS } from "@paperclipai/shared";
import type { NativeStatusDecision, NativeStatusEffect } from "./status-arbiter.js";
import { nativeSha256 } from "./canonical.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const PIN_ACTION = "issue.native_review_pinned";

/** The worker's work products as they are now: one hash of the values that say what each product is, per product made by a run
 * of the worker and not backed by a file (a file is judged by its own bytes). Status, review state, the primary flag, health,
 * trust and timestamps are not part of it. */
async function workerProductPin(tx: Db, input: { companyId: string; issueId: string; agentId: string }) {
  const products = await tx.select({ id: issueWorkProducts.id, type: issueWorkProducts.type, provider: issueWorkProducts.provider,
    externalId: issueWorkProducts.externalId, title: issueWorkProducts.title, url: issueWorkProducts.url, summary: issueWorkProducts.summary,
    metadata: issueWorkProducts.metadata }).from(issueWorkProducts)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, issueWorkProducts.createdByRunId)).where(and(
      eq(issueWorkProducts.companyId, input.companyId), eq(issueWorkProducts.issueId, input.issueId), eq(heartbeatRuns.agentId, input.agentId),
      sql`not coalesce(${issueWorkProducts.metadata} ? 'attachmentId', false)`));
  return Object.fromEntries(products.map(({ id, ...values }) => [id, nativeSha256(values)])) as Record<string, string>;
}

/** A decision that asks for review pins the worker's work products as they are, in one activity row with no publication. A later
 * settle compares them with the pin: a product added, removed or changed is a new submission. Documents and files need no pin:
 * their revisions and bytes are kept and compared directly. */
export async function pinNativeReviewSubmission(tx: Db, input: { companyId: string; issueId: string; decisionId: string; agentId: string | null }) {
  if (!input.agentId) return;
  await persistActivity(tx, { companyId: input.companyId, actorType: "system", actorId: "native-status-committer", action: PIN_ACTION,
    entityType: "issue", entityId: input.issueId, details: { decisionId: input.decisionId,
      products: await workerProductPin(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId }) } });
}

// A later in-review decision by the assigned worker that names its own pending
// agent-addressed completion review card as the gate. Built on the renewal core
// of paperclipai/paperclip#21044 (head 6c86930), with one rule in front of it:
//  - KEEP, only when nothing is new: the card is still bound to the task's last
//    decision, the worker has recorded no new document revision or attachment
//    since it was raised (the same bytes again do not count), its work products
//    are as the asking decision pinned them, and this run filed no report (it
//    yielded, or it is the continuation an accept in this round made). The
//    decision is saved as a preserve, so the task's version and last decision do
//    not move, and the card, its text and its one wake stay exactly as they are.
//    An accept already given stays.
//  - RENEW: the worker submitted something new (a recorded submission or a
//    report of its own); or the card is no longer bound (the task left review
//    and came back, or an earlier decision moved past it) and this run asks for
//    the review again. The pending cards of the round are retired and each
//    reviewer who still has a live or answered card is asked again on the new
//    decision, with the new report only. No verdict and no old report carries
//    over. A reviewer whose card a person dismissed or anyone withdrew is not
//    asked again; a person's stop of a review run ends that run only.
// A round with any person-addressed card, and a card that is no longer bound with
// nothing new and no new ask, are left as they are.
export async function prepareNativeReviewRenewal(tx: Db, input: {
  companyId: string; issueId: string; runId: string; agentId: string | null; assessmentId: string;
  issueStatus: string; issueStatusVersion: number; issueLastStatusDecisionId: string | null; assigneeAgentId: string | null;
  decision: NativeStatusDecision;
}) {
  const effect = input.decision.effects.find(effect => effect.kind === "create_interaction" && effect.gate?.kind === "interaction");
  if (!effect || effect.kind !== "create_interaction" || !effect.gate ||
      input.decision.statusAction !== "in_review" || !input.agentId || input.agentId !== input.assigneeAgentId) return null;
  // The same active-gate test stock applies at materialization: a card a person dismissed is not a gate.
  const [gate] = await tx.select().from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.id, effect.gate.id), eq(issueThreadInteractions.companyId, input.companyId),
    eq(issueThreadInteractions.issueId, input.issueId), eq(issueThreadInteractions.status, "pending"),
    sql`${issueThreadInteractions.payload}->'target'->>'key' = 'native_completion_review'`,
    activeIssueInteractionCondition({ runId: input.runId }),
  ));
  if (!gate || !gate.sourceRunId || gate.sourceRunId === input.runId) return null;
  const revisionId = (gate.payload as { target?: { revisionId?: string } }).target?.revisionId;
  const [source] = await tx.select({ id: statusDecisions.id, decisionJson: statusDecisions.decisionJson }).from(statusDecisions)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, statusDecisions.runId)).where(and(
      sql`${statusDecisions.id}::text = ${revisionId ?? ""}`, eq(statusDecisions.companyId, input.companyId),
      eq(statusDecisions.issueId, input.issueId), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.runId, gate.sourceRunId), eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.agentId, input.agentId),
    ));
  if (!source) return null;
  const rows = await tx.select({ interaction: issueThreadInteractions }).from(issueThreadInteractions)
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.decisionId, source.id),
      eq(statusDecisionEffects.companyId, input.companyId), eq(statusDecisionEffects.issueId, input.issueId),
      eq(statusDecisionEffects.effectKind, "bind_reviewer"), eq(statusDecisionEffects.targetType, "issue_thread_interaction"),
      sql`${statusDecisionEffects.targetId} = ${issueThreadInteractions.id}::text`))
    .where(and(eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
      eq(issueThreadInteractions.sourceRunId, gate.sourceRunId), eq(issueThreadInteractions.kind, "request_confirmation"),
      sql`${issueThreadInteractions.payload}->'target'->>'key' = 'native_completion_review'`,
      sql`${issueThreadInteractions.payload}->'target'->>'revisionId' = ${source.id}::text`))
    .orderBy(asc(issueThreadInteractions.id)).for("update", { of: issueThreadInteractions });
  if (!rows.some(row => row.interaction.id === gate.id)) return null;
  if (rows.some(({ interaction }) => !interaction.addresseeAgentId || interaction.addresseeUserId ||
      canonicalizeStoredResolverPolicy(interaction.effectiveResolverPolicy, interaction.resolverPolicyProvenance) === "human_only")) return null;
  const [assessed] = await tx.select({ assessment: workAssessments.assessmentJson }).from(workAssessments).where(and(
    eq(workAssessments.id, input.assessmentId), eq(workAssessments.companyId, input.companyId), eq(workAssessments.issueId, input.issueId)));
  const assessment = record(assessed?.assessment);
  const report = typeof assessment.summary === "string" && assessment.summary.trim() ? assessment.summary.trim() : null;
  // Still bound: the task never left review and the card's decision is its last one, at the version that decision projected.
  const bound = input.issueStatus === "in_review" && source.id === input.issueLastStatusDecisionId &&
    Number(record(source.decisionJson).projectedStatusVersion) === input.issueStatusVersion;
  const raised = sql`(select card.created_at from ${issueThreadInteractions} card where card.id = ${gate.id}::uuid)`;
  // A new identifiable submission: a document revision or attachment the worker recorded after the card, or a work product of
  // the worker's added, removed or changed since the asking decision pinned them (a card with no pin reads as an empty pin).
  // Never the plan, a document the product writes itself (the continuation summary) or derives from a file (an artifact
  // review document: the file decides). The same bytes saved again (an unchanged body, a file already on the task) are not one.
  const [submitted] = await tx.execute(sql`
    select 1 from ${documentRevisions} revision inner join ${issueDocuments} document
        on document.document_id = revision.document_id and document.company_id = revision.company_id
      where revision.company_id = ${input.companyId}::uuid and document.issue_id = ${input.issueId}::uuid and document.key <> 'plan'
        and document.key not in (${sql.join(SYSTEM_ISSUE_DOCUMENT_KEYS.map(key => sql`${key}`), sql`, `)})
        and document.key not like ${`${ARTIFACT_REVIEW_DOCUMENT_KEY_PREFIX}%`}
        and revision.created_by_agent_id = ${input.agentId}::uuid and revision.created_at > ${raised}
        and revision.body is distinct from (select prior.body from ${documentRevisions} prior
          where prior.document_id = revision.document_id and prior.revision_number = revision.revision_number - 1)
    union all select 1 from ${issueAttachments} attachment inner join ${heartbeatRuns} run on run.id = attachment.originating_run_id
        inner join ${assets} asset on asset.id = attachment.asset_id
      where attachment.company_id = ${input.companyId}::uuid and attachment.issue_id = ${input.issueId}::uuid
        and run.agent_id = ${input.agentId}::uuid and attachment.created_at > ${raised}
        and not exists (select 1 from ${issueAttachments} earlier inner join ${assets} same on same.id = earlier.asset_id
          where earlier.issue_id = attachment.issue_id and earlier.created_at <= ${raised} and same.sha256 = asset.sha256)
    limit 1`);
  const [pin] = await tx.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
    eq(activityLog.entityId, input.issueId), eq(activityLog.action, PIN_ACTION), sql`${activityLog.details}->>'decisionId' = ${source.id}`))
    .orderBy(desc(activityLog.createdAt)).limit(1);
  const pinned = record(record(pin?.details).products);
  const products = Object.entries(await workerProductPin(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId }));
  const recorded = Boolean(submitted) || products.length !== Object.keys(pinned).length || products.some(([id, hash]) => pinned[id] !== hash);
  // Stock skips the worker's own notice of this gate (it wakes no run); neither path saves it.
  const effects = input.decision.effects.filter(candidate => !(candidate.kind === "notify_owner" && candidate.reason === "governed_gate_pending"));
  // A report the worker files is a new submission, so its reviewers judge the latest report. The one exception is the
  // continuation an accept in this round made (the wake the accept itself queued): an accept stands over what its
  // reviewer saw and over that run. A yielded run reports nothing.
  const reported = assessment.reportedDisposition !== "yielded";
  const accepted = rows.filter(row => row.interaction.status === "accepted").map(row => row.interaction.id);
  const [settling] = accepted.length && reported ? await tx.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))) : [];
  const newReport = reported && !accepted.includes(String(record(settling?.context).interactionId ?? ""));
  // Nothing new: the card, its text and its wake stay exactly as they are.
  if (bound && !recorded && !newReport) {
    return { interactions: [], decision: { ...input.decision, statusAction: "preserve" as const, effects } };
  }
  const requests = Array.isArray(assessment.attentionRequests) ? assessment.attentionRequests.map(record) : [];
  // Broken continuity alone is not a submission: without something new or a new ask for one of these reviewers, stock's hold stays.
  if (!bound && !recorded && !newReport && !requests.some(request => request.ownerClass === "agent" &&
      rows.some(row => row.interaction.addresseeAgentId === request.targetAgentId))) return null;
  const asked = rows.map(row => row.interaction).filter(interaction => interaction.status === "accepted" ||
    interaction.status === "rejected" || (interaction.status === "pending" && !interaction.dismissedAt));
  const reviewers: NativeStatusEffect[] = asked.map(interaction => {
    const request = requests.find(candidate => candidate.ownerClass === "agent" && candidate.targetAgentId === interaction.addresseeAgentId);
    return {
      // "renew" re-asks the same submission and inherits its spent repair; "resubmit" is a new submission.
      kind: "bind_reviewer", requestKey: `${recorded || newReport ? "resubmit" : "renew"}:${interaction.id}`,
      prompt: typeof request?.summary === "string" && request.summary.trim()
        ? request.summary.slice(0, 1_000) : "Review the latest submitted work on this task.",
      detailsMarkdown: report?.slice(0, 20_000) ?? null,
      ownerAgentId: interaction.addresseeAgentId, ownerUserId: null,
    };
  });
  return { interactions: asked, decision: { ...input.decision,
    effects: effects.flatMap(candidate => candidate === effect ? reviewers : [candidate]) } };
}

export async function retireRenewedNativeReviews(tx: Db, input: {
  companyId: string; issueId: string; runId: string;
  interactions: (typeof issueThreadInteractions.$inferSelect)[];
}, publications: ActivityPublication[]) {
  await notifyAttentionRetentionWork(tx, { companyId: input.companyId });
  for (const interaction of input.interactions) {
    if (interaction.status !== "pending") continue;
    const reason = "A later owner run requires a new completion review. Previous verdicts remain history.";
    const [retired] = await tx.update(issueThreadInteractions).set({ status: "cancelled", resolvedAt: new Date(), updatedAt: new Date(),
      resolvedByRunId: input.runId, result: { version: 1, outcome: "withdrawn", reason },
    }).where(and(eq(issueThreadInteractions.id, interaction.id), eq(issueThreadInteractions.companyId, input.companyId),
      eq(issueThreadInteractions.status, "pending"))).returning();
    if (!retired) throw new Error("native_review_renewal_race");
    await tx.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date(), updatedAt: new Date(),
      error: "A later completion review round replaced this review request." }).where(and(
      eq(agentWakeupRequests.companyId, input.companyId),
      inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"]),
      isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'nativeReviewInteractionId' = ${interaction.id}`,
    ));
    const projected = await issueThreadInteractionService(tx).getById(retired.id);
    if (projected) await enqueueTerminalIssueInteractionChatPublications(tx, projected);
    const { publication } = await persistActivity(tx, { companyId: input.companyId, actorType: "system", actorId: "native-status-committer",
      runId: input.runId, action: "issue.interaction.withdrawn", entityType: "issue", entityId: input.issueId, issueId: input.issueId,
      details: { interactionId: interaction.id, reason } });
    publications.push(publication);
  }
}
