import { boundMaskedText, redactNativeReplyText } from "../../redaction.js";
import { and, asc, desc, eq, inArray, isNull, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, assets, documentRevisions, heartbeatRuns, issueAttachments, issueDocuments, issueThreadInteractions, issueWorkProducts, statusDecisionEffects, statusDecisions, workAssessments, type Db } from "@paperclipai/db";
import { notifyAttentionRetentionWork } from "../retention-work-notifications.js";
import { enqueueTerminalIssueInteractionChatPublications } from "../chat-interaction-publications.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { activeIssueInteractionCondition } from "../issue-question-context.js";
import { persistActivity, type ActivityPublication } from "../activity-log.js";
import { ARTIFACT_REVIEW_DOCUMENT_KEY_PREFIX, SYSTEM_ISSUE_DOCUMENT_KEYS } from "@paperclipai/shared";
import { REVIEW_PROMPT_MAX_CHARS, type NativeStatusDecision, type NativeStatusEffect } from "./status-arbiter.js";
import { nativeSha256 } from "./canonical.js";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const PIN_ACTION = "issue.native_review_pinned";

/** The worker's submission as it is now, pinned whole: each document by the hash of the worker's latest revision of it, each
 * file the worker attached by its SHA-256 (as a set, so the same bytes again change nothing), and each work product made by a run
 * of the worker by the values that say what it is. Status, review state, the primary flag, health, trust and timestamps are not
 * part of it. Never the plan, a document the product writes itself (the continuation summary) or derives from a file (an
 * artifact review document: the file decides). Who woke the run does not matter: only what is recorded. */
async function workerSubmissionPin(tx: Db, input: { companyId: string; issueId: string; agentId: string }) {
  const workerRuns = sql`(select ${heartbeatRuns.id} from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${input.companyId}::uuid
    and ${heartbeatRuns.agentId} = ${input.agentId}::uuid)`;
  const documents = await tx.selectDistinctOn([issueDocuments.key], { key: issueDocuments.key, body: documentRevisions.body })
    .from(documentRevisions).innerJoin(issueDocuments, and(eq(issueDocuments.documentId, documentRevisions.documentId),
      eq(issueDocuments.companyId, documentRevisions.companyId))).where(and(
      eq(documentRevisions.companyId, input.companyId), eq(issueDocuments.issueId, input.issueId),
      sql`${issueDocuments.key} <> 'plan'`, sql`${issueDocuments.key} not in (${sql.join(SYSTEM_ISSUE_DOCUMENT_KEYS.map(key => sql`${key}`), sql`, `)})`,
      sql`${issueDocuments.key} not like ${`${ARTIFACT_REVIEW_DOCUMENT_KEY_PREFIX}%`}`,
      sql`(${documentRevisions.createdByAgentId} = ${input.agentId}::uuid or ${documentRevisions.createdByRunId} in ${workerRuns})`))
    .orderBy(issueDocuments.key, desc(documentRevisions.revisionNumber));
  const files = await tx.selectDistinct({ sha256: assets.sha256 }).from(issueAttachments)
    .innerJoin(assets, eq(assets.id, issueAttachments.assetId)).where(and(
      eq(issueAttachments.companyId, input.companyId), eq(issueAttachments.issueId, input.issueId),
      sql`(${issueAttachments.originatingRunId} in ${workerRuns} or ${assets.createdByAgentId} = ${input.agentId}::uuid)`));
  const products = await tx.select({ id: issueWorkProducts.id, type: issueWorkProducts.type, provider: issueWorkProducts.provider,
    externalId: issueWorkProducts.externalId, title: issueWorkProducts.title, url: issueWorkProducts.url, summary: issueWorkProducts.summary,
    metadata: issueWorkProducts.metadata }).from(issueWorkProducts).where(and(
      eq(issueWorkProducts.companyId, input.companyId), eq(issueWorkProducts.issueId, input.issueId),
      sql`${issueWorkProducts.createdByRunId} in ${workerRuns}`, sql`not coalesce(${issueWorkProducts.metadata} ? 'attachmentId', false)`));
  return {
    documents: Object.fromEntries(documents.map(({ key, body }) => [key, nativeSha256(body)])),
    files: files.map(file => file.sha256).sort(),
    products: Object.fromEntries(products.map(({ id, ...values }) => [id, nativeSha256(values)])),
  };
}

/** A decision that asks for review pins the worker's whole submission as the round opens, in one activity row with no
 * publication. A later settle compares the submission with the pin: anything added, changed or removed is a new submission. */
export async function pinNativeReviewSubmission(tx: Db, input: { companyId: string; issueId: string; decisionId: string; agentId: string | null }) {
  if (!input.agentId) return;
  await persistActivity(tx, { companyId: input.companyId, actorType: "system", actorId: "native-status-committer", action: PIN_ACTION,
    entityType: "issue", entityId: input.issueId, details: { decisionId: input.decisionId,
      submission: await workerSubmissionPin(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId }) } });
}

// A later in-review decision by the assigned worker that names a pending
// completion review card of its own round as the gate. Built on the renewal core
// of paperclipai/paperclip#21044 (head 6c86930), with one rule in front of it:
//  - KEEP, only when nothing is new: the card is still bound to the task's last
//    decision, the worker's submission is as the asking decision pinned it (the
//    same bytes again do not count), and this run filed no report (it yielded,
//    or it is the continuation an accept in this round made). The decision is
//    saved as a preserve, so the task's version and last decision do not move,
//    and the card, its text, its one wake and the verdicts already given stand.
//  - RENEW: something new was submitted (anything added, changed or removed
//    since the pin, or a report of the worker's own); or the card is no longer
//    bound (the task left review and came back, or an earlier decision moved
//    past it) and this run asks for the review again. The new round asks every
//    reviewer still in the old round and everyone the new report asks for,
//    subject to the person checks in native-review-person. Every pending card of the old
//    round is retired, and old verdicts close nothing. A reviewer whose card a
//    person dismissed or anyone withdrew has left and is never asked again; a
//    person's stop of a review run ends that run only.
// A card that is no longer bound, with nothing new and no new ask, is left as it is.
export async function prepareNativeReviewRenewal(tx: Db, input: {
  companyId: string; issueId: string; runId: string; agentId: string | null; assessmentId: string;
  issueStatus: string; issueStatusVersion: number; issueLastStatusDecisionId: string | null; assigneeAgentId: string | null;
  responsibleUserId: string | null;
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
  const rows = await tx.select({ interaction: issueThreadInteractions, binding: statusDecisionEffects.payload }).from(issueThreadInteractions)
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
  const [assessed] = await tx.select({ assessment: workAssessments.assessmentJson }).from(workAssessments).where(and(
    eq(workAssessments.id, input.assessmentId), eq(workAssessments.companyId, input.companyId), eq(workAssessments.issueId, input.issueId),
    eq(workAssessments.runId, input.runId)));
  const assessment = record(assessed?.assessment);
  const report = typeof assessment.summary === "string" && assessment.summary.trim() ? assessment.summary.trim() : null;
  // Still bound: the task never left review and the card's decision is its last one, at the version that decision projected.
  const bound = input.issueStatus === "in_review" && source.id === input.issueLastStatusDecisionId &&
    Number(record(source.decisionJson).projectedStatusVersion) === input.issueStatusVersion;
  // A new submission: the worker's submission differs from what the asking decision pinned (a card with no pin reads as an
  // empty pin, so anything recorded renews it once).
  const [pin] = await tx.select({ details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
    eq(activityLog.entityId, input.issueId), eq(activityLog.action, PIN_ACTION), sql`${activityLog.details}->>'decisionId' = ${source.id}`))
    .orderBy(desc(activityLog.createdAt)).limit(1);
  const pinned = record(record(pin?.details).submission);
  const recorded = nativeSha256(await workerSubmissionPin(tx, { companyId: input.companyId, issueId: input.issueId, agentId: input.agentId }))
    !== nativeSha256({ documents: record(pinned.documents), files: Array.isArray(pinned.files) ? pinned.files : [], products: record(pinned.products) });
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
  // A reviewer is its agent's id as the database writes it (lower case), however the report spelled it.
  const target = (agentId: unknown) => typeof agentId === "string" && agentId ? `agent:${agentId.toLowerCase()}` : "person";
  // Broken continuity alone is not a submission: without something new or a new ask for one of these reviewers, stock's hold stays.
  if (!bound && !recorded && !newReport && !requests.some(request => request.ownerClass === "agent" &&
      rows.some(row => target(row.interaction.addresseeAgentId) === target(request.targetAgentId)))) return null;
  // The new round: every reviewer still in the old round (a reviewer a person dismissed, or anyone withdrew, has left it), plus
  // every reviewer the new report asks for, a person included. A reviewer that left any round of this task is dropped again
  // where the committer binds reviewers. Old verdicts close nothing; every pending card of the old round is retired.
  const asked = rows.filter(({ interaction }) => !interaction.dismissedAt &&
    (interaction.status === "accepted" || interaction.status === "rejected" || interaction.status === "pending"));
  // "renew" re-asks the same submission and inherits its spent repair; "resubmit" is a new submission.
  const kind = recorded || newReport ? "resubmit" : "renew";
  // Group new questions on the existing card recipient. Only the contained-worker
  // check can replace a routed person with the task's responsible user.
  const asksPerson = requests.some(request => request.ownerClass === "human");
  const questions = new Map<string, { index: number; texts: string[] }>();
  requests.forEach((request, index) => {
    if (request.ownerClass === "agent" && target(request.targetAgentId) === "person") return;
    const entry = questions.get(target(request.ownerClass === "agent" ? request.targetAgentId : null)) ?? { index, texts: [] };
    if (typeof request.summary === "string" && request.summary.trim()) entry.texts.push(request.summary.trim());
    questions.set(target(request.ownerClass === "agent" ? request.targetAgentId : null), entry);
  });
  // One question that fits is the prompt, as on stock's first round. Otherwise the prompt stays short and the questions go
  // into the card's body in order, ahead of the report, within the body's 20,000-character cap.
  // The card shows these to people, so they are masked as the run's events are, and sized after masking: masking can
  // lengthen text, and the card's limits apply to what it stores (boundMaskedText keeps markers whole).
  const bind = (key: string, requestKey: string, ownerAgentId: string | null, ownerUserId: string | null,
    routedByPerson = false): NativeStatusEffect => {
    const texts = (questions.get(key)?.texts ?? []).map(text => redactNativeReplyText(text));
    const single = texts.length === 1 && texts[0]!.length <= REVIEW_PROMPT_MAX_CHARS;
    return { kind: "bind_reviewer", requestKey, ownerAgentId, ownerUserId, ...(routedByPerson ? { routedByPerson: true } : {}),
      prompt: single ? texts[0]! : texts.length ? "Answer each question in the details, then review the latest submitted work on this task."
        : "Review the latest submitted work on this task.",
      detailsMarkdown: boundMaskedText([...(single ? [] : texts), ...(report ? [report] : [])].join("\n\n"), 20_000) || null };
  };
  const carried = new Set<string>();
  const reviewers: NativeStatusEffect[] = asked.flatMap(({ interaction, binding }) => {
    const key = target(interaction.addresseeAgentId);
    if (carried.has(key)) return [];
    carried.add(key);
    // Claim and Transfer change the locked card, not its original binding receipt.
    // Retain that distinction on the replacement even if the recipient is also the creator.
    const userId = interaction.addresseeUserId;
    const routedByPerson = Boolean(userId && (binding.routedByPerson === true ||
      (Object.hasOwn(binding, "ownerUserId") && binding.ownerUserId !== userId)));
    return [bind(key, `${kind}:${interaction.id}`, interaction.addresseeAgentId,
      key === "person" ? userId ?? (asksPerson ? input.responsibleUserId : null) : null, routedByPerson)];
  });
  for (const [key, { index }] of questions) {
    if (!carried.has(key)) reviewers.push(bind(key, `${kind}:ask-${index}`, key.startsWith("agent:") ? key.slice(6) : null,
      key === "person" && asksPerson ? input.responsibleUserId : null));
  }
  return { interactions: rows.map(row => row.interaction), asksPerson, carryingPerson: kind === "resubmit" && !asksPerson,
    decision: { ...input.decision, effects: effects.flatMap(candidate => candidate === effect ? reviewers : [candidate]) } };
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
