import { and, eq } from "drizzle-orm";
import { agents, agentWakeupRequests, companyMemberships, heartbeatRuns, issues, workAssessments, type Db } from "@paperclipai/db";
import { resolveAgentInteractionPermissions } from "@paperclipai/shared";
import { HttpError } from "../../errors.js";
import { redactNativeReplyText } from "../../redaction.js";
import { assertInteractionAddresseeUserAvailable } from "../issue-thread-interactions.js";
import { issueService } from "../issues.js";
import { resolveActorSourceTrustStateForIssue } from "../source-trust.js";
import { pendingNativeGovernance } from "./native-governance.js";
import { heldByAnotherRun, incompleteNativeWorkDecision, nativeDependencyWaitDecision, ownsNativeTaskCompletion, type NativeStatusDecision } from "./status-arbiter.js";

type Task = typeof issues.$inferSelect;

/** The board renders Markdown, but mention readers also scan the raw comment, including code.
 * Keep both inert. A worker-supplied fence must not end the literal block. */
function quarantinedReviewComment(text: string) {
  const literal = redactNativeReplyText(text).replaceAll("@", "＠").replaceAll("://", ": //").replaceAll("](", "] (");
  let size = 3;
  for (const ticks of literal.matchAll(/`+/g)) size = Math.max(size, ticks[0].length + 1);
  const fence = "`".repeat(size);
  return `${fence}text\n${literal}\n${fence}`;
}

/** The responsible person, not the task creator or a board default. Keep membership through the card write. */
async function canAnswer(tx: Db, issue: Task, userId: string) {
  if (userId === "local-board" || userId !== issue.responsibleUserId) return false;
  const [member] = await tx.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, issue.companyId), eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.principalId, userId), eq(companyMemberships.status, "active"),
  )).for("share");
  if (!member) return false;
  try {
    await assertInteractionAddresseeUserAvailable(tx, issue, issue, userId);
    return true;
  } catch (error) {
    if (error instanceof HttpError && error.status === 422 && error.details && typeof error.details === "object" &&
        "code" in error.details && error.details.code === "interaction_addressee_user_unavailable") return false;
    throw error;
  }
}

/** Called under the task and old-round locks, after removing reviewers who left. Only a new human
 * question can ask a person again on a contained resubmission. No change is made to the saved report. */
export async function planNativePersonReview(tx: Db, input: {
  issue: Task; agentId: string; runId: string; assessmentId: string; decision: NativeStatusDecision;
  asksPerson: boolean; carryingPerson: boolean; retiringIds: string[];
}): Promise<{ decision: NativeStatusDecision; comment: string | null; keepRound?: boolean } | null> {
  const { issue, agentId, runId, decision } = input;
  const person = decision.effects.find(effect => effect.kind === "bind_reviewer" && !effect.ownerAgentId);
  if (!person || person.kind !== "bind_reviewer") return null;
  const [worker] = await tx.select({ permissions: agents.permissions }).from(agents).where(and(
    eq(agents.companyId, issue.companyId), eq(agents.id, agentId),
  )).for("share");
  if (!worker) throw new Error("native_review_source_missing");
  const trust = await resolveActorSourceTrustStateForIssue({ db: tx, issue,
    actor: { actorType: "agent", actorId: agentId, agentId, runId } });
  if (trust.kind === "standard") {
    // Keep a named reviewer (including a transfer) and normal assignment checks. An old
    // creator default, unlike a transfer, must not become an address in the new round.
    const named = person.routedByPerson || person.ownerUserId === issue.responsibleUserId ||
      (input.retiringIds.length > 0 && person.ownerUserId !== issue.createdByUserId);
    if (!person.ownerUserId || (person.ownerUserId !== "local-board" && named)) return null;
    const effects = decision.effects.map(effect => effect.kind === "bind_reviewer" && !effect.ownerAgentId
      ? { ...effect, ownerUserId: null } : effect);
    return { comment: null, decision: { ...decision, effects } };
  }
  const priorIssueStatus = issue.status as NativeStatusDecision["toStatus"];
  if (!ownsNativeTaskCompletion(issue, agentId) || heldByAnotherRun(issue, runId)) {
    return { comment: null, keepRound: true, decision: { ...decision, statusAction: "preserve", toStatus: priorIssueStatus,
      reasonCode: "completion_owner_superseded", effects: [] } };
  }
  const userId = input.asksPerson ? issue.responsibleUserId : person.ownerUserId;
  if (trust.kind === "low_trust_review" && !input.carryingPerson && userId &&
      resolveAgentInteractionPermissions(worker.permissions.interactions).canAssignTasksToHumans &&
      await canAnswer(tx, issue, userId)) {
    if (person.ownerUserId === userId) return null;
    // This is a new ask to the responsible user, not a transfer of the previous card.
    const effects = decision.effects.map(effect => {
      if (effect.kind !== "bind_reviewer" || effect.ownerAgentId) return effect;
      const { routedByPerson: _priorRouting, ...request } = effect;
      return { ...request, ownerUserId: userId };
    });
    return { comment: null, decision: { ...decision, effects } };
  }

  const [source] = await tx.select({ assessment: workAssessments.assessmentJson, wake: agentWakeupRequests.payload })
    .from(workAssessments).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, workAssessments.runId),
      eq(heartbeatRuns.companyId, issue.companyId), eq(heartbeatRuns.agentId, agentId)))
    .leftJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId),
      eq(agentWakeupRequests.companyId, issue.companyId)))
    .where(and(eq(workAssessments.id, input.assessmentId), eq(workAssessments.companyId, issue.companyId),
      eq(workAssessments.issueId, issue.id), eq(workAssessments.runId, runId)));
  if (!source) throw new Error("native_review_source_missing");
  const { assessment } = source;

  const requests = Array.isArray(assessment.attentionRequests) ? assessment.attentionRequests : [];
  const comment = quarantinedReviewComment([assessment.summary, ...requests.filter(request => request.ownerClass !== "agent")
    .map(request => request.summary)].filter(text => typeof text === "string" && text.trim()).join("\n\n"));
  const effects = decision.effects.filter(effect => effect.kind !== "bind_reviewer" || effect.ownerAgentId);
  if (effects.some(effect => effect.kind === "bind_reviewer")) return { comment, decision: { ...decision, effects } };

  // Leave other gates in charge. The absence of a reviewer is never approval of the changed submission.
  const gate = await pendingNativeGovernance({ db: tx, companyId: issue.companyId, issueId: issue.id, runId,
    executionState: issue.executionState, ignoredInteractionIds: input.retiringIds });
  if (gate) return { comment, decision: { ...decision, reasonCode: "governed_gate_pending",
    effects: [{ kind: "create_interaction", gate }] } };
  const readiness = await issueService(tx).getDependencyReadiness(issue.id, tx);
  if (readiness.unresolvedBlockerCount) return { comment, decision: nativeDependencyWaitDecision(agentId, null) };
  const incomplete = incompleteNativeWorkDecision({ agentId, priorIssueStatus,
    allowIncompleteContinuation: source.wake?.continuationIdempotencyKey !== "native-completion-incomplete" });
  // On an exhausted repair the agent's recovery action, not an empty review, owns the task.
  if (priorIssueStatus === "in_review" && incomplete.statusAction === "preserve") {
    return { comment, decision: { ...incomplete, statusAction: "in_progress", toStatus: "in_progress",
      reasonCode: "completion_evidence_incomplete" } };
  }
  return { comment, decision: incomplete };
}
