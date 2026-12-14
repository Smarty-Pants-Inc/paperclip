import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { agents, authUsers, issueComments, companies, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations,
  type Db } from "@paperclipai/db";
import { issueThreadInteractionService } from "../../services/issue-thread-interactions.js";
import { currentNativeControllerIdentity } from "../../services/native-runtime/native-restart-recovery.js";

export const LIVE_TURN_ID = "turn-live";
export const ANSWERS = [
  { questionId: "region", optionIds: [], otherText: "Use the Frankfurt region" },
  { questionId: "size", optionIds: ["small"] },
];

/** A native Pi task whose earlier run asked a question, and whose later run on the same task is live in its
 * first turn (opened before the answer), owned by this process's controller boot. */
export async function seedLiveRunWithPendingQuestion(db: Db, options: { sourceComment?: boolean } = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
  const sourceRunId = randomUUID(), liveRunId = randomUUID(), runnerInstanceId = randomUUID(), sessionId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Answer steering", issuePrefix: `A${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
    requireBoardApprovalForNewAgents: false });
  await db.insert(authUsers).values({ id: userId, name: "Task owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Pi worker", role: "engineer", status: "running",
    adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { enabled: false } }, permissions: {} });
  await db.insert(issues).values({ id: issueId, companyId, title: "Pick a region", status: "in_progress", priority: "medium",
    assigneeAgentId: agentId });
  await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, invocationSource: "assignment", status: "succeeded",
    runtimeMode: "native", runtimeModeResolvedAt: new Date(), driverKind: "pi_rpc", contextSnapshot: { issueId }, nativeIssueId: issueId,
    startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 30_000) });
  // The person's comment that woke the asking run, when there was one (a Pi question records it as its source).
  const sourceCommentId = options.sourceComment ? randomUUID() : null;
  if (sourceCommentId) await db.insert(issueComments).values({ id: sourceCommentId, companyId, issueId, authorUserId: userId,
    body: "Please deploy this.", createdAt: new Date(Date.now() - 70_000) });
  const interaction = await issueThreadInteractionService(db).create({ id: issueId, companyId }, {
    kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId, sourceCommentId,
    payload: {
      version: 1, title: "Deployment choices",
      questions: [
        { id: "region", prompt: "Which region?", selectionMode: "single", required: true,
          options: [{ id: "custom", label: "Write an answer", freeText: true }] },
        { id: "size", prompt: "Which size?", selectionMode: "single", required: true,
          options: [{ id: "small", label: "Small" }, { id: "large", label: "Large" }] },
      ],
    },
  } as never, { agentId, runId: sourceRunId });

  // The later run on the same task: native, live, its first turn open before the answer.
  await db.insert(heartbeatRuns).values({ id: liveRunId, companyId, agentId, invocationSource: "assignment", status: "running",
    runtimeMode: "native", runtimeModeResolvedAt: new Date(), driverKind: "pi_rpc", startedAt: new Date(), contextSnapshot: { issueId },
    nativeIssueId: issueId, runnerInstanceId, nativeSessionId: sessionId, nextEventSeq: 3,
    runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } });
  await db.update(issues).set({ executionRunId: liveRunId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
  const prpEvent = { sourceKind: "runner", runId: liveRunId, normalizedSessionId: sessionId };
  await db.insert(heartbeatRunEvents).values([
    { companyId, runId: liveRunId, agentId, seq: 1, eventType: "turn.submitted", sourceInstanceId: runnerInstanceId,
      sourceEventId: "opening", sourceSeq: 1, createdAt: new Date(Date.now() - 1_000),
      payload: { prpEvent: { ...prpEvent, eventType: "turn.submitted", payload: { text: "Pick a region and deploy." } } } },
    { companyId, runId: liveRunId, agentId, seq: 2, eventType: "turn.started", sourceInstanceId: runnerInstanceId,
      sourceEventId: "turn-started", sourceSeq: 2, createdAt: new Date(Date.now() - 900),
      payload: { prpEvent: { ...prpEvent, eventType: "turn.started", turnId: LIVE_TURN_ID } } },
  ]);
  const { bootId } = await currentNativeControllerIdentity();
  await db.insert(nativeRunFinalizations).values({ runId: liveRunId, companyId, issueId, phase: "executing", controllerBootId: bootId,
    leaseOwner: "controller-under-test", leaseExpiresAt: new Date(Date.now() + 10 * 60_000) });
  return { companyId, agentId, issueId, userId, sourceRunId, liveRunId, sourceCommentId, interactionId: interaction.id };
}
