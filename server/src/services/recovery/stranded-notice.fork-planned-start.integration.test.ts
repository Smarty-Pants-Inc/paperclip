// test-budget:allow-standalone-db: fork-only coverage of the escalation transaction; the issue-recovery-actions suite is upstream.
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "../../__tests__/helpers/attention-service-harness.js";
import { recoveryService } from "./service.js";
import { buildNoRunningExecutionNoticeSeed } from "./stranded-notice.js";

describeAttentionEmbeddedPostgres("a chat after a failed attempt", () => {
  const h = createAttentionServiceHarness();

  it.each(["queued", "scheduled_retry", "input only", "none"] as const)("asks for Retry only without another start: %s", async plan => {
    const { db } = h;
    const { companyId, workerId: agentId } = await h.seedCompany();
    const [issue] = await db.insert(issues).values({ companyId, scope: "chat", title: "Check April", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: "reader", conversationState: "active" }).returning();
    const issueId = issue!.id;
    const [earlier] = await db.insert(issueComments).values({ companyId, issueId, authorType: "system", body: "Earlier notice." }).returning();
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "reader", body: "Check April." }).returning();
    const attempt = { companyId, agentId, issueId, scopeKind: "issue" as const,
      contextSnapshot: { issueId, conversationSessionGeneration: 0, wakeCommentId: message!.id, retryReason: "issue_continuation_needed" } };
    const [failed] = await db.insert(heartbeatRuns).values({ ...attempt, status: "failed", errorCode: "adapter_failed", finishedAt: new Date() }).returning();
    if (plan === "queued" || plan === "scheduled_retry") {
      await db.insert(heartbeatRuns).values({ ...attempt, status: plan, retryOfRunId: failed!.id,
        scheduledRetryAt: plan === "scheduled_retry" ? new Date(Date.now() + 60_000) : null });
    } else if (plan === "input only") {
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", status: "deferred_issue_execution",
        payload: { issueId, commentId: message!.id, preDispatchInputOnly: true } });
    }

    // The plan can be committed between the failed attempt and the notice. The recovery action still belongs in history.
    const updated = await recoveryService(db, { enqueueWakeup: async () => null }).escalateStrandedAssignedIssue({
      issue: issue!, previousStatus: "in_progress", latestRun: failed!, notice: buildNoRunningExecutionNoticeSeed({ status: "in_progress" }),
    });
    expect(updated).toMatchObject({ id: issueId, status: "blocked" });
    expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
      .toMatchObject([{ attemptCount: 1, evidence: { latestRunId: failed!.id } }]);
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(comments.find(row => row.id === earlier!.id)).toMatchObject({ body: "Earlier notice.", deletedAt: null });
    const added = comments.filter(row => row.id !== earlier!.id && row.id !== message!.id);
    if (plan === "queued" || plan === "scheduled_retry") expect(added).toEqual([]);
    else expect(added).toMatchObject([{ authorType: "system", metadata: { sourceRunId: failed!.id },
      body: "Paperclip tried to continue this task again, but it still could not continue. Press Retry to start it again from the saved work." }]);
  });
});
