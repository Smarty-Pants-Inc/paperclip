import { randomUUID } from "node:crypto";
import { agentWakeupRequests, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describe, it } from "vitest";
import { withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { stoppedMessagePostgres } from "./__tests__/stopped-message.js";
// A person stops a run, writes, and stops it again before it has ended. The message was written before the last Stop: it is not sent by itself.
// The run's mark keeps the first press, and the server's pass over waiting messages reads the run as a shortened row without any mark.
describe("a message between two presses of Stop", () => {
  const fixture = stoppedMessagePostgres("last-stop-bounds-message");

  /** Seconds before the run's end: the presses, and the message. */
  async function stopped(presses: number[], message: number, missed: number[] = []) {
    const { db, company, agent, check } = await fixture();
    const end = Date.now(), at = (seconds: number) => new Date(end - seconds * 1_000);
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Check March", status: "in_progress", assigneeAgentId: agent.id }).returning();
    const runId = randomUUID(), attemptId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company.id, agentId: agent.id, nativeIssueId: issue.id, runtimeMode: "native",
      status: "cancelled", finishedAt: at(0), processPid: 2_000_000_000, resultJson: { cancelledByActorType: "user", cancelledByUserId: "operator",
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId: company.id, issueId: issue.id, scope: "run",
          reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true, intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID() },
        personStop: { requestedAt: at(presses[0]!).toISOString(), userId: "operator" },
        personStopPresses: [...presses.map(seconds => [seconds, "finalization", null] as const), ...missed.map(seconds => [seconds, "turn", attemptId] as const)]
          .map(([seconds, target, attempt]) => ({ pressId: randomUUID(), requestId: null, userId: "operator", pressedAt: at(seconds).toISOString(), target, attemptId: attempt })),
        personStopAttempts: missed.length ? [{ companyId: company.id, turnId: "turn", attemptId, state: "no_turn" }] : [] } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId: company.id, issueId: issue.id, phase: "terminal_failure", failureCode: "native_retry_cancelled" });
    const [comment] = await db.insert(issueComments).values({ companyId: company.id, issueId: issue.id, authorType: "user", authorUserId: "operator",
      body: "Look at April too.", createdAt: at(message) }).returning();
    await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "on_demand", reason: "issue_execution_deferred",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: "operator",
      payload: withQueuedCommentIdsInWakePayload({ issueId: issue.id, commentId: comment.id, _paperclipWakeContext: { issueId: issue.id,
        wakeReason: "issue_commented", wakeCommentId: comment.id, wakeCommentIds: [comment.id] } }, [comment.id]) });
    return (row: "whole" | "shortened", starts: boolean) => check(runId, row, starts);
  }

  it.each(["whole", "shortened"] as const)("stays saved, looked at with the %s row", async row => {
    const look = await stopped([20, 5], 10);
    await look(row, false);
  });

  it.each(["whole", "shortened"] as const)("starts when it came after the last press, although the run ended later (%s row)", async row => {
    const look = await stopped([20, 5], 3);
    await look(row, true);
  });

  it.each(["whole", "shortened"] as const)("starts when only a press that missed came after it (%s row)", async row => {
    const look = await stopped([20], 10, [5]);
    await look(row, true);
  });
});
