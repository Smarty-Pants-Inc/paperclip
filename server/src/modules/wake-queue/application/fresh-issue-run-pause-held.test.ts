import { describe, expect, it, vi } from "vitest";
import { createFreshIssueRunAdmission, type FreshIssueRunStore } from "./fresh-issue-run.js";

// Fork-owned: a pass that reconsiders a person's saved receipt (the pause-lifted or reconciler pass) can reach the
// task's admission lock after a subtree pause committed. Under that lock the receipt is held by the pause, so
// nothing is admitted: no run starts during the pause with the receipt's input, and the receipt waits.
describe("fresh issue run admission and a receipt the pause holds", () => {
  function store(pauseHeldWakeIds: string[]) {
    const insertQueuedRun = vi.fn(async () => ({ id: "run-1" }));
    const saveReceipt = vi.fn(async () => ({ id: "wake-new" }));
    const fake: FreshIssueRunStore<{ id: string }> = {
      saveReceipt,
      readCommentCandidates: async () => ({ handoffAgentId: null, candidates: [], pauseHeldWakeIds }),
      readUndeliveredLegacyCommentIds: async (_issueId, _agentId, ids) => ids,
      notifyRunMilestones: async () => undefined,
      insertQueuedRun,
      bindReceipts: async () => undefined,
    };
    return { fake, insertQueuedRun, saveReceipt };
  }

  const input = (executionWaitRequestId?: string) => ({
    receipt: { agentId: "agent-1", source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: "issue-1", commentId: "comment-1" }, requestedByActorType: "user", requestedByActorId: "alice",
      idempotencyKey: null },
    issue: { id: "issue-1", assigneeAgentId: "agent-1", isConversation: false },
    ...(executionWaitRequestId ? { executionWaitRequestId } : {}),
    ownsReconstructionContinuation: false,
    contextSnapshot: { issueId: "issue-1", wakeCommentIds: ["comment-1"], wakeCommentId: "comment-1" },
    resolveSessionIdBefore: async () => null,
    continuationAttempt: 0,
    explicitContinuationRunId: null,
    retryOfRunId: null,
    reconciledSourceRunId: null,
    reconciledRestoreRetryCount: null,
    resolveResponsibleUserId: async () => "alice",
    recordContinuationDelivery: async () => undefined,
  });

  it("admits nothing when the reconsidered receipt is held by a pause under the lock", async () => {
    const { fake, insertQueuedRun, saveReceipt } = store(["receipt-1"]);
    const run = await createFreshIssueRunAdmission(fake)(input("receipt-1"));
    expect(run).toBeUndefined();
    expect(insertQueuedRun).not.toHaveBeenCalled();
    expect(saveReceipt).not.toHaveBeenCalled();
  });

  it("admits as before when the reconsidered receipt is not held", async () => {
    const { fake, insertQueuedRun } = store(["another-receipt"]);
    const run = await createFreshIssueRunAdmission(fake)(input("receipt-1"));
    expect(run).toEqual({ id: "run-1" });
    expect(insertQueuedRun).toHaveBeenCalledTimes(1);
  });
});
