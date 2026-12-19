import { randomUUID } from "node:crypto";
import { agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { setupDeferredReceiptSuite, waitForReal } from "./helpers/deferred-execution-receipt-harness.js";

// The fork's board-hold refusal must not discard an ordinary Retry before the
// durable queue sees it. Neither accepting a click nor replaying it grants a run.
describe("Retry under a board pause", () => {
  const ctx = setupDeferredReceiptSuite();

  async function pauseChild() {
    const { db } = ctx;
    const { companyId, issue, source, actorId } = await ctx.fixture();
    const tree = issueTreeControlService(db);
    const actor = { actorType: "user" as const, actorId, userId: actorId };
    const [parent] = await db.insert(issues).values({ companyId, title: "Parent", status: "todo" }).returning();
    await db.update(issues).set({ parentId: parent.id }).where(eq(issues.id, issue.id));
    const pause = await tree.createHold(companyId, issue.id, {
      actor, mode: "pause", releasePolicy: { strategy: "manual", note: "leaf_pause" },
    });
    const input = { db, companyId, issueId: issue.id, actorId, observedRunId: source.id, idempotencyKey: randomUUID() };
    return { companyId, issue, source, parent, actor, tree, pause, retry: () => requestTaskRetry(input) };
  }

  it("parks one ordinary click and executes once on release without a separate wake", async () => {
    const { db, heartbeat, coordinator } = ctx;
    const { companyId, issue, source, actor, tree, pause, retry } = await pauseChild();
    await heartbeat.registerDeferredReceiptWork(coordinator, () => !ctx.drain).ready;
    await heartbeat.registerRunDispatchWork(coordinator, () => !ctx.drain).ready;
    await heartbeat.registerScheduledRetryCancellationWork(coordinator, () => !ctx.drain).ready;
    const first = await retry();
    expect(first.accepted).toBe(true);
    expect(first.requestId).toBeTruthy();
    expect((await retry()).requestId).toBe(first.requestId);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issue.id));
    await waitForReal(async () => {
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      expect(wakes).toMatchObject([{ id: first.requestId, status: "deferred_issue_execution", runId: null,
        requestedByActorId: actor.actorId, payload: { executionWait: { reason: "issue_tree_hold_active" } } }]);
    });
    expect((await runs()).map(run => run.id)).toEqual([source.id]);
    await tree.releaseHold(companyId, issue.id, pause.hold.id, { actor, metadata: { wakeAgents: false } });
    await waitForReal(async () => {
      const resumed = (await runs()).filter(run => run.id !== source.id);
      expect(resumed).toMatchObject([{ status: "succeeded", stdoutExcerpt: expect.stringContaining("receipt-proof"),
        contextSnapshot: { taskRetryRequestId: first.requestId } }]);
    }, { timeout: 40_000 });
    await ctx.finish(issue.id);
    await ctx.quiet();
    expect(await runs()).toHaveLength(2);
  }, 90_000);

  it.each(["unknown parent policy", "workspace recovery", "native session"])("keeps %s closed without a receipt", async kind => {
    const { db } = ctx;
    const { companyId, source, parent, actor, tree, retry } = await pauseChild();
    if (kind === "unknown parent policy") {
      await tree.createHold(companyId, parent.id, { mode: "pause", actor,
        releasePolicy: { strategy: "manual", note: "unrecognized" } });
    } else {
      await db.update(heartbeatRuns).set(kind === "native session"
        ? { runtimeMode: "native", nativeSessionId: randomUUID() }
        : { resultJson: { ...source.resultJson, workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" } } })
        .where(eq(heartbeatRuns.id, source.id));
    }
    await expect(retry()).rejects.toMatchObject({ status: 409, details: { code: "task_retry_held" } });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))).toHaveLength(0);
  });
});
