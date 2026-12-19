import { randomUUID } from "node:crypto";
import { agentTaskSessions, agentWakeupRequests, heartbeatRuns, issues } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { buildHeartbeatRunStopMetadata } from "../services/heartbeat-stop-metadata.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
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
      actor, mode: "pause", reason: "Custody hold for the review", releasePolicy: { strategy: "manual", note: "leaf_pause" },
    });
    const input = { db, companyId, issueId: issue.id, actorId, observedRunId: source.id, idempotencyKey: randomUUID() };
    return { companyId, issue, source, parent, actor, tree, pause, input, retry: () => requestTaskRetry(input) };
  }

  it("parks one ordinary click and executes once on release without a separate wake", async () => {
    const { db, heartbeat, coordinator } = ctx;
    const { companyId, issue, source, actor, tree, pause, retry } = await pauseChild();
    const first = await retry();
    expect(first.accepted).toBe(true);
    expect(first.requestId).toBeTruthy();
    // POST /retry submits the saved receipt for admission before answering.
    // Observe that admission directly, then start the worker on the parked row.
    await heartbeat.resumeTaskRetry(companyId, first.requestId!);
    expect((await retry()).requestId).toBe(first.requestId);
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issue.id));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    expect(wakes).toMatchObject([{ id: first.requestId, status: "deferred_issue_execution", runId: null,
      requestedByActorId: actor.actorId, payload: { executionWait: { reason: "issue_tree_hold_active" } } }]);
    await heartbeat.registerDeferredReceiptWork(coordinator, () => !ctx.drain).ready;
    await heartbeat.registerRunDispatchWork(coordinator, () => !ctx.drain).ready;
    await heartbeat.registerScheduledRetryCancellationWork(coordinator, () => !ctx.drain).ready;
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

  it("recognizes the process dispatch and stop records without granting an automatic Retry", async () => {
    const { db } = ctx;
    const { issue, source, input, retry } = await pauseChild();
    const stop = buildHeartbeatRunStopMetadata({ adapterType: "process", outcome: "failed", errorCode: "setup_failed" });
    await db.update(heartbeatRuns).set({ errorCode: "setup_failed", runnerProfileJson: { adapterDispatch: { adapterType: "process" } },
      resultJson: { ...source.resultJson, ...stop } }).where(eq(heartbeatRuns.id, source.id));
    await expect(requestTaskRetry({ ...input, initiatedBy: "restart_recovery" })).rejects.toMatchObject({
      status: 409, details: { code: "task_retry_held" },
    });
    await expect(requestTaskRetry({ ...input, actorSource: "board_key" })).rejects.toMatchObject({
      status: 409, details: { code: "task_retry_held" },
    });
    expect(await taskInterruptionPresentation(db, issue)).toMatchObject({ canRetry: true, userAction: "resume" });
    expect((await retry()).accepted).toBe(true);
  });

  const protectedCases = ["unknown parent policy", "workspace recovery", "native session", "prior provider work",
    "retained session", "malformed bootstrap", "second pause", "provider started"];
  it.each(protectedCases)("keeps %s closed without a receipt", async kind => {
    const { db } = ctx;
    const { companyId, issue, source, parent, actor, tree, retry } = await pauseChild();
    if (kind === "unknown parent policy") {
      await tree.createHold(companyId, parent.id, { mode: "pause", actor,
        releasePolicy: { strategy: "manual", note: "unrecognized" } });
    } else if (kind === "second pause") {
      await tree.createHold(companyId, issue.id, { mode: "pause", actor });
    } else if (kind === "prior provider work") {
      await db.insert(heartbeatRuns).values({ companyId, issueId: issue.id, agentId: source.agentId,
        createdAt: new Date(source.createdAt.getTime() - 1_000), status: "succeeded", finishedAt: source.createdAt });
    } else if (kind === "retained session") {
      await db.insert(agentTaskSessions).values({ companyId, agentId: source.agentId, taskKey: issue.id, adapterType: "process" });
    } else {
      const patch = kind === "native session" ? { runtimeMode: "native", nativeSessionId: randomUUID() }
        : kind === "provider started" ? { resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }
        : kind === "malformed bootstrap" ? { resultJson: { executionRecovery: "bootstrap" } }
        : { resultJson: { ...source.resultJson, workspaceRestoreFailure: "restore_failed",
          workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1" } } };
      await db.update(heartbeatRuns).set(patch).where(eq(heartbeatRuns.id, source.id));
    }
    expect((await taskInterruptionPresentation(db, issue))?.retryRefusal?.code).toBe("task_retry_held");
    await expect(retry()).rejects.toMatchObject({ status: 409, details: { code: "task_retry_held" } });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))).toHaveLength(0);
  });
});
