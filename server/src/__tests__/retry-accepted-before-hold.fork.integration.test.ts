import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, heartbeatRuns } from "@paperclipai/db";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { idleWorkSnapshot } from "../services/task-admission.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { setupDeferredReceiptSuite, waitForReal } from "./helpers/deferred-execution-receipt-harness.js";

// Retry is refused while a task is on hold (held-task-retry-refusal.integration.test.ts). Here the order is the other
// one: Retry was accepted, and the hold came before the run could start. Real queue, PostgreSQL and process.
vi.setConfig({ testTimeout: 90_000 });

describe("a Retry accepted just before its task is put on hold", () => {
  const ctx = setupDeferredReceiptSuite();

  it("waits out the hold, refuses a second Retry meanwhile, and runs exactly once after the release", async () => {
    const f = await ctx.fixture(), tree = issueTreeControlService(ctx.db);
    const actor = { actorType: "user" as const, actorId: f.actorId, userId: f.actorId };
    const retry = () => requestTaskRetry({ db: ctx.db, companyId: f.companyId, issueId: f.issue.id, actorId: f.actorId,
      observedRunId: f.source.id, idempotencyKey: randomUUID() });
    const accepted = await retry();
    expect(accepted.requestId).toBeTruthy();
    const hold = await tree.createHold(f.companyId, f.issue.id, { mode: "pause", reason: "Wait for the review", actor });
    await expect(retry()).rejects.toMatchObject({ status: 409, details: { code: "task_retry_held" } });

    // Only now does the server look for work, so the hold is there first.
    await ctx.heartbeat.registerDeferredReceiptWork(ctx.coordinator, () => !ctx.drain).ready;
    await ctx.heartbeat.registerRunDispatchWork(ctx.coordinator, () => !ctx.drain).ready;
    await ctx.heartbeat.registerScheduledRetryCancellationWork(ctx.coordinator, () => !ctx.drain).ready;
    const wake = async () => (await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, accepted.requestId!)))[0]!;
    const retried = () => ctx.db.select().from(heartbeatRuns)
      .where(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${accepted.requestId}`);
    await waitForReal(async () => {
      expect((await wake()).payload?.executionWait).toMatchObject({ reason: "issue_tree_hold_active" });
    }, { timeout: 15_000 });
    await waitForReal(() => { expect(ctx.coordinator.nextWakeAt()).toBeNull(); expect(idleWorkSnapshot().active).toBe(0); }, { timeout: 40_000 });
    expect((await wake()).runId).toBeNull();
    expect(await retried()).toEqual([]);

    await tree.releaseHold(f.companyId, f.issue.id, hold.hold.id, { actor, reason: "Review done" });
    await waitForReal(async () => {
      const [run] = await retried();
      expect(run?.status, JSON.stringify({ error: run?.error, code: run?.errorCode, wake: await wake() })).toBe("succeeded");
      expect(run!.stdoutExcerpt).toContain("receipt-proof");
    }, { timeout: 40_000 });
    await ctx.finish(f.issue.id);
    await ctx.quiet();
    expect(await retried()).toHaveLength(1);
  });
});
