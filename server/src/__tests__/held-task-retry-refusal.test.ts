// Fork-only: keep real-server cases in small, independently shardable suites.
import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";
import { expect } from "vitest";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { describeHeldRetry, heldTest, registerDrainOrders, until, withFailure } from "./held-task-retry-fixture.js";

async function settleClock(server: Awaited<ReturnType<typeof startMaintenanceServer>>) {
  for (let step = 0; step < 60; step++) {
    if (server.proxy.pending === 0 && (await server.snapshot()).idle.active === 0) return server.settled(100);
    if (server.proxy.pending === 0) await server.advance(1_000);
    await delay(50);
  }
  return server.settled();
}

describeHeldRetry(() => {
  heldTest("backoff: Restore cannot revive a joined Retry after explicit Cancel", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ db, server, task, parent, backoff, hold, release, retry, read, runs, succeeded }) => {
      const view = async () => (await server.api<{ interruption: unknown }>("GET", `/issues/${task.id}`)).interruption;
      expect(await view()).toMatchObject({ state: "failed", canRetry: true });
      const scheduledId = await backoff();
      const pause = await hold();
      const id = await retry();
      expect(await read(id)).toMatchObject({ run_id: scheduledId, reason: "issue_tree_hold_active" });
      await hold(parent.id, "cancel");
      expect((await read(id)).issue).toBe("cancelled");
      await hold(parent.id, "restore");
      expect((await read(id)).issue).toBe("todo");
      expect(await read(id)).toMatchObject({ status: "cancelled", run_id: scheduledId });
      expect(await view()).not.toHaveProperty("retryWait.reason", "issue_tree_hold_active");
      await release(pause, false);
      await until("joined run settlement", async () => (await runs()).some(row => row.id === scheduledId &&
        ["cancelled", "failed", "succeeded"].includes(row.status)));
      expect((await runs()).find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
      expect(await view()).toMatchObject({ state: "failed", canRetry: true, retryWait: {
        reason: "board_cancelled_retry", message: expect.stringContaining("Press Retry"),
      } });
      // Exercise the real promotion path across a minute of deadlines without
      // sleeping. Only a new click can run, and it cannot reuse the cancelled row.
      const future = await createRunDispatch(db).promoteDueScheduledRetries({ now: new Date(Date.now() + 60_000), cutoff: null });
      expect(future.runIds).not.toContain(scheduledId);
      const again = await retry({ observedRunId: scheduledId });
      expect(again).not.toBe(id);
      const rows = await succeeded(again);
      expect(rows.find(row => row.id === scheduledId)).toMatchObject({ status: "cancelled", started_at: null });
    });
  }, 150_000);

  registerDrainOrders("explicit Cancel");

  for (const where of ["task", "parent"] as const) {
    heldTest(`parks an ordinary Retry under a subtree hold on the ${where} and runs it once after release`, async ({ databaseUrl, expect }) => {
      const server = await startMaintenanceServer(databaseUrl, { clock: true });
      const fixture = createDb(databaseUrl, { maxConnections: 1 });
      try {
        await settleClock(server);
        const company = await server.api<{ id: string }>("POST", "/companies", { name: "Held Retry" });
        await fixture.insert(authUsers).values({ id: "local-board", name: "Local operator", email: "held-retry-local@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
        await fixture.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner" }).onConflictDoNothing();
        const [agent] = await fixture.insert(agents).values({ companyId: company.id, name: "Held process", adapterType: "process", status: "idle", lifecycleState: "ready",
          adapterConfig: { command: process.execPath, args: ["-e", "console.log('held-retry-proof')"], cwd: process.cwd() },
          runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
        const [parent] = await fixture.insert(issues).values({ companyId: company.id, title: "Held parent", status: "todo", responsibleUserId: "local-board" }).returning();
        // Under a held parent, the hold is placed before the task exists, so the task is not one of its members.
        const parentHold = where === "parent"
          ? await server.api<{ hold: { id: string } }>("POST", `/issues/${parent!.id}/tree-holds`, { mode: "pause", reason: "Custody hold for the review" })
          : null;
        const [task] = await fixture.insert(issues).values({ companyId: company.id, title: "Held task", status: "todo", parentId: parent!.id,
          assigneeAgentId: agent!.id, responsibleUserId: "local-board" }).returning();
        const [source] = await fixture.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent!.id, issueId: task!.id, status: "failed", finishedAt: new Date(), responsibleUserId: "local-board", errorCode: "process_failed",
          contextSnapshot: { issueId: task!.id }, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
        const taskHold = parentHold
          ?? await server.api<{ hold: { id: string } }>("POST", `/issues/${task!.id}/tree-holds`, { mode: "pause", reason: "Custody hold for the review" });
        const holdRoot = where === "task" ? task! : parent!;
        await settleClock(server);

        // An ordinary Retry (no saved-work recovery to start) is accepted under the hold and waits on it.
        const retry = await server.api<{ accepted: boolean; requestId: string }>("POST", `/issues/${task!.id}/retry`, { observedRunId: source!.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        await settleClock(server);
        const [parked] = await fixture.$client`select status, run_id, payload->'executionWait'->>'reason' as reason from agent_wakeup_requests where id=${retry.requestId}`;
        expect(parked).toMatchObject({ status: "deferred_issue_execution", run_id: null, reason: "issue_tree_hold_active" });
        const view = await server.api<{ interruption: { canRetry: boolean; retryRefusal?: { code: string; message: string };
          retryWait?: { reason: string; message: string } } | null }>("GET", `/issues/${task!.id}`);
        expect(view.interruption?.retryRefusal).toBeUndefined();
        // The page names the hold the Retry waits on and says that release runs it.
        expect(view.interruption?.retryWait).toMatchObject({ reason: "issue_tree_hold_active" });
        expect(view.interruption!.retryWait!.message).toContain(where === "task"
          ? "(reason: Custody hold for the review) and runs once the hold is released"
          : "waits on a hold on a parent task and runs once that hold is released");
        if (where === "parent") expect(JSON.stringify(view)).not.toContain("Custody hold for the review");

        await server.api("POST", `/issues/${holdRoot.id}/tree-holds/${taskHold.hold.id}/release`, { reason: "Review done", metadata: { wakeAgents: false } });
        await server.realtime();
        let executed: Record<string, unknown> | undefined;
        for (let step = 0; step < 300; step++) {
          await delay(100);
          [executed] = await fixture.$client`select status, stdout_excerpt from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
          if (executed?.status === "succeeded") break;
        }
        await server.freeze();
        expect(executed, JSON.stringify(executed)).toMatchObject({ status: "succeeded", stdout_excerpt: expect.stringContaining("held-retry-proof") });
        const [count] = await fixture.$client`select count(*)::integer as count from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
        expect(count!.count).toBe(1);
      } finally { await server.stop(); await fixture.$client.end(); }
    }, 150_000);
  }
});
