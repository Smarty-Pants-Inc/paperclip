// Fork-only: keep real-server cases in small, independently shardable suites.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { agents, authUsers, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";
import { expect } from "vitest";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "../services/heartbeat/run-terminal-statuses.js";
import { describeHeldRetry, heldTest, registerDrainOrders, until, withFailure } from "./held-task-retry-fixture.js";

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

  heldTest("explicit Cancel revokes a Retry admitted after its wake sweep", async ({ databaseUrl }) => {
    await withFailure(databaseUrl, "exit", async ({ sql, server, task, parent, retry, read, hold, release, finish, runs, gate, waiting, succeeded }) => {
      const pause = await hold();
      const first = await retry({ asOriginal: true });
      await finish();
      // Cancel's wake sweep commits, then logs each wake it revoked, before
      // it cancels the task. A second person clicks Retry in that gap.
      await sql.unsafe(`create trigger retry_release_gate before insert on activity_log
        for each row when (new.action='issue.tree_hold_wakeup_deferred') execute function held_retry_gate('13680445')`);
      const sweep = await gate(13680445);
      const [, late] = await Promise.all([
        hold(parent.id, "cancel"),
        waiting(13680445).then(async () => {
          expect(await read(first)).toMatchObject({ status: "cancelled", run_id: null });
          const id = await retry();
          expect(await read(id)).toMatchObject({ status: "deferred_issue_execution", run_id: null });
          expect((await read(id)).issue).not.toBe("cancelled");
          await sweep();
          return id;
        }),
      ]);
      expect(await read(late)).toMatchObject({ status: "cancelled", run_id: null, issue: "cancelled" });
      await hold(parent.id, "restore");
      await release(pause, false);
      const restored = await server.api<{ interruption: unknown }>("GET", `/issues/${task.id}`);
      expect(restored.interruption).toMatchObject({ canRetry: true, retryWait: { reason: "board_cancelled_retry" } });
      const fresh = await retry();
      await succeeded(fresh);
      expect((await runs()).filter(row => row.retry === late)).toHaveLength(0);
    });
  }, 150_000);

  for (const where of ["task", "parent"] as const) {
    heldTest(`parks an ordinary Retry under a subtree hold on the ${where} and runs it once after release`, async ({ databaseUrl, expect }) => {
      // The controller lease expires on PostgreSQL time. Don't advance the server clock past it.
      const server = await startMaintenanceServer(databaseUrl);
      const fixture = createDb(databaseUrl, { maxConnections: 1 });
      try {
        await server.settled(100);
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
        // Recovery schedules an automatic retry of an assigned task's failed run at once, and a
        // Retry then joins it. Hold the task before it has an assignee and a failed run.
        const [task] = await fixture.insert(issues).values({ companyId: company.id, title: "Held task", status: "todo", parentId: parent!.id,
          responsibleUserId: "local-board" }).returning();
        const taskHold = parentHold
          ?? await server.api<{ hold: { id: string } }>("POST", `/issues/${task!.id}/tree-holds`, { mode: "pause", reason: "Custody hold for the review" });
        await fixture.update(issues).set({ assigneeAgentId: agent!.id }).where(eq(issues.id, task!.id));
        const [source] = await fixture.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent!.id, issueId: task!.id, status: "failed", finishedAt: new Date(), responsibleUserId: "local-board", errorCode: "process_failed",
          contextSnapshot: { issueId: task!.id }, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).returning();
        const holdRoot = where === "task" ? task! : parent!;
        const [hold] = await fixture.$client`select status from issue_tree_holds
          where company_id=${company.id} and root_issue_id=${holdRoot.id} and id=${taskHold.hold.id}`;
        expect(hold?.status).toBe("active");

        // An ordinary Retry (no saved-work recovery to start) is accepted under the hold and waits on it.
        const retry = await server.api<{ accepted: boolean; requestId: string }>("POST", `/issues/${task!.id}/retry`, { observedRunId: source!.id, idempotencyKey: randomUUID() });
        expect(retry.accepted).toBe(true);
        let parked: Record<string, unknown> | undefined;
        await until(`Retry ${retry.requestId} parked on the hold`, async () => {
          [parked] = await fixture.$client`select status, run_id, payload->'executionWait'->>'reason' as reason
            from agent_wakeup_requests where id=${retry.requestId}`;
          return parked?.status === "deferred_issue_execution" && parked.run_id === null && parked.reason === "issue_tree_hold_active";
        });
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
        // Release hints the saved receipt worker, which can hold that hint for its 30 s reconstruction
        // interval after the click's own pass. Allow that bound, as the fixture's other release cases do.
        let executed: Record<string, unknown> | undefined;
        await until(`Retry ${retry.requestId} run outcome`, async () => {
          [executed] = await fixture.$client`select status, stdout_excerpt from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
          return (HEARTBEAT_RUN_TERMINAL_STATUSES as readonly unknown[]).includes(executed?.status);
        });
        expect(executed, JSON.stringify(executed)).toMatchObject({ status: "succeeded", stdout_excerpt: expect.stringContaining("held-retry-proof") });
        const [count] = await fixture.$client`select count(*)::integer as count from heartbeat_runs where context_snapshot->>'taskRetryRequestId'=${retry.requestId}`;
        expect(count!.count).toBe(1);
      } finally { await server.stop(); await fixture.$client.end(); }
    }, 150_000);
  }
});
