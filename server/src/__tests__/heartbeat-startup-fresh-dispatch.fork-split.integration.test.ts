import { randomUUID } from "node:crypto";
import { agents, agentWakeupRequests, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { beforeAll } from "vitest";
import { describeMaintenanceDatabase, maintenanceTest } from "./helpers/maintenance/routes-test-harness.js";
import { prepareMaintenanceRuntime } from "./helpers/maintenance/runtime-build.js";
import { startMaintenanceServer } from "./helpers/maintenance/server-harness.js";

// test-budget:allow-standalone-db: isolate two real server boots and their controller leases.
// The request process cannot start runs. The first controller pass
// has an empty run queue, but a paused agent's saved messages to reconcile.
describeMaintenanceDatabase("queued dispatch during controller startup", () => {
  beforeAll(prepareMaintenanceRuntime, 150_000);

  maintenanceTest("claims a new task while another agent's saved messages wait", async ({ databaseUrl, expect }) => {
    const db = createDb(databaseUrl, { maxConnections: 2 });
    let api: Awaited<ReturnType<typeof startMaintenanceServer>> | undefined;
    let controller: typeof api;
    try {
      api = await startMaintenanceServer(databaseUrl, { serverRole: "api" });
      const { id: companyId } = await api.api<{ id: string }>("POST", "/companies", { name: "Dispatch" });
      const user = "local-board";
      const paused = randomUUID(), ready = randomUUID(), oldIssue = randomUUID(), fresh = randomUUID();
      const processAgent = {
        companyId, adapterType: "process", role: "engineer",
        adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
      };
      await db.insert(agents).values([
        { ...processAgent, id: paused, name: "Paused", status: "paused", lifecycleState: "paused" },
        { ...processAgent, id: ready, name: "Available", status: "idle", lifecycleState: "ready" },
      ]);
      await db.insert(issues).values({ companyId, id: oldIssue, status: "in_progress", title: "Waiting",
        assigneeAgentId: paused, responsibleUserId: user });
      const finished = new Date(Date.now() - 120_000);
      await db.insert(heartbeatRuns).values({ companyId, agentId: paused, issueId: oldIssue, status: "succeeded",
        invocationSource: "on_demand", runtimeMode: "legacy", responsibleUserId: user, contextSnapshot: { issueId: oldIssue },
        createdAt: finished, startedAt: finished, finishedAt: finished, updatedAt: finished });
      const saved = new Date(Date.now() - 60_000);
      const ids = Array.from({ length: 600 }, () => randomUUID());
      await db.insert(issueComments).values(ids.map(id => ({ companyId, issueId: oldIssue, id, authorType: "user" as const,
        authorUserId: user, body: "Saved while paused", createdAt: saved, updatedAt: saved })));
      await db.insert(agentWakeupRequests).values(ids.map(commentId => ({
        companyId, agentId: paused, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: user,
        createdAt: saved, updatedAt: saved, requestedAt: saved,
        payload: { issueId: oldIssue, commentId, executionWait: { reason: "agent.not_invokable", trigger: "pause_lifted" },
          _paperclipWakeContext: { issueId: oldIssue, wakeCommentId: commentId, wakeCommentIds: [commentId],
            source: "issue.comment", wakeReason: "issue_commented" } },
      })));

      await db.insert(issues).values({ companyId, id: fresh, title: "Ready", status: "in_progress",
        assigneeAgentId: ready, responsibleUserId: user });
      controller = await startMaintenanceServer(databaseUrl, { serverRole: "controller" });
      // Reproduce the first arrival *after* the one-shot startup scan, not a row
      // waiting at boot. Observe the controller lease and recovery of the saved work.
      await expect.poll(async () => {
        const [row] = await db.$client`select exists (select 1 from controller_instances
          where dispatching_at <= clock_timestamp() - interval '2 seconds' and dispatch_lease_expires_at > clock_timestamp())
          and exists (select 1 from agent_wakeup_requests where company_id = ${companyId} and agent_id = ${paused}
            and updated_at > ${saved.toISOString()}::timestamptz) as ready`;
        return row?.ready;
      }, { timeout: 15_000 }).toBe(true);
      const runs = async () => [...await db.$client`select r.status, r.started_at is not null as claimed,
          extract(epoch from r.started_at - r.created_at) < 5 as timely, w.payload->>'commentId' as comment
        from heartbeat_runs r join agent_wakeup_requests w on w.company_id = r.company_id and w.id = r.wakeup_request_id
        where r.company_id = ${companyId} and r.issue_id = ${fresh}`];
      expect(await runs()).toEqual([]);
      const comment = await api.api<{ id: string }>("POST", `/issues/${fresh}/comments`, { body: "Start now" });
      await expect.poll(runs, { timeout: 5_000 }).toMatchObject([{ claimed: true, timely: true, comment: comment.id }]);
      await expect.poll(runs, { timeout: 15_000 }).toMatchObject([{ status: "succeeded" }]);
      const [waiting] = await db.$client`select count(*)::int as count from agent_wakeup_requests
        where company_id = ${companyId} and agent_id = ${paused} and status = 'deferred_issue_execution' and run_id is null`;
      expect(waiting?.count).toBe(ids.length);
    } finally {
      try { await controller?.stop(); } finally {
        try { await api?.stop(); } finally { await db.$client.end(); }
      }
    }
  }, 120_000);
});
