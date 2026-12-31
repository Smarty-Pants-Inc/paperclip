import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  completionContracts, heartbeatRuns, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

describe("checks booked before a task was blocked", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, peer: ReturnType<typeof createDb>;
  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("blocked-checks-");
    db = createDb(postgres.connectionString);
    peer = createDb(postgres.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await Promise.all([db, peer].map(client => heartbeatService(client).drainActiveRunExecutions()));
    await db.execute(sql`truncate table companies restart identity cascade`);
  });
  afterAll(async () => {
    await Promise.all([db?.$client.end(), peer?.$client.end()]);
    await postgres?.cleanup();
  });

  async function fixture() {
    const [company] = await db.insert(companies).values({
      name: "Checks", issuePrefix: "CHK", defaultResponsibleUserId: "local-board",
    }).returning();
    const companyId = company.id;
    const [blocker] = await db.insert(issues).values({ companyId, title: "Waiting for input", status: "todo" }).returning();
    async function task(index: number, at: Date | null) {
      const [agent] = await db.insert(agents).values({
        companyId, name: `Worker ${index}`, role: "engineer", status: "active", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e", ""], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      }).returning();
      const [issue] = await db.insert(issues).values({
        companyId, title: `Deployment ${index}`, assigneeAgentId: agent.id, status: at ? "blocked" : "in_progress",
        monitorNextCheckAt: at, monitorScheduledBy: at ? "assignee" : null,
        executionPolicy: at ? { monitor: { nextCheckAt: at.toISOString(), notes: "Check deploy", scheduledBy: "assignee" } } : null,
      }).returning();
      await db.insert(issueRelations).values({ companyId, issueId: blocker.id, relatedIssueId: issue.id, type: "blocks" });
      const read = async () => (await db.select().from(issues).where(eq(issues.id, issue.id)))[0]!;
      return { companyId, issueId: issue.id, agentId: agent.id, read };
    }
    return { task };
  }

  it("two servers racing the native booking's deadline wake just its owner and leave the dependency open", async () => {
    const { task } = await fixture();
    const { companyId, agentId, issueId, read } = await task(1, null);
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const nextCheckAt = new Date(Date.now() + 60_000);
    const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
    await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
      idempotencyKey: "schedule", monitor: { nextCheckAt: nextCheckAt.toISOString(), notes: "Check deploy" },
    } });
    expect((await read()).monitorNextCheckAt).toEqual(nextCheckAt);
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(), completionContractId: contractId })
      .where(eq(heartbeatRuns.id, runId));
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: randomUUID(), canonicalSha256: randomUUID(), schemaStatus: "accepted",
      resultJson: {
        result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked", summary: "Waiting for deployment.",
          completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [],
            remainingWork: [{ description: "Verify deployment", blocksCompletion: true }] },
          blocker: { owner: { kind: "external", name: "Deployment service" }, scope: "task_wide",
            reasonCode: "deployment_pending", unblockAction: "Wait for deployment." },
          evidence: [], verification: [], attentionRequests: [], artifacts: [] },
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed",
          reportedWorkDisposition: "blocked" },
      },
    });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", resultId });
    const settled = await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(settled?.phase).toBe("committed");
    expect(await read()).toMatchObject({ status: "blocked", monitorNextCheckAt: nextCheckAt });
    const servers = [heartbeatService(db), heartbeatService(peer)];
    expect(await servers[0].nextIssueMonitorAt()).toBe(nextCheckAt.getTime());
    expect((await servers[0].tickIssueMonitors(new Date(+nextCheckAt - 1))).checked).toBe(0);
    const ticks = await Promise.all(servers.map(server => server.tickIssueMonitors(nextCheckAt)));
    expect(ticks.map(tick => tick.triggered).sort()).toEqual([0, 1]);
    await Promise.all(servers.map(server => server.drainActiveRunExecutions()));
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due"));
    expect(wakes).toMatchObject([{ agentId, payload: { issueId } }]);
    expect(await read()).toMatchObject({ status: "blocked", monitorNextCheckAt: null, monitorAttemptCount: 1 });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wakes[0].runId!));
    expect(run.status).toBe("succeeded");
    expect(await servers[1].nextIssueMonitorAt()).toBeNull();
  });

  it("paces tied overdue checks across cold starts, with no duplicates or early future check", async () => {
    const { task } = await fixture();
    const overdue = new Date(Date.now() - 90_000);
    const pending = await Promise.all([1, 2, 3].map(index => task(index, overdue)));
    const later = new Date(Date.now() + 60_000);
    const future = await task(4, later);
    const sweep = () => Promise.all([db, peer].map(client => heartbeatService(client).tickIssueMonitors()));
    await expect.poll(async () => {
      await sweep();
      return (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due"))).length;
    }, { timeout: 20_000 }).toBe(pending.length);
    await sweep();
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due"))
      .orderBy(agentWakeupRequests.requestedAt);
    expect(wakes.map(wake => wake.agentId).sort()).toEqual(pending.map(owner => owner.agentId).sort());
    expect(new Set(wakes.map(wake => Math.floor(+wake.requestedAt / 1000))).size).toBe(pending.length);
    console.info("Overdue check dispatch times:", wakes.map(wake => wake.requestedAt.toISOString()));
    for (const owner of pending) expect(await owner.read()).toMatchObject({
      status: "blocked", monitorNextCheckAt: null, monitorAttemptCount: 1,
    });
    expect((await future.read()).monitorNextCheckAt).toEqual(later);
    expect(await heartbeatService(db).nextIssueMonitorAt()).toBe(+later);
  });

  it.each(["agent pause", "emergency stop", "person stop", "failed run"] as const)(
    "retains a due check through %s and releases it once", async hold => {
      const { task } = await fixture();
      const at = new Date(Date.now() - 60_000);
      const { companyId, agentId, issueId, read } = await task(1, at);
      const source = randomUUID();
      if (hold === "agent pause") {
        await db.update(agents).set({ status: "paused", lifecycleHolds: ["manual"] }).where(eq(agents.id, agentId));
      } else if (hold === "emergency stop") {
        await db.update(companies).set({ status: "paused", pauseReason: "emergency_stop", stoppedAt: new Date() });
      } else {
        await db.insert(heartbeatRuns).values({ id: source, companyId, agentId, issueId, scopeKind: "issue",
          status: hold === "failed run" ? "interrupted" : "cancelled", finishedAt: new Date(), contextSnapshot: { issueId },
          errorCode: hold === "failed run" ? "process_lost" : "cancelled",
          resultJson: hold === "person stop" ? { personStop: { requestedAt: new Date().toISOString(), userId: "local-board" } } : null });
        if (hold === "failed run") await db.insert(issueRecoveryActions).values({
          companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board",
          cause: "legacy_execution_requires_reconciliation", fingerprint: source, evidence: { runId: source },
          nextAction: "Inspect the interrupted execution.",
        });
      }
      const server = heartbeatService(db);
      expect((await server.tickIssueMonitors()).triggered).toBe(0);
      expect(await server.nextIssueMonitorAt()).toBeNull();
      expect(await read()).toMatchObject({ monitorNextCheckAt: at, monitorWakeRequestedAt: null, monitorAttemptCount: 0 });
      expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
      if (hold === "agent pause") await db.update(agents).set({ status: "active", lifecycleHolds: [] });
      if (hold === "emergency stop") await db.update(companies).set({ status: "active", pauseReason: null });
      if (hold === "person stop") await db.insert(heartbeatRuns).values({
        companyId, agentId, issueId, scopeKind: "issue", status: "succeeded", finishedAt: new Date(), contextSnapshot: { issueId },
      });
      if (hold === "failed run") await db.update(issueRecoveryActions).set({
        status: "resolved", outcome: "false_positive", resolvedAt: new Date(), updatedAt: new Date(),
      });
      expect((await server.tickIssueMonitors()).triggered).toBe(1);
      expect((await server.tickIssueMonitors()).triggered).toBe(0);
      expect(await read()).toMatchObject({ status: "blocked", monitorNextCheckAt: null, monitorAttemptCount: 1 });
    });
});
