import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, costEvents, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, projects,
  completionContracts, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, nativeRunResults,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { verifyIssueMonitorWake } from "../services/issue-monitors.js";
import { budgetService } from "../services/budgets.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerScheduledWork } from "../services/scheduled-work.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

describe("checks booked before a task was blocked", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, peer: ReturnType<typeof createDb>;
  beforeAll(async () => {
    postgres = await startEmbeddedPostgresTestDatabase("blocked-checks-");
    db = createDb(postgres.connectionString);
    peer = createDb(postgres.connectionString);
    await db.insert(authUsers).values({ id: "local-board", email: "board@example.test", name: "Test board",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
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
    await db.insert(companyMemberships).values({ companyId, principalId: "local-board", principalType: "user",
      status: "active", membershipRole: "member" });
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

  it.each(["due", "manual", "timeout"] as const)("keeps the person's original request during a %s check without dependencies", async mode => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 60_000);
    const { issueId, read } = await task(1, at);
    await db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, issueId));
    const unblockDescriptor = { owner: "board" as const, action: "Approve the text" };
    const blockedTransitionAt = new Date();
    await db.update(issues).set({ unblockDescriptor, blockedTransitionAt,
      ...(mode === "timeout" ? { executionPolicy: { monitor: {
        nextCheckAt: at.toISOString(), timeoutAt: new Date(+at + 1000).toISOString(), scheduledBy: "assignee",
      } } } : {}),
    }).where(eq(issues.id, issueId));
    const server = heartbeatService(db);
    if (mode === "manual") {
      expect(await server.triggerIssueMonitor(issueId, { actorType: "user", actorId: "local-board" }))
        .toMatchObject({ outcome: "triggered" });
    } else {
      const tick = await server.tickIssueMonitors();
      // Recovery consumes an exhausted check separately from an ordinary trigger.
      expect(tick.triggered).toBe(mode === "timeout" ? 0 : 1);
    }
    await server.drainActiveRunExecutions();
    expect(await db.select().from(heartbeatRuns)).toMatchObject([{ status: "succeeded" }]);
    expect(await read()).toMatchObject({ status: "blocked", checkoutRunId: null, unblockDescriptor,
      blockedTransitionAt, monitorNextCheckAt: null });
  });

  it("sends one verified status-only recovery when the check expires during a pause with open dependencies", async () => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 30_000);
    const { issueId, agentId, read } = await task(1, at);
    const timeoutAt = new Date(+at + 1000);
    await db.update(issues).set({ executionPolicy: { monitor: { nextCheckAt: at.toISOString(),
      timeoutAt: timeoutAt.toISOString(), scheduledBy: "assignee", recoveryPolicy: "wake_owner" } } })
      .where(eq(issues.id, issueId));
    await db.update(agents).set({ status: "paused", lifecycleHolds: ["manual"] });
    const server = heartbeatService(db);
    expect((await server.tickIssueMonitors(timeoutAt)).triggered).toBe(0);
    expect((await read()).monitorNextCheckAt).toEqual(at);
    await db.update(agents).set({ status: "active", lifecycleHolds: [] });
    await server.tickIssueMonitors();
    await server.drainActiveRunExecutions();
    expect(await db.select().from(heartbeatRuns)).toMatchObject([{ status: "succeeded", agentId,
      contextSnapshot: { wakeReason: "issue_monitor_recovery", recoveryIntent: "status_only",
        allowDeliverableWork: false, clearReason: "timeout_exceeded" } }]);
    expect(await read()).toMatchObject({ status: "blocked", monitorNextCheckAt: null });
    expect((await server.tickIssueMonitors()).triggered).toBe(0);
  });

  it.each(["person", "agent", "notice alone"] as const)(
    "only a person's request turns a waiting expiry notice into ordinary work: %s", async sender => {
      const { task } = await fixture();
      const at = new Date(Date.now() - 60_000);
      const { issueId, companyId, agentId } = await task(1, at);
      await db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, issueId));
      await db.update(issues).set({ executionPolicy: { monitor: {
        nextCheckAt: at.toISOString(), timeoutAt: new Date(+at + 1000).toISOString(),
        scheduledBy: "assignee", recoveryPolicy: "wake_owner",
      } } }).where(eq(issues.id, issueId));
      const dir = await mkdtemp(path.join(tmpdir(), "expiry-retry-"));
      const routes = (runId?: string) => {
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = runId
            ? { type: "agent", source: "agent_jwt", companyId, agentId, runId, onBehalfOfUserId: "local-board",
                onBehalfOfMemberships: [{ companyId, membershipRole: "member", status: "active" }] }
            : { type: "board", source: "local_implicit", userId: "local-board", isInstanceAdmin: true, companyIds: [companyId] };
          next();
        });
        app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(dir))));
        app.use(errorHandler);
        return request(app);
      };
      const server = heartbeatService(db);
      const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      try {
        await db.update(agents).set({ adapterConfig: { command: process.execPath, cwd: dir, args: ["-e", `
          const fs = require("node:fs");
          if (!fs.existsSync("first")) { fs.writeFileSync("first", ""); process.exit(1); }
          const watcher = fs.watch(".", () => { if (fs.existsSync("release")) watcher.close(); });
          fs.writeFileSync(process.env.PAPERCLIP_RUN_ID, "");
          if (fs.existsSync("release")) watcher.close();
        `] } }).where(eq(agents.id, agentId));
        await server.tickIssueMonitors();
        await server.drainActiveRunExecutions();
        const [failed] = await runs();
        expect(failed).toMatchObject({ status: "failed", contextSnapshot: { source: "issue.monitor.recovery" } });
        expect((await server.scheduleBoundedRetry(failed.id)).outcome).toBe("scheduled");
        const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, failed.id));
        expect(retry.contextSnapshot?.recoveryIntent).toBe("status_only");
        const url = `/api/issues/${issueId}`;
        let commentId: string | undefined;
        if (sender === "person") {
          const reply = await routes().post(url + "/comments").send({ body: "Please write the report now." }).expect(201);
          commentId = reply.body.id;
        } else if (sender === "agent") {
          const [peer] = await db.insert(agents).values({ companyId, name: "Peer", status: "active", adapterType: "process" }).returning();
          const [note] = await db.insert(issueComments).values({
            companyId, issueId, authorType: "agent", authorAgentId: peer.id, body: "Please write the report now.",
          }).returning();
          commentId = note.id;
          await server.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
            requestedByActorType: "agent", requestedByActorId: peer.id, payload: { issueId, commentId, mutation: "comment" },
            contextSnapshot: { issueId, commentId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented" } });
        }
        if (commentId) await expect.poll(async () => (await server.getRun(retry.id))?.contextSnapshot?.wakeCommentIds)
          .toEqual([commentId]);
        const due = new Date(Date.now() + 3_600_000);
        await server.promoteDueScheduledRetries(due);
        await server.resumeQueuedRuns();
        await expect.poll(() => existsSync(path.join(dir, retry.id)), { timeout: 15_000 }).toBe(true);
        const live = (await server.getRun(retry.id))!;
        const http = routes(retry.id);
        const saved = await http.put(url + "/documents/report").send({ title: "Report", format: "markdown", body: "# Report" });
        if (sender === "person") {
          expect(saved.status, saved.body.error).toBe(201);
          for (const key of ["recoveryIntent", "allowDeliverableWork", "allowDocumentUpdates", "resumeRequiresNormalModel"]) {
            expect(live.contextSnapshot).not.toHaveProperty(key);
          }
          await http.patch(url).send({ status: "done", comment: "Report saved." }).expect(200);
        } else {
          expect(saved.status).toBe(403);
          expect(saved.body.error).toContain("Status-only recovery");
          expect(live.contextSnapshot).toMatchObject({
            recoveryIntent: "status_only", allowDeliverableWork: false, allowDocumentUpdates: false, resumeRequiresNormalModel: true,
          });
        }
        await writeFile(path.join(dir, "release"), "");
        await server.drainActiveRunExecutions();
        expect((await server.promoteDueScheduledRetries(due)).promoted).toBe(0);
        await server.resumeQueuedRuns();
        await server.drainActiveRunExecutions();
        if (commentId) expect((await runs()).filter(r => r.contextSnapshot?.wakeCommentId === commentId)
          .map(r => r.id)).toEqual([retry.id]);
      } finally {
        await writeFile(path.join(dir, "release"), "");
        await server.drainActiveRunExecutions();
        await rm(dir, { recursive: true, force: true });
      }
    }, 60_000);

  it("refuses a recovery lookalike without the scheduler's claim guard", async () => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 60_000);
    const { issueId, agentId } = await task(1, at);
    await db.update(issues).set({ monitorWakeRequestedAt: new Date() }).where(eq(issues.id, issueId));
    const nextCheckAt = at.toISOString();
    const wake = await heartbeatService(db).wakeup(agentId, {
      source: "on_demand", reason: "issue_monitor_recovery", triggerDetail: "manual",
      payload: { issueId, nextCheckAt },
      contextSnapshot: { issueId, nextCheckAt, source: "issue.monitor.recovery", wakeReason: "issue_monitor_recovery",
        recoveryIntent: "status_only", allowDeliverableWork: false, allowDocumentUpdates: false },
    });
    expect(wake).toBeNull();
    expect(await db.select().from(heartbeatRuns)).toHaveLength(0);
  });

  async function withMonitorWorker(check: (server: ReturnType<typeof heartbeatService>) => Promise<void>) {
    const server = heartbeatService(db);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      const { monitors } = registerScheduledWork(coordinator, {
        retryMs: 1000, canRun: () => true,
        tickIssueMonitors: () => server.tickIssueMonitors(), nextIssueMonitorAt: () => server.nextIssueMonitorAt(),
        tickAgentTimers: async () => {}, nextAgentTimerAt: async () => null,
        tickRoutines: async () => {}, nextRoutineRunAt: async () => null,
      });
      await monitors.ready;
      await expect.poll(() => monitors.reconciliationSnapshot().reconciled).toBe(true);
      await check(server);
    } finally {
      await coordinator.stop();
    }
    expect(errors).toEqual([]);
  }

  async function withBusyAgent(agentId: string, issueId: string, check: (server: ReturnType<typeof heartbeatService>,
      turnId: string, release: (failNext?: boolean) => Promise<void>) => Promise<void>) {
    const dir = await mkdtemp(path.join(tmpdir(), "monitor-busy-"));
    const release = path.join(dir, "release");
    const server = heartbeatService(db);
    try {
      await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
        adapterConfig: { command: process.execPath, cwd: dir, args: ["-e", `
        const fs = require("node:fs");
        if (fs.existsSync("release") && fs.readFileSync("release", "utf8") === "fail") process.exit(1);
        if (!fs.existsSync("release")) {
          const watcher = fs.watch(".", () => { if (fs.existsSync("release")) watcher.close(); });
          fs.writeFileSync("ready", "");
        }
      `] } }).where(eq(agents.id, agentId));
      const turn = await server.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "task_retry",
        requestedByActorType: "user", requestedByActorId: "local-board", payload: { issueId }, contextSnapshot: { issueId } });
      expect(turn?.id).toBeTruthy();
      await expect.poll(() => existsSync(path.join(dir, "ready")), { timeout: 10_000 }).toBe(true);
      await check(server, turn!.id, (failNext = false) => writeFile(release, failNext ? "fail" : ""));
    } finally {
      await writeFile(release, "");
      await server.drainActiveRunExecutions();
      await rm(dir, { recursive: true, force: true });
    }
  }

  it("does not consume a check by joining it to an already running Retry after release", async () => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 60_000);
    const { agentId, issueId, read } = await task(1, at);
    // The restored task was checked out by the retry before the timer worker started.
    await db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, issueId));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    await withBusyAgent(agentId, issueId, async (_server, turnId, release) => {
      await withMonitorWorker(async worker => {
        expect(await worker.nextIssueMonitorAt()).toBeNull();
        expect(await read()).toMatchObject({ monitorNextCheckAt: at, monitorAttemptCount: 0 });
        await release();
        await expect.poll(async () => (await read()).monitorNextCheckAt, { timeout: 15_000 }).toBeNull();
        const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due"));
        expect(wakes).toHaveLength(1);
        expect(wakes[0].runId).not.toBe(turnId);
      });
    });
  });

  it.each([false, true])("does not merge a check into a queued answer (open dependency: %s)", async dependency => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 60_000);
    const { agentId, issueId, companyId, read } = await task(1, at);
    if (!dependency) await db.delete(issueRelations).where(eq(issueRelations.relatedIssueId, issueId));
    const unblockDescriptor = { owner: "board" as const, action: "Approve the text" };
    await db.update(issues).set({ unblockDescriptor, blockedTransitionAt: new Date() }).where(eq(issues.id, issueId));
    const [other] = await db.insert(issues).values({
      companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId,
    }).returning();
    await withBusyAgent(agentId, other.id, async (server, _turnId, release) => {
      const [comment] = await db.insert(issueComments).values({
        companyId, issueId, authorType: "user", authorUserId: "local-board", body: "Approved, go ahead.",
      }).returning();
      const answer = await server.wakeup(agentId, {
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: "local-board", payload: { issueId, commentId: comment.id },
        contextSnapshot: { issueId, commentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" },
      });
      expect(answer?.id).toBeTruthy();
      await server.tickIssueMonitors();
      const [queued] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, answer!.id));
      expect(queued).toMatchObject({ status: "queued", contextSnapshot: {
        source: "issue.comment", wakeReason: "issue_commented", commentId: comment.id,
      } });
      expect(await read()).toMatchObject({ status: "blocked", unblockDescriptor, monitorNextCheckAt: at });
      await release();
      await expect.poll(async () => (await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, answer!.id)))[0].status, { timeout: 15_000 }).toBe("succeeded");
      await server.drainActiveRunExecutions();
      expect(await read()).toMatchObject(dependency
        ? { status: "blocked", unblockDescriptor }
        : { status: "in_progress", unblockDescriptor: null });
      const later = new Date(Date.now() + 60_000);
      expect((await server.tickIssueMonitors(later)).triggered).toBe(1);
      expect((await server.tickIssueMonitors(later)).triggered).toBe(0);
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due")))
        .toMatchObject([{ agentId, payload: { issueId } }]);
    });
  });

  // Stand in only for the provider handoff. The queued context, retry
  // parent, original monitor receipt and task state all come from the server.
  async function followUpInNativeTurn(runId: string, issueId: string) {
    const [run] = await db.update(heartbeatRuns).set({
      status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(),
    }).where(eq(heartbeatRuns.id, runId)).returning();
    await db.update(agents).set({ status: "running" }).where(eq(agents.id, run.agentId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const authority = new PaperclipRunnerToolAuthority(db, { runId, issueId, companyId: run.companyId, agentId: run.agentId });
    const nextCheckAt = new Date(Date.now() + 120_000).toISOString();
    try {
      expect(await authority.execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: {
        idempotencyKey: "next", monitor: { nextCheckAt, notes: "Still deploying." },
      } })).toMatchObject({ status: "blocked", monitor: { status: "scheduled", nextCheckAt, attemptCount: 1 } });
    } finally {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    }
  }

  it.each(["automatic", "manual"])("keeps the %s check's booking right across a server retry", async mode => {
    const { task } = await fixture();
    const { agentId, issueId, read } = await task(1, new Date(Date.now() - 60_000));
    await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", "process.exit(1)"],
      cwd: process.cwd() } }).where(eq(agents.id, agentId));
    const server = heartbeatService(db);
    if (mode === "manual") await server.triggerIssueMonitor(issueId, { actorType: "user", actorId: "local-board" });
    else await server.tickIssueMonitors();
    await server.drainActiveRunExecutions();
    const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
    expect(failed.status).toBe("failed");
    const retry = await server.scheduleBoundedRetry(failed.id);
    expect(retry.outcome).toBe("scheduled");
    const [scheduled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, failed.id));
    expect(scheduled.contextSnapshot).toMatchObject({ source: "issue.monitor", wakeReason: "transient_failure_retry",
      monitorWakeupRequestId: failed.wakeupRequestId });
    await followUpInNativeTurn(scheduled.id, issueId);
    expect((await read()).monitorNextCheckAt).not.toBeNull();
  });

  async function joinComment(server: ReturnType<typeof heartbeatService>, companyId: string, agentId: string, issueId: string) {
    const [comment] = await db.insert(issueComments).values({
      companyId, issueId, authorType: "user", authorUserId: "local-board", body: "Any news?",
    }).returning();
    await server.wakeup(agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: "local-board", payload: { issueId, commentId: comment.id },
      contextSnapshot: { issueId, commentId: comment.id, source: "issue.comment", wakeReason: "issue_commented" },
    });
    return comment;
  }

  it.each(["ordinary", "joined comment", "agent pause", "task pause", "expired"] as const)(
    "keeps the original check through a provider wait: %s", async mode => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 60_000);
    const { agentId, issueId, companyId, read } = await task(1, at);
    const joined = mode === "joined comment";
    const expired = mode === "expired";
    if (expired) await db.update(issues).set({ executionPolicy: { monitor: {
      nextCheckAt: at.toISOString(), timeoutAt: new Date(+at + 1000).toISOString(),
      scheduledBy: "assignee", recoveryPolicy: "wake_owner",
    } } }).where(eq(issues.id, issueId));
    const [other] = await db.insert(issues).values({
      companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId,
    }).returning();
    await withBusyAgent(agentId, other.id, async (server, busyId, release) => {
      await server.tickIssueMonitors();
      const [wake] = await db.select().from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.reason, expired ? "issue_monitor_recovery" : "issue_monitor_due"));
      expect(wake.runId).toBeTruthy();
      if (joined) await joinComment(server, companyId, agentId, issueId);

      // A usage limit reported on earlier work prevents this turn from starting.
      const retryAt = new Date(Date.now() + 120_000).toISOString();
      await db.insert(heartbeatRuns).values({
        companyId, agentId, issueId: other.id, scopeKind: "issue", invocationSource: "assignment", triggerDetail: "system",
        contextSnapshot: { issueId: other.id }, status: "failed", startedAt: new Date(), finishedAt: new Date(),
        errorCode: "native_provider_usage_limit", resultJson: { providerFailure: {
          schema: "paperclip.provider-failure.v1", provider: "anthropic", phase: "turn", category: "rate_limit",
          message: "Usage limit reached", retryability: "requires_action", retryAt,
        } },
      });
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, other.id));
      await server.cancelRun(busyId);
      await server.resumeQueuedRuns();
      await server.drainActiveRunExecutions();
      const [held] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.runId!));
      expect(held).toMatchObject({ status: "cancelled", errorCode: "provider_limit_wait" });
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))
        .toMatchObject([{ status: "cancelled" }]);
      const retries = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, held.id));
      expect(retries).toMatchObject([{ status: "scheduled_retry", contextSnapshot: {
        source: expired ? "issue.monitor.recovery" : joined ? "issue.comment" : "issue.monitor", monitorWakeupRequestId: wake.id,
      } }]);
      const [retry] = retries;
      const verify = () => verifyIssueMonitorWake(db, {
        companyId, issueId, agentId, runId: retry.id, contextSnapshot: retry.contextSnapshot, wakeupRequestId: retry.wakeupRequestId,
      });
      expect(await verify()).toBe(true);
      // A stop or evidence of work having started is not a resource wait.
      for (const evidence of [{ cancellation: { source: "user" } },
        { executionRecovery: { kind: "ai_connection_wait", providerWorkStarted: true } }]) {
        await db.update(heartbeatRuns).set({ resultJson: { ...held.resultJson, ...evidence } }).where(eq(heartbeatRuns.id, held.id));
        expect(await verify()).toBe(false);
      }
      await db.update(heartbeatRuns).set({ resultJson: held.resultJson }).where(eq(heartbeatRuns.id, held.id));
      // A later success on the same account clears the usage limit.
      await db.insert(heartbeatRuns).values({
        companyId, agentId, issueId: other.id, scopeKind: "issue", invocationSource: "assignment", triggerDetail: "system",
        contextSnapshot: { issueId: other.id }, status: "succeeded", startedAt: new Date(), finishedAt: new Date(),
      });
      const due = new Date(Date.now() + 3_600_000);
      if (mode === "agent pause" || mode === "task pause") {
        const tree = issueTreeControlService(db);
        const actor = { actorType: "user", actorId: "local-board", userId: "local-board" } as const;
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = { type: "board", source: "local_implicit", userId: "local-board", isInstanceAdmin: true, companyIds: [companyId] };
          next();
        });
        app.use("/api", agentRoutes(db));
        const hold = mode === "task pause" ? await tree.createHold(companyId, issueId, { mode: "pause", actor }) : null;
        const worker = !hold ? configureAgentLifecycle(db, createLifecycleDriver(db, createPluginWorkerManager())) : null;
        if (worker) {
          onTestFinished(() => worker.stop());
          await request(app).post(`/api/agents/${agentId}/pause`).send({}).expect(200);
          await worker.process(agentId);
          expect((await db.select().from(agents).where(eq(agents.id, agentId)))[0].lifecycleState).toBe("paused");
        }
        expect((await server.promoteDueScheduledRetries(due)).promoted).toBe(0);
        const [pending] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retry.id));
        expect(pending).toMatchObject({ status: "scheduled_retry", startedAt: null, scheduledRetryAt: retry.scheduledRetryAt });
        const dispatch = createRunDispatch(db);
        expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBeNull();
        if (hold) await tree.releaseHold(companyId, issueId, hold.hold.id, { actor });
        else {
          await request(app).post(`/api/agents/${agentId}/resume`).send({}).expect(200);
          await worker!.process(agentId);
          expect((await db.select().from(agents).where(eq(agents.id, agentId)))[0].lifecycleState).toBe("ready");
        }
        expect(await dispatch.nextScheduledRetryAt({ cutoff: null })).toBe(retry.scheduledRetryAt!.getTime());
      }
      if (joined) {
        await followUpInNativeTurn(retry.id, issueId);
        expect((await read()).monitorNextCheckAt).not.toBeNull();
      } else {
        await release();
        expect((await server.promoteDueScheduledRetries(due)).promoted).toBe(1);
        await server.resumeQueuedRuns();
        await server.drainActiveRunExecutions();
        const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retry.id));
        expect(finished.status, finished.errorCode ?? "").toBe("succeeded");
        if (expired) expect(finished.contextSnapshot).toMatchObject({
          recoveryIntent: "status_only", allowDeliverableWork: false, allowDocumentUpdates: false,
        });
        expect((await server.promoteDueScheduledRetries(due)).promoted).toBe(0);
      }
      expect(await read()).toMatchObject({ status: "blocked", monitorAttemptCount: expired ? 0 : 1 });
    });
  });

  it.each(["direct", "retry", "wrong receipt"] as const)("a comment joining a queued check: %s", async mode => {
    const { task } = await fixture();
    const { agentId, issueId, companyId } = await task(1, new Date(Date.now() - 60_000));
    const [other] = await db.insert(issues).values({
      companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId,
    }).returning();
    await withBusyAgent(agentId, other.id, async (server, _busy, release) => {
      expect((await server.tickIssueMonitors()).triggered).toBe(1);
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due"));
      const comment = await joinComment(server, companyId, agentId, issueId);
      const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId));
      expect(runs).toMatchObject([{ id: wake.runId, status: "queued", contextSnapshot: {
        source: "issue.comment", wakeReason: "issue_commented", commentId: comment.id, monitorWakeupRequestId: wake.id,
      } }]);
      if (mode === "direct") return followUpInNativeTurn(runs[0].id, issueId);

      // Let the combined turn fail and promote its real bounded retry.
      await release(true);
      await expect.poll(async () => (await db.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runs[0].id)))[0].status, { timeout: 15_000 }).toBe("failed");
      await server.drainActiveRunExecutions();
      await release();
      expect((await server.scheduleBoundedRetry(runs[0].id)).outcome).toBe("scheduled");
      const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runs[0].id));
      expect(retry.contextSnapshot).toMatchObject({ source: "issue.comment", commentId: comment.id,
        dependencyBlockedInteraction: true, monitorWakeupRequestId: wake.id });
      if (mode === "wrong receipt") {
        await db.update(heartbeatRuns).set({ contextSnapshot: { ...retry.contextSnapshot, monitorWakeupRequestId: randomUUID() } })
          .where(eq(heartbeatRuns.id, retry.id));
      }
      const promoted = await server.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
      expect(promoted.promoted).toBe(mode === "retry" ? 1 : 0);
      await server.resumeQueuedRuns();
      await server.drainActiveRunExecutions();
      const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retry.id));
      expect(after.status).toBe(mode === "retry" ? "succeeded" : "cancelled");
    });
  });

  it("wakes the disarmed monitor worker when a project budget is raised", async () => {
    const { task } = await fixture();
    const at = new Date(Date.now() - 60_000);
    const { companyId, agentId, issueId, read } = await task(1, at);
    const [project] = await db.insert(projects).values({ companyId, name: "Deployment" }).returning();
    const projectId = project.id;
    await db.update(issues).set({ projectId }).where(eq(issues.id, issueId));
    await db.insert(costEvents).values({ companyId, agentId, projectId, provider: "fixture", biller: "fixture",
      billingType: "metered_api", model: "test", costCents: 500, occurredAt: new Date() });
    const budgets = budgetService(db);
    const limit = (amount: number) => budgets.upsertPolicy(companyId, {
      scopeType: "project", scopeId: projectId, amount, windowKind: "lifetime",
    }, "local-board");
    await limit(100);
    await withMonitorWorker(async server => {
      expect(await server.nextIssueMonitorAt()).toBeNull();
      expect((await read()).monitorNextCheckAt).toEqual(at);
      expect(await db.select().from(agentWakeupRequests)).toHaveLength(0);
      await limit(1000);
      await expect.poll(async () => (await read()).monitorNextCheckAt, { timeout: 15_000 }).toBeNull();
      expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.reason, "issue_monitor_due")))
        .toMatchObject([{ agentId, payload: { issueId } }]);
    });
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
