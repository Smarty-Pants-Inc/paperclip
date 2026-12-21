import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, desc, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb,
  heartbeatRuns, issueRecoveryActions, issues, projects, projectWorkspaces,
} from "@paperclipai/db";
import { startRecoveryPostgres, recoveryPostgresSupport } from "../../__tests__/helpers/recovery-postgres.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { heartbeatService } from "../heartbeat.js";
import { instanceSettingsService } from "../instance-settings.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "./assigned-work-sweep.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "@paperclipai/db";

const SETUP_FAILURE_COMMAND = "exit 7";

describe.skipIf(!recoveryPostgresSupport.supported)("pre-provider setup failure board hold", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let source: string;
  let storage: ReturnType<typeof createStorageService>;

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-setup-hold-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    temporary = await startRecoveryPostgres("setup-hold-");
    db = createDb(temporary.connectionString);
    storage = createStorageService(createLocalDiskStorageProvider(join(home, "storage")));
    source = join(home, "source");
    execFileSync("git", ["init", "--initial-branch=main", source]);
    await writeFile(join(source, "README.md"), "source\n");
    execFileSync("git", ["-C", source, "add", "."]);
    execFileSync("git", ["-C", source, "commit", "-m", "init"], {
      env: { ...process.env, GIT_AUTHOR_NAME: "Test", GIT_AUTHOR_EMAIL: "test@example.com",
        GIT_COMMITTER_NAME: "Test", GIT_COMMITTER_EMAIL: "test@example.com" },
    });
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    vi.unstubAllEnvs();
    if (home) await rm(home, { recursive: true, force: true });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  async function seed() {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), projectId = randomUUID(), workspaceId = randomUUID();
    const now = new Date();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companies).values({ id: companyId, name: "Hold", issuePrefix: `H${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] }, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(projects).values({ id: projectId, companyId, name: "Project", status: "in_progress" });
    await db.insert(projectWorkspaces).values({ id: workspaceId, companyId, projectId, name: "Source", cwd: source, isPrimary: true });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, storage));
    return { companyId, userId, agentId, projectId, workspaceId, app };
  }

  async function createTask(f: Awaited<ReturnType<typeof seed>>, options: { provisionCommand: string }) {
    const created = await request(f.app).post(`/api/companies/${f.companyId}/issues`).send({
      title: "Task", status: "in_progress", assigneeAgentId: f.agentId, projectId: f.projectId, projectWorkspaceId: f.workspaceId,
      executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: {
        type: "git_worktree", baseRef: "main", branchTemplate: "task-{{issue.identifier}}",
        ...(options.provisionCommand ? { provisionCommand: options.provisionCommand } : {}),
      } },
    });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const issueId = created.body.id as string;
    let run: typeof heartbeatRuns.$inferSelect | undefined;
    for (let i = 0; i < 100; i++) {
      [run] = await db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, f.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      )).orderBy(desc(heartbeatRuns.createdAt)).limit(1);
      if (run) break;
      await new Promise(r => setTimeout(r, 50));
    }
    expect(run, "assignment queued a run").toBeTruthy();
    return { issueId, run: run! };
  }

  async function finishQueuedRun(hb: ReturnType<typeof heartbeatService>, companyId: string, runId: string) {
    await hb.resumeQueuedRuns();
    let current: typeof heartbeatRuns.$inferSelect | undefined;
    for (let i = 0; i < 300; i++) {
      [current] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      if (current && !["queued", "running", "scheduled_retry"].includes(current.status)) break;
      await new Promise(r => setTimeout(r, 50));
    }
    expect(current, "run reached a terminal state").toBeTruthy();
    await hb.waitForRunExecutionDrain(runId, { timeoutMs: 30_000 });
    await hb.drainActiveRunExecutions();
    return current!;
  }

  async function activeBoardHolds(issueId: string) {
    return db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.ownerType, "board"),
      inArray(issueRecoveryActions.status, ["active", "escalated"]),
    ));
  }

  async function issueRuns(companyId: string, issueId: string) {
    return db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
    )).orderBy(heartbeatRuns.createdAt);
  }

  async function ageIssueIntoRecovery(companyId: string, issueId: string, ageMs: number) {
    const old = new Date(Date.now() - ageMs);
    await db.update(heartbeatRuns).set({ finishedAt: old, createdAt: old, startedAt: old }).where(and(
      eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
    ));
    await db.update(issues).set({ updatedAt: old, createdAt: old }).where(eq(issues.id, issueId));
    await db.update(activityLog).set({ createdAt: old }).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityId, issueId),
      eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION),
    ));
  }

  async function recoveryPass(hb: ReturnType<typeof heartbeatService>, companyId: string, issueId: string) {
    await hb.reconcileStrandedAssignedIssues({ companyId, issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true });
    return hb.checkAssignedWorkInvariant({ companyId, issueId });
  }

  it("raises no board card while a pre-provider setup failure may continue automatically, and continues it once", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f, { provisionCommand: SETUP_FAILURE_COMMAND });
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    expect(await activeBoardHolds(issueId), "no board hold at release time").toHaveLength(0);
    const [afterFailure] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(afterFailure.status).toBe("in_progress");

    // The recovery pass runs after the 90s settling grace.
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    expect(await recoveryPass(hb, f.companyId, issueId)).toMatchObject({ outcome: "repaired" });
    expect(await activeBoardHolds(issueId)).toHaveLength(0);

    const runs = await issueRuns(f.companyId, issueId);
    expect(runs).toHaveLength(2);
    const continuation = runs.find(row => row.id !== run.id)!;
    expect(continuation.agentId).toBe(f.agentId);
    expect(continuation.contextSnapshot).toMatchObject({ wakeReason: "issue_continuation_needed", issueId });
    const wakeups = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      inArray(agentWakeupRequests.reason, ["issue_continuation_needed", "issue_assignment_recovery"]),
    ));
    expect(wakeups).toHaveLength(1);

    // Let the continuation finish, then a second pass does not create another.
    await finishQueuedRun(hb, f.companyId, continuation.id);
    await recoveryPass(hb, f.companyId, issueId);
    expect(await issueRuns(f.companyId, issueId)).toHaveLength(2);
    expect(await activeBoardHolds(issueId)).toHaveLength(0);
  });

  it("continues a second consecutive pre-provider setup failure under the existing cap without a card", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f, { provisionCommand: SETUP_FAILURE_COMMAND });
    await finishQueuedRun(hb, f.companyId, run.id);
    expect(await activeBoardHolds(issueId)).toHaveLength(0);
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    expect(await recoveryPass(hb, f.companyId, issueId)).toMatchObject({ outcome: "repaired" });

    const secondRun = (await issueRuns(f.companyId, issueId)).find(row => row.id !== run.id)!;
    expect(secondRun.contextSnapshot).toMatchObject({ wakeReason: "issue_continuation_needed" });
    const secondFailed = await finishQueuedRun(hb, f.companyId, secondRun.id);
    expect(secondFailed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await activeBoardHolds(issueId), "second failure stays under the cap").toHaveLength(0);

    // The next automatic continuation is spaced, not converted into a board card.
    await ageIssueIntoRecovery(f.companyId, issueId, 180_000);
    expect(await recoveryPass(hb, f.companyId, issueId)).toMatchObject({ outcome: "repaired" });
    expect(await activeBoardHolds(issueId)).toHaveLength(0);
    const runs = await issueRuns(f.companyId, issueId);
    const freshContinuations = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' is not null`,
    ));
    expect(runs.length + freshContinuations.length).toBeGreaterThanOrEqual(3);
    if (runs.length === 3) {
      expect(runs.at(-1)).toMatchObject({ agentId: f.agentId });
      expect(runs.at(-1).contextSnapshot).toMatchObject({ wakeReason: "issue_continuation_needed" });
    }
  });

  it("still raises the board card when the automatic continuation cap is reached", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f, { provisionCommand: SETUP_FAILURE_COMMAND });
    const attemptsAt = new Date(Date.now() - 2 * 60_000);
    await db.insert(activityLog).values(Array.from({ length: 6 }, () => ({
      companyId: f.companyId, actorType: "system", actorId: "system", agentId: f.agentId, runId: null,
      action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: issueId,
      details: { identifier: "H-cap", message: "continued", outcome: "pending", violation: "no_pending_path" },
      createdAt: attemptsAt,
    })));
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await activeBoardHolds(issueId)).toHaveLength(1);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue.status).toBe("blocked");
  });

  it("still raises the board card when a person's run fails setup before provider work", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f, { provisionCommand: SETUP_FAILURE_COMMAND });
    // The queued run is the person's Retry: explicit continuation, task_retry wake.
    const previousRunId = randomUUID();
    const retryRequestId = randomUUID();
    await db.update(heartbeatRuns).set({
      invocationSource: "on_demand",
      triggerDetail: "manual",
      contextSnapshot: { ...(run.contextSnapshot as Record<string, unknown>), wakeReason: "task_retry",
        taskRetryRequestId: retryRequestId,
        explicitUserContinuation: { previousRunId, taskRetryRequestId: retryRequestId } },
    }).where(eq(heartbeatRuns.id, run.id));
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await activeBoardHolds(issueId)).toHaveLength(1);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue.status).toBe("blocked");
  });

  it("keeps the board card for a setup failure after provider work started", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f, { provisionCommand: SETUP_FAILURE_COMMAND });
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    // Reset the release outcome, then record that this setup failure came after provider work.
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    await db.update(issues).set({ status: "in_progress", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({
      resultJson: { ...(failed.resultJson as Record<string, unknown>), executionRecovery: { kind: "bootstrap", providerWorkStarted: true } },
    }).where(eq(heartbeatRuns.id, run.id));
    const reconciliation = await hb.reconcileStrandedAssignedIssues({
      companyId: f.companyId, issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true,
    });
    expect(reconciliation.escalated).toBe(1);
    expect(await activeBoardHolds(issueId)).toHaveLength(1);
  });
});
