import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issueRecoveryActions, issues, projects, projectWorkspaces,
} from "@paperclipai/db";
import { startRecoveryPostgres, recoveryPostgresSupport } from "../../__tests__/helpers/recovery-postgres.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { PROVIDER_INPUT_ID_HOLDS_VALUE, PROVIDER_INPUT_NOT_SENT_CODES } from "../provider-input-redaction.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { requeueNativePreDispatchInput } from "../native-runtime/native-predispatch-input.js";
import { recoveryService } from "./service.js";
import { instanceSettingsService } from "../instance-settings.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "./assigned-work-sweep.js";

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

  async function createTask(f: Awaited<ReturnType<typeof seed>>, provisionCommand = SETUP_FAILURE_COMMAND) {
    const created = await request(f.app).post(`/api/companies/${f.companyId}/issues`).send({
      title: "Task", status: "in_progress", assigneeAgentId: f.agentId, projectId: f.projectId, projectWorkspaceId: f.workspaceId,
      executionWorkspaceSettings: { mode: "isolated_workspace", workspaceStrategy: {
        type: "git_worktree", baseRef: "main", branchTemplate: "task-{{issue.identifier}}",
        provisionCommand,
      } },
    });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const issueId = created.body.id as string;
    await expect.poll(() => issueRuns(f.companyId, issueId), { timeout: 10_000 }).toHaveLength(1);
    const [run] = await issueRuns(f.companyId, issueId);
    return { issueId, run: run! };
  }

  async function finishQueuedRun(hb: ReturnType<typeof heartbeatService>, companyId: string, runId: string) {
    await hb.resumeQueuedRuns();
    const read = async () => (await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))))[0]!;
    await expect.poll(async () => (await read()).finishedAt, { timeout: 30_000 }).not.toBeNull();
    await hb.waitForRunExecutionDrain(runId, { timeoutMs: 30_000 });
    await hb.drainActiveRunExecutions();
    return read();
  }

  async function activeBoardHolds(companyId: string, issueId: string) {
    return db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId),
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
    // Keep the original attempt order so the latest run is never chosen by a random UUID.
    const runs = await issueRuns(companyId, issueId);
    for (const [index, run] of runs.entries()) {
      const at = new Date(old.getTime() - (runs.length - index - 1) * 1_000);
      await db.update(heartbeatRuns).set({ finishedAt: at, createdAt: at, startedAt: at })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id)));
    }
    await db.update(issues).set({ updatedAt: old, createdAt: old }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    await db.update(activityLog).set({ createdAt: old }).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityId, issueId),
      eq(activityLog.action, ASSIGNED_WORK_CONTINUED_ACTION),
    ));
  }

  async function recoveryPass(hb: ReturnType<typeof heartbeatService>, companyId: string, issueId: string) {
    await hb.reconcileStrandedAssignedIssues({ companyId, issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true });
    expect(await activeBoardHolds(companyId, issueId), "no transient board handoff between the two sweeps").toHaveLength(0);
    return hb.checkAssignedWorkInvariant({ companyId, issueId });
  }

  it("raises no board card while a pre-provider setup failure may continue automatically, and continues it once", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    expect(await activeBoardHolds(f.companyId, issueId), "no board hold at release time").toHaveLength(0);
    const [afterFailure] = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, issueId)));
    expect(afterFailure.status).toBe("in_progress");

    // The recovery pass runs after the 90s settling grace.
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    expect(await recoveryPass(hb, f.companyId, issueId)).toMatchObject({ outcome: "repaired" });
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(0);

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
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(0);
  });

  it("continues a second consecutive pre-provider setup failure under the existing cap without a card", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    await finishQueuedRun(hb, f.companyId, run.id);
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(0);
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    expect(await recoveryPass(hb, f.companyId, issueId)).toMatchObject({ outcome: "repaired" });

    const secondRun = (await issueRuns(f.companyId, issueId)).find(row => row.id !== run.id)!;
    expect(secondRun.contextSnapshot).toMatchObject({ wakeReason: "issue_continuation_needed" });
    const secondFailed = await finishQueuedRun(hb, f.companyId, secondRun.id);
    expect(secondFailed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await activeBoardHolds(f.companyId, issueId), "second failure stays under the cap").toHaveLength(0);

    // The next automatic continuation is spaced, not converted into a board card.
    await ageIssueIntoRecovery(f.companyId, issueId, 180_000);
    expect(await recoveryPass(hb, f.companyId, issueId)).toMatchObject({ outcome: "repaired" });
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(0);
    const runs = await issueRuns(f.companyId, issueId);
    const freshContinuations = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' is not null`,
    ));
    expect(runs.length + freshContinuations.length).toBe(3);
    if (runs.length === 3) {
      expect(runs.at(-1)).toMatchObject({ agentId: f.agentId, contextSnapshot: { wakeReason: "issue_continuation_needed" } });
    }
    await hb.drainActiveRunExecutions();
  });

  it("keeps the blocked recovery path for a channel task the sweep otherwise leaves waiting for input", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    await db.update(issues).set({ originKind: "chat_channel" }).where(and(eq(issues.companyId, f.companyId), eq(issues.id, issueId)));
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    const [task] = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, issueId)));
    expect.soft(task.status).toBe("blocked");
    expect(await hb.checkAssignedWorkInvariant({ companyId: f.companyId, issueId })).toMatchObject({ outcome: "repaired" });
    expect(await issueRuns(f.companyId, issueId)).toHaveLength(2);
    await hb.drainActiveRunExecutions();
  });

  it("still raises the board card when the automatic continuation cap is reached", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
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
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
    const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, issueId)));
    expect(issue.status).toBe("blocked");
  });

  it("still admits a person's fresh Retry through the task route after setup failed", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    expect(await finishQueuedRun(hb, f.companyId, run.id)).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    const response = await request(f.app).post(`/api/issues/${issueId}/retry`).send({
      idempotencyKey: randomUUID(), observedRunId: run.id,
    });
    expect(response.status).toBe(202);
    await expect.poll(() => issueRuns(f.companyId, issueId), { timeout: 10_000 }).toHaveLength(2);
    const retry = (await issueRuns(f.companyId, issueId)).find(row => row.id !== run.id)!;
    expect(retry.contextSnapshot?.taskRetryRequestId).toBe(response.body.requestId);
    expect(await finishQueuedRun(hb, f.companyId, retry.id)).toMatchObject({ status: "succeeded" });
  });

  it("still raises the board card when a person's run fails setup before provider work", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    // The queued run is the person's Retry: explicit continuation, task_retry wake.
    const previousRunId = randomUUID();
    const retryRequestId = randomUUID();
    await db.update(heartbeatRuns).set({
      invocationSource: "on_demand",
      triggerDetail: "manual",
      contextSnapshot: { ...(run.contextSnapshot as Record<string, unknown>), wakeReason: "task_retry",
        taskRetryRequestId: retryRequestId,
        explicitUserContinuation: { previousRunId, taskRetryRequestId: retryRequestId } },
    }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, run.id)));
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
    const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.id, issueId)));
    expect(issue.status).toBe("blocked");
  });

  it("does not suppress the board handoff for a setup failure past the continuation window", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    await finishQueuedRun(hb, f.companyId, run.id);
    await ageIssueIntoRecovery(f.companyId, issueId, 8 * 24 * 60 * 60_000);
    const result = await hb.reconcileStrandedAssignedIssues({
      companyId: f.companyId, issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true,
    });
    expect(result.escalated).toBe(1);
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
  });

  it("checks the setup window even when assigned work runs before the stranded handoff", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    const scope = { companyId: f.companyId, issueId };
    await finishQueuedRun(hb, f.companyId, run.id);
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(0);
    await ageIssueIntoRecovery(f.companyId, issueId, 8 * 24 * 60 * 60_000);
    await hb.checkAssignedWorkInvariant(scope);
    await hb.drainActiveRunExecutions();
    expect((await issueRuns(f.companyId, issueId)).map(row => row.id)).toEqual([run.id]);
    await hb.reconcileStrandedAssignedIssues({ ...scope, skipExternalConversationSettlement: true, skipRelatedRecovery: true });
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
  });

  it("hands a refused provider input to the board at release and does not replay it", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    closeProcessRunAdmission();
    let task: Awaited<ReturnType<typeof createTask>>;
    try {
      task = await createTask(f, "exit 0");
      // The wake must carry the task ID. Register this test ID so the real
      // input builder refuses the unmaskable field before dispatch.
      await createRunOutputSecretStore(db).registerAll(f.companyId, task.run.id, [task.issueId]);
    } finally { resetProcessRunAdmissionForTests(); }
    const { issueId, run } = task;
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect({ status: failed.status, code: failed.errorCode, error: failed.error, recovery: failed.resultJson?.executionRecovery })
      .toMatchObject({ status: "failed", code: "setup_failed", error: PROVIDER_INPUT_ID_HOLDS_VALUE,
        recovery: { kind: "bootstrap", providerWorkStarted: false } });
    const holds = await activeBoardHolds(f.companyId, issueId);
    expect.soft(holds).toHaveLength(1);
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    await hb.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
    await hb.drainActiveRunExecutions();
    expect((await issueRuns(f.companyId, issueId)).map(row => row.id)).toEqual([run.id]);
    expect((await activeBoardHolds(f.companyId, issueId)).map(row => row.id)).toEqual(holds.map(row => row.id));
  });

  it("leaves an open continuation with a refused input for the stranded handoff", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    await finishQueuedRun(hb, f.companyId, run.id);
    const scope = { companyId: f.companyId, issueId };
    // A restart can leave the failed continuation open before release publishes its hold.
    await db.update(heartbeatRuns).set({ error: PROVIDER_INPUT_ID_HOLDS_VALUE,
      contextSnapshot: { issueId, wakeReason: "issue_continuation_needed" } }).where(eq(heartbeatRuns.id, run.id));
    await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
    await hb.checkAssignedWorkInvariant(scope);
    await hb.drainActiveRunExecutions();
    expect((await issueRuns(f.companyId, issueId)).map(row => row.id)).toEqual([run.id]);
    await hb.reconcileStrandedAssignedIssues({ ...scope, skipExternalConversationSettlement: true, skipRelatedRecovery: true });
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
  });

  it.each(["dns_failure", PROVIDER_INPUT_ID_HOLDS_VALUE, ...PROVIDER_INPUT_NOT_SENT_CODES])(
    "keeps the board handoff on ordinary reconciliation: %s", async reason => {
      const f = await seed();
      const hb = heartbeatService(db);
      const { issueId, run } = await createTask(f);
      const failed = await finishQueuedRun(hb, f.companyId, run.id);
      // Replay the stored setup evidence after release, before the second opt-in.
      await db.update(heartbeatRuns).set({ error: reason === "dns_failure" ? "Could not resolve hostname" : reason,
        resultJson: { executionRecovery: failed.resultJson?.executionRecovery,
          ...(reason === "dns_failure" ? { connectionFailure: { schemaVersion: 1, provider: "git", operation: "clone", reason } } : {}) },
      }).where(eq(heartbeatRuns.id, run.id));
      await ageIssueIntoRecovery(f.companyId, issueId, 120_000);
      const result = await hb.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId,
        skipExternalConversationSettlement: true, skipRelatedRecovery: true });
      expect(result.escalated).toBe(1);
      expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
      if (reason !== "dns_failure") {
        await hb.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
        await hb.drainActiveRunExecutions();
        expect((await issueRuns(f.companyId, issueId)).map(row => row.id)).toEqual([run.id]);
      }
    },
  );

  async function parkedSetup(reason: "aged" | "refused", handoffFirst = false) {
    const f = await seed();
    const hb = heartbeatService(db);
    const { companyId, agentId, userId } = f;
    const { issueId, run } = await createTask(f);
    const failed = await finishQueuedRun(hb, companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });
    // Restore the pre-dispatch state at a restart. Pi's release hook, not
    // the fixture, must decide whether this person's input is still owed.
    const age = reason === "aged" ? 8 * 86_400_000 : 600_000;
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Please check the report.", createdAt: new Date(Date.now() - age - 1_000) }).returning();
    await db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"provider":"pi_rpc"}'::jsonb` }).where(eq(agents.id, agentId));
    await db.update(heartbeatRuns).set({ responsibleUserId: userId,
      ...(reason === "refused" ? { error: PROVIDER_INPUT_ID_HOLDS_VALUE } : {}),
      contextSnapshot: { ...failed.contextSnapshot, wakeCommentId: comment.id, wakeCommentIds: [comment.id] },
    }).where(eq(heartbeatRuns.id, run.id));
    await ageIssueIntoRecovery(companyId, issueId, age);
    const stranded = () => hb.reconcileStrandedAssignedIssues({ companyId, issueId,
      skipExternalConversationSettlement: true, skipRelatedRecovery: true });
    if (handoffFirst) expect((await stranded()).escalated).toBe(1);
    await requeueNativePreDispatchInput(db, { companyId, id: run.id });
    const [wake] = await db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() - age) }).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${run.id}`),
    )).returning();
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null, requestedByActorId: userId,
      payload: { preDispatchInputOnly: true, preDispatchSourceRunId: run.id, _paperclipWakeContext: { wakeCommentIds: [comment.id] } } });
    const recovery = recoveryService(db, { enqueueWakeup: hb.wakeup });
    return { ...f, issueId, run, wake, hb, comment, stranded,
      assigned: () => hb.checkAssignedWorkInvariant({ companyId, issueId }),
      actions: () => recovery.reconcileActiveRecoveryActions({ companyId }),
      holds: () => activeBoardHolds(companyId, issueId),
      runs: () => issueRuns(companyId, issueId),
    };
  }

  it.each(["aged", "refused"] as const)("keeps parked input for one explicit Retry after %s setup", async reason => {
    const f = await parkedSetup(reason);
    await f.assigned();
    await f.stranded();
    expect(await f.holds()).toHaveLength(1);
    await f.actions();
    await f.stranded();
    await f.assigned();
    expect(await f.holds()).toHaveLength(1);
    expect((await f.runs()).map(row => row.id)).toEqual([f.run.id]);
    await retryParkedSetup(f);
  }, 60_000);

  it.each(["aged", "refused"] as const)("does not reassign a todo task to repeat %s setup instead of handing off", async reason => {
    const f = await parkedSetup(reason);
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    await f.stranded();
    await f.assigned();
    await f.hb.drainActiveRunExecutions();
    expect((await f.runs()).map(row => row.id)).toEqual([f.run.id]);
    expect(await f.holds()).toHaveLength(1);
  });

  it("takes the parked comment on Retry even without a recovery pass", async () => {
    await retryParkedSetup(await parkedSetup("refused", true));
  }, 60_000);

  async function retryParkedSetup(f: Awaited<ReturnType<typeof parkedSetup>>) {
    const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.wake.id));
    expect(waiting).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const retried = await request(f.app).post(`/api/issues/${f.issueId}/retry`).send({
      idempotencyKey: randomUUID(), observedRunId: f.run.id,
    }).expect(202);
    await expect.poll(f.runs, { timeout: 10_000 }).toHaveLength(2);
    const successor = (await f.runs()).find(row => row.id !== f.run.id)!;
    const finished = await finishQueuedRun(f.hb, f.companyId, successor.id);
    expect({ status: finished.status, person: finished.responsibleUserId }).toEqual({ status: "succeeded", person: f.userId });
    expect(finished.contextSnapshot).toMatchObject({ taskRetryRequestId: retried.body.requestId,
      wakeCommentIds: [f.comment.id], parkedInputTaken: { runId: successor.id, commentIds: [f.comment.id] } });
    expect((await f.runs()).filter(row => row.contextSnapshot?.taskRetryRequestId === retried.body.requestId)).toHaveLength(1);
  }

  it("does not resolve an existing refusal action because its input is parked", async () => {
    const f = await parkedSetup("refused", true);
    const [original] = await f.holds();
    await f.actions();
    expect.soft((await f.holds()).map(row => row.id)).toEqual([original.id]);
    await f.assigned();
    await f.hb.drainActiveRunExecutions();
    expect((await f.runs()).map(row => row.id)).toEqual([f.run.id]);
  });

  it("does not replay a refused opening after its old hold was resolved", async () => {
    const f = await parkedSetup("refused", true);
    const [hold] = await f.holds();
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(),
      resolutionNote: "new_source_execution_path" }).where(eq(issueRecoveryActions.id, hold.id));
    await f.assigned();
    await f.hb.drainActiveRunExecutions();
    expect((await f.runs()).map(row => row.id)).toEqual([f.run.id]);
  });

  it("still resolves the action for a real wake alongside parked input", async () => {
    const f = await parkedSetup("refused", true);
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      status: "deferred_issue_execution", reason: "issue_execution_deferred", payload: { issueId: f.issueId } });
    await f.actions();
    expect(await f.holds()).toHaveLength(0);
  });

  it.each(["genuine wake", "wrong source"])("keeps a real path ahead of a setup handoff: %s", async kind => {
    const f = await parkedSetup("aged");
    if (kind === "genuine wake") await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
      source: "automation", status: "deferred_issue_execution", reason: "issue_execution_deferred", payload: { issueId: f.issueId } });
    else await db.update(agentWakeupRequests).set({ idempotencyKey: `continuous-unanswered:${randomUUID()}` })
      .where(eq(agentWakeupRequests.id, f.wake.id));
    await f.stranded();
    expect(await f.holds()).toHaveLength(0);
    expect(await f.runs()).toHaveLength(1);
  });

  it("keeps the board card for a setup failure after provider work started", async () => {
    const f = await seed();
    const hb = heartbeatService(db);
    const { issueId, run } = await createTask(f);
    const failed = await finishQueuedRun(hb, f.companyId, run.id);
    expect(failed).toMatchObject({ status: "failed", errorCode: "setup_failed" });
    // Reset the release outcome, then record that this setup failure came after provider work.
    await db.delete(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    await db.update(issues).set({ status: "in_progress", executionRunId: null, checkoutRunId: null })
      .where(and(eq(issues.companyId, f.companyId), eq(issues.id, issueId)));
    await db.update(heartbeatRuns).set({
      resultJson: { ...(failed.resultJson as Record<string, unknown>), executionRecovery: { kind: "bootstrap", providerWorkStarted: true } },
    }).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, run.id)));
    const reconciliation = await hb.reconcileStrandedAssignedIssues({
      companyId: f.companyId, issueId, skipExternalConversationSettlement: true, skipRelatedRecovery: true,
    });
    expect(reconciliation.escalated).toBe(1);
    expect(await activeBoardHolds(f.companyId, issueId)).toHaveLength(1);
  });
});
