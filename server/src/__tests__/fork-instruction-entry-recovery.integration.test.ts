import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueComments,
  issueRecoveryActions,
  issues,
  type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { resolveManagedInstructionsRoot } from "../services/agent-instructions.js";
import { heartbeatService } from "../services/heartbeat.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { automaticFollowUpPacing } from "../services/recovery/automatic-follow-up-pacing.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/index.js";
import { registerLocalRuntimeApiServer } from "../runtime-api.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("missing instruction entry is a permanent setup error", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: ReturnType<typeof createIsolatedTestHome>;
  let runtimeApi: ReturnType<typeof createServer> | undefined;
  let activeHeartbeat: ReturnType<typeof heartbeatService> | undefined;
  const app = express();
  let boardUserId = "board";

  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("instruction-entry-recovery-");
    runtimeApi = createServer((_request, response) => { response.statusCode = 503; response.end(); });
    await new Promise<void>((resolve, reject) => {
      runtimeApi!.once("error", reject);
      runtimeApi!.listen(0, "127.0.0.1", () => resolve());
    });
    registerLocalRuntimeApiServer(runtimeApi);
    db = createDb(temporary.connectionString);
    registerAssignedMcpGateway(db, {
      resolveConnectionInstructionsForRun: async () => null,
      resolveConnectionSkillsForRun: async () => ({ loaded: [], skipped: [] }),
      resolveRunTools: async () => [],
      revokeSession: async () => undefined,
      createSession: async () => ({ id: "test-session", token: "test-token", expiresAt: new Date(Date.now() + 3_600_000) }),
    } as unknown as Parameters<typeof registerAssignedMcpGateway>[1]);
    await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: boardUserId };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1], {
      recoveryActionEnqueueWakeup: (agentId, options) => {
        if (!activeHeartbeat) throw new Error("heartbeat not initialized");
        return activeHeartbeat.wakeup(agentId, options);
      },
    }));
    app.use(errorHandler);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 }).catch(() => undefined);
    await new Promise<void>((resolve) => runtimeApi ? runtimeApi.close(() => resolve()) : resolve());
    await temporary?.cleanup();
    home?.cleanup();
    vi.unstubAllEnvs();
  });

  beforeEach(() => {
    automaticFollowUpPacing(db).clear();
  });

  async function seed(options: {
    entryFile: string;
    files: Record<string, string>;
    adapterType?: string;
    agentConfig?: Record<string, unknown>;
  }) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const ownerId = randomUUID();
    boardUserId = ownerId;
    await db.insert(authUsers).values({
      id: ownerId,
      name: "Board owner",
      email: `${ownerId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: `Instruction entry ${companyId.slice(0, 8)}`,
      issuePrefix: `IE${companyId.replaceAll("-", "").slice(0, 8)}`,
      defaultResponsibleUserId: ownerId,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalId: ownerId,
      principalType: "user",
      status: "active",
      membershipRole: "owner",
    });
    const canonicalRoot = resolveManagedInstructionsRoot({ id: agentId, companyId, name: "Worker", adapterConfig: {} });
    await mkdir(canonicalRoot, { recursive: true });
    for (const [name, content] of Object.entries(options.files)) {
      await writeFile(join(canonicalRoot, name), content);
    }
    const adapterType = options.adapterType ?? "paperclip_runner";
    const adapterConfig = options.agentConfig ?? {
      provider: "codex",
      lifecycleMode: "per_turn",
      instructionsBundleMode: "managed",
      instructionsRootPath: canonicalRoot,
      instructionsEntryFile: options.entryFile,
    };
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      role: "engineer",
      status: "active",
      adapterType,
      adapterConfig,
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Run the task",
      status: "todo",
      priority: "medium",
      assigneeAgentId: agentId,
      responsibleUserId: ownerId,
      createdByUserId: ownerId,
    });
    return { companyId, agentId, issueId, ownerId, canonicalRoot };
  }

  async function wakeAndDrain(heartbeat: ReturnType<typeof heartbeatService>, seeded: Awaited<ReturnType<typeof seed>>) {
    const wake = await heartbeat.wakeup(seeded.agentId, {
      source: "on_demand",
      triggerDetail: "manual",
      reason: "manual",
      payload: { issueId: seeded.issueId },
      contextSnapshot: { issueId: seeded.issueId, taskId: seeded.issueId },
      requestedByActorType: "user",
      requestedByActorId: seeded.ownerId,
    });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    return wake;
  }

  const runsFor = (companyId: string) => db.select().from(heartbeatRuns)
    .where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
  const wakesFor = (companyId: string) => db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, companyId)).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
  const actionsFor = (issueId: string) => db.select().from(issueRecoveryActions)
    .where(eq(issueRecoveryActions.sourceIssueId, issueId)).orderBy(asc(issueRecoveryActions.createdAt), asc(issueRecoveryActions.id));

  it("stops at the first failure with one owner card and never re-arms", async () => {
    const seeded = await seed({ entryFile: "MISSING.md", files: { "AGENTS.md": "Present entry.\n" } });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: completingBackend(db, { finishesTask: true }) });
    activeHeartbeat = heartbeat;
    const wake = await wakeAndDrain(heartbeat, seeded);
    expect(wake).not.toBeNull();

    const runs = await runsFor(seeded.companyId);
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({
      status: "failed",
      errorCode: "configuration_incomplete",
    });
    expect(runs[0]!.error).toContain("Configured instruction entry is missing");
    expect(runs[0]!.resultJson).toMatchObject({
      configurationIncomplete: {
        reason: "instruction_entry_missing",
        entryFile: "MISSING.md",
        agentId: seeded.agentId,
      },
    });

    const wakes = await wakesFor(seeded.companyId);
    expect(wakes.map((row) => row.reason)).toEqual(["manual"]);
    expect(wakes.some((row) => row.reason === "transient_failure_retry")).toBe(false);
    expect(wakes.some((row) => row.reason === "issue_continuation_needed")).toBe(false);
    expect(runs.some((row) => row.status === "scheduled_retry" || row.retryOfRunId !== null)).toBe(false);

    const [issue] = await db.select().from(issues).where(eq(issues.id, seeded.issueId));
    expect(issue).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null });

    const actions = await actionsFor(seeded.issueId);
    expect(actions).toHaveLength(1);
    expect(actions[0]).toMatchObject({
      cause: "configuration_incomplete",
      ownerType: "board",
      kind: "configuration_validation",
      status: "active",
      evidence: { latestRunId: runs[0]!.id, recoveryCause: "configuration_incomplete" },
    });
    expect(actions[0]!.nextAction).toContain("MISSING.md");

    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, seeded.issueId));
    expect(comments).toHaveLength(1);
    expect(comments[0]!.authorType).toBe("system");
    expect(comments[0]!.body).toContain("MISSING.md");
    expect(comments[0]!.body).toContain("instruction entry");

    await heartbeat.reconcileStrandedAssignedIssues({ companyId: seeded.companyId, issueId: seeded.issueId });
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: seeded.companyId, issueId: seeded.issueId });

    expect(await runsFor(seeded.companyId)).toHaveLength(1);
    const wakesAfterRecovery = await wakesFor(seeded.companyId);
    expect(wakesAfterRecovery.map((row) => row.reason)).toEqual(["manual"]);
    expect(wakesAfterRecovery.some((row) => row.reason === "issue_recovery_action_restored")).toBe(false);
    expect(await actionsFor(seeded.issueId)).toHaveLength(1);
  }, 120_000);

  it("keeps recovery restore blocked until the agent setup changes, then lets the task run", async () => {
    const seeded = await seed({ entryFile: "MISSING.md", files: { "AGENTS.md": "Present entry.\n" } });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: completingBackend(db, { finishesTask: true }) });
    activeHeartbeat = heartbeat;
    await wakeAndDrain(heartbeat, seeded);
    const [action] = await actionsFor(seeded.issueId);
    expect(action).toBeDefined();

    const unchanged = await request(app)
      .post(`/api/issues/${seeded.issueId}/recovery-actions/resolve`)
      .set("x-board-user", seeded.ownerId)
      .send({ actionId: action!.id, outcome: "restored", sourceIssueStatus: "todo" });
    expect(unchanged.status).toBe(409);
    expect(unchanged.body).toMatchObject({ details: { code: "instruction_setup_unchanged" } });
    expect(await runsFor(seeded.companyId)).toHaveLength(1);
    expect((await wakesFor(seeded.companyId)).some((row) => row.reason === "issue_recovery_action_restored")).toBe(false);

    await writeFile(join(seeded.canonicalRoot, "MISSING.md"), "Restored entry.\n");
    const restored = await request(app)
      .post(`/api/issues/${seeded.issueId}/recovery-actions/resolve`)
      .set("x-board-user", seeded.ownerId)
      .send({ actionId: action!.id, outcome: "restored", sourceIssueStatus: "todo" });
    expect(restored.status).toBe(200);
    expect((await wakesFor(seeded.companyId)).some((row) => row.reason === "issue_recovery_action_restored")).toBe(true);

    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const runs = await runsFor(seeded.companyId);
    expect(runs.map((row) => row.status)).toEqual(["failed", "succeeded"]);
    expect(runs[1]!.contextSnapshot).toMatchObject({ wakeReason: "issue_recovery_action_restored" });
    expect((await db.select().from(issues).where(eq(issues.id, seeded.issueId)))[0]!.status).not.toBe("blocked");
  }, 120_000);

  it("delivers a pending fresh continuation from this permanent setup error only after setup changes", async () => {
    const seeded = await seed({ entryFile: "MISSING.md", files: { "AGENTS.md": "Present entry.\n" } });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: completingBackend(db, { finishesTask: true }) });
    activeHeartbeat = heartbeat;
    await wakeAndDrain(heartbeat, seeded);
    const [sourceRun] = await runsFor(seeded.companyId);
    const pendingActionId = randomUUID();
    await db.insert(issueRecoveryActions).values({
      id: pendingActionId,
      companyId: seeded.companyId,
      sourceIssueId: seeded.issueId,
      kind: "active_run_watchdog",
      ownerType: "system",
      returnOwnerAgentId: seeded.agentId,
      cause: "configuration_incomplete",
      fingerprint: `pending-continuation:${sourceRun!.id}`,
      status: "resolved",
      outcome: "restored",
      resolvedAt: new Date(),
      nextAction: "Continue from saved work",
      evidence: {
        runId: sourceRun!.id,
        executionReconciliation: {
          runId: sourceRun!.id,
          providerStopped: true,
          actionOutcome: "not_performed",
          outcomeEvidence: "Provider stopped before work started.",
        },
        continuationDelivery: "pending",
        freshContinuation: {
          recordedAt: new Date().toISOString(),
          sourceRunId: sourceRun!.id,
          failureCode: "configuration_incomplete",
        },
      },
    });

    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, seeded.issueId));
    await db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: new Date() })
      .where(and(eq(issueRecoveryActions.sourceIssueId, seeded.issueId), eq(issueRecoveryActions.status, "active")));
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    expect((await wakesFor(seeded.companyId)).some((row) => row.reason === "issue_recovery_action_restored")).toBe(false);

    await writeFile(join(seeded.canonicalRoot, "MISSING.md"), "Restored entry.\n");
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    expect((await wakesFor(seeded.companyId)).some((row) => row.reason === "issue_recovery_action_restored")).toBe(true);
  }, 120_000);

  it("still runs a normal agent whose instruction entry exists", async () => {
    const seeded = await seed({ entryFile: "AGENTS.md", files: { "AGENTS.md": "Present entry.\n" } });
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: completingBackend(db, { finishesTask: true }) });
    activeHeartbeat = heartbeat;
    await wakeAndDrain(heartbeat, seeded);
    const runs = await runsFor(seeded.companyId);
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({ status: "succeeded", errorCode: null });
    expect(await actionsFor(seeded.issueId)).toHaveLength(0);
    const [issue] = await db.select().from(issues).where(eq(issues.id, seeded.issueId));
    expect(issue!.status).not.toBe("blocked");
  }, 120_000);
});
