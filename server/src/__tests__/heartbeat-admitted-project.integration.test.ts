/**
 * A run keeps the project it was ADMITTED under through heartbeat preparation.
 *
 * A task moved to another project while its run waits is honored at the next admission for the workspace
 * (execution-workspaces.ts), so preparation re-reads the task's LIVE project into context.projectId. That live value
 * used to replace the admitted one everywhere: the project environment and secrets, the managed gateways and, once the
 * snapshot was written back, the tool gateway's own decision (the moved-to project's grants applied and the admitted
 * project's blocks vanished). The admission project is its own saved key (admitted-project.ts).
 *
 * Real wake, real admission, real preparation, a real adapter dispatch and the real tool gateway on the persisted
 * snapshot; the only seam is a hook that moves the task at the point preparation applies a pending workspace move.
 */
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, projects, toolApplications, toolConnectionInstalls,
  toolConnections, toolMcpGateways, toolPolicies, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import type { PluginToolDispatcher } from "../services/plugin-tool-dispatcher.js";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { grantLegacyPluginTools } from "./helpers/legacy-plugin-tools.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";

/** Called (by issue) with the run id each time a pending workspace move is applied: at admission and again in preparation. */
const beforePreparation = vi.hoisted(() => new Map<string, (runId: string | null) => Promise<void>>());
vi.mock("../services/execution-workspaces.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/execution-workspaces.js")>();
  return { ...actual, executionWorkspaceService: (...args: Parameters<typeof actual.executionWorkspaceService>) => {
    const service = actual.executionWorkspaceService(...args);
    return { ...service, applyPendingTaskWorkspaceSelection: async (...input: Parameters<typeof service.applyPendingTaskWorkspaceSelection>) => {
      await beforePreparation.get(input[0].issueId)?.(input[0].runId ?? null);
      return service.applyPendingTaskWorkspaceSelection(...input);
    } };
  } };
});

/** Runs once, right after the admission's unlocked read of the task's project: after the task was sampled, before its lock. */
const betweenSampleAndLock = vi.hoisted(() => ({ hook: null as null | (() => Promise<void>) }));
vi.mock("../services/admitted-project.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/admitted-project.js")>();
  return { ...actual, readStoredTaskProject: async (...input: Parameters<typeof actual.readStoredTaskProject>) => {
    const sampled = await actual.readStoredTaskProject(...input);
    const hook = betweenSampleAndLock.hook; betweenSampleAndLock.hook = null;
    await hook?.();
    return sampled;
  } };
});

function fixtureDispatcher(): PluginToolDispatcher {
  return {
    initialize: async () => {}, teardown: () => {},
    listToolsForAgent: () => [{ name: "fixture:read_status", displayName: "Read status", description: "Returns status.",
      parametersSchema: { type: "object" }, pluginId: "fixture-plugin" }],
    getTool: () => null,
    executeTool: async () => ({ pluginId: "fixture-plugin", toolName: "read_status", result: { data: { ok: true } } }),
    registerPluginTools: () => {}, unregisterPluginTools: () => {}, toolCount: () => 1,
    getRegistry: () => ({}) as never,
  } as unknown as PluginToolDispatcher;
}

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;

describePostgres("a run keeps its admitted project through heartbeat preparation", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const adapterType = "codex_local";
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;
  const during = new Map<string, (input: AdapterExecutionContext) => Promise<void>>();
  const seen = new Map<string, AdapterExecutionContext>();

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("heartbeat-admitted-project-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-admitted-project-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    registerServerAdapter({
      type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        seen.set(input.runId, input);
        await during.get(input.agent.id)?.(input);
        await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, String(input.context.issueId)));
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });
  }, 60_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  /** A task in project P1, one agent, and a second project P2 with its own environment. */
  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const [p1, p2] = [randomUUID(), randomUUID()];
    const userId = `admitted-project-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Admitted project user", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Admitted project fixture", issuePrefix: `A${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values([
      { id: p1, companyId, name: "Admitted project", env: { ADMITTED_ONLY: "admitted", SHARED_VALUE: "admitted" } },
      { id: p2, companyId, name: "Moved-to project", env: { MOVED_TO_ONLY: "moved-to", SHARED_VALUE: "moved-to" } },
    ]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Admitted project reader", adapterType, status: "idle",
      adapterConfig: { model: "agent-model" }, runtimeConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, projectId: p1, title: "Admitted project fixture", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1 });
    const moveTask = () => db.update(issues).set({ projectId: p2 }).where(eq(issues.id, issueId));
    return { companyId, agentId, issueId, p1, p2, moveTask };
  }
  const snapshotOf = async (runId: string) =>
    ((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.contextSnapshot ?? {}) as Record<string, unknown>;

  it("stores the project of the task at admission, whatever project the wake's caller sent", async () => {
    const f = await seed();
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, projectId: f.p2, admittedProjectId: f.p2 } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    expect(await snapshotOf(run!.id)).toMatchObject({ admittedProjectId: f.p1 });
    expect(seen.get(run!.id)?.config).toMatchObject({ env: { ADMITTED_ONLY: "admitted", SHARED_VALUE: "admitted" } });
  });

  it("keeps the admitted project's environment, snapshot and tool decisions after the task moved before preparation", async () => {
    const f = await seed();
    await grantLegacyPluginTools(db, f.companyId, "fixture");
    await db.insert(toolPolicies).values([
      { companyId: f.companyId, name: "Allow read fixture", policyType: "allow", selectors: { toolName: "fixture:read_status" } },
      { companyId: f.companyId, name: "Blocked in the admitted project", policyType: "block", priority: 0,
        selectors: { toolName: "fixture:read_status", projectIds: [f.p1] } },
    ]);
    const gateway = createTestToolGatewayService(db, { pluginToolDispatcher: fixtureDispatcher() });
    let moved = false;
    // Move the task only once its run is admitted (its snapshot already holds the admission project): that is preparation.
    beforePreparation.set(f.issueId, async runId => {
      // Once the run row exists (it is admitted), whether or not its context has an admission key.
      if (moved || !runId || (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).length === 0) return;
      moved = true; await f.moveTask();
    });
    let decision: unknown, snapshotDuringRun: Record<string, unknown> = {};
    // Only the admitted run: the task's follow-up run is admitted after the move, under the moved-to project.
    during.set(f.agentId, async input => {
      if (decision !== undefined) return;
      snapshotDuringRun = await snapshotOf(input.runId);
      decision = await gateway.executePluginTool({ actor: { type: "agent", companyId: f.companyId, agentId: f.agentId, runId: input.runId },
        tool: "fixture:read_status", parameters: {},
        runContext: { companyId: f.companyId, agentId: f.agentId, runId: input.runId, projectId: "" } }).catch((error: unknown) => error);
    });
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    beforePreparation.delete(f.issueId); during.delete(f.agentId);

    expect(moved, "the task moved at preparation").toBe(true);
    // Workspace and placement follow the live project; the admission project is kept beside it.
    expect(snapshotDuringRun).toMatchObject({ projectId: f.p2, admittedProjectId: f.p1 });
    expect(await snapshotOf(run!.id)).toMatchObject({ projectId: f.p2, admittedProjectId: f.p1 });
    // Environment and secrets follow the admitted project.
    const env = (seen.get(run!.id)?.config as { env?: Record<string, unknown> } | undefined)?.env ?? {};
    expect(env).toMatchObject({ ADMITTED_ONLY: "admitted", SHARED_VALUE: "admitted" });
    expect(env).not.toHaveProperty("MOVED_TO_ONLY");
    // The tool gateway decides on the persisted snapshot: the admitted project's block still holds.
    expect(decision).toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  }, 60_000);

  it("is not changed by a later wake that coalesces into the running run after the task moved", async () => {
    const f = await seed();
    let second: Awaited<ReturnType<typeof heartbeat.wakeup>> | undefined;
    during.set(f.agentId, async input => {
      await f.moveTask();
      second = await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, projectId: f.p2 } });
      expect(second?.id, "the second wake joined the running run").toBe(input.runId);
    });
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    await heartbeat.drainActiveRunExecutions();
    during.delete(f.agentId);
    expect(second).toBeDefined();
    expect(await snapshotOf(run!.id)).toMatchObject({ admittedProjectId: f.p1 });
  }, 60_000);

  /** Wakes the task, moves it to P2 when preparation applies its pending workspace move, and runs it to the end. */
  async function runMovedAtPreparation(f: Awaited<ReturnType<typeof seed>>, onRun?: (input: AdapterExecutionContext) => Promise<void>) {
    let moved = false;
    beforePreparation.set(f.issueId, async runId => {
      // Once the run row exists (it is admitted), whether or not its context has an admission key.
      if (moved || !runId || (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).length === 0) return;
      moved = true; await f.moveTask();
    });
    let first = true;
    during.set(f.agentId, async input => { if (!first) return; first = false; await onRun?.(input); });
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    beforePreparation.delete(f.issueId); during.delete(f.agentId);
    expect(moved, "the task moved at preparation").toBe(true);
    return run!;
  }

  it("admits a NEW run of the task, such as its scheduled retry, under the task's CURRENT project", async () => {
    const f = await seed();
    const now = new Date("2026-04-20T12:00:00.000Z");
    const failedRunId = randomUUID();
    // A run admitted under P1 that failed; its saved context names P1 as the project it was admitted under.
    await db.insert(heartbeatRuns).values({ id: failedRunId, companyId: f.companyId, agentId: f.agentId, invocationSource: "assignment", status: "failed",
      error: "runner exited", errorCode: "native_runner_process_exited", finishedAt: now, createdAt: now, updatedAt: now,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned", projectId: f.p1, admittedProjectId: f.p1 } });
    await f.moveTask();
    expect(await heartbeat.scheduleBoundedRetry(failedRunId, { now, random: () => 0 })).toMatchObject({ outcome: "scheduled" });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, failedRunId));
    // The retry is a new admission: it is admitted under the project the task is in now, not the failed run's.
    expect(retry!.contextSnapshot).toMatchObject({ admittedProjectId: f.p2 });
  }, 60_000);

  it("admits a deferred wake that is promoted into a new run under the task's CURRENT project, not the one it was saved with", async () => {
    const f = await seed();
    const [{ id: userId }] = await db.select({ id: authUsers.id }).from(authUsers).limit(1);
    const finishedId = randomUUID(), wakeId = randomUUID();
    const now = new Date();
    await db.insert(heartbeatRuns).values({ id: finishedId, companyId: f.companyId, agentId: f.agentId, invocationSource: "assignment", status: "succeeded",
      finishedAt: now, contextSnapshot: { issueId: f.issueId, projectId: f.p1, admittedProjectId: f.p1 } });
    // The wake was saved while the task was in P1, so it carries P1; the task has moved to P2 since.
    const saved = { issueId: f.issueId, projectId: f.p1, admittedProjectId: f.p1, wakeReason: "issue_commented" };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId: f.companyId, agentId: f.agentId, source: "automation", reason: "issue_commented",
      status: "deferred_issue_execution", payload: { issueId: f.issueId } });
    await f.moveTask();
    const adapter = createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => userId!, getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => null });
    const promoted = await adapter.withIssueExecutionLock({ companyId: f.companyId, runId: finishedId, now }, async (locked, { transaction }) => {
      const claimed = await transaction.claimDeferredWakeForPromotion?.({ companyId: f.companyId, wakeId, now });
      expect(claimed, "the deferred wake was claimed for promotion").toBe(true);
      const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
      const run = await transaction.finalizePromotedWake({ companyId: f.companyId, wakeId, issue: locked.primaryIssue, finishingRun: locked.run,
        deferredAgent: { id: agent!.id, companyId: f.companyId, name: agent!.name } as never, contextSnapshot: saved, reason: "issue_commented",
        source: "automation", triggerDetail: "system", payload: { issueId: f.issueId }, responsibleUserId: userId!, sessionBefore: null, now });
      return { outcome: { kind: "promoted", run }, postCommitEffects: [] } as never;
    });
    const newRunId = (promoted as unknown as { outcome: { run: { id: string } } }).outcome.run.id;
    expect(await snapshotOf(newRunId)).toMatchObject({ admittedProjectId: f.p2 });
  }, 60_000);

  it("mints the admission project from the task row it locks, not from a read taken before the lock", async () => {
    const f = await seed();
    // A project edit commits after the wake sampled the task and before its admission locks it.
    let sampledBeforeMove = false;
    betweenSampleAndLock.hook = async () => { sampledBeforeMove = true; await f.moveTask(); };
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    betweenSampleAndLock.hook = null;
    expect(sampledBeforeMove, "the task moved after the unlocked read").toBe(true);
    expect(await snapshotOf(run!.id)).toMatchObject({ admittedProjectId: f.p2, projectId: f.p2 });
  }, 60_000);

  it("keeps the admitted project's trust boundary when the task moves to a project with no restriction", async () => {
    const f = await seed();
    const boundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: f.issueId, allowedAgentIds: [f.agentId], allowedToolClasses: ["read"] };
    await db.update(projects).set({ executionWorkspacePolicy: { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: boundary } } })
      .where(eq(projects.id, f.p1));
    const run = await runMovedAtPreparation(f);
    // Retained for the run (authorization and operation-time GitHub credential resolution read it), not the moved-to project's none.
    expect(await snapshotOf(run.id)).toMatchObject({ executionPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET } });
  }, 60_000);

  it("tightens the trust boundary to the project the task moved INTO, even when that project has no workspace to supply it", async () => {
    const f = await seed();
    const boundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: f.issueId, allowedAgentIds: [f.agentId], allowedToolClasses: ["read"] };
    // The admitted project is unrestricted; the moved-to project is low-trust and has no workspace of its own.
    await db.update(projects).set({ executionWorkspacePolicy: { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: boundary } } })
      .where(eq(projects.id, f.p2));
    const run = await runMovedAtPreparation(f);
    expect(await snapshotOf(run.id)).toMatchObject({ executionPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET } });
  }, 60_000);

  it("refuses the run when the project the task moved INTO is low-trust with no boundary scope, though the admitted project names one", async () => {
    const f = await seed();
    const boundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: f.issueId, allowedAgentIds: [f.agentId], allowedToolClasses: ["read"] };
    await db.update(projects).set({ executionWorkspacePolicy: { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: boundary } } })
      .where(eq(projects.id, f.p1));
    // Low trust with no boundary is an empty scope on its own side: the admitted project's scope must not stand in for it.
    await db.update(projects).set({ executionWorkspacePolicy: { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET } } })
      .where(eq(projects.id, f.p2));
    const run = await runMovedAtPreparation(f);
    const [row] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(row).toMatchObject({ status: "failed", errorCode: "missing_low_trust_boundary_scope" });
    expect(seen.has(run.id)).toBe(false);
  }, 60_000);

  it("admits a run under NO project when its task has none, whatever stale project the wake's caller sent: no project environment", async () => {
    const f = await seed();
    await db.update(issues).set({ projectId: null }).where(eq(issues.id, f.issueId));
    // The caller still names the project the task has left.
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, projectId: f.p1 } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    const snapshot = await snapshotOf(run!.id);
    expect(snapshot).toHaveProperty("admittedProjectId", null);
    expect(snapshot.projectId ?? null).toBeNull();
    const env = (seen.get(run!.id)?.config as { env?: Record<string, unknown> } | undefined)?.env ?? {};
    expect(env).not.toHaveProperty("ADMITTED_ONLY");
    expect(env).not.toHaveProperty("SHARED_VALUE");
  }, 60_000);

  it("admits a scheduled retry under NO project once the task's project was cleared, not under the project the failed run named", async () => {
    const f = await seed();
    const now = new Date("2026-04-20T12:00:00.000Z");
    const failedRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: failedRunId, companyId: f.companyId, agentId: f.agentId, invocationSource: "assignment", status: "failed",
      error: "runner exited", errorCode: "native_runner_process_exited", finishedAt: now, createdAt: now, updatedAt: now,
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned", projectId: f.p1, admittedProjectId: f.p1 } });
    await db.update(issues).set({ projectId: null }).where(eq(issues.id, f.issueId));
    expect(await heartbeat.scheduleBoundedRetry(failedRunId, { now, random: () => 0 })).toMatchObject({ outcome: "scheduled" });
    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, failedRunId));
    expect(retry!.contextSnapshot).toHaveProperty("admittedProjectId", null);
    expect((retry!.contextSnapshot as Record<string, unknown>).projectId ?? null).toBeNull();
  }, 60_000);

  describe("two low-trust boundaries on one task are intersected on what each EFFECTIVELY allows", () => {
    const lowTrust = (f: Awaited<ReturnType<typeof seed>>, lists: Record<string, string[]>) => ({ authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET,
      trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: f.issueId, ...("issueIds" in lists ? {} : { issueIds: [f.issueId] }), ...lists } } });
    async function retainedBoundary(f: Awaited<ReturnType<typeof seed>>) {
      const run = await runMovedAtPreparation(f);
      const policy = (await snapshotOf(run.id)).executionPolicy as { authorizationPolicy?: { trustBoundary?: Record<string, unknown> } } | undefined;
      return policy?.authorizationPolicy?.trustBoundary ?? {};
    }

    it("an issue and an agent only the admitted project names are not added to the run's reach after the move", async () => {
      const f = await seed();
      const other = randomUUID(), outsider = randomUUID();
      const rootOnly = { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET,
        trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: f.issueId } } };
      // The agent and the project the task moved INTO both name only this task's tree; the admitted project names more.
      await db.update(agents).set({ permissions: rootOnly }).where(eq(agents.id, f.agentId));
      await db.update(projects).set({ executionWorkspacePolicy: lowTrust(f, { issueIds: [f.issueId, other], allowedAgentIds: [outsider] }) }).where(eq(projects.id, f.p1));
      await db.update(projects).set({ executionWorkspacePolicy: rootOnly }).where(eq(projects.id, f.p2));
      const boundary = await retainedBoundary(f);
      expect(boundary.issueIds ?? []).not.toContain(other);
      expect(boundary.allowedAgentIds ?? []).not.toContain(outsider);
    });

    it("a secret binding only the admitted project names is refused when the project the task moved INTO names none", async () => {
      const f = await seed();
      await db.update(projects).set({ executionWorkspacePolicy: lowTrust(f, { allowedSecretBindingIds: [randomUUID()], allowedToolClasses: [] }) }).where(eq(projects.id, f.p1));
      await db.update(projects).set({ executionWorkspacePolicy: lowTrust(f, {}) }).where(eq(projects.id, f.p2));
      expect(await retainedBoundary(f)).toMatchObject({ allowedSecretBindingIds: [] });
    });

    it("a tool class the moved-to project names is refused when the admitted project omits its list", async () => {
      const f = await seed();
      await db.update(projects).set({ executionWorkspacePolicy: lowTrust(f, { allowedSecretBindingIds: [] }) }).where(eq(projects.id, f.p1));
      await db.update(projects).set({ executionWorkspacePolicy: lowTrust(f, { allowedToolClasses: ["runner.human_input"], allowedSecretBindingIds: [] }) }).where(eq(projects.id, f.p2));
      expect(await retainedBoundary(f)).toMatchObject({ allowedToolClasses: [] });
    });
  });

  it("selects, and mints, the managed MCP gateway of the admitted project after the task moved", async () => {
    const f = await seed();
    const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, applicationKey: `managed-${randomUUID().slice(0, 8)}`,
      name: "Managed gateway app", type: "mcp_http", status: "active" }).returning();
    const connections = await db.insert(toolConnections).values([f.p1, f.p2].map(() => ({ companyId: f.companyId, applicationId: application!.id,
      name: `Connection ${randomUUID().slice(0, 6)}`, uid: `test/${randomUUID()}`, transport: "mcp_remote" as const, status: "active" as const, enabled: true }))).returning();
    const profiles = await db.insert(toolProfiles).values(connections.map(connection => ({ companyId: f.companyId, profileKey: `gateway:${connection.id}`,
      name: connection.name, defaultAction: "deny" as const }))).returning();
    await db.insert(toolProfileEntries).values(profiles.map((profile, index) => ({ companyId: f.companyId, profileId: profile.id,
      selectorType: "connection" as const, effect: "include" as const, connectionId: connections[index]!.id })));
    const [admittedGateway, movedToGateway] = await db.insert(toolMcpGateways).values([f.p1, f.p2].map((projectId, index) => ({ companyId: f.companyId,
      name: `Gateway ${index}`, slug: `gateway-${index}-${randomUUID().slice(0, 8)}`, profileId: profiles[index]!.id, status: "active" as const, projectId }))).returning();
    await db.insert(toolConnectionInstalls).values(connections.map(connection => ({ companyId: f.companyId, connectionId: connection.id,
      targetType: "agent" as const, targetId: f.agentId })));
    let managed: { gateways?: Array<{ id: string }> } | undefined;
    await runMovedAtPreparation(f, async input => { managed = (input.context as { paperclipManagedMcp?: typeof managed }).paperclipManagedMcp; });
    expect(managed?.gateways?.map(gateway => gateway.id)).toEqual([admittedGateway!.id]);
    expect(managed?.gateways?.some(gateway => gateway.id === movedToGateway!.id)).toBe(false);
  }, 60_000);
});
