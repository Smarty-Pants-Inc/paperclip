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
 * snapshot. Move the task at the executor's entrance, after its claim and before preparation.
 */
import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, principalPermissionGrants, projects, toolApplications, toolConnectionInstalls,
  toolConnections, toolMcpGateways, toolMcpGatewayTokens, toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { secretService } from "../services/secrets.js";
import { accessService } from "../services/access.js";
import { connectionManagementService } from "../services/connection-management.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { heartbeatService } from "../services/heartbeat.js";
import { companySkillService } from "../services/company-skills.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { WarmTurnPrepareCache } from "../services/heartbeat/warm-turn-prepare-cache.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";
import { createRemoteMcpToolFixture, createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";
import { toolAccessService } from "../services/tool-access.js";

const beforePreparation = new Map<string, (runId: string) => Promise<void>>();

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;

describePostgres("a run keeps its admitted project through heartbeat preparation", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const adapterType = "process";
  const oldHome = process.env.PAPERCLIP_HOME;
  const oldApiUrl = process.env.PAPERCLIP_API_URL;
  let home: string;
  const during = new Map<string, (input: { runId: string }) => Promise<void>>();
  const readReceipt = async (runId: string) => JSON.parse(await readFile(path.join(home, runId), "utf8"));

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("heartbeat-admitted-project-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-admitted-project-"));
    process.env.PAPERCLIP_HOME = home;
    process.env.PAPERCLIP_API_URL = "https://paperclip.example.test";
    registerAssignedMcpGateway(db, createTestToolGatewayService(db));
    heartbeat = heartbeatService(db, { beforeRunAttempt: async runId => {
      const [run] = await db.select({ issueId: heartbeatRuns.issueId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if (run?.issueId) await beforePreparation.get(run.issueId)?.(runId);
    }, beforeChatControlRecoveryCheck: async ({ runId, issueId, stage }) => {
      if (stage === "dispatch") await during.get(issueId)?.({ runId });
    } });
  }, 60_000);
  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (oldApiUrl === undefined) delete process.env.PAPERCLIP_API_URL; else process.env.PAPERCLIP_API_URL = oldApiUrl;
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
    // The real process adapter records only which fixture inputs arrived, never their values.
    const probe = `const env = process.env; require('node:fs').writeFileSync(require('node:path').join(${JSON.stringify(home)}, env.PAPERCLIP_RUN_ID),
      JSON.stringify({ admitted: env.ADMITTED_ONLY === 'admitted', moved: !!env.MOVED_TO_ONLY,
        original: env.SHARED_VALUE === 'admitted', oldBinding: !!env.FIXTURE_OLD, newBinding: !!env.FIXTURE_NEW }));`;
    await db.insert(agents).values({ id: agentId, companyId, name: "Admitted project reader", adapterType, status: "idle",
      adapterConfig: { command: process.execPath, args: ["-e", probe], cwd: home }, runtimeConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, projectId: p1, title: "Admitted project fixture", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1 });
    const moveTask = () => db.update(issues).set({ projectId: p2 }).where(eq(issues.id, issueId));
    return { companyId, agentId, issueId, p1, p2, moveTask, userId };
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
    expect(await readReceipt(run!.id)).toMatchObject({ admitted: true, original: true, moved: false });
  });

  it.each(["new", "legacy"])("keeps the %s run's environment, secret bindings and tool decisions after a move", async generation => {
    const f = await seed();
    // A real connection with standing instructions makes the setup read resolve this run's project.
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, f.companyId);
    const access = toolAccessService(db);
    await access.updateConnection(connection.id, { agentInstructions: { enabled: true, text: "Check the release checklist." } });
    await access.finishGalleryAppConnection(f.companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [f.agentId] },
    });
    const secrets = secretService(db);
    for (const [id, key] of [[f.p1, "FIXTURE_OLD"], [f.p2, "FIXTURE_NEW"]] as const) {
      const secret = await secrets.create(f.companyId, { name: key, key, provider: "local_encrypted", value: randomUUID() });
      const [project] = await db.select({ env: projects.env }).from(projects).where(eq(projects.id, id));
      const env = { ...project!.env, [key]: { type: "secret_ref" as const, secretId: secret.id, version: "latest" as const } };
      await db.update(projects).set({ env }).where(eq(projects.id, id));
      await secrets.syncEnvBindingsForTarget(f.companyId, { targetType: "project", targetId: id }, env);
    }
    await db.insert(toolPolicies).values([
      { companyId: f.companyId, name: "Allow read fixture", policyType: "allow", selectors: { toolName: "mcp-remote-fixture:echo" } },
      { companyId: f.companyId, name: "Blocked in the admitted project", policyType: "block", priority: 0,
        selectors: { toolName: "mcp-remote-fixture:echo", projectIds: [f.p1] } },
    ]);
    const gateway = createTestToolGatewayService(db);
    let moved = false;
    beforePreparation.set(f.issueId, async id => {
      if (moved) return;
      if (generation === "legacy") await db.update(heartbeatRuns).set({
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'admittedProjectId'`,
      }).where(eq(heartbeatRuns.id, id));
      moved = true; await f.moveTask();
    });
    let decision: unknown, snapshotDuringRun: Record<string, unknown> = {};
    // Only the admitted run: the task's follow-up run is admitted after the move, under the moved-to project.
    during.set(f.issueId, async input => {
      if (decision !== undefined) return;
      snapshotDuringRun = await snapshotOf(input.runId);
      const session = await gateway.createSession({ companyId: f.companyId, agentId: f.agentId, runId: input.runId });
      decision = await gateway.executeTool({ sessionToken: session.token, tool: "mcp-remote-fixture:echo",
        parameters: { message: "fixture" } }).catch((error: unknown) => error);
    });
    const run = await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    beforePreparation.delete(f.issueId); during.delete(f.issueId);

    expect(moved, "the task moved at preparation").toBe(true);
    const [finished] = await db.select({ errorCode: heartbeatRuns.errorCode, error: heartbeatRuns.error })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect(finished).toMatchObject({ errorCode: null, error: null });
    // Workspace and placement follow the live project; the admission project is kept beside it.
    expect(snapshotDuringRun).toMatchObject({ projectId: f.p2, admittedProjectId: f.p1 });
    expect(await snapshotOf(run!.id)).toMatchObject({ projectId: f.p2, admittedProjectId: f.p1 });
    // Environment and secrets follow the admitted project.
    expect(await readReceipt(run!.id)).toEqual({ admitted: true, original: true, moved: false, oldBinding: true, newBinding: false });
    // The tool gateway decides on the persisted snapshot: the admitted project's block still holds.
    expect(decision).toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  }, 60_000);

  it.each(["project", "none"])("keeps connection test and message authorization on the admitted scope: %s", async from => {
    const f = await seed();
    const { companyId, agentId, issueId, userId } = f;
    const admittedProjectId = from === "project" ? f.p1 : null;
    const access = accessService(db);
    await access.ensureMembership(companyId, "user", userId, "operator", "active");
    await access.ensureMembership(companyId, "agent", agentId, "member", "active");
    await db.insert(principalPermissionGrants).values([
      { companyId, principalType: "agent", principalId: agentId, permissionKey: "tools:use" },
      { companyId, principalType: "user", principalId: userId, permissionKey: "tools:use" },
    ]);
    await db.update(issues).set({ projectId: admittedProjectId }).where(eq(issues.id, issueId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running", responsibleUserId: userId,
      contextSnapshot: { issueId, admittedProjectId, projectId: admittedProjectId } }).returning();
    await initializeRunIdentity(db, { companyId, runId: run!.id, issueId, responsibleUserId: userId, cause: "company_default" });
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const connectionId = connection.id;
    await db.insert(toolPolicies).values({ companyId, name: "Review the test call", policyType: "require_approval", selectors: { connectionId } });
    const managementContext = await connectionManagementService(db).authorize({ type: "agent", companyId, agentId,
      runId: run!.id, onBehalfOfUserId: userId }, "connections:test", { type: "connection_management", companyId,
      operation: "test", purpose: "tool", connectionId });
    await f.moveTask();
    await managementContext.reauthorize();
    const gateway = createTestToolGatewayService(db, { remoteHttpRequest: async () => { throw new Error("No external dispatch"); } });
    const testCall = () => gateway.executeTestCall({ companyId, agentId, userId, managementContext, connectionId,
      toolName: catalogEntry.toolName!, parameters: {} });
    const message = () => toolAccessPolicyService(db).decide({ companyId, actor: { actorType: "agent", actorId: agentId, agentId },
      runContext: { ...managementContext.workContext, heartbeatRunId: run!.id, originatingAgentId: agentId },
      request: { connectionId, toolName: "slack.send_message", upstreamToolName: "chat.postMessage", arguments: {} } });
    expect.soft((await message()).decision).toBe("require_approval");
    expect.soft((await testCall()).decision).toBe("ask_first");
    expect.soft(managementContext.workContext.projectId).toBe(admittedProjectId);
    await db.insert(toolPolicies).values({ companyId, name: "Block in destination", policyType: "block", selectors: { connectionId, projectId: f.p2 } });
    expect((await message()).reasonCode).toBe("deny_policy_block");
  });

  it("ends a held native turn on rotation of its admitted project's binding after a move", async () => {
    const f = await seed(), other = await seed();
    const secrets = secretService(db);
    const key = "HELD_PROJECT_BINDING";
    const secret = await secrets.create(f.companyId, { name: key, key, provider: "local_encrypted", value: randomUUID() });
    const env = { [key]: { type: "secret_ref" as const, secretId: secret.id, version: "latest" as const } };
    await db.update(projects).set({ env }).where(eq(projects.id, f.p1));
    await secrets.syncEnvBindingsForTarget(f.companyId, { targetType: "project", targetId: f.p1 }, env);
    await f.moveTask();
    const kinds = ["admitted", "legacy", "live", "workspace", "other", "preparing", "none"] as const;
    async function consumer(kind: typeof kinds[number]) {
      const owner = kind === "other" ? other : f;
      const { companyId, agentId } = owner;
      const projectId = kind === "live" ? f.p1 : owner.p2;
      const issueId = kind === "admitted" ? f.issueId : randomUUID();
      if (issueId !== f.issueId) await db.insert(issues).values({ id: issueId, companyId, projectId, title: kind, assigneeAgentId: agentId });
      const handoff = new Date().toISOString();
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId,
        runtimeMode: "native", status: "running", contextSnapshot: { issueId,
          ...(kind === "legacy" ? { projectId: f.p1 } : { projectId: kind === "none" ? f.p1 : projectId,
            admittedProjectId: ["none", "workspace", "live"].includes(kind) ? null : f.p1 }),
          ...(kind === "workspace" ? { paperclipWorkspace: { projectId: f.p1 } } : {}) },
        usageJson: { budgetDispatch: { admittedAt: handoff, ...(kind === "preparing" ? {} : { handedOffAt: handoff }) } },
      }).returning();
      return run!.id;
    }
    const ids: string[] = [];
    for (const kind of kinds) ids.push(await consumer(kind));
    await secrets.rotate(secret.id, { value: randomUUID() });
    const closed = await Promise.all(ids.map(async id => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      expect(run!.status).toBe("running");
      return run!.resultJson?.heldNativeConfigurationEnd === true;
    }));
    expect(kinds.filter((_, i) => closed[i])).toEqual(["admitted", "legacy", "live", "workspace"]);
  });

  it("isolates warm connection instructions by admission even when project environments are identical", async () => {
    const f = await seed();
    const { companyId, agentId, issueId } = f;
    await db.update(projects).set({ env: null }).where(eq(projects.companyId, companyId));
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const access = toolAccessService(db);
    const text = "Use the first project's review checklist.";
    await access.updateConnection(connection.id, { agentInstructions: { enabled: true, text } });
    const app = await access.finishGalleryAppConnection(companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
    });
    await db.update(toolProfileBindings).set({ targetType: "project", targetId: f.p1 })
      .where(eq(toolProfileBindings.profileId, app.profile.id));
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const companySkills = companySkillService(db);
    await companySkills.refreshInventory(companyId); // First-use inventory writes invalidate a cold snapshot.
    const warmPrepareCache = new WarmTurnPrepareCache();
    await f.moveTask(); // The live issue, workspace and responsible person stay identical across all preparations.
    async function prepare(admittedProjectId: string | null) {
      const context: Record<string, unknown> = { issueId, projectId: f.p2, admittedProjectId };
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue",
        status: "running", contextSnapshot: context }).returning();
      const prepared = await prepareHeartbeatExecutionConfiguration(db, {
        run: run!, agent: agent!,
        task: { issueId, context, responsibleUserId: f.userId, acceptedPlanContinuationWake: false,
          acceptedPlanWakeRoutingDecision: null, taskProjectContext: admittedProjectId ? { id: admittedProjectId, env: null } : null,
          routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
        config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: undefined },
        policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
          useIsolatedTaskDirectory: false, requestedExecutionWorkspaceMode: "agent_default", explicitTaskDirectory: false },
        environment: { selectedEnvironmentId: null, selectedEnvironmentForConfig: null, persistedNativeExecutionInput: null,
          resolvedInstanceSettings: await instanceSettingsService(db).get() },
        services: { secretsSvc: secretService(db), companySkills, warmPrepareCache,
          appendRunEvent: async () => {}, finalizeAiConnectionBusyDeferral: async () => { throw new Error("unexpected deferral"); } },
        onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => { throw new Error("unexpected AI connection"); },
        onIdentityRedactorPrepared: () => {},
      });
      if (!prepared.prepared) throw new Error("expected a prepared run");
      const lookup = prepared.nativeRunnerPreparationSpans.find(span => span.name === "warm_prepare_cache");
      const instructions = context.connectionInstructions as { text: string } | null;
      return { outcome: lookup?.attributes?.outcome, firstOnly: instructions?.text.includes(text) ?? false };
    }
    expect(await prepare(f.p1)).toEqual({ outcome: "miss", firstOnly: true });
    expect(await prepare(f.p1)).toEqual({ outcome: "hit", firstOnly: true });
    expect(await prepare(f.p2)).toEqual({ outcome: "miss", firstOnly: false });
    expect(await prepare(f.p2)).toEqual({ outcome: "hit", firstOnly: false });
    expect(await prepare(null)).toEqual({ outcome: "miss", firstOnly: false });
    expect(await prepare(null)).toEqual({ outcome: "hit", firstOnly: false });
  });

  it.each(["new", "legacy"])("keeps the %s run's project when a later wake coalesces after a move", async generation => {
    const f = await seed();
    let second: Awaited<ReturnType<typeof heartbeat.wakeup>> | undefined;
    during.set(f.issueId, async input => {
      // A move during dispatch can make the configuration fence re-prepare the
      // same run. Do not simulate a second downgrade on the new attempt.
      if (second) return;
      if (generation === "legacy") await db.update(heartbeatRuns).set({
        contextSnapshot: sql`${heartbeatRuns.contextSnapshot} - 'admittedProjectId'`,
      }).where(eq(heartbeatRuns.id, input.runId));
      await f.moveTask();
      second = await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, projectId: f.p2 } });
      expect(second?.id, "the second wake joined the running run").toBe(input.runId);
    });
    const run = await heartbeat.wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    await heartbeat.drainActiveRunExecutions();
    during.delete(f.issueId);
    expect(second?.id).toBe(run!.id);
    expect(second?.contextSnapshot).toMatchObject({ admittedProjectId: f.p1 });
    expect(await snapshotOf(run!.id)).toMatchObject({ admittedProjectId: f.p1 });
  }, 60_000);

  /** Move the admitted task to P2 as its executor starts. */
  async function runMovedAtPreparation(f: Awaited<ReturnType<typeof seed>>) {
    let moved = false;
    beforePreparation.set(f.issueId, async () => {
      if (moved) return;
      moved = true; await f.moveTask();
    });

    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    beforePreparation.delete(f.issueId);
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
    const finishedId = randomUUID(), wakeId = randomUUID();
    const now = new Date();
    await db.insert(heartbeatRuns).values({ id: finishedId, companyId: f.companyId, agentId: f.agentId, invocationSource: "assignment", status: "succeeded",
      finishedAt: now, contextSnapshot: { issueId: f.issueId, projectId: f.p1, admittedProjectId: f.p1 } });
    // The wake was saved while the task was in P1, so it carries P1; the task has moved to P2 since.
    const saved = { issueId: f.issueId, projectId: f.p1, admittedProjectId: f.p1, wakeReason: "issue_assigned" };
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId: f.companyId, agentId: f.agentId, source: "assignment", reason: "issue_assigned",
      status: "deferred_issue_execution", payload: { issueId: f.issueId, _paperclipWakeContext: saved } });
    await f.moveTask();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    await heartbeat.drainActiveRunExecutions();
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake?.runId).toBeTruthy();
    expect(await snapshotOf(wake!.runId!)).toMatchObject({ admittedProjectId: f.p2 });
  }, 60_000);

  it("mints the admission project from the task row it locks, not from a read taken before the lock", async () => {
    const f = await seed();
    // Leave the edit uncommitted until the admission is blocked on the issue row.
    let pending!: ReturnType<typeof heartbeat.wakeup>;
    await db.transaction(async tx => {
      await tx.update(issues).set({ projectId: f.p2 }).where(eq(issues.id, f.issueId));
      pending = heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId } });
      await expect.poll(async () => (await tx.execute(sql`select exists (select 1 from pg_stat_activity
        where pg_backend_pid() = any(pg_blocking_pids(pid))) as waiting`))[0]?.waiting, { timeout: 10_000 }).toBe(true);
    });
    const run = await pending;
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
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

  it("does not borrow the admitted scope for an unscoped low-trust destination", async () => {
    const f = await seed();
    await db.update(projects).set({ executionWorkspacePolicy: { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET,
      trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: f.companyId, rootIssueId: f.issueId } } } }).where(eq(projects.id, f.p1));
    await db.update(projects).set({ executionWorkspacePolicy: { authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET } } })
      .where(eq(projects.id, f.p2));
    const run = await runMovedAtPreparation(f);
    const [finished] = await db.select({ errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
    expect(finished?.errorCode).toBe("missing_low_trust_boundary_scope");
    expect((await snapshotOf(run.id)).executionPolicy).toBeUndefined();
  });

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
    expect(await readReceipt(run!.id)).toMatchObject({ admitted: false, original: false, moved: false });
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
    // Managed MCP is available on the local Codex adapter. Stop at the CLI boundary.
    await db.update(agents).set({ adapterType: "codex_local", adapterConfig: { cwd: home, command: "/bin/true" } }).where(eq(agents.id, f.agentId));
    const run = await runMovedAtPreparation(f);
    const minted = await db.select({ id: toolMcpGatewayTokens.gatewayId }).from(toolMcpGatewayTokens)
      .where(eq(toolMcpGatewayTokens.subjectId, run.id));
    const selected = minted.map(token => token.id);
    expect(selected).toContain(admittedGateway!.id);
    expect(selected).not.toContain(movedToGateway!.id);
  }, 60_000);
});
