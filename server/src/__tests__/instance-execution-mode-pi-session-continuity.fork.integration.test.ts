// Fork integration test (real embedded Postgres, the real environment selection, execution configuration and
// session preparation; no sandbox provider or model provider is started). When the instance's executionMode is
// forced to kubernetes, the fresh selection moves the run onto the managed Kubernetes environment. A saved Pi
// task session must keep its conversation across that forced move; a non-Pi session still starts over.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agents, companies, createDb, environments, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { executionWorkspaceService } from "../services/execution-workspaces.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { resolveCoreTrustPreset } from "../services/trust-preset-resolver.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { selectHeartbeatEnvironment } from "../services/heartbeat/environment-selection.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping instance execution mode session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("a saved Pi task session across an executionMode-forced environment move (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("instance-execution-mode-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-instance-execution-mode-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
    if (home) await rm(home, { recursive: true, force: true });
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };
  const codexConfig = { provider: "codex", model: "gpt-5.6-sol" };

  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function seed(agentConfig: Record<string, unknown>, explicitEnvironment: "e1" | null = null) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), kubernetesEnvironmentId = randomUUID();
    const e1 = randomUUID(), e2 = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Instance execution mode fixture", issuePrefix: `M${companyId.slice(0, 6)}` });
    await db.insert(environments).values([
      { id: kubernetesEnvironmentId, name: `Managed Kubernetes ${companyId}`, driver: "sandbox", status: "active",
        config: { provider: "kubernetes", image: "fixture/kubernetes:latest" }, envVars: {}, metadata: { managedKubernetesSandbox: true } },
      { id: e1, name: `Explicit E1 ${companyId}`, driver: "sandbox", status: "active",
        config: { provider: "fake", image: "fixture/e1:latest" }, envVars: {} },
      { id: e2, name: `Explicit E2 ${companyId}`, driver: "sandbox", status: "active",
        config: { provider: "fake", image: "fixture/e2:latest" }, envVars: {} },
    ]);
    const settings = instanceSettingsService(db);
    await settings.update({ defaultEnvironmentId: null });
    await settings.updateGeneral({ executionMode: "any" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle",
      defaultEnvironmentId: explicitEnvironment === "e1" ? e1 : null, adapterConfig: agentConfig });
    await db.insert(issues).values({ id: issueId, companyId, title: "Daily work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    return { companyId, agentId, issueId, kubernetesEnvironmentId, e1, e2, agent: agent!, sessionId: randomUUID() };
  }

  /** One heartbeat's real environment selection, configuration and session preparation; no provider is started. */
  async function prepareRun(f: Fixture, opts: { save?: boolean } = {}) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    const trustPreset = resolveCoreTrustPreset({ companyId: f.companyId, agent,
      issue: { companyId: f.companyId, executionPolicy: issue!.executionPolicy },
      run: { companyId: f.companyId, executionPolicy: null } });
    const environmentSelection = await selectHeartbeatEnvironment(db, {
      run: run!,
      agent: agent!,
      task: {
        freshWorkspace: null,
        issueRef: issue!,
        issueContext: issue!,
        issueId: f.issueId,
        context: { issueId: f.issueId },
        executionProjectId: issue!.projectId ?? null,
        workspaceProjectContext: null,
        boundSourceWorkspace: null,
        hasSelectedWorkspaceSource: false,
        taskWorkspaceIntent: issue!.workspaceSelection ?? null,
        responsibleUserId: issue!.responsibleUserId ?? null,
      },
      policy: {
        trustPreset,
        requestedExecutionWorkspaceMode: "shared_workspace",
        isolatedWorkspacesEnabled: false,
        projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null,
      },
      config: {
        config: agent!.adapterConfig as Record<string, unknown>,
        sourceWorkspaceConfig: agent!.adapterConfig as Record<string, unknown>,
        issueAssigneeOverrides: null,
      },
      services: {
        executionWorkspacesSvc: executionWorkspaceService(db),
        environmentsSvc: environmentService(db),
        instanceSettings: instanceSettingsService(db),
        findSharedWorkspaceHolder: async () => null,
        findExecutionWorkspaceHolder: async () => null,
      },
    } as never);
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!,
      agent: agent!,
      task: {
        issueId: f.issueId,
        context: { issueId: f.issueId },
        responsibleUserId: issue!.responsibleUserId ?? null,
        acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null,
        routineEnvContext: { routineId: null, env: null, responsibleUserId: null },
      },
      config: { sourceWorkspaceConfig: agent!.adapterConfig as Record<string, unknown>, aiBinding: undefined },
      policy: {
        trustPreset,
        useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false,
        requestedExecutionWorkspaceMode: "shared_workspace",
      },
      environment: environmentSelection,
      services: {
        secretsSvc: secretService(db),
        companySkills: companySkillService(db),
        appendRunEvent: async (runRow: { companyId: string; id: string; agentId: string }, event: object) => {
          await appendHeartbeatRunEvent(db, { companyId: runRow.companyId, runId: runRow.id, agentId: runRow.agentId, ...event } as never);
        },
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no shared AI connection is bound in this fixture"); },
      },
      onFailureSecretsResolved: () => {},
      onManagedAiRuntimeAcquired: () => {},
      onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const session = await prepareHeartbeatSession(db, {
      run: run!,
      agent: agent!,
      task: {
        context: { issueId: f.issueId },
        issueRef: { id: f.issueId },
        issueContext: { updatedAt: issue!.updatedAt },
        taskProjectContext: null,
        workspaceProjectContext: null,
        wakeCommentId: null,
        acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null,
      },
      session: {
        taskSession: taskSession ?? null,
        taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null,
        sessionCodec: getAdapterSessionCodec("paperclip_runner"),
      },
      config: {
        runtimeConfig: configured.runtimeConfig,
        agentIdentity: configured.agentIdentity,
        issueAssigneeOverrides: null,
        originalAiIssueOverrides: null,
        managedAiRuntime: undefined,
        aiBinding: undefined,
        requestedAiBinding: undefined,
        secretManifest: configured.secretManifest,
        runtimeSkillEntries: configured.runtimeSkillEntries,
        routineEnvContext: { env: null },
      },
      workspace: {
        requestedExecutionWorkspaceMode: "shared_workspace",
        effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null,
        executionPolicy: environmentSelection.executionPolicy,
        requestedReusableExecutionWorkspaceConfig: null,
        reusableExistingExecutionWorkspace: null,
      },
      environment: {
        environmentResolution: environmentSelection.environmentResolution,
        selectedEnvironmentId: environmentSelection.selectedEnvironmentId,
        selectedEnvironmentForConfig: environmentSelection.selectedEnvironmentForConfig,
      },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    if (!opts.save) return { run: run!, session, environmentSelection };
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      session.configuredModel, session.sessionConfigMetadata);
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: f.issueId, sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: run!.id, lastError: null });
    return { run: run!, session, environmentSelection };
  }

  it("a Pi agent keeps its session across an executionMode-forced move to the managed Kubernetes environment", async () => {
    const f = await seed(piConfig);
    const first = await prepareRun(f, { save: true });
    expect(first.environmentSelection.environmentResolution.source).toBe("default");
    expect(first.environmentSelection.selectedEnvironmentId).not.toBe(f.kubernetesEnvironmentId);

    await instanceSettingsService(db).updateGeneral({ executionMode: "kubernetes" });
    const second = await prepareRun(f);

    expect(second.environmentSelection.environmentResolution.source).toBe("default");
    expect(second.environmentSelection.selectedEnvironmentId).toBe(f.kubernetesEnvironmentId);
    expect(second.environmentSelection.executionPolicy?.executionMode).toBe("kubernetes");
    expect(second.session.resetTaskSession).toBe(false);
    expect(second.session.taskResumeSessionId).toBe(f.sessionId);
  });

  it("control: a non-Pi agent starts over across an executionMode-forced move to the managed Kubernetes environment", async () => {
    const f = await seed(codexConfig);
    await prepareRun(f, { save: true });

    await instanceSettingsService(db).updateGeneral({ executionMode: "kubernetes" });
    const second = await prepareRun(f);

    expect(second.environmentSelection.selectedEnvironmentId).toBe(f.kubernetesEnvironmentId);
    expect(second.session.resetTaskSession).toBe(true);
    expect(second.session.taskResumeSessionId).toBeNull();
  });

  it("control: a Pi agent with an explicit environment starts over when that explicit environment changes", async () => {
    const f = await seed(piConfig, "e1");
    const first = await prepareRun(f, { save: true });
    expect(first.environmentSelection.environmentResolution.source).toBe("agent");
    expect(first.environmentSelection.selectedEnvironmentId).toBe(f.e1);

    await db.update(agents).set({ defaultEnvironmentId: f.e2 }).where(eq(agents.id, f.agentId));
    const second = await prepareRun(f);

    expect(second.environmentSelection.environmentResolution.source).toBe("agent");
    expect(second.environmentSelection.selectedEnvironmentId).toBe(f.e2);
    expect(second.session.resetTaskSession).toBe(true);
    expect(second.session.taskResumeSessionId).toBeNull();
  });
});
