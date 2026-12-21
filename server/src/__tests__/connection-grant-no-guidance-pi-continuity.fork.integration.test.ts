// Fork integration test (real embedded Postgres, real configuration/session preparation, real gateway discovery and
// the real native resume gate; no provider process is started). Granting one agent a brand-new rest_api connection
// with no guidance text changes only its tool assignment; its kept Pi conversation must stay and re-attach, while a
// connection with guidance resets it and another agent's configuration fingerprint is untouched.
import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions,
  agents,
  companies,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  toolApplications,
  toolCatalogEntries,
  toolConnections,
} from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { companySkillService } from "../services/company-skills.js";
import { syncConnectionCredentialBindings } from "../services/connection-credential-bindings.js";
import { CANNY_TOOLS, cannyRisk } from "../services/connectors/canny/catalog.js";
import { liveAppContext, LIVE_APP_CONTRACT } from "../services/native-runtime/app-tool-contract.js";
import { rebindNativeSessionCheckpoint, nativeToolContractFingerprintForTarget } from "../services/native-runtime/native-session-resume.js";
import { resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { environmentService } from "../services/environments.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { resolveHeartbeatAdapterSession, prepareHeartbeatSession, type HeartbeatAdapterSessionInput } from "../services/heartbeat/session-preparation.js";
import { selectHeartbeatRuntime } from "../services/heartbeat/runtime-selection.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { issueService } from "../services/issues.js";
import { secretService } from "../services/secrets.js";
import { toolAccessService } from "../services/tool-access.js";
import { descriptorHash, stableHash } from "../services/tool-catalog-hash.js";
import { canonicalNativeRuntimeContextDigest } from "../vendor/paperclip-runner/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping connection grant continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("granting one agent a new no-guidance rest_api connection keeps its Pi conversation (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let gateway: ReturnType<typeof createTestToolGatewayService>;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("connection-grant-pi-");
    db = createDb(temporary.connectionString);
    gateway = createTestToolGatewayService(db);
    registerAssignedMcpGateway(db, gateway);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-connection-grant-pi-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  type Fixture = Awaited<ReturnType<typeof seed>>;
  type Lane = "a" | "b";

  async function seed() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Connection grant ${companyId.slice(0, 6)}`, issuePrefix: `CG${companyId.slice(0, 6).toUpperCase()}` });
    const lane = async (label: string) => {
      const agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name: label, adapterType: "paperclip_runner", status: "active", adapterConfig: { ...piConfig } });
      await db.insert(issues).values({ id: issueId, companyId, title: `${label} work`, status: "in_progress", assigneeAgentId: agentId, issueNumber: label === "A" ? 1 : 2 });
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const bundle = await agentInstructionsService(db).materializeManagedBundle(agent!, { "AGENTS.md": `# ${label} instructions\nWork.\n` },
        { entryFile: "AGENTS.md", replaceExisting: true });
      await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, ...piConfig } }).where(eq(agents.id, agentId));
      return { agentId, issueId, sessionId };
    };
    return { companyId, a: await lane("A"), b: await lane("B") };
  }

  function laneOf(f: Fixture, which: Lane) {
    return f[which];
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture, which: Lane) {
    const target = laneOf(f, which);
    const [agent] = await db.select().from(agents).where(eq(agents.id, target.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: target.agentId, issueId: target.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: target.issueId, taskKey: target.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: { issueId: target.issueId, context: { issueId: target.issueId }, responsibleUserId: null, adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: undefined },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace" },
      environment: { selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment,
        environmentSelectionSnapshot: null, resolvedInstanceSettings, persistedNativeExecutionInput: null },
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db),
        appendRunEvent: async (runRow: { companyId: string; id: string; agentId: string }, event: object) => {
          await appendHeartbeatRunEvent(db, { companyId: runRow.companyId, runId: runRow.id, agentId: runRow.agentId, ...event } as never);
        },
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no shared AI connection is bound in this fixture"); } },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    const [taskSession] = await db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.agentId, target.agentId), eq(agentTaskSessions.taskKey, target.issueId),
    ));
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context: { issueId: target.issueId }, issueRef: { id: target.issueId }, issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: taskSession ?? null, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: configured.runtimeConfig, agentIdentity: configured.agentIdentity, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
        secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries,
        routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "instance_default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const { sessionConfigMetadata } = session;
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: target.sessionId },
      session.configuredModel, sessionConfigMetadata);
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: target.agentId, adapterType: "paperclip_runner", taskKey: target.issueId,
      sessionParamsJson, sessionDisplayId: target.sessionId, lastRunId: run!.id, lastError: null });
    return { run: run!, configured, session, agent: agent! };
  }

  async function createRestConnection(companyId: string, options: { guidance?: string } = {}) {
    const secret = await secretService(db).create(companyId, { name: `Canny key ${randomUUID().slice(0, 8)}`,
      provider: "local_encrypted", value: `canny-secret-${randomUUID()}` });
    const config = { sourceTemplateKey: "canny", connectionMethodKey: "rest-api-key", url: "https://canny.io/api/v1" };
    const credentialSecretRefs = [{ secretId: secret.id, versionSelector: "latest", configPath: "credentials.authorization",
      required: true, label: "Canny API key" }];
    const credentialRefs = [{ name: "credentials.authorization", secretId: secret.id, version: "latest",
      placement: "header", key: "Authorization", prefix: "Bearer " }];
    const application = await db.insert(toolApplications).values({ companyId, applicationKey: `canny-${randomUUID().slice(0, 8)}`,
      name: "Canny", type: "rest_api", status: "draft" }).returning().then((rows) => rows[0]!);
    const connection = await db.insert(toolConnections).values({ companyId, applicationId: application.id, name: "Canny",
      uid: `canny/${randomUUID()}`, transport: "rest_api", authKind: "api_key", credentialPolicy: "shared",
      credentialSource: "paperclip_vault", status: "draft", enabled: false, healthStatus: "healthy",
      agentInstructions: options.guidance !== undefined ? { enabled: true, text: options.guidance } : null,
      config, transportConfig: config, credentialSecretRefs, credentialRefs }).returning().then((rows) => rows[0]!);
    await db.insert(connectionGrants).values({ companyId, connectionId: connection.id, kind: "organization",
      credentialSecretRefs, status: "active", isDefault: true });
    await syncConnectionCredentialBindings(db, connection);
    const entries = [];
    for (const tool of CANNY_TOOLS) {
      const risk = cannyRisk(tool.name);
      const entry = await db.insert(toolCatalogEntries).values({ companyId, applicationId: application.id, connectionId: connection.id,
        entryKind: "tool", name: tool.name, toolName: tool.name, title: tool.title ?? null, description: tool.description ?? null,
        inputSchema: tool.inputSchema ?? {}, annotations: tool.annotations ?? {}, riskLevel: risk,
        isReadOnly: risk === "read", isWrite: risk === "write", isDestructive: risk === "destructive", status: "active",
        versionHash: descriptorHash(tool, risk), schemaHash: stableHash(tool.inputSchema ?? {}) }).returning().then((rows) => rows[0]!);
      entries.push(entry);
    }
    return { connection, entries, listBoards: entries.find((entry) => entry.toolName === "canny_list_boards")! };
  }

  async function selectForRun(f: Fixture, which: Lane, ready: Awaited<ReturnType<typeof prepareRun>>) {
    const target = laneOf(f, which);
    const [agent] = await db.select().from(agents).where(eq(agents.id, target.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, target.issueId));
    const [run] = await db.update(heartbeatRuns).set({ status: "running", nativeSessionId: target.sessionId })
      .where(eq(heartbeatRuns.id, ready.run.id)).returning();
    const [taskSession] = await db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.agentId, target.agentId), eq(agentTaskSessions.taskKey, target.issueId),
    ));
    const { configFreshnessResultMetadata } = await resolveHeartbeatAdapterSession({
      agent: agent!, task: { context: run!.contextSnapshot!, taskKey: target.issueId, issueId: target.issueId,
        continuationSummary: null, executionContinuation: null },
      session: { runtime: { sessionId: null }, taskSession, sessionCodec: getAdapterSessionCodec("paperclip_runner"),
        explicitResumeSessionDisplayId: null, runtimeSessionParams: null, managedAiRuntime: undefined, prepared: ready.session },
      workspace: { latestWorkspaceConfigMetadata: {}, workspaceConfigFreshness: {}, resolvedWorkspaceReusePolicy: {}, workspaceReuseRequest: {},
        runtimeWorkspaceWarnings: [] } as unknown as HeartbeatAdapterSessionInput["workspace"],
      evaluateSessionCompaction: createHeartbeatRunState(db).evaluateSessionCompaction,
    });
    const now = new Date();
    const selected = await selectHeartbeatRuntime(db, {
      run: run!, agent: agent!, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true,
        runtimeConfig: {}, adapterConfig: agent!.adapterConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext: null, context: { ...run!.contextSnapshot, paperclipTaskMarkdown: "Continue" },
        executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: ready.session.taskResumeSessionId,
        configFreshness: configFreshnessResultMetadata, isFailedChatRunRetry: false, getFreshSessionHandoff: ready.session.getFreshSessionHandoff },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home, repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: { id: randomUUID(), companyId: f.companyId,
          environmentId: null, executionWorkspaceId: null, issueId: target.issueId, heartbeatRunId: run!.id, status: "active", leasePolicy: "ephemeral", provider: null,
          providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null,
          metadata: null, createdAt: now, updatedAt: now } } },
      config: { runtimeConfig: ready.configured.runtimeConfig, runtimeSkillEntries: ready.configured.runtimeSkillEntries, runScopedMentionedSkillKeys: [],
        instructionCopy: null, agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
      onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
    });
    return { selected, run: run!, agent: agent!, issue: issue! };
  }

  async function keepNativeCheckpoint(f: Fixture, runId: string, sessionId: string, execution: Record<string, unknown>) {
    const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", nativeSessionId: sessionId, nativeIssueId: f.a.issueId,
      runnerProfileJson: { ...(current!.runnerProfileJson as Record<string, unknown>), nativeExecutionInput: execution,
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "retained-thread", providerSessionId: "retained-thread",
          identity: { companyId: f.companyId, agentId: f.a.agentId, issueId: f.a.issueId, runId, sessionId } } } })
      .where(eq(heartbeatRuns.id, runId));
  }

  async function activeProbe(f: Fixture, which: Lane) {
    const target = laneOf(f, which);
    return db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: target.agentId, issueId: target.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: target.issueId } }).returning().then((rows) => rows[0]!.id);
  }

  async function liveTools(companyId: string, agentId: string, runId: string, issueId: string, catalogEntryIds: string[]) {
    const binding = { companyId, agentId, runId, issueId };
    const session = await gateway.createSession(binding);
    try {
      const tools = await gateway.resolveRunTools({ ...binding, sessionToken: session.token, catalogEntryIds });
      return tools.map((tool) => tool.catalogEntryId);
    } finally { await gateway.revokeSession({ companyId, sessionId: session.id, agentScope: { agentId, runId } }); }
  }

  it("keeps the Pi task session and native checkpoint for one agent's no-guidance grant, lists the new tool, and leaves another agent's fingerprint untouched", async () => {
    const f = await seed();
    const firstA = await prepareRun(f, "a");
    const firstB = await prepareRun(f, "b");
    const firstSelection = await selectForRun(f, "a", firstA);
    if (!firstSelection.selected || !firstSelection.selected.nativeExecution || !("runtimeContext" in firstSelection.selected.nativeExecution)) {
      throw new Error("No Pi execution for the first run");
    }
    const savedA = firstSelection.selected.nativeExecution;
    savedA.session.normalizedSessionId = f.a.sessionId;
    expect(savedA.runtimeContext.mcp.assignmentSetId).toBe(LIVE_APP_CONTRACT);
    expect(firstSelection.selected.toolRefreshOnResume).toBe(true);
    await keepNativeCheckpoint(f, firstA.run.id, f.a.sessionId, savedA as unknown as Record<string, unknown>);

    const beforeSnapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: { id: f.a.agentId, companyId: f.companyId }, runId: firstA.run.id });
    expect(beforeSnapshot.bindingId).toBeNull();
    const probeA = await activeProbe(f, "a");
    const probeB = await activeProbe(f, "b");
    expect(await liveTools(f.companyId, f.a.agentId, probeA, f.a.issueId, [])).toEqual([]);

    const { connection, entries, listBoards } = await createRestConnection(f.companyId);
    // Grant the new connection to agent A alone with no guidance text.
    await toolAccessService(db).finishGalleryAppConnection(f.companyId, connection.id, {
      enabledCatalogEntryIds: [listBoards.id], askFirstCatalogEntryIds: [], access: { agentIds: [f.a.agentId] },
    });
    const [granted] = await db.select().from(toolConnections).where(eq(toolConnections.id, connection.id));
    expect(granted!.agentInstructions).toBeNull();
    const unavailable: unknown[] = [];
    expect(await gateway.resolveConnectionInstructionsForRun(
      { companyId: f.companyId, agentId: f.a.agentId, runId: probeA, issueId: f.a.issueId }, unavailable)).toBeNull();
    expect(unavailable).toEqual([]);

    const afterSnapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: { id: f.a.agentId, companyId: f.companyId }, runId: firstA.run.id });
    expect(afterSnapshot.bindingId).not.toBeNull();
    expect(afterSnapshot.digest).not.toBe(beforeSnapshot.digest);
    expect(afterSnapshot.assignmentSetId).not.toBe(beforeSnapshot.assignmentSetId);

    const secondA = await prepareRun(f, "a");
    const secondB = await prepareRun(f, "b");
    // The no-guidance grant changes neither the fingerprint nor the kept task session.
    expect(secondA.session.sessionConfigFreshness.reset).toBe(false);
    expect(secondA.session.sessionConfigFreshness.changedCategories).toEqual([]);
    expect(secondA.session.resetTaskSession).toBe(false);
    expect(secondA.session.taskResumeSessionId).toBe(f.a.sessionId);
    expect(secondA.session.sessionConfigMetadata.fingerprint).toBe(firstA.session.sessionConfigMetadata.fingerprint);
    // CONTROL B: the other agent's fingerprint and kept session did not move.
    expect(secondB.session.sessionConfigMetadata.fingerprint).toBe(firstB.session.sessionConfigMetadata.fingerprint);
    expect(secondB.session.sessionConfigFreshness.reset).toBe(false);
    expect(secondB.session.sessionConfigFreshness.changedCategories).toEqual([]);
    expect(secondB.session.taskResumeSessionId).toBe(f.b.sessionId);
    expect((await resolveNativeRuntimeMcpSnapshot({ db, agent: { id: f.b.agentId, companyId: f.companyId }, runId: secondB.run.id })).bindingId).toBeNull();

    const secondSelection = await selectForRun(f, "a", secondA);
    expect(secondSelection.selected?.selected).toBe(true);
    expect(secondSelection.selected?.nativeExecution && "runtimeContext" in secondSelection.selected.nativeExecution).toBe(true);
    expect(secondSelection.selected?.nativeResumeCheckpoint).not.toBeNull();
    if (!secondSelection.selected?.nativeExecution || !("runtimeContext" in secondSelection.selected.nativeExecution)) throw new Error("No next Pi execution");
    expect(secondSelection.selected.nativeExecution.session.normalizedSessionId).toBe(f.a.sessionId);
    expect(secondSelection.selected.toolRefreshOnResume).toBe(true);
    expect(liveAppContext(secondSelection.selected.nativeExecution.runtimeContext)).toBe(true);
    // The new REST tool is listed to agent A through the real gateway, and not to agent B.
    expect(await liveTools(f.companyId, f.a.agentId, secondA.run.id, f.a.issueId, [listBoards.id])).toEqual([listBoards.id]);
    expect(await liveTools(f.companyId, f.b.agentId, probeB, f.b.issueId, [listBoards.id])).toEqual([]);

    // The tool-snapshot gate: the real selected Pi capability (toolRefreshOnResume) is what carries the new assignment
    // snapshot to a kept session; without it the changed tool snapshot starts a fresh session.
    expect(entries.length).toBe(CANNY_TOOLS.length);
    const priorExec = structuredClone(firstSelection.selected.nativeExecution) as typeof savedA;
    priorExec.runtimeContext.mcp = beforeSnapshot;
    priorExec.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(priorExec.runtimeContext);
    const currentExec = structuredClone(secondSelection.selected.nativeExecution) as typeof savedA;
    currentExec.binding.runId = secondA.run.id;
    currentExec.runtimeContext.mcp = afterSnapshot;
    currentExec.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(currentExec.runtimeContext);
    const [savedRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, firstA.run.id));
    const previousRun = { id: firstA.run.id, companyId: f.companyId, agentId: f.a.agentId, nativeSessionId: f.a.sessionId,
      runnerProfileJson: { ...(savedRow!.runnerProfileJson as Record<string, unknown>), nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc", { liveApps: false }),
        nativeExecutionInput: priorExec } };
    expect(rebindNativeSessionCheckpoint({ previousRun, currentExecution: currentExec, toolRefreshOnResume: true })?.sessionId).toBe("retained-thread");
    expect(rebindNativeSessionCheckpoint({ previousRun, currentExecution: currentExec, toolRefreshOnResume: false })).toBeNull();
  }, 180_000);

  it("CONTROL A: the same connection with guidance text starts the conversation over, as today", async () => {
    const f = await seed();
    const first = await prepareRun(f, "a");
    const { connection, listBoards } = await createRestConnection(f.companyId, { guidance: "Call canny_list_boards first." });
    await toolAccessService(db).finishGalleryAppConnection(f.companyId, connection.id, {
      enabledCatalogEntryIds: [listBoards.id], askFirstCatalogEntryIds: [], access: { agentIds: [f.a.agentId] },
    });
    const [granted] = await db.select().from(toolConnections).where(eq(toolConnections.id, connection.id));
    expect(granted!.agentInstructions).toMatchObject({ enabled: true, text: "Call canny_list_boards first." });
    const probeA = await activeProbe(f, "a");
    expect(await gateway.resolveConnectionInstructionsForRun(
      { companyId: f.companyId, agentId: f.a.agentId, runId: probeA, issueId: f.a.issueId })).not.toBeNull();
    const second = await prepareRun(f, "a");
    expect(second.configured.runtimeConfig.paperclipConnectionInstructions).not.toBeNull();
    expect(first.session.resetTaskSession).toBe(false);
    expect(second.session.resetTaskSession).toBe(true);
    expect(second.session.sessionConfigFreshness.reset).toBe(true);
    expect(second.session.sessionConfigFreshness.changedCategories).toContain("adapterConfig");
  }, 120_000);
});
