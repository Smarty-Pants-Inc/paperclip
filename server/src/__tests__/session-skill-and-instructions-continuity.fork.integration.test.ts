// Fork integration test (real embedded Postgres, the real configuration and session preparation; the provider is never
// started). A saved Pi task session survives a new version of a selected skill, and it survives an edit of the agent's
// instructions. Both together must keep it too: the session reads the new skill lease and the new instructions at its next
// turn. Anything else that differs (a skill removed or renamed, an adapter setting changed) still resets it.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { agentRoutes } from "../routes/agents.js";
import { routeApp } from "./helpers/route-test-harness.js";
import { agentService } from "../services/agents.js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, companySecretBindings, createDb, heartbeatRuns, issues, principalPermissionGrants, toolConnectionInstalls, toolConnections, toolProfileBindings, toolProfiles, type Db } from "@paperclipai/db";
import { toolPolicies } from "@paperclipai/db";
import { directAppToolName } from "@paperclipai/shared";
import { assignedToolName, CALL_TOOL, SEARCH_TOOL, registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { liveAppsForExecution } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import oldContext from "./fixtures/pi-v8-context.fork.json" with { type: "json" };
import { toolAccessService } from "../services/tool-access.js";
import { mcpSkillsService } from "../services/mcp-skills.js";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { agentInstructionRevisionService } from "../services/agent-instruction-revisions.js";
import { connectionInstructionsWithUnavailableNotice, type ConnectionInstructionOmission } from "../services/connection-instructions.js";
import { rebindNativeSessionCheckpoint, nativeToolContractFingerprintForTarget } from "../services/native-runtime/native-session-resume.js";
import { matchesRemoteWarmExecution, nativeControllerMigrationDescriptor, piPackPredecessorMatches } from "../services/native-runtime/native-session-executor.js";
import { readAgentInstructionsUpdateNotice, selectHeartbeatRuntime } from "../services/heartbeat/runtime-selection.js";
import { resolveHeartbeatNativeRuntimeMode } from "../services/native-runtime/runtime-mode.js";
import { issueService } from "../services/issues.js";
import { materializeNativeAgentBlockerContinuation, materializeNativeEnvironmentBlockerRetry } from "../services/native-runtime/native-provider-capacity-retry.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { prepareRuntimeContextSource, resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { canonicalNativeRuntimeContextDigest } from "../vendor/paperclip-runner/index.js";
import { LIVE_APP_CONTRACT } from "../services/native-runtime/app-tool-contract.js";
import { createRemoteMcpToolFixture, createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession, resolveHeartbeatAdapterSession, type HeartbeatAdapterSessionInput } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  sessionConfigMetadataOwingNotice,
} from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// These cases hold the rule from before conversation-keep-rule.fork.ts and its exact-match comparisons, which its switch gives back.
const keepRuleSwitch = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});
afterAll(() => { if (keepRuleSwitch.before === undefined) delete process.env[keepRuleSwitch.name]; else process.env[keepRuleSwitch.name] = keepRuleSwitch.before; });

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping skill and instructions session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("a saved Pi task session, a skill version bump and an instructions edit (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("skill-and-instructions-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-skill-and-instructions-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    // The disposable fixture contains immutable skill bundles; make only its own directories writable for removal.
    if (home) await removeNativeHarnessBackup(home);
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Skill and instructions fixture", issuePrefix: `K${companyId.slice(0, 6)}` });
    const skills = companySkillService(db);
    const skill = await skills.createLocalSkill(companyId, { name: "Hiring models", markdown: "# Hiring models\nVersion one.\n" });
    const other = await skills.createLocalSkill(companyId, { name: "Org rules", markdown: "# Org rules\nUnchanged.\n" });
    const extra = await skills.createLocalSkill(companyId, { name: "Extra skill", markdown: "# Extra\nNot selected at first.\n" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { ...piConfig, paperclipSkillSync: { desiredSkills: [skill.key, other.key] } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Daily work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const bundle = await agentInstructionsService(db).materializeManagedBundle(agent!, { "AGENTS.md": "# Instructions\nVersion one.\n" },
      { entryFile: "AGENTS.md", replaceExisting: true });
    await db.update(agents).set({ adapterConfig: bundle.adapterConfig }).where(eq(agents.id, agentId));
    await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, ...piConfig, paperclipSkillSync: { desiredSkills: [skill.key, other.key] } } })
      .where(eq(agents.id, agentId));
    const editorId = randomUUID();
    await db.insert(authUsers).values({ id: editorId, name: "Editor", email: `${editorId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: editorId, membershipRole: "operator" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: editorId, permissionKey: "agents:configure", scope: { agentIds: [agentId] } });
    // A real native session id: the kept session is resumed only when the id names a native session.
    return { companyId, agentId, issueId, skill, other, extra, skills, editorId, sessionId: randomUUID(), lastInstructions: (() => "") as () => string };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  /** A new version of the instructions, through the canonical commit the Instructions tab uses. */
  async function editInstructions(f: Fixture, text?: string) {
    const target = { companyId: f.companyId, agentId: f.agentId };
    const service = agentInstructionRevisionService(db);
    const [editor] = await db.select().from(authUsers).where(eq(authUsers.id, f.editorId));
    const actor = { type: "board" as const, userId: editor!.id, source: "session" as const, isInstanceAdmin: false, companyIds: [f.companyId],
      memberships: [{ companyId: f.companyId, membershipRole: "operator", status: "active" }] } as unknown as Parameters<typeof service.commit>[1];
    const current = await service.readCurrent(target, actor);
    const content = text ?? `# Instructions\nVersion ${randomUUID()}.\n`;
    f.lastInstructions = () => content;
    await service.commit({ ...target, entryFile: "AGENTS.md", content,
      baseRevisionId: current?.revision.id ?? null, source: "board" }, actor);
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture, opts: { retryId?: string; envChanged?: boolean; standing?: { text: string; digest: string } | null; omissions?: readonly ConnectionInstructionOmission[]; context?: Record<string, unknown>; save?: "delivered" | "failed" | "failed-before-the-debt-was-kept" } = {}) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = opts.retryId
      ? await db.update(heartbeatRuns).set({ status: "running", issueId: f.issueId, scopeKind: "issue" }).where(eq(heartbeatRuns.id, opts.retryId)).returning()
      : await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
          scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: null, adoptingLiveRunner: false,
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
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const context: Record<string, unknown> = { issueId: f.issueId, ...(opts.retryId ? run!.contextSnapshot : {}), ...opts.context };
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context, issueRef: { id: f.issueId }, issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: taskSession ?? null, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: opts.standing === undefined ? configured.runtimeConfig
          : { ...configured.runtimeConfig, paperclipConnectionInstructions: opts.standing },
        ...(opts.omissions ? { connectionInstructionOmissions: opts.omissions } : {}), agentIdentity: configured.agentIdentity, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
        secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries,
        routineEnvContext: { env: opts.envChanged ? { REGION: "updated" } : null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "instance_default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    if (opts.retryId) return { run: run!, configured, session };
    // Settle the run, then save it as the run writer does: the task session keeps this run's fingerprint.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    // How the run's save is written: a run that delivered, a run that failed before its turn was dispatched (it records what it was to deliver
    // as owed), and the same failure as the earlier build wrote it (the current fingerprints and nothing owed).
    const saved = opts.save === "failed" ? sessionConfigMetadataOwingNotice(session.sessionConfigMetadata) : session.sessionConfigMetadata;
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      session.configuredModel, saved);
    // The row is written by the run writer's own upsert (run-state), as the completion and failure paths write it.
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
      sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: run!.id, lastError: null });
    return { run: run!, configured, session };
  }

  async function selectPiRun(agent: typeof agents.$inferSelect, issue: typeof issues.$inferSelect,
    run: typeof heartbeatRuns.$inferSelect, ready: Awaited<ReturnType<typeof prepareRun>>, freshness?: Record<string, unknown>) {
    const now = new Date();
    return selectHeartbeatRuntime(db, {
      run, agent, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true,
        runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
      task: { issueRef: issue, issueContext: null, context: { ...run.contextSnapshot, paperclipTaskMarkdown: "Continue" },
        executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: ready.session.taskResumeSessionId,
        configFreshness: freshness, isFailedChatRunRetry: false, getFreshSessionHandoff: ready.session.getFreshSessionHandoff,
        authorizeSavedContext: ready.session.authorizeSavedContext, instructionsReplayed: ready.session.instructionsReplayed },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home, repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: { id: randomUUID(), companyId: agent.companyId,
          environmentId: null, executionWorkspaceId: null, issueId: issue.id, heartbeatRunId: run.id, status: "active", leasePolicy: "ephemeral", provider: null,
          providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null,
          metadata: null, createdAt: now, updatedAt: now } } },
      config: { runtimeConfig: ready.configured.runtimeConfig, runtimeSkillEntries: ready.configured.runtimeSkillEntries, runScopedMentionedSkillKeys: [],
        instructionCopy: null, agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
      onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
    });
  }

  it.each([
    ["environment", true, true, true], ["environment", false, true, true], ["environment", true, false, true],
    ["agent", true, true, true], ["agent", false, true, true], ["agent", true, false, true],
    ["environment", true, true, false], ["agent", true, true, false],
    ["environment", "envBindings", true, true], ["environment", "envBindings", false, true],
    ["environment", "agentRuntimeConfig", true, true], ["agent", "agentRuntimeConfig", true, true],
    ["environment", "agentRuntimeConfig", false, true], ["agent", "agentRuntimeConfig", true, false],
    ["environment", false, true, false, "live"], ["agent", false, true, false, "live"],
  ] as const)("Pi %s blocker retry: rotation %s, prompt %s, tools %s", async (...[lane, rotate, release, tools, live]) => {
    const f = await seed();
    const { companyId, agentId, issueId, sessionId } = f;
    const [original] = await db.select().from(agents).where(eq(agents.id, agentId));
    const secrets = secretService(db);
    const secret = await secrets.create(companyId, { name: "SERVICE_TOKEN", provider: "local_encrypted", value: randomUUID() });
    let [agent] = await db.update(agents).set({ status: "running", adapterConfig: { ...original!.adapterConfig,
      env: { SERVICE_TOKEN: { type: "secret_ref", secretId: secret.id } } } }).where(eq(agents.id, agentId)).returning();
    await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId, configPath: "env.SERVICE_TOKEN" });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const profileId = randomUUID();
    const assign = () => db.insert(toolConnectionInstalls).values({ companyId, connectionId: connection.id, targetType: "agent", targetId: agentId, createdByUserId: f.editorId });
    if (!tools && !live) await assign();
    await db.insert(toolProfiles).values({ id: profileId, companyId, name: "Read", profileKey: `read-${profileId}`, defaultAction: "allow", status: "active" });
    await db.insert(toolProfileBindings).values({ companyId, profileId, targetType: "agent", targetId: agentId });
    await db.update(toolConnections).set({ healthStatus: "error" }).where(eq(toolConnections.id, connection.id));
    const prior = await prepareRun(f);
    const select = (run: typeof heartbeatRuns.$inferSelect, ready: typeof prior, freshness?: Record<string, unknown>) =>
      selectPiRun(agent!, issue!, run, ready, freshness);
    const [running] = await db.update(heartbeatRuns).set({ status: "running", nativeSessionId: sessionId }).where(eq(heartbeatRuns.id, prior.run.id)).returning();
    const selected = await select(running!, prior);
    if (!selected.selected || !selected.nativeExecution || !("runtimeContext" in selected.nativeExecution)) throw new Error("No Pi execution");
    const saved = selected.nativeExecution;
    saved.session.normalizedSessionId = sessionId;
    const text = `${saved.runtimeContext.prompt.text}\nEarlier release.`;
    if (release) saved.runtimeContext.prompt = { revision: "paperclip-execution.v8", text, digest: createHash("sha256").update(text).digest("hex") };
    const liveTools = async (runId: string) => {
      const gateway = createTestToolGatewayService(db);
      const binding = { companyId, agentId, runId, issueId };
      const session = await gateway.createSession(binding);
      try {
        const allowed = await gateway.resolveRunTools({ ...binding, sessionToken: session.token, catalogEntryIds: [catalogEntry.id] });
        return allowed.map(tool => tool.catalogEntryId);
      } finally { await gateway.revokeSession({ companyId, sessionId: session.id, agentScope: { agentId, runId } }); }
    };
    if (tools || live) {
      await db.update(toolConnections).set({ healthStatus: "healthy" }).where(eq(toolConnections.id, connection.id));
      // Synthetic compatibility fixture, not a historical live snapshot. Vary only the digest using
      // the actual pre-install assignment. Switching the dispatch mode would always reject resume.
      const snapshot = () => resolveNativeRuntimeMcpSnapshot({ db, agent: agent!, runId: prior.run.id });
      if (tools) saved.runtimeContext.mcp.digest = (await snapshot()).digest;
      if (live) {
        expect(saved.runtimeContext.mcp.assignmentSetId).toBe(LIVE_APP_CONTRACT);
        expect(await liveTools(prior.run.id)).toEqual([]);
      }
      await assign();
      if (tools) expect((await snapshot()).digest).not.toBe(saved.runtimeContext.mcp.digest);
    }
    saved.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(saved.runtimeContext);
    const read = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(rows => rows[0]!);
    const runId = prior.run.id;
    await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", nativeSessionId: sessionId, runnerProfileJson: {
      ...(await read(runId)).runnerProfileJson, nativeExecutionInput: saved, sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc",
        sessionId: "retained-thread", providerSessionId: "retained-thread", identity: { ...saved.binding, sessionId } },
    } }).where(eq(heartbeatRuns.id, runId));
    if (rotate === true) await secrets.rotate(secret.id, { value: randomUUID(), preserveAiSessionEpoch: true });
    if (rotate === "agentRuntimeConfig") {
      [agent] = await db.update(agents).set({ runtimeConfig: { ...agent!.runtimeConfig, cloudTrialInference: false } })
        .where(eq(agents.id, agentId)).returning();
    }
    const materialize = lane === "agent" ? materializeNativeAgentBlockerContinuation : materializeNativeEnvironmentBlockerRetry;
    const retryId = await db.transaction(tx => materialize({ tx: tx as unknown as Db, companyId, agentId, issueId, runId }));
    if (!retryId) throw new Error("Expected a blocker continuation");
    const retry = await prepareRun(f, { retryId, envChanged: rotate === "envBindings" });
    expect(retry.run.contextSnapshot).not.toHaveProperty("forceFreshSession");
    expect(retry.session.resetTaskSession).toBe(Boolean(rotate));
    expect(retry.session.taskResumeSessionId).toBe(rotate ? null : sessionId);
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
    const { configFreshnessResultMetadata } = await resolveHeartbeatAdapterSession({
      agent: agent!, task: { context: retry.run.contextSnapshot!, taskKey: issueId, issueId, continuationSummary: null, executionContinuation: null },
      session: { runtime: { sessionId: null }, taskSession, sessionCodec: getAdapterSessionCodec("paperclip_runner"),
        explicitResumeSessionDisplayId: null, runtimeSessionParams: null, managedAiRuntime: undefined, prepared: retry.session },
      workspace: { latestWorkspaceConfigMetadata: {}, workspaceConfigFreshness: {}, resolvedWorkspaceReusePolicy: {}, workspaceReuseRequest: {},
        runtimeWorkspaceWarnings: [] } as unknown as HeartbeatAdapterSessionInput["workspace"],
      evaluateSessionCompaction: createHeartbeatRunState(db).evaluateSessionCompaction,
    });
    if (rotate) expect(configFreshnessResultMetadata.session.changedCategories).toContain(rotate === true ? "secrets" : rotate);
    if (rotate === "agentRuntimeConfig") expect(configFreshnessResultMetadata.session.changedCategories).toEqual([rotate]);
    const next = await select(retry.run, retry, configFreshnessResultMetadata);
    if (!next.selected || !next.nativeExecution || !("runtimeContext" in next.nativeExecution)) throw new Error("No retry execution");
    if (live) {
      expect(next.nativeExecution.runtimeContext.mcp.assignmentSetId).toBe(LIVE_APP_CONTRACT);
      expect(await liveTools(retryId)).toEqual([catalogEntry.id]);
    }
    expect(next.nativeExecution.runtimeContext.mcp.digest !== saved.runtimeContext.mcp.digest).toBe(tools);
    expect(next.nativeExecution.runtimeContext.prompt.revision !== saved.runtimeContext.prompt.revision).toBe(release);
    const persisted = await read(retryId);
    const fresh = rotate && release && tools;
    expect.soft(next.nativeExecution.session.normalizedSessionId === sessionId).toBe(!fresh);
    expect.soft(persisted.nativeSessionId === sessionId).toBe(!fresh);
    if (fresh) expect(persisted.runnerProfileJson?.sessionCheckpoint == null).toBe(true);
    else expect(persisted.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: "retained-thread" });
  });

  const bumpSkill = (f: Fixture) => f.skills.updateFile(f.companyId, f.skill.id, "SKILL.md", `# Hiring models\nVersion ${randomUUID()}.\n`);

  it.each(["level", "level and instructions", "model", "model and level", "prompt only", "same prompt level"])(
    "keeps the Pi thread through real release selection: %s", async change => {
      const f = await seed();
      const { companyId, issueId, agentId } = f;
      const agentScope = and(eq(agents.companyId, companyId), eq(agents.id, agentId));
      await db.update(agents).set({ status: "running" }).where(agentScope);
      const configure = async (model: string, piRpcThinkingLevel: string) => {
        const [current] = await db.select().from(agents).where(agentScope);
        await agentService(db).update(current!.id, { adapterConfig: { ...current!.adapterConfig, model, piRpcThinkingLevel } });
      };
      const [issue] = await db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      const scope = (id: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id));
      const read = async (id: string) => (await db.select().from(heartbeatRuns).where(scope(id)))[0]!;
      const select = async () => {
        const ready = await prepareRun(f);
        expect(ready.session.resetTaskSession, String(ready.session.sessionResetReason)).toBe(false);
        const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
        const [run] = await db.update(heartbeatRuns).set({ status: "running" }).where(scope(ready.run.id)).returning();
        const selected = await selectPiRun(agent!, issue!, run!, ready);
        if (!selected.selected || !selected.nativeExecution || !("runtimeContext" in selected.nativeExecution)) throw new Error("Missing Pi execution");
        return { execution: selected.nativeExecution, selected, runId: run!.id, agent: agent!, session: ready.session };
      };
      await configure(piConfig.model, "high");
      const first = await select();
      const saved = first.execution;
      expect(saved.provider).toMatchObject({ kind: "pi_rpc", model: piConfig.model, piRpcThinkingLevel: "high" });
      const sessionId = saved.session.normalizedSessionId!;
      f.sessionId = sessionId as typeof f.sessionId;
      await createHeartbeatRunState(db).upsertTaskSession({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
        sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId }, first.session.configuredModel, first.session.sessionConfigMetadata),
        sessionDisplayId: sessionId, lastRunId: first.runId, lastError: null });
      if (change !== "same prompt level") {
        saved.runtimeContext.prompt = oldContext.prompt;
        saved.runtimeContext.mcp = await resolveNativeRuntimeMcpSnapshot({ db, agent: first.agent, runId: first.runId });
        expect(saved.runtimeContext.mcp.assignmentSetId).toBe(`sha256:${saved.runtimeContext.mcp.digest}`);
        saved.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(saved.runtimeContext);
      }
      await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", runnerProfileJson: {
        ...(await read(first.runId)).runnerProfileJson, nativeExecutionInput: saved,
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "prior-thread", providerSessionId: "prior-thread",
          identity: { ...saved.binding, sessionId } },
      } }).where(scope(first.runId));
      const model = change.includes("model") ? "paperclip/second-model" : piConfig.model;
      const level = change.includes("level") ? "xhigh" : "high";
      await configure(model, level);
      if (change.includes("instructions")) await editInstructions(f);
      expect(await db.select({ id: agentTaskSessions.lastRunId }).from(agentTaskSessions).where(and(
        eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId))))
        .toEqual([{ id: first.runId }]);
      const next = await select();
      const current = next.execution;
      expect(next.session.taskResumeSessionId).toBe(sessionId);
      expect(current.provider).toMatchObject({ kind: "pi_rpc", model, piRpcThinkingLevel: level });
      expect(current.runtimeContext.prompt.revision).toBe("paperclip-execution.v9");
      expect(current.runtimeContext.mcp.assignmentSetId).toBe(LIVE_APP_CONTRACT);
      if (change.includes("instructions")) {
        expect(next.selected.allowPiInstructionChange).toBe(true);
        expect(current.runtimeContext.instructions.bundle.digest).not.toBe(saved.runtimeContext.instructions.bundle.digest);
      }
      expect.soft(current.session.normalizedSessionId).toBe(sessionId);
      expect((await read(next.runId)).runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: "prior-thread" });
    });

  it.each(["add", "remove", "add with skill and instructions", "unchanged", "already live"])(
    "Pi refreshes app declarations across discovery: %s", async change => {
      const f = await seed();
      const { companyId, agentId, issueId } = f;
      await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId));
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
      await db.update(toolConnections).set({ config: { url: "http://127.0.0.1:9/mcp" } }).where(eq(toolConnections.id, connection.id));
      const access = toolAccessService(db);
      const grant = () => access.finishGalleryAppConnection(companyId, connection.id, {
        enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
      });
      const revoke = () => access.putConnectionInstalls(connection.id, { installs: [] });
      const gateway = createTestToolGatewayService(db);
      registerAssignedMcpGateway(db, gateway);
      if (!change.startsWith("add")) await grant();
      const read = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
      const expectedDirect = async (runId: string) => {
        const binding = { companyId, agentId, issueId, runId };
        const session = await gateway.createSession(binding);
        try {
          const allowed = await gateway.resolveRunTools({ ...binding, sessionToken: session.token, catalogEntryIds: [catalogEntry.id] });
          return allowed.map(tool => directAppToolName(assignedToolName(tool.name), tool.operationDigest));
        } finally { await gateway.revokeSession({ companyId, sessionId: session.id, agentScope: { agentId, runId } }); }
      };
      const select = async () => {
        const ready = await prepareRun(f);
        expect(ready.session.resetTaskSession, String(ready.session.sessionResetReason)).toBe(false);
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        const [run] = await db.update(heartbeatRuns).set({ status: "running" })
          .where(eq(heartbeatRuns.id, ready.run.id)).returning();
        const selected = await selectPiRun(agent!, issue!, run!, ready);
        if (!selected.selected || !selected.nativeExecution || !("runtimeContext" in selected.nativeExecution)) throw new Error("Missing Pi execution");
        expect(selected.toolRefreshOnResume).toBe(true);
        return { execution: selected.nativeExecution, selected, runId: run!.id, agent: agent!, session: ready.session };
      };
      const first = await select();
      const saved = first.execution;
      const sessionId = saved.session.normalizedSessionId!;
      f.sessionId = sessionId as typeof f.sessionId;
      await createHeartbeatRunState(db).upsertTaskSession({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
        sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId }, first.session.configuredModel, first.session.sessionConfigMetadata),
        sessionDisplayId: sessionId, lastRunId: first.runId, lastError: null });
      const legacy = () => resolveNativeRuntimeMcpSnapshot({ db, agent: first.agent, runId: first.runId });
      const prior = await legacy();
      const previousNames = await expectedDirect(first.runId);
      expect(previousNames).toHaveLength(change.startsWith("add") ? 0 : 1);
      if (change !== "already live") {
        saved.runtimeContext.prompt = oldContext.prompt;
        saved.runtimeContext.mcp = prior;
        saved.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(saved.runtimeContext);
      }
      const [source] = await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", runnerProfileJson: {
        ...(await read(first.runId)).runnerProfileJson, nativeExecutionInput: saved,
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "prior-thread", providerSessionId: "prior-thread",
          identity: { ...saved.binding, sessionId } },
      } }).where(eq(heartbeatRuns.id, first.runId)).returning();
      if (change.startsWith("add")) await grant();
      if (change === "remove") await revoke();
      const edited = change === "add with skill and instructions";
      if (edited) { await bumpSkill(f); await editInstructions(f); }
      expect((await legacy()).digest === prior.digest).toBe(change === "unchanged" || change === "already live");
      const next = await select();
      const current = next.execution;
      expect(current.runtimeContext.mcp).toMatchObject({ assignmentSetId: LIVE_APP_CONTRACT, bindingId: null });
      expect(current.runtimeContext.prompt.revision).toBe("paperclip-execution.v9");
      expect.soft(current.session.normalizedSessionId).toBe(sessionId);
      expect.soft((await read(next.runId)).runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: "prior-thread" });
      if (edited) {
        expect.soft(next.selected.allowPiInstructionChange).toBe(true);
        expect.soft(next.selected.allowPiSkillVersionChange).toBe(true);
        expect(rebindNativeSessionCheckpoint({ previousRun: source!, currentExecution: current, toolRefreshOnResume: true,
          piLegacyMcpDigest: prior.digest, allowPiInstructionChange: true })).toBeNull();
        expect(rebindNativeSessionCheckpoint({ previousRun: source!, currentExecution: current, toolRefreshOnResume: true,
          piLegacyMcpDigest: prior.digest, allowPiSkillVersionChange: true })).toBeNull();
      }
      const apps = await liveAppsForExecution(db, current);
      if (!apps) throw new Error("No live app catalog");
      const authority = new PaperclipRunnerToolAuthority(db, { ...current.binding, assignedMcpTools: apps });
      try {
        await authority.prepareDirectTools();
        const direct = await expectedDirect(next.runId);
        expect(direct).toHaveLength(change === "remove" ? 0 : 1);
        expect(apps.definitions().map(tool => tool.name)).toEqual([SEARCH_TOOL, CALL_TOOL, ...direct]);
        expect(authority.definitions().map(tool => tool.name)).toEqual(expect.arrayContaining([SEARCH_TOOL, CALL_TOOL, ...direct]));
        if (change === "remove") {
          expect(authority.definitions().map(tool => tool.name)).not.toContain(previousNames[0]);
          await expect(apps.execute({ tool: previousNames[0]!, arguments: {} })).rejects.toThrow("assigned_mcp_tool_unknown");
        }
        if (change === "add") {
          // Even a declaration already handed to the provider is not authority to call it.
          await revoke();
          await expect(apps.execute({ tool: direct[0]!, arguments: {} })).rejects.toMatchObject({ status: 403 });
        }
      } finally { authority.close(); }
    }, 90_000);

  it("a skill version bump alone and an instructions edit alone keep the session, and the edit is carried as the turn's notice", async () => {
    const f = await seed();
    await prepareRun(f);
    const before = await prepareRun(f);
    expect(before.session.resetTaskSession).toBe(false);

    await bumpSkill(f);
    const skillOnly = await prepareRun(f);
    expect(skillOnly.session.resetTaskSession, String(skillOnly.session.sessionResetReason)).toBe(false);
    expect(skillOnly.session.skillVersionsReplayed).toHaveLength(1);
    expect(skillOnly.session.instructionsReplayed).toBe(false);

    await editInstructions(f);
    const instructionsOnly = await prepareRun(f);
    expect(instructionsOnly.session.resetTaskSession, String(instructionsOnly.session.sessionResetReason)).toBe(false);
    expect(instructionsOnly.session.sessionConfigFreshness.keptChangedCategories).toEqual(["instructions"]);
    expect(instructionsOnly.session.instructionsReplayed).toBe(true);
    expect(instructionsOnly.session.skillVersionsReplayed).toEqual([]);
    // The turn is to tell the conversation (a failed run would then keep it owed); a run that delivers it saves nothing owed.
    expect(instructionsOnly.session.sessionConfigMetadata.noticeCarried).toEqual(["instructions"]);
    expect(instructionsOnly.session.sessionConfigMetadata.noticeOwed).toBeUndefined();
  }, 90_000);

  it.each(["existing", "empty", "automatic-only"])("adding a skill to an %s selection keeps the Pi session and stages the new files", async starting => {
    const f = await seed();
    const automaticKey = starting === "automatic-only" ? await addConnectedAppSkill(f) : null;
    const [initial] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const keys = starting === "existing" ? [f.skill.key, f.other.key] : [];
    await db.update(agents).set({ adapterConfig: { ...initial!.adapterConfig, lifecycleMode: "warm",
      paperclipSkillSync: { desiredSkills: keys } } }).where(eq(agents.id, f.agentId));
    await prepareRun(f);
    const saved = await prepareRun(f);
    expect(saved.session.resetTaskSession, String(saved.session.sessionResetReason)).toBe(false);
    // The saved run with a real native Pi checkpoint (the provider is never started).
    await db.update(agents).set({ status: "running" }).where(eq(agents.id, f.agentId));
    const [savedRunning] = await db.update(heartbeatRuns).set({ status: "running", nativeSessionId: f.sessionId })
      .where(eq(heartbeatRuns.id, saved.run.id)).returning();
    const [savedAgent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const savedSelected = await selectPiRun(savedAgent!, issue!, savedRunning!, saved);
    if (!savedSelected.selected || !savedSelected.nativeExecution || !("runtimeContext" in savedSelected.nativeExecution)) {
      throw new Error("No saved Pi execution");
    }
    const savedExecution = savedSelected.nativeExecution;
    if (!savedExecution.session.normalizedSessionId) throw new Error("Missing first session id");
    f.sessionId = savedExecution.session.normalizedSessionId as typeof f.sessionId;
    await createHeartbeatRunState(db).upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: f.issueId, sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
        saved.session.configuredModel, saved.session.sessionConfigMetadata), sessionDisplayId: f.sessionId, lastRunId: saved.run.id, lastError: null });
    expect(savedExecution.runtimeContext.skills.map(skill => skill.key)).not.toContain(f.extra.key);
    if (automaticKey) expect(savedExecution.runtimeContext.skills).toContainEqual(expect.objectContaining({ key: automaticKey, versionId: null }));
    const [savedRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, saved.run.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", nativeSessionId: f.sessionId,
      runnerProfileJson: { ...savedRow!.runnerProfileJson, nativeExecutionInput: savedExecution, sessionCheckpoint: {
        backendKind: "runner", driverKind: "pi_rpc", sessionId: "retained-thread",
        providerSessionId: "retained-thread", identity: { ...savedExecution.binding, sessionId: f.sessionId },
      } } }).where(eq(heartbeatRuns.id, saved.run.id));

    // Skill sync requires company-wide configuration permission, not just the instruction writer's scope.
    await db.update(principalPermissionGrants).set({ scope: null }).where(eq(principalPermissionGrants.companyId, f.companyId));
    const app = routeApp(db, { type: "board", source: "session", companyIds: [f.companyId], userId: f.editorId,
      memberships: [{ companyId: f.companyId, membershipRole: "operator", status: "active" }], isInstanceAdmin: false }, agentRoutes);
    const response = await request(app).post(`/api/agents/${f.agentId}/skills/sync`)
      .send({ mode: "add", desiredSkills: [{ key: f.extra.key, versionId: null }] });
    expect(response.status, response.body.error).toBe(200);

    const next = await prepareRun(f);
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.sessionResetReason).toBeNull();
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.configured.runtimeSkillEntries.map(entry => entry.key)).toContain(f.extra.key);
    const extraVersion = next.configured.runtimeSkillEntries.find(entry => entry.key === f.extra.key)!.versionId;
    expect(next.session.skillVersionsReplayed).toEqual([{ key: f.extra.key, from: null, to: extraVersion }]);

    // The next run's real runtime selection resumes the SAME Pi session and mounts the new skill on that resumed run.
    const [nextRunning] = await db.update(heartbeatRuns).set({ status: "running" })
      .where(eq(heartbeatRuns.id, next.run.id)).returning();
    const [nextAgent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const selected = await selectPiRun(nextAgent!, issue!, nextRunning!, next);
    if (!selected.selected || !selected.nativeExecution || !("runtimeContext" in selected.nativeExecution)) {
      throw new Error("No resumed Pi execution");
    }
    expect(selected.nativeExecution.session.normalizedSessionId).toBe(f.sessionId);
    expect(selected.allowPiSkillVersionChange).toBe(true);
    const execution = selected.nativeExecution;
    expect(execution.runtimeContext.skills.map(skill => skill.key)).toContain(f.extra.key);
    if (automaticKey) expect(execution.runtimeContext.skills.map(skill => skill.key)).toContain(automaticKey);
    const source = await prepareRuntimeContextSource(db, execution.binding, execution.runtimeContext, { deferUntilStaged: true });
    const mounted = (await source.forStaging()).skills.find(skill => skill.key === f.extra.key)!;
    expect(mounted.versionId).toBe(extraVersion);
    expect(await readFile(path.join(mounted.bundle.rootPath, "SKILL.md"), "utf8")).toContain("Not selected at first.");
    // The checkpoint is reusable, but the old process still has its original lease.
    expect(execution.session.lifecyclePolicy.mode).toBe("warm");
    expect(matchesRemoteWarmExecution(savedExecution, execution, { codeModeEnabled: false, toolRefreshOnResume: true,
      allowPiSkillVersionChange: selected.allowPiSkillVersionChange })).toBe(true);
    const contract = nativeToolContractFingerprintForTarget("remote", "pi_rpc");
    expect(nativeControllerMigrationDescriptor(savedExecution, contract).configDigest)
      .not.toBe(nativeControllerMigrationDescriptor(execution, contract).configDigest);
    const [persisted] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.run.id));
    expect((persisted!.runnerProfileJson as { sessionCheckpoint?: unknown } | null)?.sessionCheckpoint)
      .toMatchObject({ providerSessionId: "retained-thread" });
  }, 180_000);

  async function addConnectedAppSkill(f: Fixture) {
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, f.companyId);
    await toolAccessService(db).finishGalleryAppConnection(f.companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [f.agentId] },
    });
    const skills = mcpSkillsService(db);
    const uri = "skill://acme/billing/refunds/SKILL.md";
    const bytes = Buffer.from("---\nname: refunds\ndescription: Process refunds\n---\n\n# refunds\n\nCheck the ledger.\n");
    const file = { uri, digest: `sha256:${createHash("sha256").update(bytes).digest("hex")}`, size: bytes.length };
    const skill = await skills.applyEntry(connection, { uri, frontmatter: { name: "refunds", description: "Process refunds" }, resources: [file] });
    await skills.approve(f.companyId, skill!.id, { manifestDigest: skill!.manifestDigest! }, f.editorId);
    await skills.cacheFile(skill!, file, bytes);
    registerAssignedMcpGateway(db, createTestToolGatewayService(db));
    return `mcp-skill/${skill!.id}`;
  }

  it("an unchanged connected-app skill stays in the fingerprint when a selected version changes", async () => {
    const f = await seed();
    const automaticKey = await addConnectedAppSkill(f);
    const first = await prepareRun(f);
    expect(first.configured.runtimeSkillEntries.map(entry => entry.key)).toContain(automaticKey);
    await bumpSkill(f);
    const next = await prepareRun(f);
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.skillVersionsReplayed.map(change => change.key)).toEqual([f.skill.key]);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig,
      paperclipSkillSync: { desiredSkills: [f.skill.key, f.other.key, f.extra.key] } } }).where(eq(agents.id, f.agentId));
    const added = await prepareRun(f);
    expect(added.session.resetTaskSession, String(added.session.sessionResetReason)).toBe(false);
    expect(added.session.skillVersionsReplayed.map(change => change.key)).toEqual([f.extra.key]);
  });

  it("controls: a removed or renamed selected skill still resets the saved Pi session", async () => {
    const removed = await seed();
    await prepareRun(removed);
    await prepareRun(removed);
    const [removedAgent] = await db.select().from(agents).where(eq(agents.id, removed.agentId));
    await db.update(agents).set({ adapterConfig: { ...removedAgent!.adapterConfig,
      paperclipSkillSync: { desiredSkills: [removed.skill.key] } } }).where(eq(agents.id, removed.agentId));
    const afterRemove = await prepareRun(removed);
    expect(afterRemove.session.resetTaskSession).toBe(true);
    expect(afterRemove.session.sessionResetReason).toContain("runtime skills");
    expect(afterRemove.session.skillVersionsReplayed).toEqual([]);

    const renamed = await seed();
    await prepareRun(renamed);
    await prepareRun(renamed);
    const [renamedAgent] = await db.select().from(agents).where(eq(agents.id, renamed.agentId));
    await db.update(agents).set({ adapterConfig: { ...renamedAgent!.adapterConfig,
      paperclipSkillSync: { desiredSkills: [renamed.skill.key, renamed.extra.key] } } }).where(eq(agents.id, renamed.agentId));
    const afterRename = await prepareRun(renamed);
    expect(afterRename.session.resetTaskSession).toBe(true);
    expect(afterRename.session.sessionResetReason).toContain("runtime skills");
    expect(afterRename.session.skillVersionsReplayed).toEqual([]);
  }, 180_000);

  it("a Compact now turn, which sends no text, leaves an instructions edit owed: the next task turn is still told", async () => {
    const f = await seed();
    await prepareRun(f);
    await prepareRun(f);
    await editInstructions(f);
    const compaction = await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    expect(compaction.session.resetTaskSession, String(compaction.session.sessionResetReason)).toBe(false); // the conversation is compacted, not reset
    expect(compaction.session.instructionsReplayed).toBe(true);
    expect(compaction.session.sessionConfigMetadata.noticeOwed).toEqual(["instructions"]);
    const next = await prepareRun(f);
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.instructionsReplayed).toBe(true);
    // Once a task turn has been told, the row moves on and nothing is owed.
    const after = await prepareRun(f);
    expect(after.session.resetTaskSession).toBe(false);
    expect(after.session.instructionsReplayed).toBe(false);
  }, 90_000);

  it("switching the instructions A to B, Compact now, and back to A before the next turn: the conversation is still told, because the row says what the compaction ran under", async () => {
    const f = await seed();
    await prepareRun(f);
    await prepareRun(f);
    await editInstructions(f, "# Instructions\nVersion B.\n");
    const compaction = await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    expect(compaction.session.resetTaskSession, String(compaction.session.sessionResetReason)).toBe(false);
    // The compaction ran (and saved its native checkpoint) under B, and told the conversation nothing. Back to the original text:
    await editInstructions(f, "# Instructions\nVersion one.\n");
    const back = await prepareRun(f);
    expect(back.session.resetTaskSession, String(back.session.sessionResetReason)).toBe(false);
    // The row must not claim the original text was already delivered: the checkpoint it names holds B, so the gate needs the authorization.
    expect(back.session.instructionsReplayed).toBe(true);
    expect(back.session.sessionConfigFreshness.keptChangedCategories).toEqual(["instructions"]);
  }, 90_000);

  it("a Compact now turn after a skill bump with the edit still keeps the session, and the next task turn does not reset", async () => {
    const f = await seed();
    await prepareRun(f);
    await prepareRun(f);
    await bumpSkill(f);
    await editInstructions(f);
    const compaction = await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    expect(compaction.session.resetTaskSession, String(compaction.session.sessionResetReason)).toBe(false);
    // The skill replay is read back from the saved run's own record, which the compaction run replaced: nothing is held for it.
    const next = await prepareRun(f);
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    // The edit's notice is still owed to this turn, whatever else the compaction carried.
    expect(next.session.instructionsReplayed).toBe(true);
  }, 90_000);

  it("two Compact now turns in a row keep the edit owed, and the first task turn after them delivers it once", async () => {
    const f = await seed();
    await prepareRun(f);
    await prepareRun(f);
    await editInstructions(f);
    await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    const second = await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    expect(second.session.resetTaskSession, String(second.session.sessionResetReason)).toBe(false);
    expect(second.session.instructionsReplayed).toBe(true);
    const next = await prepareRun(f);
    expect(next.session.instructionsReplayed).toBe(true);
    expect((await prepareRun(f)).session.instructionsReplayed).toBe(false);
  }, 90_000);

  it("a session that is not Pi never carries an instructions edit, with or without a skill bump", async () => {
    const f = await seed();
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, provider: "codex", model: "gpt-5.6-sol" } }).where(eq(agents.id, f.agentId));
    await prepareRun(f);
    expect((await prepareRun(f)).session.resetTaskSession).toBe(false);
    await editInstructions(f);
    const edited = await prepareRun(f);
    expect(edited.session.resetTaskSession).toBe(true);
    expect(edited.session.instructionsReplayed).toBe(false);
    await prepareRun(f);
    await bumpSkill(f);
    await editInstructions(f);
    const both = await prepareRun(f);
    expect(both.session.resetTaskSession).toBe(true);
    expect(both.session.instructionsReplayed).toBe(false);
    expect(both.session.skillVersionsReplayed).toEqual([]);
  }, 90_000);

  it("a run that failed before its turn between the saved run and this one: the debt it kept lets this run resume the saved thread and tell it; without the debt the notice is lost and the gate refuses", async () => {
    const thread = "provider-thread-123";
    const oneEdit = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    for (const [save, kept] of [["failed", true], ["failed-before-the-debt-was-kept", false]] as const) {
      const f = await seed();
      await prepareRun(f);
      await prepareRun(f); // the saved run
      await editInstructions(f);
      const failed = await prepareRun(f, { save }); // keeps the session for the edit, then fails before its turn
      expect(failed.session.resetTaskSession, String(failed.session.sessionResetReason)).toBe(false);
      expect(failed.session.instructionsReplayed).toBe(true);
      const next = await prepareRun(f);
      expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
      expect(next.session.instructionsReplayed).toBe(kept);
      // The saved native checkpoint is the run before the failed one: it holds the old instructions. The gate accepts it only under the
      // authorization this run was given.
      expect(resumes(oneEdit, { allowPiInstructionChange: next.session.instructionsReplayed })).toBe(kept ? thread : null);
    }
  }, 120_000);

  it("a row saved under another fingerprint version is never kept by a candidate, edit or not", async () => {
    const f = await seed();
    await prepareRun(f);
    const saved = await prepareRun(f);
    const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const params = row!.sessionParamsJson as Record<string, unknown>;
    await db.update(agentTaskSessions).set({ sessionParamsJson: { ...params, __paperclipConfigFingerprintVersion: saved.session.sessionConfigMetadata.version - 1 } })
      .where(eq(agentTaskSessions.id, row!.id));
    await editInstructions(f);
    const next = await prepareRun(f);
    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.instructionsReplayed).toBe(false);
  }, 90_000);

  it("a skill version bump together with an instructions edit keeps the session, replaying both", async () => {
    const f = await seed();
    await prepareRun(f);
    const saved = await prepareRun(f);
    expect(saved.session.resetTaskSession).toBe(false);

    await bumpSkill(f);
    await editInstructions(f);
    const next = await prepareRun(f);

    expect(next.session.sessionResetReason).toBeNull();
    expect(next.session.resetTaskSession).toBe(false);
    expect(next.session.taskSessionForRun).not.toBeNull();
    expect(next.session.taskResumeSessionId).toBe(f.sessionId); // the saved native session is the one resumed
    expect(next.session.sessionConfigFreshness.keptChangedCategories).toEqual(["instructions"]);
    expect(next.session.instructionsReplayed).toBe(true);
    const before = saved.configured.runtimeSkillEntries.find(entry => entry.key === f.skill.key)!;
    const now = next.configured.runtimeSkillEntries.find(entry => entry.key === f.skill.key)!;
    expect(now.versionId).not.toBe(before.versionId);
    expect(next.session.skillVersionsReplayed).toEqual([{ key: f.skill.key, from: before.versionId, to: now.versionId }]);
    // The negative half: an adapter setting changed with the bump and the edit still resets.
    // A skill added with the bump and the edit keeps the session and mounts the added skill (skillVersionsReplayed names both changes).
    {
      const added = await seed();
      await prepareRun(added);
      const savedAdded = await prepareRun(added);
      const previousVersion = savedAdded.configured.runtimeSkillEntries.find(entry => entry.key === added.skill.key)!.versionId;
      await bumpSkill(added);
      await editInstructions(added);
      const [agentA] = await db.select().from(agents).where(eq(agents.id, added.agentId));
      await db.update(agents).set({ adapterConfig: { ...agentA!.adapterConfig,
        paperclipSkillSync: { desiredSkills: [added.skill.key, added.other.key, added.extra.key] } } }).where(eq(agents.id, added.agentId));
      const withAddedSkill = await prepareRun(added);
      expect(withAddedSkill.session.resetTaskSession, String(withAddedSkill.session.sessionResetReason)).toBe(false);
      expect(withAddedSkill.session.sessionResetReason).toBeNull();
      expect(withAddedSkill.session.taskResumeSessionId).toBe(added.sessionId);
      expect(withAddedSkill.session.instructionsReplayed).toBe(true);
      const bumped = withAddedSkill.configured.runtimeSkillEntries.find(entry => entry.key === added.skill.key)!;
      const extra = withAddedSkill.configured.runtimeSkillEntries.find(entry => entry.key === added.extra.key)!;
      expect(withAddedSkill.session.skillVersionsReplayed).toEqual(expect.arrayContaining([
        { key: added.skill.key, from: previousVersion, to: bumped.versionId },
        { key: added.extra.key, from: null, to: extra.versionId },
      ]));
      expect(withAddedSkill.session.skillVersionsReplayed).toHaveLength(2);

      const changed = await seed();
      await prepareRun(changed);
      await prepareRun(changed);
      await bumpSkill(changed);
      await editInstructions(changed);
      const [agentB] = await db.select().from(agents).where(eq(agents.id, changed.agentId));
      await db.update(agents).set({ adapterConfig: { ...agentB!.adapterConfig, env: { SESSION_CONTINUITY_PROBE: { type: "plain", value: "1" } } } })
        .where(eq(agents.id, changed.agentId));
      const withConfigChange = await prepareRun(changed);
      expect(withConfigChange.session.resetTaskSession).toBe(true);
      expect(withConfigChange.session.sessionResetReason).toContain("adapter config");
      expect(withConfigChange.session.instructionsReplayed).toBe(false);
      expect(withConfigChange.session.skillVersionsReplayed).toEqual([]);
    }
  }, 240_000);

  // ---- the connection notice that moved out of the standing instructions, together with an instructions edit ----

  const OMISSION_REASON = "Instructions were omitted because this connection is not available to this run's managed GitHub identity.";
  const standingBlock = (() => { const text = "## Connection instructions\n\nUse the release checklist."; return { text, digest: createHash("sha256").update(text).digest("hex") }; })();

  /** A saved row from before the notice moved: the standing snapshot held the run's availability notice. */
  async function legacyNoticeFixture() {
    const f = await seed();
    const { connection } = await createRemoteMcpToolFixture(db, f.companyId);
    await db.update(toolConnections).set({ name: "GitHub beta" }).where(eq(toolConnections.id, connection.id));
    const omissions: ConnectionInstructionOmission[] = [{ id: connection.id, name: "GitHub beta", reason: OMISSION_REASON }];
    const legacy = connectionInstructionsWithUnavailableNotice(standingBlock, omissions)!;
    await prepareRun(f, { standing: legacy });
    return { f, omissions, legacy };
  }

  it("the moved notice together with an instructions edit keeps the session, with both authorizations", async () => {
    const { f, omissions } = await legacyNoticeFixture();
    await editInstructions(f);
    const next = await prepareRun(f, { standing: standingBlock, omissions });

    expect(next.session.sessionResetReason).toBeNull();
    expect(next.session.resetTaskSession).toBe(false);
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.session.sessionConfigFreshness.keptChangedCategories).toEqual(["instructions"]);
    expect(next.session.instructionsReplayed).toBe(true);
    expect(next.session.connectionNoticeReplayed).toEqual(omissions);
    expect(next.session.skillVersionsReplayed).toEqual([]);
    // The negative half: control: the moved notice alone keeps the session and tells the notice
    {
      const { f, omissions } = await legacyNoticeFixture();
      const next = await prepareRun(f, { standing: standingBlock, omissions });
      expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
      expect(next.session.connectionNoticeReplayed).toHaveLength(1);
      expect(next.session.instructionsReplayed).toBe(false);
    }
  }, 240_000);

  it("the moved notice, a skill version bump and an instructions edit, all three, keep the session", async () => {
    const { f, omissions } = await legacyNoticeFixture();
    await bumpSkill(f);
    await editInstructions(f);
    const next = await prepareRun(f, { standing: standingBlock, omissions });

    expect(next.session.sessionResetReason).toBeNull();
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.session.instructionsReplayed).toBe(true);
    expect(next.session.connectionNoticeReplayed).toEqual(omissions);
    expect(next.session.skillVersionsReplayed).toHaveLength(1);
    // The edited entry reaches the model: the notice the kept turn carries holds the current text.
    const notice = await readAgentInstructionsUpdateNotice(db, (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!,
      (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.adapterConfig, null);
    expect(notice).toContain("Agent instructions changed");
    expect(notice).toContain(f.lastInstructions());
    // The control: the moved notice with an instructions edit and a skill added keeps the session under all three authorizations.
    {
      const added = await legacyNoticeFixture();
      await editInstructions(added.f);
      const [agentA] = await db.select().from(agents).where(eq(agents.id, added.f.agentId));
      await db.update(agents).set({ adapterConfig: { ...agentA!.adapterConfig,
        paperclipSkillSync: { desiredSkills: [added.f.skill.key, added.f.other.key, added.f.extra.key] } } }).where(eq(agents.id, added.f.agentId));
      const withSkill = await prepareRun(added.f, { standing: standingBlock, omissions: added.omissions });
      expect(withSkill.session.resetTaskSession, String(withSkill.session.sessionResetReason)).toBe(false);
      expect(withSkill.session.sessionResetReason).toBeNull();
      expect(withSkill.session.taskResumeSessionId).toBe(added.f.sessionId);
      expect(withSkill.session.connectionNoticeReplayed).toEqual(added.omissions);
      expect(withSkill.session.instructionsReplayed).toBe(true);
      expect(withSkill.session.skillVersionsReplayed).toEqual([{ key: added.f.extra.key, from: null,
        to: withSkill.configured.runtimeSkillEntries.find(entry => entry.key === added.f.extra.key)!.versionId }]);

      const changed = await legacyNoticeFixture();
      await editInstructions(changed.f);
      const [agentB] = await db.select().from(agents).where(eq(agents.id, changed.f.agentId));
      await db.update(agents).set({ adapterConfig: { ...agentB!.adapterConfig, env: { SESSION_CONTINUITY_PROBE: { type: "plain", value: "1" } } } })
        .where(eq(agents.id, changed.f.agentId));
      const withConfig = await prepareRun(changed.f, { standing: standingBlock, omissions: changed.omissions });
      expect(withConfig.session.resetTaskSession).toBe(true);
      expect(withConfig.session.connectionNoticeReplayed).toEqual([]);

      // The notice names a connection that is not the one the saved row's notice meant (the id does not match): not kept, edit or not.
      const unverified = await legacyNoticeFixture();
      await editInstructions(unverified.f);
      const stranger = [{ ...unverified.omissions[0]!, id: randomUUID() }];
      const withStranger = await prepareRun(unverified.f, { standing: standingBlock, omissions: stranger });
      expect(withStranger.session.resetTaskSession).toBe(true);
      expect(withStranger.session.connectionNoticeReplayed).toEqual([]);
    }
  }, 240_000);

  it("keeps the provider thread when a policy hides and then restores a connected app across real Pi selections", async () => {
    const f = await seed();
    const { companyId, agentId, issueId } = f;
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const access = toolAccessService(db);
    await access.updateConnection(connection.id, { agentInstructions: { enabled: true, text: "Consult the returns ledger." } });
    await access.finishGalleryAppConnection(companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
    });
    const skills = mcpSkillsService(db);
    const uri = "skill://acme/billing/refunds/SKILL.md";
    const bytes = Buffer.from("---\nname: refunds\ndescription: Process refunds\n---\n\n# refunds\n\nCheck the ledger.\n");
    const file = { uri, digest: `sha256:${createHash("sha256").update(bytes).digest("hex")}`, size: bytes.length };
    const skill = await skills.applyEntry(connection, { uri, frontmatter: { name: "refunds", description: "Process refunds" }, resources: [file] });
    await skills.approve(companyId, skill!.id, { manifestDigest: skill!.manifestDigest! }, f.editorId);
    await skills.cacheFile(skill!, file, bytes);
    registerAssignedMcpGateway(db, createTestToolGatewayService(db));
    const [agent] = await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId)).returning();
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const policy = randomUUID();
    let firstDigest: string | undefined;
    for (const step of ["initial", "hide", "restore", "whole agent"]) {
      const hidden = step === "hide" || step === "whole agent";
      if (hidden) await db.insert(toolPolicies).values({ id: policy, companyId, name: "Pause ledger", policyType: "block", priority: 1000,
        selectors: step === "hide" ? { agentId, connectionId: connection.id } : { agentId } });
      if (step === "restore") await db.delete(toolPolicies).where(eq(toolPolicies.id, policy));
      const ready = await prepareRun(f);
      const [run] = await db.update(heartbeatRuns).set({ status: "running" })
        .where(eq(heartbeatRuns.id, ready.run.id)).returning();
      expect(ready.session.resetTaskSession, String(ready.session.sessionResetReason)).toBe(false);
      const now = new Date();
      const selected = await selectHeartbeatRuntime(db, {
        run: run!, agent: agent!, nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run!, enabled: true,
          runtimeConfig: {}, adapterConfig: agent!.adapterConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
        task: { issueRef: issue!, issueContext: null, context: { ...run!.contextSnapshot, paperclipTaskMarkdown: "Continue" },
          executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
        session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: ready.session.taskResumeSessionId,
          authorizeSavedContext: ready.session.authorizeSavedContext, isFailedChatRunRetry: false, getFreshSessionHandoff: ready.session.getFreshSessionHandoff },
        workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home, repoUrl: null, repoRef: null, branchName: null },
          executionTarget: null, isDotRun: false, projectRepositoryPaths: [], activeEnvironmentLease: { lease: { id: randomUUID(), companyId,
            environmentId: null, executionWorkspaceId: null, issueId, heartbeatRunId: run!.id, status: "active", leasePolicy: "ephemeral", provider: null,
            providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null,
            metadata: null, createdAt: now, updatedAt: now } } },
        config: { runtimeConfig: ready.configured.runtimeConfig, runtimeSkillEntries: ready.configured.runtimeSkillEntries, runScopedMentionedSkillKeys: [],
          instructionCopy: null, agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
        recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
        onAdapterEvent: async () => {}, onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
      });
      if (!selected.selected || !selected.nativeExecution || !("runtimeContext" in selected.nativeExecution)) throw new Error("No Pi execution");
      const execution = selected.nativeExecution;
      const [persisted] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      const standing = execution.runtimeContext.connectionInstructions;
      if (step === "initial") firstDigest = standing?.digest;
      expect(Boolean(standing?.text.includes("returns ledger"))).toBe(!hidden);
      expect(standing?.digest).toBe(hidden ? undefined : firstDigest);
      expect(execution.runtimeContext.skills.some(s => s.key === `mcp-skill/${skill!.id}`)).toBe(!hidden);
      if (step === "initial") {
        if (!execution.session.normalizedSessionId) throw new Error("Missing first session id");
        f.sessionId = execution.session.normalizedSessionId as typeof f.sessionId;
        await createHeartbeatRunState(db).upsertTaskSession({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
          sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId }, ready.session.configuredModel, ready.session.sessionConfigMetadata),
          sessionDisplayId: f.sessionId, lastRunId: run!.id, lastError: null });
      } else {
        expect(persisted!.nativeSessionId).toBe(f.sessionId);
        expect(persisted!.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: "retained-thread" });
      }
      await db.update(heartbeatRuns).set({ status: "succeeded", driverKind: "pi_rpc", runnerProfileJson: {
        ...persisted!.runnerProfileJson, sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc",
          sessionId: "retained-thread", providerSessionId: "retained-thread", identity: { ...execution.binding, sessionId: f.sessionId } },
      } }).where(eq(heartbeatRuns.id, run!.id));
    }
  }, 90_000);

  // ---- the native checkpoint gate resumes under the rules together ----

  const ids = { company: "10000000-0000-4000-8000-000000000001", issue: "20000000-0000-4000-8000-000000000002",
    agent: "30000000-0000-4000-8000-000000000003", previousRun: "40000000-0000-4000-8000-000000000004",
    currentRun: "50000000-0000-4000-8000-000000000005", session: "60000000-0000-4000-8000-000000000006" };

  function nativePair(saved: { connection: typeof standingBlock; skill: string; instructions: string },
    current: { connection: typeof standingBlock; skill: string; instructions: string }) {
    const build = (runId: string) => {
      const value = buildNativeExecutionInput({
        companyId: ids.company, runId, issue: { id: ids.issue, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" },
        taskPrompt: "Only the current turn", agentId: ids.agent, workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId: ids.session, provider: "codex",
        completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
        runtimeContext: nativeRuntimeContextFixture(),
      });
      value.provider = { kind: "pi_rpc", model: "fixture/model" };
      value.session.driverKind = "pi_rpc";
      return value;
    };
    const skill = (versionId: string) => ({ key: "company/c/hiring", runtimeName: "hiring", versionId,
      bundle: { ...nativeRuntimeContextFixture().instructions.bundle, digest: createHash("sha256").update(versionId).digest("hex") } });
    const instructions = (digest: string) => ({ ...nativeRuntimeContextFixture().instructions,
      bundle: { ...nativeRuntimeContextFixture().instructions.bundle, digest } });
    const prior = build(ids.previousRun), now = build(ids.currentRun);
    for (const [value, side] of [[prior, saved], [now, current]] as const) {
      value.runtimeContext.connectionInstructions = side.connection;
      value.runtimeContext.skills = [skill(side.skill)];
      value.runtimeContext.instructions = instructions(createHash("sha256").update(side.instructions).digest("hex"));
      value.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(value.runtimeContext);
    }
    const source = { id: ids.previousRun, companyId: ids.company, agentId: ids.agent, nativeSessionId: ids.session,
      runnerProfileJson: { nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"), nativeExecutionInput: prior,
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-123", providerSessionId: "provider-thread-123", cursor: "42",
          identity: { runId: ids.previousRun, sessionId: ids.session, companyId: ids.company, issueId: ids.issue, agentId: ids.agent },
          semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
          terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
          activeTurnId: "old-turn", terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: "provider-thread-123" }] } } };
    return { source, current: now };
  }
  type Authority = { toolRefreshOnResume?: boolean; allowPiConnectionNotice?: readonly ConnectionInstructionOmission[]; allowPiSkillVersionChange?: boolean; allowPiInstructionChange?: boolean };
  const resumes = (pair: ReturnType<typeof nativePair>, authority: Authority) =>
    rebindNativeSessionCheckpoint({ previousRun: pair.source as never, currentExecution: pair.current, ...authority })?.sessionId ?? null;

  function savedOnPreviousRelease(input: ReturnType<typeof nativePair>) {
    const prior = input.source.runnerProfileJson.nativeExecutionInput;
    const text = `${prior.runtimeContext.prompt.text}\nEarlier release.`;
    prior.runtimeContext.prompt = { revision: "paperclip-execution.v8", text, digest: createHash("sha256").update(text).digest("hex") };
    prior.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(prior.runtimeContext);
    return prior;
  }

  it.each([["error", "healthy"], ["healthy", "error"]] as const)("resumes across a release and connection health %s to %s", async (from, to) => {
    const { agentId, companyId, editorId } = await seed();
    const { connection } = await createRemoteMcpToolFixture(db, companyId);
    const profileId = randomUUID();
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId: connection.id, targetType: "agent", targetId: agentId, createdByUserId: editorId });
    await db.insert(toolProfiles).values({ id: profileId, companyId, name: "Read", profileKey: `read-${profileId}`, defaultAction: "allow", status: "active" });
    await db.insert(toolProfileBindings).values({ companyId, profileId, targetType: "agent", targetId: agentId });
    const snapshot = async (healthStatus: "healthy" | "error") => {
      await db.update(toolConnections).set({ healthStatus }).where(eq(toolConnections.id, connection.id));
      const result = await resolveNativeRuntimeMcpSnapshot({ db, agent: { id: agentId, companyId }, runId: randomUUID() });
      expect(result.bindingId !== null).toBe(healthStatus === "healthy");
      return result;
    };
    const unchanged = { connection: standingBlock, skill: "v1", instructions: "one" };
    const turn = nativePair(unchanged, unchanged);
    turn.source.runnerProfileJson.nativeExecutionInput.runtimeContext.mcp = await snapshot(from);
    const prior = savedOnPreviousRelease(turn);
    turn.current.runtimeContext.mcp = await snapshot(to);
    turn.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(turn.current.runtimeContext);
    expect(prior.runtimeContext.mcp.digest).not.toBe(turn.current.runtimeContext.mcp.digest);
    expect(resumes(turn, {})).toBeNull();
    expect(matchesRemoteWarmExecution(prior, turn.current, false)).toBe(false);
    expect.soft(resumes(turn, { toolRefreshOnResume: true })).toBe("provider-thread-123");
    expect(matchesRemoteWarmExecution(prior, turn.current, true)).toBe(true);
  });

  it("keeps the previous release's Pi session across an authorized instructions update", async () => {
    const f = await seed();
    await prepareRun(f);
    await editInstructions(f);
    const { session } = await prepareRun(f);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const notice = await readAgentInstructionsUpdateNotice(db, agent!, agent!.adapterConfig, null);
    expect(notice).toContain(f.lastInstructions());
    expect(session.taskResumeSessionId).toBe(f.sessionId);
    const allowPiInstructionChange = session.instructionsReplayed && notice !== null;
    expect(allowPiInstructionChange).toBe(true);
    const turn = nativePair({ connection: standingBlock, skill: "v1", instructions: "# Instructions\nVersion one.\n" },
      { connection: standingBlock, skill: "v1", instructions: f.lastInstructions() });
    const prior = savedOnPreviousRelease(turn);
    expect(resumes(turn, {})).toBeNull();
    expect(matchesRemoteWarmExecution(prior, turn.current, false)).toBe(false);
    expect.soft(resumes(turn, { allowPiInstructionChange })).toBe("provider-thread-123");
    expect(matchesRemoteWarmExecution(prior, turn.current, { allowPiInstructionChange, codeModeEnabled: false })).toBe(true);
  });

  it("the native gate resumes the moved notice, the skill versions and the instructions edit only under each one's own authority", async () => {
    const { omissions, legacy } = await legacyNoticeFixture();
    const notice = omissions;
    // notice moved + instructions edited
    const noticeEdit = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    expect(resumes(noticeEdit, { allowPiConnectionNotice: notice, allowPiInstructionChange: true })).toBe("provider-thread-123");
    expect(resumes(noticeEdit, { allowPiConnectionNotice: notice })).toBeNull();
    expect(resumes(noticeEdit, { allowPiInstructionChange: true })).toBeNull();
    // skill version + instructions edited
    const skillEdit = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(resumes(skillEdit, { allowPiSkillVersionChange: true, allowPiInstructionChange: true })).toBe("provider-thread-123");
    expect(resumes(skillEdit, { allowPiSkillVersionChange: true })).toBeNull();
    expect(resumes(skillEdit, { allowPiInstructionChange: true })).toBeNull();
    // all three
    const all = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(resumes(all, { allowPiConnectionNotice: notice, allowPiSkillVersionChange: true, allowPiInstructionChange: true })).toBe("provider-thread-123");
    expect(resumes(all, { allowPiConnectionNotice: notice, allowPiInstructionChange: true })).toBeNull();
    // anything else alongside still refuses: another connection text, a notice that is not exactly this run's
    const otherText = { text: "## Connection instructions\n\nUse something else.", digest: createHash("sha256").update("x").digest("hex") };
    const differs = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: otherText, skill: "v2", instructions: "two" });
    expect(resumes(differs, { allowPiConnectionNotice: notice, allowPiSkillVersionChange: true, allowPiInstructionChange: true })).toBeNull();
    // Under both authorities, a skill bump with an edit still refuses beside an unapproved tool change, a same-revision prompt edit, or a skill whose
    // version is unchanged but whose bytes differ: the substituted context must equal the current one exactly (digest equality).
    const authority = { allowPiSkillVersionChange: true, allowPiInstructionChange: true };
    const bumpAndEdit = () => nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(resumes(bumpAndEdit(), authority)).toBe("provider-thread-123");
    const toolSet = bumpAndEdit();
    (toolSet.current.runtimeContext.mcp as { digest: string }).digest = "d".repeat(64);
    toolSet.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(toolSet.current.runtimeContext);
    expect(resumes(toolSet, authority)).toBeNull();
    const release = bumpAndEdit();
    savedOnPreviousRelease(release);
    expect(resumes(release, { allowPiSkillVersionChange: true })).toBeNull();
    expect(resumes(release, { allowPiInstructionChange: true })).toBeNull();
    expect.soft(resumes(release, authority)).toBe("provider-thread-123");
    const newPrompt = bumpAndEdit();
    const text = `${newPrompt.current.runtimeContext.prompt.text}\nAn instruction this release added.`;
    newPrompt.current.runtimeContext.prompt = { revision: "paperclip-execution.v9", text, digest: createHash("sha256").update(text).digest("hex") };
    newPrompt.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(newPrompt.current.runtimeContext);
    expect(resumes(newPrompt, authority)).toBeNull();
    const sameVersionOtherBytes = bumpAndEdit();
    sameVersionOtherBytes.current.runtimeContext.skills = [{ ...sameVersionOtherBytes.current.runtimeContext.skills[0]!, versionId: "v1",
      bundle: { ...sameVersionOtherBytes.current.runtimeContext.skills[0]!.bundle, digest: "9".repeat(64) } }];
    sameVersionOtherBytes.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(sameVersionOtherBytes.current.runtimeContext);
    expect(resumes(sameVersionOtherBytes, authority)).toBeNull();
  });

  // A remote warm Pi conversation whose owner is gone is recovered by inspecting its predecessor: the same matcher must accept what the
  // checkpoint selection kept, or the person's turn stops at warm_recovery_refused. Live process reuse stays digest-exact.
  it("the warm recovery's predecessor match accepts what the selection kept, under the selection's own authority only", async () => {
    const { omissions, legacy } = await legacyNoticeFixture();
    const previousOf = (pair: ReturnType<typeof nativePair>) =>
      (pair.source.runnerProfileJson as { nativeExecutionInput: Parameters<typeof matchesRemoteWarmExecution>[0] }).nativeExecutionInput;
    const warm = (pair: ReturnType<typeof nativePair>, notice: typeof omissions | undefined, instructions: boolean | undefined) =>
      matchesRemoteWarmExecution(previousOf(pair), pair.current, {
        codeModeEnabled: false, allowPiConnectionNotice: notice, allowPiInstructionChange: instructions,
      });
    const edit = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    expect(warm(edit, undefined, true)).toBe(true);
    expect(warm(edit, undefined, undefined)).toBe(false);
    // An instructions edit cannot also replace the recorded tool contract.
    expect(matchesRemoteWarmExecution(previousOf(edit), edit.current, {
      codeModeEnabled: true, allowPiInstructionChange: true,
      recordedPreviousToolContractFingerprint: nativeToolContractFingerprintForTarget("local", "pi_rpc"),
    })).toBe(false);
    const skillEdit = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(warm(skillEdit, undefined, true)).toBe(true);
    expect(warm(skillEdit, undefined, undefined)).toBe(false);
    const noticeEdit = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    expect(warm(noticeEdit, omissions, true)).toBe(true);
    expect(warm(noticeEdit, omissions, undefined)).toBe(false);
    expect(warm(noticeEdit, undefined, true)).toBe(false);
    const all = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(warm(all, omissions, true)).toBe(true);
    // An authorized notice move is not permission to combine a connection-text
    // change with both a prompt release and a model change.
    const moved = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "one" });
    savedOnPreviousRelease(moved);
    moved.current.provider = { kind: "pi_rpc", model: "fixture/new" } as typeof moved.current.provider;
    expect(resumes(moved, { allowPiConnectionNotice: omissions })).toBeNull();
    expect(warm(moved, omissions, true)).toBe(false);
    // Another change with the edit still refuses, authority or not.
    const otherText = { text: "## Connection instructions\n\nUse something else.", digest: createHash("sha256").update("x").digest("hex") };
    const differs = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: otherText, skill: "v1", instructions: "two" });
    expect(warm(differs, undefined, true)).toBe(false);
    // The same predecessor explains a Pi model change (the provider pack match) only under the same authority.
    const modelPair = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    modelPair.current.provider = { kind: "pi_rpc", model: "fixture/other-model" } as typeof modelPair.current.provider;
    const predecessor = previousOf(modelPair);
    expect(piPackPredecessorMatches(predecessor, modelPair.current, predecessor.binding.runId, undefined, undefined, false, true)).toBe(true);
    // Enabling Code Mode alone must never confer the selection's instructions authorization.
    expect(piPackPredecessorMatches(predecessor, modelPair.current, predecessor.binding.runId, undefined, undefined, true)).toBe(false);
    expect(piPackPredecessorMatches(predecessor, modelPair.current, predecessor.binding.runId)).toBe(false);
  });
});
