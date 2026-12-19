import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  principalPermissionGrants, toolConnectionInstalls, toolConnections, toolProfileBindings, toolProfiles, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createRemoteMcpToolFixture } from "../../__tests__/helpers/tool-gateway-service-harness.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { agentInstructionsService } from "../agent-instructions.js";
import { agentInstructionRevisionService } from "../agent-instruction-revisions.js";
import { issueService } from "../issues.js";
import { removeNativeHarnessBackup } from "../native-runtime/native-harness-backup-cleanup.js";
import { materializeNativeEnvironmentBlockerRetry } from "../native-runtime/native-provider-capacity-retry.js";
import { buildEffectiveRunSessionConfigMetadata, resolveTaskSessionConfigFreshness } from "./workspaces.js";
import { matchesRemoteWarmExecution } from "../native-runtime/native-session-executor.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";

// The complete change from the v8 release text to v9. Pin the resulting bytes independently.
function releaseNine(current: string) {
  const text = current.replace("To hire or reuse", "When a task may benefit from a company library skill that is not assigned, use search_skills to discover relevant skills and load_skill to read their instructions on demand. Loading a skill provides reference instructions without assigning it or granting extra tool or connection permissions. To hire or reuse");
  const digest = createHash("sha256").update(text).digest("hex");
  expect(digest).toBe("6a7fa497fed5e60a83d6ca03b0597e12dc404c2b6ebc8399caf69ec1027c66fa");
  return { revision: "paperclip-execution.v9", text, digest };
}

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("Pi checkpoint selection after a release rollback", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "pi-release-"));
    process.env.PAPERCLIP_HOME = home;
    database = await startEmbeddedPostgresTestDatabase("pi-release");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
  });

  it.each([
    ["prompt", true], ["error to healthy", true], ["healthy to error", true],
    ["instructions", true], ["unannounced instructions", false], ["skill version", true], ["unapproved skill", false],
    ["wrong skill version", false], ["other source skill", false], ["other source instructions", false],
    ["skill and instructions", true], ["skill and unannounced instructions", false], ["unapproved skill and instructions", false],
    ["model", false], ["connection text", false], ["tool contract", false],
    ["blocker retry: error to healthy", true], ["blocker retry after reset: error to healthy", false],
    ["blocker retry after secret reset: error to healthy", false],
    // Same-release retries have an independent legacy fallback. Keep the receiver's
    // existing decision here, but never let it authorize a release prompt change.
    ["blocker retry v8 after reset: error to healthy", true], ["blocker retry v8: error to healthy", true],
    ["blocker retry v8 after secret reset: error to healthy", true],
    ["unchanged v8", true],
  ] as const)("selects the expected conversation: %s", async (change, keep) => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Selection", issuePrefix: `S${companyId.slice(0, 6)}` });
    const config = { provider: "pi_rpc", model: "example/model", paperclipSkillSync: { desiredSkills: ["company/check"] } };
    const [agent] = await db.insert(agents).values({ companyId, name: "Selector", status: "running", adapterType: "paperclip_runner", adapterConfig: config }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Continue", assigneeAgentId: agent.id }).returning();
    const runFields = { companyId, agentId: agent.id, issueId: issue.id, scopeKind: "issue", status: "running" } as const;
    const [run] = await db.insert(heartbeatRuns).values(runFields).returning();
    const instructions = await agentInstructionsService(db).materializeManagedBundle(agent, { "AGENTS.md": "Saved instructions" }, { entryFile: "AGENTS.md", replaceExisting: true });
    agent.adapterConfig = { ...instructions.adapterConfig, ...config };
    await db.update(agents).set({ adapterConfig: agent.adapterConfig }).where(eq(agents.id, agent.id));
    const source = await mkdtemp(join(home, "skill-"));
    await writeFile(join(source, "SKILL.md"), "# Check\n");
    const skill = { key: "company/check", runtimeName: "check", source, versionId: "version-1" };
    const { connection } = await createRemoteMcpToolFixture(db, companyId);
    const profileId = randomUUID();
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId: connection.id, targetType: "agent", targetId: agent.id });
    await db.insert(toolProfiles).values({ id: profileId, companyId, name: "Read", profileKey: `read-${profileId}`, defaultAction: "allow", status: "active" });
    await db.insert(toolProfileBindings).values({ companyId, profileId, targetType: "agent", targetId: agent.id });
    const health = (healthStatus: "healthy" | "error") => db.update(toolConnections).set({ healthStatus }).where(eq(toolConnections.id, connection.id));
    if (change.endsWith("error to healthy")) await health("error");
    const now = new Date();
    const events: Parameters<HeartbeatRuntimeSelectionInput["onAdapterEvent"]>[0][] = [];
    const input: HeartbeatRuntimeSelectionInput = {
      run, agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true, runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
      task: { issueRef: issue, issueContext: null, context: { paperclipTaskMarkdown: "Continue" }, executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null, isFailedChatRunRetry: false, getFreshSessionHandoff: async () => "Earlier context" },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: home, repoUrl: null, repoRef: null, branchName: null }, executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId, environmentId: null, executionWorkspaceId: null, issueId: issue.id, heartbeatRunId: run.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now } },
      },
      config: { runtimeConfig: agent.adapterConfig, runtimeSkillEntries: [skill], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: issueService(db), runtimeEnv: {}, onAdapterEvent: async event => { events.push(event); },
      onNativeLifecycleSelected() {}, onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
    };
    const read = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(rows => rows[0]!);
    const first = await selectHeartbeatRuntime(db, input);
    if (!first.selected || !first.nativeExecution || !("runtimeContext" in first.nativeExecution)) throw new Error("Expected initial execution");
    const saved = first.nativeExecution;
    const sessionId = saved.session.normalizedSessionId;
    expect(saved.provider.kind).toBe("pi_rpc");
    expect(saved.runtimeContext.prompt.revision).toBe("paperclip-execution.v8");
    const crossesRelease = !change.includes("v8");
    if (crossesRelease) saved.runtimeContext.prompt = releaseNine(saved.runtimeContext.prompt.text);
    if (change === "model") saved.provider = { kind: "pi_rpc", model: "example/other" };
    if (change === "connection text") saved.runtimeContext.connectionInstructions = { text: "Old", digest: createHash("sha256").update("Old").digest("hex") };
    saved.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(saved.runtimeContext);
    const profile = (await read(run.id)).runnerProfileJson;
    await db.update(heartbeatRuns).set({ status: "succeeded", nativeSessionId: sessionId,
      runnerProfileJson: { ...profile, nativeExecutionInput: saved,
        ...(change === "tool contract" ? { nativeToolContractFingerprint: `sha256:${"a".repeat(64)}` } : {}),
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "kept-thread", providerSessionId: "kept-thread", identity: { ...saved.binding, sessionId } } },
    }).where(eq(heartbeatRuns.id, run.id));
    input.session.taskResumeSessionId = sessionId;
    let nextRun: typeof run;
    if (change.startsWith("blocker retry")) {
      const retryId = await db.transaction(tx => materializeNativeEnvironmentBlockerRetry({
        tx: tx as unknown as Db, companyId, agentId: agent.id, issueId: issue.id, runId: run.id,
      }));
      [nextRun] = await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, retryId)).returning();
      expect(nextRun.retryOfRunId).toBe(run.id);
      expect(nextRun.contextSnapshot).not.toHaveProperty("forceFreshSession");
      Object.assign(input.task.context, nextRun.contextSnapshot);
      const secretVersion = change.includes("secret");
      const bindingId = randomUUID();
      const metadata = (version: number) => buildEffectiveRunSessionConfigMetadata({
        adapterType: agent.adapterType, effectiveAdapterConfig: config, agentRuntimeConfig: {}, issueOverrides: null,
        workspaceConfig: null, environment: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
        environmentEnv: secretVersion ? null : { TEST_BINDING: { version } },
        secretManifest: secretVersion ? [{ configPath: "env.TEST_BINDING", envKey: "TEST_BINDING", secretId: bindingId, version }] : [],
      });
      const original = await metadata(1);
      const freshness = resolveTaskSessionConfigFreshness({
        hasTaskSession: true, configuredModel: config.model, configMetadata: await metadata(change.includes("reset") ? 2 : 1),
        taskSessionParams: { __paperclipConfiguredModel: config.model, __paperclipConfigFingerprint: original.fingerprint,
          __paperclipConfigFingerprintVersion: original.version, __paperclipConfigCategoryFingerprints: original.categoryFingerprints },
      });
      expect(freshness.reset).toBe(change.includes("reset"));
      if (freshness.reset) {
        expect(freshness.changedCategories).toContain(secretVersion ? "secrets" : "envBindings");
        input.session.taskResumeSessionId = null;
      }
      input.session.configFreshness = { session: freshness };
    } else {
      [nextRun] = await db.insert(heartbeatRuns).values({ ...runFields, createdAt: new Date(run.createdAt.getTime() + 1000) }).returning();
    }
    input.run = nextRun;
    if (change.endsWith("error to healthy")) await health("healthy");
    if (change === "healthy to error") await health("error");
    input.session.taskSessionLastRunId = !input.session.taskResumeSessionId ? null : change.startsWith("other source") ? randomUUID() : run.id;
    if (change.includes("instructions")) {
      const userId = randomUUID();
      await db.insert(authUsers).values({ id: userId, name: "Editor", email: `${userId}@example.test`, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator" });
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId, permissionKey: "agents:configure", scope: { agentIds: [agent.id] } });
      const revisions = agentInstructionRevisionService(db);
      const target = { companyId, agentId: agent.id };
      const actor = { type: "board" as const, source: "session" as const, userId, companyIds: [companyId] };
      const current = await revisions.readCurrent(target, actor);
      await revisions.commit({ ...target, entryFile: "AGENTS.md", content: "Current instructions", baseRevisionId: current?.revision.id ?? null, source: "board" }, actor);
      input.session.instructionsReplayed = !change.includes("unannounced");
    }
    if (change.includes("skill")) {
      skill.versionId = "version-2";
      if (!change.includes("unapproved")) input.session.skillVersionsReplayed = [{ key: skill.key,
        from: change === "wrong skill version" ? "wrong" : "version-1", to: skill.versionId }];
    }
    const second = await selectHeartbeatRuntime(db, input);
    if (!second.selected || !second.nativeExecution || !("runtimeContext" in second.nativeExecution)) throw new Error("Expected next execution");
    const next = second.nativeExecution;
    expect(next.runtimeContext.prompt.revision).toBe("paperclip-execution.v8");
    expect(saved.runtimeContext.mcp.digest !== next.runtimeContext.mcp.digest).toBe(change.includes(" to "));
    expect(saved.runtimeContext.instructions.bundle.digest !== next.runtimeContext.instructions.bundle.digest).toBe(change.includes("instructions"));
    expect(saved.runtimeContext.skills[0]?.versionId).toBe("version-1");
    expect(next.runtimeContext.skills[0]?.versionId).toBe(change.includes("skill") ? "version-2" : "version-1");
    const checkpoint = (await read(nextRun.id)).runnerProfileJson?.sessionCheckpoint;
    expect(next.session.normalizedSessionId === sessionId).toBe(keep);
    if (keep) expect(checkpoint).toMatchObject({ providerSessionId: "kept-thread" });
    else expect(checkpoint == null).toBe(true);
    const refresh = events.filter(event => event.eventType === "native.runtime_context_refreshed");
    expect(refresh).toHaveLength(keep && crossesRelease ? 1 : 0);
    if (refresh.length) expect(refresh[0].payload).toMatchObject({ priorRunId: run.id, fromPromptRevision: "paperclip-execution.v9", toPromptRevision: "paperclip-execution.v8" });
    if (keep && change.includes("instructions")) expect(input.task.context.paperclipWake).toMatchObject({ agentInstructionsUpdate: expect.stringContaining("Current instructions") });
    if (keep) {
      expect(matchesRemoteWarmExecution(saved, next, second.toolRefreshOnResume, undefined, second.piPromptReplay)).toBe(true);
      if (change.includes("instructions") || change.includes("skill")) {
        expect(matchesRemoteWarmExecution(saved, next, second.toolRefreshOnResume)).toBe(false);
        expect(matchesRemoteWarmExecution(saved, next, second.toolRefreshOnResume, undefined,
          { ...second.piPromptReplay!, sourceRunId: randomUUID() })).toBe(false);
      }
      if (change.includes(" to ")) expect(matchesRemoteWarmExecution(saved, next, false)).toBe(false);
    }
  });
});
