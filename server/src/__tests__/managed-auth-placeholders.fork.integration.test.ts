import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { aiConnectionBindingSchema } from "@paperclipai/shared";
import { managedAiSessionFingerprintConfig } from "@paperclipai/adapter-utils/managed-ai-runtime-env";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { AI_AUTH_ENV_KEYS, type prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { companySkillService } from "../services/company-skills.js";
import { secretService } from "../services/secrets.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { WarmTurnPrepareCache } from "../services/heartbeat/warm-turn-prepare-cache.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams, buildEffectiveRunSessionConfigMetadata } from "../services/heartbeat/workspaces.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";

// These cases hold the rule from before conversation-keep-rule.fork.ts and its exact-match comparisons, which its switch gives back.
const keepRuleSwitch = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});
afterAll(() => { if (keepRuleSwitch.before === undefined) delete process.env[keepRuleSwitch.name]; else process.env[keepRuleSwitch.name] = keepRuleSwitch.before; });

const support = await getEmbeddedPostgresTestSupport();
const additions = ["BOUNDLESS_API_KEY", "CLAUDE_CODE_DISABLE_UNKNOWN_MODEL_WINDOW_ENFORCEMENT"];

describe.skipIf(!support.supported)("a managed AI session across releases that blank more inherited credentials", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  const originalHome = process.env.PAPERCLIP_HOME;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("managed-auth-session-", { localOnly: true });
    db = createDb(database.connectionString);
    home = createIsolatedTestHome();
    process.env.PAPERCLIP_HOME = home.home;
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
    if (originalHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = originalHome;
    home?.cleanup();
  });

  async function fixture(pi = true, storedEnv: Record<string, string> = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), user = randomUUID();
    const config = { ...(pi ? { provider: "pi_rpc" } : { provider: "acpx", acpxAgent: "claude" }),
      model: "paperclip/test-model", env: storedEnv, paperclipSkillSync: { desiredSkills: [] } };
    await db.insert(companies).values({ id: companyId, name: "Managed AI", issuePrefix: `K${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values({ id: user, name: "Member", email: `${user}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: user, principalType: "user", status: "active", membershipRole: "member" });
    const saved = await aiConnectionService(db).save(companyId, user, { name: "Test gateway", provider: "anthropic", method: "api_key",
      ownership: "personal", allAgents: true, agentIds: [], routing: { kind: "gateway", baseUrl: "https://gateway.example/v1",
        protocol: "messages", auth: "bearer", models: [] } }, randomUUID());
    const aiBinding = aiConnectionBindingSchema.parse({ provider: "anthropic", method: "api_key", mode: "delegated", ...saved });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: config, runtimeConfig: { aiConnection: aiBinding } });
    await db.insert(issues).values({ id: issueId, companyId, assigneeAgentId: agentId, responsibleUserId: user, title: "Keep the thread", status: "in_progress" });
    const state = createHeartbeatRunState(db);
    const warmPrepareCache = new WarmTurnPrepareCache();
    async function turn(writer: "before" | "expanded" | "expanded-listed" | "current", opts: { warm?: boolean; value?: string; omitLegacy?: boolean; omitOther?: boolean } = {}) {
      if (!opts.warm) warmPrepareCache.invalidate({ companyId, agentId, issueId });
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const context: Record<string, unknown> = { issueId };
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, responsibleUserId: user,
        scopeKind: "issue", status: "running", contextSnapshot: context }).returning();
      let managed: Awaited<ReturnType<typeof prepareManagedAiRuntime>> | undefined;
      try {
        const configured = await prepareHeartbeatExecutionConfiguration(db, {
          run, agent, task: { issueId, context, responsibleUserId: user, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
            taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null }, pinnedSkillTest: null,
            issueLaunchConfiguration: (await db.select().from(issues).where(eq(issues.id, issueId)))[0] },
          config: { sourceWorkspaceConfig: agent.adapterConfig, aiBinding },
          policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
            explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "agent_default" },
          environment: { selectedEnvironmentId: null, selectedEnvironmentForConfig: null, existingExecutionWorkspace: null,
            resolvedInstanceSettings: await instanceSettingsService(db).get(), persistedNativeExecutionInput: null },
          services: { secretsSvc: secretService(db), companySkills: companySkillService(db), warmPrepareCache,
            appendRunEvent: async (r, event) => { await appendHeartbeatRunEvent(db, { companyId, runId: r.id, agentId, ...event }); },
            finalizeAiConnectionBusyDeferral: async () => { throw new Error("Unexpected contention"); } },
          onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: runtime => { managed = runtime; }, onIdentityRedactorPrepared: () => {},
        });
        if (!configured.prepared || !managed) throw new Error("Missing managed preparation");
        if (opts.warm) expect(configured.nativeRunnerPreparationSpans).toContainEqual(expect.objectContaining({
          name: "warm_prepare_cache", attributes: expect.objectContaining({ outcome: "hit" }) }));
        const runtimeEnv = configured.runtimeConfig.env as Record<string, unknown>;
        for (const key of [...additions, "OPENAI_API_KEY"]) expect(runtimeEnv[key] === "").toBe(true);
        expect(runtimeEnv.YDC_API_KEY === "").toBe(true);
        const env = { ...runtimeEnv };
        // The historical writers predate the You.com placeholder. Keep it in today's runtime.
        if (writer !== "current") delete env.YDC_API_KEY;
        if (writer === "before") {
          for (const key of additions) delete env[key];
          Object.assign(env, storedEnv);
        }
        if (opts.value) env.CLAUDE_CODE_DISABLE_UNKNOWN_MODEL_WINDOW_ENFORCEMENT = opts.value;
        if (opts.omitLegacy) delete env.OPENAI_API_KEY;
        if (opts.omitOther) delete env.OTHER_BLANK;
        const configForTurn = { ...configured.runtimeConfig, env };
        // The two historical writers used the stock home/credential normalization
        // and hashed every supplied key. Run that step once for those references,
        // then give the unchanged category builder the already-normalized input.
        const reference = writer !== "current";
        const runtimeConfig: Record<string, unknown> = reference ? managedAiSessionFingerprintConfig(configForTurn, managed.home) : configForTurn;
        if (writer === "expanded") {
          // The expanded list-free writer omitted even an empty hint list.
          const { models: _models, ...routing } = runtimeConfig.managedAiRouting as Record<string, unknown>;
          runtimeConfig.managedAiRouting = routing;
        }
        const taskSession = await state.getTaskSession(companyId, agentId, agent.adapterType, issueId);
        const session = await prepareHeartbeatSession(db, {
          run, agent, task: { context, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null, workspaceProjectContext: null,
            wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
          session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
            explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(agent.adapterType) },
          config: { runtimeConfig, managedAiRuntime: reference ? undefined : managed, aiBinding, requestedAiBinding: aiBinding,
            responsibleUserId: user, agentIdentity: configured.agentIdentity, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
            secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries, routineEnvContext: { env: null } },
          workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default", projectExecutionWorkspacePolicy: null,
            issueExecutionWorkspaceSettings: null, executionPolicy: null, requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
          environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
          getLatestAgentConfigRevision: state.getLatestAgentConfigRevision,
        } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
        for (const key of additions) expect(runtimeEnv[key] === "").toBe(true);
        const execution = buildNativeExecutionInput({ companyId, runId: run.id, agentId, normalizedSessionId: sessionId,
          provider: "codex", runtimeContext: nativeRuntimeContextFixture(),
          issue: { id: issueId, identifier: "TASK-1", title: "Keep the thread", description: null, workMode: "standard" }, taskPrompt: "Review",
          workspace: { id: run.id, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
          completionContract: { id: randomUUID(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
            contract: { revision: "1", objective: "Review", criteria: [{ id: "done", requirement: "Review the task" }] } } });
        execution.provider = { kind: "pi_rpc", model: config.model };
        execution.session.driverKind = "pi_rpc";
        const [previousRun] = await db.update(heartbeatRuns).set({ status: "succeeded", nativeSessionId: sessionId, nativeIssueId: issueId,
          runnerProfileJson: { nativeExecutionInput: execution, nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"),
            sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "kept-thread", providerSessionId: "kept-thread", cursor: "42",
              identity: { runId: run.id, sessionId, companyId, issueId, agentId },
              semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "previous" },
              terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
              activeTurnId: "old-turn", terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: "kept-thread" }] } },
        }).where(eq(heartbeatRuns.id, run.id)).returning();
        const metadata = { ...session.sessionConfigMetadata, aiCredentialIdentity: managed.sessionIdentity };
        await state.upsertTaskSession({ companyId, agentId, adapterType: agent.adapterType, taskKey: issueId, lastRunId: run.id,
          sessionDisplayId: "kept-thread", lastError: null, sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId }, session.configuredModel, metadata) });
        // Keep the real gateway's assembled env and normalize only the random
        // fixture identities so this hash is reproducible across databases.
        const golden = await buildEffectiveRunSessionConfigMetadata({ adapterType: "paperclip_runner", managedAiHome: managed.home,
          effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/test-model",
            managedAiConnection: { provider: "anthropic", method: "api_key", mode: "delegated", sessionIdentity: "fixture-session" },
            env: managed.config.env },
          agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: null,
          environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] });
        return { session, metadata, execution, previousRun, golden, envKeys: Object.keys(managed.config.env) };
      } finally { await managed?.cleanup(); }
    }
    const addSkill = async () => {
      const skills = companySkillService(db);
      const skill = await skills.createLocalSkill(companyId, { name: "Checking", markdown: "# Checking\nFirst.\n" });
      await db.update(agents).set({ adapterConfig: { ...config, paperclipSkillSync: { desiredSkills: [skill.key] } } }).where(eq(agents.id, agentId));
      return () => skills.updateFile(companyId, skill.id, "SKILL.md", "# Checking\nSecond.\n");
    };
    return { turn, sessionId, addSkill, changeModel: () => db.update(agents).set({ adapterConfig: { ...config, model: "paperclip/changed" } }).where(eq(agents.id, agentId)) };
  }

  it.each([false, true])("keeps the prior session and saves its rollback fingerprint (warm: %s)", async warm => {
    const f = await fixture();
    const prior = await f.turn("before");
    const next = await f.turn("current", { warm });
    expect.soft(next.session.resetTaskSession, next.session.sessionResetReason ?? "kept").toBe(false);
    expect.soft(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect.soft(next.session.sessionConfigFreshness.keptCandidateIndex).toBeUndefined();
    expect.soft(next.metadata.fingerprint).toBe(prior.metadata.fingerprint);
    expect.soft(rebindNativeSessionCheckpoint({ previousRun: prior.previousRun, currentExecution: next.execution })?.sessionId).toBe("kept-thread");
    const rollback = await f.turn("before");
    expect(rollback.session.taskResumeSessionId).toBe(f.sessionId);
  });

  it("accepts an expanded writer and saves the original fingerprint", async () => {
    const f = await fixture();
    const original = await f.turn("before");
    const expanded = await f.turn("expanded");
    expect(expanded.metadata.fingerprint).not.toBe(original.metadata.fingerprint);
    const next = await f.turn("current");
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.metadata.fingerprint).toBe(original.metadata.fingerprint);
  });

  it("also reads the expanded writer that retained its catalog", async () => {
    const f = await fixture();
    const publish = await f.addSkill();
    await f.turn("expanded-listed");
    await publish();
    const next = await f.turn("current");
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.session.skillVersionsReplayed).toHaveLength(1);
  });

  it("can replay a skill version change on a session saved by the expanded writer", async () => {
    const f = await fixture();
    const bump = await f.addSkill();
    await f.turn("expanded");
    await bump();
    const next = await f.turn("current");
    expect(next.session.taskResumeSessionId, next.session.sessionResetReason ?? "kept").toBe(f.sessionId);
    expect(next.session.skillVersionsReplayed).toHaveLength(1);
  });

  it("checks the selected skill source when a failed expanded writer published the newer version", async () => {
    const f = await fixture();
    const publish = await f.addSkill();
    const completed = await f.turn("expanded");
    await publish();
    const failed = await f.turn("expanded");
    await db.update(heartbeatRuns).set({ status: "failed", nativeSessionId: null, runnerProfileJson: null })
      .where(eq(heartbeatRuns.id, failed.previousRun.id));
    const next = await f.turn("current");
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.session.skillVersionsReplayed).toEqual([]);
    const selected = await next.session.authorizeSavedContext({ savedRunId: completed.previousRun.id,
      saved: completed.metadata.categoryFingerprints.runtimeSkills, current: next.metadata.categoryFingerprints.runtimeSkills });
    expect(selected.skillVersionsReplayed).toHaveLength(1);
    const again = await f.turn("current");
    expect(again.session.taskResumeSessionId).toBe(f.sessionId);
    expect(again.metadata.fingerprint).toBe(next.metadata.fingerprint);
  });

  it("does not waive a nonblank setting for the expanded list-free writer", async () => {
    const f = await fixture();
    await f.turn("expanded");
    expect((await f.turn("current", { value: "1" })).session.resetTaskSession).toBe(true);
  });

  it.each([{ value: "1" }, { omitLegacy: true }])("keeps nonblank and legacy entries binding: %j", async change => {
    const f = await fixture();
    const prior = await f.turn("current");
    const next = await f.turn("current", change);
    expect(next.metadata.fingerprint).not.toBe(prior.metadata.fingerprint);
    expect(next.session.resetTaskSession).toBe(true);
  });

  it("matches the managed gateway writer on 8b07c495, including every current auth placeholder", async () => {
    const f = await fixture();
    const { golden, envKeys } = await f.turn("current");
    expect(AI_AUTH_ENV_KEYS.every(key => envKeys.includes(key))).toBe(true);
    expect(golden.categoryFingerprints.adapterConfig).toBe("v1:sha256:96b6eae08fad2a260827403d01af2659413d0768ccb1a4d14d43c44a417ef700");
    expect(golden.fingerprint).toBe("v1:sha256:6e2ba174c9944ccee1e8a84f68cebde701ba58f37a706344f414d12826bde366");
  });

  it("adding another blank auth placeholder does not change the saved session", async () => {
    const f = await fixture();
    const original = await f.turn("current");
    // Exercise a future addition through the real env builder in this isolated suite.
    const future = "FUTURE_MANAGED_PROVIDER_TOKEN";
    const keys: string[] = AI_AUTH_ENV_KEYS as unknown as string[];
    keys.push(future);
    try {
      const next = await f.turn("current");
      expect(next.envKeys).toContain(future);
      expect(next.metadata.fingerprint).toBe(original.metadata.fingerprint);
    } finally { keys.pop(); }
  });

  it("does not mask a stored setting that the new runtime actually blanks", async () => {
    const f = await fixture(true, { CLAUDE_CODE_DISABLE_UNKNOWN_MODEL_WINDOW_ENFORCEMENT: "1" });
    await f.turn("before");
    expect((await f.turn("current")).session.resetTaskSession).toBe(true);
  });

  it("keeps ordinary user blanks binding", async () => {
    const f = await fixture(true, { OTHER_BLANK: "" });
    await f.turn("current");
    expect((await f.turn("current", { omitOther: true })).session.resetTaskSession).toBe(true);
  });

  it("allows the existing qualified Pi model switch", async () => {
    const f = await fixture();
    await f.turn("current");
    await f.changeModel();
    expect((await f.turn("current")).session.taskResumeSessionId).toBe(f.sessionId);
  });

  it("still resets on a binding model change", async () => {
    const f = await fixture(false);
    await f.turn("current");
    await f.changeModel();
    expect((await f.turn("current")).session.resetTaskSession).toBe(true);
  });
});
