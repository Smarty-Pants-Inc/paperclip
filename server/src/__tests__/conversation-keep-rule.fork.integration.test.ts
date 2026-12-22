// Fork integration test (real embedded Postgres and the real session preparation; no provider). The closed list of reasons that
// end a saved Pi conversation when an agent's settings change, one case for each that the real-heartbeat suite
// (settings-change-keeps-conversation.fork.integration.test.ts) cannot reach: the person, the account, trust, the folder.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentConfigRevisions, agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams, sessionConfigMetadataOwingNotice } from "../services/heartbeat/workspaces.js";
import { stableHash } from "../services/tool-catalog-hash.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
type Settings = {
  config?: Record<string, unknown>; env?: Record<string, unknown>; secrets?: unknown[]; policy?: unknown; low?: boolean;
  managed?: { grant: string; person: string }; skills?: unknown[]; workspaceId?: string | null; reuse?: boolean; projectPolicy?: unknown; overrides?: Record<string, unknown>;
  projectEnv?: Record<string, unknown>; context?: Record<string, unknown>; permissions?: unknown;
};
const secret = (envKey: string, version = 1, over: Record<string, unknown> = {}) => ({ configPath: `env.${envKey}`, envKey, secretId: `secret-${envKey}`,
  bindingId: randomUUID(), version, provider: "local_encrypted", outcome: "success", ...over });
const PROVIDER = "the agent now uses another AI provider";
const LOW = { trustPreset: "low_trust_review", authorizationPolicy: { trustPreset: "low_trust_review", trustBoundary: { mode: "low_trust_review", issueIds: ["x"] } } };

describe.skipIf(!support.supported)("the closed list of reasons that end a saved conversation (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("conversation-keep-rule-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function conversation() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Keep rule", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", status: "idle", adapterConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    /** One turn: the run's record as the heartbeat leaves it, the real preparation, and the row as the run's end saves it. */
    const turn = async (settings: Settings = {}, save: "settled" | "failed" | "never" = "settled") => {
      const env = settings.env ?? {}, config = { provider: "pi_rpc", model: "example/model", ...settings.config, env };
      // The agent's own settings name a secret; only the run's hold its value.
      const refs = Object.fromEntries((settings.secrets ?? []).map(entry => [(entry as { envKey: string }).envKey, { type: "secret_ref", secretId: (entry as { secretId: string }).secretId }]));
      const agentEnv = { ...env, ...refs };
      await db.update(agents).set({ adapterConfig: { ...config, env: agentEnv } }).where(eq(agents.id, agentId));
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const context = { issueId, taskKey: issueId, ...(settings.low ? { executionPolicy: LOW } : {}), ...settings.context };
      const workspaceId = settings.workspaceId ?? null;
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: sessionId, scopeKind: "issue",
        status: "running", contextSnapshot: { ...context, paperclipHeldConfiguration: { agentEnvFingerprint: stableHash(agentEnv) },
          paperclipSecrets: { manifest: settings.secrets ?? [] } } }).returning();
      const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
      const identity = settings.managed ? `${settings.managed.grant}:${settings.managed.person}:account:0` : null;
      const runtimeConfig = { ...config, ...(settings.managed ? { managedAiConnection: { ...settings.managed, identity } } : {}) };
      const session = await prepareHeartbeatSession(db, {
        run, agent, task: { context, issueRef: { id: issueId }, issueContext: null, taskProjectContext: settings.projectEnv ? { env: settings.projectEnv } : null,
          workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession: row ?? null, taskSessionDecodedParams: row?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
          explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
        config: { runtimeConfig, agentIdentity: undefined, issueAssigneeOverrides: settings.overrides ?? null, originalAiIssueOverrides: null,
          managedAiRuntime: identity ? { home: "/managed", identity, sessionIdentity: identity } : undefined, responsibleUserId: settings.managed?.person ?? null,
          aiBinding: undefined, requestedAiBinding: undefined, secretManifest: settings.secrets ?? [], runtimeSkillEntries: settings.skills ?? [], routineEnvContext: { env: null } },
        workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
          projectExecutionWorkspacePolicy: settings.projectPolicy ?? null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, requestedShouldReuseExisting: settings.reuse ?? workspaceId !== null,
          reusableExistingExecutionWorkspace: workspaceId ? { id: workspaceId } : null },
        environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
        getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
      } as never);
      await db.update(heartbeatRuns).set({ status: save === "failed" ? "failed" : "succeeded", runnerProfileJson: { nativeExecutionInput: {
        provider: { kind: "pi_rpc", model: config.model }, binding: { executionWorkspaceId: workspaceId ?? run!.id },
        runtimeContext: { skills: settings.skills ?? [], prompt: {} } } } }).where(eq(heartbeatRuns.id, run!.id));
      if (save !== "never") {
        const metadata = { ...session.sessionConfigMetadata, ...(identity ? { aiCredentialIdentity: identity } : {}) };
        await createHeartbeatRunState(db).upsertTaskSession({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionDisplayId: sessionId,
          sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId }, session.configuredModel, save === "failed" ? sessionConfigMetadataOwingNotice(metadata) : metadata),
          lastRunId: run!.id, lastError: null });
      }
      return { ...session, kept: !session.resetTaskSession && session.taskResumeSessionId === sessionId };
    };
    /** As a server from before the rule saved it. */
    const savedIdentity = async () => {
      const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
      return (row!.sessionParamsJson as Record<string, unknown>).__paperclipConversationIdentity;
    };
    const savedByEarlierServer = async (carried?: unknown) => {
      const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
      const { __paperclipConversationIdentity: _identity, ...params } = row!.sessionParamsJson as Record<string, unknown>;
      await db.update(agentTaskSessions).set({ sessionParamsJson: { ...params, ...(carried ? { __paperclipConversationIdentity: carried } : {}) } }).where(eq(agentTaskSessions.id, row!.id));
    };
    const revision = (before: Record<string, unknown>, after: Record<string, unknown>) => db.insert(agentConfigRevisions).values({ companyId, agentId,
      changedKeys: ["adapterConfig"], beforeConfig: { adapterConfig: { env: before } }, afterConfig: { adapterConfig: { env: after } } });
    return { turn, savedByEarlierServer, savedIdentity, revision };
  }

  const cases: Array<[string, Settings, Settings, { kept: boolean; reason?: string | null; earlier?: boolean }]> = [
    // 2. the person, and 3. the account
    ["another person on a managed account", { managed: { grant: "g", person: "ann" } }, { managed: { grant: "g", person: "ben" } }, { kept: false, reason: null }],
    ["the same person, with another variable", { managed: { grant: "g", person: "ann" } }, { managed: { grant: "g", person: "ann" }, env: { A: "1" } }, { kept: true }],
    ["another managed account", { managed: { grant: "g", person: "ann" } }, { managed: { grant: "h", person: "ann" } }, { kept: false, reason: null }],
    ["from a managed account to the agent's own", { managed: { grant: "g", person: "ann" } }, {}, { kept: false, reason: "the agent's AI account changed" }],
    ["from the agent's own account to a managed one", {}, { managed: { grant: "g", person: "ann" } }, { kept: false }],
    ["another key of the agent's own account", { env: { OPENROUTER_API_KEY: "one" } }, { env: { OPENROUTER_API_KEY: "two" } }, { kept: false }],
    ["a new version of that account's secret", { env: { OPENROUTER_API_KEY: "a" }, secrets: [secret("OPENROUTER_API_KEY")] },
      { env: { OPENROUTER_API_KEY: "b" }, secrets: [secret("OPENROUTER_API_KEY", 2)] }, { kept: false, reason: "the agent's AI account changed" }],
    ["only a new binding row of that account's secret", { env: { OPENROUTER_API_KEY: "a" }, secrets: [secret("OPENROUTER_API_KEY")] },
      { env: { OPENROUTER_API_KEY: "a" }, secrets: [secret("OPENROUTER_API_KEY")] }, { kept: true }],
    ["another token for a tool", { env: { GH_TOKEN: "a" }, secrets: [secret("GH_TOKEN")] }, { env: { GH_TOKEN: "b" }, secrets: [secret("GH_TOKEN", 2)] }, { kept: true }],
    ["another model of the same provider", { config: { model: "gateway/claude-opus-5-5" } }, { config: { model: "gateway/claude-opus-5-6" } }, { kept: true }],
    ["another effort", { config: { model: "gateway/claude-opus-5-5" } }, { config: { model: "gateway/claude-opus-5-5", piRpcThinkingLevel: "high" } }, { kept: true }],
    ["another model and effort at once", { config: { model: "gateway/claude-haiku-4-5", piRpcThinkingLevel: "low" } }, { config: { model: "gateway/claude-opus-5-5", piRpcThinkingLevel: "high" } }, { kept: true }],
    ["another provider's model behind the same key", { config: { model: "gateway/claude-opus-5-5" } }, { config: { model: "gateway/gpt-6.1-sol" } }, { kept: true }],
    ["another route", { config: { model: "anthropic/claude-opus-5-5" } }, { config: { model: "gateway/claude-opus-5-5" } }, { kept: false, reason: PROVIDER }],
    ["a model Pi's own rule refuses", {}, { config: { model: "bare-name" } }, { kept: false }],
    ["a new version of the gateway's key", { env: { PAPERCLIP_AI_PROVIDER_KEY: "a" }, secrets: [secret("PAPERCLIP_AI_PROVIDER_KEY")] },
      { env: { PAPERCLIP_AI_PROVIDER_KEY: "b" }, secrets: [secret("PAPERCLIP_AI_PROVIDER_KEY", 2)] }, { kept: true }],
    ["another login at the gateway", { env: { PAPERCLIP_AI_PROVIDER_KEY: "a" }, secrets: [secret("PAPERCLIP_AI_PROVIDER_KEY")] },
      { env: { PAPERCLIP_AI_PROVIDER_KEY: "b" }, secrets: [secret("PAPERCLIP_AI_PROVIDER_KEY", 1, { secretId: "other" })] }, { kept: false, reason: "the agent's AI account changed" }],
    // 4. the project's settings are not the folder
    ["another workspace policy; the native check then judges the folder itself", { projectPolicy: { enabled: true } }, { projectPolicy: null, projectEnv: { A: "1" } }, { kept: true }],
    ["the task's own choice of agent settings", {}, { overrides: { adapterConfig: { maxTurns: 3 } } }, { kept: false, reason: "the task's own agent settings changed" }],
    // 5. trust
    ["to low trust, settings unchanged", {}, { low: true }, { kept: false, reason: "the agent's trust level changed" }],
    ["from low trust, settings unchanged", { low: true }, {}, { kept: false, reason: "the agent's trust level changed" }],
    ["a low-trust agent whose settings do not change", { low: true }, { low: true }, { kept: true }],
    ["a low-trust agent whose settings change", { low: true }, { low: true, env: { A: "1" } }, { kept: false, reason: "the settings of an agent that reads unreviewed input changed" }],
  ];
  // Rows of an earlier server carry no trust level or account of their own: the last run's own record decides.
  it.each(cases.flatMap(([name, before, after, expected]) => [[name, "this server", before, after, expected], [name, "an earlier server", before, after, expected]] as const))(
    "%s, on a row saved by %s", async (_name, server, before, after, expected) => {
      const t = await conversation();
      await t.turn(before);
      expect((await t.turn(before)).kept).toBe(true);
      if (server === "an earlier server") await t.savedByEarlierServer();
      const next = await t.turn(after);
      expect(next.kept, String(next.sessionResetReason)).toBe(expected.kept);
      // Not only the thread: nothing of the ended conversation's row goes on with the run.
      expect(next.resetTaskSession).toBe(!expected.kept);
      expect(next.previousSessionParams === null).toBe(!expected.kept);
      if (expected.reason !== undefined) expect(next.personResetReason).toBe(expected.reason);
      if (expected.kept) expect(next.personResetReason).toBeNull();
    }, 60_000);

  it("on an earlier server's row the settings history proves a plain account key; without that proof the rule before stays", async () => {
    const one = { OPENROUTER_API_KEY: "one" }, both = { ...one, REGION: "two" };
    for (const [recorded, after, kept, reason] of [
      [one, both, true, null], [one, { ...both, OPENROUTER_API_KEY: "other" }, false, "the agent's AI account changed"],
      [one, { REGION: "two" }, false, "the agent's AI account changed"],
      [{ OPENROUTER_API_KEY: "***" }, both, false, "the saved conversation could not be matched with the agent's settings"],
      [null, both, false, "the saved conversation could not be matched with the agent's settings"],
    ] as const) {
      const t = await conversation();
      await t.turn({ env: one });
      await t.savedByEarlierServer();
      if (recorded) await t.revision(recorded, after);
      const next = await t.turn({ env: after });
      expect(next.kept, JSON.stringify([recorded, after])).toBe(kept);
      expect(next.personResetReason).toBe(reason);
      // From then on the row has the account as a field of its own.
      expect((await t.turn({ env: { ...after, REGION: "three" } })).kept).toBe(true);
    }
  }, 60_000);

  it("a field an earlier server carried through its own save is not taken for that server's run", async () => {
    const t = await conversation();
    await t.turn({ low: true });
    const field = await t.savedIdentity();
    expect(field).toMatchObject({ trust: "low" });
    // The earlier server's own run was standard. It saved the field it did not know as it found it.
    await t.turn({});
    await t.savedByEarlierServer(field);
    const next = await t.turn({ config: { maxTurns: 3 } });
    expect(next.kept, String(next.sessionResetReason)).toBe(true);
  }, 60_000);

  it("a run that failed before its turn leaves the line owed, once, and names every change since", async () => {
    const skill = (name: string) => ({ key: name, runtimeName: name, versionId: "v1" });
    const t = await conversation();
    await t.turn({ skills: [skill("billing")] });
    const failed = await t.turn({ skills: [skill("billing"), skill("travel")] }, "failed");
    expect(failed.settingsNotice).toContain('skill added: "travel"');
    const next = await t.turn({ skills: [skill("travel")] });
    expect(next.kept).toBe(true);
    expect(next.settingsNotice).toContain('skill added: "travel"; skill removed: "billing"');
    expect((await t.turn({ skills: [skill("travel")] })).settingsNotice).toBeNull();
  }, 60_000);

  it("a Compact now turn, which sends no text, leaves the line owed to the next turn", async () => {
    const t = await conversation();
    await t.turn({});
    await t.turn({ env: { A: "1" }, context: { contextCompactionRequestId: randomUUID() } });
    expect((await t.turn({ env: { A: "1" } })).settingsNotice).toContain("environment variables changed");
    expect((await t.turn({ env: { A: "1" } })).settingsNotice).toBeNull();
  }, 60_000);
});
