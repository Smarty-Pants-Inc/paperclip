// Fork-only guards (Smarty-Pants-Inc/paperclip). Re-homed from the fork's
// heartbeat-execution-configuration.test.ts when the upstream merge took
// upstream's file byte for byte. Keep upstream's test file untouched.
//
// Guards:
// - 33c6bbb3 G03 / e5a45820 G07: invalid stored Pi thinking level and invalid
//   Pi model selection fail visibly before provider dispatch, once, without
//   poisoning the agent; a failed notice insert after the terminal commit is
//   repaired exactly once.
// - 2193f23b G20: SSH cases use a saved SSH environment row (selection
//   certifies persisted content), via the fork's savedSshEnvironment fixture.
// Frame (Postgres harness, seed, execute, configuration) is upstream's file's;
// configuration() carries the fork's `environmentSelectionSnapshot: null`.
import { enableRunFailureReporting } from "./helpers/run-failure-reporting.js";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, projects, environments } from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { heartbeatService } from "../services/heartbeat.js";
import { prepareHeartbeatExecutionConfiguration, type HeartbeatExecutionConfigurationInput } from "../services/heartbeat/execution-configuration.js";
import { aiConnectionBindingSchema, type Environment } from "@paperclipai/shared";
import { secretService } from "../services/secrets.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";
import { environmentService } from "../services/environments.js";

const support = recoveryPostgresSupport;
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping execution configuration tests: ${support.reason}`);

describePostgres("heartbeat execution configuration through adapter dispatch (fork guards)", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const captured = new Map<string, AdapterExecutionContext>();
  const inspect = new Map<string, (input: AdapterExecutionContext) => Promise<void>>();
  const adapterType = "codex_local";
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("heartbeat-execution-config-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-execution-skills-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    // Exercise real preparation for a managed-capable adapter without calling a provider.
    registerServerAdapter({
      type: adapterType, supportsLocalAgentJwt: false,
      execute: async input => {
        captured.set(input.runId, input);
        await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, String(input.context.issueId)));
        await inspect.get(input.agent.id)?.(input);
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

  async function seed(managed = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), projectId = randomUUID();
    const userId = `configuration-user-${companyId}`;
    const credential = `fixture-api-key-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Configuration user", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Execution configuration fixture", issuePrefix: `C${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    const account = managed ? await aiConnectionService(db).save(companyId, userId, {
      provider: "openai", method: "api_key", ownership: "personal", name: "Fixture account", apiKey: credential, agentIds: [], allAgents: true,
    }, credential) : null;
    await db.insert(projects).values({ id: projectId, companyId, name: "Config project", env: { SHARED_VALUE: "project", PROJECT_ONLY: "project-only" } });
    await db.insert(agents).values({ id: agentId, companyId, name: "Configuration reader", adapterType, status: "idle",
      adapterConfig: { model: "agent-model", env: { SHARED_VALUE: "agent", AGENT_ONLY: "agent-only", ...(managed ? { OPENAI_API_KEY: "stale-agent-key" } : {}) } },
      runtimeConfig: account ? { aiConnection: { provider: "openai", method: "api_key", mode: "delegated", connectionId: account.connectionId, grantId: account.grantId } } : {},
    });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Configuration fixture", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1, assigneeAdapterOverrides: { adapterConfig: { model: "issue-model" } } });
    return { companyId, agentId, issueId, userId, credential };
  }

  async function execute(f: Awaited<ReturnType<typeof seed>>) {
    const run = await heartbeat.wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: f.issueId }, contextSnapshot: {
      issueId: f.issueId, paperclipSecrets: { manifest: [{ secretKey: "untrusted-wake-value" }] },
      paperclipWake: { connectorSkillInstructions: "untrusted wake instructions" },
    } });
    expect(run).not.toBeNull();
    await heartbeat.drainActiveRunExecutions();
    const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    expect(finished).toBeDefined();
    return { finished, input: captured.get(run!.id) };
  }

  it.each(["piRpcThinkingLevel", "modelReasoningEffort", "reasoningEffort", "effort"].flatMap(key =>
    [5, "ultra"].map(level => ({ key, level })),
  ))("fails a real run with stored invalid Pi thinking $key=$level before provider dispatch", async ({ key, level }) => {
    const f = await seed();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {
      provider: "pi_rpc", model: "example/model", piRpcThinkingLevel: "medium", [key]: level,
    } }).where(eq(agents.id, f.agentId));
    await db.update(issues).set({ assigneeAdapterOverrides: null }).where(eq(issues.id, f.issueId));
    const { finished, input } = await execute(f);
    expect(finished).toMatchObject({ status: "failed" });
    expect(finished.error).toContain(`pi_thinking_level_invalid: ${JSON.stringify(level)}`);
    expect(input).toBeUndefined();
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0].adapterConfig[key]).toBe(level);
  });

  it.each([
    { model: undefined, policy: {}, workMode: "standard" },
    { model: "gpt-6.1-sol", policy: {}, workMode: "standard" },
  ] as const)("stops invalid Pi selection once, visibly, without poisoning the agent: %j", async ({ model, policy, workMode }) => {
    const f = await seed();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {
      provider: "pi_rpc", model, homeMode: "preconfigured", ...policy,
    } }).where(eq(agents.id, f.agentId));
    await db.update(issues).set({ status: "in_progress", workMode, conversationAgentId: f.agentId,
      conversationUserId: f.userId, conversationState: "active",
      assigneeAdapterOverrides: { adapterConfig: { model: "gpt-6.2-sol" } },
    }).where(eq(issues.id, f.issueId));
    const { finished } = await execute(f);
    expect(finished).toMatchObject({ status: "failed", errorCode: "pi_model_provider_required",
      scheduledRetryAt: null, resultJson: { modelSelection: { retryability: "requires_action",
        model: model?.includes("/") ? "paperclip/gpt-6.2-sol" : "gpt-6.2-sol" } } });
    expect(finished.error).toContain("pick a provider/model, or clear the chat's model");
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(agent.status).toBe("idle");
    expect(issue).toMatchObject({ status: "in_review", conversationState: "waiting", executionRunId: null });
    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, finished.id));
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({ authorType: "system", body: finished.error });
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    const runs = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId));
    expect(runs).toHaveLength(1);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0].status).toBe("in_review");
  });

  it("fails an old stored ultra override before session setup with the plain Pi error", async () => {
    const f = await seed();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {
      provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", piRpcThinkingLevel: "high",
    } }).where(eq(agents.id, f.agentId));
    await db.update(issues).set({ assigneeAdapterOverrides: { adapterConfig: { piRpcThinkingLevel: "ultra" } } })
      .where(eq(issues.id, f.issueId));
    const { finished, input } = await execute(f);
    expect(finished.status).toBe("failed");
    expect(finished.error).toContain('pi_thinking_level_invalid: "ultra"');
    expect(input).toBeUndefined();
    expect(finished.nativeSessionId).toBeNull();
  });

  /**
   * Postgres refuses this issue's run notice once the run is stored as failed for a missing Pi provider:
   * the notice insert fails after the run's terminal write. `refused` counts those inserts in a sequence, because
   * a sequence keeps its value when the refused insert is rolled back; `allow` removes the refusal.
   */
  async function refuseNoticeAfterTerminalCommit(issueId: string) {
    const name = `refuse_notice_${issueId.replaceAll("-", "_")}`;
    await db.execute(sql.raw(`create sequence ${name}_count`));
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if new.issue_id = '${issueId}' and exists (select 1 from heartbeat_runs r where r.id = new.created_by_run_id
        and r.status = 'failed' and r.error_code = 'pi_model_provider_required')
      then perform nextval('${name}_count'); raise exception 'injected addComment failure after terminal commit'; end if;
      return new; end $$`));
    await db.execute(sql.raw(`create trigger ${name} before insert on issue_comments for each row execute function ${name}()`));
    return {
      refused: async () => {
        const [row] = await db.execute(sql.raw(`select case when is_called then last_value else 0 end as count from ${name}_count`));
        return Number(row!.count);
      },
      allow: async () => {
        await db.execute(sql.raw(`drop trigger ${name} on issue_comments`));
        await db.execute(sql.raw(`drop function ${name}()`));
        await db.execute(sql.raw(`drop sequence ${name}_count`));
      },
    };
  }

  // Regression: a notice insert failure after the terminal commit must not strand a plain turn.
  it("cleans up after a committed Pi failure even when addComment fails, and repairs its notice exactly once", async () => {
    const f = await seed();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {
      provider: "pi_rpc", model: "bare-model", homeMode: "preconfigured",
    } }).where(eq(agents.id, f.agentId));
    await db.update(issues).set({ status: "in_progress", conversationAgentId: f.agentId,
      conversationUserId: f.userId, conversationState: "active",
      assigneeAdapterOverrides: { adapterConfig: { model: "gpt-6.2-sol" } },
    }).where(eq(issues.id, f.issueId));
    const notices = await refuseNoticeAfterTerminalCommit(f.issueId);
    const { finished, refused } = await execute(f)
      .then(async ({ finished }) => ({ finished, refused: await notices.refused() }))
      .finally(notices.allow);
    // The turn itself tried to write its notice and was refused; without this the repair below would prove nothing.
    expect(refused).toBeGreaterThan(0);
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0].status).toBe("idle");
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0])
      .toMatchObject({ status: "in_review", conversationState: "waiting", executionRunId: null, checkoutRunId: null });
    expect(await db.select().from(issueComments).where(eq(issueComments.createdByRunId, finished.id))).toHaveLength(0);
    // Both contenders can read the same missing notice; the issue lock fences the insert.
    await Promise.all([
      heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }),
      heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }),
    ]);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    const comments = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, finished.id));
    expect(comments).toHaveLength(1);
    expect(comments[0]).toMatchObject({ authorType: "system", body: finished.error });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId))).toHaveLength(1);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0])
      .toMatchObject({ status: "in_review", conversationState: "waiting", executionRunId: null });
  });

  async function configuration(f: Awaited<ReturnType<typeof seed>>, config: Record<string, unknown>, snapshot: Record<string, unknown> = {}, type = "paperclip_runner", explicitTaskDirectory = false, requestedExecutionWorkspaceMode: HeartbeatExecutionConfigurationInput["policy"]["requestedExecutionWorkspaceMode"] = "shared_workspace", selectedEnvironmentForConfig: HeartbeatExecutionConfigurationInput["environment"]["selectedEnvironmentForConfig"] = null, pinnedSkillTest?: HeartbeatExecutionConfigurationInput["task"]["pinnedSkillTest"], adoptingLiveRunner = false, aiBinding?: HeartbeatExecutionConfigurationInput["config"]["aiBinding"]) {
    const [agent] = await db.update(agents).set({ adapterType: type, adapterConfig: config }).where(eq(agents.id, f.agentId)).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, scopeKind: "issue", status: "running", contextSnapshot: snapshot }).returning();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const appendRunEvent = async () => {};
    const environment = selectedEnvironmentForConfig ?? await environmentService(db).ensureLocalEnvironment();
    return { run, appendRunEvent, prepare: () => prepareHeartbeatExecutionConfiguration(db, {
      run, agent,
      task: { issueId: f.issueId, context: { ...snapshot, issueId: f.issueId }, responsibleUserId: null, pinnedSkillTest, adoptingLiveRunner,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: config, aiBinding },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false, explicitTaskDirectory, requestedExecutionWorkspaceMode },
      environment: { selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment,
        environmentSelectionSnapshot: null, resolvedInstanceSettings, persistedNativeExecutionInput: adoptingLiveRunner
          // Preparation reads only whether the admitted input carries its runtime context.
          ? { schema: "paperclip.native-execution-input.v7", runtimeContext: {} } as unknown as HeartbeatExecutionConfigurationInput["environment"]["persistedNativeExecutionInput"]
          : null },
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db), appendRunEvent, finalizeAiConnectionBusyDeferral: async () => undefined as never },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    }) };
  }

  async function savedSshEnvironment(config: Record<string, unknown>): Promise<Environment> {
    // Selection now certifies persisted content. A local row relabelled only
    // in memory is stale by construction, not an SSH configuration fixture.
    const [environment] = await db.insert(environments).values({ name: `SSH fixture ${randomUUID()}`,
      driver: "ssh", config }).returning();
    return environment as Environment;
  }

  it.each([undefined, true, false])("defaults existing SSH environments to remote authentication and honors the saved choice (saved=%s)", async useHostAuth => {
    const f = await seed(true);
    const environment = await savedSshEnvironment({ ...(useHostAuth !== undefined ? { useHostAuth } : {}), host: "fixture.invalid", username: "fixture", remoteWorkspacePath: "/workspace" });
    const binding = aiConnectionBindingSchema.parse((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.runtimeConfig!.aiConnection);
    const opening = await configuration(f, { provider: "codex" }, {}, "paperclip_runner", false, "shared_workspace", environment, undefined, false, binding);
    if (useHostAuth !== false) {
      // Remote authentication keeps the SSH host's own sign-in and never reaches the agent's AI account.
      const result = await opening.prepare();
      if (!result.prepared) throw new Error("SSH configuration failed");
      expect(result.runtimeConfig.homeMode).toBe("preconfigured");
    } else {
      // Turned off, preparation goes to the agent's AI account. The real runtime refuses it here: the fixture's
      // personal account is not shared with the run's (absent) responsible user.
      await expect(opening.prepare()).rejects.toMatchObject({ message: "This credential is not shared with the responsible user",
        resultJson: { configurationIncomplete: { reason: "ai_connection_unavailable" } } });
    }
  });

  it.each([
    { provider: "opencode", model: "openai/gpt-5" },
    { provider: "acpx", acpxAgent: "copilot", model: "gpt-5.6-luna" },
    { provider: "acpx", acpxAgent: "claude", model: "claude-sonnet-4-6", acpxPermissionMode: "approve-reads" },
  ])("keeps native SSH provider home support during preparation: $provider $acpxAgent", async config => {
    const f = await seed();
    const environment = await savedSshEnvironment({
      host: "fixture.invalid", username: "fixture", remoteWorkspacePath: "/workspace",
    });
    const opening = await configuration(f, config, {}, "paperclip_runner", false, "shared_workspace", environment);
    const result = await opening.prepare();
    if (!result.prepared) throw new Error("SSH preparation failed");
    expect(result.runtimeConfig.homeMode).toBe("isolated");
  });

  it("requires an agent AI account for a new SSH environment when remote authentication is off", async () => {
    const f = await seed();
    const environment = await savedSshEnvironment({ useHostAuth: false });
    const opening = await configuration(f, { provider: "codex" }, {}, "paperclip_runner", false, "shared_workspace", environment);
    await expect(opening.prepare()).rejects.toMatchObject({ resultJson: { configurationIncomplete: { reason: "ssh_ai_connection_required" } } });
  });

});

enableRunFailureReporting();
