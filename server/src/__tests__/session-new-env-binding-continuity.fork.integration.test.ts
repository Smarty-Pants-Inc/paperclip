// Fork integration test (real embedded Postgres, the real configuration and session preparation; the provider is never
// started). A saved Pi task session keeps its conversation when a plain environment variable is added to the agent's
// adapterConfig.env. Changing an existing variable, or removing one, still resets it, and an unchanged configuration
// keeps it.
import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping new environment variable session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("a saved Pi task session and a newly added plain environment variable (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("new-env-binding-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-new-env-binding-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Environment variable fixture", issuePrefix: `E${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { ...piConfig, env: { EXISTING_FLAG: "1" } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Daily work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const bundle = await agentInstructionsService(db).materializeManagedBundle(agent!, { "AGENTS.md": "# Instructions\nVersion one.\n" },
      { entryFile: "AGENTS.md", replaceExisting: true });
    await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, ...piConfig, env: { EXISTING_FLAG: "1" } } })
      .where(eq(agents.id, agentId));
    // A real native session id: the kept session is resumed only when the id names a native session.
    return { companyId, agentId, issueId, sessionId: randomUUID() };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function setAgentEnv(f: Fixture, env: Record<string, string>) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, env } }).where(eq(agents.id, f.agentId));
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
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
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context: { issueId: f.issueId }, issueRef: { id: f.issueId }, issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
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
    // Settle the run, then save it as the run writer does: the task session keeps this run's fingerprint.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      session.configuredModel, session.sessionConfigMetadata);
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
      sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: run!.id, lastError: null });
    return { run: run!, configured, session };
  }

  it("adding a new plain environment variable keeps the saved session", async () => {
    const f = await seed();
    await prepareRun(f);
    await setAgentEnv(f, { EXISTING_FLAG: "1", NEW_FLAG: "1" });

    const next = await prepareRun(f);

    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.sessionResetReason).toBeNull();
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
  }, 90_000);

  it("changing an existing plain environment variable still resets the session", async () => {
    const f = await seed();
    await prepareRun(f);
    await setAgentEnv(f, { EXISTING_FLAG: "2" });

    const changed = await prepareRun(f);

    expect(changed.session.resetTaskSession, String(changed.session.sessionResetReason)).toBe(true);
    expect(changed.session.sessionResetReason).toContain("adapter config");
    expect(changed.session.taskResumeSessionId).toBeNull();
  }, 90_000);

  it("no environment change keeps the saved session", async () => {
    const f = await seed();
    await prepareRun(f);

    const unchanged = await prepareRun(f);

    expect(unchanged.session.resetTaskSession).toBe(false);
    expect(unchanged.session.sessionResetReason).toBeNull();
    expect(unchanged.session.taskResumeSessionId).toBe(f.sessionId);
  }, 90_000);
});
