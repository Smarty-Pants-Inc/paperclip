import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "../services/heartbeat/session-preparation.js";
import { getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping skill edit session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

// smarty-dev#25608: one edit to a company skill reset every saved task session that loads it.
describePostgres("company skill edit and a saved task session", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("skill-edit-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-skill-edit-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function seed(adapterConfig: Record<string, unknown>) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Skill edit fixture", issuePrefix: `S${companyId.slice(0, 6)}` });
    const skills = companySkillService(db);
    const skill = await skills.createLocalSkill(companyId, { name: "Hiring models", markdown: "# Hiring models\nVersion one.\n" });
    const other = await skills.createLocalSkill(companyId, { name: "Org rules", markdown: "# Org rules\nUnchanged.\n" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { ...adapterConfig, paperclipSkillSync: { desiredSkills: [skill.key, other.key] } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Daily work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    return { companyId, agentId, issueId, skill, other, skills };
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Awaited<ReturnType<typeof seed>>) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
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
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db), appendRunEvent: vi.fn(), finalizeAiConnectionBusyDeferral: vi.fn() },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const context: Record<string, unknown> = { issueId: f.issueId };
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context, issueRef: { id: f.issueId }, issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: taskSession ?? null, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: configured.runtimeConfig, agentIdentity: configured.agentIdentity, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
        secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries, routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment },
      // No saved agent config revision; the session preparation treats a missing row as none.
      getLatestAgentConfigRevision: (async () => null) as unknown as HeartbeatSessionPreparationInput["getLatestAgentConfigRevision"],
    } as HeartbeatSessionPreparationInput);
    // Settle the run as the run writer does: the task session keeps this run's fingerprint.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session-1" },
      session.configuredModel, session.sessionConfigMetadata);
    if (session.resetTaskSession || !taskSession) {
      await db.delete(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
      await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
        taskKey: f.issueId, sessionParamsJson, sessionDisplayId: "pi-session-1", lastRunId: run!.id });
    } else {
      await db.update(agentTaskSessions).set({ sessionParamsJson, lastRunId: run!.id }).where(eq(agentTaskSessions.id, taskSession.id));
    }
    return { run: run!, configured, session, context };
  }

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  it("keeps the saved Pi session when only an assigned skill's version changed, and delivers the new files", async () => {
    const f = await seed(piConfig);
    await prepareRun(f);
    // Control: nothing changed, so the saved session is kept.
    const unchanged = await prepareRun(f);
    expect(unchanged.session.sessionResetReason).toBeNull();

    // The Setup account's edit: SKILL.md gets new bytes, so the skill gets a new version.
    await f.skills.updateFile(f.companyId, f.skill.id, "SKILL.md", "# Hiring models\nVersion two.\n");
    const edited = await prepareRun(f);
    expect(edited.session.sessionResetReason).toBeNull();
    expect(edited.session.resetTaskSession).toBe(false);
    expect(edited.session.taskSessionForRun).not.toBeNull();
    const before = unchanged.configured.runtimeSkillEntries.find(entry => entry.key === f.skill.key)!;
    const delivered = edited.configured.runtimeSkillEntries.find(entry => entry.key === f.skill.key)!;
    expect(delivered.versionId).not.toBe(before.versionId);
    expect(await readFile(path.join(delivered.source, "SKILL.md"), "utf8")).toContain("Version two.");
    // The one changed skill is handed to runtime selection, which records it once the checkpoint resumes.
    expect(edited.session.skillVersionsReplayed).toEqual([{ key: f.skill.key, from: before.versionId, to: delivered.versionId }]);
  }, 60_000);
});
