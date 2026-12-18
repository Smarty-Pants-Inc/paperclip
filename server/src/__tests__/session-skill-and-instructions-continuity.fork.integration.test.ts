// Fork integration test (real embedded Postgres, the real configuration and session preparation; the provider is never
// started). A saved Pi task session survives a new version of a selected skill, and it survives an edit of the agent's
// instructions. Both together must keep it too: the session reads the new skill lease and the new instructions at its next
// turn. Anything else that differs (a skill added, an adapter setting changed) still resets it.
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, principalPermissionGrants, toolConnections } from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { agentInstructionRevisionService } from "../services/agent-instruction-revisions.js";
import { connectionInstructionsWithUnavailableNotice, type ConnectionInstructionOmission } from "../services/connection-instructions.js";
import { rebindNativeSessionCheckpoint, nativeToolContractFingerprintForTarget } from "../services/native-runtime/native-session-resume.js";
import { matchesRemoteWarmExecution, piPackPredecessorMatches } from "../services/native-runtime/native-session-executor.js";
import { readAgentInstructionsUpdateNotice, resumeAuthorizationsFor, connectionGuidanceUpdateNotice } from "../services/heartbeat/runtime-selection.js";
import { readFileSync } from "node:fs";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { canonicalNativeRuntimeContextDigest } from "../vendor/paperclip-runner/index.js";
import { createRemoteMcpToolFixture } from "./helpers/tool-gateway-service-harness.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  buildEffectiveRunSessionConfigMetadata,
  sessionConfigMetadataOwingNotice,
  resolveTaskSessionConfigFreshness,
  type EffectiveRunSessionConfigMetadata,
} from "../services/heartbeat/workspaces.js";
import { EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION } from "../services/effective-run-config-fingerprints.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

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
    if (home) await rm(home, { recursive: true, force: true });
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
  async function prepareRun(f: Fixture, opts: { standing?: { text: string; digest: string } | null; omissions?: readonly ConnectionInstructionOmission[]; context?: Record<string, unknown>; save?: "delivered" | "failed" | "failed-before-the-debt-was-kept" } = {}) {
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
    const context: Record<string, unknown> = { issueId: f.issueId, ...opts.context };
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
        secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries, routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "instance_default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment },
      getLatestAgentConfigRevision: async () => null,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    // Settle the run as the run writer does: the task session keeps this run's fingerprint.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    // How the run's save is written: a run that delivered, a run that failed before its turn was dispatched (it records what it was to deliver
    // as owed), and the same failure as the earlier build wrote it (the current fingerprints and nothing owed).
    const saved = opts.save === "failed" ? sessionConfigMetadataOwingNotice(session.sessionConfigMetadata) : session.sessionConfigMetadata;
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      session.configuredModel, saved);
    if (session.resetTaskSession || !taskSession) {
      await db.delete(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
      await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
        taskKey: f.issueId, sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: run!.id });
    } else {
      await db.update(agentTaskSessions).set({ sessionParamsJson, lastRunId: run!.id }).where(eq(agentTaskSessions.id, taskSession.id));
    }
    return { run: run!, configured, session };
  }

  const bumpSkill = (f: Fixture) => f.skills.updateFile(f.companyId, f.skill.id, "SKILL.md", `# Hiring models\nVersion ${randomUUID()}.\n`);

  it("controls: a skill version bump alone keeps the session, and so does an instructions edit alone", async () => {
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

  it("a Compact now turn with nothing changed leaves nothing owed", async () => {
    const f = await seed();
    await prepareRun(f);
    await prepareRun(f);
    await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    const next = await prepareRun(f);
    expect(next.session.resetTaskSession).toBe(false);
    expect(next.session.instructionsReplayed).toBe(false);
    expect(next.session.skillVersionsReplayed).toEqual([]);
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
  }, 90_000);

  it("a skill added or an adapter setting changed, with the bump and the edit, still resets", async () => {
    const added = await seed();
    await prepareRun(added);
    await prepareRun(added);
    await bumpSkill(added);
    await editInstructions(added);
    const [agentA] = await db.select().from(agents).where(eq(agents.id, added.agentId));
    await db.update(agents).set({ adapterConfig: { ...agentA!.adapterConfig,
      paperclipSkillSync: { desiredSkills: [added.skill.key, added.other.key, added.extra.key] } } }).where(eq(agents.id, added.agentId));
    const withAddedSkill = await prepareRun(added);
    expect(withAddedSkill.session.resetTaskSession).toBe(true);
    expect(withAddedSkill.session.sessionResetReason).toContain("runtime skills");
    expect(withAddedSkill.session.skillVersionsReplayed).toEqual([]);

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
  }, 120_000);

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

  it("control: the moved notice alone keeps the session and tells the notice", async () => {
    const { f, omissions } = await legacyNoticeFixture();
    const next = await prepareRun(f, { standing: standingBlock, omissions });
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.connectionNoticeReplayed).toHaveLength(1);
    expect(next.session.instructionsReplayed).toBe(false);
  }, 90_000);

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
  }, 90_000);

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
  }, 90_000);

  it("controls: the moved notice with an instructions edit and a skill added, or an adapter setting changed, still resets", async () => {
    const added = await legacyNoticeFixture();
    await editInstructions(added.f);
    const [agentA] = await db.select().from(agents).where(eq(agents.id, added.f.agentId));
    await db.update(agents).set({ adapterConfig: { ...agentA!.adapterConfig,
      paperclipSkillSync: { desiredSkills: [added.f.skill.key, added.f.other.key, added.f.extra.key] } } }).where(eq(agents.id, added.f.agentId));
    const withSkill = await prepareRun(added.f, { standing: standingBlock, omissions: added.omissions });
    expect(withSkill.session.resetTaskSession).toBe(true);
    expect(withSkill.session.connectionNoticeReplayed).toEqual([]);
    expect(withSkill.session.instructionsReplayed).toBe(false);

    const changed = await legacyNoticeFixture();
    await editInstructions(changed.f);
    const [agentB] = await db.select().from(agents).where(eq(agents.id, changed.f.agentId));
    await db.update(agents).set({ adapterConfig: { ...agentB!.adapterConfig, env: { SESSION_CONTINUITY_PROBE: { type: "plain", value: "1" } } } })
      .where(eq(agents.id, changed.f.agentId));
    const withConfig = await prepareRun(changed.f, { standing: standingBlock, omissions: changed.omissions });
    expect(withConfig.session.resetTaskSession).toBe(true);
    expect(withConfig.session.connectionNoticeReplayed).toEqual([]);

  }, 120_000);

  it("an unverified notice is no authority: the saved block's difference is then only a guidance change, which the turn is told", async () => {
    // The notice names a connection that is not the one the saved row's notice meant (the id does not match). The moved-notice
    // authorization is never built; the standing guidance differs from the saved block, which is a carried change of its own, and the turn
    // is told the current guidance in full.
    const unverified = await legacyNoticeFixture();
    await editInstructions(unverified.f);
    const stranger = [{ ...unverified.omissions[0]!, id: randomUUID() }];
    const next = await prepareRun(unverified.f, { standing: standingBlock, omissions: stranger });
    expect(next.session.connectionNoticeReplayed).toEqual([]);
    expect(next.session.connectionGuidanceReplayed).toBe(true);
    expect(next.session.instructionsReplayed).toBe(true);
    expect([...next.session.sessionConfigFreshness.keptChangedCategories].sort()).toEqual(["connectionInstructions", "instructions"]);
  }, 120_000);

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
  type Authority = { allowPiConnectionNotice?: readonly ConnectionInstructionOmission[]; allowPiSkillVersionChange?: boolean; allowPiInstructionChange?: boolean };
  const resumes = (pair: ReturnType<typeof nativePair>, authority: Authority) =>
    rebindNativeSessionCheckpoint({ previousRun: pair.source as never, currentExecution: pair.current, ...authority })?.sessionId ?? null;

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
  });

  // A remote warm Pi conversation whose owner is gone is recovered by inspecting its predecessor: the same matcher must accept what the
  // checkpoint selection kept, or the person's turn stops at warm_recovery_refused. Live process reuse stays digest-exact.
  it("the warm recovery's predecessor match accepts what the selection kept, under the selection's own authority only", async () => {
    const { omissions, legacy } = await legacyNoticeFixture();
    const previousOf = (pair: ReturnType<typeof nativePair>) =>
      (pair.source.runnerProfileJson as { nativeExecutionInput: Parameters<typeof matchesRemoteWarmExecution>[0] }).nativeExecutionInput;
    const warm = (pair: ReturnType<typeof nativePair>, notice: typeof omissions | undefined, instructions: boolean | undefined) =>
      matchesRemoteWarmExecution(previousOf(pair), pair.current, undefined, notice, instructions);
    const edit = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    expect(warm(edit, undefined, true)).toBe(true);
    expect(warm(edit, undefined, undefined)).toBe(false);
    const skillEdit = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(warm(skillEdit, undefined, true)).toBe(true);
    expect(warm(skillEdit, undefined, undefined)).toBe(false);
    const noticeEdit = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    expect(warm(noticeEdit, omissions, true)).toBe(true);
    expect(warm(noticeEdit, omissions, undefined)).toBe(false);
    expect(warm(noticeEdit, undefined, true)).toBe(false);
    const all = nativePair({ connection: legacy, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(warm(all, omissions, true)).toBe(true);
    // Another change with the edit still refuses, authority or not.
    const otherText = { text: "## Connection instructions\n\nUse something else.", digest: createHash("sha256").update("x").digest("hex") };
    const differs = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: otherText, skill: "v1", instructions: "two" });
    expect(warm(differs, undefined, true)).toBe(false);
    // The same predecessor explains a Pi model change (the provider pack match) only under the same authority.
    const modelPair = nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v1", instructions: "two" });
    modelPair.current.provider = { kind: "pi_rpc", model: "fixture/other-model" } as typeof modelPair.current.provider;
    const predecessor = previousOf(modelPair);
    expect(piPackPredecessorMatches(predecessor, modelPair.current, predecessor.binding.runId, undefined, undefined, true)).toBe(true);
    expect(piPackPredecessorMatches(predecessor, modelPair.current, predecessor.binding.runId, undefined, undefined, undefined)).toBe(false);
  });
  // ---- the standing connection guidance is its own carried category ----

  const guidanceBlock = (text: string) => ({ text, digest: createHash("sha256").update(text).digest("hex") });
  const G1 = guidanceBlock("## Connection instructions\n\nUse the release checklist.");
  /** A connection became available to the agent: its guidance joins the standing block. */
  const G2 = guidanceBlock("## Connection instructions\n\nUse the release checklist.\n\n### Gamma\nUse the gamma checklist.");
  /** The guidance of a held connection was edited. */
  const G3 = guidanceBlock("## Connection instructions\n\nUse the new release checklist.");

  async function guidanceFixture(saved = G1) {
    const f = await seed();
    await prepareRun(f, { standing: saved });
    return f;
  }

  it("a connection newly available to the agent keeps the conversation: only the guidance category changed", async () => {
    const f = await guidanceFixture();
    const next = await prepareRun(f, { standing: G2 });
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.session.sessionConfigFreshness.keptChangedCategories).toEqual(["connectionInstructions"]);
    expect(next.session.connectionGuidanceReplayed).toBe(true);
    expect(next.session.instructionsReplayed).toBe(false);
  }, 90_000);

  it("an edit of a held connection's guidance keeps it, and so does the guidance together with an instructions edit or a skill version", async () => {
    const edited = await guidanceFixture();
    const guidanceOnly = await prepareRun(edited, { standing: G3 });
    expect(guidanceOnly.session.resetTaskSession, String(guidanceOnly.session.sessionResetReason)).toBe(false);
    expect(guidanceOnly.session.connectionGuidanceReplayed).toBe(true);

    const withInstructions = await guidanceFixture();
    await editInstructions(withInstructions);
    const both = await prepareRun(withInstructions, { standing: G2 });
    expect(both.session.resetTaskSession, String(both.session.sessionResetReason)).toBe(false);
    expect([...both.session.sessionConfigFreshness.keptChangedCategories].sort()).toEqual(["connectionInstructions", "instructions"]);
    expect(both.session.connectionGuidanceReplayed).toBe(true);
    expect(both.session.instructionsReplayed).toBe(true);

    const withSkill = await guidanceFixture();
    await bumpSkill(withSkill);
    const skillAndGuidance = await prepareRun(withSkill, { standing: G2 });
    expect(skillAndGuidance.session.resetTaskSession, String(skillAndGuidance.session.sessionResetReason)).toBe(false);
    expect(skillAndGuidance.session.connectionGuidanceReplayed).toBe(true);
    expect(skillAndGuidance.session.skillVersionsReplayed).toHaveLength(1);
  }, 120_000);

  it("controls: the guidance changed together with an adapter setting, or a skill added, still resets", async () => {
    const config = await guidanceFixture();
    const [agent] = await db.select().from(agents).where(eq(agents.id, config.agentId));
    await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, env: { GUIDANCE_PROBE: { type: "plain", value: "1" } } } }).where(eq(agents.id, config.agentId));
    const withConfig = await prepareRun(config, { standing: G2 });
    expect(withConfig.session.resetTaskSession).toBe(true);
    expect(withConfig.session.connectionGuidanceReplayed).toBe(false);

    const added = await guidanceFixture();
    const [agentB] = await db.select().from(agents).where(eq(agents.id, added.agentId));
    await db.update(agents).set({ adapterConfig: { ...agentB!.adapterConfig,
      paperclipSkillSync: { desiredSkills: [added.skill.key, added.other.key, added.extra.key] } } }).where(eq(agents.id, added.agentId));
    const withSkill = await prepareRun(added, { standing: G2 });
    expect(withSkill.session.resetTaskSession).toBe(true);
    expect(withSkill.session.connectionGuidanceReplayed).toBe(false);
  }, 120_000);

  it("a row saved before the category existed is kept at the deploy when nothing changed", async () => {
    const f = await guidanceFixture();
    // The row as the previous release stored it: the guidance sat inside the adapter config category, and there was no guidance category.
    const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const params = row!.sessionParamsJson as Record<string, unknown>;
    const stored = params.__paperclipConfigCategoryFingerprints as Record<string, string> | undefined;
    expect(stored).toBeTruthy();
    const unchanged = await prepareRun(f, { standing: G1 });
    expect(unchanged.session.resetTaskSession, String(unchanged.session.sessionResetReason)).toBe(false);
    const legacyFingerprints = { ...(unchanged.session.sessionConfigMetadata as { legacyCategoryFingerprints?: Record<string, string> }).legacyCategoryFingerprints
      ?? unchanged.session.sessionConfigMetadata.categoryFingerprints };
    delete (legacyFingerprints as Record<string, unknown>).connectionInstructions;
    await db.update(agentTaskSessions).set({ sessionParamsJson: { ...params, __paperclipConfigCategoryFingerprints: legacyFingerprints } })
      .where(eq(agentTaskSessions.id, row!.id));
    const atDeploy = await prepareRun(f, { standing: G1 });
    expect(atDeploy.session.resetTaskSession, String(atDeploy.session.sessionResetReason)).toBe(false);
    expect(atDeploy.session.connectionGuidanceReplayed).toBe(false);
    // The first change after the deploy, on a row the previous release saved, still resets once; the run that follows saves the new shape.
    await db.update(agentTaskSessions).set({ sessionParamsJson: { ...params, __paperclipConfigCategoryFingerprints: legacyFingerprints } })
      .where(eq(agentTaskSessions.id, row!.id));
    const changed = await prepareRun(f, { standing: G2 });
    expect(changed.session.resetTaskSession).toBe(true);
    // An edit of the instructions alone, on a row the previous release saved, is carried as it was: the guidance did not change, so the
    // row's old adapter config fingerprint (guidance inside) still equals this run's earlier-shape one.
    // The reset above replaced the row; save the previous release's shape again, for the guidance this run holds.
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    await db.insert(agentTaskSessions).values({ ...row!, id: randomUUID(), sessionParamsJson: { ...params, __paperclipConfigCategoryFingerprints: legacyFingerprints } });
    await editInstructions(f);
    const edited = await prepareRun(f, { standing: G1 });
    expect(edited.session.resetTaskSession, String(edited.session.sessionResetReason)).toBe(false);
    expect(edited.session.sessionConfigFreshness.keptChangedCategories, JSON.stringify(edited.session.sessionConfigFreshness.changedCategories)).toEqual(["instructions"]);
    expect(edited.session.connectionGuidanceReplayed).toBe(false);
  }, 120_000);

  it("the native gate accepts a guidance difference only with the selection's authorization, alone or with the other rules", async () => {
    const pair = (savedSkill: string, currentSkill: string, savedInstr: string, currentInstr: string) =>
      nativePair({ connection: G1, skill: savedSkill, instructions: savedInstr }, { connection: G2, skill: currentSkill, instructions: currentInstr });
    const guidance = (value: Authority & { allowPiConnectionGuidanceChange?: boolean }) => value as Authority;
    const alone = pair("v1", "v1", "one", "one");
    expect(resumes(alone, guidance({ allowPiConnectionGuidanceChange: true }))).toBe("provider-thread-123");
    expect(resumes(alone, {})).toBeNull();
    const withInstructions = pair("v1", "v1", "one", "two");
    expect(resumes(withInstructions, guidance({ allowPiConnectionGuidanceChange: true, allowPiInstructionChange: true }))).toBe("provider-thread-123");
    expect(resumes(withInstructions, guidance({ allowPiConnectionGuidanceChange: true }))).toBeNull();
    expect(resumes(withInstructions, { allowPiInstructionChange: true })).toBeNull();
    const withSkill = pair("v1", "v2", "one", "one");
    expect(resumes(withSkill, guidance({ allowPiConnectionGuidanceChange: true, allowPiSkillVersionChange: true }))).toBe("provider-thread-123");
    expect(resumes(withSkill, guidance({ allowPiConnectionGuidanceChange: true }))).toBeNull();
    // Another part of the runtime context differing (the tool set) is still refused, authority or not.
    const toolSet = pair("v1", "v1", "one", "one");
    (toolSet.current.runtimeContext.mcp as { digest: string }).digest = "d".repeat(64);
    toolSet.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(toolSet.current.runtimeContext);
    expect(resumes(toolSet, guidance({ allowPiConnectionGuidanceChange: true }))).toBeNull();
    // The warm recovery's predecessor match takes the same authorization.
    const previous = (alone.source.runnerProfileJson as { nativeExecutionInput: Parameters<typeof matchesRemoteWarmExecution>[0] }).nativeExecutionInput;
    const warm = matchesRemoteWarmExecution as unknown as (a: unknown, b: unknown, c?: unknown, d?: unknown, e?: unknown, f?: unknown) => boolean;
    expect(warm(previous, alone.current, undefined, undefined, undefined, true)).toBe(true);
    expect(warm(previous, alone.current, undefined, undefined, undefined, undefined)).toBe(false);
  });

  it("the kept turn is told the current guidance, that instructions it no longer names are withdrawn, and that this removes no access", async () => {
    const notice = connectionGuidanceUpdateNotice(G2)!;
    expect(notice).toContain("Connection instructions changed");
    expect(notice).toContain("Use the gamma checklist.");
    // Superseded instructions are withdrawn, and an account that replaced another is named as a replacement, not left to be guessed.
    expect(notice).toMatch(/instructions[^.]*withdrawn/i);
    expect(notice).toMatch(/stop following/i);
    expect(notice).toMatch(/replaced/);
    expect(notice).toMatch(/dedicated account/);
    // It is about instructions, never about access the agent still has: with two guided connections, turning one's instructions off keeps
    // its tools, and the notice (built from the other's guidance) must not say the connection or its account is withdrawn.
    expect(notice).not.toMatch(/connection or account[^.]*withdrawn/i);
    expect(notice).not.toMatch(/do not use it/i);
    expect(notice).toMatch(/does not (itself )?(remove|change) (your )?(access|tools)/i);
    expect(connectionGuidanceUpdateNotice(null)).toBeNull();
  });

  // Evidence for the cases the change must not widen: access that was revoked or narrowed, an account that replaced another, a principal
  // that must not see another's guidance, and a guidance block that disappears. A guidance difference bypasses continuity only: it never
  // grants a tool, and the notice is built from this run's own standing block alone.
  const SECRET = "Use the PRIVATE-LEDGER connection for quarterly numbers.";
  const FULL = guidanceBlock(`${G1.text}\n\n### Ledger\n${SECRET}`);
  const SHARED_ACCOUNT = guidanceBlock("## Connection instructions\n\n### GitHub\nUse the shared GitHub account.");
  const DEDICATED_ACCOUNT = guidanceBlock("## Connection instructions\n\n### GitHub\nUse the dedicated GitHub account for this agent.");

  it("a revoked or narrowed connection keeps the conversation, and the notice names only what is left", async () => {
    const f = await guidanceFixture(FULL);
    const next = await prepareRun(f, { standing: G1 }); // the Ledger connection is no longer available to this agent
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.connectionGuidanceReplayed).toBe(true);
    const notice = connectionGuidanceUpdateNotice(G1)!;
    expect(notice).toContain("Use the release checklist.");
    expect(notice).not.toContain("PRIVATE-LEDGER");
    expect(notice).toMatch(/withdrawn/i);
  }, 90_000);

  it("an account that replaced another keeps the conversation and the notice carries only the replacement", async () => {
    const f = await guidanceFixture(SHARED_ACCOUNT);
    const next = await prepareRun(f, { standing: DEDICATED_ACCOUNT });
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.connectionGuidanceReplayed).toBe(true);
    const notice = connectionGuidanceUpdateNotice(DEDICATED_ACCOUNT)!;
    expect(notice).toContain("dedicated GitHub account");
    expect(notice).not.toContain("shared GitHub account");
  }, 90_000);

  it("a guidance difference never grants a tool: the gate refuses a changed tool set, a skill, a connection text or a prompt with the guidance authority", async () => {
    const authority = { allowPiConnectionGuidanceChange: true } as Authority;
    const toolSet = nativePair({ connection: FULL, skill: "v1", instructions: "one" }, { connection: G1, skill: "v1", instructions: "one" });
    expect(resumes(toolSet, authority)).toBe("provider-thread-123"); // the guidance alone is carried
    (toolSet.current.runtimeContext.mcp as { digest: string }).digest = "d".repeat(64);
    toolSet.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(toolSet.current.runtimeContext);
    expect(resumes(toolSet, authority)).toBeNull();
    const skills = nativePair({ connection: FULL, skill: "v1", instructions: "one" }, { connection: G1, skill: "v2", instructions: "one" });
    expect(resumes(skills, authority)).toBeNull(); // a skill version needs its own authority
    const instructions = nativePair({ connection: FULL, skill: "v1", instructions: "one" }, { connection: G1, skill: "v1", instructions: "two" });
    expect(resumes(instructions, authority)).toBeNull(); // so does an instructions edit
  });

  it("the last guidance block disappearing is not carried: no notice is built, so no authorization, and the session starts fresh", async () => {
    expect(connectionGuidanceUpdateNotice(null)).toBeNull();
    expect(connectionGuidanceUpdateNotice({ text: "   " })).toBeNull();
    const pair = nativePair({ connection: G1, skill: "v1", instructions: "one" }, { connection: G1, skill: "v1", instructions: "one" });
    delete (pair.current.runtimeContext as { connectionInstructions?: unknown }).connectionInstructions;
    pair.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(pair.current.runtimeContext);
    // The selection builds no authorization without a notice, so the gate is asked without it.
    expect(resumes(pair, {})).toBeNull();
  });

  it("a row saved before the category existed, whose notice cannot be verified, resets rather than being carried", async () => {
    const { f, legacy } = await legacyNoticeFixture().then(({ f, legacy }) => ({ f, legacy }));
    expect(legacy.text).toContain("Unavailable connection instructions");
    const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const params = row!.sessionParamsJson as Record<string, unknown>;
    const stored = { ...(params.__paperclipConfigCategoryFingerprints as Record<string, string>) };
    delete stored.connectionInstructions;
    await db.update(agentTaskSessions).set({ sessionParamsJson: { ...params, __paperclipConfigCategoryFingerprints: stored } }).where(eq(agentTaskSessions.id, row!.id));
    const stranger = [{ id: randomUUID(), name: "GitHub beta", reason: OMISSION_REASON }];
    const next = await prepareRun(f, { standing: standingBlock, omissions: stranger });
    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.connectionNoticeReplayed).toEqual([]);
    expect(next.session.connectionGuidanceReplayed).toBe(false);
  }, 90_000);

  it("the whole-session fingerprint is byte-identical to the previous release's, so a deploy or a rollback keeps every saved conversation", async () => {
    // The values were computed with the build before this change, for the same inputs.
    const input = { adapterType: "paperclip_runner",
      effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", paperclipConnectionInstructions: { text: "## Connection instructions\n\nUse the release checklist.", digest: "d1" } } as Record<string, unknown>,
      agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] };
    const without = { ...input, effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" } };
    expect((await buildEffectiveRunSessionConfigMetadata(input)).fingerprint)
      .toBe("v1:sha256:abf59c68b3ceb4a99fee4e310a65e866c65e35a86f54d522c91591c7f056bdc5");
    expect((await buildEffectiveRunSessionConfigMetadata(without)).fingerprint)
      .toBe("v1:sha256:5c00e1e33755a58bb2b98e7d53d8011ead232ef327093051f53c3126497b6a23");
  });

  it("principal isolation: a guidance change on one agent's session is not carried to another's", async () => {
    const changed = await guidanceFixture();
    const untouched = await guidanceFixture();
    const a = await prepareRun(changed, { standing: G2 });
    const b = await prepareRun(untouched, { standing: G1 });
    expect(a.session.connectionGuidanceReplayed).toBe(true);
    expect(b.session.connectionGuidanceReplayed).toBe(false);
    expect(b.session.sessionConfigFreshness.keptChangedCategories).toEqual([]);
  }, 120_000);

  it("a Compact now turn leaves a guidance change owed: the next task turn is still told, and the one after is not", async () => {
    const f = await guidanceFixture();
    const compaction = await prepareRun(f, { standing: G2, context: { contextCompactionRequestId: randomUUID() } });
    expect(compaction.session.resetTaskSession, String(compaction.session.sessionResetReason)).toBe(false);
    expect(compaction.session.connectionGuidanceReplayed).toBe(true);
    // The turn is to tell the conversation: a failed run keeps it owed (noticeCarried), and a compaction run owes it (noticeOwed).
    expect(compaction.session.sessionConfigMetadata.noticeCarried).toEqual(["connectionInstructions"]);
    expect(compaction.session.sessionConfigMetadata.noticeOwed).toEqual(["connectionInstructions"]);
    const next = await prepareRun(f, { standing: G2 });
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.connectionGuidanceReplayed).toBe(true);
    expect(next.session.sessionConfigMetadata.noticeOwed).toBeUndefined();
    const after = await prepareRun(f, { standing: G2 });
    expect(after.session.resetTaskSession).toBe(false);
    expect(after.session.connectionGuidanceReplayed).toBe(false);
  }, 90_000);

  it("guidance G1 to G2, Compact now, and back to G1 before the next turn: the conversation is still told", async () => {
    const f = await guidanceFixture();
    const compaction = await prepareRun(f, { standing: G2, context: { contextCompactionRequestId: randomUUID() } });
    expect(compaction.session.resetTaskSession, String(compaction.session.sessionResetReason)).toBe(false);
    const back = await prepareRun(f, { standing: G1 });
    expect(back.session.resetTaskSession, String(back.session.sessionResetReason)).toBe(false);
    expect(back.session.connectionGuidanceReplayed).toBe(true);
  }, 90_000);

  it("a complete row saved before the guidance category carries an instructions edit through Compact now, and the next turn is told", async () => {
    const f = await seed();
    await prepareRun(f);
    const saved = await prepareRun(f);
    // The row as the previous release saved it: every category but the eleventh (the guidance had no hash of its own, it was inside the
    // adapter config's).
    const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const params = row!.sessionParamsJson as Record<string, unknown>;
    const stored = { ...(params.__paperclipConfigCategoryFingerprints as Record<string, string>) };
    delete stored.connectionInstructions;
    const legacyAdapterConfig = saved.session.sessionConfigMetadata.legacyCategoryFingerprints?.adapterConfig;
    if (legacyAdapterConfig) stored.adapterConfig = legacyAdapterConfig;
    await db.update(agentTaskSessions).set({ sessionParamsJson: { ...params, __paperclipConfigCategoryFingerprints: stored } }).where(eq(agentTaskSessions.id, row!.id));
    await editInstructions(f);
    const compaction = await prepareRun(f, { context: { contextCompactionRequestId: randomUUID() } });
    expect(compaction.session.resetTaskSession, String(compaction.session.sessionResetReason)).toBe(false);
    expect(compaction.session.instructionsReplayed).toBe(true);
    const next = await prepareRun(f);
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.instructionsReplayed).toBe(true);
  }, 90_000);

  it("a run that failed before its turn between the saved run and this one: the guidance debt it kept lets this run resume the saved thread and tell it; without the debt the gate refuses", async () => {
    const thread = "provider-thread-123";
    const guidanceEdit = nativePair({ connection: G1, skill: "v1", instructions: "one" }, { connection: G2, skill: "v1", instructions: "one" });
    for (const [save, kept] of [["failed", true], ["failed-before-the-debt-was-kept", false]] as const) {
      const f = await guidanceFixture();
      const failed = await prepareRun(f, { standing: G2, save });
      expect(failed.session.resetTaskSession, String(failed.session.sessionResetReason)).toBe(false);
      expect(failed.session.connectionGuidanceReplayed).toBe(true);
      const next = await prepareRun(f, { standing: G2 });
      expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
      expect(next.session.connectionGuidanceReplayed).toBe(kept);
      const authority = { allowPiConnectionGuidanceChange: next.session.connectionGuidanceReplayed } as Authority;
      expect(resumes(guidanceEdit, authority)).toBe(kept ? thread : null);
    }
  }, 120_000);

  it("a release prompt change together with a guidance edit is refused where it was refused before, in the gate and the warm recovery", async () => {
    const authority = { allowPiConnectionGuidanceChange: true } as Authority;
    const withNewPrompt = (pair: ReturnType<typeof nativePair>) => {
      const text = `${pair.current.runtimeContext.prompt.text}\nAn instruction this release added.`;
      pair.current.runtimeContext.prompt = { revision: "paperclip-execution.v9", text, digest: createHash("sha256").update(text).digest("hex") };
      pair.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(pair.current.runtimeContext);
      return pair;
    };
    const warm = matchesRemoteWarmExecution as unknown as (a: unknown, b: unknown, c?: unknown, d?: unknown, e?: unknown, f?: unknown) => boolean;
    const savedOf = (pair: ReturnType<typeof nativePair>) =>
      (pair.source.runnerProfileJson as { nativeExecutionInput: Parameters<typeof matchesRemoteWarmExecution>[0] }).nativeExecutionInput;
    // Controls: a release prompt change alone, and a guidance edit alone, are each accepted as before.
    const promptOnly = withNewPrompt(nativePair({ connection: G1, skill: "v1", instructions: "one" }, { connection: G1, skill: "v1", instructions: "one" }));
    expect(resumes(promptOnly, {})).toBe("provider-thread-123");
    const guidanceOnly = nativePair({ connection: G1, skill: "v1", instructions: "one" }, { connection: G2, skill: "v1", instructions: "one" });
    expect(resumes(guidanceOnly, authority)).toBe("provider-thread-123");
    // Both together: the prompt exception is strict and alone, so the substituted context must not satisfy it.
    const both = withNewPrompt(nativePair({ connection: G1, skill: "v1", instructions: "one" }, { connection: G2, skill: "v1", instructions: "one" }));
    expect(resumes(both, authority)).toBeNull();
    expect(resumes(both, {})).toBeNull();
    expect(warm(savedOf(both), both.current, undefined, undefined, undefined, true)).toBe(false);
    expect(warm(savedOf(promptOnly), promptOnly.current, undefined, undefined, undefined, undefined)).toBe(true);
  });
});

// The selection's authorizations must reach the executor, or the warm recovery refuses what the selection kept. They travel in one
// object built by one function, which the heartbeat hands to the runtime execution; the handoff field is required there, so the compiler
// names the next one that is dropped.
describe("the selection's resume authorizations reach the runtime handoff (fork)", () => {
  const omissions = [{ id: randomUUID(), name: "GitHub beta", reason: "not available" }];
  it("carries every authorization the selection set, and nothing it did not", () => {
    expect(resumeAuthorizationsFor({ allowPiConnectionNotice: omissions, allowPiInstructionChange: true })).toEqual({
      allowPiConnectionNotice: omissions, allowPiInstructionChange: true });
    expect(resumeAuthorizationsFor({ allowPiInstructionChange: true })).toEqual({ allowPiConnectionNotice: undefined, allowPiInstructionChange: true });
    expect(resumeAuthorizationsFor({})).toEqual({ allowPiConnectionNotice: undefined, allowPiInstructionChange: undefined,
      allowPiConnectionGuidanceChange: undefined });
    expect(resumeAuthorizationsFor({ allowPiConnectionGuidanceChange: true })).toMatchObject({ allowPiConnectionGuidanceChange: true });
  });

  it("is the one place the heartbeat takes them from: no field of the selection is copied by hand", () => {
    const heartbeat = readFileSync(new URL("../services/heartbeat.ts", import.meta.url), "utf8");
    expect(heartbeat).toContain("...resumeAuthorizationsFor(runtimeSelection)");
    expect(heartbeat).not.toMatch(/allowPi\w+:\s*runtimeSelection\./);
  });
});

// The freshness decision itself, over category fingerprints: every compatibility candidate is compared with the saved
// session, not only the skill replay (a connection notice, an earlier hashing and a retained bundle path are candidates too).
describe("the freshness decision compares every compatibility candidate with the saved session (fork)", () => {
  const CATEGORIES = ["adapter", "adapterConfig", "agentRuntimeConfig", "instructions", "issueOverrides", "workspaceConfig",
    "environment", "envBindings", "secrets", "runtimeSkills"] as const;
  type Category = typeof CATEGORIES[number];
  const metadata = (fingerprint: string, differing: Partial<Record<Category, string>> = {}): EffectiveRunSessionConfigMetadata => ({
    version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION, fingerprint, categories: [...CATEGORIES],
    categoryFingerprints: Object.fromEntries(CATEGORIES.map(category => [category, differing[category] ?? `same-${category}`])),
  } as unknown as EffectiveRunSessionConfigMetadata);
  const saved = metadata("saved");
  const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: "pi-session-1" }, null, saved);
  const decide = (current: EffectiveRunSessionConfigMetadata, candidates: EffectiveRunSessionConfigMetadata[], pi = true) =>
    resolveTaskSessionConfigFreshness({
      hasTaskSession: true, configuredModel: null, taskSessionParams: params, configMetadata: current, compatibleConfigMetadata: candidates,
      compatibleChangedCategories: pi ? ["instructions"] : undefined, candidateConfigMetadata: candidates,
    });

  it("keeps when a candidate differs from the saved session in the instructions alone, and only then", () => {
    const current = metadata("now", { instructions: "edited", adapterConfig: "equivalent-but-hashed-differently" });
    const decision = decide(current, [metadata("other", { instructions: "edited" })]);
    expect(decision.reset).toBe(false);
    expect(decision.keptChangedCategories).toEqual(["instructions"]);
    expect(decision.keptCandidateIndex).toBe(0);
    // The same decision never keeps for a candidate outside the allowed category, or one of another fingerprint version (the negative half of
    // the cell above: each is caught by loosening the candidate check).
    const refused = metadata("now", { instructions: "edited", adapterConfig: "changed" });
    expect(decide(refused, [metadata("c1", { instructions: "edited", adapterConfig: "changed" })]).reset).toBe(true);
    expect(decide(refused, [metadata("c2", { instructions: "edited", runtimeSkills: "added" })]).reset).toBe(true);
    expect(decide(refused, [metadata("c3", { adapterConfig: "x" })]).reset).toBe(true);
    expect(decide(refused, [metadata("c3b", { instructions: "edited", secrets: "other" })]).reset).toBe(true);
    const refusedAgain = metadata("now", { instructions: "edited", adapterConfig: "changed" });
    const other = { ...metadata("c5", { instructions: "edited" }), version: EFFECTIVE_RUN_CONFIG_FINGERPRINT_VERSION + 1 } as unknown as EffectiveRunSessionConfigMetadata;
    expect(decide(refusedAgain, [other]).reset).toBe(true);
  });
});
