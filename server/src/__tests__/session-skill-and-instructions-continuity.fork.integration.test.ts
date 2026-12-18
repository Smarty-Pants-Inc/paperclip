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
import { aiConnectionService } from "../services/ai-connections.js";
import { agents, agentTaskSessions, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, principalPermissionGrants, toolConnections } from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { agentInstructionRevisionService } from "../services/agent-instruction-revisions.js";
import { connectionInstructionsWithUnavailableNotice, type ConnectionInstructionOmission } from "../services/connection-instructions.js";
import { rebindNativeSessionCheckpoint, nativeToolContractFingerprintForTarget } from "../services/native-runtime/native-session-resume.js";
import { matchesRemoteWarmExecution, piPackPredecessorMatches } from "../services/native-runtime/native-session-executor.js";
import { readAgentInstructionsUpdateNotice } from "../services/heartbeat/runtime-selection.js";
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
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  sessionConfigMetadataOwingNotice,
} from "../services/heartbeat/workspaces.js";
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
  const managedRuntimes: Array<{ cleanup: () => Promise<void> }> = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("skill-and-instructions-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-skill-and-instructions-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    for (const runtime of managedRuntimes) await runtime.cleanup();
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
  async function prepareRun(f: Fixture, opts: { standing?: { text: string; digest: string } | null; omissions?: readonly ConnectionInstructionOmission[]; context?: Record<string, unknown>; ai?: { person: string; shared: { connectionId: string; grantId: string }; earlierTokenIdentity?: boolean }; save?: "delivered" | "failed" | "failed-before-the-debt-was-kept" } = {}) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    let acquired: Awaited<ReturnType<typeof import("../services/ai-connection-runtime.js").prepareManagedAiRuntime>> | undefined;
    const binding = opts.ai ? { mode: "shared" as const, provider: "openrouter" as const, method: "api_key" as const, ...opts.ai.shared } : undefined;
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: opts.ai?.person ?? null, adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: binding },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace" },
      environment: { selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment,
        environmentSelectionSnapshot: null, resolvedInstanceSettings, persistedNativeExecutionInput: null },
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db),
        appendRunEvent: async (runRow: { companyId: string; id: string; agentId: string }, event: object) => {
          await appendHeartbeatRunEvent(db, { companyId: runRow.companyId, runId: runRow.id, agentId: runRow.agentId, ...event } as never);
        },
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no shared AI connection is bound in this fixture"); } },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: (runtime: typeof acquired) => { acquired = runtime; managedRuntimes.push(runtime!); }, onIdentityRedactorPrepared: () => {},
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
      config: { runtimeConfig: (() => {
          const base = opts.standing === undefined ? configured.runtimeConfig : { ...configured.runtimeConfig, paperclipConnectionInstructions: opts.standing };
          if (!opts.ai?.earlierTokenIdentity) return base;
          // A row saved by the earlier release: the managed account's session identity was not part of the saved settings.
          const { sessionIdentity: _dropped, ...managed } = base.managedAiConnection as Record<string, unknown>;
          return { ...base, managedAiConnection: managed };
        })(),
        ...(opts.omissions ? { connectionInstructionOmissions: opts.omissions } : {}), agentIdentity: configured.agentIdentity, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: acquired, aiBinding: binding, requestedAiBinding: binding,
        secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries, routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "instance_default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    // Settle the run, then save it as the run writer does: the task session keeps this run's fingerprint.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    // How the run's save is written: a run that delivered, a run that failed before its turn was dispatched (it records what it was to deliver
    // as owed), and the same failure as the earlier build wrote it (the current fingerprints and nothing owed).
    const identified = acquired ? { ...session.sessionConfigMetadata,
      aiCredentialIdentity: opts.ai?.earlierTokenIdentity ? acquired.identity : acquired.sessionIdentity } : session.sessionConfigMetadata;
    const saved = opts.save === "failed" ? sessionConfigMetadataOwingNotice(identified) : identified;
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      session.configuredModel, saved);
    // The row is written by the run writer's own upsert (run-state), as the completion and failure paths write it.
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
      sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: run!.id, lastError: null });
    return { run: run!, configured, session };
  }

  const bumpSkill = (f: Fixture) => f.skills.updateFile(f.companyId, f.skill.id, "SKILL.md", `# Hiring models\nVersion ${randomUUID()}.\n`);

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

  // ---- a managed account's thread, through the real preparation, the real managed runtime and the real eligibility rule ----

  /** The company's shared account connection (an organization key), and two people who may use it. */
  async function withAccount(f: Fixture, people: string[]) {
    for (const person of people) {
      await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: person, status: "active", membershipRole: "member" });
    }
    return aiConnectionService(db).save(f.companyId, people[0]!, { provider: "openrouter", method: "api_key", ownership: "shared", name: "Company key",
      apiKey: "fixture-shared", agentIds: [], allAgents: true, routing: { kind: "openrouter", protocol: "chat", auth: "bearer", models: [] } }, "fixture-shared");
  }

  it("a managed account's thread: the same person keeps the same thread across the edit; another person starts over, edit or not", async () => {
    const f = await seed();
    const shared = await withAccount(f, ["alice", "bob"]);
    await prepareRun(f, { ai: { person: "alice", shared } });
    const savedByAlice = await prepareRun(f, { ai: { person: "alice", shared } });
    expect(savedByAlice.session.resetTaskSession, String(savedByAlice.session.sessionResetReason)).toBe(false);
    await editInstructions(f);
    const alice = await prepareRun(f, { ai: { person: "alice", shared } });
    expect(alice.session.resetTaskSession, String(alice.session.sessionResetReason)).toBe(false);
    expect(alice.session.instructionsReplayed).toBe(true);
    expect(alice.session.taskSessionCredentialCompatible).toBe(true);
    expect(alice.session.taskResumeSessionId).toBe(f.sessionId);
    // The shared account's identity names the person it was written for: another person's thread is never theirs here, whatever the edit.
    const bob = await prepareRun(f, { ai: { person: "bob", shared } });
    expect(bob.session.taskSessionCredentialCompatible).toBe(false);
    expect(bob.session.taskResumeSessionId).toBeNull();
    expect(bob.session.resetTaskSession).toBe(true);
    expect(bob.session.instructionsReplayed).toBe(false);
    // Another account (another credential and grant) for the same person is another identity too.
    const another = await aiConnectionService(db).save(f.companyId, "alice", { provider: "openrouter", method: "api_key", ownership: "shared", name: "Another key",
      apiKey: "fixture-another", agentIds: [], allAgents: true, routing: { kind: "openrouter", protocol: "chat", auth: "bearer", models: [] } }, "fixture-another");
    const elsewhere = await prepareRun(f, { ai: { person: "alice", shared: another } });
    expect(elsewhere.session.taskSessionCredentialCompatible).toBe(false);
    expect(elsewhere.session.taskResumeSessionId).toBeNull();
    expect(elsewhere.session.instructionsReplayed).toBe(false);
  }, 180_000);

  it("a row saved under the earlier token identity, for the same person: the edit keeps the same thread", async () => {
    const f = await seed();
    const shared = await withAccount(f, ["alice"]);
    await prepareRun(f, { ai: { person: "alice", shared, earlierTokenIdentity: true } });
    await editInstructions(f);
    const next = await prepareRun(f, { ai: { person: "alice", shared } });
    expect(next.session.resetTaskSession, String(next.session.sessionResetReason)).toBe(false);
    expect(next.session.instructionsReplayed).toBe(true);
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
  }, 180_000);

  it("the edit never carries another change with it on a managed account: a changed adapter setting still starts over", async () => {
    const f = await seed();
    const shared = await withAccount(f, ["alice"]);
    await prepareRun(f, { ai: { person: "alice", shared } });
    await prepareRun(f, { ai: { person: "alice", shared } });
    await editInstructions(f);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    await db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, extraArgs: ["--another-flag"] } }).where(eq(agents.id, f.agentId));
    const next = await prepareRun(f, { ai: { person: "alice", shared } });
    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.instructionsReplayed).toBe(false);
  }, 180_000);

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
    // The negative half: a skill added or an adapter setting changed, with the bump and the edit, still resets
    {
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
    // The negative half: controls: the moved notice with an instructions edit and a skill added
    {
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

      // The notice names a connection that is not the one the saved row's notice meant (the id does not match): not kept, edit or not.
      const unverified = await legacyNoticeFixture();
      await editInstructions(unverified.f);
      const stranger = [{ ...unverified.omissions[0]!, id: randomUUID() }];
      const withStranger = await prepareRun(unverified.f, { standing: standingBlock, omissions: stranger });
      expect(withStranger.session.resetTaskSession).toBe(true);
      expect(withStranger.session.connectionNoticeReplayed).toEqual([]);
    }
  }, 240_000);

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
    // Under both authorities, a skill bump with an edit still refuses beside a changed tool set, a release prompt change, or a skill whose
    // version is unchanged but whose bytes differ: the substituted context must equal the current one exactly (digest equality).
    const authority = { allowPiSkillVersionChange: true, allowPiInstructionChange: true };
    const bumpAndEdit = () => nativePair({ connection: standingBlock, skill: "v1", instructions: "one" }, { connection: standingBlock, skill: "v2", instructions: "two" });
    expect(resumes(bumpAndEdit(), authority)).toBe("provider-thread-123");
    const toolSet = bumpAndEdit();
    (toolSet.current.runtimeContext.mcp as { digest: string }).digest = "d".repeat(64);
    toolSet.current.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(toolSet.current.runtimeContext);
    expect(resumes(toolSet, authority)).toBeNull();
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
});
