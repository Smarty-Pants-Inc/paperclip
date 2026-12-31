import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, expect, it, vi } from "vitest";
import { activityLog, agents, agentTaskSessions, heartbeatRuns, toolApplications, toolConnections } from "@paperclipai/db";
import failedWriter from "./fixtures/pi-routing-failed-writer.fork.json" with { type: "json" };
import { canonicalNativeRuntimeContextDigest } from "../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeToolContractFingerprintForTarget, rebindNativeSessionCheckpoint } from "../services/native-runtime/native-session-resume.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { authorizationsForSelectedSource } from "../services/heartbeat/saved-context-authorization.fork.js";
import { captureClientQueries } from "./helpers/query-plan.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import {
  createRemoteMcpToolFixture,
  createRunFixture,
  createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres,
} from "./helpers/tool-gateway-service-harness.js";

// These cases hold the rule from before conversation-keep-rule.fork.ts and its exact-match comparisons, which its switch gives back.
const keepRuleSwitch = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});
afterAll(() => { if (keepRuleSwitch.before === undefined) delete process.env[keepRuleSwitch.name]; else process.env[keepRuleSwitch.name] = keepRuleSwitch.before; });

// A kept Pi session resumes under an authorization the saved native context needs (the availability notice that was part of its
// connection instructions, or the skill versions it held), built by session preparation and checked byte for byte by the native
// gate. Preparation built it only when the task session row's fingerprint differed from the run's. A run that was live across an
// install and finished under the new controller leaves the row republished in the NEW composition while its checkpoint still holds
// the OLD one: the fingerprints are equal, no authorization was built, the native gate refused the saved context, and the session
// restarted. The authorization is built whenever the run has a saved session, whatever the fingerprint comparison says; the native
// gate still refuses a saved context that is not exactly the authorized composition. The extra reads happen only when the saved
// native context's digest differs from this run's (a run whose saved context equals its own needs no authorization, and costs no
// statement): preparation hands the native layer a function, authorizeSavedContext, that it calls with the two digests.
const OMISSION_REASON = "Instructions were omitted because this connection is not available to this run's managed GitHub identity.";
const STANDING_TEXT = "## Connection instructions\n\nThe following instructions apply to your authorized connections. Use the release checklist.";
const block = (text: string) => ({ text, digest: createHash("sha256").update(text).digest("hex") });
const skillEntry = (versionId: string) => ({ key: "company/c/hiring", runtimeName: "hiring", versionId });

describeToolGatewayEmbeddedPostgres("a run's authorizations stand when the saved row was republished in the new composition (fork)", () => {
  const harness = createToolGatewayDbHarness();
  const agentConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  /** A Pi runner agent on a task, its connection "GitHub beta" (which the run's identity cannot use), and a saved run of the task. */
  async function straddleFixture(savedSkillVersion = "v1", routing?: Record<string, unknown>) {
    const db = harness.db;
    const run = await createRunFixture(db);
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: agentConfig }).where(eq(agents.id, run.agent.id));
    const [agent] = await db.select().from(agents).where(eq(agents.id, run.agent.id));
    const { connection } = await createRemoteMcpToolFixture(db, run.company.id);
    await db.update(toolConnections).set({ name: "GitHub beta" }).where(eq(toolConnections.id, connection.id));
    const [saved] = await db.insert(heartbeatRuns).values({ companyId: run.company.id, agentId: run.agent.id, invocationSource: "on_demand",
      status: "succeeded", contextSnapshot: { issueId: run.issue.id, skillVersions: { "company/c/hiring": savedSkillVersion } } }).returning();
    const omissions = [{ id: connection.id, name: "GitHub beta", reason: OMISSION_REASON }];
    const sessionId = randomUUID();
    const prepare = async (input: { taskSession: Record<string, unknown> | null; standing: string; skillVersion: string; omit: boolean; omissions?: typeof omissions }) => {
      const taskSession = input.taskSession as never;
      const runId = randomUUID();
      const standing = block(input.standing);
      return await prepareHeartbeatSession(db, {
        run: { id: runId, createdAt: new Date() }, agent: agent!,
        task: { context: { issueId: run.issue.id, taskKey: run.issue.id }, issueRef: { id: run.issue.id }, issueContext: null, taskProjectContext: null,
          workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession, taskSessionDecodedParams: ((taskSession as { sessionParamsJson?: unknown } | null)?.sessionParamsJson ?? null) as Record<string, unknown> | null,
          explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
        config: { runtimeConfig: { ...agentConfig, ...(routing && { managedAiRouting: routing }), paperclipConnectionInstructions: standing }, agentIdentity: undefined, issueAssigneeOverrides: null,
          originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined, secretManifest: [],
          runtimeSkillEntries: [skillEntry(input.skillVersion)], routineEnvContext: { env: null },
          ...(input.omit ? { connectionInstructionOmissions: input.omissions ?? omissions } : {}) },
        workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null } as never,
        environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null } as never,
        getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
      } as never);
    };
    /** The row as the NEW controller publishes it: this run's own fingerprint and the saved session's id, last run the saved one. */
    const republishedRow = async (standing: string, skillVersion: string, lastRunId = saved!.id, omissionsOverride?: typeof omissions) => {
      const first = await prepare({ taskSession: null, standing, skillVersion, omit: true, omissions: omissionsOverride });
      return { lastRunId, sessionDisplayId: "provider-thread", goalSourceId: null,
        sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId }, first.configuredModel, first.sessionConfigMetadata) };
    };
    return { db, run, saved: saved!, connection, prepare, republishedRow, omissions, sessionId };
  }

  const companyId = "10000000-0000-4000-8000-000000000001";
  const issueId = "20000000-0000-4000-8000-000000000002";
  const agentId = "30000000-0000-4000-8000-000000000003";
  const previousRunId = "40000000-0000-4000-8000-000000000004";
  const currentRunId = "50000000-0000-4000-8000-000000000005";
  const normalizedSessionId = "60000000-0000-4000-8000-000000000006";

  /** The saved native context (what the OLD controller started the run with) and this run's, for the native gate. */
  function nativePair(saved: { connection: string; skill: string }, current: { connection: string | null; skill: string }) {
    const build = (runId: string) => {
      const value = buildNativeExecutionInput({
        companyId, runId, issue: { id: issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" },
        taskPrompt: "Only the current turn", agentId, workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        normalizedSessionId, provider: "codex",
        completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
          contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
        runtimeContext: nativeRuntimeContextFixture(),
      });
      value.provider = { kind: "pi_rpc", model: "fixture/model" };
      value.session.driverKind = "pi_rpc";
      return value;
    };
    const skill = (versionId: string) => ({ key: "company/c/hiring", runtimeName: "hiring", versionId, bundle: {
      ...nativeRuntimeContextFixture().instructions.bundle, digest: createHash("sha256").update(versionId).digest("hex") } });
    const prior = build(previousRunId), current_ = build(currentRunId);
    prior.runtimeContext.connectionInstructions = block(saved.connection);
    if (current.connection !== null) current_.runtimeContext.connectionInstructions = block(current.connection);
    prior.runtimeContext.skills = [skill(saved.skill)];
    current_.runtimeContext.skills = [skill(current.skill)];
    for (const value of [prior, current_]) value.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(value.runtimeContext);
    const source = {
      id: previousRunId, companyId, agentId, nativeSessionId: normalizedSessionId,
      runnerProfileJson: {
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("local"),
        nativeExecutionInput: prior,
        sessionCheckpoint: {
          backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-123", providerSessionId: "provider-thread-123", cursor: "42",
          identity: { runId: previousRunId, sessionId: normalizedSessionId, companyId, issueId, agentId },
          semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
          terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
          activeTurnId: "old-turn", terminalTurns: [{ turnId: "old-turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: "provider-thread-123" }],
        },
      },
    };
    return { source, current: current_, savedDigest: prior.runtimeContext.aggregateDigest, currentDigest: current_.runtimeContext.aggregateDigest };
  }
  const resumes = (pair: ReturnType<typeof nativePair>, authorization: { allowPiConnectionNotice?: readonly { id: string; name: string; reason: string }[]; allowPiSkillVersionChange?: boolean }) =>
    rebindNativeSessionCheckpoint({ previousRun: pair.source as never, currentExecution: pair.current, ...authorization })?.sessionId ?? null;
  const notice = (name = "GitHub beta") => `## Unavailable connection instructions\n\n- "${name}": ${OMISSION_REASON}`;

  it("a straddle with the notice: the row is in the new composition, the saved native context holds the notice, and the session resumes", async () => {
    const f = await straddleFixture();
    const row = await f.republishedRow(STANDING_TEXT, "v1");

    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: true });

    expect(prepared.resetTaskSession).toBe(false);
    expect(prepared.taskResumeSessionId).toBe(f.sessionId);
    // The saved native context holds the notice block; this run's standing block does not: the digests differ.
    const pair = nativePair({ connection: `${STANDING_TEXT}\n\n${notice()}`, skill: "v1" }, { connection: STANDING_TEXT, skill: "v1" });
    expect(pair.savedDigest).not.toBe(pair.currentDigest);
    const authorized = await prepared.authorizeSavedContext({ saved: pair.savedDigest, current: pair.currentDigest, savedRunId: f.saved.id });
    expect(authorized.connectionNoticeReplayed).toEqual(f.omissions);
    // The native gate, with the authorization preparation built: the saved context is exactly the standing block with the notice.
    expect(resumes(pair, { allowPiConnectionNotice: authorized.connectionNoticeReplayed })).toBe("provider-thread-123");
    expect(resumes(pair, {})).toBeNull();
  });

  it("an unchanged upgrade follows A's checkpoint when failed B wrote the old gateway fingerprint for skill v2", async () => {
    const f = await straddleFixture("v1", { kind: "gateway", protocol: "responses", baseUrl: "http://127.0.0.1:9/v1",
      auth: "bearer", models: [{ id: "gpt-6.1-sol" }] });
    // B resolved v2, failed before native selection and republished A's id with
    // B's metadata. These are the original writer's parameters at b820330e.
    const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id,
      invocationSource: "on_demand", status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v2" } } }).returning();
    await createHeartbeatRunState(f.db).upsertTaskSession({ companyId: f.run.company.id, agentId: f.run.agent.id,
      adapterType: "paperclip_runner", taskKey: f.run.issue.id, sessionDisplayId: "provider-thread-123",
      sessionParamsJson: { ...failedWriter, sessionId: f.sessionId }, lastRunId: failed!.id, lastError: "Preparation stopped" });
    try {
      const [row] = await f.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.lastRunId, failed!.id));
      const c = await f.prepare({ taskSession: row!, standing: STANDING_TEXT, skillVersion: "v2", omit: false });
      expect(c.taskResumeSessionId).toBe(f.sessionId);
      expect(c.skillVersionsReplayed).toEqual([]);
      const pair = nativePair({ connection: STANDING_TEXT, skill: "v1" }, { connection: STANDING_TEXT, skill: "v2" });
      const selected = (savedRunId: string) => c.authorizeSavedContext({ saved: pair.savedDigest, current: pair.currentDigest, savedRunId });
      expect((await selected(failed!.id)).skillVersionsReplayed).toEqual([]);
      const { skillVersionsReplayed } = await selected(f.saved.id);
      expect.soft(skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v1", to: "v2" }]);
      expect(resumes(pair, { allowPiSkillVersionChange: skillVersionsReplayed.length > 0 })).toBe("provider-thread-123");
      expect(resumes(pair, {})).toBeNull();
    } finally {
      await f.db.delete(agentTaskSessions).where(eq(agentTaskSessions.lastRunId, failed!.id));
    }
  });

  it("a straddle with a skill version: the row holds the new version, the saved native context the old one, and the session resumes", async () => {
    const f = await straddleFixture("v1");
    const row = await f.republishedRow(STANDING_TEXT, "v2");

    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v2", omit: false });

    expect(prepared.resetTaskSession).toBe(false);
    expect(prepared.taskResumeSessionId).toBe(f.sessionId);
    const pair = nativePair({ connection: STANDING_TEXT, skill: "v1" }, { connection: STANDING_TEXT, skill: "v2" });
    expect(pair.savedDigest).not.toBe(pair.currentDigest);
    const authorized = await prepared.authorizeSavedContext({ saved: pair.savedDigest, current: pair.currentDigest, savedRunId: f.saved.id });
    expect(authorized.skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v1", to: "v2" }]);
    expect(resumes(pair, { allowPiSkillVersionChange: authorized.skillVersionsReplayed.length > 0 })).toBe("provider-thread-123");
    expect(resumes(pair, {})).toBeNull();
  });

  it("control: a genuine guidance change still refuses, whichever way the row was published", async () => {
    const f = await straddleFixture();
    // Row published in the new composition with the guidance as it is now; the saved native context holds older guidance with the notice.
    const row = await f.republishedRow(STANDING_TEXT, "v1");
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: true });
    const edited = nativePair({ connection: `${STANDING_TEXT} Also use the beta checklist.\n\n${notice()}`, skill: "v1" }, { connection: STANDING_TEXT, skill: "v1" });
    const authorized = await prepared.authorizeSavedContext({ saved: edited.savedDigest, current: edited.currentDigest, savedRunId: f.saved.id });
    expect(authorized.connectionNoticeReplayed).toEqual(f.omissions);
    expect(resumes(edited, { allowPiConnectionNotice: authorized.connectionNoticeReplayed })).toBeNull();
    // A notice for another connection than this run's is not the composition of this run.
    const other = nativePair({ connection: `${STANDING_TEXT}\n\n${notice("GitHub gamma")}`, skill: "v1" }, { connection: STANDING_TEXT, skill: "v1" });
    expect(resumes(other, { allowPiConnectionNotice: authorized.connectionNoticeReplayed })).toBeNull();
    // And a row that really differs from the run (the guidance changed after it was saved) still resets the task session.
    const stale = await f.prepare({ taskSession: row, standing: `${STANDING_TEXT} Also use the gamma checklist.`, skillVersion: "v1", omit: true });
    expect(stale.resetTaskSession).toBe(true);
    expect(stale.connectionNoticeReplayed).toEqual([]);
  });

  it("control: a run with nothing to authorize builds nothing, and a notice of an unverifiable name builds nothing", async () => {
    const f = await straddleFixture();
    const row = await f.republishedRow(STANDING_TEXT, "v1");
    const plain = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: false });
    expect(plain.resetTaskSession).toBe(false);
    const none = await plain.authorizeSavedContext({ saved: "sha256:saved", current: "sha256:current", savedRunId: f.saved.id });
    expect(none).toEqual({ connectionNoticeReplayed: [], skillVersionsReplayed: [] });
    // The named connection was renamed since the save: the id check refuses the legacy name, so nothing is authorized.
    await f.db.update(toolConnections).set({ name: "GitHub renamed" }).where(eq(toolConnections.id, f.omissions[0]!.id));
    const renamed = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: true });
    expect((await renamed.authorizeSavedContext({ saved: "sha256:saved", current: "sha256:current", savedRunId: f.saved.id })).connectionNoticeReplayed).toEqual([]);
  });

  // The session id names a conversation, not a run: a failed run B can follow the run A that the native layer selects as the session's
  // source, and write the row with its own fingerprint and last run. The authorizations are verified against the SELECTED source (A),
  // never the row's last run (B): a connection Y created after A that now carries a name its predecessor X held is not X.
  it("verifies the authorization against the source run the native layer selected, not the row's last run (A, a failed B, then C)", async () => {
    const f = await straddleFixture();
    const { db } = f;
    // X (the connection A's notice named) is renamed away, with the edit logged; Y, created after A, now holds the name alone.
    await db.update(toolConnections).set({ name: "GitHub renamed" }).where(eq(toolConnections.id, f.connection.id));
    await db.insert(activityLog).values({ companyId: f.run.company.id, actorType: "user", actorId: "instruction-owner",
      action: "tool_connection.updated", entityType: "tool_connection", entityId: f.connection.id, details: {} });
    await db.update(toolApplications).set({ name: "Remote MCP X" }).where(eq(toolApplications.companyId, f.run.company.id));
    const { connection: y } = await createRemoteMcpToolFixture(db, f.run.company.id);
    await db.update(toolConnections).set({ name: "GitHub beta" }).where(eq(toolConnections.id, y.id));
    // B failed after Y existed and wrote the row (its fingerprint, its last run); A is the run whose checkpoint the next run selects.
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v1" } } }).returning();
    const omissionsY = [{ id: y.id, name: "GitHub beta", reason: OMISSION_REASON }];
    const row = await f.republishedRow(STANDING_TEXT, "v1", failed!.id, omissionsY);
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: true, omissions: omissionsY });
    const pair = nativePair({ connection: `${STANDING_TEXT}\n\n${notice()}`, skill: "v1" }, { connection: STANDING_TEXT, skill: "v1" });
    const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };

    const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);

    // Y did not exist at A: the name is not verified for A's notice, the saved block is not accepted, and the session starts fresh.
    expect(authorized.connectionNoticeReplayed).toEqual([]);
    expect(resumes(pair, { allowPiConnectionNotice: authorized.connectionNoticeReplayed })).toBeNull();
  });

  // A(v1), a failed B that also resolved v1 and wrote the row, then only v2 of that skill is published and C arrives. The row's last run
  // is B, the selected source A; the row's compatibility gate (the replay candidate) matched, and A recorded the same version as B: A's
  // conversation survives. (If A had recorded another version than B, what is authorized is A's own complete change, proven against A's record: see the next cell.)
  it("keeps A's thread when a failed B recorded the same skill version and only a newer version is published (A v1, failed B v1, C v2)", async () => {
    const f = await straddleFixture("v1");
    const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v1" } } }).returning();
    // The row B wrote carries B's fingerprint (v1); C's own fingerprint is v2, so a candidate replaying v1 is what keeps the row.
    const row = await f.republishedRow(STANDING_TEXT, "v1", failed!.id);
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v2", omit: false });
    expect(prepared.resetTaskSession).toBe(false);
    expect(prepared.skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v1", to: "v2" }]);
    const pair = nativePair({ connection: STANDING_TEXT, skill: "v1" }, { connection: STANDING_TEXT, skill: "v2" });
    const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };

    const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);

    expect(authorized.skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v1", to: "v2" }]);
    expect(resumes(pair, { allowPiSkillVersionChange: authorized.skillVersionsReplayed.length > 0 })).toBe("provider-thread-123");
  });

  // A(v0) completes, a failed B resolved v1 before selection and wrote the row, then only v2 is published and C arrives. The row's compatibility gate
  // (the replay candidate, v1 to v2) matched; the selected source is A, whose complete change to C is v0 to v2. That change is proven against A's own
  // record and authorized in place of the row's: the native gate still accepts the saved context only when the skill versions are all that changed.
  it("keeps A's thread when a failed B recorded another version than A and C is newer (A v0, failed B v1, C v2): A's complete change is authorized", async () => {
    const f = await straddleFixture("v0");
    const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v1" } } }).returning();
    const row = await f.republishedRow(STANDING_TEXT, "v1", failed!.id);
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v2", omit: false });
    expect(prepared.skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v1", to: "v2" }]);
    const pair = nativePair({ connection: STANDING_TEXT, skill: "v0" }, { connection: STANDING_TEXT, skill: "v2" });
    const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };

    const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);

    expect(authorized.skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v0", to: "v2" }]);
    expect(resumes(pair, { allowPiSkillVersionChange: authorized.skillVersionsReplayed.length > 0 })).toBe("provider-thread-123");
  });

  it("control: a selected source that recorded no skill versions proves nothing, so the failed B's replay is not used for it", async () => {
    const f = await straddleFixture("v0");
    await f.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.run.issue.id } }).where(eq(heartbeatRuns.id, f.saved.id));
    const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v1" } } }).returning();
    const row = await f.republishedRow(STANDING_TEXT, "v1", failed!.id);
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v2", omit: false });
    expect(prepared.skillVersionsReplayed).toEqual([{ key: "company/c/hiring", from: "v1", to: "v2" }]);
    const pair = nativePair({ connection: STANDING_TEXT, skill: "v0" }, { connection: STANDING_TEXT, skill: "v2" });
    const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };

    const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);

    expect(authorized.skillVersionsReplayed).toEqual([]);
    expect(resumes(pair, { allowPiSkillVersionChange: authorized.skillVersionsReplayed.length > 0 })).toBeNull();
  });

  it("control: the selected source's change must reach the version this run holds, or nothing is authorized (A v0, failed B v1, C v2, A's record is for another skill)", async () => {
    const f = await straddleFixture("v0");
    await f.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/other": "v0" } } }).where(eq(heartbeatRuns.id, f.saved.id));
    const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v1" } } }).returning();
    const row = await f.republishedRow(STANDING_TEXT, "v1", failed!.id);
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v2", omit: false });
    const pair = nativePair({ connection: STANDING_TEXT, skill: "v0" }, { connection: STANDING_TEXT, skill: "v2" });
    const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };

    const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);

    expect(authorized.skillVersionsReplayed).toEqual([]);
    expect(resumes(pair, { allowPiSkillVersionChange: authorized.skillVersionsReplayed.length > 0 })).toBeNull();
  });

  // The row was written by a failed B under the PREVIOUS composition (the notice inside the standing connection instructions), so its
  // fingerprint differs from C's and a candidate that composes the notice matches it: the row's compatibility gate stands. The selected
  // source A must prove the same omissions: the same connection, by id, existing at A.
  it("revalidates the notice authorization against the selected source when the fingerprint differs (a failed B wrote the row)", async () => {
    const run = async (kind: "same connection" | "a connection created after A") => {
      const f = await straddleFixture();
      let omissions = f.omissions;
      if (kind === "a connection created after A") {
        // X (A's notice connection) is renamed away, logged; Y, created after A but before B, holds the name alone and is this run's omission.
        await f.db.update(toolConnections).set({ name: "GitHub renamed" }).where(eq(toolConnections.id, f.connection.id));
        await f.db.insert(activityLog).values({ companyId: f.run.company.id, actorType: "user", actorId: "instruction-owner",
          action: "tool_connection.updated", entityType: "tool_connection", entityId: f.connection.id, details: {} });
        await f.db.update(toolApplications).set({ name: "Remote MCP X" }).where(eq(toolApplications.companyId, f.run.company.id));
        const { connection: y } = await createRemoteMcpToolFixture(f.db, f.run.company.id);
        await f.db.update(toolConnections).set({ name: "GitHub beta" }).where(eq(toolConnections.id, y.id));
        omissions = [{ id: y.id, name: "GitHub beta", reason: OMISSION_REASON }];
      }
      const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
        status: "failed", contextSnapshot: { issueId: f.run.issue.id, skillVersions: { "company/c/hiring": "v1" } } }).returning();
      // The row as B wrote it: the previous composition (the notice inside the standing text), so C's fingerprint differs from it.
      const row = await f.republishedRow(`${STANDING_TEXT}\n\n${notice()}`, "v1", failed!.id, omissions);
      const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: true, omissions });
      // Preparation's own gate kept the row and built the authorization for B: this is the branch under test.
      expect(prepared.resetTaskSession).toBe(false);
      expect(prepared.connectionNoticeReplayed).toEqual(omissions);
      const pair = nativePair({ connection: `${STANDING_TEXT}\n\n${notice()}`, skill: "v1" }, { connection: STANDING_TEXT, skill: "v1" });
      const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };
      const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);
      return { omissions, authorized, resumed: resumes(pair, { allowPiConnectionNotice: authorized.connectionNoticeReplayed }) };
    };

    const same = await run("same connection");
    // (+) A's verified omission id equals the one preparation built: authorized, and the native gate resumes A.
    expect(same.authorized.connectionNoticeReplayed).toEqual(same.omissions);
    expect(same.resumed).toBe("provider-thread-123");

    const substituted = await run("a connection created after A");
    // (-) The omission built for B is not A's (Y did not exist at A): dropped, and the native gate refuses.
    expect(substituted.authorized.connectionNoticeReplayed).toEqual([]);
    expect(substituted.resumed).toBeNull();
  });

  it("control: the same connection, by id, verified against the selected source after a failed run still resumes", async () => {
    const f = await straddleFixture();
    const [failed] = await f.db.insert(heartbeatRuns).values({ companyId: f.run.company.id, agentId: f.run.agent.id, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.run.issue.id } }).returning();
    const row = await f.republishedRow(STANDING_TEXT, "v1", failed!.id);
    const prepared = await f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v1", omit: true });
    const pair = nativePair({ connection: `${STANDING_TEXT}\n\n${notice()}`, skill: "v1" }, { connection: STANDING_TEXT, skill: "v1" });
    const source = { id: f.saved.id, runnerProfileJson: { nativeExecutionInput: { runtimeContext: { aggregateDigest: pair.savedDigest } } } };

    const authorized = await authorizationsForSelectedSource(prepared, source, pair.currentDigest);

    expect(authorized.connectionNoticeReplayed).toEqual(f.omissions);
    expect(resumes(pair, { allowPiConnectionNotice: authorized.connectionNoticeReplayed })).toBe("provider-thread-123");
    // No source named: nothing is authorized, whatever the row says.
    expect(await prepared.authorizeSavedContext({ saved: pair.savedDigest, current: pair.currentDigest, savedRunId: null }))
      .toEqual({ connectionNoticeReplayed: [], skillVersionsReplayed: [] });
    // No selected source (nothing to resume), or equal digests: nothing to authorize and no statement.
    expect(await authorizationsForSelectedSource(prepared, null, pair.currentDigest)).toEqual({ connectionNoticeReplayed: prepared.connectionNoticeReplayed, skillVersionsReplayed: prepared.skillVersionsReplayed });
  });

  it("control: equal digests make no extra read; a difference reads the notice check (its connection and log statements) and the skill versions once", async () => {
    const f = await straddleFixture("v1");
    const row = await f.republishedRow(STANDING_TEXT, "v2");
    const extra = (queries: Array<{ query: string }>) => ({
      notice: queries.filter(({ query }) => /"tool_connections"|"activity_log"/.test(query)).length,
      // Which messages of the task stay out of the history names the runs' context as well, but it reads comments.
      skills: queries.filter(({ query }) => /^select "context_snapshot" from "heartbeat_runs"/.test(query)).length,
    });
    const prepared = await captureClientQueries(f.db, () => f.prepare({ taskSession: row, standing: STANDING_TEXT, skillVersion: "v2", omit: true }));
    // Preparation itself reads nothing for an authorization: the row's fingerprint equals the run's.
    expect(extra(prepared.queries)).toEqual({ notice: 0, skills: 0 });
    const same = await captureClientQueries(f.db, () => prepared.result.authorizeSavedContext({ saved: "sha256:same", current: "sha256:same", savedRunId: f.saved.id }));
    expect(same.queries).toEqual([]);
    expect(same.result).toEqual({ connectionNoticeReplayed: [], skillVersionsReplayed: [] });
    const differ = await captureClientQueries(f.db, () => prepared.result.authorizeSavedContext({ saved: "sha256:saved", current: "sha256:current", savedRunId: f.saved.id }));
    expect(extra(differ.queries)).toEqual({ notice: 2, skills: 1 });
    expect(differ.result).toEqual({ connectionNoticeReplayed: f.omissions, skillVersionsReplayed: [{ key: "company/c/hiring", from: "v1", to: "v2" }] });
  });
});
