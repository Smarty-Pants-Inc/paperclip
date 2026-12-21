import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, toolApplications, toolConnectionInstalls, type agentTaskSessions, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agentInstructionsService } from "../agent-instructions.js";
import { prepareConnectionInstructionDelivery } from "../connection-instructions.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { prepareHeartbeatSession } from "./session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams } from "./workspaces.js";
import { toolAccessService } from "../tool-access.js";
import { createRemoteMcpToolFixture, createTestToolGatewayService } from "../../__tests__/helpers/tool-gateway-service-harness.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput, type HeartbeatRuntimeSelectionResult } from "./runtime-selection.js";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { removeNativeHarnessBackup } from "../native-runtime/native-harness-backup-cleanup.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";

// Fork (pi_rpc): the real connection service, configuration, session preparation, runtime selection and native workspace sync
// (no mocked context or workspace sync). A kept conversation survives only a PROSE edit of the same connection's guidance under
// the same grant. A new default grant, an unverified saved checkpoint, or a removed connection starts a new thread as before.
// A prose change also tells the kept turn what changed.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("runtime selection keeps a saved Pi conversation only across a prose-only connection guidance edit", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-selection-guidance-"));
    process.env.PAPERCLIP_HOME = home;
    database = await startEmbeddedPostgresTestDatabase("paperclip-runtime-selection-guidance");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
    if (home) await rm(home, { recursive: true, force: true });
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  const guidanceOne = "Use the release checklist and confirm the ledger.";
  const guidanceTwo = "Use the release checklist, confirm the ledger, and note the new returns policy.";

  async function seed() {
    const [company] = await db.insert(companies).values({ name: "Runtime selection guidance", issuePrefix: "SEL" }).returning();
    const companyId = company!.id, agentId = randomUUID(), issueId = randomUUID();
    const piConfig = { provider: "pi_rpc", model: "example/model" };
    await db.insert(agents).values({ id: agentId, companyId, name: "Selecting agent", status: "running",
      adapterType: "paperclip_runner", adapterConfig: piConfig });
    await db.insert(issues).values({ id: issueId, companyId, title: "Complete this task", description: "Preserve the requested work", assigneeAgentId: agentId });
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const service = toolAccessService(db);
    await service.updateConnection(connection.id, { agentInstructions: { enabled: true, text: guidanceOne } });
    await service.finishGalleryAppConnection(companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
    });
    const [seededAgent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const bundle = await agentInstructionsService(db).materializeManagedBundle(seededAgent!, { "AGENTS.md": "# Instructions\nVersion one.\n" },
      { entryFile: "AGENTS.md", replaceExisting: true });
    await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, ...piConfig } }).where(eq(agents.id, agentId));
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { companyId, agentId, issueId, agent: agent!, issue: issue!, connection, service, gateway: createTestToolGatewayService(db) };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function newRun(f: Fixture, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId }, ...values }).returning();
    return run!;
  }

  async function prepareAndSelect(f: Fixture, run: typeof heartbeatRuns.$inferSelect, taskSession: typeof agentTaskSessions.$inferSelect | null) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const standing = await f.gateway.resolveConnectionInstructionsForRun({ companyId: f.companyId, agentId: f.agentId, runId: run.id });
    const context: Record<string, unknown> = { issueId: f.issueId, taskKey: f.issueId, paperclipTaskMarkdown: "Complete this task" };
    const config = { provider: "pi_rpc", model: "example/model" };
    const runtimeConfig = await prepareConnectionInstructionDelivery({ resolve: async () => standing, context, config, native: true });
    const prepared = await prepareHeartbeatSession(db, {
      run: { id: run.id, createdAt: run.createdAt }, agent: agent!,
      task: { context, issueRef: { id: f.issueId }, issueContext: null, taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null, secretManifest: [],
        runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
    } as never);
    const now = new Date();
    const input: HeartbeatRuntimeSelectionInput = {
      run, agent: agent!,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true, runtimeConfig: {}, adapterConfig: agent!.adapterConfig,
        agent: agent!, issue: f.issue, target: null, workspaceId: null }),
      task: { issueRef: f.issue, issueContext: null, context, executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null,
        paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: prepared.taskResumeSessionId,
        connectionGuidanceReplayed: prepared.connectionGuidanceReplayed, isFailedChatRunRetry: false, getFreshSessionHandoff: vi.fn(async () => "Earlier context") },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: "/tmp/paperclip-runtime-selection", repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId: f.companyId, environmentId: null, executionWorkspaceId: null, issueId: f.issueId,
          heartbeatRunId: run.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now,
          expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now } } },
      config: { runtimeConfig, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
        issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: { addComment: vi.fn() }, runtimeEnv: {}, onAdapterEvent: vi.fn(async () => {}),
      onNativeLifecycleSelected: vi.fn(), onProviderResourceDisposition: vi.fn(), onNativeOwnershipHeld: vi.fn(), stopControllerLease: vi.fn(),
    };
    const selected = await selectHeartbeatRuntime(db, input);
    return { prepared, selected, context, input, standing, runtimeConfig, sessionTask: taskSession };
  }
  type Turn = Awaited<ReturnType<typeof prepareAndSelect>>;

  /** A settled saved Pi conversation under the current guidance and grant, with the task-session pointer the run writer saves. */
  async function savedConversation(f: Fixture, overrideSavedGuidance?: (snapshot: { text: string; digest: string } | null) => { text: string; digest: string } | null) {
    const run = await newRun(f);
    const first = await prepareAndSelect(f, run, null);
    if (!first.selected.selected || !first.selected.nativeExecution) throw new Error("Expected the first native Pi selection");
    const sessionId = randomUUID();
    const priorProfile = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.runnerProfileJson;
    const priorInput = { ...first.selected.nativeExecution, session: { ...first.selected.nativeExecution.session, normalizedSessionId: sessionId } };
    if (overrideSavedGuidance) {
      const snapshot = priorInput.runtimeContext.connectionInstructions ?? null;
      const replaced = overrideSavedGuidance(snapshot);
      priorInput.runtimeContext = { ...priorInput.runtimeContext, ...(replaced ? { connectionInstructions: replaced } : {}) };
      if (!replaced) delete (priorInput.runtimeContext as { connectionInstructions?: unknown }).connectionInstructions;
      priorInput.runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(priorInput.runtimeContext);
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", nativeIssueId: f.issueId, nativeSessionId: sessionId,
      runnerProfileJson: { ...(priorProfile as object ?? {}), nativeExecutionInput: priorInput, sessionCheckpoint: {
        backendKind: "runner", driverKind: "pi_rpc", sessionId: `thread-${sessionId}`, providerSessionId: `thread-${sessionId}`,
        identity: { ...priorInput.binding, sessionId } } } }).where(eq(heartbeatRuns.id, run.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId }, first.prepared.configuredModel,
      first.prepared.sessionConfigMetadata)!;
    await createHeartbeatRunState(db).upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: f.issueId, sessionParamsJson, sessionDisplayId: sessionId, lastRunId: run.id, lastError: null });
    const sessionTask = await createHeartbeatRunState(db).getTaskSession(f.companyId, f.agentId, "paperclip_runner", f.issueId);
    return { sessionId, run, sessionTask: sessionTask!, first };
  }

  async function nextTurn(f: Fixture, sessionTask: typeof agentTaskSessions.$inferSelect, runValues: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const run = await newRun(f, runValues);
    return { run, ...await prepareAndSelect(f, run, sessionTask) };
  }
  const noticeOf = (turn: Turn) => turn.context.paperclipWake as { agentInstructionsUpdate?: string } | undefined;

  it("keeps the saved session for a prose-only edit of the same connection and grant, and tells the turn what changed", async () => {
    const f = await seed();
    const saved = await savedConversation(f);
    await f.service.updateConnection(f.connection.id, { agentInstructions: { enabled: true, text: guidanceTwo } });
    const turn = await nextTurn(f, saved.sessionTask);
    expect(turn.prepared.resetTaskSession).toBe(false);
    expect(turn.prepared.taskResumeSessionId).toBe(saved.sessionId);
    expect(turn.prepared.connectionGuidanceReplayed).toBe(true);
    if (!turn.selected.selected || !turn.selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(turn.selected.allowPiConnectionGuidanceChange).toBe(true);
    expect(turn.selected.nativeExecution.session.normalizedSessionId).toBe(saved.sessionId);
    expect(turn.selected.nativeExecution.runtimeContext.connectionInstructions?.text).toContain(guidanceTwo);
    expect(noticeOf(turn)?.agentInstructionsUpdate).toContain("Connection instructions changed");
    expect(noticeOf(turn)?.agentInstructionsUpdate).toContain(guidanceTwo);
    expect(noticeOf(turn)?.agentInstructionsUpdate).toContain("withdrawn");
    expect(renderPaperclipWakePrompt(turn.context.paperclipWake)).toContain(guidanceTwo);
  });

  it("never authorizes a prose guidance change when the run explicitly asks to resume another source", async () => {
    const f = await seed();
    const saved = await savedConversation(f);
    await f.service.updateConnection(f.connection.id, { agentInstructions: { enabled: true, text: guidanceTwo } });
    const other = randomUUID();
    const turn = await nextTurn(f, saved.sessionTask, { nativeSessionId: other });
    expect(turn.prepared.resetTaskSession).toBe(false);
    expect(turn.prepared.connectionGuidanceReplayed).toBe(true);
    if (!turn.selected.selected || !turn.selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(turn.selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(turn.selected.nativeExecution.session.normalizedSessionId).not.toBe(other);
    expect(turn.selected.nativeExecution.session.normalizedSessionId).not.toBe(saved.sessionId);
    expect(noticeOf(turn)?.agentInstructionsUpdate).toBeUndefined();
  });

  it("starts a new thread when a new default grant replaces the grant on the same guided connection", async () => {
    const f = await seed();
    const saved = await savedConversation(f);
    await f.service.addConnectionInstallation(f.connection.id, { isDefault: true });
    const turn = await nextTurn(f, saved.sessionTask);
    expect(turn.prepared.resetTaskSession).toBe(true);
    expect(turn.prepared.taskResumeSessionId).toBeNull();
    expect(turn.prepared.connectionGuidanceReplayed).toBe(false);
    if (!turn.selected.selected || !turn.selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(turn.selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(turn.selected.nativeExecution.session.normalizedSessionId).not.toBe(saved.sessionId);
    expect(noticeOf(turn)?.agentInstructionsUpdate).toBeUndefined();
  });

  it("starts a new thread when the saved checkpoint's grant cannot be verified", async () => {
    const f = await seed();
    const saved = await savedConversation(f, snapshot => {
      if (!snapshot) return null;
      const text = snapshot.text.replace(/"grantId":"[^"]*"/, '"grantId":""');
      return { text, digest: createHash("sha256").update(text).digest("hex") };
    });
    await f.service.updateConnection(f.connection.id, { agentInstructions: { enabled: true, text: guidanceTwo } });
    const turn = await nextTurn(f, saved.sessionTask);
    expect(turn.prepared.resetTaskSession).toBe(true);
    expect(turn.prepared.connectionGuidanceReplayed).toBe(false);
    if (!turn.selected.selected || !turn.selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(turn.selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(turn.selected.nativeExecution.session.normalizedSessionId).not.toBe(saved.sessionId);
  });

  it("starts a new thread when the guided connection is removed", async () => {
    const f = await seed();
    const saved = await savedConversation(f);
    await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, f.connection.id));
    const turn = await nextTurn(f, saved.sessionTask);
    expect(turn.prepared.resetTaskSession).toBe(true);
    expect(turn.prepared.taskResumeSessionId).toBeNull();
    if (!turn.selected.selected || !turn.selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(turn.selected.nativeExecution.session.normalizedSessionId).not.toBe(saved.sessionId);
  });

  it("changes nothing when guidance changes on another connection the agent does not use", async () => {
    const f = await seed();
    const saved = await savedConversation(f);
    await db.update(toolApplications).set({ name: "First ledger" }).where(eq(toolApplications.id, f.connection.applicationId));
    const other = await createRemoteMcpToolFixture(db, f.companyId);
    await f.service.updateConnection(other.connection.id, { agentInstructions: { enabled: true, text: "Use another ledger." } });
    const turn = await nextTurn(f, saved.sessionTask);
    expect(turn.prepared.resetTaskSession).toBe(false);
    expect(turn.prepared.connectionGuidanceReplayed).toBe(false);
    if (!turn.selected.selected || !turn.selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(turn.selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(turn.selected.nativeExecution.session.normalizedSessionId).toBe(saved.sessionId);
    expect(noticeOf(turn)?.agentInstructionsUpdate).toBeUndefined();
  });

  it("builds no guidance authorization when preparation did not keep the session across the edit", async () => {
    const f = await seed();
    const saved = await savedConversation(f);
    await f.service.updateConnection(f.connection.id, { agentInstructions: { enabled: true, text: guidanceTwo } });
    const run = await newRun(f);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const context: Record<string, unknown> = { issueId: f.issueId, taskKey: f.issueId, paperclipTaskMarkdown: "Complete this task" };
    const standing = await f.gateway.resolveConnectionInstructionsForRun({ companyId: f.companyId, agentId: f.agentId, runId: run.id });
    const runtimeConfig = await prepareConnectionInstructionDelivery({ resolve: async () => standing, context,
      config: { provider: "pi_rpc", model: "example/model" }, native: true });
    // Same real context and workspace sync; preparation is told the session was not kept (connectionGuidanceReplayed false).
    const selected: HeartbeatRuntimeSelectionResult = await selectHeartbeatRuntime(db, {
      run, agent: agent!,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true, runtimeConfig: {}, adapterConfig: agent!.adapterConfig,
        agent: agent!, issue: f.issue, target: null, workspaceId: null }),
      task: { issueRef: f.issue, issueContext: null, context, executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null,
        paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: saved.sessionId,
        connectionGuidanceReplayed: false, isFailedChatRunRetry: false, getFreshSessionHandoff: vi.fn(async () => "Earlier context") },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: "/tmp/paperclip-runtime-selection", repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId: f.companyId, environmentId: null, executionWorkspaceId: null, issueId: f.issueId,
          heartbeatRunId: run.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: new Date(), lastUsedAt: new Date(),
          expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: new Date(), updatedAt: new Date() } } },
      config: { runtimeConfig, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
        issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: { addComment: vi.fn() }, runtimeEnv: {}, onAdapterEvent: vi.fn(async () => {}),
      onNativeLifecycleSelected: vi.fn(), onProviderResourceDisposition: vi.fn(), onNativeOwnershipHeld: vi.fn(), stopControllerLease: vi.fn(),
    });
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected a selected Pi execution");
    expect(selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(saved.sessionId);
    expect(noticeOf({ context } as Turn)?.agentInstructionsUpdate).toBeUndefined();
  });
});
