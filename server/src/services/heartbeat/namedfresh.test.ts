// BUGS-05: real PG + preparation/selection/notice road. No service mocks.
// Provider output/checkpoints are the controlled provider boundary; no provider credentials or server.
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { logger } from "../../middleware/logger.js";
import { agentTaskSessions, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { selectHeartbeatRuntime as selectRuntimeWithoutWaiting, type HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";
import { describeFreshSessionSelection, persistFreshSessionSelection } from "./session-continuity.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "./session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { issueService } from "../issues.js";
import { attachPaperclipSessionMetadataToSessionParams } from "./workspaces.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { removeRuntimeAssetTree } from "../native-runtime/runtime-asset-retention.js";
import { PaperclipControlPlanePort } from "../native-runtime/paperclip-control-plane-port.js";
import { executePaperclipNativeSession } from "../native-runtime/native-session-executor.js";
import { createNativeSessionBackend, executeNativeSession, type NativeExecutionInput, type PersistedNativeSession,
  type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import type { CodexAppServerTransport, CodexRpcNotification, CodexServerRequestHandler } from "@paperclipai/paperclip-runner";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) throw new Error(`Named fresh cells require embedded PostgreSQL: ${support.reason}`);
describe("NAMED fresh selection (BUGS-05)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let root: string;
  const priorHome = process.env.PAPERCLIP_HOME;
  const diagnosticsSettled = new Set<string>();
  let debug: ReturnType<typeof vi.spyOn>;
  // Observe actual completion, never replace diagnostic work. Most notice cells
  // intentionally let the diagnostic land before starting their provider boundary.
  async function selectHeartbeatRuntime(db: Db, input: HeartbeatRuntimeSelectionInput) {
    diagnosticsSettled.delete(input.run.id);
    const result = await selectRuntimeWithoutWaiting(db, input);
    if (result.selected) await vi.waitFor(() => expect(diagnosticsSettled.has(input.run.id)).toBe(true), { timeout: 10_000, interval: 5 });
    return result;
  }
  beforeAll(async () => {
    debug = vi.spyOn(logger, "debug");
    debug.mockImplementation(((fields: { runId?: string }, message: string) => {
      if (message === "Fresh-session diagnostic settled" && fields.runId) diagnosticsSettled.add(fields.runId);
    }) as typeof logger.debug);
    root = await mkdtemp(join(tmpdir(), "namedfresh-"));
    process.env.PAPERCLIP_HOME = join(root, "home");
    await mkdir(join(root, "instructions"));
    await writeFile(join(root, "instructions", "AGENTS.md"), "Preserve the existing conversation.\n");
    database = await startEmbeddedPostgresTestDatabase("namedfresh");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, 60_000);
  beforeEach(async () => { await db.execute(sql`truncate table companies restart identity cascade`); });
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
    if (root) await removeRuntimeAssetTree(root);
    debug?.mockRestore();
    if (priorHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = priorHome;
  });
  const read = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const notices = (issueId: string) => db.select().from(issueComments).where(eq(issueComments.issueId, issueId));

  async function fixture() {
    const [company] = await db.insert(companies).values({ name: "Named fresh", issuePrefix: "NF" }).returning();
    const config = { provider: "pi_rpc", model: "fixture/model", sessionContinuity: "continuous", instructionsFilePath: join(root, "instructions", "AGENTS.md"), homeMode: "isolated" };
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Conversation agent", status: "running", adapterType: "paperclip_runner", adapterConfig: config }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Continue the daily task", assigneeAgentId: agent.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id, status: "running", scopeKind: "issue", contextSnapshot: { issueId: issue.id } }).returning();
    const now = new Date();
    const input: HeartbeatRuntimeSelectionInput = {
      run, agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true, runtimeConfig: config, adapterConfig: config, agent, issue, target: null, workspaceId: null }),
      task: { issueRef: issue, issueContext: null, context: { issueId: issue.id, paperclipTaskMarkdown: "Continue the daily task" }, executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null, isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null }, executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId: company.id, environmentId: null, executionWorkspaceId: null, issueId: issue.id, heartbeatRunId: run.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now } } },
      config: { runtimeConfig: config, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: config, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null }, issuesSvc: issueService(db), runtimeEnv: {},
      onAdapterEvent: async () => {}, onNativeLifecycleSelected: () => {}, onProviderResourceDisposition: () => {}, onNativeOwnershipHeld: () => {}, stopControllerLease: () => {},
    };
    const prep: HeartbeatSessionPreparationInput = {
      run, agent, task: { context: input.task.context, issueRef: issue, issueContext: null, taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: null, taskSessionDecodedParams: null, explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(agent.adapterType) },
      config: { runtimeConfig: config, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined, secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace", projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: {} as never, requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
    };
    return { input, prep, run, agent, issue };
  }

  async function prepare(f: Awaited<ReturnType<typeof fixture>>) {
    const prepared = await prepareHeartbeatSession(db, f.prep);
    f.input.session.taskResumeSessionId = prepared.taskResumeSessionId;
    f.input.session.configFreshness = { session: { reset: prepared.resetTaskSession, credentialIdentityResetRunId: prepared.credentialIdentityResetRunId } };
    return prepared;
  }

  async function providerTurn(execution: NativeExecutionInput, markerFailureCell = false, portDb = db) {
    const saved = await read(execution.binding.runId);
    const checkpoint = saved.runnerProfileJson?.sessionCheckpoint as PersistedNativeSession | undefined;
    const providerId = checkpoint?.providerSessionId ?? `provider-${randomUUID()}`;
    const threadId = checkpoint?.sessionId ?? `thread-${randomUUID()}`;
    const turnId = `turn-${saved.id}`;
    // Only this provider transport is controlled. The driver, Runner runtime,
    // PRP validation, checkpoint writes, and control-plane port are production.
    class ProviderTransport implements CodexAppServerTransport {
      readonly calls: Array<{ method: string; params: Record<string, unknown> }> = [];
      readonly queue = new PassThrough({ objectMode: true });
      handler: CodexServerRequestHandler = async () => ({});
      async request(method: string, params: Record<string, unknown>): Promise<Record<string, unknown>> {
        this.calls.push({ method, params });
        if (method === "initialize") return { userAgent: "codex-cli/0.132.0", codexHome: join(root, "provider"), platformFamily: "unix", platformOs: "linux" };
        if (method === "thread/start" || method === "thread/resume") return {
          thread: { id: threadId, sessionId: providerId, cwd: root, turns: [], modelProvider: "openai",
            activePermissionProfile: { id: params.permissions ?? "paperclip-runner-workspace-only" } },
          model: "fixture/model", modelProvider: "openai", cwd: root, sandbox: { type: "workspaceWrite" },
          approvalPolicy: params.approvalPolicy, instructionSources: [],
        };
        if (method === "turn/start") return { turn: { id: turnId, status: "inProgress", items: [] } };
        if (method === "thread/read") return { thread: { id: threadId, sessionId: providerId, cwd: root, turns: [] } };
        if (method === "thread/turns/list" || method === "thread/items/list") return { data: [], nextCursor: null };
        return {};
      }
      notify(): void {}
      notifications(): AsyncIterable<CodexRpcNotification> { return this.queue; }
      setServerRequestHandler(handler: CodexServerRequestHandler): void { this.handler = handler; }
      push(method: string, params: Record<string, unknown>): void { this.queue.write({ method, params }); }
      async close(): Promise<void> { this.queue.end(); }
    }
    const transport = new ProviderTransport();
    const runnerId = saved.runnerInstanceId!;
    const port = new PaperclipControlPlanePort(portDb, { ...execution.binding, sessionId: execution.session.normalizedSessionId!,
      sourceInstanceId: runnerId, controlPlaneSourceInstanceId: `control-${saved.id}`,
      completionContractId: execution.completionContract.id, completionContractSha256: execution.completionContract.sha256 });
    const abort = new AbortController();
    const timer = setTimeout(() => abort.abort(new Error("Controlled provider deadline")), 10_000);
    const backend = createNativeSessionBackend(execution, {
      runnerInstanceId: runnerId, codexTransportFactory: () => transport,
    });
    const completion = markerFailureCell
      ? executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: runnerId, turnTimeoutMs: 10_000 })
      : executeNativeSession({ input: execution, backend, controlPlane: port, runnerInstanceId: runnerId,
          controlPlaneInstanceId: `control-${saved.id}`, persistedSession: checkpoint, signal: abort.signal,
          requireSessionCloseBeforeReturn: true });
    let failure: unknown;
    void completion.catch(error => { failure = error; });
    try {
      while (!transport.calls.some(call => call.method === "turn/start") && !failure && !abort.signal.aborted) {
        await new Promise(resolve => setTimeout(resolve, 5));
      }
      if (failure || abort.signal.aborted) await completion;
      transport.push("turn/started", { threadId, turn: { id: turnId, status: "inProgress" } });
      transport.push("paperclip/runResult", { threadId, turnId, result: {
        schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "The controlled provider completed the requested turn.",
        completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
          criteria: execution.completionContract.contract.criteria.map(criterion => ({ criterionId: criterion.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [],
      } });
      transport.push("turn/completed", { threadId, turn: { id: turnId, status: "completed", items: [] } });
      await completion;
      expect(transport.calls.find(call => call.method === "thread/start" || call.method === "thread/resume")?.method)
        .toBe(checkpoint ? "thread/resume" : "thread/start");
      const profile = (await read(saved.id)).runnerProfileJson!;
      expect(profile.sessionCheckpoint).toMatchObject({ providerSessionId: providerId });
      process.stdout.write(`NAMEDFRESH_PROVIDER ${JSON.stringify({ runId: saved.id, providerId,
        method: transport.calls.find(call => call.method === "thread/start" || call.method === "thread/resume")?.method })}\n`);
      return providerId;
    } finally {
      clearTimeout(timer);
      abort.abort();
      await completion.catch(() => undefined);
      if (markerFailureCell) {
        const final = await read(saved.id);
        const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, saved.id)).orderBy(heartbeatRunEvents.seq);
        const finalizations = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, saved.id));
        process.stdout.write(`MARKERFAIL_EXECUTION ${JSON.stringify({ runId: saved.id,
          selectedSession: execution.session.normalizedSessionId, finalSession: final.nativeSessionId,
          failure: failure instanceof Error ? { name: failure.name, message: failure.message, stack: failure.stack } : String(failure),
          calls: transport.calls.map(call => ({ method: call.method })), status: final.status, errorCode: final.errorCode,
          continuity: final.runnerProfileJson?.sessionContinuity, checkpoint: final.runnerProfileJson?.sessionCheckpoint,
          markers: await notices(execution.binding.issueId),
          events: events.map(e => ({ id: e.id, type: e.eventType, payload: e.payload })), finalizations })}\n`);
        expect(transport.calls.filter(call => call.method === "thread/start")).toHaveLength(1);
        expect(events.filter(event => event.eventType === "session.started")).toHaveLength(1);
        expect(transport.calls.filter(call => call.method === "turn/start")).toHaveLength(1);
        expect(transport.calls.filter(call => call.method === "thread/resume")).toHaveLength(0);
        expect(events.filter(event => event.eventType === "turn.completed")).toHaveLength(1);
      }
    }
  }

  async function conversation() {
    const f = await fixture();
    const baseline = await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected first native selection");
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toBeUndefined();
    expect(await notices(f.issue.id)).toHaveLength(0);
    const execution = selected.nativeExecution;
    const providerSessionId = await providerTurn(execution);
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, f.run.id));
    const [pointer] = await db.insert(agentTaskSessions).values({ companyId: f.run.companyId, agentId: f.agent.id, adapterType: f.agent.adapterType,
      taskKey: f.issue.id, lastRunId: f.run.id, sessionDisplayId: execution.session.normalizedSessionId,
      sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId: execution.session.normalizedSessionId }, "fixture/model", baseline.sessionConfigMetadata),
    }).returning();
    const [next] = await db.insert(heartbeatRuns).values({ companyId: f.run.companyId, agentId: f.agent.id, issueId: f.issue.id,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issue.id }, createdAt: new Date(f.run.createdAt.getTime() + 1_000) }).returning();
    f.input.run = next;
    f.prep.run = next;
    f.prep.session.taskSession = pointer;
    f.prep.session.taskSessionDecodedParams = f.prep.session.sessionCodec.deserialize(pointer.sessionParamsJson);
    return { ...f, priorRun: f.run, run: next, pointer, execution, providerSessionId };
  }

  it.each([
    ["emptied row", "task_session_empty"],
    ["same-run lastRunId", "same_run_last_run"],
    ["bound new nativeSessionId", "bound_native_session_priority"],
    ["missing row", "task_row_missing"],
    ["key-missed row", "task_row_missing"],
    ["resume source unavailable", "resume_source_unavailable"],
    ["missing lastRunId", "last_run_missing"],
    ["non-native id", "non_native_session_id"],
    ["checkpoint rejected", "checkpoint_rejected"],
  ] as const)("names fresh with a prior conversation: %s", async (shape, reason) => {
    const f = await conversation();
    if (shape === "emptied row") await db.update(agentTaskSessions).set({ sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({}, "fixture/model", (await prepare(f)).sessionConfigMetadata), sessionDisplayId: null }).where(eq(agentTaskSessions.id, f.pointer.id));
    if (shape === "same-run lastRunId") await db.update(agentTaskSessions).set({ lastRunId: f.run.id }).where(eq(agentTaskSessions.id, f.pointer.id));
    if (shape === "bound new nativeSessionId") {
      const [bound] = await db.update(heartbeatRuns).set({ nativeSessionId: randomUUID() }).where(eq(heartbeatRuns.id, f.run.id)).returning();
      f.input.run = bound;
    }
    if (shape === "missing row") await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    if (shape === "key-missed row") await db.update(agentTaskSessions).set({ taskKey: `alias:${f.issue.id}` }).where(eq(agentTaskSessions.id, f.pointer.id));
    if (shape === "resume source unavailable") {
      const prior = await read(f.priorRun.id);
      const { sessionCheckpoint: _checkpoint, ...profile } = prior.runnerProfileJson!;
      await db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, f.priorRun.id));
    }
    if (shape === "missing lastRunId") await db.update(agentTaskSessions).set({ lastRunId: null }).where(eq(agentTaskSessions.id, f.pointer.id));
    if (shape === "non-native id") await db.update(agentTaskSessions).set({ sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({ sessionId: "foreign-session" }, "fixture/model", (await prepare(f)).sessionConfigMetadata) }).where(eq(agentTaskSessions.id, f.pointer.id));
    if (shape === "checkpoint rejected") {
      await db.update(heartbeatRuns).set({ errorCode: "native_provider_state_incompatible" }).where(eq(heartbeatRuns.id, f.priorRun.id));
    }
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.id, f.pointer.id), eq(agentTaskSessions.taskKey, f.issue.id)));
    f.prep.session.taskSession = pointer ?? null;
    f.prep.session.taskSessionDecodedParams = pointer ? f.prep.session.sessionCodec.deserialize(pointer.sessionParamsJson) : null;
    const prepared = await prepare(f);
    expect(prepared.resetTaskSession).toBe(false);
    const selected = await selectHeartbeatRuntime(db, f.input);
    expect(selected.selected).toBe(true);
    const saved = await read(f.run.id);
    expect(saved.nativeSessionId).not.toBe(f.execution.session.normalizedSessionId);
    expect(await notices(f.issue.id)).toHaveLength(0); // Selection is not a confirmed provider start.
    // Re-enter after a lost selection reply. No second notice or changed receipt.
    f.input.run = saved;
    f.input.session.persistedRunnerProfile = saved.runnerProfileJson!;
    f.input.session.persistedNativeExecutionInput = selected.selected ? selected.nativeExecution : null;
    await selectHeartbeatRuntime(db, f.input);
    expect(await notices(f.issue.id)).toHaveLength(0);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toEqual(saved.runnerProfileJson?.sessionContinuity);
    expect((await read(f.priorRun.id)).nativeSessionId).toBe(f.execution.session.normalizedSessionId);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected fresh native execution");
    await providerTurn(selected.nativeExecution);
    const started = await read(f.run.id);
    const comments = await notices(f.issue.id);
    process.stdout.write(`NAMEDFRESH ${JSON.stringify({ shape, runId: f.run.id, priorRunId: f.priorRun.id, reset: prepared.resetTaskSession,
      selectedSession: started.nativeSessionId, priorSession: f.execution.session.normalizedSessionId, receipt: started.runnerProfileJson?.sessionContinuity, notices: comments.map(c => ({ id: c.id, body: c.body, presentation: c.presentation, metadata: c.metadata })) })}\n`);
    expect(started.runnerProfileJson?.sessionContinuity).toMatchObject({ freshWithPriorConversation: true, reason, previousProviderSessionId: f.providerSessionId, noticeId: comments[0]?.id });
    expect(comments).toHaveLength(1);
    expect(comments[0].body).toBe("New session · Earlier messages and files are still available.");
    expect(comments[0]).toMatchObject({ authorType: "system", authorAgentId: null, createdByRunId: null, presentation: { kind: "system_notice" } });
    expect(JSON.stringify(comments[0].metadata)).toContain(f.run.id);
  });

  it("names existing conversation output even when this run was enqueued first", async () => {
    const f = await conversation();
    const [run] = await db.update(heartbeatRuns).set({ createdAt: new Date(f.priorRun.createdAt.getTime() - 1_000) }).where(eq(heartbeatRuns.id, f.run.id)).returning();
    f.input.run = run;
    f.prep.run = run;
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected fresh queued selection");
    await providerTurn(selected.nativeExecution);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({
      reason: "task_row_missing", freshWithPriorConversation: true, previousProviderSessionId: f.providerSessionId,
    });
    expect(await notices(f.issue.id)).toHaveLength(1);
  });

  it("shows the single marker when only the saved task-session row proves a prior conversation", async () => {
    const f = await conversation();
    await db.update(heartbeatRuns).set({ runnerProfileJson: null, resultJson: null, sessionIdAfter: null }).where(eq(heartbeatRuns.id, f.priorRun.id));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.priorRun.id));
    const [pointer] = await db.update(agentTaskSessions).set({ lastRunId: null }).where(eq(agentTaskSessions.id, f.pointer.id)).returning();
    f.prep.session.taskSession = pointer;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected row-only fresh selection");
    await providerTurn(selected.nativeExecution);
    const comments = await notices(f.issue.id);
    expect(comments).toHaveLength(1);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({
      reason: "last_run_missing", freshWithPriorConversation: true, previousProviderSessionId: null,
      previousNativeSessionId: f.execution.session.normalizedSessionId, noticeId: comments[0].id,
    });
  });

  it("names a pre-bootstrap immutable input without a checkpoint without rewriting it", async () => {
    const f = await conversation();
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    const admitted = await selectHeartbeatRuntime(db, f.input);
    if (!admitted.selected || !admitted.nativeExecution) throw new Error("Expected admission");
    const saved = await read(f.run.id);
    const { sessionContinuity: _receipt, ...profile } = saved.runnerProfileJson!;
    // The immutable request was admitted before named-fresh recording existed.
    const [run] = await db.update(heartbeatRuns).set({ runnerProfileJson: profile }).where(eq(heartbeatRuns.id, f.run.id)).returning();
    f.input.run = run;
    f.input.session.persistedNativeExecutionInput = admitted.nativeExecution;
    f.input.session.persistedRunnerProfile = profile;
    const recovered = await selectHeartbeatRuntime(db, f.input);
    if (!recovered.selected || !recovered.nativeExecution) throw new Error("Expected immutable admission");
    expect(recovered.nativeExecution).toEqual(admitted.nativeExecution);
    await providerTurn(recovered.nativeExecution);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({
      reason: "persisted_input_without_checkpoint", freshWithPriorConversation: true, previousProviderSessionId: f.providerSessionId,
    });
    expect(await notices(f.issue.id)).toHaveLength(1);
  });

  it("does not mistake another task's conversation for this task's first conversation", async () => {
    const f = await conversation();
    const [issue] = await db.insert(issues).values({ companyId: f.agent.companyId, title: "A separate task", assigneeAgentId: f.agent.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.run.companyId, agentId: f.agent.id,
      issueId: issue.id, status: "running", scopeKind: "issue", contextSnapshot: { issueId: issue.id } }).returning();
    f.input.run = run;
    f.input.task.issueRef = issue;
    f.input.task.context = { issueId: issue.id, paperclipTaskMarkdown: "A separate task" };
    f.prep.run = run;
    f.prep.task.issueRef = issue;
    f.prep.task.context = f.input.task.context;
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected separate task selection");
    await providerTurn(selected.nativeExecution);
    expect((await read(run.id)).runnerProfileJson?.sessionContinuity).toBeUndefined();
    expect(await notices(issue.id)).toHaveLength(0);
  });

  it("continues after a missing named notice; duplicate event replay repairs it once", async () => {
    const f = await conversation();
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected fresh selection");
    await db.execute(sql`alter table issue_comments add constraint namedfresh_notice_guard
      check (body <> 'New session · Earlier messages and files are still available.')`);
    try {
      await providerTurn(selected.nativeExecution);
      const saved = await read(f.run.id);
      expect(saved.status).not.toBe("failed");
      expect(saved.runnerProfileJson?.sessionContinuity).toMatchObject({ freshWithPriorConversation: true });
      expect(saved.runnerProfileJson?.sessionContinuity).not.toHaveProperty("noticeId");
      expect(await notices(f.issue.id)).toHaveLength(0);
    } finally {
      await db.execute(sql`alter table issue_comments drop constraint namedfresh_notice_guard`);
    }
    const [started] = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.run.id), eq(heartbeatRunEvents.eventType, "session.started")));
    const saved = await read(f.run.id);
    const execution = selected.nativeExecution;
    const port = new PaperclipControlPlanePort(db, { ...execution.binding, sessionId: saved.nativeSessionId!,
      sourceInstanceId: saved.runnerInstanceId!, controlPlaneSourceInstanceId: `control-${saved.id}`,
      completionContractId: execution.completionContract.id, completionContractSha256: execution.completionContract.sha256 });
    expect((await port.appendEvent(started.payload!.prpEvent as unknown as PrpEvent)).disposition).toBe("duplicate");
    expect((await port.appendEvent(started.payload!.prpEvent as unknown as PrpEvent)).disposition).toBe("duplicate");
    const comments = await notices(f.issue.id);
    expect(comments).toHaveLength(1);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({ noticeId: comments[0].id });
  });

  // Real executor/port acceptance: only provider RPC output is controlled.
  it.each(["insert", "early-read", "none"] as const)("rf-5 best-effort marker through the real native executor: %s", async fault => {
    const f = await conversation();
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected named fresh selection");
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({ freshWithPriorConversation: true });
    // The real executor's post-turn wake fence expects the admission-owned issue lock.
    // The selector-only fixture otherwise leaves executionRunId empty.
    await db.update(issues).set({ executionRunId: f.run.id }).where(eq(issues.id, f.issue.id));
    const selectedContinuity = (await read(f.run.id)).runnerProfileJson!.sessionContinuity;
    // Nontransactional sequences prove the injected PostgreSQL error fires once.
    // No service mock, port wrapper, hand-written appendEvent replay, or recovery simulation.
    await db.execute(sql`create sequence markerfail_attempts`);
    if (fault === "insert") {
      await db.execute(sql`create function markerfail_once() returns trigger language plpgsql as $$
        begin
          if NEW.body = 'New session · Earlier messages and files are still available.' then
            if nextval('markerfail_attempts') = 1 then
              raise exception 'rf-5 one-shot marker write failure' using errcode = 'P0001';
            end if;
          end if;
          return NEW;
        end $$`);
      await db.execute(sql`create trigger markerfail_once before insert on issue_comments
        for each row execute function markerfail_once()`);
    }
    const adminDb = db;
    let readerDb: Db | undefined;
    if (fault === "early-read") {
      // Fail the FIRST issue SELECT in the marker transaction, before it reads
      // the run or classifies namedFresh. RLS runs inside PostgreSQL, not a mock.
      await db.execute(sql`create role namedfresh_marker_reader nologin`);
      await db.execute(sql`grant usage on schema public to namedfresh_marker_reader`);
      await db.execute(sql`grant all on all tables in schema public to namedfresh_marker_reader`);
      await db.execute(sql`grant all on all sequences in schema public to namedfresh_marker_reader`);
      await db.execute(sql`create function markerfail_read_once() returns boolean language plpgsql as $$
        begin
          if current_query() like '%for no key update%'
            and exists (select 1 from heartbeat_run_events where run_id = '${sql.raw(f.run.id)}'
              and event_type = 'session.started') then
            if nextval('markerfail_attempts') = 1 then
              raise exception 'rf-5 one-shot marker early read failure' using errcode = 'P0001';
            end if;
          end if;
          return true;
        end $$`);
      await db.execute(sql`alter table issues enable row level security`);
      await db.execute(sql`create policy namedfresh_marker_read on issues for select
        to namedfresh_marker_reader using (markerfail_read_once())`);
      await db.execute(sql`create policy namedfresh_marker_update on issues for update
        to namedfresh_marker_reader using (true) with check (true)`);
      // PG's startup options use the admin connection's permission to SET ROLE;
      // no account, password, external DB, or credentials are needed.
      const url = new URL(database.connectionString);
      url.searchParams.set("options", "-c role=namedfresh_marker_reader");
      readerDb = createDb(url.toString());
      db = readerDb;
      expect((await db.execute(sql`select current_user`))[0].current_user).toBe("namedfresh_marker_reader");
    }
    const warnings: Array<{ fields: Record<string, unknown>; message: string }> = [];
    const originalWarn = logger.warn.bind(logger);
    const warn = vi.spyOn(logger, "warn");
    warn.mockImplementation(((fields: Record<string, unknown>, message: string) => {
      warnings.push({ fields, message });
      process.stdout.write(`MARKERFAIL_WARN ${JSON.stringify({ fault, ...fields, err: String(fields.err), message })}\n`);
      originalWarn(fields, message);
    }) as typeof logger.warn);
    try {
      const selectedSession = selected.nativeExecution.session.normalizedSessionId;
      const outcome = await providerTurn(selected.nativeExecution, true).then(
        () => ({ resolved: true }), error => ({ resolved: false, message: error instanceof Error ? error.message : String(error) }));
      const saved = await read(f.run.id);
      const attempts = await db.execute(sql`select last_value, is_called from markerfail_attempts`);
      const markers = await notices(f.issue.id);
      const finalizations = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.run.id));
      process.stdout.write(`MARKERFAIL_RESULT ${JSON.stringify({ fault, runId: f.run.id, outcome, attempts,
        selectedSession, finalSession: saved.nativeSessionId, status: saved.status, errorCode: saved.errorCode,
        continuity: saved.runnerProfileJson?.sessionContinuity, markers, finalizations })}\n`);
      expect(outcome.resolved).toBe(true);
      // The executor returns an accepted successful turn for later workspace/status
      // finalization. It must not mark the running heartbeat failed or schedule retry.
      expect(saved.status).toBe("running");
      expect(saved.errorCode).toBeNull();
      expect(saved.resultJson?.nativeTerminal).toMatchObject({ runTerminalState: "succeeded" });
      expect(finalizations).toHaveLength(1);
      expect(finalizations[0]).toMatchObject({ phase: "workspace_finalizing", attempt: 1,
        failureCode: null, nextAttemptAt: null });
      expect(finalizations[0].resultId).toEqual(expect.any(String));
      expect(saved.nativeSessionId).toBe(selectedSession);
      if (fault === "none") {
        expect(attempts[0]).toMatchObject({ is_called: false });
        expect(markers).toHaveLength(1);
        expect(saved.runnerProfileJson?.sessionContinuity).toEqual({ ...selectedContinuity as object, noticeId: markers[0].id });
        expect(warnings).toHaveLength(0);
      } else {
        expect(attempts[0]).toMatchObject({ last_value: "1", is_called: true });
        expect(markers).toHaveLength(0);
        expect(saved.runnerProfileJson?.sessionContinuity).toEqual(selectedContinuity);
        expect(saved.runnerProfileJson?.sessionContinuity).not.toHaveProperty("noticeId");
        expect(warnings).toHaveLength(1);
        expect(warnings[0]).toMatchObject({ fields: { runId: f.run.id, issueId: f.issue.id,
          namedFresh: true, reason: "task_row_missing" } });
        expect(warnings[0].message).toContain("NAMED fresh");
      }
    } finally {
      warn.mockRestore();
      db = adminDb;
      await readerDb?.$client.end();
      if (fault === "insert") {
        await db.execute(sql`drop trigger markerfail_once on issue_comments`);
        await db.execute(sql`drop function markerfail_once()`);
      }
      if (fault === "early-read") {
        await db.execute(sql`drop policy namedfresh_marker_read on issues`);
        await db.execute(sql`drop policy namedfresh_marker_update on issues`);
        await db.execute(sql`alter table issues disable row level security`);
        await db.execute(sql`drop function markerfail_read_once()`);
        await db.execute(sql`drop owned by namedfresh_marker_reader`);
        await db.execute(sql`drop role namedfresh_marker_reader`);
      }
      await db.execute(sql`drop sequence markerfail_attempts`);
    }
  });

  it.each(["initial", "immutable"] as const)("descriptor read failure after committed selection preserves the base session decision and turn: %s", async mode => {
    const f = await conversation();
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    let immutableExecution: NativeExecutionInput | undefined;
    if (mode === "immutable") {
      const admitted = await selectHeartbeatRuntime(db, f.input);
      if (!admitted.selected || !admitted.nativeExecution) throw new Error("Expected immutable admission");
      immutableExecution = structuredClone(admitted.nativeExecution);
      const saved = await read(f.run.id);
      const { sessionContinuity: _name, ...profile } = saved.runnerProfileJson!;
      const [run] = await db.update(heartbeatRuns).set({ runnerProfileJson: profile })
        .where(eq(heartbeatRuns.id, f.run.id)).returning();
      f.input.run = run;
      f.input.session.persistedNativeExecutionInput = admitted.nativeExecution;
      f.input.session.persistedRunnerProfile = profile;
    }
    await db.update(issues).set({ executionRunId: f.run.id }).where(eq(issues.id, f.issue.id));
    const adminDb = db;
    await db.execute(sql`create sequence descriptorfail_attempts`);
    await db.execute(sql`create role namedfresh_descriptor_reader nologin`);
    await db.execute(sql`grant usage on schema public to namedfresh_descriptor_reader`);
    await db.execute(sql`grant all on all tables in schema public to namedfresh_descriptor_reader`);
    await db.execute(sql`grant all on all sequences in schema public to namedfresh_descriptor_reader`);
    await db.execute(sql`create function descriptorfail_read_once() returns boolean language plpgsql as $$
      begin
        -- Only the descriptor's prior-conversation query has this raw event alias.
        if current_query() like '%e.payload#>>%' then
          if nextval('descriptorfail_attempts') = 1 then
            perform pg_advisory_xact_lock(905040);
            raise exception 'rf-5 one-shot descriptor read failure' using errcode = 'P0001';
          end if;
        end if;
        return true;
      end $$`);
    await db.execute(sql`alter table heartbeat_runs enable row level security`);
    await db.execute(sql`create policy namedfresh_descriptor_read on heartbeat_runs for select
      to namedfresh_descriptor_reader using (descriptorfail_read_once())`);
    await db.execute(sql`create policy namedfresh_descriptor_update on heartbeat_runs for update
      to namedfresh_descriptor_reader using (true) with check (true)`);
    const url = new URL(database.connectionString);
    url.searchParams.set("options", "-c role=namedfresh_descriptor_reader");
    const applicationName = `descriptor-${f.run.id}`;
    const readerDb = createDb(url.toString(), { applicationName });
    const barrier = await adminDb.$client.reserve();
    await barrier.unsafe("select pg_advisory_lock(905040)");
    let barrierHeld = true;
    const releaseBarrier = async () => {
      if (!barrierHeld) return;
      barrierHeld = false;
      await barrier.unsafe("select pg_advisory_unlock(905040)");
      barrier.release();
    };
    let selecting: Promise<Awaited<ReturnType<typeof selectHeartbeatRuntime>>> | undefined;
    const warnings: Array<{ fields: Record<string, unknown>; message: string }> = [];
    const originalWarn = logger.warn.bind(logger);
    const warn = vi.spyOn(logger, "warn");
    warn.mockImplementation(((fields: Record<string, unknown>, message: string) => {
      warnings.push({ fields, message });
      process.stdout.write(`DESCRIPTORFAIL_WARN ${JSON.stringify({ ...fields, err: String(fields.err), message })}\n`);
      originalWarn(fields, message);
    }) as typeof logger.warn);
    db = readerDb;
    try {
      expect((await db.execute(sql`select current_user`))[0].current_user).toBe("namedfresh_descriptor_reader");
      diagnosticsSettled.delete(f.run.id);
      selecting = selectRuntimeWithoutWaiting(db, f.input);
      void selecting.catch(() => undefined);
      let descriptorWaiting = false;
      const deadline = Date.now() + 5_000;
      while (!descriptorWaiting && Date.now() < deadline) {
        descriptorWaiting = (await adminDb.execute(sql`select 1 from pg_stat_activity
          where application_name = ${applicationName} and wait_event = 'advisory'`)).length > 0;
        if (!descriptorWaiting) await new Promise(resolve => setTimeout(resolve, 5));
      }
      expect(descriptorWaiting).toBe(true);
      // While the real descriptor SQL is paused, another connection must be able
      // to lock/read the committed selection immediately. A descriptor inside
      // the selection transaction fails this NOWAIT check (not a timing claim).
      const committedSelection = await adminDb.transaction(async tx => (await tx.select().from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, f.run.id)).for("update", { noWait: true }))[0]);
      expect(committedSelection.runtimeMode).toBe("native");
      expect(committedSelection.runnerProfileJson?.sessionContinuity).toBeUndefined();
      expect(committedSelection.runnerProfileJson?.nativeExecutionInput).toBeDefined();
      // Selection must resolve and reach real provider dispatch while the
      // descriptor remains held at its SQL read (a deterministic >2s delay).
      const selected = await Promise.race([selecting, new Promise<never>((_, reject) =>
        setTimeout(() => reject(new Error("Dispatch waited for the descriptor")), 1_000))]);
      if (!selected.selected || !selected.nativeExecution) throw new Error("Expected base fresh selection after descriptor failure");
      const savedSelection = await read(f.run.id);
      expect(JSON.stringify(savedSelection.runnerProfileJson)).toBe(JSON.stringify(committedSelection.runnerProfileJson));
      expect(savedSelection.nativeSessionId).toBe(committedSelection.nativeSessionId);
      expect(savedSelection.runnerInstanceId).toBe(committedSelection.runnerInstanceId);
      const selectedSession = selected.nativeExecution.session.normalizedSessionId;
      expect(savedSelection.nativeSessionId).toBe(selectedSession);
      expect(selectedSession).not.toBe(f.execution.session.normalizedSessionId);
      if (immutableExecution) {
        expect(selected.nativeExecution).toEqual(immutableExecution);
        expect(JSON.stringify(selected.nativeExecution)).toBe(JSON.stringify(immutableExecution));
      }
      expect(savedSelection.runnerProfileJson?.nativeExecutionInput).toEqual(selected.nativeExecution);
      expect(savedSelection.runnerProfileJson?.sessionContinuity).toBeUndefined();
      expect(savedSelection.runnerProfileJson?.sessionCheckpoint).toBeUndefined();
      const providerStartedAt = Date.now();
      await providerTurn(selected.nativeExecution, true);
      expect(diagnosticsSettled.has(f.run.id)).toBe(false);
      await new Promise(resolve => setTimeout(resolve, 2_100));
      expect((await adminDb.execute(sql`select 1 from pg_stat_activity
        where application_name = ${applicationName} and wait_event = 'advisory'`)).length).toBeGreaterThan(0);
      const descriptorHeldMsAfterDispatch = Date.now() - providerStartedAt;
      await releaseBarrier();
      await vi.waitFor(() => expect(diagnosticsSettled.has(f.run.id)).toBe(true), { timeout: 5_000, interval: 5 });
      const saved = await read(f.run.id);
      const attempts = await db.execute(sql`select last_value, is_called from descriptorfail_attempts`);
      const markers = await notices(f.issue.id);
      process.stdout.write(`DESCRIPTORFAIL_RESULT ${JSON.stringify({ mode, runId: f.run.id,
        rowLockAvailableDuringDescriptor: true, selectionBeforeDescriptorEqualsAfter: true,
        providerDispatchedWhileDescriptorHeld: true, descriptorHeldMsAfterDispatch,
        immutableSession: immutableExecution?.session.normalizedSessionId ?? null,
        selectedSession: selected.nativeExecution.session.normalizedSessionId, finalSession: saved.nativeSessionId,
        status: saved.status, errorCode: saved.errorCode, continuity: saved.runnerProfileJson?.sessionContinuity ?? null,
        terminal: saved.resultJson?.nativeTerminal, attempts, markerIds: markers.map(marker => marker.id) })}\n`);
      expect(attempts[0]).toMatchObject({ last_value: "1", is_called: true });
      expect(saved.nativeSessionId).toBe(selectedSession);
      expect(saved.status).toBe("running");
      expect(saved.errorCode).toBeNull();
      expect(saved.resultJson?.nativeTerminal).toMatchObject({ runTerminalState: "succeeded" });
      expect(saved.runnerProfileJson?.sessionContinuity).toBeUndefined();
      expect(markers).toHaveLength(1); // Unchanged legacy marker, not a named receipt.
      expect(markers[0].metadata?.sections).toEqual([]);
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toMatchObject({ fields: { runId: f.run.id, issueId: f.issue.id } });
      expect(warnings[0].message).toContain("continuing without sessionContinuity");
    } finally {
      await releaseBarrier();
      await selecting?.catch(() => undefined);
      if (selecting) await vi.waitFor(() => expect(diagnosticsSettled.has(f.run.id)).toBe(true), { timeout: 5_000, interval: 5 });
      warn.mockRestore();
      db = adminDb;
      await readerDb.$client.end();
      await db.execute(sql`drop policy namedfresh_descriptor_read on heartbeat_runs`);
      await db.execute(sql`drop policy namedfresh_descriptor_update on heartbeat_runs`);
      await db.execute(sql`alter table heartbeat_runs disable row level security`);
      await db.execute(sql`drop function descriptorfail_read_once()`);
      await db.execute(sql`drop owned by namedfresh_descriptor_reader`);
      await db.execute(sql`drop role namedfresh_descriptor_reader`);
      await db.execute(sql`drop sequence descriptorfail_attempts`);
    }
  });

  it("context-only taskKey without pointer or matching issue_id history is intentionally not named", async () => {
    const f = await conversation();
    const contextOnlyTaskKey = randomUUID();
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    await db.update(heartbeatRuns).set({ contextSnapshot: { taskKey: contextOnlyTaskKey } })
      .where(eq(heartbeatRuns.id, f.pointer.lastRunId!));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    f.prep.task.context.taskKey = contextOnlyTaskKey;
    f.input.task.context.taskKey = contextOnlyTaskKey;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    expect(selected.selected).toBe(true);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toBeUndefined();
    process.stdout.write("NAMEDFRESH bounded-history context-only-no-issue-road no-name (intentional behavior change)\n");
  });

  it("issue-road candidates intentionally exclude context aliases on a different issue", async () => {
    const f = await conversation();
    const [otherIssue] = await db.insert(issues).values({ companyId: f.run.companyId,
      title: "Other issue road", assigneeAgentId: f.agent.id }).returning();
    await db.update(agentTaskSessions).set({ taskKey: otherIssue.id, sessionParamsJson: {}, sessionDisplayId: null })
      .where(eq(agentTaskSessions.id, f.pointer.id));
    await db.update(heartbeatRuns).set({ contextSnapshot: { taskKey: otherIssue.id } })
      .where(eq(heartbeatRuns.id, f.pointer.lastRunId!));
    await db.insert(heartbeatRuns).values({ companyId: f.run.companyId, agentId: f.agent.id,
      issueId: otherIssue.id, status: "succeeded", contextSnapshot: { taskKey: otherIssue.id } });
    const continuity = await describeFreshSessionSelection(db, { run: f.run, taskKey: otherIssue.id,
      adapterType: f.agent.adapterType, taskResumeSessionId: null, previousNativeRunFound: false,
      hasCheckpoint: false, persistedInput: false });
    expect(continuity).toBeNull();
    process.stdout.write("NAMEDFRESH bounded-history cross-issue-context-alias no-name (intentional behavior change)\n");
  });

  it("pointer-only context taskKey uses the bounded agent road and retains its provider witness", async () => {
    const f = await conversation();
    const taskKey = `context-only:${f.issue.id}`;
    await db.update(agentTaskSessions).set({ taskKey }).where(eq(agentTaskSessions.id, f.pointer.id));
    await db.update(heartbeatRuns).set({ contextSnapshot: { taskKey } })
      .where(eq(heartbeatRuns.id, f.pointer.lastRunId!));
    const continuity = await describeFreshSessionSelection(db, { run: f.run, taskKey,
      adapterType: f.agent.adapterType, taskResumeSessionId: null, previousNativeRunFound: false,
      hasCheckpoint: false, persistedInput: false });
    expect(continuity).toMatchObject({ freshWithPriorConversation: true,
      previousProviderSessionId: f.providerSessionId, previousNativeSessionId: f.execution.session.normalizedSessionId });
    process.stdout.write("NAMEDFRESH bounded-history pointer-only-agent-road provider-witness-retained\n");
  });

  it("provider history beyond the 64 indexed issue candidates is intentionally not inspected", async () => {
    const f = await conversation();
    await db.update(agentTaskSessions).set({ sessionParamsJson: {}, sessionDisplayId: null })
      .where(eq(agentTaskSessions.id, f.pointer.id));
    const later = new Date(Date.now() + 60_000);
    await db.insert(heartbeatRuns).values(Array.from({ length: 65 }, () => ({
      companyId: f.run.companyId, agentId: f.agent.id, issueId: f.issue.id, scopeKind: "issue" as const,
      status: "succeeded" as const, createdAt: later, startedAt: later, contextSnapshot: { taskKey: f.issue.id },
    })));
    const continuity = await describeFreshSessionSelection(db, { run: f.run, taskKey: f.issue.id,
      adapterType: f.agent.adapterType, taskResumeSessionId: null, previousNativeRunFound: false,
      hasCheckpoint: false, persistedInput: false });
    expect(continuity).toBeNull();
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toBeUndefined();
    process.stdout.write("NAMEDFRESH bounded-history witness-beyond-64 no-name (intentional behavior change)\n");
  });

  it("stops at the newest witness with 63 older candidates, checking row witnesses before events", async () => {
    for (const witness of ["event", "checkpoint", "session-after"] as const) {
      await db.execute(sql`truncate table companies restart identity cascade`);
      const f = await fixture();
      const nativeId = randomUUID();
      const rows = await db.insert(heartbeatRuns).values(Array.from({ length: 64 }, (_, i) => ({
        companyId: f.run.companyId, agentId: f.agent.id, issueId: f.issue.id, scopeKind: "issue" as const,
        status: "succeeded" as const, createdAt: new Date(Date.now() + i * 1000),
        contextSnapshot: { taskKey: f.issue.id }, nativeSessionId: i === 63 ? nativeId : null,
        runnerProfileJson: i === 63 && witness === "checkpoint"
          ? { sessionCheckpoint: { providerSessionId: "checkpoint-fallback" } } : {},
        sessionIdAfter: i === 63 && witness === "session-after" ? "row-witness" : null,
      }))).returning();
      expect(rows).toHaveLength(64);
      const newest = rows[63]!;
      // Receipt wins over a conflicting checkpoint, exactly as in v4.
      await db.insert(heartbeatRunEvents).values({ companyId: f.run.companyId, runId: newest.id,
        agentId: f.agent.id, seq: 1, eventType: "session.started", stream: "system",
        payload: { prpEvent: { payload: { providerSessionId: "newest-receipt" } } } });
      const capture = vi.spyOn(db, "execute"); // Observe; the real database still executes every query.
      let query: Parameters<Db["execute"]>[0] | undefined;
      try {
        const continuity = await describeFreshSessionSelection(db, { run: f.run, taskKey: f.issue.id,
          adapterType: f.agent.adapterType, taskResumeSessionId: null, previousNativeRunFound: false,
          hasCheckpoint: false, persistedInput: false });
        expect(continuity).toEqual({ freshWithPriorConversation: true, reason: "task_row_missing",
          previousProviderSessionId: "newest-receipt", previousNativeSessionId: nativeId });
        expect(capture).toHaveBeenCalledTimes(1);
        query = capture.mock.calls[0]![0];
      } finally { capture.mockRestore(); }
      if (!query || typeof query === "string") throw new Error("Expected the descriptor SQL wrapper");
      const explained = await db.execute(sql`explain (analyze, buffers, format json) ${query}`);
      type Plan = { "Node Type": string; "Relation Name"?: string; "Subplan Name"?: string;
        "Actual Loops": number; "Actual Rows": number; Plans?: Plan[] };
      const plan = (explained[0]!["QUERY PLAN"] as Array<{ Plan: Plan }>)[0]!.Plan;
      const nodes: Plan[] = [];
      const visit = (node: Plan) => { nodes.push(node); node.Plans?.forEach(visit); };
      visit(plan);
      process.stdout.write(`NAMEDFRESH newest-of-64 ${witness} EXPLAIN ${JSON.stringify(plan)}\n`);
      // Check the actual executor, not the text of the query. In v4 the event
      // subplan loops 64 times; here exactly one candidate enters the walk.
      // PostgreSQL may stream fewer than 64 rows through its incremental sort.
      const candidateRows = nodes.find(node => node["Subplan Name"] === "CTE candidates")?.["Actual Rows"];
      expect(candidateRows).toBeGreaterThan(0);
      expect(candidateRows).toBeLessThanOrEqual(64);
      const eventScans = nodes.filter(node => node["Relation Name"] === "heartbeat_run_events");
      expect(eventScans.length).toBeGreaterThan(0);
      expect(eventScans.every(node => node["Actual Loops"] <= 1)).toBe(true);
      const walk = nodes.find(node => node["Node Type"] === "Recursive Union");
      expect(walk?.["Actual Rows"]).toBe(1);
      // Cheap row witnesses skip the eligibility event subplans entirely;
      // the winner's single provenance read must still preserve receipt priority.
      const loops = eventScans.reduce((sum, node) => sum + node["Actual Loops"], 0);
      expect(loops).toBe(1);
      process.stdout.write(`NAMEDFRESH newest-of-64 ${witness} candidates=64 walked=1 event-scan-loops=${loops} distinct-event-runs=1\n`);
    }
  });

  it("first conversation has no continuity record or notice", async () => {
    const f = await fixture();
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected first native execution");
    await providerTurn(selected.nativeExecution);
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toBeUndefined();
    expect(await notices(f.issue.id)).toHaveLength(0);
    process.stdout.write(`NAMEDFRESH first-conversation ${f.run.id} no-receipt no-notice\n`);
  });

  it("normal resume retains its provider checkpoint without a receipt or notice", async () => {
    const f = await conversation();
    expect((await prepare(f)).taskResumeSessionId).toBe(f.execution.session.normalizedSessionId);
    const selected = await selectHeartbeatRuntime(db, f.input);
    expect(selected.selected).toBe(true);
    const saved = await read(f.run.id);
    expect(saved.nativeSessionId).toBe(f.execution.session.normalizedSessionId);
    expect(saved.runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: f.providerSessionId });
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected resumed native execution");
    expect(await providerTurn(selected.nativeExecution)).toBe(f.providerSessionId);
    expect(saved.runnerProfileJson?.sessionContinuity).toBeUndefined();
    expect(await notices(f.issue.id)).toHaveLength(0);
    process.stdout.write(`NAMEDFRESH normal-resume ${f.run.id} retained=${saved.nativeSessionId} no-receipt no-notice\n`);
  });

  it.each(["configFreshness", "credentialIdentity"] as const)("does not double name an already recorded %s reset", async kind => {
    const f = await conversation();
    f.prep.task.context = { ...f.prep.task.context, explicitFreshSession: true, forceFreshSession: true };
    const prepared = await prepare(f);
    expect(prepared.resetTaskSession).toBe(true);
    const configFreshness = kind === "credentialIdentity"
      ? { session: { reset: false, credentialIdentityResetRunId: f.run.id } }
      : f.input.session.configFreshness!;
    await db.update(heartbeatRuns).set({ resultJson: { configFreshness } }).where(eq(heartbeatRuns.id, f.run.id));
    f.input.session.configFreshness = { session: { reset: false } }; // A later calculation must not erase the recorded reset.
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected reset native execution");
    await providerTurn(selected.nativeExecution);
    const saved = await read(f.run.id);
    expect(saved.nativeSessionId).not.toBe(f.execution.session.normalizedSessionId);
    expect(saved.runnerProfileJson?.sessionContinuity).toBeUndefined();
    const comments = await notices(f.issue.id);
    expect(comments).toHaveLength(1); // Exactly the unchanged stock reset marker.
    expect(comments[0].metadata?.sections).toEqual([]);
    process.stdout.write(`NAMEDFRESH ${kind}-reset ${f.run.id} no-double-receipt no-double-notice\n`);
  });

  // v6: selection below is the actual detached production call, never the
  // legacy name-waiting wrapper. RLS pauses only the expensive history read;
  // provider receipts, row locks, marker writes and activity are real PostgreSQL.
  async function productionFreshFixture(pointerOnly = false) {
    const f = await conversation();
    if (pointerOnly) {
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.priorRun.id));
      await db.update(heartbeatRuns).set({ runnerProfileJson: null, sessionIdAfter: null }).where(eq(heartbeatRuns.id, f.priorRun.id));
      const [pointer] = await db.update(agentTaskSessions).set({ lastRunId: null }).where(eq(agentTaskSessions.id, f.pointer.id)).returning();
      f.prep.session.taskSession = pointer;
    } else {
      await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
      f.prep.session.taskSession = null;
      f.prep.session.taskSessionDecodedParams = null;
    }
    await prepare(f);
    return f;
  }

  async function descriptorGate(delaySeconds: number | null) {
    await db.execute(sql`create sequence nf6_descriptor_attempts`);
    await db.execute(sql`create role nf6_descriptor nologin`);
    await db.execute(sql`grant usage on schema public to nf6_descriptor`);
    await db.execute(sql`grant all on all tables in schema public to nf6_descriptor`);
    await db.execute(sql`grant all on all sequences in schema public to nf6_descriptor`);
    await db.execute(sql`create function nf6_descriptor_delay() returns boolean language plpgsql as $$
      begin
        if current_query() like '%e.payload#>>%' and nextval('nf6_descriptor_attempts') = 1 then
          ${delaySeconds === null ? sql`perform pg_advisory_xact_lock(905060);` : sql`perform pg_sleep(${sql.raw(String(delaySeconds))});`}
        end if;
        return true;
      end $$`);
    await db.execute(sql`alter table heartbeat_runs enable row level security`);
    await db.execute(sql`create policy nf6_descriptor_read on heartbeat_runs for select to nf6_descriptor using (nf6_descriptor_delay())`);
    await db.execute(sql`create policy nf6_descriptor_update on heartbeat_runs for update to nf6_descriptor using (true) with check (true)`);
    const url = new URL(database.connectionString);
    url.searchParams.set('options', '-c role=nf6_descriptor');
    const reader = createDb(url.toString(), { applicationName: 'nf6-descriptor' });
    const barrier = delaySeconds === null ? await db.$client.reserve() : null;
    if (barrier) await barrier.unsafe('select pg_advisory_lock(905060)');
    let held = Boolean(barrier);
    const release = async () => {
      if (!held) return;
      held = false;
      await barrier!.unsafe('select pg_advisory_unlock(905060)');
      barrier!.release();
    };
    return { reader, release, async cleanup() {
      await release();
      await reader.$client.end();
      await db.execute(sql`drop policy nf6_descriptor_read on heartbeat_runs`);
      await db.execute(sql`drop policy nf6_descriptor_update on heartbeat_runs`);
      await db.execute(sql`alter table heartbeat_runs disable row level security`);
      await db.execute(sql`drop function nf6_descriptor_delay()`);
      await db.execute(sql`drop owned by nf6_descriptor`);
      await db.execute(sql`drop role nf6_descriptor`);
      await db.execute(sql`drop sequence nf6_descriptor_attempts`);
    } };
  }
  const settled = async (runId: string) => vi.waitFor(() => expect(diagnosticsSettled.has(runId)).toBe(true), { timeout: 12_000, interval: 5 });
  const waitForSql = async (query: ReturnType<typeof sql>) => vi.waitFor(async () => expect((await db.execute(query)).length).toBeGreaterThan(0), { timeout: 5_000, interval: 5 }).catch(async error => {
    process.stdout.write(`NF6_WAIT_FAILURE ${JSON.stringify(await db.execute(sql`select application_name, state, wait_event_type, wait_event, left(query, 300) as query from pg_stat_activity where datname = current_database()`))}\n`);
    throw error;
  });
  async function raceResult(runId: string, issueId: string) {
    const run = await read(runId);
    const markers = (await notices(issueId)).filter(c => c.metadata?.sourceRunId === runId && c.presentation?.kind === 'system_notice' && c.conversationSessionGeneration !== null);
    return { runId, continuity: run.runnerProfileJson?.sessionContinuity as Record<string, unknown> | undefined,
      markers, named: markers.length === 1 && JSON.stringify(markers[0].metadata?.sections).includes('Reason') };
  }
  function expectOneNamed(result: Awaited<ReturnType<typeof raceResult>>) {
    expect(result.markers).toHaveLength(1);
    expect(result.named).toBe(true);
    expect(result.continuity?.noticeId).toBe(result.markers[0].id);
  }

  it('production order: descriptor before session.started has one named marker', async () => {
    const f = await productionFreshFixture();
    diagnosticsSettled.delete(f.run.id);
    const selected = await selectRuntimeWithoutWaiting(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error('Expected selected runtime');
    // Realistic provider startup latency; never wait for the diagnostic/name
    // before dispatch. The un-delayed production descriptor naturally wins.
    await new Promise(resolve => setTimeout(resolve, 1_100));
    expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toBeDefined();
    expect(await notices(f.issue.id)).toHaveLength(0);
    await providerTurn(selected.nativeExecution);
    await settled(f.run.id);
    const result = await raceResult(f.run.id, f.issue.id);
    process.stdout.write(`NF6_BEFORE ${JSON.stringify(result)}\n`);
    expectOneNamed(result);
  });

  it.each([false, true])('production order: descriptor after session.started repairs base or absent marker (pointerOnly=%s)', async pointerOnly => {
    const f = await productionFreshFixture(pointerOnly);
    const gate = await descriptorGate(null);
    diagnosticsSettled.delete(f.run.id);
    try {
      const selected = await selectRuntimeWithoutWaiting(gate.reader, f.input);
      if (!selected.selected || !selected.nativeExecution) throw new Error('Expected selected runtime');
      await waitForSql(sql`select 1 from pg_stat_activity where application_name = 'nf6-descriptor' and wait_event = 'advisory'`);
      await providerTurn(selected.nativeExecution);
      const before = await raceResult(f.run.id, f.issue.id);
      expect(before.markers).toHaveLength(pointerOnly ? 0 : 1);
      expect(before.named).toBe(false);
      await gate.release();
      await settled(f.run.id);
      const after = await raceResult(f.run.id, f.issue.id);
      process.stdout.write(`NF6_AFTER ${JSON.stringify({ pointerOnly, before, after })}\n`);
      expectOneNamed(after);
      if (before.markers.length) expect(after.markers[0].id).toBe(before.markers[0].id);
      const activities = await db.execute(sql`select id, details from activity_log where run_id = ${f.run.id} and action = 'issue.conversation_session_started'`);
      expect(activities).toHaveLength(1);
    } finally {
      await gate.release();
      await settled(f.run.id);
      await gate.cleanup();
    }
  });

  it.each(['port', 'descriptor'] as const)('production order: forced interleaving, %s owns issue lock first, exactly one row', async first => {
    const f = await productionFreshFixture();
    const gate = await descriptorGate(null);
    const barrier = await db.$client.reserve();
    await barrier.unsafe('select pg_advisory_lock(905061)');
    let held = true;
    const releaseMarker = async () => {
      if (!held) return;
      held = false;
      await barrier.unsafe('select pg_advisory_unlock(905061)');
      barrier.release();
    };
    await db.execute(sql`create function nf6_hold_marker() returns trigger language plpgsql as $$ begin
      if NEW.metadata->>'sourceRunId' = '${sql.raw(f.run.id)}' then perform pg_advisory_xact_lock(905061); end if;
      return NEW; end $$`);
    await db.execute(sql`create trigger nf6_hold_marker before insert on issue_comments for each row execute function nf6_hold_marker()`);
    diagnosticsSettled.delete(f.run.id);
    let turning: Promise<unknown> | undefined;
    let portDb: Db | undefined;
    let portBarrier: Awaited<ReturnType<typeof db.$client.reserve>> | undefined;
    let portHeld = false;
    const releasePort = async () => {
      if (!portHeld) return;
      portHeld = false;
      await portBarrier!.unsafe('select pg_advisory_unlock(905062)');
      portBarrier!.release();
    };
    if (first === 'descriptor') {
      await db.execute(sql`create function nf6_hold_port_read() returns boolean language plpgsql as $$ begin
        if current_setting('application_name') = 'nf6-port' and current_query() like '%for no key update%'
          then perform pg_advisory_xact_lock(905062); end if; return true; end $$`);
      await db.execute(sql`alter table issues enable row level security`);
      await db.execute(sql`create policy nf6_port_read on issues for select to nf6_descriptor using (nf6_hold_port_read())`);
      await db.execute(sql`create policy nf6_port_update on issues for update to nf6_descriptor using (true) with check (true)`);
      const url = new URL(database.connectionString);
      url.searchParams.set('options', '-c role=nf6_descriptor');
      portDb = createDb(url.toString(), { applicationName: 'nf6-port' });
      portBarrier = await db.$client.reserve();
      await portBarrier.unsafe('select pg_advisory_lock(905062)');
      portHeld = true;
    }
    try {
      const selected = await selectRuntimeWithoutWaiting(gate.reader, f.input);
      if (!selected.selected || !selected.nativeExecution) throw new Error('Expected selected runtime');
      await waitForSql(sql`select 1 from pg_stat_activity where application_name = 'nf6-descriptor' and wait_event = 'advisory'`);
      turning = providerTurn(selected.nativeExecution, false, portDb);
      void turning.catch(() => undefined);
      if (first === 'descriptor') {
        // The real port has committed session.started but has not locked the
        // issue. Let the detached descriptor win the issue lock and insertion.
        await waitForSql(sql`select 1 from pg_stat_activity where application_name = 'nf6-port' and wait_event = 'advisory'`);
        await gate.release();
      }
      await waitForSql(sql`select 1 from pg_stat_activity where query like 'insert into "issue_comments"%' and wait_event = 'advisory'`);
      if (first === 'descriptor') await releasePort(); else await gate.release();
      const blockedWriter = first === 'port' ? 'nf6-descriptor' : 'nf6-port';
      // issues has enough columns to exceed track_activity_query_size. Match
      // actual blocking PIDs, not the truncated tail of that SELECT text.
      const contention = sql`select w.pid, w.application_name, w.wait_event, b.pid as blocking_pid,
        b.application_name as blocking_application from pg_stat_activity w
        cross join lateral unnest(pg_blocking_pids(w.pid)) blockers(pid)
        join pg_stat_activity b on b.pid = blockers.pid
        where w.application_name = ${blockedWriter} and w.wait_event <> 'advisory'
          and b.query like 'insert into "issue_comments"%'`;
      await waitForSql(contention);
      const observedContention = await db.execute(contention);
      expect(await notices(f.issue.id)).toHaveLength(0); // Insertion is not committed yet.
      await releaseMarker();
      await turning;
      await settled(f.run.id);
      const result = await raceResult(f.run.id, f.issue.id);
      process.stdout.write(`NF6_INTERLEAVE ${JSON.stringify({ first, observedContention, ...result })}\n`);
      expectOneNamed(result);
    } finally {
      await releaseMarker(); await releasePort(); await gate.release();
      await turning?.catch(() => undefined);
      await settled(f.run.id);
      await db.execute(sql`drop trigger nf6_hold_marker on issue_comments`);
      await db.execute(sql`drop function nf6_hold_marker()`);
      if (portDb) {
        await portDb.$client.end();
        await db.execute(sql`drop policy nf6_port_read on issues`);
        await db.execute(sql`drop policy nf6_port_update on issues`);
        await db.execute(sql`alter table issues disable row level security`);
        await db.execute(sql`drop function nf6_hold_port_read()`);
      }
      await gate.cleanup();
    }
  });

  it('v8 reused-base-row upgrade republishes the one start activity/live event exactly once', async () => {
    const f = await productionFreshFixture();
    const gate = await descriptorGate(null);
    diagnosticsSettled.delete(f.run.id);
    const events: Array<Record<string, unknown>> = [];
    let unsubscribe = () => {};
    try {
      const selected = await selectRuntimeWithoutWaiting(gate.reader, f.input);
      if (!selected.selected || !selected.nativeExecution) throw new Error('Expected selected runtime');
      await waitForSql(sql`select 1 from pg_stat_activity where application_name = 'nf6-descriptor' and wait_event = 'advisory'`);
      await providerTurn(selected.nativeExecution);
      const before = await raceResult(f.run.id, f.issue.id);
      expect(before.markers).toHaveLength(1);
      expect(before.named).toBe(false);
      const beforeActivities = await db.execute(sql`select * from activity_log where run_id = ${f.run.id}`);
      expect(beforeActivities).toHaveLength(1);
      unsubscribe = subscribeCompanyLiveEvents(f.run.companyId, event => {
        if (event.type === 'activity.logged' && event.payload.runId === f.run.id) events.push(event.payload);
      });
      await gate.release();
      await settled(f.run.id);
      const after = await raceResult(f.run.id, f.issue.id);
      expectOneNamed(after);
      expect(after.markers[0].id).toBe(before.markers[0].id);
      const input = { companyId: f.run.companyId, agentId: f.agent.id, issueId: f.issue.id,
        runId: f.run.id, nativeSessionId: (await read(f.run.id)).nativeSessionId!,
        continuity: after.continuity as unknown as Parameters<typeof persistFreshSessionSelection>[1]['continuity'] };
      await Promise.all([persistFreshSessionSelection(db, input), persistFreshSessionSelection(db, input)]);
      const saved = await read(f.run.id);
      const [started] = await db.select().from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.runId, f.run.id), eq(heartbeatRunEvents.eventType, 'session.started')));
      const execution = selected.nativeExecution;
      const port = new PaperclipControlPlanePort(db, { ...execution.binding, sessionId: saved.nativeSessionId!,
        sourceInstanceId: saved.runnerInstanceId!, controlPlaneSourceInstanceId: `control-${saved.id}`,
        completionContractId: execution.completionContract.id, completionContractSha256: execution.completionContract.sha256 });
      expect((await port.appendEvent(started.payload!.prpEvent as unknown as PrpEvent)).disposition).toBe('duplicate');
      const activities = await db.execute(sql`select * from activity_log where run_id = ${f.run.id}`);
      process.stdout.write(`NF8_PUBLICATION ${JSON.stringify({ runId: f.run.id, markerId: after.markers[0].id,
        activityId: activities[0]?.id, activityCount: activities.length, upgradeLiveEventCount: events.length, events })}\n`);
      expect(activities).toHaveLength(1);
      expect(activities[0].id).toBe(beforeActivities[0].id);
      expect(activities[0].details).toMatchObject({ commentId: before.markers[0].id, reason: 'task_row_missing' });
      expect(events).toHaveLength(1);
      expect(events[0]).toMatchObject({ action: 'issue.conversation_session_started', entityId: f.issue.id,
        details: { commentId: before.markers[0].id, sourceRunId: f.run.id, reason: 'task_row_missing' } });
    } finally {
      unsubscribe(); await gate.release(); await settled(f.run.id); await gate.cleanup();
    }
  });

  it('v8 forced run-then-issue interleaving cannot deadlock detached naming', async () => {
    const f = await fixture();
    const nativeSessionId = randomUUID();
    await db.update(heartbeatRuns).set({ runtimeMode: 'native', nativeIssueId: f.issue.id, nativeSessionId })
      .where(eq(heartbeatRuns.id, f.run.id));
    const writer = createDb(database.connectionString, { applicationName: 'nf8-name-writer' });
    const recovery = createDb(database.connectionString, { applicationName: 'nf8-run-first' });
    let runLocked!: () => void;
    let lockIssue!: () => void;
    const locked = new Promise<void>(resolve => { runLocked = resolve; });
    const proceed = new Promise<void>(resolve => { lockIssue = resolve; });
    const visited: string[] = [];
    const competing = recovery.transaction(async tx => {
      await tx.execute(sql`set local statement_timeout = '5s'`);
      await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)).for('update');
      visited.push('recovery:run'); runLocked();
      await proceed;
      await tx.select().from(issues).where(eq(issues.id, f.issue.id)).for('update');
      visited.push('recovery:issue');
    });
    void competing.catch(() => undefined);
    let naming: Promise<void> | undefined;
    try {
      await locked;
      naming = persistFreshSessionSelection(writer, { companyId: f.run.companyId, agentId: f.agent.id,
        issueId: f.issue.id, runId: f.run.id, nativeSessionId, continuity: {
          freshWithPriorConversation: true, reason: 'task_row_missing', previousNativeSessionId: null,
          previousProviderSessionId: null,
        } });
      void naming.catch(() => undefined);
      const contention = sql`select w.pid, w.query, w.wait_event, b.application_name as blocker
        from pg_stat_activity w cross join lateral unnest(pg_blocking_pids(w.pid)) p(pid)
        join pg_stat_activity b on b.pid = p.pid where w.application_name = 'nf8-name-writer'
          and b.application_name = 'nf8-run-first' and w.wait_event_type = 'Lock'`;
      await waitForSql(contention);
      const observed = await db.execute(contention);
      visited.push('naming:waiting-on-run');
      lockIssue();
      const results = await Promise.allSettled([competing, naming]);
      process.stdout.write(`NF8_LOCK_ORDER ${JSON.stringify({ runId: f.run.id, issueId: f.issue.id, visited, observed,
        results: results.map(r => r.status === 'fulfilled' ? r : { status: r.status, reason: String(r.reason),
          code: r.reason?.code ?? r.reason?.cause?.code, cause: r.reason?.cause?.message }) })}\n`);
      expect(results.map(r => r.status)).toEqual(['fulfilled', 'fulfilled']);
      expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({ reason: 'task_row_missing' });
    } finally {
      lockIssue(); await Promise.allSettled([competing, ...(naming ? [naming] : [])]);
      await writer.$client.end(); await recovery.$client.end();
    }
  });

  it('v8 bounded issue contention drops the name once, warns/counts it, and preserves the other transaction and turn', async () => {
    const f = await productionFreshFixture();
    const recovery = createDb(database.connectionString, { applicationName: 'nf8-issue-first' });
    let issueLocked!: () => void;
    let releaseIssue!: () => void;
    const locked = new Promise<void>(resolve => { issueLocked = resolve; });
    const release = new Promise<void>(resolve => { releaseIssue = resolve; });
    const warnings: Array<Record<string, unknown>> = [];
    const originalWarn = logger.warn.bind(logger);
    const warn = vi.spyOn(logger, 'warn').mockImplementation(((fields: Record<string, unknown>, message: string) => {
      if (message === 'Could not describe NAMED fresh-session selection; continuing without sessionContinuity') warnings.push(fields);
      originalWarn(fields, message);
    }) as typeof logger.warn);
    const competing = recovery.transaction(async tx => {
      // Match checkpoint publication: allow admission's FK KEY SHARE while
      // excluding the detached writer's NO KEY UPDATE on this issue.
      await tx.select().from(issues).where(eq(issues.id, f.issue.id)).for('no key update');
      issueLocked(); await release;
      // Opposite order to the name: it must release its run lock on timeout,
      // without aborting this checkpoint-style transaction or scheduling retry.
      await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)).for('update');
    });
    void competing.catch(() => undefined);
    diagnosticsSettled.delete(f.run.id);
    try {
      await locked;
      const selected = await selectRuntimeWithoutWaiting(db, f.input);
      if (!selected.selected || !selected.nativeExecution) throw new Error('Expected selected runtime');
      await settled(f.run.id);
      const saved = await read(f.run.id);
      expect(saved.runnerProfileJson?.sessionContinuity).toBeUndefined();
      expect(warnings).toHaveLength(1);
      expect(warnings[0]).toMatchObject({ runId: f.run.id, diagnosticOutcome: 'dropped', freshSessionNameDrops: expect.any(Number) });
      const error = warnings[0].err as { code?: string; cause?: { code?: string } };
      expect(error.code ?? error.cause?.code).toBe('55P03');
      releaseIssue();
      const outcome = await competing.then(() => 'committed', error => String(error));
      expect(outcome).toBe('committed');
      await providerTurn(selected.nativeExecution);
      expect((await read(f.run.id)).nativeSessionId).toBe(saved.nativeSessionId);
      process.stdout.write(`NF8_DROP ${JSON.stringify({ runId: f.run.id, outcome, warningCount: warnings.length,
        code: error.code ?? error.cause?.code, drops: warnings[0].freshSessionNameDrops,
        selectedSession: saved.nativeSessionId, finalSession: (await read(f.run.id)).nativeSessionId })}\n`);
    } finally {
      releaseIssue(); await competing.catch(() => undefined); await settled(f.run.id);
      warn.mockRestore(); await recovery.$client.end();
    }
  });

  it('production order COUNT: twenty realistic detached descriptor timings', async () => {
    const rows: Array<Record<string, unknown>> = [];
    // Seeded uniform draws make v5/head use identical 0-6s / 1-3s schedules.
    let seed = 606;
    const draw = () => { seed = (Math.imul(1664525, seed) + 1013904223) >>> 0; return seed / 2 ** 32; };
    await db.execute(sql`create table nf6_marker_audit (run_id uuid, marker_id uuid, named boolean, inserted_at timestamptz default clock_timestamp())`);
    await db.execute(sql`create function nf6_audit_marker() returns trigger language plpgsql as $$ begin
      insert into nf6_marker_audit (run_id, marker_id, named) values ((NEW.metadata->>'sourceRunId')::uuid, NEW.id,
        coalesce(NEW.metadata->'sections', '[]'::jsonb)::text like '%Reason%'); return NEW; end $$`);
    await db.execute(sql`create trigger nf6_audit_marker after insert on issue_comments for each row execute function nf6_audit_marker()`);
    try {
    for (let index = 0; index < 20; index++) {
      await db.execute(sql`truncate table companies restart identity cascade`);
      const descriptorMs = Math.floor(draw() * 6001), startedMs = 1000 + Math.floor(draw() * 2001);
      const f = await productionFreshFixture();
      const gate = await descriptorGate(descriptorMs / 1000);
      diagnosticsSettled.delete(f.run.id);
      try {
        const selected = await selectRuntimeWithoutWaiting(gate.reader, f.input);
        if (!selected.selected || !selected.nativeExecution) throw new Error('Expected selected runtime');
        await new Promise(resolve => setTimeout(resolve, startedMs));
        const beforeStart = (await read(f.run.id)).runnerProfileJson?.sessionContinuity !== undefined;
        await providerTurn(selected.nativeExecution);
        const [atMarker] = await db.execute(sql`select * from nf6_marker_audit where run_id = ${f.run.id}`);
        await settled(f.run.id);
        const final = await raceResult(f.run.id, f.issue.id);
        const row = { index, runId: f.run.id, descriptorMs, startedMs, namePresentBeforeStart: beforeStart,
          nameLandedAfterMarker: !atMarker.named, namedAtMarker: atMarker.named,
          finalNamed: final.named, noticeId: final.continuity?.noticeId ?? null, markerId: final.markers[0]?.id ?? null,
          markerCount: final.markers.length };
        rows.push(row);
        process.stdout.write(`NF6_COUNT_ROW ${JSON.stringify(row)}\n`);
        expect(final.markers).toHaveLength(1);
        if (!process.env.NAMEDFRESH_RACE_BASELINE) expectOneNamed(final);
      } finally { await settled(f.run.id); await gate.cleanup(); }
    }
    const report = { variant: process.env.NAMEDFRESH_RACE_BASELINE ? 'v5' : 'v6', N: 20, seed: 606,
      nameLandedAfterMarker: rows.filter(row => row.nameLandedAfterMarker).length,
      missingNamedNotices: rows.filter(row => !row.finalNamed || !row.noticeId).length,
      rows };
    process.stdout.write(`NF6_COUNT ${JSON.stringify(report)}\n`);
    if (process.env.NAMEDFRESH_RACE_REPORT) await writeFile(process.env.NAMEDFRESH_RACE_REPORT, JSON.stringify(report, null, 2) + '\n');
    } finally {
      await db.execute(sql`drop trigger nf6_audit_marker on issue_comments`);
      await db.execute(sql`drop function nf6_audit_marker()`);
      await db.execute(sql`drop table nf6_marker_audit`);
    }
  }, 180_000);
});
