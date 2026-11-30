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
import { describeFreshSessionSelection } from "./session-continuity.js";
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

  async function providerTurn(execution: NativeExecutionInput, markerFailureCell = false) {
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
    const port = new PaperclipControlPlanePort(db, { ...execution.binding, sessionId: execution.session.normalizedSessionId!,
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
});
