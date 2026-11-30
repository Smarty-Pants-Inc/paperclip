// BUGS-05: real PG + preparation/selection/notice road. No service mocks.
// Provider output/checkpoints are the controlled provider boundary; no provider credentials or server.
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PassThrough } from "node:stream";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agentTaskSessions, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "./session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { issueService } from "../issues.js";
import { attachPaperclipSessionMetadataToSessionParams } from "./workspaces.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { removeRuntimeAssetTree } from "../native-runtime/runtime-asset-retention.js";
import { PaperclipControlPlanePort } from "../native-runtime/paperclip-control-plane-port.js";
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
  beforeAll(async () => {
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

  async function providerTurn(execution: NativeExecutionInput) {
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
    const completion = executeNativeSession({ input: execution, backend: createNativeSessionBackend(execution, {
      runnerInstanceId: runnerId, codexTransportFactory: () => transport,
    }), controlPlane: port, runnerInstanceId: runnerId, controlPlaneInstanceId: `control-${saved.id}`,
      persistedSession: checkpoint, signal: abort.signal, requireSessionCloseBeforeReturn: true });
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
    expect(comments[0].body).toBe("This reply started a new conversation: the agent does not have the earlier one in front of it. Your earlier messages and files are still here.");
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

  it("does not acknowledge a missing named notice; duplicate event replay repairs it once", async () => {
    const f = await conversation();
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, f.pointer.id));
    f.prep.session.taskSession = null;
    f.prep.session.taskSessionDecodedParams = null;
    await prepare(f);
    const selected = await selectHeartbeatRuntime(db, f.input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected fresh selection");
    await db.execute(sql`alter table issue_comments add constraint namedfresh_notice_guard
      check (body <> 'This reply started a new conversation: the agent does not have the earlier one in front of it. Your earlier messages and files are still here.')`);
    try {
      await expect(providerTurn(selected.nativeExecution)).rejects.toThrow();
      expect((await read(f.run.id)).runnerProfileJson?.sessionContinuity).toMatchObject({ freshWithPriorConversation: true });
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
