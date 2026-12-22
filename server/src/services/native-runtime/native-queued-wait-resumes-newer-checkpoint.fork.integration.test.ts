// Fork: a queued run that waited while a newer run of the same task session
// wrote an accepted checkpoint resumes that newest checkpoint. The creation
// cutoff still refuses unaccepted or incompatible newer progress.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeEach, expect, it } from "vitest";
import {
  agentTaskSessions,
  agents,
  environmentLeases,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
} from "@paperclipai/db";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { createHeartbeatRunPreparation } from "../heartbeat/run-preparation.js";
import { selectHeartbeatRuntime } from "../heartbeat/runtime-selection.js";
import { prepareHeartbeatTaskContext } from "../heartbeat/task-context.js";
import { toEnvironmentLease } from "../environments.js";
import { issueService } from "../issues.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { resolveHeartbeatNativeRuntimeMode } from "./runtime-mode.js";

function openingPrompt(execution: NativeExecutionInput) {
  return "continuationPrompt" in execution && typeof execution.continuationPrompt === "string"
    ? execution.continuationPrompt : execution.task.prompt;
}

// Ours (fork-only): a run's runtime selection takes the newest accepted
// checkpoint of its task session, even when a later-created run wrote it while
// this run waited in the queue. The run keeps its own queued input: each message
// is delivered once, and a message the newer run already delivered is not sent
// again. A newer run on another session, or an incompatible newer checkpoint,
// still does not continue this run's conversation.
describeEmbeddedPostgres("a queued run past a newer checkpoint of the same task session", () => {
  const ctx = useEmbeddedPostgres("paperclip-queued-newer-checkpoint-");
  beforeEach(() => {
    const home = createIsolatedTestHome();
    const previous = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = home.home;
    return () => {
      if (previous === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previous;
      home.cleanup();
    };
  });

  const at = (minuteOffset: number) => new Date(Date.UTC(2026, 11, 21, 12, 0, 0) + minuteOffset * 60_000);

  async function seed() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Queued newer checkpoint");
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: "Worker", role: "engineer", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" }, runtimeConfig: {}, permissions: {},
    }).returning();
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({
      id: issueId, companyId, title: "Wait for the queued run", status: "in_progress", priority: "medium",
      workMode: "standard", assigneeAgentId: agent!.id, responsibleUserId: userId,
    });
    const preparation = createHeartbeatRunPreparation(ctx.db);
    return { companyId, userId, actor, agentId: agent!.id, issueId, preparation };
  }

  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function taskSession(f: Fixture, input: { sessionId: string; providerSessionId: string; lastRunId: string | null }) {
    const rows = await ctx.db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, f.companyId), eq(agentTaskSessions.agentId, f.agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, f.issueId)));
    if (rows[0]) {
      await ctx.db.update(agentTaskSessions).set({
        sessionParamsJson: { sessionId: input.sessionId }, sessionDisplayId: input.providerSessionId,
        lastRunId: input.lastRunId, updatedAt: new Date(),
      }).where(eq(agentTaskSessions.id, rows[0].id));
    } else {
      await ctx.db.insert(agentTaskSessions).values({
        companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
        sessionParamsJson: { sessionId: input.sessionId }, sessionDisplayId: input.providerSessionId,
        lastRunId: input.lastRunId,
      });
    }
  }

  async function select(f: Fixture, runId: string, input: { taskResumeSessionId: string | null }) {
    const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [agent] = await ctx.db.select().from(agents).where(eq(agents.id, f.agentId));
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const issueContext = await f.preparation.getIssueExecutionContext(f.companyId, f.issueId);
    const context: Record<string, unknown> = { ...(run!.contextSnapshot as Record<string, unknown>) };
    const [pointer] = await ctx.db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, f.companyId), eq(agentTaskSessions.agentId, f.agentId),
      eq(agentTaskSessions.adapterType, "paperclip_runner"), eq(agentTaskSessions.taskKey, f.issueId)));
    const prepared = await prepareHeartbeatTaskContext(ctx.db, {
      run: run!, agent: agent!,
      task: {
        issueRef: issueContext, issueContext, context,
        taskSession: pointer ? { lastRunId: pointer.lastRunId, sessionParamsJson: pointer.sessionParamsJson,
          sessionDisplayId: pointer.sessionDisplayId } : null,
      },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {} },
      services: { issuesSvc: issueService(ctx.db), getPinnedSkillTestContext: f.preparation.getPinnedSkillTestContext },
    });
    const [lease] = await ctx.db.insert(environmentLeases).values({
      companyId: f.companyId, issueId: f.issueId, heartbeatRunId: runId,
    }).returning();
    return selectHeartbeatRuntime(ctx.db, {
      run: run!, agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run!, enabled: true,
        runtimeConfig: {}, adapterConfig: agent!.adapterConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext, context, ...prepared, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: input.taskResumeSessionId,
        isFailedChatRunRetry: false, getFreshSessionHandoff: undefined },
      workspace: { persistedExecutionWorkspace: null,
        executionWorkspace: { cwd: process.env.PAPERCLIP_HOME!, repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: toEnvironmentLease(lease!) } },
      config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null,
        agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: issueService(ctx.db), runtimeEnv: {},
      onAdapterEvent: async () => {}, onNativeLifecycleSelected() {},
      onProviderResourceDisposition() {}, onNativeOwnershipHeld() {}, stopControllerLease() {},
    });
  }

  /** The selected run accepted its turn and saved its checkpoint as a succeeded writer. */
  async function complete(f: Fixture, runId: string, selected: Awaited<ReturnType<typeof select>>,
    options: { sessionResumed: boolean; incompatibleFingerprint?: boolean }) {
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    const [row] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const profile = (row!.runnerProfileJson ?? {}) as Record<string, unknown>;
    const execution = selected.nativeExecution;
    const sessionId = execution.session.normalizedSessionId!;
    const existing = (profile.sessionCheckpoint ?? {}) as Record<string, unknown>;
    const providerSessionId = typeof existing.providerSessionId === "string"
      ? existing.providerSessionId : `provider-${sessionId}`;
    const checkpoint = {
      ...existing,
      backendKind: existing.backendKind ?? "runner",
      driverKind: existing.driverKind ?? execution.session.driverKind,
      sessionId: existing.sessionId ?? providerSessionId,
      providerSessionId,
      cursor: "2",
      identity: { runId, sessionId, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId },
      semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "Done." },
      terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded",
        reportedWorkDisposition: "done" },
      activeTurnId: null,
      terminalTurns: [{ turnId: `turn-${runId}`, state: "completed" }],
      pendingRuntimeRequests: [],
      lineage: [{ threadId: providerSessionId }],
    };
    const resultJson = { prpRunTerminalState: "succeeded", terminal: checkpoint.terminal,
      result: { summary: "Done.", reportedWorkDisposition: "done" } };
    await ctx.db.update(heartbeatRuns).set({
      status: "succeeded", startedAt: row!.startedAt ?? row!.createdAt, finishedAt: new Date(), resultJson,
      runnerProfileJson: {
        ...profile,
        ...(options.incompatibleFingerprint ? { nativeToolContractFingerprint: "stale-fingerprint" } : {}),
        sessionCheckpoint: checkpoint,
      },
    }).where(eq(heartbeatRuns.id, runId));
    const [live] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const resultId = randomUUID();
    await ctx.db.insert(nativeRunResults).values({
      id: resultId, companyId: f.companyId, issueId: f.issueId, runId, completionContractId: live!.completionContractId!,
      serverFingerprint: `result-${runId}`, schemaStatus: "accepted", resultJson, canonicalSha256: "a".repeat(64),
    });
    await ctx.db.update(nativeRunFinalizations).set({ phase: "committed", resultId })
      .where(eq(nativeRunFinalizations.runId, runId));
    await ctx.db.insert(heartbeatRunEvents).values([
      { companyId: f.companyId, agentId: f.agentId, runId, seq: 1, eventType: options.sessionResumed ? "session.resumed" : "session.started",
        payload: { prpEvent: { payload: { providerSessionId } } } },
      { companyId: f.companyId, agentId: f.agentId, runId, seq: 2, eventType: "turn.accepted", payload: {} },
    ]);
    await taskSession(f, { sessionId, providerSessionId, lastRunId: runId });
    return { sessionId, providerSessionId };
  }

  async function insertRun(f: Fixture, input: { id: string; createdAt: Date; status: string;
    context: Record<string, unknown>; nativeSessionId?: string | null }) {
    await ctx.db.insert(heartbeatRuns).values({
      id: input.id, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, status: input.status,
      nativeIssueId: f.issueId, nativeSessionId: input.nativeSessionId ?? null,
      invocationSource: "automation", triggerDetail: "system", createdAt: input.createdAt,
      startedAt: input.status === "running" ? input.createdAt : null, contextSnapshot: input.context,
      responsibleUserId: f.userId,
    });
  }

  /** A base session writer completed before the waiting run was created. */
  async function establishedSession(f: Fixture) {
    const id = randomUUID();
    await insertRun(f, { id, createdAt: at(-60), status: "running", context: { issueId: f.issueId, taskId: f.issueId } });
    await ctx.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, f.issueId));
    const selected = await select(f, id, { taskResumeSessionId: null });
    if (!selected.selected || !selected.nativeExecution) throw new Error("base selection failed");
    const saved = await complete(f, id, selected, { sessionResumed: false });
    return { runId: id, ...saved };
  }

  it("resumes the newest accepted checkpoint written by a later-created run without resending delivered input", async () => {
    const f = await seed();
    const base = await establishedSession(f);
    const firstMessage = "First queued message for the waiting run";
    const laterMessage = "Later message the newer run carried";
    const [m1] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: firstMessage, createdAt: at(-50), updatedAt: at(-50),
    }).returning();
    const waitingRunId = randomUUID();
    await insertRun(f, { id: waitingRunId, createdAt: at(-48), status: "queued",
      context: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", wakeCommentId: m1!.id,
        wakeCommentIds: [m1!.id], source: "issue.comment" } });
    const [m2] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: laterMessage, createdAt: at(-13), updatedAt: at(-13),
    }).returning();
    const newerRunId = randomUUID();
    await insertRun(f, { id: newerRunId, createdAt: at(-12), status: "running", nativeSessionId: base.sessionId,
      context: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", wakeCommentId: m2!.id,
        wakeCommentIds: [m2!.id], source: "issue.comment" } });
    await ctx.db.update(issues).set({ executionRunId: newerRunId }).where(eq(issues.id, f.issueId));
    const newerSelected = await select(f, newerRunId, { taskResumeSessionId: base.sessionId });
    expect(newerSelected.selected, "the newer run starts on the task session").toBe(true);
    const newer = await complete(f, newerRunId, newerSelected, { sessionResumed: true });
    expect(newer.sessionId).toBe(base.sessionId);
    const [newerProfile] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, newerRunId));
    const deliveredByNewer = Object.keys((newerProfile!.runnerProfileJson as Record<string, any>)
      .nativeDeliveredContinuationMessages ?? {});
    expect(deliveredByNewer, "the newer run delivered both waiting messages").toEqual(expect.arrayContaining([m1!.id, m2!.id]));

    // The waiting run starts after its later-created sibling already succeeded.
    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, waitingRunId));
    await ctx.db.update(issues).set({ executionRunId: waitingRunId }).where(eq(issues.id, f.issueId));
    const selected = await select(f, waitingRunId, { taskResumeSessionId: base.sessionId });
    expect(selected.selected).toBe(true);
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    const selectedSessionId = selected.nativeExecution.session.normalizedSessionId;
    await expect.poll(async () => {
      const [row] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waitingRunId));
      const reason = (row!.runnerProfileJson as Record<string, any> | null)?.sessionContinuity?.reason ?? null;
      return { reason, sessionId: row!.nativeSessionId, selectedSessionId };
    }).toMatchObject({ reason: null, selectedSessionId: base.sessionId, sessionId: base.sessionId });
    const [waitingProfile] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waitingRunId));
    const profile = waitingProfile!.runnerProfileJson as Record<string, any>;
    expect(profile.sessionCheckpoint).toMatchObject({
      providerSessionId: newer.providerSessionId,
      identity: { runId: waitingRunId, sessionId: base.sessionId, issueId: f.issueId, agentId: f.agentId },
    });
    // The newer run already delivered both messages; the waiting run submits none of them again.
    const deliveredByWaiting = Object.keys(profile.nativeDeliveredContinuationMessages ?? {});
    expect(deliveredByWaiting).not.toContain(m1!.id);
    expect(deliveredByWaiting).not.toContain(m2!.id);
    const opening = openingPrompt(selected.nativeExecution);
    expect(opening).not.toContain(firstMessage);
    expect(opening).not.toContain(laterMessage);
  }, 120_000);

  it("delivers the waiting run's own queued input once and resumes from the newest accepted checkpoint", async () => {
    const f = await seed();
    const base = await establishedSession(f);
    const waitingRunId = randomUUID();
    // The waiting run is queued first, with no input yet.
    await insertRun(f, { id: waitingRunId, createdAt: at(-48), status: "queued",
      context: { issueId: f.issueId, taskId: f.issueId } });
    // A newer run starts on the same session and checkpoints before that input arrives.
    const newerRunId = randomUUID();
    await insertRun(f, { id: newerRunId, createdAt: at(-12), status: "running", nativeSessionId: base.sessionId,
      context: { issueId: f.issueId, taskId: f.issueId } });
    await ctx.db.update(issues).set({ executionRunId: newerRunId }).where(eq(issues.id, f.issueId));
    const newerSelected = await select(f, newerRunId, { taskResumeSessionId: base.sessionId });
    expect(newerSelected.selected).toBe(true);
    const newer = await complete(f, newerRunId, newerSelected, { sessionResumed: true });
    expect(newer.sessionId).toBe(base.sessionId);

    // The waiting run's own queued input arrives while it is still queued.
    const queuedMessage = "Own queued input for the waiting run";
    const [m1] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: queuedMessage, createdAt: at(-10), updatedAt: at(-10),
    }).returning();
    await ctx.db.update(heartbeatRuns).set({
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
        wakeCommentId: m1!.id, wakeCommentIds: [m1!.id], source: "issue.comment" },
    }).where(eq(heartbeatRuns.id, waitingRunId));

    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, waitingRunId));
    await ctx.db.update(issues).set({ executionRunId: waitingRunId }).where(eq(issues.id, f.issueId));
    const selected = await select(f, waitingRunId, { taskResumeSessionId: base.sessionId });
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    expect(selected.nativeExecution.session.normalizedSessionId).toBe(base.sessionId);
    const [waitingProfile] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waitingRunId));
    const profile = waitingProfile!.runnerProfileJson as Record<string, any>;
    expect(profile.sessionCheckpoint?.providerSessionId).toBe(newer.providerSessionId);
    // Its own input is delivered once, and only once: the prompt carries it
    // one time and the receipt records that one delivery.
    const delivered = Object.keys(profile.nativeDeliveredContinuationMessages ?? {});
    expect(delivered).toContain(m1!.id);
    const opening = openingPrompt(selected.nativeExecution);
    expect(opening.split(queuedMessage).length - 1).toBe(1);
  }, 120_000);

  it("does not take a newer run on a different session", async () => {
    const f = await seed();
    const base = await establishedSession(f);
    const waitingRunId = randomUUID();
    await insertRun(f, { id: waitingRunId, createdAt: at(-48), status: "queued",
      context: { issueId: f.issueId, taskId: f.issueId } });
    const other = await establishedSession(f);
    // A newer succeeded writer on another session, created after the waiting run.
    const otherRunId = randomUUID();
    await insertRun(f, { id: otherRunId, createdAt: at(-10), status: "running", nativeSessionId: other.sessionId,
      context: { issueId: f.issueId, taskId: f.issueId } });
    await ctx.db.update(issues).set({ executionRunId: otherRunId }).where(eq(issues.id, f.issueId));
    const otherSelected = await select(f, otherRunId, { taskResumeSessionId: other.sessionId });
    expect(otherSelected.selected).toBe(true);
    await complete(f, otherRunId, otherSelected, { sessionResumed: true });
    // Point the task back at the waiting run's session.
    await taskSession(f, { sessionId: base.sessionId, providerSessionId: base.providerSessionId, lastRunId: base.runId });
    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, waitingRunId));
    await ctx.db.update(issues).set({ executionRunId: waitingRunId }).where(eq(issues.id, f.issueId));
    const selected = await select(f, waitingRunId, { taskResumeSessionId: base.sessionId });
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    expect(selected.nativeExecution.session.normalizedSessionId).toBe(base.sessionId);
    const [waitingProfile] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waitingRunId));
    expect((waitingProfile!.runnerProfileJson as Record<string, any>).sessionCheckpoint?.providerSessionId)
      .toBe(base.providerSessionId);
  }, 120_000);

  it.each(["failed", "cancelled", "interrupted"] as const)("keeps the wake comment in the turn after the newer writer %s", async outcome => {
    const f = await seed();
    const base = await establishedSession(f);
    const firstMessage = `Queued message owed after the newer writer ${outcome}`;
    const [m1] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: firstMessage, createdAt: at(-50), updatedAt: at(-50),
    }).returning();
    const waitingRunId = randomUUID();
    await insertRun(f, { id: waitingRunId, createdAt: at(-48), status: "queued",
      context: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", wakeCommentId: m1!.id,
        wakeCommentIds: [m1!.id], source: "issue.comment" } });
    const laterMessage = `Later message received by the writer that ${outcome}`;
    const [m2] = await ctx.db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      body: laterMessage, createdAt: at(-13), updatedAt: at(-13),
    }).returning();
    const newerRunId = randomUUID();
    await insertRun(f, { id: newerRunId, createdAt: at(-12), status: "running", nativeSessionId: base.sessionId,
      context: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented", wakeCommentId: m2!.id,
        wakeCommentIds: [m2!.id], source: "issue.comment" } });
    await ctx.db.update(issues).set({ executionRunId: newerRunId }).where(eq(issues.id, f.issueId));
    const newerSelected = await select(f, newerRunId, { taskResumeSessionId: base.sessionId });
    expect(newerSelected.selected, "the newer run starts on the task session").toBe(true);
    const [newerProfile] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, newerRunId));
    const deliveredByNewer = Object.keys((newerProfile!.runnerProfileJson as Record<string, any>)
      .nativeDeliveredContinuationMessages ?? {});
    expect(deliveredByNewer, "the newer run received the waiting message whole").toContain(m1!.id);
    await ctx.db.insert(heartbeatRunEvents).values([
      { companyId: f.companyId, agentId: f.agentId, runId: newerRunId, seq: 1, eventType: "session.resumed",
        payload: { prpEvent: { payload: { providerSessionId: base.providerSessionId } } } },
      { companyId: f.companyId, agentId: f.agentId, runId: newerRunId, seq: 2, eventType: "turn.accepted", payload: {} },
    ]);
    const status = outcome === "failed" ? "failed" : outcome === "cancelled" ? "cancelled" : "interrupted";
    const errorCode = outcome === "failed" ? "adapter_failed" : outcome === "cancelled" ? "operator_interrupted" : "process_lost";
    await ctx.db.update(heartbeatRuns).set({ status, errorCode, finishedAt: new Date(), nativePhase: "terminal_failure" })
      .where(eq(heartbeatRuns.id, newerRunId));
    await ctx.db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: errorCode })
      .where(eq(nativeRunFinalizations.runId, newerRunId));
    await taskSession(f, { sessionId: base.sessionId, providerSessionId: base.providerSessionId, lastRunId: newerRunId });

    // A person's Retry (task_retry) must carry the same wake comment.
    const retryRunId = randomUUID();
    const retryEnvelope = await buildExecutionContinuation({
      db: ctx.db, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId: retryRunId,
      previousContextRunId: newerRunId, nativeSessionId: base.sessionId, nativeProviderSessionId: base.providerSessionId,
      context: { issueId: f.issueId, wakeReason: "task_retry", previousRunId: newerRunId, wakeCommentIds: [m1!.id] },
      summary: null, exposeLowTrustRaw: false,
    });
    expect.soft((retryEnvelope.resumeDelta?.messages ?? []).map(message => message.id),
      `task_retry carries its comment after the newer writer ${outcome}`).toContain(m1!.id);

    // The waiting run must carry the wake comment its newer writer received but did not answer.
    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, waitingRunId));
    await ctx.db.update(issues).set({ executionRunId: waitingRunId }).where(eq(issues.id, f.issueId));
    const selected = await select(f, waitingRunId, { taskResumeSessionId: base.sessionId });
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    const opening = openingPrompt(selected.nativeExecution);
    expect.soft(opening, `the waiting run carries its comment after the newer writer ${outcome}`).toContain(firstMessage);
  }, 120_000);

  it("does not let a started run use the later writer's own checkpoint on recovery", async () => {
    const f = await seed();
    const newerRunId = randomUUID();
    await insertRun(f, { id: newerRunId, createdAt: at(-12), status: "running",
      context: { issueId: f.issueId, taskId: f.issueId } });
    await ctx.db.update(issues).set({ executionRunId: newerRunId }).where(eq(issues.id, f.issueId));
    const newerSelected = await select(f, newerRunId, { taskResumeSessionId: null });
    if (!newerSelected.selected || !newerSelected.nativeExecution) throw new Error("expected native selection");
    const newer = await complete(f, newerRunId, newerSelected, { sessionResumed: false });

    // An earlier run that already started (process launch recorded) lost its controller before finishing.
    const startedRunId = randomUUID();
    await insertRun(f, { id: startedRunId, createdAt: at(-30), status: "running", nativeSessionId: newer.sessionId,
      context: { issueId: f.issueId, taskId: f.issueId } });
    await ctx.db.insert(heartbeatRunEvents).values({
      companyId: f.companyId, agentId: f.agentId, runId: startedRunId, seq: 1, eventType: PROCESS_START_REQUESTED,
    });
    const source = await findNativeSessionResumeRun(ctx.db, {
      companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, normalizedSessionId: newer.sessionId,
      currentRunId: startedRunId, beforeCreatedAt: at(-30),
    });
    expect(source, "a started run cannot adopt the later writer's checkpoint").toBeNull();

    await ctx.db.update(issues).set({ executionRunId: startedRunId }).where(eq(issues.id, f.issueId));
    const selected = await select(f, startedRunId, { taskResumeSessionId: newer.sessionId });
    if (selected.selected && selected.nativeExecution) {
      expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(newer.sessionId);
      const [profile] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, startedRunId));
      expect((profile!.runnerProfileJson as Record<string, any> | null)?.sessionCheckpoint?.providerSessionId ?? null)
        .not.toBe(newer.providerSessionId);
    }
  }, 120_000);

  it("still refuses an incompatible newer checkpoint with its own reason", async () => {
    const f = await seed();
    const base = await establishedSession(f);
    const waitingRunId = randomUUID();
    await insertRun(f, { id: waitingRunId, createdAt: at(-48), status: "queued",
      context: { issueId: f.issueId, taskId: f.issueId } });
    const newerRunId = randomUUID();
    await insertRun(f, { id: newerRunId, createdAt: at(-12), status: "running", nativeSessionId: base.sessionId,
      context: { issueId: f.issueId, taskId: f.issueId } });
    await ctx.db.update(issues).set({ executionRunId: newerRunId }).where(eq(issues.id, f.issueId));
    const newerSelected = await select(f, newerRunId, { taskResumeSessionId: base.sessionId });
    expect(newerSelected.selected).toBe(true);
    await complete(f, newerRunId, newerSelected, { sessionResumed: true, incompatibleFingerprint: true });

    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, waitingRunId));
    await ctx.db.update(issues).set({ executionRunId: waitingRunId }).where(eq(issues.id, f.issueId));
    const selected = await select(f, waitingRunId, { taskResumeSessionId: base.sessionId });
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(base.sessionId);
    await expect.poll(async () => {
      const [row] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waitingRunId));
      return (row!.runnerProfileJson as Record<string, any> | null)?.sessionContinuity?.reason ?? null;
    }).toBe("checkpoint_rejected");
  }, 120_000);
});
