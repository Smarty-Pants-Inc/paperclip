// Fork: a queued run that waited while a newer run of the same task session
// wrote an accepted checkpoint resumes that newest checkpoint. The creation
// cutoff still refuses unaccepted or incompatible newer progress.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { captureClientQueries } from "../../__tests__/helpers/query-plan.js";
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
import type { NativeExecutionInput, PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { applyRunnerGoalPrpEvent } from "../runner-goals.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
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
    const profile = run!.runnerProfileJson ?? {};
    return selectHeartbeatRuntime(ctx.db, {
      run: run!, agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run!, enabled: true,
        runtimeConfig: {}, adapterConfig: agent!.adapterConfig, agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext, context, ...prepared, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: (profile.nativeExecutionInput ?? null) as NativeExecutionInput | null,
        persistedRunnerProfile: profile, taskResumeSessionId: input.taskResumeSessionId,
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

  // Unlike the selection-only cases, publish both checkpoints and follow
  // the pointer through the next consumer. Keep one provider thread; its
  // lineage nickname distinguishes the writes after the identity is rebound.
  async function publish(f: Fixture, runId: string, selected: Awaited<ReturnType<typeof select>>, nickname: string, pointerId = runId, outcome?: "failed" | "succeeded") {
    if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
    const db = ctx.db, { companyId, agentId, issueId } = f;
    const [row] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const runner = row!.runnerInstanceId!, sessionId = selected.nativeExecution.session.normalizedSessionId!;
    const providerSessionId = `provider-${sessionId}`;
    const identity = { companyId, agentId, issueId, runId, sessionId };
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
    const coordinator = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    await db.update(nativeRunFinalizations).set({ phase: "observed", controllerBootId: owner.bootId,
      controllerGeneration: 1, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) }).where(coordinator);
    const adapterType = "paperclip_runner";
    const observe = async (event: PrpEvent) => { await applyRunnerGoalPrpEvent(db, { companyId, agentId, issueId, adapterType },
      { eventType: event.eventType, sourceRunId: runId, sourceInstanceId: runner, sourceSeq: event.sourceSeq, payload: event.payload }); };
    const port = new PaperclipControlPlanePort(db, { ...identity, sourceInstanceId: runner, controlPlaneSourceInstanceId: randomUUID(),
      completionContractId: row!.completionContractId!, completionContractSha256: row!.completionContractSha256! }, {
      taskSessionPublicationOwner: owner, taskSessionPublication: { adapterType, taskKey: issueId, sessionParamsJson: null },
      onCommittedEvent: observe, onDuplicateEvent: observe,
    });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: runner });
    const append = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>) =>
      port.appendEvent({ schema: "paperclip.prp.event.v2", schemaVersion: 2, sourceEventId: `${runner}:${sourceSeq}`,
        sourceInstanceId: runner, sourceSeq, sourceKind: "runner", runId, normalizedSessionId: sessionId,
        turnId: "turn", eventType, priority: 0, emittedAt: new Date().toISOString(), payload });
    await append(1, row!.runnerProfileJson?.sessionCheckpoint ? "session.resumed" : "session.started", { providerSessionId });
    await append(2, "turn.started", {});
    if (outcome) await append(3, "turn.accepted", {});
    const failed = outcome === "failed";
    await append(outcome ? 4 : 3, failed ? "turn.failed" : "turn.completed", { status: failed ? "failed" : "completed" });
    const terminal = failed ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const,
      runTerminalState: "failed" as const } : CONTROL_PLANE_CONFORMANCE_TERMINAL;
    const result = { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: `Completed ${nickname}.`, completionClaim: {
      ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim!, contractRevision: selected.nativeExecution.completionContract.contract.revision,
      criteria: selected.nativeExecution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied" as const, evidenceRefs: ["event:2"] })),
    } };
    await port.completeRun({ result, terminal, turnId: "turn" });
    await port.checkpointSession({ backendKind: "runner", identity, driverKind: selected.nativeExecution.session.driverKind,
      sessionId, providerSessionId, activeTurnId: null, pendingRuntimeRequests: [], goal: null,
      lineage: [{ threadId: providerSessionId, providerSessionId, parentThreadId: null, depth: 0, nickname, role: null, status: "completed" }],
      semanticResult: result, terminal });
    await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(coordinator);
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [done] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    expect(done).toMatchObject({ status: outcome ?? "succeeded", runnerProfileJson: { nativeTaskSessionPublication: {
      outcome: pointerId === runId ? "published" : "suppressed_newer", runId } } });
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
    expect(pointer).toMatchObject({ lastRunId: pointerId, sessionParamsJson: { sessionId } });
    return sessionId;
  }

  it.each(["failed", "failed then edited", "succeeded", "succeeded then edited"] as const)(
    "the carrier of the waiting revision %s, then another turn succeeds without it", async order => {
    const f = await seed();
    const { db } = ctx, { companyId, issueId, agentId } = f;
    const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const message = async (minute: number, body: string) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: f.userId,
        body, createdAt: at(minute), updatedAt: at(minute) }).returning();
      return comment!;
    };
    const wake = (id: string) => ({ issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: id,
      wakeCommentIds: [id], source: "issue.comment" });
    const waiting = randomUUID(), carrier = randomUUID(), intervening = randomUUID();
    const first = await message(-50, "Check the green ledger.");
    await insertRun(f, { id: waiting, createdAt: at(-48), status: "queued", context: wake(first.id) });
    const second = await message(-36, "Check the blue ledger.");
    await insertRun(f, { id: carrier, createdAt: at(-35), status: "running", context: wake(second.id) });
    await db.update(issues).set({ executionRunId: carrier }).where(task);
    const opening = await select(f, carrier, { taskResumeSessionId: null });
    if (!opening.selected || !opening.nativeExecution) throw new Error("missing carrier opening");
    expect(openingPrompt(opening.nativeExecution)).toContain(first.body);
    const sessionId = await publish(f, carrier, opening, "carrier", carrier, order.startsWith("succeeded") ? "succeeded" : "failed");
    const readRun = async (id: string) => (await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, id))))[0]!;
    expect((await readRun(carrier)).runnerProfileJson?.nativeDeliveredContinuationMessages)
      .toMatchObject({ [first.id]: first.updatedAt.toISOString() });
    const third = await message(-20, "Check the amber ledger.");
    await insertRun(f, { id: intervening, createdAt: new Date(), status: "running", context: wake(third.id), nativeSessionId: sessionId });
    await db.update(issues).set({ status: "in_progress", executionRunId: intervening }).where(task);
    const own = await select(f, intervening, { taskResumeSessionId: sessionId });
    if (!own.selected || !own.nativeExecution) throw new Error("missing intervening opening");
    expect(openingPrompt(own.nativeExecution)).not.toContain(first.body);
    expect(openingPrompt(own.nativeExecution)).toContain(third.body);
    expect(await publish(f, intervening, own, "intervening", intervening, "succeeded")).toBe(sessionId);
    expect((await readRun(intervening)).runnerProfileJson?.nativeDeliveredContinuationMessages).not.toHaveProperty(first.id);
    const expected = order.endsWith("edited") ? "Check the red ledger." : first.body;
    if (order.endsWith("edited")) await db.update(issueComments).set({ body: expected, updatedAt: new Date() })
      .where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.id, first.id)));
    const delivered = await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: [first.id] });
    if (order !== "succeeded") expect(delivered.has(first.id)).toBe(false);
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, waiting)));
    await db.update(issues).set({ status: "in_progress", executionRunId: waiting }).where(task);
    const last = await select(f, waiting, { taskResumeSessionId: sessionId });
    if (!last.selected || !last.nativeExecution) throw new Error("missing waiting opening");
    expect(last.nativeExecution.session.normalizedSessionId).toBe(sessionId);
    const stored = await readRun(waiting);
    expect(stored.runnerProfileJson?.sessionCheckpoint).toMatchObject({ lineage: [{ nickname: "intervening" }] });
    const receipt = stored.runnerProfileJson?.nativeDeliveredContinuationMessages ?? {};
    expect.soft(Object.keys(receipt).includes(first.id)).toBe(order !== "succeeded");
    expect(openingPrompt(last.nativeExecution).split(expected)).toHaveLength(order === "succeeded" ? 1 : 2);
    if (order.endsWith("edited")) expect(openingPrompt(last.nativeExecution)).not.toContain(first.body);
  }, 120_000);

  it.each(["normal", "32 unused bootstraps", "already started", "later claim", "later claim outside window",
    "overlap", "overlap tied finishes", "overlap retained claim", "overlap incompatible", "overlap pointer incompatible"])("selects by publication on the third turn: %s", async order => {
    const f = await seed();
    const { companyId, issueId } = f, waiting = randomUUID(), earlier = randomUUID(), next = randomUUID();
    const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const context = { issueId, taskId: issueId };
    const overlap = order.startsWith("overlap");
    await insertRun(f, { id: waiting, createdAt: at(overlap ? -11 : -48), status: "queued", context });
    await insertRun(f, { id: earlier, createdAt: at(-12), status: "running", context });
    const retained = order === "overlap retained claim";
    const writer = (id: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id));
    if (retained) {
      // A configuration change requeued the second writer without clearing its first claim.
      await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: at(-10) }).where(writer(waiting));
      await ctx.db.update(heartbeatRuns).set({ status: "queued" }).where(writer(waiting));
      await ctx.db.update(heartbeatRuns).set({ startedAt: at(-9) }).where(writer(earlier));
    }
    await ctx.db.update(issues).set({ executionRunId: earlier }).where(task);
    const sessionId = await publish(f, earlier, await select(f, earlier, { taskResumeSessionId: null }), "earlier");
    const firstFinish = at(-8);
    if (overlap) await ctx.db.update(heartbeatRuns).set({ finishedAt: firstFinish }).where(writer(earlier));
    // The current run's pre-launch proof cannot come from another company.
    const other = await seed(), foreign = randomUUID();
    await insertRun(other, { id: foreign, createdAt: at(-48), status: "queued", context: { issueId: other.issueId } });
    const scope = { companyId, agentId: f.agentId, issueId, normalizedSessionId: sessionId };
    expect(await findNativeSessionResumeRun(ctx.db, { ...scope, currentRunId: foreign, beforeCreatedAt: at(-48) })).toBeNull();
    const count = order === "32 unused bootstraps" || order === "later claim outside window" ? 32 : 0;
    for (let n = 0; n < count; n++) {
      await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: f.agentId, issueId, createdAt: at(-46 + n),
        runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId, status: "cancelled", contextSnapshot: context });
    }
    async function follow(id: string, session: string, text: string) {
      const [comment] = await ctx.db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: f.userId, body: text }).returning();
      await ctx.db.update(issues).set({ status: "in_progress", executionRunId: id }).where(task);
      // Overlap: the second claim came before the first writer finished. Let
      // the actual publisher refuse that pointer update rather than pre-seeding it.
      const claim = retained ? undefined : new Date(firstFinish.getTime() - 40);
      await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: overlap && id === waiting ? claim : new Date(), contextSnapshot: {
        ...context, wakeReason: "issue_commented", wakeCommentId: comment!.id, wakeCommentIds: [comment!.id], source: "issue.comment",
      } }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
      const selected = await select(f, id, { taskResumeSessionId: session });
      if (!selected.selected || !selected.nativeExecution) throw new Error("expected native selection");
      const [row] = await ctx.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id)));
      if (id === next && order.endsWith("incompatible")) {
        expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(session);
        expect(row!.runnerProfileJson?.sessionCheckpoint).toBeFalsy();
        return selected;
      }
      expect.soft(selected.nativeExecution.session.normalizedSessionId).toBe(session);
      expect.soft(row!.runnerProfileJson?.sessionCheckpoint).toMatchObject({ identity: { runId: id },
        lineage: [{ nickname: id === waiting || order === "overlap tied finishes" ? "earlier" : "waiting" }] });
      expect.soft(Object.keys(row!.runnerProfileJson?.nativeDeliveredContinuationMessages ?? {})).toContain(comment!.id);
      return selected;
    }
    const resumed = await follow(waiting, sessionId, "Check the waiting entry.");
    const published = await publish(f, waiting, resumed, "waiting", overlap ? earlier : waiting);
    if (overlap) await ctx.db.update(heartbeatRuns).set({ finishedAt: order === "overlap tied finishes" ? firstFinish : at(-7) })
      .where(writer(waiting));
    if (order === "already started" || order.startsWith("later claim")) {
      // In the second ordering BOTH writers were created before the consumer,
      // but the waiting writer still started after it. Never import that progress.
      const cutoff = at(order === "already started" ? -24 : -6);
      await insertRun(f, { id: next, createdAt: cutoff, status: "running", nativeSessionId: published, context });
      await ctx.db.insert(heartbeatRunEvents).values({ companyId, agentId: f.agentId, runId: next,
        eventType: PROCESS_START_REQUESTED, seq: 1 });
      const source = await findNativeSessionResumeRun(ctx.db, { ...scope, normalizedSessionId: published,
        currentRunId: next, beforeCreatedAt: cutoff });
      expect(source?.id ?? null).toBeNull();
      return;
    }
    if (order.endsWith("incompatible")) {
      const where = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, order === "overlap incompatible" ? waiting : earlier));
      const [writer] = await ctx.db.select().from(heartbeatRuns).where(where);
      await ctx.db.update(heartbeatRuns).set({ runnerProfileJson: { ...writer!.runnerProfileJson,
        nativeToolContractFingerprint: "incompatible" } }).where(where);
    }
    await insertRun(f, { id: next, createdAt: new Date(), status: "queued", context });
    await follow(next, published, "Check the third entry.");
    if (order.endsWith("incompatible")) return;
    // A later run with real progress but no checkpoint still bars the way.
    const barrier = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: f.agentId, id: barrier, issueId,
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: published, status: "failed", contextSnapshot: context });
    await ctx.db.insert(heartbeatRunEvents).values({ companyId, agentId: f.agentId, runId: barrier,
      eventType: "turn.started", seq: 1, payload: {} });
    expect(await findNativeSessionResumeRun(ctx.db, { ...scope, normalizedSessionId: published,
      currentRunId: next, beforeCreatedAt: new Date() })).toBeNull();
  }, 120_000);

  it("bounds profile reads for selection and an inherited wake in a 300-turn conversation", async () => {
    const f = await seed(), { companyId, agentId, issueId } = f, { db } = ctx;
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: f.userId,
      body: "Check the ledger.", createdAt: at(-500), updatedAt: at(-500) }).returning();
    const wake = { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: message!.id, wakeCommentIds: [message!.id] };
    const first = randomUUID(), current = randomUUID();
    await insertRun(f, { id: first, createdAt: at(-490), status: "running", context: wake });
    await db.update(issues).set({ executionRunId: first }).where(eq(issues.id, issueId));
    const session = await publish(f, first, await select(f, first, { taskResumeSessionId: null }), "first", first, "failed");
    // A failed opening and 300 committed turns without the owed revision. Give
    // each its own ~1 MB TOASTed profile so reading the whole history costs real pages.
    await db.execute(sql`with pad as materialized (select string_agg(md5(g::text), '') body from generate_series(1, 32000) g),
      runs as (insert into heartbeat_runs (company_id, agent_id, issue_id, native_issue_id, native_session_id, runtime_mode,
          status, created_at, started_at, finished_at, runner_profile_json, context_snapshot)
        select ${companyId}, ${agentId}, ${issueId}, ${issueId}, ${session}, 'native', 'succeeded', t, t, t + interval '10 seconds',
          jsonb_build_object('sessionCheckpoint', jsonb_build_object('providerSessionId', ${`provider-${session}`}::text),
            'nativeDeliveredContinuationMessages', '{}'::jsonb, 'padding', pad.body), '{}'::jsonb
        from pad, generate_series(${at(-400).toISOString()}::timestamptz, ${at(-101).toISOString()}::timestamptz, interval '1 minute') t
        returning id, company_id, issue_id, agent_id),
      commits as (insert into native_run_finalizations (run_id, company_id, issue_id, phase)
        select id, company_id, issue_id, 'committed' from runs)
      insert into heartbeat_run_events (company_id, agent_id, run_id, seq, event_type, payload)
        select company_id, agent_id, id, 1, 'session.resumed', jsonb_build_object('prpEvent', jsonb_build_object('payload',
          jsonb_build_object('providerSessionId', ${`provider-${session}`}::text))) from runs
        union all select company_id, agent_id, id, 2, 'turn.accepted', '{}'::jsonb from runs`);
    await insertRun(f, { id: current, createdAt: new Date(), status: "running", context: wake });
    const retry = () => buildExecutionContinuation({ db, companyId, agentId, issueId, runId: current,
      context: wake, previousContextRunId: first, nativeSessionId: session, nativeProviderSessionId: `provider-${session}`,
      summary: null, exposeLowTrustRaw: false });
    const { queries, result } = await captureClientQueries(db, async () => {
      const selected = await findNativeSessionResumeRun(db, { companyId, agentId, issueId, normalizedSessionId: session,
        currentRunId: current, beforeCreatedAt: new Date() });
      return { selected, envelope: await retry() };
    });
    expect(result.selected).not.toBeNull();
    expect(result.envelope.resumeDelta?.messages.map(m => m.id)).toContain(message!.id);
    for (const label of ["native_resume_barrier", "wanted.id"]) {
      const stmt = queries.find(q => q.query.includes(label))!;
      const [row] = await db.$client.unsafe(`explain (analyze, buffers, format json) ${stmt.query}`, stmt.params as never[]);
      const plan = row!["QUERY PLAN"][0].Plan;
      const pages = plan["Shared Hit Blocks"] + plan["Shared Read Blocks"];
      expect.soft(pages, label).toBeLessThan(24_000);
    }
    // A recent-only window would lose sight of the actual receipt among
    // the first successes and submit an already answered message again.
    await db.execute(sql`update heartbeat_runs set runner_profile_json = jsonb_set(runner_profile_json,
      '{nativeDeliveredContinuationMessages}', ${JSON.stringify({ [message!.id]: message!.updatedAt.toISOString() })}::jsonb)
      where company_id = ${companyId} and native_issue_id = ${issueId} and native_session_id = ${session}
        and started_at = ${at(-400).toISOString()}::timestamptz`);
    expect((await retry()).resumeDelta?.messages.map(m => m.id)).toEqual([]);
  }, 120_000);

  it.each(["published", "before bootstrap"])("a first claim after the writer: %s", async stage => {
    const f = await seed();
    const { companyId, issueId, agentId } = f;
    const writer = randomUUID(), consumer = randomUUID(), context = { issueId, taskId: issueId };
    const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const run = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, consumer));
    const read = async () => (await ctx.db.select().from(heartbeatRuns).where(run))[0]!;
    await insertRun(f, { id: writer, createdAt: at(-48), status: "queued", context });
    await insertRun(f, { id: consumer, createdAt: at(-24), status: "queued", context });
    await ctx.db.update(issues).set({ executionRunId: writer }).where(task);
    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: at(-12) })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, writer)));
    const session = await publish(f, writer, await select(f, writer, { taskResumeSessionId: null }), "writer");
    await ctx.db.update(issues).set({ status: "in_progress", executionRunId: consumer }).where(task);
    await ctx.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(run);
    if (stage === "published") {
      expect((await select(f, consumer, { taskResumeSessionId: session })).selected).toBe(true);
      expect((await read()).runnerProfileJson?.sessionCheckpoint).toMatchObject({ lineage: [{ nickname: "writer" }] });
    }
    await ctx.db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: consumer, eventType: PROCESS_START_REQUESTED, seq: 1 });
    const retry = await select(f, consumer, { taskResumeSessionId: session });
    expect(retry.selected && retry.nativeExecution?.session.normalizedSessionId).toBe(session);
    expect((await read()).runnerProfileJson?.sessionCheckpoint).toMatchObject({ identity: { runId: consumer, sessionId: session },
      lineage: [{ nickname: "writer" }] });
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
