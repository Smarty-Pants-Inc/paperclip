// test-budget:allow-standalone-db: exercise projection, checkpoint, finalization and the next wake on the same task.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentTaskSessions, companies, completionContracts, createDb, heartbeatRuns, issueRelations,
  issues, nativeRunFinalizations, statusDecisions,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../../vendor/paperclip-runner/testing.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { createHeartbeatRunState } from "../heartbeat/run-state.js";
import { applyRunnerGoalPrpEvent } from "../runner-goals.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

describe("fresh native comment turn after a previous goal source", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-goal-source-", { localOnly: true });
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => {
    await db?.$client.end();
    await temporary?.cleanup();
  });

  async function seed(status: string, failedRestore = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const priorRunId = randomUUID(), priorRunner = randomUUID(), adapterType = "paperclip_runner";
    await db.insert(companies).values({ id: companyId, name: "Session", issuePrefix: `S${companyId.slice(0, 7)}` });
    const [agent] = await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType, status: "running" }).returning();
    await db.insert(issues).values({ companyId, id: issueId, title: "Continue", status, assigneeAgentId: agentId });
    const blockerId = randomUUID();
    if (status === "blocked") {
      await db.insert(issues).values({ companyId, id: blockerId, title: "Dependency", status: "todo", assigneeAgentId: agentId });
      await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
    }
    const task = { companyId, agentId, issueId };
    const native = { ...task, runtimeMode: "native", nativeIssueId: issueId };
    const state = createHeartbeatRunState(db);
    const session = () => state.getTaskSession(companyId, agentId, adapterType, issueId);
    const offered = () => state.resolveSessionBeforeForWakeup(agent!, issueId);
    await db.insert(heartbeatRuns).values({ ...native, id: priorRunId, status: "succeeded", runnerInstanceId: priorRunner,
      nativeSessionId: randomUUID(), startedAt: new Date(Date.now() - 10_000), finishedAt: new Date(Date.now() - 5_000) });
    await applyRunnerGoalPrpEvent(db, { ...task, adapterType }, { eventType: "turn.completed", sourceRunId: priorRunId,
      sourceInstanceId: priorRunner, sourceSeq: 100, payload: { status: "completed" } });
    if (failedRestore) {
      const failedId = randomUUID();
      await db.insert(heartbeatRuns).values({ ...native, id: failedId, status: "failed", finishedAt: new Date(Date.now() - 1_000) });
      await state.upsertTaskSession({ companyId, agentId, taskKey: issueId, adapterType, sessionParamsJson: null,
        sessionDisplayId: null, lastRunId: failedId, lastError: "Workspace restore failed" });
      expect(await session()).toMatchObject({ lastRunId: failedId, goalSourceId: `${priorRunner}:${priorRunId}` });
    }
    expect(await offered()).toBeNull();
    const runId = randomUUID(), sessionId = randomUUID(), runner = randomUUID(), contractId = randomUUID();
    const contract = { completionContractId: contractId, completionContractSha256: randomUUID() };
    await db.insert(completionContracts).values({ companyId, issueId, id: contractId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Continue", criteria: [{ id: "objective", requirement: "Continue" }] },
      canonicalSha256: contract.completionContractSha256, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ ...native, ...contract, id: runId, status: "running", runnerInstanceId: runner,
      nativeSessionId: sessionId, startedAt: new Date(), runnerProfileJson: {}, contextSnapshot: {
        issueId, wakeReason: "issue_commented", wakeCommentId: randomUUID(),
        ...(status === "blocked" ? { dependencyBlockedInteraction: true, unresolvedBlockerIssueIds: [blockerId] } : {}),
      } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const project = (eventType: string, sourceSeq: number, payload: Record<string, unknown> = {}) =>
      applyRunnerGoalPrpEvent(db, { ...task, adapterType }, { eventType, sourceRunId: runId, sourceInstanceId: runner, sourceSeq, payload });
    const identity = { ...task, runId, sessionId };
    async function open() {
      const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", controllerBootId: owner.bootId,
        controllerGeneration: 1, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
      const binding = { ...identity, ...contract, sourceInstanceId: runner, controlPlaneSourceInstanceId: randomUUID() };
      const observe = async (event: PrpEvent) => { await project(event.eventType, event.sourceSeq, event.payload); };
      const port = new PaperclipControlPlanePort(db, binding, { taskSessionPublicationOwner: owner,
        taskSessionPublication: { adapterType, taskKey: issueId, sessionParamsJson: null },
        onCommittedEvent: observe, onDuplicateEvent: observe });
      await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: runner });
      const append = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>) =>
        port.appendEvent({ schema: "paperclip.prp.event.v2", schemaVersion: 2, sourceEventId: `${runner}:${sourceSeq}`,
          sourceInstanceId: runner, sourceSeq, sourceKind: "runner", runId, normalizedSessionId: sessionId,
          turnId: "turn", eventType, priority: 0, emittedAt: new Date().toISOString(), payload });
      return { port, append };
    }
    return { ...task, session, offered, project, priorRunId, runner, identity, open };
  }

  it.each(["session.goal.updated", "session.goal.snapshot"] as const)(
    "keeps a refused %s fenced across the provider's turn boundary", async eventType => {
      const { session, open } = await seed("blocked");
      const before = await session();
      const { append } = await open();
      const goal = { objective: "Provider goal", status: "active", tokenBudget: null, tokensUsed: 0, elapsedSeconds: 0,
        iterations: 1, lastReason: null, createdAt: null, updatedAt: null, completedAt: null, workingNow: true };
      await append(1, eventType, { goal });
      expect(await session()).toEqual(before);
      await append(2, "turn.completed", { status: "completed" });
      await append(3, "session.goal.snapshot", { goal });
      expect(await session()).toEqual(before);
    });

  it.each([ ["blocked", false], ["blocked", true], ["todo", false], ["in_progress", true] ] as const)(
    "offers the successful turn to the next wake: %s, intervening failed restore: %s", async (status, failedRestore) => {
      const { companyId, issueId, identity, session, offered, open, runner } = await seed(status, failedRestore);
      const { runId, sessionId } = identity;
      const { port, append } = await open();
      await append(1, "session.goal.snapshot", { goal: null });
      await append(2, "turn.started", {});
      if (status !== "in_progress") expect(await session()).toMatchObject({ goalSourceCursor: 100, goalJson: null });
      await append(3, "turn.completed", { status: "completed" });
      await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "turn" });
      await port.checkpointSession({ backendKind: "mock", identity, sessionId, providerSessionId: "next-provider-session",
        activeTurnId: null, pendingRuntimeRequests: [], goal: null,
        semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL });
      await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run!.status).toBe("succeeded");
      if (status === "blocked") {
        const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
        expect(issue).toMatchObject({ status: "blocked", checkoutRunId: null });
        const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
        expect(decision).toMatchObject({ fromStatus: "blocked", toStatus: "blocked", reasonCode: "durable_dependency_blocker_bound" });
      }
      expect(run!.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
      const pointer = await session();
      expect(pointer).toMatchObject({ goalSourceId: `${runner}:${runId}`, goalSourceCursor: 3, goalRevision: 0,
        goalJson: null, goalDesiredState: null, lastRunId: runId, lastError: null, sessionParamsJson: { sessionId } });
      expect(await offered()).toBe("next-provider-session");
      await expect(findNativeSessionResumeRun(db, { companyId, agentId: identity.agentId, issueId,
        normalizedSessionId: String(pointer?.sessionParamsJson?.sessionId), beforeCreatedAt: new Date(),
      })).resolves.toMatchObject({ id: runId });
    });

  // A comment turn whose turn fails after its result was accepted is published as a failed result
  // (native-task-session-publication.ts): its fresh session is offered to the next wake as a successful turn's is.
  it.each(["blocked", "todo"] as const)("offers an accepted failed turn to the next wake: %s", async status => {
    const { identity, session, offered, open, runner } = await seed(status);
    const { runId, sessionId } = identity;
    const terminal = { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const, runTerminalState: "failed" as const };
    const { port, append } = await open();
    await append(1, "session.goal.snapshot", { goal: null });
    await append(2, "turn.started", {});
    await append(3, "turn.failed", { status: "failed" });
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal, turnId: "turn" });
    await port.checkpointSession({ backendKind: "mock", identity, sessionId, providerSessionId: "next-provider-session",
      activeTurnId: null, pendingRuntimeRequests: [], goal: null, semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run!.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
    expect(await session()).toMatchObject({ goalSourceId: `${runner}:${runId}`, goalJson: null, lastRunId: runId,
      sessionParamsJson: { sessionId } });
    expect(await offered()).toBe("next-provider-session");
  });

  // A stub whose last goal is complete (an earlier conversation's, left after a model change started a fresh one)
  // advances like an empty one, and keeps that goal on view.
  it.each([["blocked", "turn.completed"], ["blocked", "turn.failed"], ["todo", "turn.completed"]] as const)(
    "offers the next wake a %s comment turn (%s) over a stub whose goal is complete", async (status, end) => {
      const { issueId, identity, session, offered, open, runner } = await seed(status);
      const completedGoal = { objective: "Earlier goal", status: "complete", tokenBudget: null, tokensUsed: 10, elapsedSeconds: 5,
        iterations: 1, lastReason: null, createdAt: null, updatedAt: null, completedAt: new Date(Date.now() - 60_000).toISOString(),
        workingNow: false };
      await db.update(agentTaskSessions).set({ goalJson: completedGoal }).where(eq(agentTaskSessions.taskKey, issueId));
      const { runId, sessionId } = identity;
      const terminal = end === "turn.failed"
        ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: "failed" as const, runTerminalState: "failed" as const }
        : CONTROL_PLANE_CONFORMANCE_TERMINAL;
      const { port, append } = await open();
      await append(1, "turn.started", {});
      await append(2, end, { status: end === "turn.failed" ? "failed" : "completed" });
      await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal, turnId: "turn" });
      await port.checkpointSession({ backendKind: "mock", identity, sessionId, providerSessionId: "next-provider-session",
        activeTurnId: null, pendingRuntimeRequests: [], goal: null, semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run!.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
      expect(await session()).toMatchObject({ goalSourceId: `${runner}:${runId}`, lastRunId: runId, sessionParamsJson: { sessionId },
        goalJson: expect.objectContaining({ objective: "Earlier goal", status: "complete" }) });
      expect(await offered()).toBe("next-provider-session");
    });

  it.each(["stale runner", "reassigned", "finished", "unlocked", "prior running", "saved goal", "goal update",
    "awaiting provider", "capability change", "done"].flatMap(kind => (["turn.completed", "turn.failed"] as const).map(end => [kind, end] as const)))(
    "does not advance the source for %s (%s)", async (kind, end) => {
      const { companyId, issueId, identity, priorRunId, project, session } = await seed(kind === "done" ? "done" : "blocked");
      const run = eq(heartbeatRuns.id, identity.runId);
      if (kind === "stale runner") await db.update(heartbeatRuns).set({ runnerInstanceId: randomUUID() }).where(run);
      if (kind === "reassigned") {
        const other = randomUUID();
        await db.insert(agents).values({ companyId, id: other, name: "Other" });
        await db.update(issues).set({ assigneeAgentId: other }).where(eq(issues.id, issueId));
      }
      if (kind === "finished") await db.update(heartbeatRuns).set({ status: "succeeded" }).where(run);
      if (kind === "unlocked") await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      if (kind === "prior running") await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, priorRunId));
      // A goal still in progress (a complete one advances: see above).
      if (kind === "saved goal") await db.update(agentTaskSessions).set({ goalJson: { objective: "Kept", status: "active" } })
        .where(eq(agentTaskSessions.taskKey, issueId));
      const before = await session();
      if (kind === "goal update") await project("session.goal.updated", 1, { goal: { objective: "New", status: "active" } });
      else if (kind === "awaiting provider") await project(end, 2, { status: "completed", awaitingProviderTurn: true });
      else if (kind === "capability change") await project(end, 2, { sessionGoals: { supported: true } });
      else await project(end, 2, { status: end === "turn.failed" ? "failed" : "completed" });
      expect(await session()).toEqual(before);
    });
});
