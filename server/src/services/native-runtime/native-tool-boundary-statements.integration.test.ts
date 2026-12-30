import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, agents, companies, completionContracts, createDb,
  databaseStatementCount, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, runEventsDb } from "@paperclipai/db";
import type { ControlPlanePort, NativeExecutionInputV1, PrpEvent, PrpStructuredRunResult } from "@paperclipai/paperclip-runner";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

// Only the Runner process boundary is a recording fake: it drives the real control-plane port that the
// real executor builds, with every per-event observer the executor attaches in production, and asks the
// executor's real governed-wait hook what the Runner would ask it after each completed tool call.
const runner = vi.hoisted(() => ({ execute: vi.fn() }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => ({
  ...(await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>()), executeNativeSession: runner.execute,
}));
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import { toolCallLoopContinuationKey } from "./repeated-tool-failure-guard.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";
import { reconsiderQueuedCommentSteering, steerCommittedQueuedComment } from "../../modules/wake-queue/index.js";
import { currentControllerBootId } from "../controller-process-identity.js";

const TOOL_CALLS = 10;

type RunningTask = Awaited<ReturnType<typeof runningTaskIn>>;
let db: ReturnType<typeof createDb>;
let home: ReturnType<typeof createIsolatedTestHome>;

async function runningTaskIn() {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Tool boundary", issuePrefix: randomUUID().slice(0, 8) });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "test-board", status: "active",
    membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex", model: "test-model", cwd: home.home } });
  const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Use some tools", responsibleUserId: "test-board",
    status: "in_progress", assigneeAgentId: agentId }).returning();
  const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
    nativeIssueId: issueId, issueId, scopeKind: "issue", contextSnapshot: { issueId }, invocationSource: "on_demand" }).returning();
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  return { companyId, agentId, issueId, runId, issue, run };
}

/**
 * Runs one live turn of `toolCalls` completed tool calls through the real executor. Returns the statements
 * the tool boundaries read and what the executor's governed-wait hook answers for the last completed call.
 */
async function driveToolCalls(task: RunningTask, toolCalls: number) {
  const { companyId, agentId, issueId, runId, issue, run } = task;
  const native = await prepareNativeHeartbeatRun({ db, run, issue, environmentLeaseId: randomUUID() });
  const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
  await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1", binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
    provider: { kind: "codex", model: "test-model" },
    task: { identifier: issueId, title: issue.title, description: null, prompt: "Use some tools.", workMode: "standard" },
    workspace: { cwd: home.home, repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
      contract: buildNativeCompletionContract(issue, { revision: contract.revision }) },
    interactionResponses: [], credentialBindings: [],
  };
  await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
  let seq = 0;
  const event = (eventType: string, payload: Record<string, unknown>, itemId?: string): PrpEvent => ({
    schema: "paperclip.prp.event.v1", runId, normalizedSessionId: native.normalizedSessionId, turnId: native.turnId,
    sourceInstanceId: native.runnerInstanceId, sourceEventId: `tool-boundary-${++seq}`, sourceSeq: seq, ...(itemId ? { itemId } : {}),
    sourceKind: "runner", eventType, schemaVersion: 1, priority: 1, emittedAt: new Date().toISOString(), payload,
  } as PrpEvent);
  let statements = -1;
  let eventWrites = 0;
  let governedWait: PrpStructuredRunResult | null = null;
  runner.execute.mockReset().mockImplementationOnce(async (options: { controlPlane: ControlPlanePort;
    resolveGovernedWait(input: { event: PrpEvent }): PrpStructuredRunResult | null }) => {
    const port = options.controlPlane;
    await port.openRun({ identity: { companyId, issueId, runId, agentId, sessionId: native.normalizedSessionId },
      backendKind: "mock", sourceInstanceId: native.runnerInstanceId });
    await port.appendEvent(event("session.started", { backend: "mock" }));
    await port.appendEvent(event("turn.started", {}));
    // The statement counter now includes raw event appends. Observe the actual writes
    // on the events pool; no other statement may come out of the read budget.
    const driver = runEventsDb(db).$client.options as { debug?: unknown };
    const previous = driver.debug;
    driver.debug = (_connection: number, text: string, params: unknown[]) => {
      if (params[0] === runId && /^\s*with snapshot_run as /.test(text) && text.includes("insert into heartbeat_run_events")) eventWrites++;
    };
    const before = databaseStatementCount();
    try {
      for (let call = 0; call < toolCalls; call += 1) {
        const itemId = `command-${call}`;
        await port.appendEvent(event("item.started", { itemId, kind: "commandExecution", command: "ls" }, itemId));
        const completed = event("item.completed", { itemId, kind: "commandExecution", status: "completed", exitCode: 0 }, itemId);
        await port.appendEvent(completed);
        if (call === toolCalls - 1) {
          statements = databaseStatementCount() - before - eventWrites;
          governedWait = options.resolveGovernedWait({ event: completed });
        }
      }
    } finally {
      driver.debug = previous;
    }
    throw new Error("runner_boundary_stop");
  });
  const unexpected = async () => { throw new Error("Unexpected real provider access"); };
  await expect(executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId,
    backend: { descriptor: unexpected, openSession: unexpected } })).rejects.toThrow();
  return { statements, eventWrites, governedWait: governedWait as PrpStructuredRunResult | null };
}

describe("database statements at a live turn's tool boundary", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    vi.stubEnv("PAPERCLIP_HOME", home.home);
    temporary = await startEmbeddedPostgresTestDatabase("native-tool-boundary-statements-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: "test-board", name: "Test Board", email: "board@example.test", emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); home?.cleanup(); vi.unstubAllEnvs(); });

  it("reads at most two statements per completed tool call when nothing waits", async () => {
    const { statements, eventWrites, governedWait } = await driveToolCalls(await runningTaskIn(), TOOL_CALLS);
    expect(eventWrites).toBe(2 * TOOL_CALLS);
    // The event rows themselves are one prebuilt driver statement each and are not counted here: these are the
    // reads every tool boundary of a live turn makes after its event is saved. With no handoff, card, tools
    // refresh, tool loop or queued message, each boundary needs one check that nothing waits.
    expect(governedWait).toBeNull();
    expect(statements).toBeGreaterThanOrEqual(0);
    expect(statements).toBeLessThanOrEqual(2 * TOOL_CALLS);
  }, 120_000);

  it("still parks the turn at a tool boundary on this run's pending card that asks for a permission", async () => {
    const task = await runningTaskIn();
    const card = await issueThreadInteractionService(db).create({ id: task.issueId, companyId: task.companyId }, {
      kind: "request_confirmation", title: "Publish the text", continuationPolicy: "wake_assignee",
      sourceRunId: task.runId, payload: { version: 1, prompt: "May I publish the text?" },
    }, { agentId: task.agentId, runId: task.runId });
    const { governedWait } = await driveToolCalls(task, 1);
    expect(governedWait).toMatchObject({ reportedWorkDisposition: "yielded" });
    expect(JSON.stringify(governedWait)).toContain(card.id);
  }, 120_000);

  // Fork: a card that only asks doesn't stop its turn (answer-first-cards.fork.ts). The turn waits on it when it ends.
  it("lets the turn go on past a tool boundary while this run's question is pending", async () => {
    const task = await runningTaskIn();
    await issueThreadInteractionService(db).create({ id: task.issueId, companyId: task.companyId }, {
      kind: "ask_user_questions", title: "Choose the format", continuationPolicy: "none",
      sourceRunId: task.runId, payload: { version: 1, title: "Choose the format", questions: [{ id: "format",
        prompt: "Which format?", required: true, selectionMode: "single", options: [{ id: "onsite", label: "On site" }] }] },
    }, { agentId: task.agentId, runId: task.runId });
    const { governedWait } = await driveToolCalls(task, 1);
    expect(governedWait).toBeNull();
  }, 120_000);

  it.each(["tools refresh", "tool loop"] as const)("still yields at a tool boundary to this run's %s wake", async kind => {
    const task = await runningTaskIn();
    const key = kind === "tool loop" ? toolCallLoopContinuationKey(task.runId) : `connection-intent:tools:${task.runId}:fixture`;
    await db.insert(agentWakeupRequests).values({ companyId: task.companyId, agentId: task.agentId, source: "automation",
      triggerDetail: "system", status: "queued", idempotencyKey: key, payload: { issueId: task.issueId } });
    const { governedWait } = await driveToolCalls(task, 1);
    expect(governedWait).toMatchObject({ reportedWorkDisposition: "yielded", continuation: { idempotencyKey: key } });
  }, 120_000);

  // Real code, real database, split controller (the primary deployment). A database holds no provider session, so the
  // message is delivered the way the product re-drives a delivery it already made: the provider's own acknowledgement
  // is on the run's event log and the real delivery step settles it without asking the provider again.
  it("still steers a person's queued message into the live turn when its turn is reconsidered", async () => {
    const previous = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    try {
      const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), messageId = randomUUID(), userId = "local-board";
      const runCreatedAt = new Date(Date.now() - 300_000);
      const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
      await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
      await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
      const [issue] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId }).returning();
      const openingId = randomUUID();
      await db.insert(issueComments).values({ id: openingId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId,
        body: "OPENING", createdAt: at(-200) });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
        invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
        contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: openingId, wakeCommentIds: [openingId] } });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
        controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started",
        payload: { prpEvent: { turnId: "turn-1" } } });
      await db.insert(issueComments).values({ id: messageId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId,
        body: "MESSAGE", createdAt: at(30_000), updatedAt: at(30_000) });
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30_000),
        idempotencyKey: `conversation-comment:${messageId}`,
        payload: { issueId: issue!.id, commentId: messageId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
          source: "issue.comment", wakeReason: "issue_commented", commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 2, eventType: "item.completed", sourceEventId: `ack-${messageId}`,
        payload: { prpEvent: { turnId: "turn-1", itemId: `item:steer:${messageId}`, payload: { kind: "steering_acknowledgement" } } } });
      const acknowledged = async () => {
        const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        return (run!.resultJson as { queuedSteeringAcknowledgements?: Record<string, { status?: string }> } | null)
          ?.queuedSteeringAcknowledgements?.[messageId]?.status;
      };
      expect(await acknowledged()).toBeUndefined();
      // The entry turn.started, turn.accepted and a steering acknowledgement take (paperclip-control-plane-port.ts).
      // The entry turn.started, turn.accepted and a steering acknowledgement take (paperclip-control-plane-port.ts).
      await reconsiderQueuedCommentSteering(db, { companyId, issueId: issue!.id, agentId });
      expect(await acknowledged()).toBe("acknowledged");
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
      else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previous;
    }
  }, 60_000);

  it("checks a live task with no queued message in one statement", async () => {
    const { companyId, agentId, issueId } = await runningTaskIn();
    const before = databaseStatementCount();
    await expect(steerCommittedQueuedComment(db, { companyId, agentId, issueId })).resolves.toBeUndefined();
    expect(databaseStatementCount() - before).toBe(1);
  });
});
