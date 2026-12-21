/**
 * MAP + RED: a bash tool call whose box command is lost must not leave the run
 * 'running' forever with no event. The fake runner/provider is at the
 * NativeSessionBackend boundary: its session emits the same
 * `tool.execution.started` row Paperclip persists for a bash tool, then waits
 * for a box command that the provider no longer knows (box idle / command
 * unknown). On base nothing probes the box, so the run stays running past the
 * stated bound. The expected fix ends the call within the bound with the named
 * error `box_command_lost`, reports it to the agent, and the run's liveness
 * records why.
 */
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { classifyRunLiveness } from "../run-liveness.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";
import type { NativeSession, NativeSessionBackend, PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";

const BOUND_ENV = "PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS";
const STATED_BOUND_MS = 1_500; // probe idle bound (test) + provider answer + turn end
const IDLE_BEFORE_PROBE_MS = 150;

type BoxCommandState = { state: "active" | "idle"; command: "running" | "unknown"; executionId: string };
type ProbeableSession = NativeSession & {
  /** Fake provider inspection boundary; the real runner asks its box the same question. */
  probeBoxCommand(input: { executionId: string }): Promise<BoxCommandState>;
};

const result = {
  schema: "paperclip.run_result.v1" as const,
  reportedWorkDisposition: "done" as const,
  summary: "Command finished and the task is done.",
  completionClaim: { contractRevision: "1", objectiveSatisfied: true,
    criteria: [{ criterionId: "objective", status: "satisfied" as const, evidenceRefs: [] }], remainingWork: [] },
  evidence: [],
  verification: [{ commandOrCheck: "bash", status: "passed" as const }],
  attentionRequests: [],
  artifacts: [],
};

const toolPayload = (status: "running" | "completed" | "failed", extra: Record<string, unknown> = {}) => ({
  schema: "paperclip.tool.execution.v1", executionId: "tool-bash-1", name: "bash",
  transport: "builtin", operation: "execute", status,
  output: null, outputBytes: 0, outputTruncated: false, outputDigest: null, ...extra,
});

let sequence = 0;
function prpEvent(runId: string, sessionId: string, turnId: string, eventType: string, payload: Record<string, unknown>, sourceInstanceId: string) {
  sequence += 1;
  return {
    schema: "paperclip.prp.event.v1" as const,
    sourceEventId: `fake-runner:${runId}:${sequence}`,
    sourceSeq: sequence,
    sourceInstanceId,
    sourceKind: "runner" as const,
    runId,
    normalizedSessionId: sessionId,
    turnId,
    eventType,
    schemaVersion: 1 as const,
    priority: 0,
    emittedAt: new Date().toISOString(),
    payload,
  } as never;
}

async function seedRun(temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Box command liveness", issuePrefix: `BC${companyId.slice(0, 6).toUpperCase().replace(/-/g, "")}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner", permissions: {},
    adapterConfig: { provider: "codex", model: "test-model" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Run a long command", status: "in_progress", workMode: "standard",
    assigneeAgentId: agentId, createdByUserId: "board", responsibleUserId: "board" });
  const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
  const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
    nativeIssueId: issueId, responsibleUserId: "board", invocationSource: "assignment", triggerDetail: "system",
    contextSnapshot: { issueId } }).returning();
  await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
  const native = await prepareNativeHeartbeatRun({ db, run: run!, issue: issue!, environmentLeaseId: randomUUID() });
  const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
  await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
  const execution: NativeExecutionInputV1 = {
    schema: "paperclip.native-execution-input.v1",
    binding: { companyId, runId, issueId, agentId, executionWorkspaceId: runId },
    provider: { kind: "codex", model: "test-model" },
    task: { identifier: issueId, title: issue.title, description: null, prompt: "Run the command.", workMode: "standard" },
    workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
    session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
      lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
    completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
      contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) },
    interactionResponses: [], credentialBindings: [],
  };
  await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
  return { companyId, agentId, issueId, runId, native, execution };
}

function fakeProvider(options: {
  runId: string; sessionId: string; sourceInstanceId: string; identity: ReturnType<typeof identityOf>;
  scenario: "lost" | "live" | "normal";
  onAgentMessage?: (text: string) => void;
}) {
  const queue: Array<ReturnType<typeof prpEvent> | "end"> = [];
  let wake: (() => void) | null = null;
  let closed = false;
  let activeTurn: string | null = null;
  let completed = false;
  const probeCalls: Array<{ executionId: string; at: number }> = [];
  const messages: string[] = [];
  const push = (...values: Array<ReturnType<typeof prpEvent> | "end">) => { queue.push(...values); wake?.(); };

  const session: ProbeableSession = {
    identity: () => options.identity,
    async capabilities() { return { resume: false, typedEvents: true, steering: false, interruption: true, structuredResult: true }; },
    async *events() {
      while (!closed || queue.length > 0) {
        const next = queue.shift();
        if (next === "end") return;
        if (next) { yield next; continue; }
        await new Promise<void>(resolve => { wake = resolve; });
        wake = null;
      }
    },
    async startTurn(input) {
      messages.push(input.message.text);
      options.onAgentMessage?.(input.message.text);
      const turnId = `turn-${messages.length}`;
      activeTurn = turnId;
      push(prpEvent(options.runId, options.sessionId, turnId, "turn.started", { status: "inProgress" }, options.sourceInstanceId));
      push(prpEvent(options.runId, options.sessionId, turnId, "tool.execution.started", toolPayload("running"), options.sourceInstanceId));
      if (options.scenario === "normal") {
        push(prpEvent(options.runId, options.sessionId, turnId, "tool.execution.completed", toolPayload("completed"), options.sourceInstanceId));
        push(prpEvent(options.runId, options.sessionId, turnId, "run.result.proposed", result as unknown as Record<string, unknown>, options.sourceInstanceId));
        push(prpEvent(options.runId, options.sessionId, turnId, "turn.completed", { status: "completed", error: null }, options.sourceInstanceId));
        completed = true;
      } else if (options.scenario === "live") {
        // Output keeps arriving after the idle probe bound; the box says the command still runs.
        setTimeout(() => {
          push(prpEvent(options.runId, options.sessionId, turnId, "tool.execution.progressed", toolPayload("running", { output: "line 1\n" }), options.sourceInstanceId));
        }, IDLE_BEFORE_PROBE_MS + 100);
        setTimeout(() => {
          push(prpEvent(options.runId, options.sessionId, turnId, "tool.execution.completed", toolPayload("completed"), options.sourceInstanceId));
          push(prpEvent(options.runId, options.sessionId, turnId, "run.result.proposed", result as unknown as Record<string, unknown>, options.sourceInstanceId));
          push(prpEvent(options.runId, options.sessionId, turnId, "turn.completed", { status: "completed", error: null }, options.sourceInstanceId));
          completed = true;
        }, IDLE_BEFORE_PROBE_MS + 500);
      }
      // "lost": no further event; provider says the box is idle and the command unknown.
      return { turnId };
    },
    async steer(input) {
      messages.push(input.message.text);
      options.onAgentMessage?.(input.message.text);
      // The agent sees the named error and can continue on the same provider session.
      if (options.scenario === "lost" && !completed) {
        const turnId = activeTurn ?? "turn-1";
        push(prpEvent(options.runId, options.sessionId, turnId, "turn.failed", {
          status: "failed", error: { code: "box_command_lost", message: "box_command_lost: the box command vanished while the box was idle", recoverable: false },
        }, options.sourceInstanceId));
      }
    },
    async probeBoxCommand(input) {
      probeCalls.push({ executionId: input.executionId, at: Date.now() });
      return options.scenario === "live"
        ? { state: "active", command: "running", executionId: input.executionId }
        : { state: "idle", command: "unknown", executionId: input.executionId };
    },
    async result() {
      if (!completed) return null;
      return { result, terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
        turnId: activeTurn ?? "turn-1" };
    },
    async snapshot() {
      return { backendKind: "mock", sessionId: options.sessionId, identity: options.identity, providerSessionId: "provider-session",
        cursor: String(sequence), activeTurnId: null, terminalTurns: [], semanticResult: null, pendingRuntimeRequests: [], lineage: [] } as PersistedNativeSession;
    },
    async close() { closed = true; wake?.(); },
  };
  const backend: NativeSessionBackend = {
    async descriptor() { return { kind: "mock", name: "fake-provider", version: "1",
      capabilities: { resume: false, typedEvents: true, steering: false, interruption: true, structuredResult: true } } as never; },
    async openSession() { return session; },
  };
  return { session, backend, probeCalls, messages, push, get completed() { return completed; } };
}

function identityOf(run: { binding: { companyId: string; runId: string; issueId: string; agentId: string } }, sessionId: string) {
  return { runId: run.binding.runId, sessionId, companyId: run.binding.companyId, issueId: run.binding.issueId, agentId: run.binding.agentId };
}

describe("a bash tool call whose box command is lost", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => { temporary = await startEmbeddedPostgresTestDatabase("native-box-command-lost-"); db = createDb(temporary.connectionString); process.env[BOUND_ENV] = String(IDLE_BEFORE_PROBE_MS); });
  afterAll(async () => { delete process.env[BOUND_ENV]; await db?.$client.end(); await temporary?.cleanup(); });

  async function start(scenario: "lost" | "live" | "normal") {
    sequence = 0;
    const fi = await seedRun(temporary, db);
    const sessionId = fi.native.normalizedSessionId;
    const provider = fakeProvider({ runId: fi.runId, sessionId, sourceInstanceId: fi.native.runnerInstanceId, identity: identityOf(fi.execution, sessionId), scenario });
    let settled: { ok: true; value: unknown } | { ok: false; error: unknown } | null = null;
    const execution = executePaperclipNativeSession({
      db, execution: fi.execution, runnerInstanceId: fi.native.runnerInstanceId,
      backend: provider.backend, turnTimeoutMs: 0,
    }).then(value => { settled = { ok: true, value }; return value; }, error => { settled = { ok: false, error }; throw error; });
    execution.catch(() => undefined);
    return { fi, provider, execution, getSettled: () => settled };
  }

  it("ends the call with a named error within the bound, tells the agent, and records why", async () => {
    const run = await start("lost");
    const startedAt = Date.now();
    try {
      // Stated bound: the call must end (or fail the turn) within the stated bound.
      let boundTimer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        run.execution.then(() => undefined, () => undefined),
        new Promise<void>(resolve => { boundTimer = setTimeout(resolve, STATED_BOUND_MS); }),
      ]).finally(() => { if (boundTimer !== undefined) clearTimeout(boundTimer); });
      expect(run.getSettled(), "a lost box command must not keep the run waiting past the stated bound").not.toBeNull();
      const settled = run.getSettled()!;
      expect(settled.ok).toBe(false);
      if (!settled.ok) {
        const message = settled.error instanceof Error ? settled.error.message : String(settled.error);
        expect(message).toContain("box_command_lost");
      }
      expect(Date.now() - startedAt).toBeLessThanOrEqual(STATED_BOUND_MS + 250);
      expect(run.provider.probeCalls.length, "the waiting call must ask the provider whether its box command still exists").toBeGreaterThan(0);
      expect(run.provider.messages.join("\n"), "the agent must see the named error so it can continue").toContain("box_command_lost");
      const [stored] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.fi.runId));
      expect(stored?.status).toBe("failed");
      expect(stored?.errorCode === "box_command_lost" || stored?.error?.includes("box_command_lost"),
        "the run's liveness record must say why").toBe(true);
      expect(classifyRunLiveness({
        runStatus: "failed", issue: { status: "in_progress", workMode: "standard" },
        error: stored?.error ?? null, errorCode: stored?.errorCode ?? null,
        evidence: { issueCommentsCreated: 0, documentRevisionsCreated: 0, planDocumentRevisionsCreated: 0,
          workProductsCreated: 0, workspaceOperationsCreated: 0, activityEventsCreated: 0, toolOrActionEventsCreated: 0, latestEvidenceAt: null },
      }).livenessReason).toContain("box_command_lost");
    } finally {
      await run.provider.session.close({ reason: "test cleanup" });
      await run.execution.catch(() => undefined);
    }
  }, 60_000);

  it("control: a long but live command is not cut", async () => {
    const run = await start("live");
    try {
      const value = await run.execution;
      expect(run.provider.probeCalls.length).toBeGreaterThanOrEqual(0);
      expect(value).toMatchObject({ nativeFinalization: { terminal: { runTerminalState: "succeeded" } } });
    } finally {
      await run.provider.session.close({ reason: "test cleanup" });
    }
  }, 60_000);

  it("control: a normal command completes as today", async () => {
    const run = await start("normal");
    try {
      const value = await run.execution;
      expect(value).toMatchObject({ nativeFinalization: { terminal: { runTerminalState: "succeeded" } } });
    } finally {
      await run.provider.session.close({ reason: "test cleanup" });
    }
  }, 60_000);
});
