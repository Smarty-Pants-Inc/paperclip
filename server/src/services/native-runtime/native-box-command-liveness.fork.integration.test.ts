/**
 * End-to-end proof on embedded PostgreSQL: the real native executor and the
 * shipped HarnessDriverBackend with a deterministic HarnessDriver provider.
 * A lost bash box command is probed once, fails once as box_command_lost, tells
 * the agent once on the same session, and ends in one terminal Retry outcome.
 * A live or normal command is never cut.
 */
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import {
  HarnessDriverBackend,
  type HarnessDriver,
  type HarnessDriverDescriptor,
  type HarnessSession,
  type NativeBoxCommandProbeInput,
  type NativeExecutionInputV1,
  type PrpEvent,
  type PrpStructuredRunResult,
} from "@paperclipai/paperclip-runner";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { classifyRunLiveness } from "../run-liveness.js";
import { executePaperclipNativeSession, nativeSessionFailureDisposition } from "./native-session-executor.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { prepareNativeHeartbeatRun } from "./prepare-native-run.js";

const BOUND_ENV = "PAPERCLIP_TOOL_COMMAND_LIVENESS_IDLE_MS";
const STATED_BOUND_MS = 1_500; // idle bound (test) + provider answer + turn end
const IDLE_BEFORE_PROBE_MS = 80;

const result: PrpStructuredRunResult = {
  schema: "paperclip.run_result.v1",
  reportedWorkDisposition: "done",
  summary: "Command finished and the task is done.",
  completionClaim: {
    contractRevision: "1",
    objectiveSatisfied: true,
    criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }],
    remainingWork: [],
  },
  evidence: [],
  verification: [{ commandOrCheck: "bash", status: "passed" }],
  attentionRequests: [],
  artifacts: [],
};


const toolPayload = (status: "running" | "completed" | "failed", extra: Record<string, unknown> = {}) => ({
  schema: "paperclip.tool.execution.v1",
  executionId: "tool-bash-1",
  name: "bash",
  transport: "builtin",
  operation: "execute",
  status,
  output: null,
  outputBytes: 0,
  outputTruncated: false,
  outputDigest: null,
  ...extra,
});

let sequence = 0;
function prpEvent(
  runId: string,
  sessionId: string,
  turnId: string,
  eventType: string,
  payload: Record<string, unknown>,
  sourceInstanceId: string,
) {
  sequence += 1;
  return {
    schema: "paperclip.prp.event.v1" as const,
    sourceEventId: `deterministic-provider:${runId}:${sequence}`,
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
  } as PrpEvent;
}

async function seedRun(
  temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>,
  db: ReturnType<typeof createDb>,
) {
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

type Scenario = "lost" | "live" | "normal";

function deterministicProvider(options: {
  runId: string;
  sessionId: string;
  sourceInstanceId: string;
  scenario: Scenario;
}) {
  const queue: Array<PrpEvent | "end"> = [];
  let wake: (() => void) | null = null;
  let closed = false;
  let activeTurn: string | null = null;
  let completed = false;
  let lastSeq = 0;
  const localEvent = (turnId: string, eventType: string, payload: Record<string, unknown>) => {
    lastSeq += 1;
    const event = prpEvent(options.runId, options.sessionId, turnId, eventType, payload, options.sourceInstanceId);
    // Re-number locally so each session starts at 1 for this deterministic provider.
    return { ...event, sourceSeq: lastSeq, sourceEventId: `deterministic-provider:${options.runId}:${lastSeq}` } as PrpEvent;
  };
  const probeCalls: NativeBoxCommandProbeInput[] = [];
  const steers: string[] = [];
  const emitResult = (turnId: string) => {
    completed = true;
    queue.push(localEvent(turnId, "run.result.proposed", result as unknown as Record<string, unknown>));
    queue.push(localEvent(turnId, "turn.completed", { status: "completed", error: null }));
    wake?.();
  };
  const push = (event: PrpEvent) => { queue.push(event); wake?.(); };

  const session: HarnessSession = {
    ids: () => ({ driverSessionId: `driver-${options.sessionId}`, providerSessionId: "provider-session", displayId: options.sessionId }),
    turnControlCapabilities: () => ({ steering: true, queuedFollowUp: false }),
    async *events() {
      while (!closed || queue.length > 0) {
        const next = queue.shift();
        if (next === "end") return;
        if (next) { yield next; continue; }
        await new Promise<void>((resolve) => { wake = resolve; });
        wake = null;
      }
    },
    async startTurn() {
      const turnId = `turn-${steers.length === 0 ? 1 : steers.length + 1}`;
      activeTurn = turnId;
      push(localEvent(turnId, "turn.started", { status: "inProgress" }));
      push(localEvent(turnId, "tool.execution.started", toolPayload("running")));
      if (options.scenario === "normal") {
        push(localEvent(turnId, "tool.execution.completed", toolPayload("completed")));
        emitResult(turnId);
      }
      // "lost": no further event; the provider probe says the box is idle and the command unknown.
      // "live": probe answers running, then the command progresses and completes.
      return { turnId };
    },
    async steer(input) {
      steers.push(input.message.text);
      // The agent reads the named error on the same provider session; the runtime owns the failure.
    },
    async probeBoxCommand(input) {
      probeCalls.push(input);
      if (options.scenario === "live") {
        queueMicrotask(() => {
          const turnId = activeTurn ?? "turn-1";
          push(localEvent(turnId, "tool.execution.progressed", toolPayload("running", { output: "line 1\n" })));
          push(localEvent(turnId, "tool.execution.completed", toolPayload("completed")));
          emitResult(turnId);
        });
        return { turnId: input.turnId, executionId: input.executionId, result: "running" };
      }
      return { turnId: input.turnId, executionId: input.executionId, result: "unknown" };
    },
    async snapshot() {
      return {
        driverKind: "codex_app_server",
        driverSessionId: `driver-${options.sessionId}`,
        providerSessionId: "provider-session",
        runId: options.runId,
        normalizedSessionId: options.sessionId,
        activeTurnId: activeTurn,
        lastSourceSequence: lastSeq,
        semanticResult: completed
          ? { result, fingerprint: JSON.stringify(result), turnId: activeTurn ?? "turn-1" }
          : null,
        terminalTurns: completed
          ? [{ turnId: activeTurn ?? "turn-1", fingerprint: JSON.stringify({ terminalState: "completed", result, error: null }) }]
          : [],
        pendingRuntimeRequests: [],
        lineage: [],
      };
    },
    async close() { closed = true; wake?.(); },
  };
  const descriptor: HarnessDriverDescriptor = {
    kind: "deterministic-provider",
    displayName: "Deterministic HarnessDriver provider",
    version: "1",
    protocolVersion: "prp.v1",
    capabilities: { resume: true, typedEvents: true, steering: true, interruption: true, structuredResult: true },
  };
  const driver: HarnessDriver = {
    async descriptor() { return descriptor; },
    async openSession() { return session; },
  };
  return { driver, backend: new HarnessDriverBackend(driver), session, probeCalls, steers };
}

describe("a bash tool call whose box command is lost", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-box-command-lost-");
    db = createDb(temporary.connectionString);
    process.env[BOUND_ENV] = String(IDLE_BEFORE_PROBE_MS);
  });
  afterAll(async () => {
    delete process.env[BOUND_ENV];
    await db?.$client.end();
    await temporary?.cleanup();
  });

  async function start(scenario: Scenario) {
    sequence = 0;
    const fi = await seedRun(temporary, db);
    const sessionId = fi.native.normalizedSessionId;
    const provider = deterministicProvider({
      runId: fi.runId, sessionId, sourceInstanceId: fi.native.runnerInstanceId, scenario,
    });
    let settled: { ok: true; value: unknown } | { ok: false; error: unknown } | null = null;
    const execution = executePaperclipNativeSession({
      db, execution: fi.execution, runnerInstanceId: fi.native.runnerInstanceId,
      backend: provider.backend, turnTimeoutMs: 0,
    }).then(
      (value) => { settled = { ok: true, value }; return value; },
      (error) => { settled = { ok: false, error }; throw error; },
    );
    execution.catch(() => undefined);
    return { fi, provider, execution, getSettled: () => settled };
  }

  it("probes once, loses once, tells the agent once and records one terminal Retry outcome", async () => {
    const run = await start("lost");
    try {
      let boundTimer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        run.execution.then(() => undefined, () => undefined),
        new Promise<void>((resolve) => { boundTimer = setTimeout(resolve, STATED_BOUND_MS); }),
      ]).finally(() => { if (boundTimer !== undefined) clearTimeout(boundTimer); });
      expect(run.getSettled(), "a lost box command must not keep the run waiting past the stated bound").not.toBeNull();
      const settled = run.getSettled()!;
      expect(settled.ok).toBe(false);
      if (!settled.ok) {
        const message = settled.error instanceof Error ? settled.error.message : String(settled.error);
        expect(message).toContain("box_command_lost");
      }
      // ONE live probe, ONE loss, ONE message to the agent.
      expect(run.provider.probeCalls).toHaveLength(1);
      expect(run.provider.probeCalls[0]).toMatchObject({ turnId: "turn-1", executionId: "tool-bash-1" });
      expect(run.provider.steers).toHaveLength(1);
      expect(run.provider.steers[0]).toContain("box_command_lost");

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

      // ONE Retry outcome: terminal failure with box_command_lost and no automatic retry.
      const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.fi.runId));
      expect(finalization).toMatchObject({ phase: "terminal_failure", failureCode: "box_command_lost" });
      expect(nativeSessionFailureDisposition(1, new Date(), "box_command_lost")).toEqual({
        phase: "terminal_failure", failureCode: "box_command_lost", nextAttemptAt: null,
      });
    } finally {
      await run.provider.session.close({ reason: "test cleanup" });
      await run.execution.catch(() => undefined);
    }
  }, 60_000);

  it("control: a long but live command is probed once and not cut", async () => {
    const run = await start("live");
    try {
      const value = await run.execution;
      expect(value).toMatchObject({ nativeFinalization: { terminal: { runTerminalState: "succeeded" } } });
      expect(run.provider.probeCalls).toHaveLength(1);
      expect(run.provider.steers).toHaveLength(0);
    } finally {
      await run.provider.session.close({ reason: "test cleanup" });
    }
  }, 60_000);

  it("control: a normal command completes as today without probing", async () => {
    const run = await start("normal");
    try {
      const value = await run.execution;
      expect(value).toMatchObject({ nativeFinalization: { terminal: { runTerminalState: "succeeded" } } });
      expect(run.provider.probeCalls).toHaveLength(0);
      expect(run.provider.steers).toHaveLength(0);
    } finally {
      await run.provider.session.close({ reason: "test cleanup" });
    }
  }, 60_000);
});
