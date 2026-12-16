// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream resume suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agents, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, type Db,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { DurablePrpControlPlane, captureLegacyDurablePrpCheckpoint } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { createNativeControllerRecovery, resolveNativeControllerRecovery } from "./native-controller-recovery.js";
import { insertMigratedNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import {
  NATIVE_TOOL_CONTRACT_FINGERPRINT, buildNativeExecutionWithCheckpoint, findNativeSessionResumeRun, rebindNativeSessionCheckpoint, withLostBoxEvidence,
} from "./native-session-resume.js";
import { continuationKeepsSession } from "./retry-keeps-session.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("native-session-keep-through-builder-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

/**
 * Every keep decision below goes through the REAL builder: the keep rule says keep, then the run Paperclip's own selection returns is handed to
 * buildNativeExecutionWithCheckpoint (the function runtime selection calls), and the session id and checkpoint it returns are the ones reused. Nothing installs the
 * session by hand. Real Postgres, NOT end to end: no runner, no provider, no sandbox.
 */
function world() {
  const w = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), sessionId: randomUUID(), currentRunId: randomUUID(), clock: 0 };
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));
  const execution = (runId: string) => buildNativeExecutionInput({
    companyId: w.companyId, runId, issue: { id: w.issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" }, taskPrompt: "Only the current turn",
    agentId: w.agentId, workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: w.sessionId, provider: "codex",
    completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
    runtimeContext: nativeRuntimeContextFixture(),
  });
  const checkpointOf = (runId: string, extra: Record<string, unknown> = {}) => ({ backendKind: "runner", driverKind: "codex_app_server", sessionId: "provider-thread-123",
    providerSessionId: "provider-thread-123", cursor: "42", identity: { runId, sessionId: w.sessionId, companyId: w.companyId, issueId: w.issueId, agentId: w.agentId },
    semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
    terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
    activeTurnId: null, terminalTurns: [{ turnId: "turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: "provider-thread-123" }], ...extra });
  /** A run that took its own turn and owns its own saved session. */
  async function ownRun(second: number, options: { status?: "succeeded" | "failed"; errorCode?: string | null; checkpoint?: Record<string, unknown>;
    turn?: boolean; completed?: boolean; stamp?: boolean; finalization?: string; lease?: "stopped" | "stopped_late" | "live" } = {}) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.agentId, issueId: w.issueId, nativeIssueId: w.issueId, runtimeMode: "native", driverKind: "pi_rpc",
      status: options.status ?? "succeeded", errorCode: options.errorCode ?? null, nativeSessionId: w.sessionId, sessionIdAfter: "provider-session",
      createdAt: at(second), startedAt: at(second), finishedAt: at(second + 1), contextSnapshot: { issueId: w.issueId, ...(options.stamp ? { keptSessionContinuation: true } : {}) },
      runnerProfileJson: { nativeToolContractFingerprint: NATIVE_TOOL_CONTRACT_FINGERPRINT, nativeExecutionInput: execution(id), sessionCheckpoint: checkpointOf(id, options.checkpoint) } });
    if (options.turn !== false) await db.insert(heartbeatRunEvents).values({ companyId: w.companyId, agentId: w.agentId, runId: id, eventType: "turn.started", seq: 1 });
    if (options.completed !== false && options.status !== "failed") await db.insert(heartbeatRunEvents).values({ companyId: w.companyId, agentId: w.agentId, runId: id, eventType: "turn.completed", seq: 2 });
    if (options.finalization) await db.insert(nativeRunFinalizations).values({ companyId: w.companyId, issueId: w.issueId, runId: id, phase: options.finalization, attempt: 1, resultId: null });
    // The run's box. The lease STATUS stays 'active' (it lags the receipt in production and is never read); the Paperclip-written stop receipt is the evidence.
    if (options.lease) {
      const lease = { companyId: w.companyId, id: randomUUID(), issueId: w.issueId, heartbeatRunId: id, provider: "boat", providerLeaseId: randomUUID() };
      const receipt = options.lease === "live" ? undefined
        : { ...remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" })!, confirmedAt: at(options.lease === "stopped" ? second + 2 : 20_001).toISOString() };
      await db.insert(environmentLeases).values({ ...lease, status: "active", ...(receipt ? { metadata: { remoteExecutionTermination: receipt } } : {}) });
    }
    return id;
  }
  /** A follow-up that failed before any provider work, holding only the checkpoint it inherited (rebound to itself). */
  async function unstarted(second: number, from: string, options: { errorCode?: string; stamp?: boolean } = {}) {
    const id = randomUUID();
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, from));
    const inherited = rebindNativeSessionCheckpoint({ previousRun: { ...source!, errorCode: null }, currentExecution: execution(id) });
    expect(inherited).not.toBeNull();
    const errorCode = options.errorCode ?? "native_continuation_requires_reconciliation";
    await db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.agentId, issueId: w.issueId, nativeIssueId: w.issueId, runtimeMode: "native", driverKind: "pi_rpc",
      status: "failed", errorCode, nativeSessionId: w.sessionId, createdAt: at(second), startedAt: at(second), finishedAt: at(second),
      contextSnapshot: { issueId: w.issueId, ...(options.stamp ? { keptSessionContinuation: true } : {}) },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      runnerProfileJson: { nativeToolContractFingerprint: NATIVE_TOOL_CONTRACT_FINGERPRINT, nativeExecutionInput: execution(id), sessionCheckpoint: inherited } });
    await db.insert(nativeRunFinalizations).values({ companyId: w.companyId, issueId: w.issueId, runId: id, phase: "terminal_failure", attempt: 1, failureCode: errorCode, resultId: null });
    return id;
  }
  const pointer = (runId: string) => db.insert(agentTaskSessions).values({ companyId: w.companyId, agentId: w.agentId, adapterType: "paperclip_runner", taskKey: w.issueId,
    sessionParamsJson: { sessionId: w.sessionId }, lastRunId: runId });
  async function setup() {
    await db.insert(companies).values({ id: w.companyId, name: "Example", issuePrefix: `K${w.companyId.replaceAll("-", "").slice(0, 12)}` });
    await db.insert(agents).values({ id: w.agentId, companyId: w.companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
    await db.insert(issues).values({ id: w.issueId, companyId: w.companyId, title: "Example", assigneeAgentId: w.agentId });
  }
  const lookup = { companyId: w.companyId, agentId: w.agentId, issueId: w.issueId, normalizedSessionId: w.sessionId, currentRunId: w.currentRunId, beforeCreatedAt: at(20_000) };
  const keeps = (sourceRunId: string) => continuationKeepsSession(db as unknown as Db, { companyId: w.companyId, issueId: w.issueId, agentId: w.agentId, sourceRunId });
  /** What runtime selection does for the next run: the selector's run goes to the builder. */
  async function rebuilt() {
    // The run being prepared exists only while it is prepared: the keep rule decides before that run is created.
    await db.insert(heartbeatRuns).values({ id: w.currentRunId, companyId: w.companyId, agentId: w.agentId, nativeIssueId: w.issueId, nativeSessionId: w.sessionId, runtimeMode: "native",
      status: "running", createdAt: at(10_000), runnerProfileJson: {} });
    const selected = await withLostBoxEvidence(db, await findNativeSessionResumeRun(db, lookup), at(10_000));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, w.currentRunId));
    const built = buildNativeExecutionWithCheckpoint({ previousRun: selected, normalizedSessionId: w.sessionId, buildExecution: ({ normalizedSessionId, resumedSession }) => {
      const next = execution(w.currentRunId);
      next.session.normalizedSessionId = normalizedSessionId;
      next.task.prompt = resumedSession ? "wake delta" : "original goal and complete handoff";
      return next;
    } });
    return { selected, built, reused: built.checkpoint !== null && built.normalizedSessionId === w.sessionId };
  }
  return { ...w, at, execution, checkpointOf, ownRun, unstarted, pointer, setup, lookup, keeps, rebuilt };
}

describe("a lost box (the lease carries Paperclip's bound stop receipt) keeps the session through both hops", () => {
  it("keeps, the builder reuses the session, then keeps again after a continuation that failed before any provider work", async () => {
    const f = world(); await f.setup();
    const lost = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", lease: "stopped",
      checkpoint: { terminal: null, activeTurnId: "turn-in-flight" } });
    await f.pointer(lost);
    expect(await f.keeps(lost)).toBe(true);
    const first = await f.rebuilt();
    expect(first.selected?.id).toBe(lost);
    expect(first.reused).toBe(true);
    expect(first.built.checkpoint?.identity.runId).toBe(f.currentRunId);

    const hop1 = await f.unstarted(5, lost, { errorCode: "adapter_failed", stamp: true });
    expect(await f.keeps(hop1)).toBe(true);
    const second = await f.rebuilt();
    expect(second.selected?.id).toBe(lost);
    expect(second.reused).toBe(true);

    // The continuation that DID take a turn spent the chain's one resume.
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: hop1, eventType: "turn.started", seq: 1 });
    expect(await f.keeps(hop1)).toBe(false);
  }, 60_000);

  it.each([
    { shape: "a provider-terminal run on a LIVE box (no stop receipt)", lease: "live" as const },
    { shape: "a provider-terminal run with no lease record at all", lease: undefined },
    { shape: "a stopped box whose run recorded a failed terminal", lease: "stopped" as const, checkpoint: { terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "failed", runTerminalState: "failed", reportedWorkDisposition: "yielded" } } },
  ])("starts a new session after $shape: the rule declines and the builder agrees", async ({ lease, checkpoint }) => {
    const f = world(); await f.setup();
    const ended = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", ...(lease ? { lease } : {}), ...(checkpoint ? { checkpoint } : {}) });
    await f.pointer(ended);
    expect(await f.keeps(ended)).toBe(false);
    expect((await f.rebuilt()).reused).toBe(false);
  }, 60_000);

  // The known gap: a follow-up created BEFORE the receipt lands starts a new session (the builder compares the receipt's confirmedAt with the follow-up's creation).
  it("starts a new session when the receipt was confirmed after the follow-up was created", async () => {
    const f = world(); await f.setup();
    const lost = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", lease: "stopped_late" });
    await f.pointer(lost);
    expect((await f.rebuilt()).reused).toBe(false);
  }, 60_000);
});

describe("an ordinary transient failure keeps the session through the second hop", () => {
  it("keeps after a continuation that failed before any provider work, and the builder resumes the interrupted owner", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    await f.pointer(owner);
    expect(await f.keeps(owner)).toBe(true);
    const hop1 = await f.unstarted(5, owner, { errorCode: "adapter_failed", stamp: true });
    expect(await f.keeps(hop1)).toBe(true);
    const next = await f.rebuilt();
    expect(next.selected?.id).toBe(owner);
    expect(next.reused).toBe(true);
  }, 60_000);

  it("starts a new session when the interrupted owner's provider state was refused", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_provider_state_incompatible", completed: true });
    await f.pointer(owner);
    const hop1 = await f.unstarted(5, owner, { errorCode: "adapter_failed", stamp: true });
    expect(await f.keeps(hop1)).toBe(false);
    expect((await f.rebuilt()).reused).toBe(false);
  }, 60_000);
});

describe("the selector reaches the saved owner, and never crosses a run that ended the session", () => {
  it.each([31, 32, 140])("selects the saved owner behind %i unstarted follow-ups and the builder reuses it", async count => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    let newest = owner;
    for (let index = 0; index < count; index++) newest = await f.unstarted(2 + index, owner);
    const next = await f.rebuilt();
    expect(next.selected?.id).toBe(owner);
    expect(next.reused).toBe(true);
    expect(await f.keeps(newest)).toBe(true);
  }, 180_000);

  // The newest follow-up carries a refusal of the session (the provider could not restore it): it is a barrier, never skipped to reach the older owner.
  it.each([3, 32])("stops at a newest unstarted follow-up that ended the session (%i follow-ups behind it)", async count => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    for (let index = 0; index < count; index++) await f.unstarted(2 + index, owner);
    const barrier = await f.unstarted(2 + count, owner, { errorCode: "native_provider_state_incompatible" });
    const next = await f.rebuilt();
    expect(next.selected?.id).toBe(barrier);
    expect(next.reused).toBe(false);
    expect(await f.keeps(barrier)).toBe(false);
  }, 180_000);

  it("stops at a provider-terminal run however many unstarted follow-ups follow it", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    const terminal = await f.ownRun(1, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure" });
    for (let index = 0; index < 40; index++) await f.unstarted(3 + index, terminal);
    const next = await f.rebuilt();
    expect(next.selected?.id).toBe(terminal);
    expect(next.reused).toBe(false);
  }, 180_000);
});

describe("controller recovery selects the same saved owner behind a long run of unstarted follow-ups", () => {
  it.each([32, 140])("recovers from the saved owner behind %i follow-ups", async count => {
    const f = world(); await f.setup();
    const runnerInstanceId = randomUUID();
    const owner = await f.ownRun(0);
    // The saved owner as controller recovery loads it: a settled checkpoint with its controller recovery record and its durable controller checkpoint.
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, owner));
    const checkpoint = { sessionId: "provider-session", cursor: 4, activeTurnId: null, terminal: null, pendingRuntimeRequests: [],
      identity: { companyId: f.companyId, issueId: f.issueId, runId: owner, agentId: f.agentId, sessionId: f.sessionId } };
    await db.update(heartbeatRuns).set({ runnerInstanceId, processPid: 17, processGroupId: 19, processStartedAt: f.at(0), runnerProfileJson: { ...(saved!.runnerProfileJson as object),
      sessionCheckpoint: checkpoint, nativeControllerRecovery: createNativeControllerRecovery(checkpoint as never, { configDigest: `sha256:${"a".repeat(64)}`, processConfigDigest: null },
        { runId: owner, runnerInstanceId, normalizedSessionId: f.sessionId }) } }).where(eq(heartbeatRuns.id, owner));
    const stateDir = mkdtempSync(`${tmpdir()}/paperclip-keep-builder-`);
    try {
      const controller = new DurablePrpControlPlane({ stateDirectory: stateDir, identity: { runId: owner, normalizedSessionId: f.sessionId, runnerInstanceId,
        environmentLeaseId: "lease-1", turnId: "turn-1", itemId: "item-1" }, expectedRunnerVersion: "0.0.0", expectedRunnerDigest: `sha256:${"b".repeat(64)}` });
      const durable = captureLegacyDurablePrpCheckpoint(JSON.stringify(controller.store.state), { runId: owner, runnerInstanceId, normalizedSessionId: f.sessionId },
        { version: "0.0.0", digest: `sha256:${"b".repeat(64)}` });
      await db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId: f.companyId, issueId: f.issueId, runId: owner }, durable));
    } finally { rmSync(stateDir, { recursive: true, force: true }); }
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: owner, phase: "committed", attempt: 1, resultId: null, leaseOwner: null, controllerPid: 17 });
    for (let index = 0; index < count; index++) await f.unstarted(2 + index, owner);
    await db.insert(heartbeatRuns).values({ id: f.currentRunId, companyId: f.companyId, agentId: f.agentId, nativeIssueId: f.issueId, nativeSessionId: f.sessionId, runtimeMode: "native",
      status: "running", createdAt: f.at(10_000), runnerProfileJson: {} });
    const recovered = await resolveNativeControllerRecovery(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, currentRunId: f.currentRunId, normalizedSessionId: f.sessionId });
    expect(recovered.kind).toBe("recoverable");
    if (recovered.kind === "recoverable") expect(recovered.checkpoint.runId).toBe(owner);
  }, 180_000);
});
