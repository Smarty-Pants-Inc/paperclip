// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream controller-recovery suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents, companies, createDb, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { assertNativeRetainedSandboxBinding } from "./native-controller-recovery.js";
import { lostBoxOwnerAdmitted } from "./lost-box-owner.js";
import { lostBoxAdmissionSkipsWarmRecovery, lostBoxOutboxTerminalRunIds, lostBoxHoldsResult, lostBoxProviderSessionIdentity, recordLostBoxAdmission, lostBoxRunnerStateSettled, lostBoxWorkDebt, remoteResumeProviderSessionIdentity, verifyRemoteRunnerReattachment } from "./native-session-executor.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";

let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  postgres = await startEmbeddedPostgresTestDatabase("lost-box-retained-binding-", { localOnly: true });
  db = createDb(postgres.connectionString);
}, 30_000);
afterAll(async () => { await db?.$client.end(); await postgres?.cleanup(); });

/**
 * The retained-sandbox binding is the first gate a resume of a session passes when its box was RESUMED (the same box, a new lease). A box the product stopped under a run that was
 * mid-turn (its notification transport failed closed) leaves an owner that is a terminal failure with NO result: the stamped continuation of that run is admitted by the owner's own
 * sealed evidence and by nothing else. Real Postgres; NOT end to end: no runner, no provider, no sandbox; it proves the binding's answer, not that the session then resumes.
 */
const TRANSPORT_LOSS = { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false };
const BOX = "bx_lost_box_1";
const CWD = "/workspace/lost-box";

type Options = {
  stamp?: boolean; retryOf?: "other"; keptPerson?: string | null; receipt?: "none" | "late" | "other_lease"; events?: Array<{ eventType: string; payload: Record<string, unknown> }>;
  detail?: Record<string, unknown>; phase?: string; ownerRecovery?: string; otherRunLease?: boolean; recordedCwd?: string; priorStatus?: string; priorPerson?: string;
  /** A reused box: the committed run before the owner held the same box under its own, earlier lease (as seen on a real stopped-box take). */
  predecessorLease?: "expired" | "active";
};

async function chain(options: Options = {}) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), priorId = randomUUID(), keptId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `L${companyId.replaceAll("-", "").slice(0, 12)}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId });
  const [environment] = await db.insert(environments).values({ name: `Lost box ${priorId}`, driver: "sandbox" }).returning();
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));
  await db.insert(heartbeatRuns).values({ id: priorId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: options.priorStatus ?? "failed",
    errorCode: "native_provider_terminal_failed", nativeSessionId: sessionId, createdAt: at(0), startedAt: at(0), finishedAt: at(100), responsibleUserId: options.priorPerson ?? "person-a",
    contextSnapshot: { issueId },
    runnerProfileJson: { sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: "provider-thread-1", providerSessionId: "provider-thread-1",
      identity: { runId: priorId, sessionId, companyId, issueId, agentId }, activeTurnId: "turn-1" } } });
  await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: priorId, eventType: "turn.started", seq: 1 });
  for (const [index, event] of (options.events ?? [{ eventType: "session.failed", payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } }]).entries())
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: priorId, eventType: event.eventType, seq: 10 + index, payload: event.payload });
  await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: priorId, phase: options.phase ?? "terminal_failure", attempt: 1, resultId: null, failureCode: "native_provider_terminal_failed",
    failureDetail: options.detail ?? TRANSPORT_LOSS, ...(options.ownerRecovery ? { recoveryState: options.ownerRecovery } : {}) });
  if (options.predecessorLease) {
    const predecessorId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: predecessorId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "succeeded",
      nativeSessionId: sessionId, createdAt: at(-60), startedAt: at(-60), finishedAt: at(-40), contextSnapshot: { issueId } });
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: predecessorId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id,
      status: options.predecessorLease, createdAt: at(-50), metadata: { remoteCwd: CWD } });
  }
  const lease = { companyId, id: randomUUID(), issueId, heartbeatRunId: priorId, provider: "boat", providerLeaseId: BOX };
  const receipt = options.receipt === "none" ? undefined
    : { ...remoteTerminationReceipt(options.receipt === "other_lease" ? { ...lease, id: randomUUID() } : lease, { providerLeaseId: BOX, state: "stopped" })!,
      confirmedAt: (options.receipt === "late" ? at(5_000) : at(101)).toISOString() };
  await db.insert(environmentLeases).values({ ...lease, environmentId: environment!.id, status: "expired", createdAt: at(10), metadata: { remoteCwd: options.recordedCwd ?? CWD, ...(receipt ? { remoteExecutionTermination: receipt } : {}) } });
  await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status: "running", nativeSessionId: sessionId,
    createdAt: at(1_000), responsibleUserId: options.keptPerson === undefined ? null : options.keptPerson,
    contextSnapshot: { issueId, retryOfRunId: options.retryOf === "other" ? randomUUID() : priorId, ...(options.stamp === false ? {} : { keptSessionContinuation: true }) } });
  // The continuation's own lease: the SAME box, a new lease (the box was resumed).
  await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: keptId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id, status: "active", metadata: { remoteCwd: CWD } });
  if (options.otherRunLease) {
    const otherId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: otherId, companyId, agentId, issueId, runtimeMode: "native", status: "running", createdAt: at(2_000) });
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: otherId, provider: "boat", providerLeaseId: BOX, environmentId: environment!.id, status: "active", createdAt: at(2_001), metadata: { remoteCwd: CWD } });
  }
  const target = { kind: "remote" as const, transport: "sandbox" as const, providerKey: "boat", environmentId: environment!.id, leaseId: randomUUID(), remoteCwd: CWD,
    sandboxLeaseAcquisition: { outcome: "resumed" as const, providerLeaseId: BOX } };
  const admitted = () => lostBoxOwnerAdmitted(db as never, { companyId, issueId, priorRunId: priorId, keptRunId: keptId });
  const bind = (asKept: boolean) => assertNativeRetainedSandboxBinding(db as never, { companyId, issueId, runId: priorId, target: target as never, ...(asKept ? { keptContinuationRunId: keptId } : {}) });
  return { bind, admitted, companyId, priorId, keptId };
}

const REFUSED = "native_controller_recovery_missing_evidence:retained_sandbox_binding";

describe("the retained-sandbox binding for a lost box", () => {
  it("admits the stamped continuation of a result-less owner whose box the product stopped, on its own evidence", async () => {
    const c = await chain();
    await expect(c.bind(true)).resolves.toEqual({ remoteCwd: CWD, admittedBy: "lost_box_stopped" });
  }, 60_000);

  it("admits it on a reused box: the ended, earlier lease of the owner's committed predecessor on the same box is no claim", async () => {
    const c = await chain({ predecessorLease: "expired" });
    await expect(c.bind(true)).resolves.toEqual({ remoteCwd: CWD, admittedBy: "lost_box_stopped" });
    expect(await c.admitted()).toBe(true);
  }, 60_000);

  it("still refuses a reused box whose earlier lease is still active (another run may still hold the box)", async () => {
    const c = await chain({ predecessorLease: "active" });
    await expect(c.bind(true)).rejects.toThrow(REFUSED);
    expect(await c.admitted()).toBe(false);
  }, 60_000);

  it("admits it for the owner's own person too (a continuation that names the same person)", async () => {
    const c = await chain({ keptPerson: "person-a" });
    await expect(c.bind(true)).resolves.toMatchObject({ admittedBy: "lost_box_stopped" });
  }, 60_000);

  it("keeps the committed-result rule for every other caller: no stamp asked for, nothing admitted", async () => {
    const c = await chain();
    await expect(c.bind(false)).rejects.toThrow(REFUSED);
  }, 60_000);

  it.each([
    ["a continuation without the keep stamp", { stamp: false }],
    ["a continuation that retries another run", { retryOf: "other" as const }],
    ["a continuation of another person", { keptPerson: "person-b" }],
    ["an owner with no stop receipt on its box", { receipt: "none" as const }],
    ["a stop receipt confirmed only after the continuation was created", { receipt: "late" as const }],
    ["a stop receipt bound to another lease", { receipt: "other_lease" as const }],
    ["a provider-ended event on the owner (the provider reported its own failure)", { events: [{ eventType: "session.failed", payload: { error: { code: "provider_exited", message: "exited" } } }] }],
    ["an owner that failed for another provider code", { detail: { ...TRANSPORT_LOSS, originalFailureCode: "provider_crashed" } }],
    ["an owner whose recovery verdict is not an exact checkpoint resume", { detail: { ...TRANSPORT_LOSS, recoveryMode: "bootstrap_retry" } }],
    ["an owner that is not a terminal failure", { phase: "running" }],
    ["an owner that holds a recovery state", { ownerRecovery: "waiting" }],
    ["a box another run's lease also claims", { otherRunLease: true }],
    ["a workspace allocation that is not the retained one", { recordedCwd: "/elsewhere/other" }],
    ["an owner that is not a failed run", { priorStatus: "cancelled" }],
  ] as Array<[string, Options]>)("still refuses %s", async (_name, options) => {
    const c = await chain(options);
    await expect(c.bind(true)).rejects.toThrow(REFUSED);
  }, 60_000);

  it("never admits a continuation whose own row is missing", async () => {
    const c = await chain();
    await db.delete(environmentLeases).where(eq(environmentLeases.heartbeatRunId, c.keptId));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, c.keptId));
    await expect(c.bind(true)).rejects.toThrow(REFUSED);
  }, 60_000);
});

describe("the one owner predicate every demand for a committed result asks (the prior-owner verification asks it too)", () => {
  it("says yes for the stamped continuation of the lost-box owner and no for each refused shape", async () => {
    expect(await (await chain()).admitted()).toBe(true);
    for (const options of [{ stamp: false }, { keptPerson: "person-b" }, { receipt: "none" as const }, { otherRunLease: true }, { phase: "running" }] as Options[])
      expect(await (await chain(options)).admitted()).toBe(false);
  }, 60_000);
});

describe("the Runner state a product-stopped box leaves", () => {
  const OWNER = "run-owner";
  const settled = (extra: Record<string, unknown> = {}) => ({ lifecycle: "ready", outbox: [], warmTransition: null, pendingTerminalDelivery: null, pendingProviderCleanup: null, ...extra });
  it("is accepted as a dead run's state when ready or recoverable_failure with nothing in flight, and its own outbox is not an obstacle", () => {
    expect(lostBoxRunnerStateSettled(settled(), OWNER)).toBe(true);
    expect(lostBoxRunnerStateSettled(settled({ lifecycle: "recoverable_failure" }), OWNER)).toBe(true);
    expect(lostBoxRunnerStateSettled(settled({ outbox: [{ eventType: "runner.reconciled", envelope: { runId: OWNER } }, { eventType: "runner.reconciled", envelope: { payload: { runId: OWNER } } }] }), OWNER)).toBe(true);
    // A completed command's result that was never acknowledged (the box was stopped before the acknowledgement), and a cleanup that names the owner itself.
    expect(lostBoxRunnerStateSettled(settled({ pendingTerminalDelivery: { commandId: "c1", commandType: "runner.close", controllerSeq: 4, lifecycle: "ready" } }), OWNER)).toBe(true);
    expect(lostBoxRunnerStateSettled(settled({ lifecycle: "recoverable_failure", pendingTerminalDelivery: { commandId: "c1", commandType: "runner.close", controllerSeq: 4, lifecycle: "recoverable_failure" } }), OWNER)).toBe(true);
    expect(lostBoxRunnerStateSettled(settled({ pendingProviderCleanup: { commandId: "c2", runId: OWNER } }), OWNER)).toBe(true);
  });
  it("accepts an outbox item of another run only when that run is a terminal run of the session", () => {
    const state = settled({ outbox: [{ eventType: "runner.reconciled", envelope: { runId: "run-before" } }, { eventType: "runner.reconciled", envelope: { runId: OWNER } }] });
    expect(lostBoxRunnerStateSettled(state, OWNER, new Set(["run-before"]))).toBe(true);
    expect(lostBoxRunnerStateSettled(state, OWNER, new Set(["run-elsewhere"]))).toBe(false);
    expect(lostBoxRunnerStateSettled(state, OWNER)).toBe(false);
  });
  it.each([
    ["a running turn", { lifecycle: "running" }],
    ["a closed runner", { lifecycle: "closed" }],
    ["a pending provider cleanup that names no run", { pendingProviderCleanup: { commandId: "c1" } }],
    ["a pending provider cleanup that names another run", { pendingProviderCleanup: { commandId: "c1", runId: "run-other" } }],
    ["a pending terminal delivery with no command id", { pendingTerminalDelivery: { commandType: "runner.close", controllerSeq: 4, lifecycle: "ready" } }],
    ["a pending terminal delivery with no controller sequence", { pendingTerminalDelivery: { commandId: "c1", commandType: "runner.close", lifecycle: "ready" } }],
    ["a pending terminal delivery whose lifecycle is not the state's own", { pendingTerminalDelivery: { commandId: "c1", commandType: "runner.suspend", controllerSeq: 4, lifecycle: "suspended" } }],
    ["a warm transition in flight", { warmTransition: { id: "t1" } }],
    ["an outbox item of another run", { outbox: [{ eventType: "runner.reconciled", envelope: { runId: "run-other" } }] }],
    ["an outbox item of the owner that is not a reconciliation (a provider diagnostic)", { outbox: [{ eventType: "harness.diagnostic", envelope: { runId: OWNER } }] }],
    ["an outbox item with no event type", { outbox: [{ envelope: { runId: OWNER } }] }],
    ["an outbox item with no readable run", { outbox: [{ eventType: "runner.reconciled", envelope: {} }] }],
    ["an outbox that is not a list", { outbox: null }],
  ])("is refused with %s", (_name, extra) => {
    expect(lostBoxRunnerStateSettled(settled(extra as Record<string, unknown>), OWNER)).toBe(false);
  });
});

describe("the runs of the Runner state's outbox that are terminal runs of this session", () => {
  it("names only terminal runs of the same company, agent and session", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), sessionId = randomUUID(), currentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 12)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Example", assigneeAgentId: agentId });
    const run = async (status: string, nativeSessionId: string) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", driverKind: "pi_rpc", status, nativeSessionId });
      return id;
    };
    const ended = await run("succeeded", sessionId), failed = await run("failed", sessionId), running = await run("running", sessionId), otherSession = await run("succeeded", randomUUID());
    const execution = buildNativeExecutionInput({ companyId, runId: currentId, issue: { id: issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" }, taskPrompt: "x",
      agentId, workspace: { id: currentId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: sessionId, provider: "pi_rpc",
      completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Test", criteria: [{ id: "objective", requirement: "Answer" }] } }, runtimeContext: nativeRuntimeContextFixture() });
    const state = { outbox: [ended, failed, running, otherSession, randomUUID()].map(runId => ({ eventType: "runner.reconciled", envelope: { runId } })) };
    const ids = await lostBoxOutboxTerminalRunIds({ db: db as never, execution }, state);
    expect([...ids].sort()).toEqual([ended, failed].sort());
  }, 60_000);
});

describe("the provider session identity of a product-stopped box's owner", () => {
  const execution = (provider: "pi_rpc" | "codex") => buildNativeExecutionInput({ companyId: randomUUID(), runId: randomUUID(), issue: { id: randomUUID(), identifier: "DOT-2", title: "Test", description: null, workMode: "standard" },
    taskPrompt: "x", agentId: randomUUID(), workspace: { id: randomUUID(), cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: randomUUID(), provider,
    completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test", criteria: [{ id: "objective", requirement: "Answer" }] } }, runtimeContext: nativeRuntimeContextFixture() });
  const state = (provider: string, extra: Record<string, unknown> = {}) => ({ schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "turn_active", threadId: "thread-1", providerSessionId: "backend-1",
    activeProviderTurnId: "turn-9", ambiguousTurnStartPending: false, config: { provider, driver: provider === "pi_rpc" ? "pi_rpc" : "codex_app_server" }, ...extra });
  it("reads the session of a cut turn (turn_active) as its thread, only for the lost-box read; the ordinary resume read still refuses it", () => {
    const pi = execution("pi_rpc");
    expect(lostBoxProviderSessionIdentity({ execution: pi, providerState: state("pi_rpc") })).toMatchObject({ providerSessionId: "thread-1", providerBackendSessionId: "backend-1" });
    expect(remoteResumeProviderSessionIdentity({ execution: pi, providerState: state("pi_rpc") })).toMatchObject({ providerSessionId: null });
  });
  it.each([
    ["no thread id", { threadId: "" }],
    ["another schema", { schema: "paperclip.runner.other-state.v1" }],
    ["another provider", { config: { provider: "codex", driver: "codex_app_server" } }],
    ["another driver", { config: { provider: "pi_rpc", driver: "codex_app_server" } }],
    ["a lifecycle that is not a cut turn", { lifecycle: "failed" }],
  ])("still refuses a provider state with %s", (_name, extra) => {
    expect(lostBoxProviderSessionIdentity({ execution: execution("pi_rpc"), providerState: state("pi_rpc", extra as Record<string, unknown>) })).toMatchObject({ providerSessionId: null });
  });
  it("leaves every state the ordinary read accepts exactly as it is", () => {
    const pi = execution("pi_rpc");
    const settled = state("pi_rpc", { lifecycle: "session_open", activeProviderTurnId: null });
    expect(lostBoxProviderSessionIdentity({ execution: pi, providerState: settled })).toEqual(remoteResumeProviderSessionIdentity({ execution: pi, providerState: settled }));
  });
});

describe("warm session recovery steps aside only for the admitted lost-box owner", () => {
  it("skips for the continuation and the owner its restore admitted, and for nothing else", () => {
    const continuation = randomUUID(), owner = randomUUID();
    // No admission: the recovery runs (and refuses a run that did not succeed).
    expect(lostBoxAdmissionSkipsWarmRecovery(continuation, owner)).toBe(false);
    recordLostBoxAdmission(continuation, owner);
    expect(lostBoxAdmissionSkipsWarmRecovery(continuation, owner)).toBe(true);
    // An admission naming another owner, an unreadable identity, and another continuation do not skip.
    expect(lostBoxAdmissionSkipsWarmRecovery(continuation, randomUUID())).toBe(false);
    expect(lostBoxAdmissionSkipsWarmRecovery(continuation, undefined)).toBe(false);
    expect(lostBoxAdmissionSkipsWarmRecovery(randomUUID(), owner)).toBe(false);
  });
});

describe("the reattachment check of a gone Runner whose owner lost its box", () => {
  // The recorded-command runner of the suite's own style: it answers the state read with a fixed state and every other command with an empty success; the check then ends at the
  // identity marker, which proves how far it got. No real box.
  const identity = { runId: "run-owner", normalizedSessionId: "session-1", runnerInstanceId: "runner-1", environmentLeaseId: "lease-1", turnId: "turn-1", itemId: "item-1" };
  const state = { ...identity, lifecycle: "ready", outbox: [{ eventType: "runner.reconciled", envelope: { runId: "run-owner" } }], pendingTerminalDelivery: null };
  const attempt = (lostBoxOwner: boolean) => {
    const execute = async (request: { args: string[] }) => ({ exitCode: 0, timedOut: false, stderr: "",
      stdout: String(request.args[1]).includes("base64 <") ? Buffer.from(JSON.stringify(state)).toString("base64") : "" });
    return verifyRemoteRunnerReattachment({ claim: { runId: "run-owner", remote: { providerLeaseId: "box-1", remoteCwd: "/workspace" } as never }, identity, runId: "run-owner",
      normalizedSessionId: "session-1", requireIdle: true, ...(lostBoxOwner ? { lostBoxOwner: true } : {}),
      target: { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", runner: { execute }, sandboxLeaseAcquisition: { outcome: "resumed", providerLeaseId: "box-1" } } as never });
  };
  it("refuses a Runner with an unsent event as not idle for every ordinary reattachment", async () => {
    await expect(attempt(false)).rejects.toThrow("remote_warm_session_not_idle");
  });
  it("gets past the idle requirement for the admitted owner and is stopped by the next check (the process marker), not by the idle requirement", async () => {
    const outcome = await attempt(true).then(() => "resolved", (error: Error) => error.message);
    expect(outcome).not.toContain("remote_warm_session_not_idle");
  });
});

describe("the work a cut run still owes (judged before anything is copied, reaped or relaunched)", () => {
  const runner = (extra: Record<string, unknown> = {}) => ({ schema: "paperclip.runner.durable.state.v1", lifecycle: "ready", nextSourceSeq: 14, ackedSourceSeq: 12,
    outbox: [{ eventType: "runner.reconciled" }], warmTransition: null, pendingTerminalDelivery: null, pendingProviderCleanup: null,
    processedCommands: { a: { status: "completed" }, b: { status: "failed" } }, ...extra });
  const provider = (extra: Record<string, unknown> = {}) => ({ schema: "paperclip.runner.codex-provider-state.v1", lifecycle: "turn_active", activeProviderTurnId: "turn-9",
    ambiguousTurnStartPending: false, pendingEvents: [], queuedEvents: [], toolBridge: { pending: {} }, goal: null, config: { provider: "pi_rpc" }, ...extra });
  it("owes nothing: the shape of a real stopped box", () => {
    expect(lostBoxWorkDebt(runner(), provider())).toBeNull();
  });
  // A held result is a debt unless the caller delivers it; when it does, every OTHER debt still refuses.
  it("lets a held result through only when the caller delivers it, and nothing else with it", () => {
    const held = provider({ activeProviderResultFingerprint: `sha256:${"a".repeat(64)}` });
    expect(lostBoxWorkDebt(runner(), held as never, { allowHeldResult: true })).toBeNull();
    expect(lostBoxWorkDebt(runner(), provider({ completedTurnAuthoritative: true }) as never, { allowHeldResult: true })).toBeNull();
    expect(lostBoxWorkDebt(runner(), held as never)).toBe("result_held");
    expect(lostBoxWorkDebt(runner(), provider({ activeProviderResultFingerprint: `sha256:${"a".repeat(64)}`, toolBridge: { pending: { c: {} } } }) as never, { allowHeldResult: true })).toBe("tool_call_pending");
    expect(lostBoxWorkDebt(runner({ lifecycle: "running" }), held as never, { allowHeldResult: true })).toBe("runner_lifecycle");
    expect(lostBoxWorkDebt(runner(), provider({ goal: { status: "active" }, completedTurnAuthoritative: true }) as never, { allowHeldResult: true })).toBe("active_goal");
    expect(lostBoxHoldsResult(held as never)).toBe(true);
    expect(lostBoxHoldsResult(provider() as never)).toBe(false);
  });
  it.each([
    ["another runner schema", runner({ schema: "other" }), provider(), "runner_schema"],
    ["a running runner", runner({ lifecycle: "running" }), provider(), "runner_lifecycle"],
    ["an outbox longer than the unacknowledged range", runner({ outbox: [{}, {}] }), provider(), "outbox_not_the_unacknowledged_range"],
    ["an outbox shorter than the unacknowledged range", runner({ outbox: [] }), provider(), "outbox_not_the_unacknowledged_range"],
    ["a warm transition", runner({ warmTransition: { id: "t" } }), provider(), "runner_parked_work"],
    ["a pending terminal delivery", runner({ pendingTerminalDelivery: { commandId: "c" } }), provider(), "runner_parked_work"],
    ["a pending provider cleanup", runner({ pendingProviderCleanup: { commandId: "c" } }), provider(), "runner_parked_work"],
    ["a command the runner never finished", runner({ processedCommands: { a: { status: "running" } } }), provider(), "processed_command_unfinished"],
    ["no processed-command record", runner({ processedCommands: null }), provider(), "processed_command_unfinished"],
    ["another provider schema", runner(), provider({ schema: "other" }), "provider_schema"],
    ["no cut turn", runner(), provider({ activeProviderTurnId: null }), "no_cut_turn"],
    ["an ambiguous turn start", runner(), provider({ ambiguousTurnStartPending: true }), "ambiguous_turn_start"],
    ["a pending provider event", runner(), provider({ pendingEvents: [{ eventType: "x" }] }), "provider_pending_work"],
    ["a queued provider event", runner(), provider({ queuedEvents: [{ eventType: "x" }] }), "provider_pending_work"],
    ["a pending provider request of any other name", runner(), provider({ pendingRequests: { r1: {} } }), "provider_pending_work"],
    ["a pending Paperclip tool call", runner(), provider({ toolBridge: { pending: { "semantic-call-1": {} } } }), "tool_call_pending"],
    ["an active goal", runner(), provider({ goal: { status: "active" } }), "active_goal"],
    ["a held result (the turn filed its result)", runner(), provider({ activeProviderResultFingerprint: `sha256:${"a".repeat(64)}` }), "result_held"],
    ["an authoritative completed turn", runner(), provider({ completedTurnAuthoritative: true }), "result_held"],
  ])("owes work with %s", (_name, r, p, reason) => {
    expect(lostBoxWorkDebt(r as never, p as never)).toBe(reason);
  });
});
