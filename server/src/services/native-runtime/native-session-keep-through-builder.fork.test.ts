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
  buildNativeExecutionWithCheckpoint, nativeToolContractFingerprintForTarget, findNativeSessionResumeRun, findNativeSessionResumeRunForKeep, rebindNativeSessionCheckpoint, withLostBoxEvidence,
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
/** The remote Pi execution target every run here is built for (the builder compares the tool contract of the target). */
const REMOTE_PI_FINGERPRINT = nativeToolContractFingerprintForTarget("remote", "pi_rpc");
const REMOTE = { executionTargetKind: "remote" as const, assignedRemoteRoot: "/workspace" };

/** The event the Codex-compatible facade ITSELF emits when the notification stream breaks (failProtocol): the lost box's own event, never a provider verdict. */
const FACADE_EVENT = { eventType: "session.failed", payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed: runner_process_termination_unconfirmed: runnerd process supervision failed: Boat box is stopped" } } };
const TRANSPORT_LOSS = { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false };

function world() {
  const w = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), sessionId: randomUUID(), currentRunId: randomUUID(), clock: 0 };
  const at = (second: number) => new Date(Date.UTC(2026, 8, 8, 0, 0, second));
  const execution = (runId: string) => buildNativeExecutionInput({
    companyId: w.companyId, runId, issue: { id: w.issueId, identifier: "DOT-2", title: "Test", description: null, workMode: "standard" }, taskPrompt: "Only the current turn",
    agentId: w.agentId, workspace: { id: runId, cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, normalizedSessionId: w.sessionId, provider: "pi_rpc",
    completionContract: { id: "70000000-0000-4000-8000-000000000007", sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
      contract: { revision: "1", objective: "Test session resumption", criteria: [{ id: "objective", requirement: "Answer the current turn" }] } },
    runtimeContext: nativeRuntimeContextFixture(),
  });
  const checkpointOf = (runId: string, extra: Record<string, unknown> = {}) => ({ backendKind: "runner", driverKind: "pi_rpc", workingDirectory: "/workspace", sessionId: "provider-thread-123",
    providerSessionId: "provider-thread-123", cursor: "42", identity: { runId, sessionId: w.sessionId, companyId: w.companyId, issueId: w.issueId, agentId: w.agentId },
    semanticResult: { schema: "paperclip.run-result.v1", reportedWorkDisposition: "done", summary: "old" },
    terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded", reportedWorkDisposition: "done" },
    activeTurnId: null, terminalTurns: [{ turnId: "turn", state: "completed" }], pendingRuntimeRequests: [], lineage: [{ threadId: "provider-thread-123" }], ...extra });
  /** A run that took its own turn and owns its own saved session. */
  async function ownRun(second: number, options: { status?: "succeeded" | "failed"; errorCode?: string | null; checkpoint?: Record<string, unknown>;
    turn?: boolean; completed?: boolean; stamp?: boolean; finalization?: string; failureDetail?: Record<string, unknown>; lease?: "stopped" | "stopped_late" | "stopped_future" | "live"; events?: Array<{ eventType: string; payload?: Record<string, unknown> }> } = {}) {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.agentId, issueId: w.issueId, nativeIssueId: w.issueId, runtimeMode: "native", driverKind: "pi_rpc",
      status: options.status ?? "succeeded", errorCode: options.errorCode ?? null, nativeSessionId: w.sessionId, sessionIdAfter: "provider-session",
      createdAt: at(second), startedAt: at(second), finishedAt: at(second + 1), responsibleUserId: "person-a", contextSnapshot: { issueId: w.issueId, ...(options.stamp ? { keptSessionContinuation: true } : {}) },
      runnerProfileJson: { nativeToolContractFingerprint: REMOTE_PI_FINGERPRINT, nativeExecutionInput: execution(id), sessionCheckpoint: checkpointOf(id, options.checkpoint) } });
    if (options.turn !== false) await db.insert(heartbeatRunEvents).values({ companyId: w.companyId, agentId: w.agentId, runId: id, eventType: "turn.started", seq: 1 });
    if (options.completed !== false && options.status !== "failed") await db.insert(heartbeatRunEvents).values({ companyId: w.companyId, agentId: w.agentId, runId: id, eventType: "turn.completed", seq: 2 });
    for (const [index, event] of (options.events ?? []).entries()) await db.insert(heartbeatRunEvents).values({ companyId: w.companyId, agentId: w.agentId, runId: id, eventType: event.eventType, seq: 10 + index, payload: event.payload ?? {} });
    if (options.finalization) await db.insert(nativeRunFinalizations).values({ companyId: w.companyId, issueId: w.issueId, runId: id, phase: options.finalization, attempt: 1, resultId: null,
      ...(options.failureDetail ? { failureCode: options.errorCode ?? null, failureDetail: options.failureDetail } : {}) });
    // The run's box. The lease STATUS stays 'active' (it lags the receipt in production and is never read); the Paperclip-written stop receipt is the evidence.
    if (options.lease) {
      const lease = { companyId: w.companyId, id: randomUUID(), issueId: w.issueId, heartbeatRunId: id, provider: "boat", providerLeaseId: randomUUID() };
      const receipt = options.lease === "live" ? undefined
        : { ...remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" })!, confirmedAt: (options.lease === "stopped_future" ? new Date(Date.now() + 3_600_000) : at(options.lease === "stopped" ? second + 2 : 20_001)).toISOString() };
      await db.insert(environmentLeases).values({ ...lease, status: "active", ...(receipt ? { metadata: { remoteExecutionTermination: receipt } } : {}) });
    }
    return id;
  }
  /** A follow-up that failed before any provider work, holding only the checkpoint it inherited (rebound to itself). */
  async function unstarted(second: number, from: string, options: { errorCode?: string; stamp?: boolean; phase?: string; failureDetail?: Record<string, unknown>; error?: string } = {}) {
    const id = randomUUID();
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, from));
    // The checkpoint the follow-up inherited IS the builder's own output for the run it resumed (with that run's real error code and lost-box evidence), as at runtime selection.
    const judged = await withLostBoxEvidence(db, source!, at(second), { keptSession: true });
    const built = buildNativeExecutionWithCheckpoint({ previousRun: judged, normalizedSessionId: w.sessionId, ...REMOTE, keptSession: true, buildExecution: ({ normalizedSessionId, resumedSession }) => {
      const next = execution(id);
      next.session.normalizedSessionId = normalizedSessionId;
      next.task.prompt = resumedSession ? "wake delta" : "original goal and complete handoff";
      return next;
    } });
    const inherited = built.checkpoint;
    expect(inherited).not.toBeNull();
    const errorCode = options.errorCode ?? "native_continuation_requires_reconciliation";
    await db.insert(heartbeatRuns).values({ id, companyId: w.companyId, agentId: w.agentId, issueId: w.issueId, nativeIssueId: w.issueId, runtimeMode: "native", driverKind: "pi_rpc",
      status: "failed", errorCode, ...(options.error ? { error: options.error } : {}), nativeSessionId: w.sessionId, responsibleUserId: "person-a", createdAt: at(second), startedAt: at(second), finishedAt: at(second),
      contextSnapshot: { issueId: w.issueId, ...(options.stamp ? { keptSessionContinuation: true } : {}) },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      runnerProfileJson: { nativeToolContractFingerprint: REMOTE_PI_FINGERPRINT, nativeExecutionInput: execution(id), sessionCheckpoint: inherited } });
    await db.insert(nativeRunFinalizations).values({ companyId: w.companyId, issueId: w.issueId, runId: id, phase: options.phase ?? "terminal_failure", attempt: 1, failureCode: errorCode, resultId: null,
      ...(options.failureDetail ? { failureDetail: options.failureDetail } : {}) });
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
  const keeps = (sourceRunId: string, asOf?: Date, releasedByPerson?: string) => continuationKeepsSession(db as unknown as Db, { companyId: w.companyId, issueId: w.issueId, agentId: w.agentId, sourceRunId,
    ...(asOf ? { asOf } : {}), ...(releasedByPerson !== undefined ? { releasedByPerson } : {}) });
  /** What runtime selection does for the next run: the selector's run goes to the builder. */
  /** `stamped` is whether the run carries the keep rule's stamp: runtime selection shows the lost-box evidence only then. */
  async function rebuilt(options: { stamped?: boolean } = {}) {
    // The run being prepared exists only while it is prepared: the keep rule decides before that run is created.
    await db.insert(heartbeatRuns).values({ id: w.currentRunId, companyId: w.companyId, agentId: w.agentId, nativeIssueId: w.issueId, nativeSessionId: w.sessionId, runtimeMode: "native",
      status: "running", createdAt: at(10_000), runnerProfileJson: {} });
    // What runtime selection does: only a stamped run gets the extended selection, the evidence and the builder's keep flag; every other run is selected and judged as before.
    const keptSession = options.stamped ?? false;
    const selected = keptSession ? await withLostBoxEvidence(db, await findNativeSessionResumeRunForKeep(db, lookup), at(10_000), { keptSession })
      : await findNativeSessionResumeRun(db, lookup);
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, w.currentRunId));
    const built = buildNativeExecutionWithCheckpoint({ previousRun: selected, normalizedSessionId: w.sessionId, ...REMOTE, keptSession, buildExecution: ({ normalizedSessionId, resumedSession }) => {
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
    const lost = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", failureDetail: TRANSPORT_LOSS, lease: "stopped", events: [FACADE_EVENT],
      checkpoint: { terminal: null, activeTurnId: "turn-in-flight" } });
    await f.pointer(lost);
    expect(await f.keeps(lost)).toBe(true);
    const first = await f.rebuilt({ stamped: true });
    expect(first.selected?.id).toBe(lost);
    expect(first.reused).toBe(true);
    expect(first.built.checkpoint?.identity.runId).toBe(f.currentRunId);

    const hop1 = await f.unstarted(5, lost, { errorCode: "adapter_failed", stamp: true });
    expect(await f.keeps(hop1)).toBe(true);
    const second = await f.rebuilt({ stamped: true });
    expect(second.selected?.id).toBe(lost);
    expect(second.reused).toBe(true);

    // The continuation that DID take a turn spent the chain's one resume.
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: hop1, eventType: "turn.started", seq: 1 });
    expect(await f.keeps(hop1)).toBe(false);
  }, 60_000);

  it.each([
    { shape: "a provider-terminal run on a LIVE box (no stop receipt)", lease: "live" as const, failureDetail: TRANSPORT_LOSS },
    { shape: "a provider-terminal run with no lease record at all", lease: undefined, failureDetail: TRANSPORT_LOSS },
    // The provider REPORTED its session ended (its own code), and teardown then stopped the box and wrote the same receipt: the session is not kept.
    { shape: "a session the provider reported ended, whose box teardown then stopped", lease: "stopped" as const, failureDetail: { ...TRANSPORT_LOSS, originalFailureCode: "provider_exited" } },
    // The provider exited (or reported its session failed) first; a later loss of the stream was classified as a transport loss and teardown wrote the same receipt.
    { shape: "a provider exit, then a transport loss, then a teardown receipt", lease: "stopped" as const, failureDetail: TRANSPORT_LOSS, events: [{ eventType: "harness.diagnostic", payload: { code: "provider_process_exited", message: "Provider process exited" } }] },
    { shape: "a session.failed, then a transport loss, then a teardown receipt", lease: "stopped" as const, failureDetail: TRANSPORT_LOSS, events: [{ eventType: "session.failed", payload: { error: { code: "provider_exited" } } }] },
    { shape: "a receipt dated in the future", lease: "stopped_future" as const, failureDetail: TRANSPORT_LOSS },
    { shape: "a transport loss whose checkpoint is not exactly resumable", lease: "stopped" as const, failureDetail: { ...TRANSPORT_LOSS, recoveryMode: "ambiguous_state" } },
    { shape: "a stopped box with no coordinator detail at all", lease: "stopped" as const, failureDetail: undefined },
  ])("starts a new session after $shape: the rule declines and the builder agrees", async ({ lease, failureDetail, events }) => {
    const f = world(); await f.setup();
    const ended = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", ...(failureDetail ? { failureDetail } : {}),
      ...(lease ? { lease } : {}), ...(events ? { events } : {}) });
    await f.pointer(ended);
    expect(await f.keeps(ended)).toBe(false);
    expect((await f.rebuilt({ stamped: true })).reused).toBe(false);
  }, 60_000);

  // Ordinary selection (a wake nobody asked the keep rule about, a connected chat's follow-up included) never reuses a provider-terminal run, receipt or not.
  it("starts a new session for an ordinary follow-up after a lost box: the evidence is shown only to a run that carries the keep stamp", async () => {
    const f = world(); await f.setup();
    const lost = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", failureDetail: TRANSPORT_LOSS, lease: "stopped", events: [FACADE_EVENT] });
    await f.pointer(lost);
    expect((await f.rebuilt({ stamped: false })).reused).toBe(false);
    expect((await f.rebuilt({ stamped: true })).reused).toBe(true);
  }, 60_000);

  // The known gap: a follow-up created BEFORE the receipt lands starts a new session (the builder compares the receipt's confirmedAt with the follow-up's creation).
  it("starts a new session when the receipt was confirmed after the follow-up was created", async () => {
    const f = world(); await f.setup();
    const lost = await f.ownRun(0, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", failureDetail: TRANSPORT_LOSS, lease: "stopped_late" });
    await f.pointer(lost);
    // The rule judged at the follow-up's own creation time agrees with the builder (the receipt did not exist yet), and so does the builder.
    expect(await f.keeps(lost, f.at(10_000))).toBe(false);
    expect((await f.rebuilt({ stamped: true })).reused).toBe(false);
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
    const next = await f.rebuilt({ stamped: true });
    expect(next.selected?.id).toBe(owner);
    expect(next.reused).toBe(true);
  }, 60_000);

  it("starts a new session when the interrupted owner's provider state was refused (nothing is inherited from it)", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_provider_state_incompatible", completed: true });
    await f.pointer(owner);
    expect(await f.keeps(owner)).toBe(false);
    expect((await f.rebuilt({ stamped: true })).reused).toBe(false);
  }, 60_000);
});

describe("a lagging saved pointer keeps through the second hop", () => {
  // A succeeded and the pointer still names it; B resumed A's session and failed AFTER a turn; C (stamped) failed before any provider work. B owns the checkpoint a resume loads:
  // B's own progress is not intervening progress for A.
  it("keeps when the owner B took its own turn after the pointer's run A", async () => {
    const f = world(); await f.setup();
    const a = await f.ownRun(0);
    await f.pointer(a);
    const b = await f.ownRun(5, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    const c = await f.unstarted(10, b, { errorCode: "adapter_failed", stamp: true });
    expect(await f.keeps(c)).toBe(true);
    const next = await f.rebuilt({ stamped: true });
    expect(next.selected?.id).toBe(b);
    expect(next.reused).toBe(true);
    // A run of the session that took a turn BETWEEN the pointer's run and B is still intervening progress.
    const between = await f.ownRun(2, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    expect(between).not.toBe(b);
    expect(await f.keeps(c)).toBe(false);
  }, 60_000);
});

describe("one refusal list: the selector stops at it and the builder refuses it", () => {
  it.each(["native_checkpoint_resume_refused", "native_event_replay_conflict", "runner_task_admission_rejected", "native_provider_startup_rejected", "native_session_cleanup_quarantined",
    "native_provider_session_closed", "native_provider_state_incompatible", "native_provider_side_effect_pending", "provider_process_exited", "provider_exited"])("%s: a newest follow-up that carries it is never resumed", async errorCode => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    const barrier = await f.unstarted(5, owner, { errorCode });
    const next = await f.rebuilt({ stamped: true });
    expect(next.selected?.id).toBe(barrier);
    expect(next.reused).toBe(false);
    expect(await f.keeps(barrier)).toBe(false);
  }, 60_000);

  it.each(["native_checkpoint_resume_refused", "native_provider_session_closed"])("%s on the saved owner itself: the builder starts a new session", async errorCode => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode, completed: true });
    await f.pointer(owner);
    expect((await f.rebuilt({ stamped: true })).reused).toBe(false);
    expect(await f.keeps(owner)).toBe(false);
  }, 60_000);
});

describe("a due, unclaimed bootstrap_retry", () => {
  // A carried checkpoint with no provider work is the executor's bootstrap_retry; its same-run retry may still be claimed, and the shared selector (ordinary selection,
  // controller recovery) selects it as it always did: the follower itself holds no controller record or durable checkpoint. The keep rule therefore counts it as taking
  // the session up (the next continuation is fresh: it fails closed) rather than promise an owner the selector does not select.
  it("is counted as taking the session up: the continuation after it is fresh", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    await f.pointer(owner);
    const retry = await f.unstarted(5, owner, { errorCode: "native_session_interrupted", stamp: true, phase: "retryable_failure",
      failureDetail: { recoveryMode: "bootstrap_retry", providerSessionEstablished: false, providerEventsExist: false, checkpointExists: true } });
    expect(await f.keeps(retry)).toBe(false);
    expect((await f.rebuilt({ stamped: true })).selected?.id).toBe(retry);
  }, 60_000);
});

describe("the findings of the last reads, each with its own case", () => {
  it.each(["native_session_interrupted", "native_session_retry_exhausted", "native_runner_process_exited"])(
    "a provider exit under the outer code %s is not kept, whatever stop receipt follows: the rule declines and the stamped builder refuses", async errorCode => {
      const f = world(); await f.setup();
      const owner = await f.ownRun(0, { status: "failed", errorCode, completed: true, lease: "stopped", events: [{ eventType: "harness.diagnostic", payload: { code: "provider_process_exited" } }] });
      await f.pointer(owner);
      expect(await f.keeps(owner)).toBe(false);
      expect((await f.rebuilt({ stamped: true })).reused).toBe(false);
    }, 60_000);

  it.each(["native_controller_recovery_missing_evidence:snapshot_digest_or_checkpoint_binding", "native_controller_recovery_unsupported:metadata_format",
    "native_controller_recovery_dependency_unavailable:checkpoint_authority_unreadable", "native_controller_recovery_wait_authority_changed",
    "runner_state_identity_mismatch: prior_owner_terminal_state_indeterminate", "runner_state_identity_mismatch: authority_indeterminate",
    "native_harness_storage_hash_mismatch", "native_harness_storage_size_mismatch", "native_runner_checkpoint_missing", "native_runner_checkpoint_retired"])(
    "a follow-up that failed because the controller restore failed (%s) does not look like no work: the continuation after it starts new", async error => {
      const f = world(); await f.setup();
      const owner = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true });
      await f.pointer(owner);
      const restoreFailed = await f.unstarted(5, owner, { errorCode: "adapter_failed", stamp: true, error });
      expect(await f.keeps(restoreFailed)).toBe(false);
    }, 60_000);

  // The executor's fence refused the run before any launch (it appends this event, whatever text the failure later carries): the owner it could not prove finished is unusable.
  it("a follow-up the fence refused before launch (the recorded refusal event) does not look like no work: the continuation after it starts new", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    await f.pointer(owner);
    const refused = await f.unstarted(5, owner, { errorCode: "adapter_failed", stamp: true, error: "the run failed before it started" });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: refused, eventType: "native.prior_owner_fence_refused", seq: 30, payload: { reason: "prior_owner_terminal_state_indeterminate" } });
    expect(await f.keeps(refused)).toBe(false);
  }, 60_000);

  // Provider-ended evidence is read by its TYPED code, never by the serialized text: a provider's message that merely names another code is not that code.
  it("a session.failed with the provider's own code is not kept even when its message names the transport code; a diagnostic that only mentions a provider exit is not a veto", async () => {
    const f = await (async () => { const w = world(); await w.setup(); return w; })();
    const ended = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true,
      events: [{ eventType: "session.failed", payload: { error: { code: "provider_exited", message: "the stream failed earlier: notification_transport_failed" } } }] });
    await f.pointer(ended);
    expect(await f.keeps(ended)).toBe(false);
    expect((await f.rebuilt({ stamped: true })).reused).toBe(false);
    const g = world(); await g.setup();
    const mention = await g.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true,
      events: [{ eventType: "harness.diagnostic", payload: { code: "notification_transport_failed", message: "no provider_exited was seen here" } }] });
    await g.pointer(mention);
    expect(await g.keeps(mention)).toBe(true);
  }, 60_000);

  it("a follow-up that failed before any provider work and carries NO stamp starts a new session at once, as before the keep rule", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    await f.pointer(owner);
    const plain = await f.unstarted(5, owner, { errorCode: "adapter_failed" });
    expect(await f.keeps(plain)).toBe(false);
    const stamped = await f.unstarted(6, owner, { errorCode: "adapter_failed", stamp: true });
    expect(await f.keeps(stamped)).toBe(true);
  }, 60_000);

  it("another person's move-forward does not keep the session the held run was responsible to another person for", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0, { status: "failed", errorCode: "native_session_interrupted", completed: true });
    await f.pointer(owner);
    expect(await f.keeps(owner, undefined, "person-b")).toBe(false);
    expect(await f.keeps(owner, undefined, "person-a")).toBe(true);
    expect(await f.keeps(owner)).toBe(true);
  }, 60_000);

  // Ordinary and chat selection is the release base's by construction: only a stamped run gets the extended search and the shared refusal list.
  it("ordinary selection behind 33 unstarted follow-ups returns the newest follower as before; the stamped search reaches the owner", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    let newest = owner;
    for (let index = 0; index < 33; index++) newest = await f.unstarted(2 + index, owner);
    expect((await f.rebuilt({ stamped: false })).selected?.id).toBe(newest);
    const stamped = await f.rebuilt({ stamped: true });
    expect(stamped.selected?.id).toBe(owner);
    expect(stamped.reused).toBe(true);
  }, 120_000);

  it("ordinary selection still skips an unstarted admission-refused follower to its owner, as before; the stamped search stops at it", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    const refused = await f.unstarted(5, owner, { errorCode: "runner_task_admission_rejected" });
    const ordinary = await f.rebuilt({ stamped: false });
    expect(ordinary.selected?.id).toBe(owner);
    expect(ordinary.reused).toBe(true);
    expect((await f.rebuilt({ stamped: true })).selected?.id).toBe(refused);
  }, 60_000);

  // A refusal with no checkpoint behind inherited followers ends the stamped search (a new session), it does not fall back to the newest follower's copy.
  it("a checkpoint-less refusal behind two inherited followers stops the stamped search", async () => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", driverKind: "pi_rpc",
      status: "failed", errorCode: "native_checkpoint_resume_refused", nativeSessionId: f.sessionId, createdAt: f.at(3), startedAt: f.at(3), finishedAt: f.at(3), runnerProfileJson: {}, contextSnapshot: { issueId: f.issueId } });
    await f.unstarted(5, owner);
    await f.unstarted(6, owner);
    const next = await f.rebuilt({ stamped: true });
    expect(next.selected).toBeNull();
    expect(next.reused).toBe(false);
  }, 60_000);
});

describe("the selector reaches the saved owner, and never crosses a run that ended the session", () => {
  it.each([31, 32, 140])("selects the saved owner behind %i unstarted follow-ups and the builder reuses it", async count => {
    const f = world(); await f.setup();
    const owner = await f.ownRun(0);
    await f.pointer(owner);
    let newest = owner;
    for (let index = 0; index < count; index++) newest = await f.unstarted(2 + index, owner, { stamp: true });
    const next = await f.rebuilt({ stamped: true });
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
    const next = await f.rebuilt({ stamped: true });
    expect(next.selected?.id).toBe(barrier);
    expect(next.reused).toBe(false);
    expect(await f.keeps(barrier)).toBe(false);
  }, 180_000);

  // A provider-terminal run is a barrier however many unstarted follow-ups follow it: ordinary selection stops at it (fresh); only a run that carries the keep stamp is
  // shown the lost-box evidence, and then the builder resumes it. (Follow-ups can inherit its checkpoint only through that builder, so these carry the evidence.)
  it("stops at a provider-terminal run behind 40 unstarted follow-ups: a stamped run resumes it only with the lost-box evidence, an ordinary one is selected as before", async () => {
    const f = world(); await f.setup();
    const terminal = await f.ownRun(1, { status: "failed", errorCode: "native_provider_terminal_failed", completed: false, finalization: "terminal_failure", failureDetail: TRANSPORT_LOSS, lease: "stopped", events: [FACADE_EVENT] });
    await f.pointer(terminal);
    let newest = terminal;
    for (let index = 0; index < 40; index++) newest = await f.unstarted(3 + index, terminal, { stamp: true });
    const stamped = await f.rebuilt({ stamped: true });
    expect(stamped.selected?.id).toBe(terminal);
    expect(stamped.reused).toBe(true);
    // An ordinary run is selected exactly as before this change: the search is the release base's own (32 skips), here it ends at the newest follower.
    expect((await f.rebuilt({ stamped: false })).selected?.id).toBe(newest);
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
      status: "running", createdAt: f.at(10_000), contextSnapshot: { keptSessionContinuation: true }, runnerProfileJson: {} });
    const recovered = await resolveNativeControllerRecovery(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, currentRunId: f.currentRunId, normalizedSessionId: f.sessionId });
    expect(recovered.kind).toBe("recoverable");
    if (recovered.kind === "recoverable") expect(recovered.checkpoint.runId).toBe(owner);
  }, 180_000);
});
