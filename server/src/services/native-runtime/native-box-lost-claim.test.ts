import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { NativeProviderTerminalFailure } from "../../vendor/paperclip-runner/index.js";
import * as controllerProcess from "../controller-process-identity.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { createRemoteRunnerProcessLauncher, nativeSessionFailureDisposition, nativeSessionFailureSourceCode } from "./native-session-executor.js";

// A box lost mid-turn, without a Stop. Scope: the claim of a coordinator built from the disposition, not a live
// recovery or the scheduler. Runner supervision found the box deleted (the provider's inspection of the
// lease's box answered "destroyed"), and the live turn's notification stream failed closed with that cause. The run's
// coordinator is written from the classifier's code and its disposition, and the same-run resume is claimed from the
// database. Before the fix that terminal was permanent: no claim, and the task sat until a person acted.
// The typed loss runner supervision raises (RunnerSandboxLostError), word for word.
const BOX_DESTROYED = "runner_sandbox_lost: the box running this conversation was deleted (provider inspection of its lease).";
const supervisionFailure = (cause: string) => new NativeProviderTerminalFailure("notification_transport_failed", false,
  `Notification transport failed closed: runner_process_termination_unconfirmed: runnerd process supervision failed: ${cause}`);

describe("a box lost mid-turn without a Stop, in the database", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-box-lost-claim-");
    db = createDb(temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => temporary?.cleanup());
  afterEach(async () => { await db.delete(nativeRunFinalizations); });
  beforeEach(async () => {
    companyId = randomUUID();
    agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Box lost", issuePrefix: `BL${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Resume agent", adapterType: "codex_local", status: "running" });
  });

  /** The failed run, and its coordinator as the executor projects it from the disposition (its phase, code and due
   * time; the executor's ambiguous-state override and the scheduler are not exercised here). */
  const failedAt = new Date("2026-12-16T03:00:00Z");
  async function failedRun(failure: Error) {
    const code = nativeSessionFailureSourceCode(failure);
    const disposition = nativeSessionFailureDisposition(1, failedAt, code);
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Box lost mid-turn", status: "in_progress",
      assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, nativeIssueId: issueId, status: "failed", runtimeMode: "native",
      runtimeModeResolvedAt: new Date(), contextSnapshot: { issueId }, startedAt: new Date(), finishedAt: new Date(),
      errorCode: code, error: failure.message,
      runnerProfileJson: {
        mode: "native",
        nativeExecutionInput: { schema: "paperclip.native-execution-input.v1", binding: { runId } },
        sessionCheckpoint: { backendKind: "codex_app_server", sessionId: "persisted-session", identity: { runId },
          providerSessionId: "provider-session", activeTurnId: "active-turn" },
      },
    });
    const current = await controllerProcess.currentControllerProcess();
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, attempt: 1, controllerHostHash: current.hostHash,
      phase: disposition.phase, failureCode: disposition.failureCode, nextAttemptAt: disposition.nextAttemptAt,
      failureDetail: { originalFailureCode: code }, recoveryState: "resuming_session",
    } as typeof nativeRunFinalizations.$inferInsert);
    return { runId, code, phase: disposition.phase, dueAt: disposition.nextAttemptAt };
  }

  it("claims the same-run resume of a run whose box the provider reported destroyed", async () => {
    const { runId, code, phase, dueAt } = await failedRun(supervisionFailure(BOX_DESTROYED));
    expect({ code, phase }).toEqual({ code: "runner_sandbox_lost", phase: "retryable_failure" });
    expect(dueAt?.getTime()).toBe(failedAt.getTime() + 30_000);
    // Not before its retry delay, then once it is due.
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId], now: failedAt })).toEqual([]);
    const claims = await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId],
      now: new Date(dueAt!.getTime() + 1_000) });
    expect(claims).toEqual([{ runId, leaseOwner: expect.stringContaining("default:resume:"), attempt: 1 }]);
    expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0])
      .toMatchObject({ phase: "observed" });
  });

  it("keeps a supervision failure that is not a proven box loss permanent: no claim", async () => {
    // Boat answers a missing command with the same 404: not proof the box is gone.
    const { runId, code, phase } = await failedRun(supervisionFailure("Boat API call failed (404)"));
    expect({ code, phase }).toEqual({ code: "native_provider_terminal_failed", phase: "terminal_failure" });
    expect(await claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId],
      now: new Date(failedAt.getTime() + 3_600_000) })).toEqual([]);
  });

  // End to end from the provider's answer: the runtime's inspection of the lease's box (a registered driver answers),
  // runner supervision of a disconnected runner whose probe failed (Boat's 404), the notification terminal, the
  // classifier and disposition, and the database claim. Only an answer about THIS lease's box may prove its loss.
  async function supervisedLoss(lease: { providerLeaseId: string | null },
    observation: { providerLeaseId?: string; state: string } | undefined) {
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox",
      inspectLeaseResource: async () => observation } as never] });
    let nonce = "";
    const ok = { exitCode: 0, signal: null, timedOut: false, stdout: "", stderr: "" };
    const execute = vi.fn(async (request: { args?: string[] }) => {
      const label = request.args?.[2];
      if (label === "paperclip-runner-launch") { nonce = request.args![4]!; return ok; }
      if (label === "paperclip-runner-process-identity") return { ...ok, stdout: `${nonce}\n4321\n2026-09-06T00:00:00.000Z\nrunner-remote\n` };
      throw new Error("Boat API call failed (404)");
    });
    const environment = { id: randomUUID(), driver: "sandbox" } as never;
    // Supervision's probe budget runs on timers; only the launcher runs under fake time, never the database.
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "setInterval", "clearInterval", "Date"] });
    const handle = createRemoteRunnerProcessLauncher({
      target: { kind: "remote", transport: "sandbox", environmentId: "environment", leaseId: "lease", remoteCwd: "/workspace",
        inspectRunnerSandbox: () => runtime.inspectRunnerSandbox({ environment,
          lease: { id: randomUUID(), metadata: {}, providerLeaseId: lease.providerLeaseId } as never }) } as never,
      runner: { execute } as never, remoteBinary: "/runtime/runnerd", processIdentityPath: "/runtime/identity",
      stateDirectory: "/runtime", diagnosticsDirectory: "/runtime/diagnostics", runnerInstanceId: "runner-remote",
    })({ command: "/controller/runnerd", args: [], cwd: "/controller", environment: {}, isRunnerConnected: () => false });
    const settled = handle.completion.then(() => null, (error: Error) => error);
    let supervision: Error | null;
    try {
      await vi.advanceTimersByTimeAsync(60_000);
      supervision = await settled;
    } finally {
      vi.useRealTimers();
    }
    const { runId } = await failedRun(supervisionFailure(supervision!.message));
    return claimNativeSessionResumptions({ db, runnerInstanceId: "default", runIds: [runId],
      now: new Date(failedAt.getTime() + 3_600_000) });
  }

  it("resumes only when the provider reports THIS lease's box destroyed", async () => {
    expect(await supervisedLoss({ providerLeaseId: "bx_A" }, { providerLeaseId: "bx_A", state: "destroyed" })).toHaveLength(1);
    // A report about another box, an answer naming no box, or a lease that names none, proves nothing about this one.
    expect(await supervisedLoss({ providerLeaseId: "bx_A" }, { providerLeaseId: "bx_B", state: "destroyed" })).toEqual([]);
    expect(await supervisedLoss({ providerLeaseId: "bx_A" }, { state: "destroyed" })).toEqual([]);
    expect(await supervisedLoss({ providerLeaseId: null }, { providerLeaseId: "bx_A", state: "destroyed" })).toEqual([]);
  });
});
