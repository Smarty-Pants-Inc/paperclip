import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, environmentLeases, environments, heartbeatRuns, nativeRunFinalizations, piCustodyDebts } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { heartbeatService, type HeartbeatEnvironmentRuntime } from "../services/heartbeat.js";
import { HEARTBEAT_RUN_TERMINAL_STATUSES } from "../services/heartbeat/run-terminal-statuses.js";
import { hasStopOnlyCleanup } from "../services/sandbox-stop-and-retain.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { completingBackend } from "./helpers/completing-native-backend.js";
import { createNativeSessionBackend, NativeProviderTerminalFailure, NativeSessionCloseUnrecoverableError } from "../vendor/paperclip-runner/index.js";
import { executePaperclipNativeSession, scopedRunnerdStateRoot } from "../services/native-runtime/native-session-executor.js";
import { piCustodyBlocksCleanupSql } from "../services/pi-custody-debts.js";

type Transport = ReturnType<NonNullable<NonNullable<Parameters<typeof createNativeSessionBackend>[1]>["codexTransportFactory"]>>;
const { FakeCodexTransport } = await import(new URL("../../../packages/paperclip-runner/src/drivers/codex/codex-app-server-driver.test-support.ts", import.meta.url).href) as {
  FakeCodexTransport: new () => Transport & { queue: { fail(error: Error): void; closed: boolean }; calls: { method: string }[] };
};

// Drive the real notification pump, failProtocol, Harness close, Runner quarantine, terminal transaction and cleanup
// sweep. Do not replace cancel or close: a protocol failure is already terminal before the server sees it.
describeEmbeddedPostgres("Pi supervision lost before a result", () => {
  const environment = nativeRestartFixture();
  it.each(["unconfirmed", "Boat monitor lost", "runner exit", "warm successor", "rebound box", "stop refused", "answered then close failed"])("contains only the permanent owner after quarantine: %s", async cause => {
    const warm = cause === "warm successor" || cause === "rebound box";
    const { db, runId, issueId, native, preparedProfile } = await environment.seedRun(`pi-stop-${randomUUID()}`);
    const { companyId, agentId, runtimeRoot } = environment.current;
    const leaseId = randomUUID(), providerLeaseId = `bx_${leaseId.slice(0, 8)}`, environmentId = randomUUID();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: randomUUID() },
      provider: { kind: "pi_rpc", model: "test/model" }, task: { identifier: "SUPERVISION", title: "Continue", description: null,
        prompt: "Continue this task.", workMode: "standard" }, workspace: { cwd: runtimeRoot, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: warm ? { mode: "warm", idleTimeoutMs: 60_000 } : { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${leaseId}`, driver: "sandbox", config: { provider: "boat" } });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId,
      provider: "boat", providerLeaseId, status: "active", leasePolicy: "reuse_by_environment",
      metadata: { agentId, pluginId: randomUUID(), sandboxProviderPlugin: true } });
    await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { ...preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, runId));
    if (warm) {
      const priorId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: priorId, companyId, agentId, issueId, status: "succeeded", runtimeMode: "native",
        driverKind: "pi_rpc", nativeIssueId: issueId, nativeSessionId: native.normalizedSessionId, finishedAt: new Date() });
      await db.insert(environmentLeases).values({ companyId, issueId, environmentId, heartbeatRunId: priorId, provider: "boat",
        providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment", releasedAt: new Date(), acquiredAt: new Date(Date.now() - 120_000) });
      // The second turn's authority uses the original workspace. Its current DB lease is a different identity.
      const identity = { ...execution.binding, runnerInstanceId: native.runnerInstanceId, normalizedSessionId: native.normalizedSessionId,
        environmentLeaseId: execution.binding.executionWorkspaceId, turnId: native.turnId, itemId: `item-${runId}` };
      const root = join(scopedRunnerdStateRoot(execution), "control-plane");
      await mkdir(root, { recursive: true, mode: 0o700 });
      await writeFile(join(root, "control-plane-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.control-plane-state.v1",
        identity, commands: [{ status: "completed" }], committedEvents: [] }));
      const runner = join(scopedRunnerdStateRoot(execution), "runner");
      await mkdir(runner, { recursive: true, mode: 0o700 });
      await writeFile(join(runner, "runner-state.json"), JSON.stringify({ schema: "paperclip.runner.durable.state.v1",
        ...identity, lifecycle: "suspended", nextSourceSeq: 2, ackedSourceSeq: 1, outbox: [] }));
    }
    if (cause === "answered then close failed") {
      // Separate success path: the existing completion fixture commits a real result before the close fails.
      const backend = completingBackend(db, { finishesTask: true })(execution), open = backend.openSession.bind(backend);
      let turns = 0, closes = 0;
      backend.openSession = async input => {
        const session = await open(input), start = session.startTurn.bind(session);
        session.startTurn = async request => { turns++; return start(request); };
        session.close = async () => { closes++; throw new NativeSessionCloseUnrecoverableError(); };
        return session;
      };
      const outcome = await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend,
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: runtimeRoot, environmentId, leaseId,
          providerKey: "boat", sandboxLeaseAcquisition: { outcome: "created", providerLeaseId } } as never });
      expect(outcome).toMatchObject({ exitCode: 0, resultJson: { nativeTerminal: { runTerminalState: "succeeded" } } });
      expect({ turns, closes }).toEqual({ turns: 1, closes: 1 });
      const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      expect(owner?.resultId).toBeTruthy();
      expect(owner?.phase).not.toBe("retryable_failure");
      return;
    }
    const transport = new FakeCodexTransport(), request = transport.request.bind(transport);
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId,
      workingDirectoryAuthority: "remote_runner", environment: { PAPERCLIP_WORKSPACE_CWD: runtimeRoot }, codexTransportFactory: () => transport });
    const stop = async () => (await db.select({ status: environmentLeases.status, blocked: piCustodyBlocksCleanupSql() })
      .from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0];
    transport.request = async (method, params) => {
      const result = await request(method, params);
      if (method === "thread/start" || method === "thread/resume") return { ...result, cwd: runtimeRoot,
        thread: { ...result.thread as object, cwd: runtimeRoot } };
      if (method === "turn/start") {
        if (cause === "rebound box") await db.update(environmentLeases).set({ providerLeaseId: "bx_other" }).where(eq(environmentLeases.id, leaseId));
        const code = cause === "runner exit" ? "native_runner_process_exited" : "runner_process_termination_unconfirmed";
        const detail = cause === "Boat monitor lost"
          ? "runnerd process supervision failed: Boat command result_unconfirmed, evidence=unknown (possibly ran)."
          : "supervisor lost";
        setImmediate(() => transport.queue.fail(new Error(`${code}: ${detail}`)));
      }
      return result;
    };
    const failure = await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend, useRunnerd: warm,
      runnerExecutionTarget: { kind: "remote", transport: "sandbox", remoteCwd: runtimeRoot, environmentId, leaseId,
        providerKey: "boat", reusableLeaseConfigured: warm, sandboxLeaseAcquisition: { outcome: warm ? "resumed" : "created", providerLeaseId } } as never }).catch(error => error);
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [debt] = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.leaseId, leaseId));
    if (cause === "Boat monitor lost") {
      // The monitor lost its answer after the turn started. Neither a closed queue nor a stop intent proves exit.
      expect(transport.calls.some(call => call.method === "turn/start")).toBe(true);
      expect(transport.queue.closed).toBe(true);
      expect(coordinator?.failureDetail?.originalFailureCode).toBe("notification_transport_failed");
      expect(coordinator?.runnerRetirement?.stoppedAt).toBeUndefined();
      expect(coordinator?.runnerRetirement?.stopEvidence).toBeUndefined();
      const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
      expect(lease?.metadata?.remoteExecutionTermination).toBeUndefined();
      expect(debt).toMatchObject({ status: "open", evidence: { unquiesced_at_stop: true } });
      expect(hasStopOnlyCleanup(lease!)).toBe(true);
      const [run] = await db.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
        errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run).toBeDefined();
      expect.soft(HEARTBEAT_RUN_TERMINAL_STATUSES).not.toContain(run!.status);
      expect.soft(run!.finishedAt).toBeNull();
      expect.soft(run!.errorCode).not.toBe("native_provider_terminal_failed");
      expect.soft(coordinator?.phase).not.toBe("terminal_failure");
      expect.soft(coordinator?.failureCode).not.toBe("native_provider_terminal_failed");
      return;
    }
    if (!(failure instanceof NativeProviderTerminalFailure)) throw failure;
    if (cause === "unconfirmed" || cause === "warm successor" || cause === "stop refused") {
      expect(coordinator?.phase).toBe("terminal_failure");
      // This test supplies the transport backend, so it does not own a required Runner close receipt.
      expect(debt).toMatchObject({ status: "open", evidence: { unquiesced_at_stop: true, runnerClose: "unconfirmed" } });
      expect(transport.queue.closed).toBe(true);
      expect(transport.calls.some(call => call.method === "turn/interrupt")).toBe(false);
      expect(await stop()).toEqual({ status: "pending_cleanup", blocked: false });
      const terminal = async () => (await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId)))[0]?.result;
      const before = await terminal();
      const dispatched: string[] = [];
      await heartbeatService(db, { environmentRuntime: { retryPendingSandboxTeardown: async ({ lease }: { lease: typeof environmentLeases.$inferSelect }) => {
        if (lease.id !== leaseId || !hasStopOnlyCleanup(lease) || !transport.queue.closed) throw new Error("unsafe_teardown");
        dispatched.push(lease.id);
        if (cause === "stop refused") throw new Error("Boat refused the stop; files are retained and no termination is confirmed.");
        return { providerLeaseId, state: "stopped" };
      } } as unknown as HeartbeatEnvironmentRuntime }).sweepPendingCleanupLeases({ backoffMs: 300_000 });
      expect(dispatched).toEqual([leaseId]);
      expect(await terminal()).toEqual(before);
      if (cause === "stop refused") {
        const [held] = await db.select().from(piCustodyDebts).where(eq(piCustodyDebts.leaseId, leaseId));
        const [kept] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
        expect(held).toMatchObject({ status: "open", evidence: { reason: "custody_stop_failed" } });
        expect(held?.evidence.pin).toBeUndefined();
        expect(kept).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed" });
        expect(hasStopOnlyCleanup(kept!)).toBe(true);
        expect(kept?.metadata?.remoteExecutionTermination).toBeUndefined();
      }
    } else {
      expect(debt).toBeUndefined();
      expect(transport.queue.closed).toBe(true);
      expect((await stop())?.status).toBe("active");
    }
  }, 60_000);
});
