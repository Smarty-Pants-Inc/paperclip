// Fork: the end of a run builds its result from a read of the run and writes it later. A person's Stop that is stored in
// between, and was answered as done, must still be on the ended run; a press that missed and was taken back in between
// must stay away. Real HTTP Stop route with a signed-in person, a real PostgreSQL, the real control-plane port,
// finalizer, run lifecycle and run completion; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companyMemberships, completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import { recoveryPostgresSupport as support } from "../../__tests__/helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../native-runtime/completion-contracts.js";
import { finalizeNativeRun } from "../native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../native-runtime/paperclip-control-plane-port.js";
import { createHeartbeatRunCompletion, type HeartbeatRunCompletionDependencies } from "./run-completion.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunPreparation } from "./run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";

type EndStatus = "succeeded" | "failed";
const STOP_KEYS = ["personStop", "personStopHeld", "personStopPresses", "personStopAttempts", "personStopReadmitted",
  "startupCancellation", "retirementRetryStop"];

if (!support.supported) console.warn(`Skipping run end and person Stop tests: ${support.reason}`);

describe.skipIf(!support.supported)("the end of a run keeps the person's Stop that is stored on it (fork)", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  // One person owns every company here and signs in once: sign-in is rate limited.
  const userId = randomUUID();
  let cookie = "";
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    await server.db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    cookie = await server.humanSession(userId);
  }, 90_000);
  afterEach(() => { vi.unstubAllEnvs(); });
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  type RunRef = { companyId: string; runId: string };
  const thisRun = (run: RunRef) => and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.runId));
  const readRun = async (run: RunRef) => (await server.db.select().from(heartbeatRuns).where(thisRun(run)))[0]!;
  const blockedWriters = async () => (await server.db.execute<{ waiting: number }>(
    // Other test files use the same Postgres server at the same time, so only this file's own database counts.
    sql`select count(*)::int as waiting from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`))[0]!.waiting;
  const stopOn = (row: { resultJson: Record<string, unknown> | null }) =>
    Object.fromEntries(Object.entries(row.resultJson ?? {}).filter(([key]) => STOP_KEYS.includes(key)));
  /** The person presses Stop in the product. */
  const pressStop = async (runId: string) => {
    const response = await fetch(`${server.apiUrl}/api/heartbeat-runs/${runId}/cancel`, { method: "POST",
      headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" }, body: "{}" });
    await response.text();
    return response.status;
  };

  /** A running Pi run on a task, and its end as the run's executor makes it. */
  async function runningRun(run: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const { db } = server;
    const { companyId, issueId } = await server.fixture({ disableWakeOnDemand: true });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "test-model" }, runtimeConfig: { heartbeat: { enabled: false } } }).returning();
    const agentId = agent!.id, runId = randomUUID(), sessionId = randomUUID(), runnerInstanceId = randomUUID(), contractId = randomUUID();
    const contractSha256 = `contract-${contractId}`, turnId = `turn-${runId}`;
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA,
      policyVersion: "run-end-stop", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim.contractRevision, objective: "Finish the task",
        criteria: [{ id: "objective", requirement: "Finish the task" }] },
      canonicalSha256: contractSha256, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", triggerDetail: "system", status: "running",
      startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_assigned" },
      ...(run.runtimeMode === "legacy" ? {} : { runtimeMode: "native", driverKind: "pi_rpc", nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId,
        completionContractId: contractId, completionContractSha256: contractSha256,
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, resultJson: { firstTurnDispatchCommitted: true } }), ...run });
    await db.update(issues).set({ assigneeAgentId: agentId, executionRunId: runId, checkoutRunId: runId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId, sessionId, completionContractId: contractId,
      completionContractSha256: contractSha256, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: "run-end-stop-test" });
    let sourceSeq = 0;
    const turnEvent = async (eventType: "turn.started" | "turn.completed") => {
      sourceSeq += 1;
      expect((await port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: runnerInstanceId,
        sourceEventId: `${runnerInstanceId}:${runId}:${sourceSeq}`, sourceSeq, runId, normalizedSessionId: sessionId, turnId, eventType, priority: 0,
        emittedAt: new Date().toISOString(), payload: {} } as unknown as PrpEvent)).disposition).toBe("committed");
    };
    const terminal = (status: EndStatus) => ({ ...CONTROL_PLANE_CONFORMANCE_TERMINAL,
      ...(status === "failed" ? { turnTerminalState: "failed" as const, runTerminalState: "failed" as const } : {}) });
    /** The Runner's result is accepted; the run still runs. */
    const acceptResult = (status: EndStatus) =>
      port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: terminal(status), turnId, callerResultId: `${runId}:result` });
    const finalize = (projectRunStatus: boolean) => finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus });

    const state = createHeartbeatRunState(db), preparation = createHeartbeatRunPreparation(db);
    const outOfScope = async (): Promise<never> => { throw new Error("This run's end starts nothing else"); };
    // Follow-up runs the end asks for. A stopped run asks for none.
    const wakes: string[] = [];
    const enqueueWakeup = async (_agentId: string, options?: { reason?: string | null }) => { wakes.push(options?.reason ?? ""); return null; };
    const getCurrentUserRedactionOptions = async () => ({ enabled: false });
    const lifecycle = createHeartbeatLifecycle(db, { ...state, ...preparation, getCurrentUserRedactionOptions, budgetHooks: {},
      issuesSvc: { addComment: outOfScope, listReviewAttention: outOfScope }, recovery: { escalateStrandedAssignedIssue: outOfScope },
      companySkills: { completeTestRunForIssue: async () => null }, budgets: { getInvocationBlock: async () => null },
      treeControlSvc: { getActivePauseHoldGate: async () => null }, enqueueWakeup,
      getAgentInvokability: async () => ({ invokable: true }), emitTerminalAgentTaskRun: () => {} } as unknown as HeartbeatLifecycleDependencies);

    /** The run ends through the real completion. `gap` happens after it read the run and before it writes the result. */
    const end = async (status: EndStatus, native: boolean, gap: () => Promise<void>) => {
      const completion = createHeartbeatRunCompletion(db, { ...state, ...lifecycle, getCurrentUserRedactionOptions, budgetHooks: {},
        scheduleBoundedRetryForRun: outOfScope, scheduleInteractionContinuationInfrastructureRetryIfEligible: async () => null,
        timerClaimWasFirstHeartbeat: () => undefined, releaseIssueExecutionAndPromote: async () => undefined, finalizeAgentStatus: async () => undefined,
        enqueueWakeup, issuesSvc: { addComment: outOfScope },
        recovery: { reconcileLegacyContinuation: async () => undefined, reconcileResolvedDependencyWakeBackstop: async () => undefined },
        runLogStore: { finalize: outOfScope }, traceStore: { finalize: outOfScope },
        processRunCancellationSettlements: new Map(), failedProcessRunCancellations: new Map(),
      } as unknown as HeartbeatRunCompletionDependencies);
      let atWrite: Record<string, unknown> | undefined;
      await completion.completeRun({ run: await readRun({ companyId, runId }), agent: agent!, issueId: null, issueRef: null, signal: new AbortController().signal,
        output: { handle: null, outputProgressState: { pending: null }, stdoutExcerpt: "", stderrExcerpt: "",
          // The executor's last output flush: the completion waits for it between its read and its write.
          flushOutputProgress: async () => { await gap(); atWrite = stopOn(await readRun({ companyId, runId })); } },
        session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: null, configuredModel: null,
          sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType, effectiveAdapterConfig: {},
            agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null, environmentEnv: null, projectEnv: null,
            routineEnv: null, runtimeSkills: [] }) },
        readFailureReportSecrets: () => [],
        adapterResult: { signal: null, timedOut: false, resultJson: { endedBy: "completion" },
          ...(status === "failed" ? { exitCode: 1, errorMessage: "The provider failed.", errorCode: "adapter_failed" } : { exitCode: 0 }),
          ...(native ? { nativeFinalization: { result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: terminal(status) } } : {}) } as never,
        sessionCodec: getAdapterSessionCodec(agent!.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null },
        configFreshnessResultMetadata: {}, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false }, providerTraceCapture: false,
        onProviderTraceFinalized: () => {}, issueContext: null, onLog: async () => {} });
      const ended = await readRun({ companyId, runId });
      // The completion's own result is on the run: its write happened, after the gap.
      expect(ended).toMatchObject({ status, exitCode: status === "failed" ? 1 : 0, resultJson: { endedBy: "completion" } });
      return { atWrite: atWrite!, ended: stopOn(ended) };
    };
    return { db, companyId, runId, issueId, turnEvent, acceptResult, finalize, lifecycle, wakes, end };
  }

  const processes = (count: string) => vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", count === "several processes" ? "true" : "");
  const ends = ["one process", "several processes"].flatMap(count => (["succeeded", "failed"] as const).flatMap(status =>
    // The completion ends the run itself, or the finalizer has already written the end status and the completion adds its result.
    (["the end write", "the late write"] as const).map(write => [write, status, count] as const)));

  it.each(["between the read and", "before the read of"].flatMap(when => ends.map(end => [when, ...end] as const)))(
    "keeps a Stop stored %s %s (%s, %s)", async (when, write, status, count) => {
      processes(count);
      const run = await runningRun();
      await run.turnEvent("turn.started");
      await run.turnEvent("turn.completed");
      await run.acceptResult(status);
      const press = async () => { expect(await pressStop(run.runId)).toBe(200); };
      if (when === "before the read of") await press();
      const { atWrite, ended } = await run.end(status, true, async () => {
        if (when === "between the read and") await press();
        if (write === "the late write") await run.finalize(true);
      });
      expect(atWrite).toMatchObject({ personStop: { userId }, ...(count === "several processes" ? { personStopPresses: [{ target: "finalization" }] } : {}) });
      expect(ended).toEqual(atWrite);
      expect(run.wakes).toEqual([]);
    }, 60_000);

  // The Stop has the run's row and is not committed yet when the end writes: the end waits for it and keeps it.
  it.each(ends)("keeps a Stop that is being saved when %s arrives (%s, %s)", async (write, status, count) => {
    processes(count);
    const run = await runningRun();
    await run.acceptResult(status);
    const personStop = { requestedAt: new Date().toISOString(), userId };
    let saved: Promise<unknown> = Promise.resolve();
    const { atWrite, ended } = await run.end(status, true, async () => {
      if (write === "the late write") await run.finalize(true);
      await new Promise<void>((resolve, reject) => {
        saved = run.db.transaction(async tx => {
          await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ personStop })}::jsonb` }).where(thisRun(run));
          resolve();
          await expect.poll(blockedWriters, { timeout: 15_000 }).toBeGreaterThan(0);
        });
        saved.catch(reject);
      });
    });
    await saved;
    expect(atWrite).toEqual({});
    expect(ended).toEqual({ personStop });
  }, 60_000);

  it.each(ends)("does not bring back a missed Stop released before %s (%s, %s)", async (write, status, count) => {
    processes(count);
    const run = await runningRun();
    let answer: Promise<number>, release = () => {}, blocked: Promise<unknown> = Promise.resolve();
    await run.turnEvent("turn.started");
    if (count === "several processes") {
      // Pressed on the live turn; the turn ends on its own before any server sends the interrupt.
      answer = pressStop(run.runId);
      await expect.poll(async () => stopOn(await readRun(run)).personStopAttempts, { timeout: 15_000 }).toMatchObject([{ state: "pending" }]);
      await run.turnEvent("turn.completed");
    } else {
      // Pressed as the turn ended. The press takes its claim back once it gets the task's row, which another writer holds.
      await run.turnEvent("turn.completed");
      const go = new Promise<void>(resolve => { release = resolve; });
      const locked = new Promise<void>(resolve => {
        blocked = run.db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues)
            .where(and(eq(issues.companyId, run.companyId), eq(issues.id, run.issueId))).for("no key update");
          resolve();
          await go;
        });
      });
      await locked;
      answer = pressStop(run.runId);
      await expect.poll(blockedWriters, { timeout: 15_000 }).toBeGreaterThan(0);
    }
    await run.acceptResult(status);
    expect(stopOn(await readRun(run))).toMatchObject({ personStop: { userId } });
    const { atWrite, ended } = await run.end(status, true, async () => {
      release();
      await blocked;
      if (count === "one process") expect(await answer).toBe(200);
      // The finalizer settles a routed press whose turn ended on its own.
      if (write === "the late write") await run.finalize(true);
      else if (count === "several processes") await run.finalize(false);
      expect(await answer).toBe(200);
    });
    expect(atWrite).not.toHaveProperty("personStop");
    expect(ended).toEqual(atWrite);
  }, 60_000);

  const legacy = () => ({ runtimeMode: "legacy", executionStage: "preparing", runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } },
    usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } });

  // Pressed before the run's first turn, the Stop is held for that turn and answered 202. The run ends before the turn.
  it.each((["native failed", "legacy failed", "legacy succeeded"] as const).flatMap(mode =>
    ["one process", "several processes"].map(count => [mode, count] as const)))("keeps a Stop held for the first turn (%s, %s)", async (mode, count) => {
    processes(count);
    const run = await runningRun(mode === "native failed" ? {} : legacy());
    const { atWrite, ended } = await run.end(mode === "legacy succeeded" ? "succeeded" : "failed", false,
      async () => { expect(await pressStop(run.runId)).toBe(202); });
    expect(atWrite).toMatchObject({ personStop: { userId }, personStopHeld: { userId } });
    expect(ended).toEqual(atWrite);
  }, 60_000);

  // A conversation reset ends its run without a turn, with a result of its own.
  it.each(["native", "legacy"].flatMap(mode => ["one process", "several processes"].map(count => [mode, count] as const)))(
    "keeps a Stop on a run that ends without a turn (%s, %s)", async (mode, count) => {
      processes(count);
      const run = await runningRun(mode === "native" ? {} : legacy());
      expect(await pressStop(run.runId)).toBe(202);
      const stored = stopOn(await readRun(run));
      expect(stored).toMatchObject({ personStop: { userId }, personStopHeld: { userId } });
      await run.lifecycle.setRunStatus(run.runId, "succeeded", { finishedAt: new Date(), resultJson: { conversationReset: true } });
      const ended = await readRun(run);
      expect(ended).toMatchObject({ status: "succeeded", resultJson: { conversationReset: true } });
      expect(stopOn(ended)).toEqual(stored);
    }, 60_000);

  // A stored result is not always an object: an earlier end can leave a JSON null. The run must still be able to end.
  it.each(["null", "[]"].flatMap(stored => ["the end write", "the late write", "an end without a native runtime", "a cancelled end"]
    .flatMap(write => (write === "a cancelled end" ? ["cancelled"] : ["succeeded", "failed"]).map(status => [stored, write, status] as const))))(
    "ends a run whose stored result is %s (%s, %s)", async (stored, write, status) => {
      const run = await runningRun(write === "an end without a native runtime" ? legacy() : {});
      const store = () => run.db.update(heartbeatRuns).set({ resultJson: sql`${stored}::jsonb` }).where(thisRun(run));
      if (status === "cancelled") {
        await store();
        await run.lifecycle.setRunStatus(run.runId, "cancelled", { finishedAt: new Date(), resultJson: { endedBy: "cancellation" } });
        expect(await readRun(run)).toMatchObject({ status: "cancelled", resultJson: { endedBy: "cancellation" } });
        return;
      }
      const native = write !== "an end without a native runtime", end = status as EndStatus;
      if (native) await run.acceptResult(end);
      const { ended } = await run.end(end, native, async () => {
        if (write === "the late write") await run.finalize(true);
        await store();
      });
      expect(ended).toEqual({});
    }, 60_000);
});
