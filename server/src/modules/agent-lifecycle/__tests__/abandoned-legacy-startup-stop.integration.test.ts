// Fork-only: a legacy run cancelled after its claim, whose executor never unwound it, gets its
// never-dispatched proof once its owner is proven gone, so a later Pause settles.
import { randomUUID } from "node:crypto";
import { spawnSync } from "node:child_process";
import { eq, sql } from "drizzle-orm";
import { agents, applyPendingMigrations, closeRegisteredClients, companies, controllerInstances, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../../__tests__/helpers/external-test-database.js";
import { createAgentLifecycle, configureAgentLifecycle } from "../../../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../../../services/agent-lifecycle-driver.js";
import { agentExecutionStopBlocker } from "../../../services/agent-execution-stop.js";
import { currentProcessSpaceHash, observedProcessStartedAt } from "../../../services/controller-process-identity.js";
import { registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../../../services/controller-instance-lease.js";
import { legacyControllerBootId } from "../../../services/legacy-controller-lease.js";
import { settleUnstartedCancelledLegacyRun } from "../../../services/legacy-execution-recovery.js";

// A claim by a controller boot that is now gone, cancelled before its executor
// unwound it, so it is still "preparing" with its Stop "requested". The Stop is
// requested, then recorded as a cancellation, then marked as a startup
// cancellation, then the run finishes; the claim's 60 s lease lapsed long ago.
// Proof is written only when the shared prover proves its controller gone (its
// recorded process here has exited, or its instance row is stopped or fenced) or
// the claim is this boot's own with nothing running it here. An owner the prover
// cannot judge, such as one in another PID space whose instance lease merely
// lapsed (a killed container), stays held.
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_AGENT_LIFECYCLE_TEST_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a legacy run left at startup by a gone executor", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (external) { await applyPendingMigrations(external); db = createDb(external); }
    else { database = await startEmbeddedPostgresTestDatabase("paperclip-abandoned-legacy-startup-"); db = createDb(database.connectionString); }
    // As the server does at startup: the prover reads other boots' instance rows.
    registerControllerInstanceDb(db);
  }, 90_000);
  afterAll(async () => {
    resetControllerInstanceLeaseForTests();
    if (external) await closeRegisteredClients(external); else await database?.cleanup();
  });

  const userId = randomUUID();
  type Owner = "instance lapsed" | "instance fenced" | "instance stopped" | "process exited" | "this boot" | "instance live"
    | "instance lapsed, process alive" | "instance lapsed, process start unreadable" | "instance lapsed, process start inconsistent"
    | "instance lapsed, no process";
  async function fixture(stop: "person" | "agent pause" = "person", owner: Owner = "process exited", adapterType = "paperclip_runner") {
    const id = randomUUID();
    const [company] = await db.insert(companies).values({ name: "Abandoned startup", issuePrefix: `A${id.slice(0, 7)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "TEST agent",
      adapterType, status: "idle", lifecycleState: "ready" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Chat", status: "blocked",
      assigneeAgentId: agent.id }).returning();
    const started = new Date(Date.now() - 31 * 60_000);
    const at = (ms: number) => new Date(started.getTime() + ms).toISOString();
    const bootId = owner === "this boot" ? legacyControllerBootId : randomUUID();
    if (owner !== "process exited" && owner !== "this boot") await db.insert(controllerInstances).values({ bootId,
      processSpace: "another-host", pid: 4242, leaseExpiresAt: new Date(Date.now() + (owner === "instance live" ? 90_000 : -20 * 60_000)),
      ...(owner === "instance fenced" ? { fencedAt: new Date(), fencedByEpoch: 1 } : {}),
      ...(owner === "instance stopped" ? { stoppedAt: new Date() } : {}) });
    // This live process, under another boot unless it is this one.
    const live = { bootId, pid: process.pid, hostHash: currentProcessSpaceHash() };
    const liveStartedAt = new Date((await observedProcessStartedAt(process.pid))!).toISOString();
    const controllerProcess = owner === "process exited"
      // A PID of this process space that has exited: the shared prover proves its owner gone.
      ? { bootId, pid: spawnSync(process.execPath, ["-e", ""]).pid, hostHash: currentProcessSpaceHash(), processStartedAt: started.toISOString() }
      : owner === "this boot" || owner === "instance lapsed, process alive" ? { ...live, processStartedAt: liveStartedAt }
        // A live PID here whose recorded start is missing, or later than its real start: the prover cannot judge it.
        : owner === "instance lapsed, process start unreadable" ? live
          : owner === "instance lapsed, process start inconsistent"
            ? { ...live, processStartedAt: new Date(Date.now() + 60 * 60_000).toISOString() }
            : owner === "instance lapsed, no process" ? null
              // Another PID space: only the owner's instance row answers for it.
              : { bootId, pid: 4242, hostHash: "another-host", processStartedAt: started.toISOString() };
    const cancellation = stop === "person"
      ? { reason: "Cancelled by a user", source: "operator", expected: true, initiator: { type: "user", id: userId }, recordedAt: at(200) }
      : { reason: "Cancelled due to agent pause", source: "control_plane", expected: true, initiator: { type: "system" }, recordedAt: at(200) };
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id,
      status: "cancelled", invocationSource: "on_demand", errorCode: "cancelled", error: cancellation.reason,
      runtimeMode: "legacy", executionStage: "preparing",
      startedAt: started, finishedAt: new Date(started.getTime() + 400),
      controllerBootId: bootId, controllerProcess, controllerLeaseExpiresAt: new Date(started.getTime() + 60_000),
      runnerProfileJson: { adapterDispatch: { adapterType } },
      contextSnapshot: { issueId: issue.id, taskKey: issue.id },
      resultJson: {
        stopReason: "cancelled", cancellation, timeoutFired: false, timeoutSource: "default",
        timeoutConfigured: false, effectiveTimeoutSec: 0,
        startupCancellation: { errorCode: "cancelled", requestedAt: at(300), beforeNativeSelection: true },
        ...(stop === "person" ? { cancelledByUserId: userId, cancelledByActorType: "user",
          executionCancellation: { state: "requested", requestedAt: at(100) } } : {}),
      },
    }).returning();
    await db.insert(heartbeatRunEvents).values({ companyId: company.id, agentId: agent.id, runId: run.id,
      seq: 1, eventType: "lifecycle", stream: "system", level: "info", message: "run cancelled" });
    const work = configureAgentLifecycle(db, {
      requiredPluginIds: async () => [], runPlugin: async () => "complete",
      runHost: createLifecycleDriver(db, {} as never).runHost,
    });
    return { agent, issue, run, work };
  }

  async function processUntil(work: ReturnType<typeof configureAgentLifecycle>, agentId: string, state: string) {
    for (let attempt = 0; attempt < 40; attempt++) {
      await work.process(agentId);
      const [current] = await db.select().from(agents).where(eq(agents.id, agentId));
      if (current?.lifecycleState === state) return current;
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    return (await db.select().from(agents).where(eq(agents.id, agentId)))[0];
  }

  async function expectSettled(agentId: string, runId: string, stop: "person" | "agent pause") {
    const [current] = await db.select().from(agents).where(eq(agents.id, agentId));
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect({ lifecycleState: current?.lifecycleState, blocker: await agentExecutionStopBlocker(db, [agentId]),
      executionStage: stopped?.executionStage, controllerLeaseExpiresAt: stopped?.controllerLeaseExpiresAt,
      startupPreparationSettledAt: typeof stopped?.resultJson?.startupPreparationSettledAt,
      executionCancellation: (stopped?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state,
    }).toEqual({ lifecycleState: "paused", blocker: null, executionStage: "settled", controllerLeaseExpiresAt: null,
      startupPreparationSettledAt: "string", executionCancellation: stop === "person" ? "acknowledged" : undefined });
  }

  it.each([["person", "process exited"], ["agent pause", "process exited"], ["person", "instance fenced"],
    ["agent pause", "instance stopped"], ["person", "this boot"]] as const)(
    "settles a later Pause after a %s stop whose owner is proven gone or this boot (%s), and Resume brings the agent back", async (stop, owner) => {
    const { agent, run, work } = await fixture(stop, owner);
    try {
      expect(await agentExecutionStopBlocker(db, [agent.id])).toBe("legacy_stop_unproven");
      await createAgentLifecycle(db).pauseAgent(agent.id);
      await processUntil(work, agent.id, "paused");
      await expectSettled(agent.id, run.id, stop);
      await createAgentLifecycle(db).resumeAgent(agent.id);
      expect((await processUntil(work, agent.id, "ready"))?.lifecycleState).toBe("ready");
    } finally { await work.stop(); }
  }, 60_000);

  // A killed container's owner cannot be judged from here, so its run stays held
  // with the typed blocker. Once the dead controller's instance row is fenced (the
  // row the fence writes), the prover proves it gone and the next pass settles.
  it("holds a run whose owner cannot be judged until its controller instance is fenced, then settles", async () => {
    const { agent, run, work } = await fixture("person", "instance lapsed");
    try {
      await createAgentLifecycle(db).pauseAgent(agent.id);
      await work.process(agent.id);
      await work.process(agent.id);
      const [held] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      expect({ lifecycleState: (await db.select().from(agents).where(eq(agents.id, agent.id)))[0]?.lifecycleState,
        blocker: await agentExecutionStopBlocker(db, [agent.id]), executionStage: held?.executionStage,
        executionCancellation: (held?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state })
        .toEqual({ lifecycleState: "pausing", blocker: "legacy_stop_unproven", executionStage: "preparing",
          executionCancellation: "requested" });
      await db.update(controllerInstances).set({ fencedAt: new Date(), fencedByEpoch: 1 })
        .where(eq(controllerInstances.bootId, run.controllerBootId!));
      await processUntil(work, agent.id, "paused");
      await expectSettled(agent.id, run.id, "person");
    } finally { await work.stop(); }
  }, 60_000);

  // The stage write is the last statement of the transaction that acknowledged
  // the person's Stop. Here the database skips it (a trigger stands in for a
  // concurrent change), so the call throws and nothing of the proof remains.
  it("rolls the Stop acknowledgement back when the final stage write updates no row", async () => {
    const { run, work } = await fixture("person", "process exited");
    const name = `skip_settle_${run.id.replaceAll("-", "")}`;
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if new.id = '${run.id}' and new.execution_stage = 'settled' then return null; end if; return new; end $$;
      create trigger ${name} before update on heartbeat_runs for each row execute function ${name}();`));
    try {
      await expect(settleUnstartedCancelledLegacyRun(db, run, "lease_expired")).rejects.toThrow(/lost its stop-proof eligibility/);
      const [kept] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      expect({ executionStage: kept?.executionStage, executionRecovery: kept?.resultJson?.executionRecovery,
        executionCancellation: (kept?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state,
        startupPreparationSettledAt: kept?.resultJson?.startupPreparationSettledAt })
        .toEqual({ executionStage: "preparing", executionRecovery: undefined, executionCancellation: "requested",
          startupPreparationSettledAt: undefined });
    } finally {
      await db.execute(sql.raw(`drop trigger ${name} on heartbeat_runs; drop function ${name}();`));
      await work.stop();
    }
  }, 60_000);

  // A conversation adapter's stop check accepts this cancelled, still-preparing
  // run of a gone boot; writing 'settled' would take that proof away.
  it("keeps a conversation adapter's run as it is, and its later Pause still settles", async () => {
    const { agent, run, work } = await fixture("agent pause", "process exited", "codex_local");
    try {
      await createAgentLifecycle(db).pauseAgent(agent.id);
      const paused = await processUntil(work, agent.id, "paused");
      const [kept] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      expect({ lifecycleState: paused?.lifecycleState, executionStage: kept?.executionStage,
        controllerLeaseExpiresAt: kept?.controllerLeaseExpiresAt })
        .toEqual({ lifecycleState: "paused", executionStage: "preparing", controllerLeaseExpiresAt: run.controllerLeaseExpiresAt });
    } finally { await work.stop(); }
  }, 60_000);

  // Never-OK guards: any evidence that work may have started, or that its
  // preparer may still be unwinding, keeps the proof unwritten.
  it.each([
    ["a controller lease still held", () => ({ run: { controllerLeaseExpiresAt: new Date(Date.now() + 60_000) } })],
    // A live controller can still be preparing (say, a long checkout) after the claim's lease lapsed.
    ["an owner controller still live", () => ({ owner: "instance live" })],
    // A stalled controller can outlive every deadline and still publish its checkout:
    // a live recorded process wins over a lapsed instance lease, however old the run.
    ["an owner whose instance lease lapsed but whose process is alive", () => ({ owner: "instance lapsed, process alive" })],
    // An owner the prover cannot judge may be a live preparer: an idle controller's
    // instance lease lapses by design, and its clone or checkout has no abort. No
    // age of the run stands in for proof.
    ["an owner in another PID space whose instance lease lapsed", () => ({ owner: "instance lapsed" })],
    ["an owner with no recorded process whose instance lease lapsed", () => ({ owner: "instance lapsed, no process" })],
    ["a live owner process whose recorded start is missing", () => ({ owner: "instance lapsed, process start unreadable" })],
    ["a live owner process whose recorded start is later than its real one", () => ({ owner: "instance lapsed, process start inconsistent" })],
    ["a recorded process", () => ({ run: { processPid: process.pid } })],
    ["a recorded process group", () => ({ run: { processGroupId: process.pid } })],
    ["a recorded process start", () => ({ run: { processStartedAt: new Date() } })],
    ["a provider session", () => ({ run: { sessionIdAfter: "provider-session" } })],
    ["a native session", () => ({ run: { nativeSessionId: randomUUID() } })],
    ["a native issue", (issueId: string) => ({ run: { nativeIssueId: issueId } })],
    // The schema binds a coordinator to the run's native issue.
    ["a native coordinator", (issueId: string) => ({ run: { nativeIssueId: issueId }, coordinator: true })],
    ["an active environment lease", () => ({ lease: true })],
    ["an execution-started event", () => ({ event: "adapter.invoke" })],
    ["a dispatch handoff", () => ({ run: { usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } } })],
    ["a dispatching stage", () => ({ run: { executionStage: "dispatching" } })],
    ["native execution input", () => ({ run: { runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" }, nativeExecutionInput: {} } } })],
    ["provider work recorded", () => ({ result: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } })],
    ["an unexpected cancellation", () => ({ result: { cancellation: { reason: "Provider stopped", source: "provider", expected: false,
      initiator: { type: "provider" }, recordedAt: new Date().toISOString() } } })],
  ] as const)("writes no proof with %s", async (_name, evidence) => {
    const owner = (evidence("") as { owner?: Owner }).owner;
    const { agent, issue, run, work } = await fixture("person", owner);
    const patch = evidence(issue.id) as { run?: Record<string, unknown>; result?: Record<string, unknown>;
      coordinator?: boolean; lease?: boolean; event?: string };
    try {
      if (patch.run) await db.update(heartbeatRuns).set(patch.run).where(eq(heartbeatRuns.id, run.id));
      if (patch.result) await db.update(heartbeatRuns).set({ resultJson: { ...run.resultJson, ...patch.result } })
        .where(eq(heartbeatRuns.id, run.id));
      if (patch.coordinator) await db.insert(nativeRunFinalizations).values({ companyId: run.companyId, runId: run.id,
        issueId: issue.id, phase: "observed" });
      if (patch.lease) await db.insert(environmentLeases).values({ companyId: run.companyId, heartbeatRunId: run.id,
        provider: "local", status: "active" });
      if (patch.event) await db.insert(heartbeatRunEvents).values({ companyId: run.companyId, agentId: agent.id, runId: run.id,
        seq: 2, eventType: patch.event });
      await createAgentLifecycle(db).pauseAgent(agent.id);
      await work.process(agent.id);
      await work.process(agent.id);
      const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
      expect(stopped?.executionStage).toBe(patch.run?.executionStage ?? "preparing");
      expect(stopped?.resultJson).not.toHaveProperty("startupPreparationSettledAt");
      expect((stopped?.resultJson?.executionCancellation as Record<string, unknown> | undefined)?.state).toBe("requested");
      expect((stopped?.resultJson?.executionRecovery as Record<string, unknown> | undefined)?.providerWorkStarted)
        .toBe((patch.result?.executionRecovery as Record<string, unknown> | undefined)?.providerWorkStarted);
    } finally {
      await work.stop();
      await db.update(heartbeatRuns).set({ processPid: null, processGroupId: null }).where(eq(heartbeatRuns.id, run.id));
    }
  }, 60_000);
});
