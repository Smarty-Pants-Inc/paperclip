// test-budget:allow-standalone-db: fork-only case for the agent stop loop; one run whose Stop fails must not leave the others running.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, budgetIncidents, budgetPolicies, companies, costEvents, createDb, environmentLeases, heartbeatRunEvents,
  heartbeatRuns, issues, nativeRunFinalizations, projects } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";
import pino from "pino";
import { createHttpLogger, logger } from "../middleware/logger.js";
import { heartbeatService } from "../services/heartbeat.js";
import { adapterExecutionControls, createAdapterExecutionControl, registerAdapterExecutionControl } from "../services/adapter-execution-control.js";
import { NATIVE_STOP_ACK_WAIT_MS, notifyNativeCancellation } from "../services/native-runtime/native-cancellation-delivery.js";
import { listPendingBudgetCancellationScopes, pendingBudgetRunIdsForScopeQuery } from "../services/heartbeat/budget-cancellation.js";
import { markBudgetCancelledWorkForResume } from "../services/budget-resume-continuation.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Production routes, services and PostgreSQL; nothing is mocked. A run's Stop
// fails through its own stored state:
// - held: its native runner ownership could not be verified, so the native Stop
//   refuses at once (NativeRunnerOwnershipUnverifiedError);
// - pending: another controller owns its live native session and does not
//   acknowledge, so the Stop is recorded and stays pending after the shared
//   acknowledgement wait (409 native_stop_pending);
// - live: an ordinary live run the same Stop can end.
// The stop loop reads runs with no ORDER BY, so no case depends on their order.
suite("a Stop that fails on one run still reaches the agent's other runs", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-pause-stops-every-run-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });
  afterEach(() => vi.unstubAllEnvs());

  type Kind = "held" | "pending" | "live";

  async function agentWithRuns(companyId: string, kinds: Kind[], agentStatus = "running") {
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Coder ${agentId.slice(0, 4)}`, role: "engineer", status: agentStatus,
      lifecycleState: "ready", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-opus-5-5", piRpcThinkingLevel: "high" },
      permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
    const runIds: string[] = [];
    for (const kind of kinds) {
      const runId = randomUUID();
      runIds.push(runId);
      if (kind === "live") {
        await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", invocationSource: "on_demand",
          startedAt: new Date(), contextSnapshot: {} });
        continue;
      }
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", priority: "medium", assigneeAgentId: agentId });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, issueId, status: "running",
        invocationSource: "on_demand", runtimeMode: "native", runtimeModeResolvedAt: new Date(), scopeKind: "issue", startedAt: new Date(),
        contextSnapshot: { issueId },
        ...(kind === "held" ? { nativePhase: "terminal_failure", errorCode: "native_execution_ownership_unverified" } : {}) });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed",
        controllerBootId: "other-controller", controllerGeneration: 1, leaseOwner: "other-owner", leaseExpiresAt: new Date(Date.now() + 120_000) });
    }
    return { agentId, runIds };
  }

  async function newCompany() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    return companyId;
  }

  function pauseApp(companyId: string) {
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
    app.use("/api", agentRoutes(db)); app.use(errorHandler);
    return app;
  }

  const runStatus = (id: string) => db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(r => r[0]?.status);
  const pausedRecords = (companyId: string, agentId: string) => db.select({ details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, agentId), eq(activityLog.action, "agent.paused")));
  const stopOf = (details: unknown) => (details as { stop?: { state?: string; runIds?: string[]; runs?: { runId: string; reason: string }[]; cleanup?: unknown[] } } | null)?.stop;
  const sorted = (ids: readonly string[]) => [...ids].sort();
  const CLAIMS_AN_END = /\bended\b|will (?:be )?stop|stops it|ends? them/i;

  let refusals = 0;
  /** PostgreSQL itself refuses one row's update: a fault no code path can tell from a real one. */
  async function failUpdatesOf(table: "heartbeat_runs" | "agent_wakeup_requests", id: string, message: string, when = "true") {
    const name = `fail_${table}_${id.replace(/-/g, "")}_${++refusals}`;
    await db.execute(sql.raw(`create function ${name}() returns trigger language plpgsql as $$ begin
      if old.id = '${id}' and (${when}) then raise exception '${message}'; end if; return new; end $$`));
    await db.execute(sql.raw(`create trigger ${name} before update on ${table} for each row execute function ${name}()`));
    return async () => {
      await db.execute(sql.raw(`drop trigger ${name} on ${table}`));
      await db.execute(sql.raw(`drop function ${name}()`));
    };
  }

  // One owner is silent: its Stop is recorded and answers 409 native_stop_pending, which its owner
  // honors later. The Pause still stops the agent's other runs, records itself once, and answers as
  // Paperclip does: 200.
  it("a Pause with one silent owner among three runs stops the others, records one agent.paused, and answers 200", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["live", "pending", "live"]);
    const [firstLive, silent, secondLive] = runIds as [string, string, string];

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(pause.status).toBe(200);
    expect(pause.body).toMatchObject({ id: agentId });
    expect(await runStatus(firstLive)).toBe("cancelled");
    expect(await runStatus(secondLive)).toBe("cancelled");
    expect(await pausedRecords(companyId, agentId)).toHaveLength(1);
    // The silent run's Stop is recorded on it for its owner to honor.
    const [silentRow] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, silent));
    expect(silentRow?.status).toBe("running");
    expect(silentRow?.result).toMatchObject({ cancellation: expect.any(Object), startupCancellation: expect.any(Object),
      nativeCancellation: { dispatchState: "pending", intentId: expect.any(String) } });
  }, 90_000);

  it.each(["held", "pending"] as const)("a person's Pause stops the other run and records the pause naming the run it could not stop (%s)", async (kind) => {
    if (kind === "pending") vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [stuckRunId, liveRunId] } = await agentWithRuns(companyId, [kind, "live"]);

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    const [agent] = await db.select({ lifecycleState: agents.lifecycleState }).from(agents).where(eq(agents.id, agentId));
    const paused = await pausedRecords(companyId, agentId);
    // The pause committed before any run was stopped.
    expect(agent.lifecycleState).toBe("pausing");
    // The run whose Stop failed did not block the other run's Stop.
    expect(await runStatus(liveRunId!)).toBe("cancelled");
    // The committed pause has its record, which names the run that did not stop and why.
    expect(paused).toHaveLength(1);
    const reason = kind === "pending" ? "pending" : "ownership_unverified";
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: kind === "pending" ? "stop_pending" : "not_completed",
      runIds: [stuckRunId], runs: [{ runId: stuckRunId, reason }] });
    // A recorded Stop its owner has not acknowledged yet is a Stop: the Pause answers as Paperclip does.
    if (kind === "pending") {
      expect(pause.status).toBe(200);
      expect(pause.body).toMatchObject({ id: agentId });
      expect(pause.body.stop).toBeUndefined();
    } else {
      expect(pause.status).toBe(500);
      expect(pause.body.code).toBe("runs_not_stopped");
      expect(pause.body.error).toContain(stuckRunId);
      expect(pause.body.error).not.toContain(liveRunId);
    }
  }, 90_000);

  it("a Pause of an agent with two unacknowledged native runs answers within one acknowledgement wait, and both Stops stay recorded", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["pending", "pending", "live"]);
    const [firstPending, secondPending, liveRunId] = runIds as [string, string, string];

    const startedAt = Date.now();
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    const elapsedMs = Date.now() - startedAt;

    // A runner's API client gives up at 30 s; the Stops share one 20 s wait.
    expect(elapsedMs).toBeLessThan(28_000);
    expect(pause.status).toBe(200);
    expect(await runStatus(liveRunId)).toBe("cancelled");
    // Every Stop intent is on its run for the owning controller to honour later.
    const rows = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(inArray(heartbeatRuns.id, [firstPending, secondPending]));
    expect(rows).toHaveLength(2);
    for (const row of rows) {
      expect(row.status).toBe("running");
      expect((row.result as { nativeCancellation?: Record<string, unknown> }).nativeCancellation)
        .toMatchObject({ dispatchState: "pending", intentId: expect.any(String) });
    }
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(sorted(stopOf(paused[0]!.details)!.runs!.map(run => `${run.runId}:${run.reason}`)))
      .toEqual(sorted([`${firstPending}:pending`, `${secondPending}:pending`]));
  }, 90_000);

  // The first pass stalls: another transaction holds a live run's row, so that run's Stop waits on
  // PostgreSQL for one whole acknowledgement wait. The silent owner's wait shares the deadline that
  // began with the stop, so it waits for no more than what is left of it, not another full wait.
  it("a Pause whose first pass stalls for one acknowledgement wait still answers within it and names the silent run", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["pending", "live"]);
    const [silent, stalled] = runIds as [string, string];

    let locked!: () => void;
    const lockTaken = new Promise<void>(resolve => { locked = resolve; });
    let sweepBlocked = false;
    let startedAt = 0;
    const holder = db.transaction(async tx => {
      await tx.execute(sql`select id from heartbeat_runs where id = ${stalled} for update`);
      locked();
      // Hold the row until one acknowledgement wait has passed since the Pause began, noting that the Stop waited on it.
      while (!startedAt || Date.now() - startedAt < NATIVE_STOP_ACK_WAIT_MS) {
        const waiting = await db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock'
          and datname = current_database() and pid <> pg_backend_pid()`);
        if ((waiting as unknown as unknown[]).length) sweepBlocked = true;
        await new Promise(resolve => setTimeout(resolve, 50));
      }
    });
    await lockTaken;

    startedAt = Date.now();
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    const elapsedMs = Date.now() - startedAt;
    await holder;

    // The first pass did stall on the held row, for the whole wait.
    expect(sweepBlocked).toBe(true);
    expect(elapsedMs).toBeGreaterThanOrEqual(NATIVE_STOP_ACK_WAIT_MS);
    // One deadline covers both passes: no second full wait after the stalled first pass.
    expect(elapsedMs).toBeLessThan(NATIVE_STOP_ACK_WAIT_MS + 8_000);
    expect(pause.status).toBe(200);
    expect(await runStatus(stalled)).toBe("cancelled");
    expect(await runStatus(silent)).toBe("running");
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: "stop_pending", runIds: [silent], runs: [{ runId: silent, reason: "pending" }] });
  }, 90_000);

  it("a native run whose owner acknowledges during the shared wait is stopped, the other stays pending", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["pending", "pending"]);
    const [acknowledging, silent] = runIds as [string, string];

    // The owning controller of one run takes its Stop once the intent is recorded.
    const owner = (async () => {
      for (let i = 0; i < 200; i++) {
        const [row] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, acknowledging));
        if ((row?.result as { nativeCancellation?: { intentId?: string } } | null)?.nativeCancellation?.intentId) break;
        await new Promise(resolve => setTimeout(resolve, 50));
      }
      await db.transaction(async tx => {
        await notifyNativeCancellation(tx, acknowledging);
        await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{nativeCancellation}',
          ${heartbeatRuns.resultJson}->'nativeCancellation' || ${JSON.stringify({ dispatchState: "acknowledged", dispatched: true,
            acknowledgementAuditId: randomUUID() })}::jsonb)` }).where(eq(heartbeatRuns.id, acknowledging));
      });
    })();
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    await owner;

    expect(pause.status).toBe(200);
    expect(await runStatus(acknowledging)).toBe("cancelled");
    expect(await runStatus(silent)).toBe("running");
  }, 90_000);

  it("a Pause names only the runs whose Stop failed when a stopped run's wake update fails after it was cancelled", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [heldRunId, liveRunId] } = await agentWithRuns(companyId, ["held", "live"]);
    const wakeId = randomUUID();
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", status: "claimed", runId: liveRunId });
    await db.update(heartbeatRuns).set({ wakeupRequestId: wakeId }).where(eq(heartbeatRuns.id, liveRunId!));
    await failUpdatesOf("agent_wakeup_requests", wakeId, "wake store unavailable", "new.status = 'cancelled'");

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    const stop = stopOf(paused[0]!.details)!;
    expect(stop.runIds).toEqual([heldRunId]);
    expect(stop.runs).toEqual([{ runId: heldRunId, reason: "ownership_unverified" }]);
    // The failed cleanup after the stopped run's Stop is still reported, with no raw message.
    expect(stop.cleanup).toEqual([{ stage: "settlement", agentId, runId: liveRunId }]);
    expect(pause.status).toBe(500);
    expect(pause.body.error).toContain(heldRunId);
    expect(pause.body.error).not.toContain(liveRunId);
    expect(JSON.stringify(pause.body)).not.toContain("wake store unavailable");
  }, 90_000);

  it("a run that ended without a provider termination receipt is reported as not stopped, not as stopped with failed cleanup", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [unconfirmedRunId, liveRunId] } = await agentWithRuns(companyId, ["live", "live"]);
    // This process's adapter owns the run. On Stop it ends the run as cancelled, but
    // its remote teardown failed, so it records no termination receipt: the Stop
    // stays "requested", as run completion leaves it.
    const control = createAdapterExecutionControl();
    control.controller.signal.addEventListener("abort", () => {
      void db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, unconfirmedRunId!)).then(() => control.finish());
    });
    await registerAdapterExecutionControl(unconfirmedRunId!, control);
    try {
      const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

      expect(await runStatus(liveRunId!)).toBe("cancelled");
      const [ended] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, unconfirmedRunId!));
      expect(ended).toMatchObject({ status: "cancelled", result: { executionCancellation: { state: "requested" } } });
      const paused = await pausedRecords(companyId, agentId);
      expect(paused).toHaveLength(1);
      expect(stopOf(paused[0]!.details)).toMatchObject({ state: "not_completed", runIds: [unconfirmedRunId],
        runs: [{ runId: unconfirmedRunId, reason: "unconfirmed" }] });
      expect(stopOf(paused[0]!.details)?.cleanup).toBeUndefined();
      expect(pause.status).toBe(409);
      expect(pause.body).toMatchObject({ code: "provider_stop_unconfirmed" });
      expect(pause.body.error).toContain(unconfirmedRunId);
      expect(pause.body.error).toContain("its termination was not confirmed");
      expect(pause.body.error).not.toMatch(CLAIMS_AN_END);
    } finally {
      adapterExecutionControls.delete(unconfirmedRunId!);
    }
  }, 90_000);

  it("a Pause names a run inside a live Pi turn whose turn handling it defers, beside another pending run, and answers 200", async () => {
    // This is an api process: it only reads that a turn is active, and sends no interrupt.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    const companyId = await newCompany();
    const { agentId, runIds: [turnRunId, pendingRunId, liveRunId] } = await agentWithRuns(companyId, ["pending", "pending", "live"]);
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } })
      .where(eq(heartbeatRuns.id, turnRunId!));
    await db.insert(heartbeatRunEvents).values({ companyId, runId: turnRunId!, agentId, seq: 1, eventType: "turn.started",
      payload: { prpEvent: { turnId: "turn-1" } } });

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    // The run is still live when the Pause answers.
    expect(await runStatus(turnRunId!)).toBe("running");
    const named = sorted([`${turnRunId}:turn_deferred`, `${pendingRunId}:pending`]);
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    const stop = stopOf(paused[0]!.details)!;
    expect(stop.state).toBe("stop_pending");
    expect(sorted(stop.runIds!)).toEqual(sorted([turnRunId!, pendingRunId!]));
    expect(sorted(stop.runs!.map(run => `${run.runId}:${run.reason}`))).toEqual(named);
    expect(pause.status).toBe(200);
  }, 90_000);

  it("a Pause names a live run another controller executes as unconfirmed, beside an unacknowledged native run, and answers 200", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [foreignRunId, liveRunId, pendingRunId] } = await agentWithRuns(companyId, ["live", "live", "pending"]);
    // A legacy execution another controller runs: this process has no handle on it and gets no receipt.
    await db.update(heartbeatRuns).set({ runtimeMode: "legacy", controllerBootId: randomUUID(),
      controllerLeaseExpiresAt: new Date(Date.now() + 60_000), processPid: 4242, processStartedAt: new Date() })
      .where(eq(heartbeatRuns.id, foreignRunId!));

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    const stop = stopOf(paused[0]!.details)!;
    expect(stop.state).toBe("stop_pending");
    expect(sorted(stop.runs!.map(run => `${run.runId}:${run.reason}`)))
      .toEqual(sorted([`${foreignRunId}:unconfirmed`, `${pendingRunId}:pending`]));
    expect(stop.runs!.find(run => run.runId === foreignRunId)).toMatchObject({ code: "legacy_stop_unconfirmed" });
    expect(pause.status).toBe(200);
  }, 90_000);

  it("an unexpected failure is answered and recorded without its raw message", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [brokenRunId, liveRunId] } = await agentWithRuns(companyId, ["live", "live"]);
    await failUpdatesOf("heartbeat_runs", brokenRunId!, "shard 7 on db-7.internal refused the write");

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(pause.status).toBe(500);
    expect(pause.body.error).toContain(brokenRunId);
    // Neither the database's message nor the failed SQL reaches the caller.
    expect(JSON.stringify(pause.body)).not.toMatch(/db-7\.internal|Failed query|heartbeat_runs/);
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: "not_completed", runIds: [brokenRunId], runs: [{ runId: brokenRunId, reason: "failed" }] });
    expect(JSON.stringify(paused[0]!.details)).not.toMatch(/db-7\.internal|Failed query|heartbeat_runs/);
  }, 90_000);

  it("a failed Stop logs only bounded fields: the database error's message and the run's stored result never reach the server log", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [brokenRunId, liveRunId] } = await agentWithRuns(companyId, ["live", "live"]);
    const marker = `PRIVATE-MARKER-${randomUUID()}`;
    // The run's stored result holds private text the Stop's update binds again.
    await db.update(heartbeatRuns).set({ resultJson: { summary: `comment ${marker}` } }).where(eq(heartbeatRuns.id, brokenRunId!));
    await failUpdatesOf("heartbeat_runs", brokenRunId!, `refused ${marker}`);

    // The server's own logger and request logger, writing to a capturing destination.
    const lines: string[] = [];
    const streamSym = pino.symbols.streamSym as unknown as keyof typeof logger;
    const destination = logger[streamSym];
    (logger as unknown as Record<symbol, unknown>)[streamSym as symbol] = { write: (line: string) => { lines.push(line); } };
    let pause: request.Response;
    try {
      const app = express(); app.use(createHttpLogger(logger)); app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
      app.use("/api", agentRoutes(db)); app.use(errorHandler);
      pause = await request(app).post(`/api/agents/${agentId}/pause`);
    } finally {
      (logger as unknown as Record<symbol, unknown>)[streamSym as symbol] = destination;
    }

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(pause.status).toBe(500);
    const log = lines.join("");
    expect(lines.length).toBeGreaterThan(0);
    // No log line carries the private text, by message, query values, stack or cause.
    expect(lines.filter(line => line.includes(marker)).length).toBe(0);
    // The diagnostics that stay: the run, its agent, the database's error code and the stop's code.
    const stopLine = lines.find(line => line.includes("agent stop: a run did not take its Stop"));
    expect(stopLine).toContain(brokenRunId);
    expect(stopLine).toContain(agentId);
    expect(stopLine).toContain("P0001");
    expect(log).toContain("runs_not_stopped");
    // The request log keeps the stop error's bounded fields, each failure by run, class and code.
    const requestLine = lines.find(line => line.includes(`/api/agents/${agentId}/pause 500`));
    expect(requestLine).toContain('"type":"RunsNotStoppedError"');
    expect(JSON.parse(requestLine!).err.causes).toEqual([{ runId: brokenRunId, agentId, errorClass: "DrizzleQueryError", errorCode: "P0001" }]);
  }, 90_000);

  /** A remote sandbox lease held by a run, as its controller records it. */
  async function remoteLease(companyId: string, runId: string, values: Partial<typeof environmentLeases.$inferInsert> = {}) {
    const leaseId = randomUUID();
    await db.insert(environmentLeases).values({ id: leaseId, companyId, heartbeatRunId: runId, provider: "plugin:sandbox-fixture:tasks",
      providerLeaseId: `task-${leaseId.slice(0, 8)}`, status: "active", ...values });
    return leaseId;
  }

  /** The owning controller takes the run's Stop once its intent is recorded and, when
   * it saw the provider stop, binds the provider's termination receipt to the lease. */
  async function ownerAcknowledges(companyId: string, runId: string, receiptLeaseId?: string) {
    for (let i = 0; i < 200; i++) {
      const [row] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      if ((row?.result as { nativeCancellation?: { intentId?: string } } | null)?.nativeCancellation?.intentId) break;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
    await db.transaction(async tx => {
      if (receiptLeaseId) {
        const [lease] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, receiptLeaseId));
        await tx.update(environmentLeases).set({ metadata: { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
          companyId, runId, leaseId: lease!.id, provider: lease!.provider, providerLeaseId: lease!.providerLeaseId, state: "stopped",
          confirmedAt: new Date().toISOString() } } }).where(eq(environmentLeases.id, receiptLeaseId));
      }
      await notifyNativeCancellation(tx, runId);
      await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{nativeCancellation}',
        ${heartbeatRuns.resultJson}->'nativeCancellation' || ${JSON.stringify({ dispatchState: "acknowledged", dispatched: true,
          acknowledgementAuditId: randomUUID() })}::jsonb)` }).where(eq(heartbeatRuns.id, runId));
    });
  }

  it("a Pause names a native run whose owner took the Stop but left no termination receipt as unconfirmed, and not the run whose receipt is on its lease", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [noReceiptRunId, receiptRunId] } = await agentWithRuns(companyId, ["pending", "pending"]);
    const noReceiptLeaseId = await remoteLease(companyId, noReceiptRunId!);
    const receiptLeaseId = await remoteLease(companyId, receiptRunId!);

    const owners = Promise.all([ownerAcknowledges(companyId, noReceiptRunId!), ownerAcknowledges(companyId, receiptRunId!, receiptLeaseId)]);
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    await owners;

    // Both owners took their Stop, so both rows are cancelled; only one lease carries the provider's receipt.
    expect(await runStatus(noReceiptRunId!)).toBe("cancelled");
    expect(await runStatus(receiptRunId!)).toBe("cancelled");
    const [lease] = await db.select({ status: environmentLeases.status, metadata: environmentLeases.metadata }).from(environmentLeases)
      .where(eq(environmentLeases.id, noReceiptLeaseId));
    expect(lease?.metadata?.remoteExecutionTermination).toBeUndefined();
    const named = [{ runId: noReceiptRunId, reason: "unconfirmed", code: "termination_unconfirmed" }];
    expect(pause.status).toBe(200);
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: "stop_pending", runIds: [noReceiptRunId], runs: named });
  }, 90_000);

  it("a Pause names an ordinary run whose lease cleanup failed as unconfirmed, and not a stopped run that holds no lease", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [leaseRunId, plainRunId] } = await agentWithRuns(companyId, ["live", "live"]);
    await remoteLease(companyId, leaseRunId!, { status: "pending_cleanup", cleanupStatus: "failed", failureReason: "provider release failed" });

    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(await runStatus(leaseRunId!)).toBe("cancelled");
    expect(await runStatus(plainRunId!)).toBe("cancelled");
    const named = [{ runId: leaseRunId, reason: "unconfirmed", code: "termination_unconfirmed" }];
    expect(pause.status).toBe(200);
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: "stop_pending", runIds: [leaseRunId], runs: named });
  }, 90_000);

  // One owner acknowledges at once, its sibling stays silent, so the sweep finishes the acknowledged
  // run only after the shared wait. A project budget Stop commits in that window, before its own
  // delivery reaches the run. Finishing the pause's Stop must keep the budget's intent on the run.
  it.each(["fails", "succeeds"] as const)("a budget Stop committed while a Pause waits on a silent sibling stays on the acknowledged run when its terminal write %s", async (terminal) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["pending", "pending"]);
    const [acknowledging, silent] = runIds as [string, string];
    // Both tasks belong to one project whose hard budget is spent; its incident opened before the pause.
    const [project] = await db.insert(projects).values({ companyId, name: "Over budget" }).returning();
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.assigneeAgentId, agentId));
    const [policy] = await db.insert(budgetPolicies).values({ companyId, scopeType: "project", scopeId: project!.id,
      windowKind: "lifetime", amount: 1, hardStopEnabled: true, isActive: true, enforcementVersion: 1 }).returning();
    await db.insert(costEvents).values({ companyId, agentId, projectId: project!.id, provider: "test", model: "overrun",
      inputTokens: 1, outputTokens: 1, costCents: 2, occurredAt: new Date() });
    const [incident] = await db.insert(budgetIncidents).values({ companyId, policyId: policy!.id, scopeType: "project",
      scopeId: project!.id, metric: "billed_cents", windowKind: "lifetime", windowStart: new Date(Date.now() - 86_400_000),
      windowEnd: new Date(Date.now() + 86_400_000), thresholdType: "hard", amountLimit: 1, amountObserved: 2,
      createdAt: new Date(Date.now() - 60_000) }).returning();
    const scope = { companyId, scopeType: "project" as const, scopeId: project!.id, enforcement: { policyId: policy!.id, version: 1 } };
    // The budget's own delivery has not reached these runs yet: PostgreSQL refuses its first attempt on each.
    const delivery = "(new.result_json #> '{startupCancellation,budgetEnforcement,lastAttemptAt}') is not null";
    const allowDelivery = await Promise.all(runIds.map(id => failUpdatesOf("heartbeat_runs", id, "budget delivery not reached", delivery)));
    if (terminal === "fails") await failUpdatesOf("heartbeat_runs", acknowledging, "run store unavailable", "new.status = 'cancelled'");

    let budgetFencedAt = 0;
    const budgetStop = (async () => {
      await ownerAcknowledges(companyId, acknowledging);
      // The real budget fence, committed while the sweep still waits on the silent run.
      await expect(heartbeatService(db).cancelBudgetScopeWork(scope)).rejects.toThrow("Budget cancellation delivery remains pending");
      budgetFencedAt = Date.now();
      for (const allow of allowDelivery) await allow();
    })();
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    const pauseAnsweredAt = Date.now();
    await budgetStop;

    expect(budgetFencedAt).toBeGreaterThan(0);
    expect(budgetFencedAt).toBeLessThan(pauseAnsweredAt);
    const [row] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, acknowledging));
    const intent = (row?.result as { startupCancellation?: { budgetEnforcement?: Record<string, unknown> } } | null)
      ?.startupCancellation?.budgetEnforcement;
    const budgetScope = { companyId, scopeType: "project", scopeId: project!.id, policyId: policy!.id, version: 1 };
    if (terminal === "fails") {
      // The run did not stop, and the budget's Stop is still outstanding for its worker to deliver.
      const paused = await pausedRecords(companyId, agentId);
      expect(stopOf(paused[0]?.details)?.runIds).toContain(acknowledging);
      expect(pause.status).toBe(500);
      expect(row?.status).toBe("running");
      expect(intent).toMatchObject(budgetScope);
      expect(intent?.deliveredAt).toBeUndefined();
      const outstanding = await pendingBudgetRunIdsForScopeQuery(db, scope);
      expect(sorted(outstanding.map(run => run.id))).toEqual(sorted([acknowledging, silent]));
      expect(await listPendingBudgetCancellationScopes(db)).toContainEqual(expect.objectContaining({ companyId,
        scopeType: "project", scopeId: project!.id, enforcement: { policyId: policy!.id, version: 1 } }));
    } else {
      // The run stopped with the budget's scope and its delivery receipt, so the project's resume finds it.
      expect(pause.status).toBe(200);
      expect(row?.status).toBe("cancelled");
      expect(intent).toMatchObject({ ...budgetScope, deliveredAt: expect.any(String) });
      const resumed = await markBudgetCancelledWorkForResume(db, { companyId, scopeType: "project", scopeId: project!.id,
        incidentId: incident!.id, incidentOpenedAt: incident!.createdAt, actorUserId: "board" });
      expect(resumed).toContain(acknowledging);
    }
  }, 90_000);

  // A project budget Stop is recorded on a run before its agent is paused; its delivery has not
  // reached the run yet. The Pause's own Stop of that run must not replace the budget's Stop.
  it("a budget Stop recorded before the Pause keeps its budget scope and receipt", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["pending", "pending"]);
    const [budgeted, silent] = runIds as [string, string];
    // Only the budgeted run's task belongs to the project whose hard budget is spent.
    const [project] = await db.insert(projects).values({ companyId, name: "Over budget" }).returning();
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.executionRunId, budgeted));
    const [policy] = await db.insert(budgetPolicies).values({ companyId, scopeType: "project", scopeId: project!.id,
      windowKind: "lifetime", amount: 1, hardStopEnabled: true, isActive: true, enforcementVersion: 1 }).returning();
    await db.insert(costEvents).values({ companyId, agentId, projectId: project!.id, provider: "test", model: "overrun",
      inputTokens: 1, outputTokens: 1, costCents: 2, occurredAt: new Date() });
    const scope = { companyId, scopeType: "project" as const, scopeId: project!.id, enforcement: { policyId: policy!.id, version: 1 } };
    const budgetScope = { companyId, scopeType: "project", scopeId: project!.id, policyId: policy!.id, version: 1 };
    type Recorded = { cancellation?: Record<string, unknown>; startupCancellation?: { budgetEnforcement?: Record<string, unknown> } };
    const recorded = () => db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, budgeted)).then(([row]) => ({ status: row?.status, result: (row?.result ?? {}) as Recorded }));

    // The real budget fence records its Stop on the run; PostgreSQL refuses the delivery's first attempt.
    const delivery = "(new.result_json #> '{startupCancellation,budgetEnforcement,lastAttemptAt}') is not null";
    const allowDelivery = await failUpdatesOf("heartbeat_runs", budgeted, "budget delivery not reached", delivery);
    await expect(heartbeatService(db).cancelBudgetScopeWork(scope)).rejects.toThrow("Budget cancellation delivery remains pending");
    await allowDelivery();
    const before = await recorded();
    expect(before.status).toBe("running");
    expect(before.result.startupCancellation?.budgetEnforcement).toMatchObject(budgetScope);
    expect(before.result.startupCancellation?.budgetEnforcement?.deliveredAt).toBeUndefined();
    const budgetCancellation = before.result.cancellation;
    expect(budgetCancellation).toMatchObject({ reason: "Cancelled due to budget pause" });

    // Then the agent is paused. The budgeted run's owner takes the Stop; its sibling stays silent.
    const owner = ownerAcknowledges(companyId, budgeted);
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    await owner;

    // The Pause answers as before, naming only the silent sibling.
    expect(pause.status).toBe(200);
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: "stop_pending", runIds: [silent], runs: [{ runId: silent, reason: "pending" }] });
    // The run stopped under the budget's Stop: its scope, its cancellation and its delivery receipt.
    const after = await recorded();
    expect(after.status).toBe("cancelled");
    expect(after.result.startupCancellation?.budgetEnforcement).toMatchObject({ ...budgetScope, deliveredAt: expect.any(String) });
    expect(after.result.cancellation).toMatchObject({ reason: budgetCancellation!.reason, source: budgetCancellation!.source,
      initiator: budgetCancellation!.initiator, recordedAt: budgetCancellation!.recordedAt });
    expect(await pendingBudgetRunIdsForScopeQuery(db, scope)).toEqual([]);
  }, 90_000);

  it("a native run whose Stop fails after its owner acknowledged is named failed, without the pending code of its first attempt", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [runId] } = await agentWithRuns(companyId, ["pending"]);
    // The first attempt leaves the Stop pending (409 native_stop_pending). The owner then takes it,
    // and the second attempt's terminal write fails in PostgreSQL with no code of its own.
    await failUpdatesOf("heartbeat_runs", runId!, "run store unavailable", "new.status = 'cancelled'");

    const owner = ownerAcknowledges(companyId, runId!);
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    await owner;

    expect(await runStatus(runId!)).toBe("running");
    const named = [{ runId, reason: "failed" }];
    expect(pause.status).toBe(500);
    expect(pause.body.code).toBe("runs_not_stopped");
    expect(JSON.stringify(pause.body)).not.toContain("native_stop_pending");
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(stopOf(paused[0]!.details)).toMatchObject({ state: "not_completed", runIds: [runId] });
    expect(stopOf(paused[0]!.details)!.runs).toEqual(named);
  }, 90_000);

  it("terminating an agent names only the run that did not stop, even though stopping the other run starts a fresh sweep of the terminated agent", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [heldRunId, liveRunId] } = await agentWithRuns(companyId, ["held", "live"], "terminated");

    const stop = await heartbeatService(db).cancelInvocationsForAgents([agentId], "Agent terminated")
      .then(() => null, (error: unknown) => error as Error & { details?: { runIds?: string[]; cleanup?: unknown } });

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(await runStatus(heldRunId!)).toBe("running");
    expect(stop?.details?.runIds).toEqual([heldRunId]);
    expect(stop?.message).not.toContain(liveRunId);
    // Starting the agent's next run sweeps a terminated agent again; that sweep is
    // the same stop's, so it is not reported as a second failure.
    expect(stop?.details?.cleanup).toBeUndefined();
  }, 90_000);

  it("terminating an agent whose native Stop stays pending still answers native_stop_pending, naming only that run", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [pendingRunId, liveRunId] } = await agentWithRuns(companyId, ["pending", "live"], "terminated");

    const startedAt = Date.now();
    const stop = await heartbeatService(db).cancelInvocationsForAgents([agentId], "Agent terminated")
      .then(() => null, (error: unknown) => error as Error & { status?: number; details?: { code?: string; runIds?: string[]; cleanup?: unknown } });
    const elapsedMs = Date.now() - startedAt;

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    // Still the 409 native_stop_pending that terminate answers with 202.
    expect(stop).toMatchObject({ status: 409, details: { code: "native_stop_pending", runIds: [pendingRunId] } });
    expect(stop?.details?.cleanup).toBeUndefined();
    expect(elapsedMs).toBeLessThan(35_000);
  }, 90_000);

  it("a stop of several agents reaches every agent and its queued wakes when one agent's run cannot stop", async () => {
    const companyId = await newCompany();
    const first = await agentWithRuns(companyId, ["held", "live"]);
    const second = await agentWithRuns(companyId, ["live"]);
    const wakeIds = [randomUUID(), randomUUID()];
    await db.insert(agentWakeupRequests).values([
      { id: wakeIds[0]!, companyId, agentId: first.agentId, source: "on_demand", status: "queued" },
      { id: wakeIds[1]!, companyId, agentId: second.agentId, source: "on_demand", status: "queued" },
    ]);

    const stop = await heartbeatService(db).cancelInvocationsForAgents([first.agentId, second.agentId], "Agent lifecycle stop requested")
      .then(() => null, (error: unknown) => error as Error & { details?: { runIds?: string[] } });

    expect(await runStatus(first.runIds[1]!)).toBe("cancelled");
    expect(await runStatus(second.runIds[0]!)).toBe("cancelled");
    expect(await runStatus(first.runIds[0]!)).toBe("running");
    const wakes = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(inArray(agentWakeupRequests.id, wakeIds));
    expect(wakes.map(wake => wake.status)).toEqual(["cancelled", "cancelled"]);
    expect(stop?.details?.runIds).toEqual([first.runIds[0]]);
  }, 90_000);
});
