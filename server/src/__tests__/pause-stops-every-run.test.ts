// test-budget:allow-standalone-db: fork-only case for the agent stop loop; one run whose Stop fails must not leave the others running.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, budgetPolicies, companies, costEvents, createDb,
  heartbeatRuns, issues, nativeRunFinalizations, projects } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";
import pino from "pino";
import { createHttpLogger, logger } from "../middleware/logger.js";
import { heartbeatService } from "../services/heartbeat.js";
import { pendingBudgetRunIdsForScopeQuery } from "../services/heartbeat/budget-cancellation.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Production routes, services and PostgreSQL; nothing is mocked. A run's Stop
// fails through its own stored state:
// - held: its native runner ownership could not be verified, so the native Stop
//   refuses at once (NativeRunnerOwnershipUnverifiedError);
// - pending: another controller owns its live native session and does not
//   acknowledge, so the Stop is recorded and stays pending (409 native_stop_pending);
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

  it("a Pause of an agent with two unacknowledged native runs records both Stops without waiting for either owner", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["pending", "pending", "live"]);
    const [firstPending, secondPending, liveRunId] = runIds as [string, string, string];

    const startedAt = Date.now();
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    const elapsedMs = Date.now() - startedAt;

    // A runner's API client gives up at 30 s; neither Stop waits for its owner's 20 s acknowledgement.
    expect(elapsedMs).toBeLessThan(20_000);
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

  // A project budget Stop is recorded on a run before its agent is paused; its delivery has not
  // reached the run yet. The Pause's own Stop of that run must not replace the budget's Stop.
  it("a budget Stop recorded before the Pause keeps its budget scope and receipt", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds } = await agentWithRuns(companyId, ["live", "pending"]);
    const [budgeted, silent] = runIds as [string, string];
    // Only the budgeted run works in the project whose hard budget is spent.
    const [project] = await db.insert(projects).values({ companyId, name: "Over budget" }).returning();
    await db.update(heartbeatRuns).set({ contextSnapshot: { projectId: project!.id } }).where(eq(heartbeatRuns.id, budgeted));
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

    // Then the agent is paused. Its Stop reaches the budgeted run; the sibling's owner stays silent.
    const pause = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);

    expect(pause.status).toBe(200);
    expect(await runStatus(silent)).toBe("running");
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
