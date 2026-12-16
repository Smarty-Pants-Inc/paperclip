// test-budget:allow-standalone-db: fork-only case for the agent stop loop; one run whose Stop fails must not leave the others running.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, budgetPolicies, companies, costEvents, createDb,
  heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, projects } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/error-handler.js";
import pino from "pino";
import { createHttpLogger, logger } from "../middleware/logger.js";
import { heartbeatService } from "../services/heartbeat.js";
import { NativeRunnerOwnershipUnverifiedError } from "../services/native-runtime/native-runner-ownership.js";
import { pendingBudgetRunIdsForScopeQuery } from "../services/heartbeat/budget-cancellation.js";
import { publishDatabaseWorkSettled } from "@paperclipai/db/work-signals";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";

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
  const pausedRecords = (companyId: string, agentId: string) => db.select({ id: activityLog.id, details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, agentId), eq(activityLog.action, "agent.paused")));
  const terminatedRecords = (companyId: string, agentId: string) => db.select({ id: activityLog.id, details: activityLog.details }).from(activityLog)
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, agentId), eq(activityLog.action, "agent.terminated")));

  /** The run's owning controller, in another process: once the Stop is recorded on the run, it acknowledges it
   * there and signals the acknowledgement, as its cancellation delivery does. */
  function ownerAcknowledgesStop(runId: string) {
    let stopped = false;
    const done = (async () => {
      while (!stopped) {
        const [row] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const intent = (row?.result as { nativeCancellation?: Record<string, unknown> } | null)?.nativeCancellation;
        if (intent?.dispatchState === "pending" && typeof intent.intentId === "string") {
          await db.update(heartbeatRuns).set({ resultJson: { ...row!.result, nativeCancellation: { ...intent, dispatchState: "acknowledged",
            dispatched: true, decisionId: null, acknowledgementAuditId: randomUUID(), acknowledgedAt: new Date().toISOString() } } })
            .where(eq(heartbeatRuns.id, runId));
          publishDatabaseWorkSettled(db, DELIVERY_QUEUES.nativeCancellation, runId);
          return;
        }
        await new Promise(resolve => setTimeout(resolve, 25));
      }
    })();
    return async () => { stopped = true; await done; };
  }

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
    // No run's turn handling was deferred: the answer names no run.
    expect(pause.body.stop).toBeUndefined();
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

  // A person's Pause of a live Pi turn defers its handling to the run's accepted result instead of
  // cancelling the run. The Pause names that run, and only it: a recorded Stop pending its owner is not named.
  it("a Pause names a run inside a live Pi turn as turn_deferred, beside a pending run it does not name, and answers 200", async () => {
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
    // The turn's run is still live when the Pause answers; so is the run whose owner has not acknowledged its Stop.
    expect(await runStatus(turnRunId!)).toBe("running");
    expect(await runStatus(pendingRunId!)).toBe("running");
    const runs = [{ runId: turnRunId, reason: "turn_deferred" }];
    const paused = await pausedRecords(companyId, agentId);
    expect(paused).toHaveLength(1);
    expect(paused[0]!.details).toEqual({ stop: { state: "stop_pending", runIds: [turnRunId], runs } });
    expect(pause.status).toBe(200);
    expect(pause.body).toMatchObject({ id: agentId, stop: { state: "pending", runIds: [turnRunId], runs } });
  }, 90_000);

  it.each(["held", "pending"] as const)("a person's Pause stops the other run and records the pause when one run's Stop fails (%s)", async (kind) => {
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
    // The committed pause has its record.
    expect(paused).toHaveLength(1);
    expect(await runStatus(stuckRunId!)).toBe("running");
    // A recorded Stop its owner has not acknowledged yet is a Stop: the Pause answers as Paperclip does.
    // Any other failed Stop is thrown after the record.
    expect(pause.status).toBe(kind === "pending" ? 200 : 500);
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
    expect(await pausedRecords(companyId, agentId)).toHaveLength(1);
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
    expect(await pausedRecords(companyId, agentId)).toHaveLength(1);
    // The run stopped under the budget's Stop: its scope, its cancellation and its delivery receipt.
    const after = await recorded();
    expect(after.status).toBe("cancelled");
    expect(after.result.startupCancellation?.budgetEnforcement).toMatchObject({ ...budgetScope, deliveredAt: expect.any(String) });
    expect(after.result.cancellation).toMatchObject({ reason: budgetCancellation!.reason, source: budgetCancellation!.source,
      initiator: budgetCancellation!.initiator, recordedAt: budgetCancellation!.recordedAt });
    expect(await pendingBudgetRunIdsForScopeQuery(db, scope)).toEqual([]);
  }, 90_000);

  it("a Pause keeps the 409 and retry advice when Stop cannot lock the task", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [runId] } = await agentWithRuns(companyId, ["live"]);
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Busy task", status: "in_progress",
      priority: "medium", assigneeAgentId: agentId, executionRunId: runId! });
    await db.update(heartbeatRuns).set({ issueId, scopeKind: "issue", contextSnapshot: { issueId } }).where(eq(heartbeatRuns.id, runId!));

    // Hold the task row through every attempt to commit the run's cancellation.
    const pause = await db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("no key update");
      return request(pauseApp(companyId)).post(`/api/agents/${agentId}/pause`);
    });

    expect(await runStatus(runId!)).toBe("running");
    expect({ status: pause.status, body: pause.body }).toMatchObject({ status: 409, body: {
      code: "run_stop_busy", error: "The task is busy, so Stop could not finish. Try Stop again.", details: { runId },
    } });
  }, 90_000);

  it("a failed Stop keeps a run's private text out of the request log and the answer", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [brokenRunId, liveRunId] } = await agentWithRuns(companyId, ["live", "live"]);
    const marker = `PRIVATE-MARKER-${randomUUID()}`;
    // The run's stored result holds private text the Stop's update binds again.
    await db.update(heartbeatRuns).set({ resultJson: { summary: `comment ${marker}` } }).where(eq(heartbeatRuns.id, brokenRunId!));
    await failUpdatesOf("heartbeat_runs", brokenRunId!, `refused ${marker}`);

    await expectPrivateStopFailure(companyId, `/api/agents/${agentId}/pause`, { marker });
    expect(await runStatus(liveRunId!)).toBe("cancelled");
  }, 90_000);

  it.each(["plain", "trailing slash and company query"])("Live Runs Stop keeps a sibling's failed Stop private (%s)", async (form) => {
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    const companyId = await newCompany();
    const { runIds: [selected, sibling] } = await agentWithRuns(companyId, ["live", "live"], "terminated");
    const marker = `PRIVATE-MARKER-${randomUUID()}`;
    await db.update(heartbeatRuns).set({ resultJson: { summary: marker } }).where(eq(heartbeatRuns.id, sibling!));
    await failUpdatesOf("heartbeat_runs", sibling!, `refused ${marker}`);

    // Cancelling the selected run starts dispatch, which stops the terminated agent's remaining runs.
    const suffix = form === "plain" ? "" : `/?companyId=${companyId}`;
    await expectPrivateStopFailure(companyId, `/api/heartbeat-runs/${selected}/cancel${suffix}`, { marker });
    expect(await runStatus(selected!)).toBe("cancelled");
    expect(await runStatus(sibling!)).toBe("running");
  }, 90_000);

  it("a failed read of the agent's runs keeps database text out of the Pause log and answer", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [runId] } = await agentWithRuns(companyId, ["live"]);
    const marker = `PRIVATE-MARKER-${runId}`;
    // Only this connection sees the view. PostgreSQL names the invalid value when Stop reads the row.
    const reader = createDb(temporary!.connectionString, { maxConnections: 1 });
    try {
      await reader.execute(sql.raw(`create temporary view heartbeat_runs as select * from public.heartbeat_runs
        where case when id = '${runId}' then ('PRIVATE-MARKER-' || id::text)::boolean else true end`));
      await expectPrivateStopFailure(companyId, `/api/agents/${agentId}/pause`, { marker }, reader);
      expect(await pausedRecords(companyId, agentId)).toHaveLength(1);
      expect(await runStatus(runId!)).toBe("running");
    } finally {
      await reader.$client.end();
    }
  }, 90_000);

  /** The server's own logger, writing to a capturing destination while `work` runs. */
  async function captureServerLog(work: (lines: string[]) => Promise<void>) {
    const lines: string[] = [];
    const streamSym = pino.symbols.streamSym as unknown as keyof typeof logger;
    const destination = logger[streamSym];
    (logger as unknown as Record<symbol, unknown>)[streamSym as symbol] = { write: (line: string) => { lines.push(line); } };
    try {
      await work(lines);
    } finally {
      (logger as unknown as Record<symbol, unknown>)[streamSym as symbol] = destination;
    }
    return lines;
  }

  // The server's own logger and request logger, writing to a capturing destination.
  async function expectPrivateStopFailure(companyId: string, path: string, privateValues: Record<string, string>, database = db) {
    await captureServerLog(async lines => {
      const app = express(); app.use(createHttpLogger(logger)); app.use(express.json());
      app.use((req, _res, next) => { req.actor = { type: "board", userId: "board", source: "local_implicit", isInstanceAdmin: true, companyIds: [companyId] } as never; next(); });
      app.use("/api", agentRoutes(database)); app.use(errorHandler);
      const response = await request(app).post(path);
      expect(response.status).toBe(500);
      expect(lines.some(line => line.includes(`${path.split("?")[0]} 500`))).toBe(true);
      for (const [label, value] of Object.entries(privateValues)) {
        expect(response.text).not.toContain(value);
        expect.soft(lines.some(line => line.includes(value)), `request log contains ${label}`).toBe(false);
      }
      expect(response.body).toEqual({ error: "Internal server error" });
    });
  }

  // After a task drain, dispatch visits a terminated agent's queued run and stops the agent's runs, outside any
  // request. The server logs that pass's failure with its own logger; no HTTP policy runs there.
  it("a background dispatch that stops a terminated agent's runs keeps a failed Stop's private text out of the server log", async () => {
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    const companyId = await newCompany();
    const { agentId, runIds: [brokenRunId] } = await agentWithRuns(companyId, ["live"], "terminated");
    await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId, agentId, status: "queued", invocationSource: "on_demand",
      contextSnapshot: {} });
    const marker = `PRIVATE-MARKER-${randomUUID()}`;
    await db.update(heartbeatRuns).set({ resultJson: { summary: `comment ${marker}` } }).where(eq(heartbeatRuns.id, brokenRunId!));
    await failUpdatesOf("heartbeat_runs", brokenRunId!, `refused ${marker}`);

    const lines = await captureServerLog(async () => {
      // The server's catch after a task drain ends (index.ts), unchanged.
      await heartbeatService(db).resumeQueuedRunsAfterDrain({ companyId }).catch(err => {
        logger.error({ err }, "failed to resume queued work after task drain expiry");
      });
    });

    expect(await runStatus(brokenRunId!)).toBe("running");
    expect(lines.some(line => line.includes("failed to resume queued work after task drain expiry"))).toBe(true);
    expect(lines.some(line => line.includes(marker)), "server log contains the private marker").toBe(false);
  }, 90_000);

  // Across processes, the Board terminates an agent whose native run another controller owns. That owner is responsive:
  // it acknowledges the Stop. The retirement answers 200 and is recorded once, as Paperclip's own terminate does.
  it("a Board Terminate whose run owner acknowledges the Stop answers 200 and records agent.terminated once", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [ownedRunId, liveRunId] } = await agentWithRuns(companyId, ["pending", "live"]);

    const owner = ownerAcknowledgesStop(ownedRunId!);
    const terminate = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/terminate`);
    await owner();

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(await terminatedRecords(companyId, agentId)).toHaveLength(1);
    expect({ status: terminate.status, body: terminate.body }).toMatchObject({ status: 200, body: { id: agentId, status: "terminated" } });
  }, 90_000);

  // The owner stays silent: its Stop is recorded on the run for it to honour later. The committed retirement is
  // recorded once, naming that run, and the answer says the Stop is pending; it is not reported as a failed retirement.
  it("a Board Terminate whose run owner stays silent records agent.terminated once and answers that the Stop is pending", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [silentRunId, liveRunId] } = await agentWithRuns(companyId, ["pending", "live"]);

    const terminate = await request(pauseApp(companyId)).post(`/api/agents/${agentId}/terminate`);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(await runStatus(silentRunId!)).toBe("running");
    const records = await terminatedRecords(companyId, agentId);
    expect(records).toHaveLength(1);
    expect(records[0]!.details).toMatchObject({ cancellation: { state: "stop_pending", runIds: [silentRunId] } });
    expect({ status: terminate.status, body: terminate.body }).toMatchObject({ status: 202,
      body: { id: agentId, status: "terminated", stop: { state: "pending" } } });
  }, 90_000);

  it("a failed queued wake cancellation keeps database text out of the termination log and answer", async () => {
    const companyId = await newCompany();
    const { agentId } = await agentWithRuns(companyId, []);
    const wakeId = randomUUID();
    const marker = `PRIVATE-MARKER-${randomUUID()}`;
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", status: "queued",
      payload: { message: marker } });
    await failUpdatesOf("agent_wakeup_requests", wakeId, `refused ${marker}`, "new.status = 'cancelled'");

    // The driver binds the wake id and PostgreSQL names the private text in its refusal.
    await expectPrivateStopFailure(companyId, `/api/agents/${agentId}/terminate`, { marker, wakeId });
  }, 90_000);

  it("terminating an agent stops its other run when one run's Stop fails, and throws that failure", async () => {
    const companyId = await newCompany();
    const { agentId, runIds: [heldRunId, liveRunId] } = await agentWithRuns(companyId, ["held", "live"], "terminated");

    const stop = await heartbeatService(db).cancelInvocationsForAgents([agentId], "Agent terminated")
      .then(() => null, (error: unknown) => error);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(await runStatus(heldRunId!)).toBe("running");
    expect(stop).toBeInstanceOf(NativeRunnerOwnershipUnverifiedError);
  }, 90_000);

  // Starting the next run can sweep the terminated agent's runs again. Whichever run was read first,
  // the caller gets the held run's original failure, not a failure attributed to the run that stopped.
  it("terminating an agent keeps the ownership error when another run's Stop starts the agent's next run", async () => {
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    const companyId = await newCompany();
    const { agentId, runIds: [liveRunId, heldRunId] } = await agentWithRuns(companyId, ["live", "held"], "terminated");

    const stop = await heartbeatService(db).cancelInvocationsForAgents([agentId], "Agent terminated")
      .then(() => null, (error: unknown) => error);

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    expect(await runStatus(heldRunId!)).toBe("running");
    expect(stop).toBeInstanceOf(NativeRunnerOwnershipUnverifiedError);
  }, 90_000);

  // Only a Pause records its native Stops without waiting; a terminate waits for the owner as Paperclip's Stop does.
  it("terminating an agent whose native Stop stays pending still answers native_stop_pending for that run", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const companyId = await newCompany();
    const { agentId, runIds: [pendingRunId, liveRunId] } = await agentWithRuns(companyId, ["pending", "live"], "terminated");

    const startedAt = Date.now();
    const stop = await heartbeatService(db).cancelInvocationsForAgents([agentId], "Agent terminated")
      .then(() => null, (error: unknown) => error);
    const elapsedMs = Date.now() - startedAt;

    expect(await runStatus(liveRunId!)).toBe("cancelled");
    // Still the 409 native_stop_pending that terminate answers with 202.
    expect(stop).toMatchObject({ status: 409, details: { code: "native_stop_pending", runId: pendingRunId } });
    expect(elapsedMs).toBeGreaterThanOrEqual(19_000);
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
      .then(() => null, (error: unknown) => error);

    expect(await runStatus(first.runIds[1]!)).toBe("cancelled");
    expect(await runStatus(second.runIds[0]!)).toBe("cancelled");
    expect(await runStatus(first.runIds[0]!)).toBe("running");
    const wakes = await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(inArray(agentWakeupRequests.id, wakeIds));
    expect(wakes.map(wake => wake.status)).toEqual(["cancelled", "cancelled"]);
    expect(stop).toBeInstanceOf(Error);
  }, 90_000);
});
