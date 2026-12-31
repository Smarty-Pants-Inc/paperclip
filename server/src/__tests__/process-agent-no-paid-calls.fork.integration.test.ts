import { spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { eq, sql, type SQL } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, authUsers, boardApiKeys, companies, costEvents, heartbeatRuns, instanceSettings, instanceUserRoles } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { costRoutes } from "../routes/costs.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { issueRoutes } from "../routes/issues.js";
import { projectRoutes } from "../routes/projects.js";
import { routineRoutes } from "../routes/routines.js";
import { secretRoutes } from "../routes/secrets.js";
import { flushBudgetEvaluationWorkPage } from "../services/budgets.js";
import { heartbeatService } from "../services/heartbeat.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

/**
 * A script agent on a timer that calls no model used to leave one "unpriced, unknown billing" charge per run, and a
 * budget with the default policy stopped on it. The mark in the process agent's own settings records a known zero,
 * for runs that start while the instance's `enableWorkCosting` setting is on. Every case also runs with that setting off,
 * where each run, total and budget must be what they are without the feature.
 * Everything here goes through the board's and the agent's own HTTP routes; the scripts are real child processes.
 */
describeEmbeddedPostgres("a script agent marked as making no paid calls", () => {
  const pg = useEmbeddedPostgres("process-agent-no-paid-calls-");
  const KNOWN_ZERO = { billingType: "fixed", costStatus: "reported", costCents: 0, inputTokens: 0, cachedInputTokens: 0, outputTokens: 0 };
  const UNPRICED = { ...KNOWN_ZERO, billingType: "unknown", costStatus: "unpriced" };
  const savedEnv: Record<string, string | undefined> = {};
  const setEnv = (key: string, value: string) => {
    savedEnv[key] ??= process.env[key];
    process.env[key] = value;
  };
  let server: Server, hook: Server;
  let hookUrl: string;
  let scriptReady = Promise.withResolvers<number>();
  let feedMode = Promise.withResolvers<string | null>();

  beforeAll(async () => {
    setEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    const app = express();
    app.use(express.json());
    // The long-running script reports here that it has started.
    app.post("/script-ready", (req, res) => { scriptReady.resolve(req.body.pid); res.json({}); });
    // The script that reads its environment reports here what it found.
    app.post("/feed-mode", (req, res) => { feedMode.resolve(req.body.mode ?? null); res.json({}); });
    app.use(actorMiddleware(pg.db, { deploymentMode: "authenticated" }));
    app.use("/api", agentRoutes(pg.db, {}));
    app.use("/api", approvalRoutes(pg.db));
    app.use("/api", costRoutes(pg.db));
    app.use("/api", issueRoutes(pg.db, {} as never));
    app.use("/api", projectRoutes(pg.db));
    app.use("/api", routineRoutes(pg.db));
    app.use("/api", secretRoutes(pg.db));
    app.use("/api", instanceSettingsRoutes(pg.db));
    app.use(errorHandler);
    const listen = async (target: Server) => {
      await once(target.listen(0, "127.0.0.1"), "listening");
      return `http://127.0.0.1:${(target.address() as AddressInfo).port}`;
    };
    server = createServer(app);
    setEnv("PAPERCLIP_API_URL", await listen(server));
    hook = createServer((req, res) => { req.resume(); res.end("{}"); });
    hookUrl = await listen(hook);
    setEnv("PAPERCLIP_HTTP_ADAPTER_PRIVATE_ENDPOINT_ALLOWLIST", hookUrl);
  }, 60_000);

  afterAll(async () => {
    for (const target of [server, hook]) {
      target?.closeAllConnections();
      if (target?.listening) await once(target.close(), "close");
    }
    for (const [key, value] of Object.entries(savedEnv)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });

  async function signIn(userId: string) {
    const key = `board-${randomUUID()}`;
    await pg.db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await pg.db.insert(boardApiKeys).values({ userId, name: "Board", keyHash: createHash("sha256").update(key).digest("hex") });
    return (method: "get" | "post" | "patch" | "delete", path: string, body?: unknown) =>
      request(server)[method](`/api${path}`).set("authorization", `Bearer ${key}`).send(body as object);
  }

  let admin: Awaited<ReturnType<typeof signIn>>;
  beforeAll(async () => {
    const userId = `admin-${randomUUID()}`;
    await pg.db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
    admin = await signIn(userId);
  });
  // A server without the setting refuses the request; the cases then show what that server records.
  const workCosting = (enableWorkCosting: boolean) => admin("patch", "/instance/settings/experimental", { enableWorkCosting });

  async function board() {
    const { companyId, userId } = await seedCompanyWithBoardAccess(pg.db, "No paid calls");
    const send = await signIn(userId);
    const call = async (...[method, path, body]: Parameters<typeof send>) => {
      const response = await send(method, path, body);
      expect(response.status, `${method} ${path}: ${JSON.stringify(response.body)}`).toBeLessThan(300);
      return response.body;
    };
    const costs = (path: string) => call("get", `/companies/${companyId}/costs/${path}`);
    const settle = async () => {
      await drainHeartbeatRunsToQuiescence(pg.db, heartbeatService(pg.db));
      await flushBudgetEvaluationWorkPage(pg.db, { companyId });
    };
    return {
      companyId, send, call, costs, settle,
      /** An agent whose setup is already done. Its mark, runs, budget and costs all go through the routes. */
      hire: async (adapterType: string, adapterConfig: Record<string, unknown>) => {
        const id = randomUUID();
        await pg.db.insert(agents).values({ id, companyId, name: `Timer ${id}`, role: "engineer", status: "idle", adapterType, adapterConfig, runtimeConfig: {} });
        return id;
      },
      /** Whoever turns the mark on names the settings that it is said of, as the agent's page does. */
      mark: async (agentId: string, noPaidCalls: boolean) => call("patch", `/agents/${agentId}`, { noPaidCalls,
        ...(noPaidCalls ? { expectedConfigurationRevision: (await call("get", `/agents/${agentId}/configuration`)).configurationRevision } : {}) }),
      start: (agentId: string) => call("post", `/agents/${agentId}/heartbeat/invoke`, {}),
      run: async function (agentId: string) { const { id } = await this.start(agentId); await settle(); return id as string; },
      budget: (agentId: string) => call("post", `/companies/${companyId}/budgets/policies`,
        { scopeType: "agent", scopeId: agentId, amount: 5_000, windowKind: "calendar_month_utc" }),
      faults: async () => {
        const [summary, quality] = await Promise.all([costs("summary"), costs("data-quality")]);
        return { unpriced: summary.unpricedEventCount, unknownBilling: summary.unknownBillingEventCount, pending: summary.pendingRunCount,
          events: quality.events.map((event: { reason: string }) => event.reason), runs: quality.runs };
      },
    };
  }

  const NO_FAULTS = { unpriced: 0, unknownBilling: 0, pending: 0, events: [], runs: [] };
  const ONE_FAULT = { unpriced: 1, unknownBilling: 1, pending: 0, events: ["unknown_billing"], runs: [] };
  const node = (script: string) => ({ command: process.execPath, args: ["-e", script], graceSec: 1 });
  const charges = (runId: string) => pg.db.select().from(costEvents).where(eq(costEvents.heartbeatRunId, runId)).orderBy(costEvents.costCents);
  const runStatus = async (runId: string) => (await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status;
  const HANGS = "fetch(process.env.PAPERCLIP_API_URL+'/script-ready',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({pid:process.pid})});setInterval(()=>{},1000)";

  async function expectRefused(b: Awaited<ReturnType<typeof board>>, agentId: string) {
    const next = await b.send("post", `/agents/${agentId}/heartbeat/invoke`, {});
    expect(next.status).toBe(409);
    expect(next.body.error).toBe("Agent cannot start work because recorded usage has no reliable price.");
  }

  it("is a setting that is off until an instance admin turns it on", async () => {
    const path = "/instance/settings/experimental";
    const { send } = await board();
    expect((await admin("get", path)).body.enableWorkCosting).toBe(false);
    expect((await send("patch", path, { enableWorkCosting: true })).status).toBe(403);
    expect((await admin("get", path)).body.enableWorkCosting).toBe(false);
    expect((await workCosting(true)).body.enableWorkCosting).toBe(true);
    expect((await workCosting(false)).body.enableWorkCosting).toBe(false);
  }, 60_000);

  it.each([
    ["an unrelated save", { enableSmokeLab: true }, {}],
    ["a Cloud settings manager who sends the switch back unchanged", { enableWorkCosting: true },
      { source: "cloud_tenant", isInstanceAdmin: false, canManageExperimentalSettings: true }],
  ])("stays off when %s was read before an admin turned it off and is written after", async (_name, body, actor) => {
    await workCosting(true);
    const saver = express();
    saver.use(express.json());
    saver.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: "saver", companyIds: [], isInstanceAdmin: true, ...actor } as typeof req.actor; next(); });
    saver.use("/api", instanceSettingsRoutes(pg.db));
    saver.use(errorHandler);
    let saved!: Promise<request.Response>;
    await pg.db.transaction(async tx => {
      const [row] = await tx.select().from(instanceSettings).for("update");
      saved = request(saver).patch("/api/instance/settings/experimental").send(body).then(response => response);
      // The save has read the settings and waits for the row.
      await vi.waitFor(async () => {
        const waiting = await pg.db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock' and query ilike '%instance_settings%'`);
        expect(waiting.length).toBeGreaterThan(0);
      }, { timeout: 20_000 });
      const { workCostingEnabledAt: _since, ...rest } = row!.experimental as Record<string, unknown>;
      await tx.update(instanceSettings).set({ experimental: { ...rest, enableWorkCosting: false } });
    });
    expect((await saved).status).toBe(200);
    const now = (await admin("get", "/instance/settings/experimental")).body;
    expect(now.enableWorkCosting).toBe(false);
    expect(now).not.toHaveProperty("workCostingEnabledAt");
  }, 60_000);

  it.each([[false, UNPRICED], [true, KNOWN_ZERO]])("keeps the setting a run started with (%s) when it changes during the run", async (atStart, recorded) => {
    const b = await board();
    const agentId = await b.hire("process", { ...node(HANGS), timeoutSec: 2 });
    await b.mark(agentId, true);
    await workCosting(atStart);
    scriptReady = Promise.withResolvers();
    const { id: runId } = await b.start(agentId);
    await scriptReady.promise;
    await workCosting(!atStart);
    await b.settle();
    expect(await runStatus(runId)).toBe("timed_out");
    expect(await charges(runId)).toMatchObject([recorded]);
    // Turned on again, the report knows that nothing is missing for a run that had the mark, whatever the switch said at its end.
    await workCosting(true);
    expect(await b.costs("list-price")).toMatchObject([{ eventCount: 1, listPriceCents: null,
      withoutListPriceEventCount: atStart ? 0 : 1, noPaidCallEventCount: atStart ? 1 : 0 }]);
  }, 60_000);

  /** Holds a lock until it is released, as a slow save or a busy database does. */
  async function hold(statement: SQL) {
    const held = Promise.withResolvers<void>(), released = Promise.withResolvers<void>();
    const done = pg.db.transaction(async tx => { await tx.execute(statement); held.resolve(); await released.promise; });
    await Promise.race([held.promise, done]);
    return async () => { released.resolve(); await done; };
  }
  const waitsFor = (query: string) => vi.waitFor(async () => {
    expect(await pg.db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock' and query ilike ${`%${query}%`}`)).not.toHaveLength(0);
  }, { timeout: 20_000 });

  it("does not cover a run that started while the save that turns it on was still waiting", async () => {
    const b = await board();
    const agentId = await b.hire("process", node("console.log('checked')"));
    await b.mark(agentId, true);
    await workCosting(false);
    // Every write that gives the switch its time waits here, so nothing that started before that write is done may be covered.
    await pg.db.execute(sql`create function wait_with_the_time() returns trigger language plpgsql as $$ begin
      if new.experimental ? 'workCostingEnabledAt' then perform pg_advisory_xact_lock(27193); end if; return new; end $$`);
    await pg.db.execute(sql`create trigger wait_with_the_time before update on instance_settings for each row execute function wait_with_the_time()`);
    const releaseSettings = await hold(sql`select pg_advisory_xact_lock(27193)`);
    const saving = workCosting(true).then(response => response);
    await waitsFor("instance_settings");
    // The run starts now, and its script only after the save.
    const releaseLaunch = await hold(sql`lock table environment_leases in access exclusive mode`);
    const { id: runId } = await b.start(agentId);
    await waitsFor("environment_leases");
    expect(await runStatus(runId)).toBe("running");
    await releaseSettings();
    expect((await saving).body).toMatchObject({ enableWorkCosting: true, workCostingEnabledAt: expect.any(String) });
    await releaseLaunch();
    await b.settle();
    expect(await charges(runId)).toMatchObject([UNPRICED]);
    expect(await charges(await b.run(agentId))).toMatchObject([KNOWN_ZERO]);
    await pg.db.execute(sql`drop trigger wait_with_the_time on instance_settings`);
  }, 60_000);

  it("covers a run that another wake joins in the moment it starts", async () => {
    const b = await board();
    const agentId = await b.hire("process", node("console.log('checked')"));
    await b.mark(agentId, true);
    await workCosting(true);
    await b.call("patch", `/agents/${agentId}`, { runtimeConfig: { heartbeat: { enabled: true, intervalSec: 3_600 } } });
    // A wake waits in the queue. The next one reads that run, then the run is claimed, and only then the wake writes its context.
    const runId = randomUUID(), context = { source: "scheduler", reason: "interval_elapsed" };
    await pg.db.insert(heartbeatRuns).values({ id: runId, companyId: b.companyId, agentId, invocationSource: "timer", triggerDetail: "system",
      status: "queued", contextSnapshot: context });
    await pg.db.execute(sql`create function hold_the_claim() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock_shared(28966); return new; end $$`);
    await pg.db.execute(sql`create trigger hold_the_claim before update on heartbeat_runs for each row when (old.status = 'queued' and new.status = 'running') execute function hold_the_claim()`);
    const release = await hold(sql`select pg_advisory_xact_lock(28966)`);
    const waiting = (count: number) => vi.waitFor(async () => {
      expect((await pg.db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock'`)).length).toBeGreaterThanOrEqual(count);
    }, { timeout: 20_000 });
    const work: Promise<unknown>[] = [];
    try {
      work.push(heartbeatService(pg.db).resumeQueuedRuns());
      await waiting(1);
      // What the server's timer calls.
      work.push(heartbeatService(pg.db).wakeup(agentId, { source: "timer", triggerDetail: "system", reason: "heartbeat_timer", contextSnapshot: context }));
      await waiting(2);
    } finally {
      await release();
      await Promise.all(work);
      await b.settle();
      await pg.db.execute(sql`drop trigger hold_the_claim on heartbeat_runs`);
    }
    const [run] = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run).toMatchObject({ status: "succeeded", contextSnapshot: { workCostingTurn: expect.any(String) } });
    expect(await charges(runId)).toMatchObject([KNOWN_ZERO]);
  }, 60_000);

  it("is on with its time after other settings were saved in the same moment", async () => {
    const path = "/instance/settings/experimental";
    for (let round = 0; round < 5; round += 1) {
      await workCosting(false);
      const saves = await Promise.all([workCosting(true), ...[true, false, true].map(enableSmokeLab => admin("patch", path, { enableSmokeLab }))]);
      expect(saves.map(save => save.status)).toEqual([200, 200, 200, 200]);
      expect((await admin("get", path)).body).toMatchObject({ enableWorkCosting: true, workCostingEnabledAt: expect.any(String) });
    }
  }, 60_000);

  describe.each([["on", true], ["off", false]])("with work costing %s", (_mode, on) => {
    beforeEach(async () => { await workCosting(on); });

    it.each([
      ["succeeded", node("console.log('checked')")],
      ["failed", node("process.exit(3)")],
      ["timed_out", { ...node(HANGS), timeoutSec: 1 }],
      ["cancelled", node(HANGS)],
    ])("records a marked agent's %s run", async (status, config) => {
      const b = await board();
      const agentId = await b.hire("process", config);
      await b.mark(agentId, true);
      scriptReady = Promise.withResolvers();
      const { id: runId } = await b.start(agentId);
      if (status === "cancelled") {
        await scriptReady.promise;
        await b.call("post", `/heartbeat-runs/${runId}/cancel`, {});
      }
      await b.settle();
      expect(await runStatus(runId)).toBe(status);
      const recorded = await charges(runId);
      // Without the mark a cancelled run is a zero of unknown billing, or unpriced if the script's result was still saved in
      // time. Today's server does either.
      const priced = !on && status === "cancelled" && recorded[0]?.costStatus === "reported";
      expect.soft(recorded).toMatchObject([on ? KNOWN_ZERO : priced ? { ...UNPRICED, costStatus: "reported" } : UNPRICED]);
      expect.soft(await b.faults()).toEqual(on ? NO_FAULTS : { ...ONE_FAULT, unpriced: priced ? 0 : 1 });
      expect.soft((await b.call("get", `/companies/${b.companyId}/accounting/inspect`)).findings).toEqual([]);
      if (on) expect.soft(await b.costs("list-price")).toMatchObject([{ eventCount: 1, withoutListPriceEventCount: 0, noPaidCallEventCount: 1 }]);
    }, 60_000);

    it("records a marked agent's run whose server was killed", async () => {
      const b = await board();
      const agentId = await b.hire("process", node(HANGS));
      await b.mark(agentId, true);
      scriptReady = Promise.withResolvers();
      // Another server process owns the run and dies with it.
      const owner = spawn(process.execPath, ["--import", "tsx", "--input-type=module", "-e", `
        const { createDb } = await import("@paperclipai/db");
        const { heartbeatService } = await import(${JSON.stringify(new URL("../services/heartbeat.ts", import.meta.url).href)});
        await heartbeatService(createDb(${JSON.stringify(pg.connectionString)})).wakeup(${JSON.stringify(agentId)}, { source: "on_demand", triggerDetail: "manual" });
        setInterval(() => {}, 1000);
      `], { cwd: new URL("../..", import.meta.url), stdio: "inherit" });
      const exited = once(owner, "exit");
      try {
        process.kill(await Promise.race([scriptReady.promise, exited.then(() => { throw new Error("the owning server exited early"); })]), "SIGKILL");
      } finally {
        owner.kill("SIGKILL");
        await exited;
      }
      const heartbeat = heartbeatService(pg.db);
      await heartbeat.reapOrphanedRuns();
      await b.settle();
      const [run] = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(heartbeatRuns.createdAt);
      expect(run!.status, JSON.stringify(run!.error)).toBe("failed");
      await b.call("post", `/companies/${b.companyId}/costs/retry-accounting`, { runId: run!.id });
      // Without the mark its receipt never arrives, so the run stays without a charge.
      expect(await charges(run!.id)).toMatchObject(on ? [KNOWN_ZERO] : []);
      expect(await b.faults()).toMatchObject(on ? NO_FAULTS : { ...NO_FAULTS, pending: 1, runs: [{ runId: run!.id, reason: "waiting_for_receipt" }] });
      if (on) for (const row of await b.costs("list-price")) expect(row).toMatchObject({ withoutListPriceEventCount: 0, noPaidCallEventCount: row.eventCount });
      // A hang guard only: the owning process loads the whole server, and a first load took over two minutes on 8 cores.
    }, 600_000);

    it(`${on ? "lets the next run start" : "stops the next run"} under a budget made with the defaults`, async () => {
      const b = await board();
      const agentId = await b.hire("process", node("console.log('checked')"));
      await b.mark(agentId, true);
      expect(await b.budget(agentId)).toMatchObject({ unpricedUsagePolicy: "block", hardStopEnabled: true });
      expect(await runStatus(await b.run(agentId))).toBe("succeeded");
      const { policies } = await b.call("get", `/companies/${b.companyId}/budgets/overview`);
      expect.soft(policies).toMatchObject([on ? { status: "ok", paused: false, unpricedEventCount: 0, unpricedUsageBlocked: false }
        : { status: "hard_stop", paused: true, unpricedEventCount: 1, unpricedUsageBlocked: true }]);
      if (on) expect(await runStatus(await b.run(agentId))).toBe("succeeded");
      else await expectRefused(b, agentId);
    }, 60_000);

    it("keeps a cost the script reports itself, priced or not", async () => {
      const b = await board();
      const report = (cost: object) => `await fetch(\`\${process.env.PAPERCLIP_API_URL}/api/companies/\${process.env.PAPERCLIP_COMPANY_ID}/cost-events\`,{method:'POST',
        headers:{'content-type':'application/json',authorization:'Bearer '+process.env.PAPERCLIP_API_KEY},body:JSON.stringify({agentId:process.env.PAPERCLIP_AGENT_ID,
        heartbeatRunId:process.env.PAPERCLIP_RUN_ID,provider:'example',model:'example-model',billingType:'metered_api',occurredAt:new Date().toISOString(),...${JSON.stringify(cost)}})})
        .then(r=>{if(!r.ok)process.exit(4)});`;
      const agentId = await b.hire("process", { command: process.execPath, args: ["--input-type=module", "-e",
        report({ costCents: 125, inputTokens: 10 }) + report({ costCents: 0, costStatus: "unpriced", inputTokens: 7 })] });
      await b.mark(agentId, true);
      const runId = await b.run(agentId);
      expect(await runStatus(runId)).toBe("succeeded");
      const recorded = await charges(runId);
      expect(recorded).toHaveLength(3);
      expect(recorded).toEqual(expect.arrayContaining([
        expect.objectContaining(on ? KNOWN_ZERO : UNPRICED),
        expect.objectContaining({ billingType: "metered_api", costStatus: "reported", costCents: 125, inputTokens: 10 }),
        expect.objectContaining({ billingType: "metered_api", costStatus: "unpriced", costCents: 0, inputTokens: 7 }),
      ]));
      expect(await b.costs("summary")).toMatchObject({ spendCents: 125, unpricedEventCount: on ? 1 : 2 });
      // At list price nothing is missing for the script itself. What it reported has a price or not, and no list price.
      if (on) expect((await b.costs("list-price")).map((row: Record<string, unknown>) => [row.model, row.eventCount, row.withoutListPriceEventCount, row.noPaidCallEventCount]))
        .toEqual(expect.arrayContaining([["unknown", 1, 0, 1], ["example-model", 2, 2, 0]]));
      if (on) {
        // A person finds that the script did cost something. Then its list price is missing.
        const known = recorded.find(event => event.billingType === "fixed")!;
        await b.call("post", `/companies/${b.companyId}/accounting/events/${known.id}/adjustments`, { idempotencyKey: randomUUID(), expectedCents: "0",
          correctedCents: "7", reason: "Checked against the bill", pricing: { source: "operator" } });
        expect(await b.costs("list-price")).toEqual(expect.arrayContaining([expect.objectContaining({ model: "unknown", withoutListPriceEventCount: 1, noPaidCallEventCount: 0 })]));
      }
    }, 60_000);

    it.each([["no mark", undefined], ["the mark off", false], ["a mark in the settings themselves", true]])(
      "control: with %s a script's run stays unpriced and its budget stops the next run", async (_name, value) => {
        const b = await board();
        const agentId = await b.hire("process", node("console.log('checked')"));
        if (value === false) await b.mark(agentId, false);
        // A program that saves the settings can't bring it: neither true nor the name of a script.
        if (value === true) for (const callsNoModel of [true, "0".repeat(64)]) await b.call("patch", `/agents/${agentId}`, { adapterConfig: { callsNoModel } });
        await b.budget(agentId);
        const runId = await b.run(agentId);
        expect(await runStatus(runId)).toBe("succeeded");
        expect(await charges(runId)).toMatchObject([UNPRICED]);
        expect(await b.faults()).toEqual(ONE_FAULT);
        if (on) expect(await b.costs("list-price")).toMatchObject([{ eventCount: 1, listPriceCents: null, withoutListPriceEventCount: 1, noPaidCallEventCount: 0 }]);
        await expectRefused(b, agentId);
      }, 60_000);

    it("control: the mark on an agent that is not a script agent does nothing", async () => {
      const b = await board();
      const agentId = await b.hire("http", { url: hookUrl });
      const { configurationRevision } = await b.call("get", `/agents/${agentId}/configuration`);
      expect((await b.send("patch", `/agents/${agentId}`, { noPaidCalls: true, expectedConfigurationRevision: configurationRevision })).status).toBe(422);
      const runId = await b.run(agentId);
      expect(await runStatus(runId)).toBe("succeeded");
      expect(await charges(runId)).toMatchObject([UNPRICED]);
      expect(await b.faults()).toEqual(ONE_FAULT);
    }, 60_000);

    it.each([
      ["command", { command: "/bin/true" }], ["arguments", { args: ["-e", "console.log('another script')"] }], ["folder", { cwd: "/tmp" }],
      ["environment", { env: { FEED_MODE: "paid" } }],
    ])("takes the mark off when somebody changes the script's %s, also when the save sends the mark along", async (_name, change) => {
      const b = await board();
      const agentId = await b.hire("process", node("console.log('checked')")), path = `/agents/${agentId}`;
      await b.mark(agentId, true);
      const read = async () => (await b.call("get", path)).adapterConfig;
      const before = await read();
      expect(before.callsNoModel).toEqual(expect.any(String));
      // As the settings form saves it: the whole configuration, with the mark as it was. Twice, as after a lost answer.
      for (let i = 0; i < 2; i += 1) await b.call("patch", path, { adapterConfig: { ...before, ...change }, replaceAdapterConfig: true });
      expect((await read()).callsNoModel).toEqual({ off: expect.any(String) });
      expect(await charges(await b.run(agentId))).toMatchObject([UNPRICED]);
      // The operator says it again, for the script as it is now.
      await b.mark(agentId, true);
      expect(await charges(await b.run(agentId))).toMatchObject([on ? KNOWN_ZERO : UNPRICED]);
      // A change of anything else keeps it.
      await b.call("patch", path, { adapterConfig: { graceSec: 2 } });
      expect((await read()).callsNoModel).toEqual(expect.any(String));
      // The first script comes back, but nobody has said it again.
      await b.call("patch", path, { adapterConfig: before, replaceAdapterConfig: true });
      expect((await read()).callsNoModel).toEqual({ off: expect.any(String) });
    }, 60_000);

    it.each(["read before", "still waiting"])("control: a save of settings that were %s does not bring back a mark that was taken off", async (when) => {
      const b = await board();
      const agentId = await b.hire("process", node("console.log('checked')")), path = `/agents/${agentId}`;
      await b.mark(agentId, true);
      const save = { adapterConfig: { ...(await b.call("get", path)).adapterConfig, graceSec: 2 }, replaceAdapterConfig: true };
      if (when === "read before") {
        await b.mark(agentId, false);
        await b.call("patch", path, save);
      } else {
        let saving!: Promise<unknown>;
        await pg.db.transaction(async tx => {
          await tx.execute(sql`select 1 from agents where id = ${agentId} for update`);
          saving = b.call("patch", path, save);
          await waitsFor("agents");
          await tx.execute(sql`update agents set adapter_config = adapter_config || '{"callsNoModel":{"off":"meanwhile"}}' where id = ${agentId}`);
        });
        await saving;
      }
      expect((await b.call("get", path)).adapterConfig).toMatchObject({ graceSec: 2, callsNoModel: { off: expect.any(String) } });
      expect(await charges(await b.run(agentId))).toMatchObject([UNPRICED]);
    }, 60_000);

    it("takes the mark only for the settings it was said of, when the request comes twice, late, or after somebody took it back", async () => {
      const b = await board();
      const agentId = await b.hire("process", { ...node("console.log('checked')"), env: { FEED_MODE: { type: "plain", value: "local" } } }), path = `/agents/${agentId}`;
      const configuration = () => b.call("get", `${path}/configuration`);
      const say = async () => ({ noPaidCalls: true, expectedConfigurationRevision: (await configuration()).configurationRevision });
      const refused = async (body: object) => (await b.send("patch", path, body)).status;
      expect(await refused({ noPaidCalls: true }), "without a revision").toBe(422);
      expect(await refused({ ...await say(), adapterConfig: { args: [] } }), "together with other settings").toBe(422);
      const late = await say();
      // Both values look the same to whoever reads them.
      await b.call("patch", path, { adapterConfig: { env: { FEED_MODE: { type: "plain", value: "paid" } } } });
      expect((await configuration()).adapterConfig.env.FEED_MODE.value).not.toBe("paid");
      expect(await refused(late), "late").toBe(409);
      const first = await say();
      await b.call("patch", path, first);
      expect(await refused(first), "twice").toBe(409);
      await b.mark(agentId, false);
      expect(await refused(first), "after it was taken back").toBe(409);
      const second = await say();
      await b.call("patch", path, second);
      await b.mark(agentId, false);
      expect(await refused(second), "after it was taken back again").toBe(409);
      expect(await charges(await b.run(agentId))).toMatchObject([UNPRICED]);
      // One that waits for the agent while another save changes the script.
      let saying!: Promise<number>;
      const third = await say();
      await pg.db.transaction(async tx => {
        await tx.execute(sql`select 1 from agents where id = ${agentId} for update`);
        saying = refused(third);
        await waitsFor("agents");
        await tx.execute(sql`update agents set adapter_config = adapter_config || '{"args":["-e","console.log(2)"]}' where id = ${agentId}`);
      });
      expect(await saying, "waiting").toBe(409);
    }, 60_000);

    it("does not cover a run whose script starts after the operator took the mark back", async () => {
      const b = await board();
      const agentId = await b.hire("process", node("console.log('checked')"));
      await b.mark(agentId, true);
      const releaseLaunch = await hold(sql`lock table environment_leases in access exclusive mode`);
      const { id: runId } = await b.start(agentId);
      await waitsFor("environment_leases");
      expect(await runStatus(runId)).toBe("running");
      await b.mark(agentId, false);
      await releaseLaunch();
      await b.settle();
      expect(await runStatus(runId)).toBe("succeeded");
      expect(await charges(runId)).toMatchObject([UNPRICED]);
    }, 60_000);

    it.each(["a secret of its environment is deleted", "its setup is finished"])("refuses an old request to turn the mark on also after %s", async (event) => {
      const b = await board(), draft = event.startsWith("its setup"), name = `Timer ${randomUUID()}`;
      const hire = { name, role: "engineer", adapterType: "process", adapterConfig: { ...node("console.log('checked')"), env: { FEED: { type: "plain", value: "local" } } } };
      const setupId = randomUUID();
      const created = await b.call("post", `/companies/${b.companyId}/agents`, draft ? { ...hire, setupId } : hire), path = `/agents/${created.id}`;
      const configuration = () => b.call("get", `${path}/configuration`);
      const old = { noPaidCalls: true, expectedConfigurationRevision: (await configuration()).configurationRevision };
      await b.call("patch", path, old);
      await b.mark(created.id, false);
      if (draft) {
        await b.call("post", `/companies/${b.companyId}/agent-hires`, { ...hire, appearance: created.appearance, setupAgentId: created.id });
      } else {
        const secret = await b.call("post", `/companies/${b.companyId}/secrets`, { name: `Feed ${randomUUID()}`, value: "made-up" });
        await b.call("patch", path, { adapterConfig: { env: { ...hire.adapterConfig.env, EXTRA: { type: "secret_ref", secretId: secret.id, version: "latest" } } } });
        await b.call("delete", `/secrets/${secret.id}?removeBindings=true`);
        expect((await configuration()).adapterConfig.env).not.toHaveProperty("EXTRA");
      }
      expect((await configuration()).adapterConfig.callsNoModel).toEqual({ off: expect.any(String) });
      expect((await b.send("patch", path, old)).status).toBe(409);
    }, 60_000);

    it("lets only those say it who may change the script's settings, and only when they may", async () => {
      const b = await board();
      const say = async (agentId: string) => (await b.send("patch", `/agents/${agentId}`, { noPaidCalls: true,
        expectedConfigurationRevision: (await b.call("get", `/agents/${agentId}/configuration`)).configurationRevision })).status;
      // Settings with instructions outside the server's own folder belong to an admin of the whole server.
      const outside = await b.hire("process", { ...node("console.log('checked')"), instructionsBundleMode: "external", instructionsRootPath: "/tmp/made-up", instructionsEntryFile: "AGENTS.md" });
      expect(await say(outside)).toBe(403);
      await pg.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, b.companyId));
      const { agent } = await b.call("post", `/companies/${b.companyId}/agent-hires`, { name: `Timer ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: node("console.log('checked')") });
      expect(await say(agent.id)).toBe(409);
      expect((await b.call("get", `/agents/${agent.id}`)).adapterConfig).not.toHaveProperty("callsNoModel");
    }, 60_000);

    it.each<[string, { approval?: boolean; linked?: boolean; draft?: boolean }]>([
      ["a hire", {}], ["a finished setup draft", { draft: true }], ["an approved hire", { approval: true }], ["an approved proposal", { approval: true, linked: false }],
    ])("gives no mark to a new agent: %s", async (_name, { approval = false, linked = true, draft = false }) => {
      const b = await board(), name = `Timer ${randomUUID()}`;
      const model = await b.hire("process", node("console.log('checked')"));
      await b.mark(model, true);
      const copied = (await b.call("get", `/agents/${model}`)).adapterConfig;
      expect(copied.callsNoModel).toEqual(expect.any(String));
      const find = async () => (await pg.db.select().from(agents).where(eq(agents.name, name)))[0]!;
      const hire = (adapterConfig: object) => ({ name, role: "engineer", adapterType: "process", adapterConfig });
      if (approval) {
        await pg.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, b.companyId));
        const { id } = linked ? (await b.call("post", `/companies/${b.companyId}/agent-hires`, hire({ ...copied, callsNoModel: true }))).approval
          : await b.call("post", `/companies/${b.companyId}/approvals`, { type: "hire_agent", payload: hire({ ...copied, callsNoModel: true }) });
        await b.call("post", `/approvals/${id}/request-revision`, {});
        const { payload } = await b.call("get", `/approvals/${id}`);
        await b.call("post", `/approvals/${id}/resubmit`, { payload: { ...payload, adapterConfig: { ...payload.adapterConfig, callsNoModel: true } } });
        await b.call("post", `/approvals/${id}/approve`, {});
      } else if (draft) {
        const setupId = randomUUID();
        await b.call("post", `/companies/${b.companyId}/agents`, { ...hire(copied), setupId });
        await b.call("post", `/companies/${b.companyId}/agent-hires`, { ...hire({ ...copied, callsNoModel: true }), setupAgentId: setupId });
      } else {
        await b.call("post", `/companies/${b.companyId}/agents`, hire({ ...copied, callsNoModel: true }));
      }
      const agent = await find();
      expect(agent).toMatchObject({ adapterType: "process", adapterConfig: { args: copied.args } });
      expect(agent.adapterConfig).not.toHaveProperty("callsNoModel");
      // The mark of one agent does not count for another one, even in its stored settings.
      await pg.db.update(agents).set({ adapterConfig: copied, status: "idle", lifecycleState: "ready", lifecycleHolds: [] }).where(eq(agents.id, agent.id));
      expect(await charges(await b.run(agent.id))).toMatchObject([UNPRICED]);
    }, 60_000);

    it.each([
      ["cannot set the mark", false, { callsNoModel: true, noPaidCalls: true }],
      ["that runs another command does not get the mark", true, node("console.log('another script')")],
      ["that gives the script another environment does not get the mark", true, { env: { FEED_MODE: "paid" } }],
    ])("control: a task %s", async (_name, marked, adapterConfig) => {
      const b = await board();
      const agentId = await b.hire("process", node("console.log('checked')"));
      await b.mark(agentId, marked);
      const issue = await b.call("post", `/companies/${b.companyId}/issues`,
        { title: "Check the feed", status: "todo", assigneeAgentId: agentId, assigneeAdapterOverrides: { adapterConfig } });
      await b.settle();
      const runs = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(heartbeatRuns.createdAt);
      expect(runs[0]).toMatchObject({ status: "succeeded", contextSnapshot: { issueId: issue.id } });
      expect(await charges(runs[0]!.id)).toMatchObject([UNPRICED]);
    }, 60_000);

    it("records every run that a person's message starts", async () => {
      const b = await board();
      const agentId = await b.hire("process", node("console.log('checked')"));
      await b.mark(agentId, true);
      const issue = await b.call("post", `/companies/${b.companyId}/issues`, { title: "Check the feed", status: "todo", assigneeAgentId: agentId });
      await b.settle();
      const { id: messageId } = await b.call("post", `/issues/${issue.id}/comments`, { body: "Please check March too." });
      // The run that takes the message is claimed in a transaction of its own, and a follow-up run can come after it.
      const runs = () => pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
      await vi.waitFor(async () => { expect(JSON.stringify(await runs())).toContain(messageId); }, { timeout: 30_000 });
      await b.settle();
      const started = (await runs()).filter(run => run.startedAt);
      expect(started.length).toBeGreaterThan(1);
      for (const run of started) {
        expect(run.status).toBe("succeeded");
        expect(await charges(run.id), String(run.contextSnapshot?.wakeReason)).toMatchObject([on ? KNOWN_ZERO : UNPRICED]);
        expect(Object.hasOwn(run.contextSnapshot!, "workCostingTurn")).toBe(on);
      }
    }, 60_000);

    it(`gives a run ${on ? "the switch's present turn" : "no turn of the switch"}, whichever way it starts`, async () => {
      // The database itself notes each run in the moment it becomes running, so a way to start that is added later is seen here too.
      await pg.db.execute(sql`create table noted_starts (agent_id uuid, turn_is_right boolean)`);
      await pg.db.execute(sql`create function note_start() returns trigger language plpgsql as $$ begin
        insert into noted_starts values (new.agent_id, new.context_snapshot->>'workCostingTurn' is not distinct from
          (select experimental->>'workCostingEnabledAt' from instance_settings where singleton_key = 'default')); return new; end $$`);
      await pg.db.execute(sql`create trigger note_start after insert or update on heartbeat_runs for each row when (new.status = 'running') execute function note_start()`);
      const b = await board();
      const starts: Record<string, boolean[]> = {};
      /** Starts a new script agent in one way, and keeps for each write of its running runs whether the run had the right turn. */
      const way = async (name: string, begin: (agentId: string) => Promise<unknown>, config: Record<string, unknown> = node("console.log('checked')")) => {
        const agentId = await b.hire("process", config);
        await b.mark(agentId, true);
        const noted = async () => [...await pg.db.execute<{ turn_is_right: boolean }>(sql`select turn_is_right from noted_starts where agent_id = ${agentId}`)].map(row => row.turn_is_right);
        await begin(agentId);
        await vi.waitFor(async () => { expect(await noted(), name).not.toHaveLength(0); }, { timeout: 30_000 });
        await b.settle();
        starts[name] = [...new Set(await noted())];
      };
      // Each with a title of its own: the server answers a second task of the same title with the first one.
      const task = (body: object) => b.call("post", `/companies/${b.companyId}/issues`, { title: `Check feed ${randomUUID()}`, status: "todo", ...body });
      try {
        await way("a new task", assigneeAgentId => task({ assigneeAgentId }));
        await way("a later assignment", async assigneeAgentId => b.call("patch", `/issues/${(await task({})).id}`, { assigneeAgentId }));
        await way("a comment", async assigneeAgentId => {
          const { id } = await task({ assigneeAgentId });
          await b.settle();
          await pg.db.execute(sql`delete from noted_starts where agent_id = ${assigneeAgentId}`);
          await b.call("post", `/issues/${id}/comments`, { body: "Please check March too." });
        });
        await way("a comment while the agent is at work", async assigneeAgentId => {
          scriptReady = Promise.withResolvers();
          const { id } = await task({ assigneeAgentId });
          await scriptReady.promise;
          const { id: messageId } = await b.call("post", `/issues/${id}/comments`, { body: "Please check March too." });
          // It waits for the end of the first run, and then starts one of its own.
          await vi.waitFor(async () => {
            const runs = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, assigneeAgentId));
            expect(runs.filter(run => run.startedAt && JSON.stringify(run.contextSnapshot).includes(messageId))).not.toHaveLength(0);
          }, { timeout: 30_000 });
        }, node(HANGS.replace("setInterval", "setTimeout")));
        await way("a retry of a comment's run", async assigneeAgentId => {
          // It copies the context of the run that failed, which started before the switch was turned.
          await workCosting(!on);
          const { id } = await task({ assigneeAgentId });
          await b.settle();
          const { id: messageId } = await b.call("post", `/issues/${id}/comments`, { body: "Please check March too." });
          await b.settle();
          await workCosting(on);
          const runs = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, assigneeAgentId));
          const failed = runs.find(run => JSON.stringify(run.contextSnapshot).includes(messageId))!;
          await pg.db.execute(sql`delete from noted_starts where agent_id = ${assigneeAgentId}`);
          const heartbeat = heartbeatService(pg.db);
          expect(await heartbeat.scheduleBoundedRetry(failed.id, { now: new Date(), random: () => 0 })).toMatchObject({ outcome: "scheduled" });
          await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 86_400_000));
          await heartbeat.resumeQueuedRuns();
        }, node("process.exit(3)"));
        await way("the start button", agentId => b.start(agentId));
        await way("a routine", async assigneeAgentId => {
          const { id } = await b.call("post", `/companies/${b.companyId}/routines`, { title: "Check the feed", assigneeAgentId });
          await b.call("post", `/routines/${id}/run`, {});
        });
        await way("the timer", async agentId => {
          await b.call("patch", `/agents/${agentId}`, { runtimeConfig: { heartbeat: { enabled: true, intervalSec: 3_600 } } });
          await heartbeatService(pg.db).tickTimers(new Date(Date.now() + 7_200_000));
        });
      } finally {
        await b.settle();
        await pg.db.execute(sql`drop trigger note_start on heartbeat_runs`);
        await pg.db.execute(sql`drop function note_start`);
        await pg.db.execute(sql`drop table noted_starts`);
      }
      expect(starts).toEqual(Object.fromEntries(["a new task", "a later assignment", "a comment", "a comment while the agent is at work", "a retry of a comment's run", "the start button", "a routine", "the timer"].map(name => [name, [true]])));
    }, 120_000);

    it.each(["project", "routine"])("control: a %s that adds to the script's environment does not get the mark", async (source) => {
      const script = "fetch(process.env.PAPERCLIP_API_URL+'/feed-mode',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({mode:process.env.FEED_MODE})})";
      const work = async (extra: object) => {
        const b = await board();
        const agentId = await b.hire("process", node(script));
        await b.mark(agentId, true);
        feedMode = Promise.withResolvers();
        if (source === "project") {
          const { id: projectId } = await b.call("post", `/companies/${b.companyId}/projects`, { name: "Feeds", ...extra });
          await b.call("post", `/companies/${b.companyId}/issues`, { title: "Check the feed", status: "todo", assigneeAgentId: agentId, projectId });
        } else {
          const { id } = await b.call("post", `/companies/${b.companyId}/routines`, { title: "Check the feed", assigneeAgentId: agentId, ...extra });
          await b.call("post", `/routines/${id}/run`, {});
        }
        const mode = await feedMode.promise;
        await b.settle();
        const [run] = await pg.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)).orderBy(heartbeatRuns.createdAt);
        return { mode, charges: await charges(run!.id) };
      };
      expect(await work({ env: { FEED_MODE: { type: "plain", value: "paid" } } })).toMatchObject({ mode: "paid", charges: [UNPRICED] });
      // The same work without the added variable keeps the mark.
      expect(await work({})).toMatchObject({ mode: null, charges: [on ? KNOWN_ZERO : UNPRICED] });
    }, 60_000);
  });
});
