import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships,
  createDb, heartbeatRuns, issues, type Db,
} from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
import { projectCompanyHolds } from "../modules/agent-lifecycle/adapters/company-policy.js";
import { createLifecycleStore } from "../modules/agent-lifecycle/adapters/postgres.js";
import { createLifecycleWorker } from "../modules/agent-lifecycle/application/worker.js";
import { createAgentLifecycle, createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { companyService } from "../services/companies.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";

describe("assigned work across an agent pause", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let lifecycle: ReturnType<typeof createAgentLifecycle>;
  let driver: ReturnType<typeof createLifecycleDriver>;
  const adapterType = "process";
  const stopOnEntry = new Set<string>();
  const dispatched: string[] = [];
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("assignment-pause-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "assignment-pause-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    lifecycle = createAgentLifecycle(db);
    driver = createLifecycleDriver(db, createPluginWorkerManager());
    for (const type of [adapterType, "codex_local"]) registerServerAdapter({
      type, supportsLocalAgentJwt: false,
      execute: async input => {
        const issueId = String(input.context.issueId);
        if (stopOnEntry.delete(issueId)) {
          await heartbeat.cancelRun(input.runId, "Stop this task", { resultJson: { cancelledByActorType: "user" } });
          return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
        }
        dispatched.push(issueId);
        await issueService(db).addComment(issueId, "Samples sorted.", { agentId: input.agent.id, runId: input.runId });
        await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({ adapterType, status: "pass", checks: [], testedAt: new Date().toISOString() }),
    });

    // A statement trigger waits BEFORE the execution-start gate locks the agent.
    // The actual Pause can then commit first. No sleeps or fabricated runs/wakes.
    await db.execute(sql`create function wait_at_start() returns trigger language plpgsql as $$
      begin
        if current_query() ilike '%"status" not in%' then
          perform pg_advisory_xact_lock(76214);
        end if;
        return null;
      end $$`);
    await db.execute(sql`create trigger wait_at_start before update of status on agents
      for each statement execute function wait_at_start()`);
  }, 240_000);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    unregisterServerAdapter("codex_local");
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function fixture(pauseFirst = false, type = adapterType) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board user", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Test company", issuePrefix: `P${companyId.slice(0, 6)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assignee", adapterType: type, adapterConfig: {}, lifecycleRequiredPluginIds: [] });
    if (pauseFirst) await lifecycle.pauseAgent(agentId);
    await db.insert(issues).values({ id: issueId, companyId, title: "Sort the samples", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1 });
    const pass = () => heartbeat.reconcileStrandedAssignedIssues({ companyId });
    const status = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status;
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const start = () => heartbeat.wakeup(agentId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" },
    });

    // Drive the worker one phase at a time, so recovery can run in either window.
    const store = createLifecycleStore(db, createAgentLifecycleEffects());
    async function complete(phase: "pausing" | "resuming") {
      const owner = randomUUID();
      const agent = await store.claim(agentId, owner, new Date());
      expect(agent?.lifecycleState).toBe(phase);
      expect(await driver.runHost(agent!)).toBe("complete");
      expect(await store.completeHost(agent!, owner)).toBe(true);
      return (await store.change(agentId, "complete", { owner, version: agent!.lifecycleVersion }))!;
    }
    async function ready() {
      const agent = await complete("resuming");
      expect(agent.lifecycleState).toBe("ready");
      await Promise.all([driver.onReady!(agent), pass(), pass()]);
    }
    async function finish(cancelled: number) {
      await heartbeat.drainActiveRunExecutions();
      await pass();
      await heartbeat.drainActiveRunExecutions();
      expect(await status()).toBe("done");
      expect((await runs()).map(run => run.status)).toEqual([...Array(cancelled).fill("cancelled"), "succeeded"]);
      expect(dispatched.filter(id => id === issueId)).toHaveLength(1);
      const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      expect(wakes.filter(wake => wake.reason === "issue_assigned")).toHaveLength(cancelled + 1);
    }
    return { companyId, agentId, issueId, userId, pass, status, runs, start, complete, ready, finish };
  }

  type Fixture = Awaited<ReturnType<typeof fixture>>;

  async function pauseAtStart(f: Fixture, start: () => Promise<unknown> = f.start) {
    const before = await db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(76214)`);
      await start();
      await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
        where locktype = 'advisory' and objid = 76214 and not granted
        and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length, { timeout: 10_000 }).toBe(1);
      const status = await f.status();
      await lifecycle.pauseAgent(f.agentId);
      return status;
    });
    await heartbeat.drainActiveRunExecutions();
    const run = (await f.runs()).at(-1)!;
    expect(run).toMatchObject({ status: "cancelled", errorCode: "agent_not_invokable", logRef: null });
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, run.wakeupRequestId!));
    expect(wake).toMatchObject({ runId: run.id, status: "cancelled" });
    expect(dispatched).not.toContain(f.issueId);
    expect(await f.status()).toBe(before);
    return before;
  }

  it.each(["pausing", "resuming"] as const)("keeps new work in %s after Resume cleared the hold", async phase => {
    const f = await fixture(true);
    await lifecycle.resumeAgent(f.agentId);
    if (phase === "resuming") await f.complete("pausing");
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    expect(agent).toMatchObject({ status: "paused", lifecycleState: phase, lifecycleHolds: [] });
    await f.pass();
    expect.soft(await f.status()).toBe("todo");
    expect(await f.runs()).toHaveLength(0);
    if (phase === "pausing") await f.complete("pausing");
    await f.ready();
    await f.finish(0);
  });

  it.each(["pausing", "paused"] as const)("keeps manual %s work through an ordinary company resume", async phase => {
    const f = await fixture(true);
    if (phase === "paused") await f.complete("pausing");
    const company = companyService(db);
    const project = () => projectCompanyHolds(db, createAgentLifecycleEffects(), f.companyId);
    const agent = () => db.select().from(agents).where(eq(agents.id, f.agentId)).then(rows => rows[0]);

    await company.update(f.companyId, { status: "paused" });
    await project();
    await f.pass();
    expect(await f.status()).toBe("todo");

    // Reactivation commits before the lifecycle worker removes the inherited hold.
    await company.update(f.companyId, { status: "active" });
    expect(await agent()).toMatchObject({ lifecycleState: phase, lifecycleHolds: ["manual", "company_paused"] });
    await f.pass();
    expect.soft(await f.status()).toBe("todo");
    expect(await f.runs()).toHaveLength(0);

    await project();
    expect((await agent())?.lifecycleHolds).toEqual(["manual"]);
    await lifecycle.resumeAgent(f.agentId);
    if (phase === "pausing") await f.complete("pausing");
    await f.ready();
    await f.finish(0);
  });

  it.each(["budget", "archive", "termination"] as const)("a manual pause does not mask %s", async stop => {
    const f = await fixture(true);
    if (stop === "budget") await lifecycle.pauseAgent(f.agentId, "budget");
    if (stop === "archive") {
      await companyService(db).update(f.companyId, { status: "archived" });
      await projectCompanyHolds(db, createAgentLifecycleEffects(), f.companyId);
    }
    if (stop === "termination") await lifecycle.terminateAgent(f.agentId);
    await f.pass();
    expect(await f.status()).toBe("blocked");
    expect(await f.runs()).toHaveLength(0);
  });

  it.each(["process", "codex_local"])("keeps a real %s assignment cancelled at execution-start", async type => {
    const f = await fixture(false, type);
    const before = await pauseAtStart(f);
    await f.pass();
    expect.soft(await f.status()).toBe(before);
    expect((await f.complete("pausing")).lifecycleState).toBe("paused");
    await f.pass();
    expect.soft(await f.status()).toBe(before);
    await lifecycle.resumeAgent(f.agentId);
    await f.ready();
    await f.finish(1);
  });

  it("also resumes when no recovery pass saw the agent paused", async () => {
    const f = await fixture();
    await pauseAtStart(f);
    await f.complete("pausing");
    await lifecycle.resumeAgent(f.agentId);
    await f.ready();
    await f.finish(1);
  });

  it("can lose two starts to distinct pauses without retrying while held", async () => {
    const f = await fixture();
    await pauseAtStart(f);
    await f.complete("pausing");
    await lifecycle.resumeAgent(f.agentId);
    const before = await pauseAtStart(f, f.ready);
    await f.complete("pausing");
    await f.pass();
    await f.pass();
    expect(await f.status()).toBe(before);
    expect(await f.runs()).toHaveLength(2);
    await lifecycle.resumeAgent(f.agentId);
    await f.ready();
    await f.finish(2);
  });

  it.each(["terminated", "other company", "missing", "budget"] as const)("still blocks the cancelled assignment: %s", async reason => {
    const f = await fixture();
    await pauseAtStart(f);
    if (reason === "terminated") await lifecycle.terminateAgent(f.agentId);
    if (reason === "other company" || reason === "missing") {
      // This deliberately inconsistent fixture cannot arise through an assignment today.
      const other = await fixture(true);
      await db.transaction(async tx => {
        await tx.execute(sql`set local session_replication_role = 'replica'`);
        await tx.update(agents).set(reason === "missing" ? { id: randomUUID() } : { companyId: other.companyId })
          .where(eq(agents.id, f.agentId));
      });
    }
    if (reason === "budget") {
      await lifecycle.pauseAgent(f.agentId, "budget");
      await lifecycle.resumeAgent(f.agentId);
    }
    await f.pass();
    expect(await f.status()).toBe("blocked");
    expect(await f.runs()).toHaveLength(1);
  });

  it("respects a task pause even after the agent is ready", async () => {
    const f = await fixture();
    await pauseAtStart(f);
    await f.complete("pausing");
    await issueTreeControlService(db).createHold(f.companyId, f.issueId, {
      mode: "pause", actor: { actorType: "user", actorId: f.userId, userId: f.userId },
    });
    await lifecycle.resumeAgent(f.agentId);
    await f.ready();
    await heartbeat.drainActiveRunExecutions();
    expect(await f.runs()).toHaveLength(1);
    expect(dispatched).not.toContain(f.issueId);
  });

  it("keeps a failed resume visible on the agent while the assignment waits", async () => {
    const f = await fixture(true);
    await lifecycle.resumeAgent(f.agentId);
    await f.complete("pausing");
    await db.update(agents).set({ lifecycleRequiredPluginIds: [randomUUID()] }).where(eq(agents.id, f.agentId));
    const effects = createAgentLifecycleEffects();
    const worker = createLifecycleWorker(createLifecycleStore(db, effects), driver, effects.reportFailure);
    try {
      await worker.process(f.agentId);
      await f.pass();
      const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
      expect(agent).toMatchObject({ lifecycleState: "resuming", lifecycleError: expect.any(String) });
      expect(await f.status()).toBe("todo");
      expect(await f.runs()).toHaveLength(0);
    } finally {
      await worker.stop();
    }
  });

  it("does not reopen a task that was already blocked", async () => {
    const f = await fixture(true);
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, f.issueId));
    await lifecycle.resumeAgent(f.agentId);
    await f.pass();
    await f.complete("pausing");
    await f.ready();
    expect(await f.status()).toBe("blocked");
    expect(await f.runs()).toHaveLength(0);
  });

  it("does not undo a person's Stop", async () => {
    const f = await fixture();
    stopOnEntry.add(f.issueId);
    await f.start();
    await heartbeat.drainActiveRunExecutions();
    expect(await f.runs()).toMatchObject([{ status: "cancelled", resultJson: { cancelledByActorType: "user" } }]);
    await lifecycle.pauseAgent(f.agentId);
    await f.pass();
    await lifecycle.resumeAgent(f.agentId);
    await f.complete("pausing");
    await f.ready();
    await heartbeat.drainActiveRunExecutions();
    expect(await f.runs()).toHaveLength(1);
    expect(dispatched).not.toContain(f.issueId);
  });

  it.each(["paused", "archived", "preparing"] as const)("does not start work during %s", async state => {
    const f = await fixture();
    if (state === "preparing") {
      await db.update(agents).set({ lifecycleState: state, status: "paused" }).where(eq(agents.id, f.agentId));
    } else {
      await db.update(companies).set({ status: state }).where(eq(companies.id, f.companyId));
      await lifecycle.pauseAgent(f.agentId, state === "paused" ? "company_paused" : "company_archived");
    }
    await f.pass();
    await heartbeat.drainActiveRunExecutions();
    expect(await f.runs()).toHaveLength(0);
    expect(await f.status()).toBe(state === "archived" ? "blocked" : "todo");
  });
});
