import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { tmpdir } from "node:os";
import { fileURLToPath } from "node:url";
import { eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, userCompanyPreferences, type Db } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

// Fork-only: a fresh controller boot ramps its owned-run claims from its start. Real embedded PostgreSQL, one
// fresh controller process per case, the real delivery worker, queue, wake requests, dispatch and claim path.
// The clock is real; the short ramp is 2 starts at boot, +1 start every 2 seconds. Member-own queued work must
// start within one ramp step of its wake; ordinary starts never exceed the ramp's start count per step even
// when runs finish early. Executions are held at the executor boundary only where a test needs runs to stay
// running; the early-finish case runs the process adapter's own command to completion.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping controller start-ramp database test: ${support.reason}`);

const workerPath = fileURLToPath(new URL("../../__tests__/helpers/controller-start-ramp-worker.ts", import.meta.url));
const tsxLoader = fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url));
const RAMP = "2/1/2";
const RAMP_START = 2;
const RAMP_STEP = 1;
const STEP_MS = 2_000;
const CAP = 25;

type RunSnapshot = {
  id: string; agentId: string; issueId: string | null; status: string;
  startedAt: Date | null; wakeAt: number | null;
};
type Reply = ({ ok: true; requestId?: string; [key: string]: unknown } | { ok: false; requestId?: string; errorCode: string });
type ControllerEntry = { child: ChildProcess; stop: () => Promise<void> };

describe.skipIf(!support.supported)("controller start ramp", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  const controllers: ControllerEntry[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-controller-start-ramp");
    db = createDb(database.connectionString, { maxConnections: 8 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    for (const controller of controllers.splice(0)) await controller.stop();
    await db?.$client.end();
    await database?.cleanup();
  });
  afterEach(async () => {
    for (const controller of controllers.splice(0)) await controller.stop();
    await db.execute(sql`truncate table companies restart identity cascade`);
  }, 30_000);

  let requestSequence = 0;
  function request(entry: ControllerEntry, message: object): Promise<Reply> {
    const { child } = entry;
    const requestId = `request-${++requestSequence}`;
    return new Promise<Reply>((resolve, reject) => {
      if (child.exitCode !== null || child.signalCode !== null) {
        reject(Object.assign(new Error("controller_exited"), { code: "controller_exited" }));
        return;
      }
      const cleanup = () => {
        child.off("exit", exit);
        child.off("message", messageHandler);
      };
      const exit = (code: number | null, signal: NodeJS.Signals | null) => {
        cleanup();
        reject(Object.assign(new Error(`controller_exited_${code ?? "null"}_${signal ?? "null"}`), { code: "controller_exited" }));
      };
      const messageHandler = (reply: Reply) => {
        if (reply.requestId !== requestId) return;
        cleanup();
        resolve(reply);
      };
      child.once("exit", exit);
      child.on("message", messageHandler);
      try {
        child.send({ ...message, requestId });
      } catch {
        cleanup();
        reject(Object.assign(new Error("controller_disconnected"), { code: "controller_disconnected" }));
      }
    });
  }

  async function controller(
    env: Record<string, string>,
    options: { holdExecutions: boolean; captureStdout?: boolean },
  ) {
    const childEnv: NodeJS.ProcessEnv = { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true",
      PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true", ...env };
    delete childEnv.PAPERCLIP_SERVER_MAX_RUNNING_RUNS;
    delete childEnv.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS;
    delete childEnv.PAPERCLIP_SERVER_START_RAMP;
    Object.assign(childEnv, env);
    let stdout = "";
    const child = fork(workerPath, [], { execArgv: ["--import", tsxLoader], env: childEnv,
      stdio: ["ignore", options.captureStdout ? "pipe" : "ignore", "ignore", "ipc"] });
    child.stdout?.setEncoding("utf8").on("data", chunk => { stdout += chunk; });
    const entry: ControllerEntry = {
      child,
      async stop() {
        if (child.exitCode !== null || child.signalCode !== null) return;
        const exited = once(child, "exit");
        try { if (child.connected) child.send({ type: "stop" }); } catch { /* already gone */ }
        const timedOut = await Promise.race([
          exited.then(() => false),
          new Promise<boolean>(resolve => {
            const timer = setTimeout(() => resolve(true), 5_000);
            timer.unref?.();
          }),
        ]);
        if (timedOut) {
          child.kill("SIGKILL");
          await exited;
        }
      },
    };
    controllers.push(entry);
    const reply = await request(entry, {
      type: "start", databaseUrl: database!.connectionString, holdExecutions: options.holdExecutions,
    });
    if (!reply.ok) {
      throw Object.assign(new Error(`controller_start_failed: ${reply.errorCode}`), { code: reply.errorCode });
    }
    const { bootId, epoch } = reply as unknown as { bootId: string; epoch: number };
    return {
      entry, bootId, epoch,
      stdout: () => stdout,
      async wake(agentId: string, issueId: string | null) {
        const reply = await request(entry, {
          type: "wake", agentId,
          options: issueId === null ? {
            source: "on_demand", triggerDetail: "manual", reason: "manual",
            requestedByActorType: "system", requestedByActorId: null, allowRunCoalescing: false,
            contextSnapshot: { wakeReason: "manual" },
          } : {
            source: "automation", triggerDetail: "system", reason: "issue_assigned",
            requestedByActorType: "system", requestedByActorId: null, allowRunCoalescing: false,
            payload: { issueId },
            contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" },
          },
        });
        if (!reply.ok) {
          throw Object.assign(new Error(`wake_failed: ${reply.errorCode}`), { code: reply.errorCode });
        }
        const runId = reply.runId as string | null;
        if (!runId) throw Object.assign(new Error("wake_created_no_run"), { code: "wake_created_no_run" });
        return runId;
      },
    };
  }
  type RunningController = Awaited<ReturnType<typeof controller>>;

  async function seedCompany(options: { ordinaryAgents: number; ownAgent?: boolean; finishRuns?: boolean }) {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Member", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Ramp team", issuePrefix: companyId.slice(0, 8),
      defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "operator" });
    const agent = async (name: string) => (await db.insert(agents).values({ companyId, name, role: "engineer",
      status: "idle", adapterType: options.finishRuns ? "process" : "paperclip_runner",
      adapterConfig: options.finishRuns ? { command: "/bin/true", cwd: tmpdir() } : { provider: "codex" } }).returning())[0]!;
    const ordinaryAgents: Array<{ id: string; name: string }> = [];
    for (let index = 0; index < options.ordinaryAgents; index++) ordinaryAgents.push(await agent(`Ordinary ${index + 1}`));
    const ownAgent = options.ownAgent ? await agent("Member's own") : undefined;
    if (ownAgent) {
      await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: ownAgent.id,
        primaryAgentInitialized: true });
    }
    const task = async (agentId: string) => (await db.insert(issues).values({ companyId,
      title: `Task ${randomUUID().slice(0, 8)}`, status: "todo", assigneeAgentId: agentId }).returning())[0]!;
    const chat = async (agentId: string) => (await db.insert(issues).values({ companyId, title: "Person chat",
      status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" }).returning())[0]!;
    return { companyId, userId, ordinaryAgents, ownAgent, task, chat };
  }

  async function runs(companyId: string): Promise<RunSnapshot[]> {
    const runRows = await db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId,
      issueId: heartbeatRuns.issueId, status: heartbeatRuns.status, startedAt: heartbeatRuns.startedAt,
      wakeupRequestId: heartbeatRuns.wakeupRequestId })
      .from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    const wakeRows = await db.select({ id: agentWakeupRequests.id, requestedAt: agentWakeupRequests.requestedAt })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const wakeAt = new Map(wakeRows.map(row => [row.id, row.requestedAt.getTime()]));
    return runRows.map(row => ({ id: row.id, agentId: row.agentId, issueId: row.issueId, status: row.status,
      startedAt: row.startedAt, wakeAt: row.wakeupRequestId ? wakeAt.get(row.wakeupRequestId) ?? null : null }));
  }

  const startedRuns = async (companyId: string) => (await runs(companyId)).filter(row => row.startedAt !== null);

  it("starts every queued run of a member's own agent within one ramp step of its wake", async () => {
    const f = await seedCompany({ ordinaryAgents: 1, ownAgent: true });
    const tasks = await Promise.all(Array.from({ length: 7 }, () => f.task(f.ownAgent!.id)));
    const running = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(CAP),
      PAPERCLIP_SERVER_START_RAMP: RAMP }, { holdExecutions: true });
    await Promise.all(tasks.map(task => running.wake(f.ownAgent!.id, task.id)));
    await expect.poll(async () => (await startedRuns(f.companyId)).length, { timeout: 15_000, interval: 50 })
      .toBe(tasks.length);
    const rows = (await startedRuns(f.companyId)).filter(row => row.agentId === f.ownAgent!.id);
    expect(rows).toHaveLength(tasks.length);
    for (const row of rows) {
      expect(row.wakeAt).not.toBeNull();
      expect(row.startedAt!.getTime() - row.wakeAt!).toBeLessThanOrEqual(STEP_MS + 1_500);
    }
  }, 60_000);

  it("bounds starts per ramp step against starts since boot even when runs finish early", async () => {
    const f = await seedCompany({ ordinaryAgents: 2, finishRuns: true });
    const running = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(CAP),
      PAPERCLIP_SERVER_START_RAMP: RAMP }, { holdExecutions: false });
    await Promise.all(Array.from({ length: 5 }, (_, index) =>
      running.wake(f.ordinaryAgents[index % f.ordinaryAgents.length]!.id, null)));
    await expect.poll(async () => (await startedRuns(f.companyId)).length, { timeout: 20_000, interval: 50 })
      .toBe(5);
    await expect.poll(async () => (await runs(f.companyId)).every(row => row.status === "succeeded"),
      { timeout: 10_000, interval: 50 }).toBe(true);
    const rows = await startedRuns(f.companyId);
    expect(rows).toHaveLength(5);
    const perStep = new Map<number, number>();
    for (const row of rows) {
      const step = Math.floor((row.startedAt!.getTime() - running.epoch) / STEP_MS);
      expect(step, `start before boot for ${row.id}`).toBeGreaterThanOrEqual(0);
      perStep.set(step, (perStep.get(step) ?? 0) + 1);
    }
    const lastStep = Math.max(...perStep.keys());
    let cumulative = 0;
    for (let step = 0; step <= lastStep; step++) {
      cumulative += perStep.get(step) ?? 0;
      expect(cumulative, `starts through ramp step ${step}`).toBeLessThanOrEqual(RAMP_START + RAMP_STEP * step);
    }
  }, 60_000);

  it("never starts past the owned cap while the ramp is active, counting runs this controller already owns", async () => {
    const f = await seedCompany({ ordinaryAgents: 2 });
    const [busyAgent, waitingAgent] = [f.ordinaryAgents[0]!, f.ordinaryAgents[1]!];
    const tasks = await Promise.all(Array.from({ length: 2 }, () => f.task(waitingAgent.id)));
    const cap = 4, owned = 3;
    const running = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(cap),
      PAPERCLIP_SERVER_START_RAMP: RAMP }, { holdExecutions: true });
    // Live runs a restarted controller took over: it owns them, and it did not start them in this boot.
    await db.insert(heartbeatRuns).values(Array.from({ length: owned }, () => ({ companyId: f.companyId, agentId: busyAgent.id,
      status: "running", runtimeMode: "legacy" as const, invocationSource: "automation", startedAt: new Date(running.epoch - 60_000),
      controllerBootId: running.bootId })));
    await Promise.all(tasks.map(task => running.wake(waitingAgent.id, task.id)));
    const waiting = async () => (await runs(f.companyId)).filter(row => row.agentId === waitingAgent.id);
    await expect.poll(async () => (await waiting()).filter(row => row.startedAt !== null).length, { timeout: 5_000, interval: 50 }).toBe(1);
    // Through every ramp step and past its end, the last free slot stays the only one used.
    const rampEndsAt = running.epoch + ((cap - RAMP_START) / RAMP_STEP + 1) * STEP_MS;
    await expect.poll(async () => {
      expect((await waiting()).filter(row => row.startedAt !== null)).toHaveLength(1);
      return Date.now() > rampEndsAt;
    }, { timeout: 15_000, interval: 100 }).toBe(true);
    expect((await waiting()).map(row => row.status).sort()).toEqual(["queued", "running"]);
  }, 60_000);

  it("leaves the owned cap as the only limit when the ramp setting is unset", async () => {
    const f = await seedCompany({ ordinaryAgents: 1 });
    const tasks = await Promise.all(Array.from({ length: 4 }, () => f.task(f.ordinaryAgents[0]!.id)));
    const running = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(CAP) }, { holdExecutions: true });
    await Promise.all(tasks.map(task => running.wake(f.ordinaryAgents[0]!.id, task.id)));
    await expect.poll(async () => (await startedRuns(f.companyId)).length, { timeout: 10_000, interval: 50 })
      .toBe(tasks.length);
    for (const row of await startedRuns(f.companyId)) {
      expect(row.wakeAt).not.toBeNull();
      expect(row.startedAt!.getTime() - row.wakeAt!).toBeLessThanOrEqual(STEP_MS + 500);
    }
  }, 60_000);

  it("lets another reserved run pass while the ramp is full", async () => {
    const f = await seedCompany({ ordinaryAgents: 2 });
    const fillerAgent = f.ordinaryAgents[0]!, chatAgent = f.ordinaryAgents[1]!;
    const ordinaryTasks = await Promise.all(Array.from({ length: 12 }, () => f.task(fillerAgent.id)));
    const chat = await f.chat(chatAgent.id);
    const running = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(CAP),
      PAPERCLIP_SERVER_START_RAMP: RAMP }, { holdExecutions: true });
    let filled = 0;
    let boundary = 0;
    for (;;) {
      for (;;) {
        const stepNow = Math.max(0, Math.floor((Date.now() - running.epoch) / STEP_MS));
        const allowed = Math.min(CAP, RAMP_START + RAMP_STEP * stepNow);
        const started = (await startedRuns(f.companyId)).filter(row => row.agentId === fillerAgent.id).length;
        if (started >= allowed) break;
        if (filled >= ordinaryTasks.length) throw new Error("not_enough_ordinary_tasks");
        await running.wake(fillerAgent.id, ordinaryTasks[filled++]!.id);
      }
      const now = Date.now();
      boundary = running.epoch + (Math.floor((now - running.epoch) / STEP_MS) + 1) * STEP_MS;
      if (boundary - now >= 800) break;
      await new Promise(resolve => setTimeout(resolve, boundary - now + 50));
    }
    const chatRunId = await running.wake(chatAgent.id, chat.id);
    await expect.poll(async () => (await runs(f.companyId)).find(row => row.id === chatRunId)?.status,
      { timeout: 5_000, interval: 50 }).toBe("running");
    const chatRun = (await runs(f.companyId)).find(row => row.id === chatRunId)!;
    expect(chatRun.startedAt!.getTime(), "reserved run waited for the next ramp step").toBeLessThan(boundary);
  }, 60_000);

  it("logs one warning naming the setting and runs with the ramp off when the setting is invalid", async () => {
    const f = await seedCompany({ ordinaryAgents: 1 });
    const tasks = await Promise.all(Array.from({ length: 4 }, () => f.task(f.ordinaryAgents[0]!.id)));
    const invalid = "not-a-ramp-value";
    const running = await controller({ PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: String(CAP),
      PAPERCLIP_SERVER_START_RAMP: invalid }, { holdExecutions: true, captureStdout: true });
    await expect.poll(() => running.stdout().includes("PAPERCLIP_SERVER_START_RAMP"), { timeout: 10_000, interval: 50 })
      .toBe(true);
    expect(running.stdout()).not.toContain(invalid);
    expect(running.stdout().split("PAPERCLIP_SERVER_START_RAMP is invalid").length - 1).toBe(1);
    await Promise.all(tasks.map(task => running.wake(f.ordinaryAgents[0]!.id, task.id)));
    await expect.poll(async () => (await startedRuns(f.companyId)).length, { timeout: 10_000, interval: 50 })
      .toBe(tasks.length);
    for (const row of await startedRuns(f.companyId)) {
      expect(row.wakeAt).not.toBeNull();
      expect(row.startedAt!.getTime() - row.wakeAt!).toBeLessThanOrEqual(STEP_MS + 500);
    }
  }, 60_000);
});
