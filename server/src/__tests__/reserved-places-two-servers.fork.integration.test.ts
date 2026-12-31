import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { on, once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";

// Places the board reserved for an agent, with real server processes on one database: each is a controller of its own with
// the real queue, dispatch and claim, and holds a claimed run open. Only the committed rows are looked at.
describe("reserved places and several server processes", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const children: ChildProcess[] = [];
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("reserved-places-two-servers-");
    db = createDb(pg.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await Promise.all(children.splice(0).map(async child => {
      if (child.exitCode !== null || child.signalCode !== null) return;
      const stopped = once(child, "exit");
      child.kill();
      await stopped;
    }));
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  async function controller(env: Record<string, string>) {
    const child = fork(fileURLToPath(new URL("./fixtures/running-slot-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller",
        HEARTBEAT_SCHEDULER_ENABLED: "true", PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "50", ...env },
    });
    children.push(child);
    async function send(message: string | object) {
      const replies = on(child, "message", { close: ["exit"] });
      child.send(message);
      for await (const [reply] of replies) {
        if (reply.error) throw new Error(reply.error);
        return reply;
      }
      throw new Error("Controller exited before replying");
    }
    const { bootId } = await send(pg.connectionString);
    return { boot: String(bootId), drain: async (...batch: Array<{ companyId: string; id: string }>) => {
      expect(await send(batch.map(agent => ({ companyId: agent.companyId, agentId: agent.id })))).toEqual({ done: true });
    } };
  }
  async function fullServer(limit: number) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Team", issuePrefix: `R${companyId.slice(0, 6)}`, defaultResponsibleUserId: "person" });
    const agent = async (name: string, heartbeat: Record<string, unknown> = {}) => (await db.insert(agents).values({ companyId, name,
      status: "idle", adapterType: "process", adapterConfig: { command: "true" }, runtimeConfig: { heartbeat } }).returning())[0]!;
    const busy = await agent("Busy");
    await db.insert(heartbeatRuns).values(Array.from({ length: limit }, () => ({ companyId, agentId: busy.id, status: "running", startedAt: new Date() })));
    const queue = async (agentId: string, count: number) => {
      for (let n = 0; n < count; n++) {
        const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "todo", assigneeAgentId: agentId, responsibleUserId: "person" }).returning();
        await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", issueId: task!.id, responsibleUserId: "person",
          invocationSource: "on_demand", triggerDetail: "manual", contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" } });
      }
    };
    const owners = async (agentId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)))
      .filter(run => run.status === "running").map(run => run.controllerBootId);
    return { agent, queue, owners, end: () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.companyId, companyId)) };
  }

  it("fills exactly the reserved places when two servers claim at the same moment", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "2" };
    const [left, right] = await Promise.all([controller(env), controller(env)]);
    expect(left.boot).not.toBe(right.boot);
    const f = await fullServer(2);
    // Many agents at once, in opposite orders, so that claims of one agent meet on the two servers again and again.
    for (let round = 0; round < 3; round++) {
      const mails = await Promise.all(Array.from({ length: 12 }, (_, n) => f.agent(`Mail ${round}.${n}`, { reservedRuns: 1 + n % 3 })));
      for (const mail of mails) await f.queue(mail.id, 5);
      await Promise.all([left.drain(...mails), right.drain(...mails.toReversed())]);
      const started = await Promise.all(mails.map(mail => f.owners(mail.id)));
      expect(started.map(owners => owners.length)).toEqual(mails.map((_, n) => 1 + n % 3));
      expect(new Set(started.flat()).size).toBe(2);
    }
    await f.end();
  }, 180_000);

  it("holds the run at a server that runs as many as it may, and starts it on the other", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "2" };
    const [full, other] = await Promise.all([controller({ ...env, PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: "1" }), controller(env)]);
    const f = await fullServer(2);
    const mail = await f.agent("Mail", { reservedRuns: 2 });
    await f.queue(mail.id, 2);
    await full.drain(mail);
    expect(await f.owners(mail.id)).toEqual([full.boot]);
    await full.drain(mail);
    expect(await f.owners(mail.id)).toEqual([full.boot]);
    await other.drain(mail);
    expect((await f.owners(mail.id)).sort()).toEqual([full.boot, other.boot].sort());
    await f.end();
  }, 180_000);

  it("holds the run while a new server's start ramp is full, and starts it on the other", async () => {
    const env = { PAPERCLIP_SERVER_MAX_RUNNING_RUNS: "2" };
    const [fresh, other] = await Promise.all([controller({ ...env, PAPERCLIP_SERVER_START_RAMP: "1/1/3600" }), controller(env)]);
    const f = await fullServer(2);
    const mail = await f.agent("Mail", { reservedRuns: 2 });
    await f.queue(mail.id, 2);
    await fresh.drain(mail);
    await fresh.drain(mail);
    expect(await f.owners(mail.id)).toEqual([fresh.boot]);
    await other.drain(mail);
    expect((await f.owners(mail.id)).sort()).toEqual([fresh.boot, other.boot].sort());
    await f.end();
  }, 180_000);
});
