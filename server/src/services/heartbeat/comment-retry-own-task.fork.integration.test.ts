// test-budget:allow-standalone-db: fork-only case for a run that holds another task when it ends.
// Fork: an agent's run puts its task away, takes the next one and ends without a comment. The reminder to comment belongs to the
// first task: it may not hold the second one, or that task's next start is folded into a run that never works on it.
// The server is busy the way a real one is: it may run one run at a time, the line of waiting runs is on, and another agent's process
// holds that one place when the run ends. A trigger on the tasks writes down every run that takes a lock, also one that is soon gone.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { describeEmbeddedPostgres } from "../../__tests__/helpers/native-restart.js";
import { createApp } from "../../app.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { boardAuthService } from "../board-auth.js";
import { createDecisionWakeOriginAgent } from "../decision-wakeup.js";
import { heartbeatService } from "../heartbeat.js";

// The agents. The gardener's first run puts task one away, takes task two, and ends when the test says so; any later run of it
// finishes task two. The neighbour ("holds") stays at work until the test frees the place, then finishes its own task, named first.
const AGENT = `
  const { existsSync, writeFileSync } = require("node:fs");
  const [base, folder, one, two, how] = process.argv.slice(1);
  const call = async (method, path, body) => {
    const r = await fetch(base + "/api/issues/" + path, { method, body: JSON.stringify(body), headers: { "Content-Type": "application/json",
      "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID, Authorization: "Bearer " + process.env.PAPERCLIP_API_KEY } });
    if (!r.ok) throw new Error(method + " " + path + ": " + r.status + " " + await r.text());
  };
  const told = async word => { while (!existsSync(folder + "/" + word)) await new Promise(r => setTimeout(r, 50)); };
  (async () => {
    if (how === "holds") { await told("free"); return call("PATCH", one, { status: "done", comment: "Lawn mowed." }); }
    if (existsSync(folder + "/took-two")) return call("PATCH", two, { status: "done", comment: "Beds watered." });
    if (how === "finishes") await call("PATCH", one, { status: "done" }); else await call("POST", one + "/release", {});
    await call("POST", two + "/checkout", { agentId: process.env.PAPERCLIP_AGENT_ID, expectedStatuses: ["todo"] });
    writeFileSync(folder + "/took-two", "");
    await told("end");
  })();
`;

describeEmbeddedPostgres("the reminder to comment, when the run has gone on to another task", () => {
  const home = createIsolatedTestHome(), origin = "http://127.0.0.1:3100", secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let app: Awaited<ReturnType<typeof createApp>>, server: ReturnType<typeof createServer>, base: string, folder: string;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    vi.stubEnv("PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE", "true");
    database = await startEmbeddedPostgresTestDatabase("comment-retry-own-task-");
    db = createDb(database.connectionString);
    await db.execute(sql`create table locks_taken (at bigserial, task uuid not null, run uuid not null)`);
    await db.execute(sql`create function note_lock_taken() returns trigger language plpgsql as $$ begin
      if new.execution_run_id is not null and new.execution_run_id is distinct from old.execution_run_id then
        insert into locks_taken (task, run) values (new.id, new.execution_run_id); end if; return null; end $$`);
    await db.execute(sql`create trigger note_lock_taken after update on issues for each row execute function note_lock_taken()`);
    app = await createApp(db, { uiMode: "none", serverPort: 3100, deploymentMode: "authenticated", deploymentExposure: "private",
      allowedHostnames: ["127.0.0.1"], bindHost: "127.0.0.1", authReady: true, authPublicBaseUrl: origin, companyDeletionEnabled: false,
      decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) },
      instanceId: randomUUID(), localPluginDir: join(home.home, "plugins"), managedPluginAutoInstall: [],
      storageService: createStorageService(createLocalDiskStorageProvider(join(home.home, "storage"))) });
    server = createServer(app).listen(0, "127.0.0.1");
    await once(server, "listening");
    base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  }, 90_000);
  /** What a running server does on its timer: give the free place to who is next. */
  const tick = () => heartbeatService(db).resumeQueuedRuns();
  const until = (check: () => Promise<void> | void) => vi.waitFor(check, { timeout: 30_000, interval: 100 });
  // A failed case leaves no process behind, and no waiting run that would stand in the next case's line.
  afterEach(async () => {
    for (const word of ["end", "free"]) writeFileSync(join(folder, word), "");
    await heartbeatService(db).drainActiveRunExecutions();
    await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.status, "queued"));
  });
  afterAll(async () => {
    if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET; else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    server?.close();
    await app?.locals.paperclipShutdown();
    await db?.$client.end();
    await database?.cleanup();
    home.cleanup();
    vi.unstubAllEnvs();
  });

  it.each(["finishes", "gives back"] as const)("leaves the second task its own next start when the agent %s the first", async how => {
    const companyId = randomUUID(), userId = randomUUID(), gardener = randomUUID(), neighbour = randomUUID();
    const one = randomUUID(), two = randomUUID(), lawn = randomUUID();
    folder = join(home.home, companyId);
    mkdirSync(folder);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: `G${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values([{ id: gardener, name: "Gardener", args: [one, two, how] }, { id: neighbour, name: "Neighbour", args: [lawn, "", "holds"] }]
      .map(({ args, ...agent }) => ({ ...agent, companyId, adapterType: "process", status: "idle",
        adapterConfig: { command: process.execPath, cwd: home.home, args: ["-e", AGENT, base, folder, ...args] },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } })));
    // The lawn is critical, so its run has the one place before anything that the gardener's run leaves behind.
    await db.insert(issues).values([{ id: one, title: "Sow the beans" }, { id: two, title: "Water the beds" },
      { id: lawn, title: "Mow the lawn", priority: "critical" as const }]
      .map(task => ({ ...task, companyId, status: "todo" as const, responsibleUserId: userId, createdAt: new Date(Date.now() - 3_600_000) })));
    const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Garden" });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const runsOf = async (agentId: string) => (await runs()).filter(run => run.agentId === agentId);
    const task = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
    const give = (id: string, agentId: string) => request(app).patch(`/api/issues/${id}`).set("Origin", origin)
      .set("Authorization", `Bearer ${token}`).send({ assigneeAgentId: agentId }).expect(200);
    const heartbeat = heartbeatService(db);

    await give(one, gardener);
    await until(() => expect(existsSync(join(folder, "took-two"))).toBe(true));
    const [first] = await runsOf(gardener);
    await give(lawn, neighbour);
    await until(async () => expect((await runsOf(neighbour))[0]?.status).toBe("queued"));
    writeFileSync(join(folder, "end"), "");
    // The neighbour has the place, and the ended run has let go of the second task or handed it on.
    await until(async () => {
      await tick();
      expect((await runsOf(neighbour))[0]?.status).toBe("running");
      expect((await task(two)).executionRunId).not.toBe(first!.id);
    });
    await heartbeat.checkAssignedWorkInvariant({ companyId, issueId: two });
    // Every run that has taken the second task's lock so far, in order, told by the task it was started for.
    const lockTakenBy = async () => [...await db.execute<{ id: string; task: string }>(sql`select r.id, r.issue_id as task
      from locks_taken l join heartbeat_runs r on r.id = l.run where l.task = ${two} order by l.at`)]
      .map(run => run.id === first!.id ? "the run that checked it out" : run.task === two ? "its own next start" : "a start for another task");
    const waiting = (await runsOf(gardener)).slice(1);
    expect({ waiting: waiting.map(run => ({ of: run.issueId, worksOn: run.contextSnapshot?.issueId, status: run.status })), lockTakenBy: await lockTakenBy() })
      .toEqual({ waiting: [{ of: two, worksOn: two, status: "queued" }], lockTakenBy: ["the run that checked it out"] });

    writeFileSync(join(folder, "free"), "");
    await until(async () => {
      await tick();
      expect((await task(two)).status).toBe("done");
    });
    expect(await lockTakenBy()).toEqual(["the run that checked it out", "its own next start"]);
  }, 90_000);
});
