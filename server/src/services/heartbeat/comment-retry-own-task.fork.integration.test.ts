// test-budget:allow-standalone-db: fork-only case for a run that holds another task when it ends.
// Fork: an agent's run puts its task away, takes the next one and ends without a comment. The reminder to comment belongs to the
// first task: it may not hold the second one, or that task's next start is folded into a run that never works on it.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, mkdirSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { join } from "node:path";
import { asc, eq } from "drizzle-orm";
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
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

// The agent: its first run puts task one away, takes task two, and ends when the test says so. Any later run finishes its own task.
const AGENT = `
  const { existsSync, writeFileSync } = require("node:fs");
  const [base, folder, one, two, how] = process.argv.slice(1);
  const call = async (method, path, body) => {
    const r = await fetch(base + "/api/issues/" + path, { method, body: JSON.stringify(body), headers: { "Content-Type": "application/json",
      "X-Paperclip-Run-Id": process.env.PAPERCLIP_RUN_ID, Authorization: "Bearer " + process.env.PAPERCLIP_API_KEY } });
    if (!r.ok) throw new Error(method + " " + path + ": " + r.status + " " + await r.text());
  };
  (async () => {
    if (existsSync(folder + "/took-two")) return call("PATCH", two, { status: "done", comment: "Beds watered." });
    if (how === "finishes") await call("PATCH", one, { status: "done" }); else await call("POST", one + "/release", {});
    await call("POST", two + "/checkout", { agentId: process.env.PAPERCLIP_AGENT_ID, expectedStatuses: ["todo"] });
    writeFileSync(folder + "/took-two", "");
    while (!existsSync(folder + "/end")) await new Promise(r => setTimeout(r, 50));
  })();
`;

describeEmbeddedPostgres("the reminder to comment, when the run has gone on to another task", () => {
  const home = createIsolatedTestHome(), origin = "http://127.0.0.1:3100", secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  let app: Awaited<ReturnType<typeof createApp>>, server: ReturnType<typeof createServer>, base: string;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    database = await startEmbeddedPostgresTestDatabase("comment-retry-own-task-");
    db = createDb(database.connectionString);
    app = await createApp(db, { uiMode: "none", serverPort: 3100, deploymentMode: "authenticated", deploymentExposure: "private",
      allowedHostnames: ["127.0.0.1"], bindHost: "127.0.0.1", authReady: true, authPublicBaseUrl: origin, companyDeletionEnabled: false,
      decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) },
      instanceId: randomUUID(), localPluginDir: join(home.home, "plugins"), managedPluginAutoInstall: [],
      storageService: createStorageService(createLocalDiskStorageProvider(join(home.home, "storage"))) });
    server = createServer(app).listen(0, "127.0.0.1");
    await once(server, "listening");
    base = `http://127.0.0.1:${(server.address() as { port: number }).port}`;
  }, 90_000);
  afterEach(() => resetProcessRunAdmissionForTests());
  afterAll(async () => {
    if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET; else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    server?.close();
    await app?.locals.paperclipShutdown();
    await db?.$client.end();
    await database?.cleanup();
    home.cleanup();
  });

  it.each(["finishes", "gives back"] as const)("leaves the second task its own next start when the agent %s the first", async how => {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), one = randomUUID(), two = randomUUID();
    const folder = join(home.home, companyId);
    mkdirSync(folder);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: `G${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId,
      requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", adapterType: "process", status: "idle",
      adapterConfig: { command: process.execPath, cwd: home.home, args: ["-e", AGENT, base, folder, one, two, how] },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
    await db.insert(issues).values([{ id: one, title: "Sow the beans" }, { id: two, title: "Water the beds" }]
      .map(task => ({ ...task, companyId, status: "todo" as const, responsibleUserId: userId, createdAt: new Date(Date.now() - 3_600_000) })));
    const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Garden" });
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt));
    const heartbeat = heartbeatService(db);

    await request(app).patch(`/api/issues/${one}`).set("Origin", origin).set("Authorization", `Bearer ${token}`)
      .send({ assigneeAgentId: agentId }).expect(200);
    await vi.waitFor(() => expect(existsSync(join(folder, "took-two"))).toBe(true), { timeout: 30_000, interval: 50 });
    // A busy server: whatever is queued at the run's end isn't started yet when the sweep looks after the second task.
    closeProcessRunAdmission();
    writeFileSync(join(folder, "end"), "");
    await vi.waitFor(async () => expect((await runs())[0]?.status).toBe("succeeded"), { timeout: 30_000, interval: 50 });
    await heartbeat.drainActiveRunExecutions();
    await heartbeat.checkAssignedWorkInvariant({ companyId, issueId: two });
    expect((await runs()).slice(1).map(run => ({ of: run.issueId, worksOn: run.contextSnapshot?.issueId }))).toEqual([{ of: two, worksOn: two }]);

    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [second] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, two));
    expect(second?.status).toBe("done");
  }, 90_000);
});
