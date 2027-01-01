import { randomUUID } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companyMemberships, heartbeatRuns, issues } from "@paperclipai/db";
import { idleWorkSnapshot } from "../services/task-admission.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Who may press Stop on a private task's run: the real server, signed-in people, PostgreSQL and a real local
// process. Somebody who can't read the task is told that there is no such run, and the work goes on. The person
// the task belongs to stops it, and the process ends.
if (!support.supported) console.warn(`Skipping Stop access tests: ${support.reason}`);

const alive = (pid: number) => {
  try { process.kill(pid, 0); return true; } catch { return false; }
};

describe.skipIf(!support.supported)("Stop on a private task's run", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let directory: string;
  let companyId: string;
  const previousPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  const previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  beforeAll(async () => {
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    directory = await mkdtemp(join(tmpdir(), "stop-access-"));
    server = await startRunnerApiTestServer({ humanSessions: true });
    companyId = (await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true })).companyId;
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    await rm(directory, { recursive: true, force: true });
    if (previousPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacy;
    if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  });

  async function person(name: string) {
    const id = `${name}-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id, name, email: `${id}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id,
      status: "active", membershipRole: "member" });
    const cookie = await server.humanSession(id);
    const call = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { method,
        headers: { "Content-Type": "application/json", Cookie: cookie, Origin: server.apiUrl },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    return { id, call };
  }

  it("refuses a colleague who can't read the task and a former member, and ends the process for the task's own person", async () => {
    const owner = await person("owner"), colleague = await person("colleague"), former = await person("former");
    const pidFile = join(directory, `${randomUUID()}.pid`);
    const [agent] = await server.db.insert(agents).values({ companyId, name: "Long job", role: "engineer", adapterType: "process",
      status: "idle", adapterConfig: { command: process.execPath, cwd: directory,
        args: ["-e", `require("fs").writeFileSync(${JSON.stringify(pidFile)}, String(process.pid)); setInterval(() => {}, 1000)`] },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }).returning();

    const created = await owner.call("POST", `/companies/${companyId}/issues`, { title: "Private long job", visibility: "private",
      status: "todo", assigneeAgentId: agent!.id });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const issueId = created.body.id as string;

    let pid = 0;
    await expect.poll(async () => { pid = Number(await readFile(pidFile, "utf8").catch(() => 0)); return pid; }, { timeout: 30_000 })
      .toBeGreaterThan(0);
    const readRun = async () => (await server.db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agent!.id))));
    const [started, ...others] = await readRun();
    expect(others).toEqual([]);
    expect(started).toMatchObject({ status: "running" });
    const runId = started!.id;
    const stops = () => server.db.select().from(activityLog)
      .where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, "heartbeat.cancelled")));

    try {
      // Their sign-in is still good; only the membership has ended.
      await server.db.update(companyMemberships).set({ status: "archived" })
        .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, former.id)));
      for (const [who, answer] of [
        ["colleague", await colleague.call("POST", `/heartbeat-runs/${runId}/cancel`, {})],
        ["former member", await former.call("POST", `/heartbeat-runs/${runId}/cancel`, {})],
      ] as const) {
        expect([403, 404], `${who}: ${JSON.stringify(answer.body)}`).toContain(answer.status);
        expect(JSON.stringify(answer.body), who).not.toContain("Private long job");
      }
      expect((await colleague.call("POST", `/heartbeat-runs/${runId}/cancel`, {})).status).toBe(404);
      expect(alive(pid)).toBe(true);
      expect((await readRun())[0]).toMatchObject({ status: "running", finishedAt: null, resultJson: started!.resultJson });
      expect(await stops()).toEqual([]);

      const stopped = await owner.call("POST", `/heartbeat-runs/${runId}/cancel`, {});
      expect(stopped.status, JSON.stringify(stopped.body)).toBe(200);
      await expect.poll(async () => (await readRun())[0]!.status, { timeout: 30_000 }).toBe("cancelled");
      await expect.poll(() => alive(pid), { timeout: 30_000 }).toBe(false);
      expect(await stops()).toMatchObject([{ actorType: "user", actorId: owner.id, entityType: "heartbeat_run", entityId: runId }]);
      // Stop starts nothing in its place.
      expect(await readRun()).toHaveLength(1);
      await expect.poll(async () => (await server.db.select().from(issues).where(eq(issues.id, issueId)))[0]!.executionRunId, { timeout: 15_000 }).toBeNull();
      // The server has written everything about the run before it closes.
      await expect.poll(() => idleWorkSnapshot().active, { timeout: 30_000 }).toBe(0);
    } finally { if (pid && alive(pid)) process.kill(pid, "SIGKILL"); }
  }, 90_000);
});
