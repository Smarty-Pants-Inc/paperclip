// test-budget:allow-standalone-db: fork-only cases for a person's Stop that meets the queue's claim of the same run.
import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { heartbeatService } from "../heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The real Stop route, queue, process adapter and PostgreSQL; nothing is mocked. Only the order is given: the Stop's database handle makes its
// first transaction after the Stop is recorded wait. That transaction writes the run's end, and the Stop has read the run as queued before it.
// The queue then takes the run and commits, and the Stop's write goes on.
suite("a person's Stop while the queue takes the same run", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>, dir = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-stop-while-claimed-");
    db = createDb(temporary.connectionString);
    dir = mkdtempSync(path.join(tmpdir(), "stop-while-claimed-"));
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  async function waitingRun() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID(), userId = randomUUID();
    const started = path.join(dir, runId);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `P${companyId.slice(0, 6).toUpperCase()}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    // The agent's work is a real process that leaves a file when it starts.
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "idle", lifecycleState: "ready", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", `require("node:fs").writeFileSync(${JSON.stringify(started)}, "")`] },
      runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "todo", assigneeAgentId: agentId,
      createdByUserId: userId, responsibleUserId: userId });
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "assignment", reason: "issue_assigned", status: "queued",
      payload: { issueId }, runId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "queued", invocationSource: "assignment",
      wakeupRequestId: wakeId, responsibleUserId: userId, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    const saved = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))))[0]!;
    /** Presses Stop, or takes the task from the agent, which stops its run. `beforeItsEnd` runs once, between the Stop's read of the run and its write. */
    const stopBy = async (act: "Stop" | "taking the task over", beforeItsEnd: () => Promise<void>) => {
      let waits = true;
      const stopDb = new Proxy(db, { get(target, key) {
        if (key !== "transaction") return Reflect.get(target, key);
        return async (...work: Parameters<typeof db.transaction>) => {
          if (waits && (await saved()).resultJson?.startupCancellation) { waits = false; await beforeItsEnd(); }
          return target.transaction(...work);
        };
      } });
      const server = express(); server.use(express.json());
      server.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true } as never; next(); });
      server.use("/api", agentRoutes(stopDb), issueRoutes(stopDb, {} as never, {})); server.use(errorHandler);
      return act === "Stop" ? await request(server).post(`/api/heartbeat-runs/${runId}/cancel`).send({})
        : await request(server).patch(`/api/issues/${issueId}`).send({ assigneeAgentId: null, assigneeUserId: userId });
    };
    return { userId, saved, stopBy, hasStarted: () => existsSync(started), runs: () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)) };
  }

  it.each(["Stop", "taking the task over"] as const)("%s ends the run, and its work never starts", async act => {
    const t = await waitingRun(), heartbeat = heartbeatService(db);
    let claimed: Date | null = null;
    const response = await t.stopBy(act, async () => {
      expect(await t.saved()).toMatchObject({ status: "queued", startedAt: null });
      await heartbeat.resumeQueuedRuns();
      claimed = (await t.saved()).startedAt;
    });
    await heartbeat.drainActiveRunExecutions();
    expect(claimed, "the queue took the run before the Stop's write").toBeInstanceOf(Date);
    const saved = await t.saved();
    expect({ answer: response.status, run: saved.status, workStarted: t.hasStarted() }, JSON.stringify(response.body))
      .toEqual({ answer: 200, run: "cancelled", workStarted: false });
    expect(response.body).toMatchObject(act === "Stop" ? { status: "cancelled" } : { assigneeAgentId: null, assigneeUserId: t.userId });
    expect(saved).toMatchObject({ startedAt: claimed, resultJson: { executionRecovery: { providerWorkStarted: false },
      ...(act === "Stop" ? { cancelledByActorType: "user", cancelledByUserId: t.userId, executionCancellation: { state: "acknowledged" } } : {}) } });
    expect(await t.runs()).toHaveLength(1);
  }, 90_000);

  it("control: without a Stop the same run is taken and its work starts", async () => {
    const t = await waitingRun(), heartbeat = heartbeatService(db);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    expect({ run: (await t.saved()).status, workStarted: t.hasStarted() }).toEqual({ run: "succeeded", workStarted: true });
  }, 90_000);
});
