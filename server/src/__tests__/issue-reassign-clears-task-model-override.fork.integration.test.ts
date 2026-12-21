import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, createDb, issues, projects } from "@paperclipai/db";
import { registerServerAdapter, unregisterServerAdapter, type AdapterExecutionContext } from "../adapters/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";
import { routeApp, seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";

type Db = ReturnType<typeof createDb>;

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
if (!recoveryPostgresSupport.supported) {
  console.warn(`Reassign task model override tests unavailable: ${recoveryPostgresSupport.reason}`);
}

describePostgres("reassigning a task without naming a model must not carry the previous assignee's task model", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: Db;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let home: string;
  let oldHome: string | undefined;
  const adapterType = "codex_local";
  const captured: AdapterExecutionContext[] = [];

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("issue-reassign-model-");
    db = createDb(temporary.connectionString);
    oldHome = process.env.PAPERCLIP_HOME;
    home = await mkdtemp(path.join(tmpdir(), "paperclip-reassign-model-"));
    process.env.PAPERCLIP_HOME = home;
    heartbeat = heartbeatService(db);
    registerServerAdapter({
      type: adapterType,
      supportsLocalAgentJwt: false,
      execute: async input => {
        captured.push(input);
        await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, String(input.context.issueId)));
        return { exitCode: 0, signal: null, timedOut: false, resultJson: {} };
      },
      testEnvironment: async () => ({
        adapterType,
        status: "pass",
        checks: [],
        testedAt: new Date().toISOString(),
      }),
    });
  }, 60_000);

  afterAll(async () => {
    await heartbeat?.drainActiveRunExecutions();
    unregisterServerAdapter(adapterType);
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function seed() {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Task model reassignment");
    await db.insert(authUsers).values({
      id: userId,
      name: "Reassign user",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    }).onConflictDoNothing();
    const [company] = await db.select({ issuePrefix: companies.issuePrefix }).from(companies).where(eq(companies.id, companyId));
    const projectId = randomUUID();
    await db.insert(projects).values({ id: projectId, companyId, name: "Reassign project" });
    const [agentA] = await db.insert(agents).values({
      companyId,
      name: "Agent A",
      adapterType,
      status: "idle",
      adapterConfig: { model: "model-a" },
    }).returning();
    const [agentB] = await db.insert(agents).values({
      companyId,
      name: "Agent B",
      adapterType,
      status: "idle",
      adapterConfig: { model: "model-b" },
    }).returning();
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId,
      projectId,
      title: "Reassignment task",
      status: "todo",
      assigneeAgentId: agentA!.id,
      responsibleUserId: userId,
      issueNumber: 1,
      identifier: `${company!.issuePrefix}-1`,
      assigneeAdapterOverrides: { adapterConfig: { model: "task-model-for-a" } },
    });
    return {
      companyId,
      userId,
      agentA: agentA!,
      agentB: agentB!,
      issueId,
      app: routeApp(db, actor, issueRoutes),
    };
  }

  const row = async (issueId: string) => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;

  it("clears the previous assignee's task model and the new assignee's run resolves its own model", async () => {
    const f = await seed();
    captured.length = 0;

    const res = await request(f.app)
      .patch(`/api/issues/${f.issueId}`)
      .send({ assigneeAgentId: f.agentB.id });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    await heartbeat.drainActiveRunExecutions();

    const persisted = await row(f.issueId);
    const runForB = captured.find(input => input.agent.id === f.agentB.id);
    expect(runForB, "the new assignee's run must reach adapter dispatch").toBeDefined();
    expect({
      persistedOverrides: persisted.assigneeAdapterOverrides,
      runModel: runForB?.config.model,
    }).toEqual({
      persistedOverrides: null,
      runModel: "model-b",
    });
  }, 60_000);

  it("keeps a new task model named by the reassignment PATCH", async () => {
    const f = await seed();

    const res = await request(f.app)
      .patch(`/api/issues/${f.issueId}`)
      .send({
        assigneeAgentId: f.agentB.id,
        assigneeAdapterOverrides: { adapterConfig: { model: "task-model-for-b" } },
      });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    await heartbeat.drainActiveRunExecutions();

    expect((await row(f.issueId)).assigneeAdapterOverrides)
      .toEqual({ adapterConfig: { model: "task-model-for-b" } });
  }, 60_000);

  it("keeps the existing task model when a PATCH does not change the assignee", async () => {
    const f = await seed();

    for (const patch of [{ priority: "high" }, { assigneeAgentId: f.agentA.id }]) {
      const res = await request(f.app)
        .patch(`/api/issues/${f.issueId}`)
        .send(patch);
      expect(res.status, JSON.stringify(res.body)).toBe(200);
      expect((await row(f.issueId)).assigneeAdapterOverrides)
        .toEqual({ adapterConfig: { model: "task-model-for-a" } });
    }
  }, 60_000);
});
