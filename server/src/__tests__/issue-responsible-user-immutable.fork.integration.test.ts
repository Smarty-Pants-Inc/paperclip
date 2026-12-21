import { createHash, randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agentApiKeys,
  agents,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueComments,
  issues,
  projects,
  projectWorkspaces,
  type Db,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

const REFUSAL = "Responsible person cannot be changed on an existing task";

describeEmbeddedPostgres("issue PATCH refuses responsibleUserId", () => {
  let db: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-issue-responsible-immutable-");
    db = createDb(tempDb.connectionString, { maxConnections: 4 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 }).catch(() => {});
    await tempDb?.cleanup();
    tempDb = null;
  });

  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  function buildApp() {
    const app = express();
    app.use(express.json());
    app.use(
      actorMiddleware(db, {
        deploymentMode: "authenticated",
        resolveSession: async (req) => {
          const uid = req.header("x-test-user-id");
          if (!uid) return null;
          return {
            session: { id: `session-${uid}`, userId: uid },
            user: { id: uid, name: uid, email: `${uid}@example.invalid` },
          };
        },
      }),
    );
    const storage = createStorageService(
      createLocalDiskStorageProvider(join(tmpdir(), `paperclip-issue-responsible-${randomUUID()}`)),
    );
    app.use("/api", issueRoutes(db, storage));
    app.use(errorHandler);
    return app;
  }

  async function seedFixture(includeAgentRun: boolean) {
    const ownerUserId = `owner-${randomUUID()}`;
    const otherMemberUserId = `member-${randomUUID()}`;
    const prefix = `M${randomUUID().replaceAll("-", "").slice(0, 6).toUpperCase()}`;

    await db.insert(authUsers).values([
      { id: ownerUserId, name: "Owner", email: `${ownerUserId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() },
      { id: otherMemberUserId, name: "Other member", email: `${otherMemberUserId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() },
    ]);

    const [company] = await db
      .insert(companies)
      .values({ name: `Move Co ${prefix}`, issuePrefix: prefix, defaultResponsibleUserId: ownerUserId })
      .returning();
    if (!company) throw new Error("company insert failed");

    await db.insert(companyMemberships).values([
      { companyId: company.id, principalType: "user", principalId: ownerUserId, status: "active", membershipRole: "owner" },
      { companyId: company.id, principalType: "user", principalId: otherMemberUserId, status: "active", membershipRole: "member" },
    ]);

    const [agent] = await db
      .insert(agents)
      .values({ companyId: company.id, name: "Worker", adapterType: "process", status: "idle" })
      .returning();
    if (!agent) throw new Error("agent insert failed");

    await db.insert(companyMemberships).values({
      companyId: company.id,
      principalType: "agent",
      principalId: agent.id,
      status: "active",
      membershipRole: "member",
    });

    const [projectA, projectB] = await db
      .insert(projects)
      .values([
        { companyId: company.id, name: "Project A", status: "in_progress", visibility: "open" },
        { companyId: company.id, name: "Project B", status: "in_progress", visibility: "open" },
      ])
      .returning();
    if (!projectA || !projectB) throw new Error("project insert failed");

    await db
      .insert(projectWorkspaces)
      .values([
        { companyId: company.id, projectId: projectA.id, name: "Folder A", cwd: "/tmp/project-a", isPrimary: true },
        { companyId: company.id, projectId: projectB.id, name: "Folder B", cwd: "/tmp/project-b", isPrimary: true },
      ]);

    const [issue] = await db
      .insert(issues)
      .values({
        companyId: company.id,
        projectId: projectA.id,
        title: "Task to move and reassign",
        status: "todo",
        assigneeAgentId: agent.id,
        responsibleUserId: ownerUserId,
      })
      .returning();
    if (!issue) throw new Error("issue insert failed");

    await db.insert(issueComments).values({
      companyId: company.id,
      issueId: issue.id,
      authorType: "user",
      authorUserId: ownerUserId,
      body: "kept comment",
    });

    let runId: string | null = null;
    if (includeAgentRun) {
      const [run] = await db
        .insert(heartbeatRuns)
        .values({
          companyId: company.id,
          agentId: agent.id,
          status: "succeeded",
          invocationSource: "assignment",
          responsibleUserId: ownerUserId,
          startedAt: new Date(),
          finishedAt: new Date(),
          contextSnapshot: { issueId: issue.id, taskId: issue.id },
        })
        .returning();
      if (!run) throw new Error("heartbeat run insert failed");
      runId = run.id;
    }

    const agentToken = `pcp_test_${randomUUID()}`;
    await db.insert(agentApiKeys).values({
      companyId: company.id,
      agentId: agent.id,
      name: "test key",
      keyHash: createHash("sha256").update(agentToken, "utf8").digest("hex"),
      responsibleUserId: ownerUserId,
    });

    return {
      companyId: company.id,
      ownerUserId,
      otherMemberUserId,
      agentId: agent.id,
      agentToken,
      runId,
      projectAId: projectA.id,
      projectBId: projectB.id,
      issueId: issue.id,
    };
  }

  async function sendPatch(
    actor: "board" | "agent",
    fixture: Awaited<ReturnType<typeof seedFixture>>,
    body: Record<string, unknown>,
  ) {
    const app = buildApp();
    if (actor === "board") {
      return request(app)
        .patch(`/api/issues/${fixture.issueId}`)
        .set("x-test-user-id", fixture.ownerUserId)
        .send(body);
    }
    return request(app)
      .patch(`/api/issues/${fixture.issueId}`)
      .set("Authorization", `Bearer ${fixture.agentToken}`)
      .set("x-paperclip-run-id", fixture.runId!)
      .send(body);
  }

  async function storedIssue(issueId: string) {
    const [row] = await db.select().from(issues).where(eq(issues.id, issueId));
    if (!row) throw new Error("issue missing");
    return row;
  }

  async function commentCount(issueId: string) {
    const rows = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    return rows.length;
  }

  async function expectRefusedUnchanged(
    response: Awaited<ReturnType<typeof sendPatch>>,
    fixture: Awaited<ReturnType<typeof seedFixture>>,
  ) {
    expect(response.status).toBe(422);
    expect(response.body?.error).toBe(REFUSAL);
    const after = await storedIssue(fixture.issueId);
    expect(after.projectId).toBe(fixture.projectAId);
    expect(after.responsibleUserId).toBe(fixture.ownerUserId);
    expect(after.title).toBe("Task to move and reassign");
    expect(await commentCount(fixture.issueId)).toBe(1);
  }

  it("board PATCH naming another active member is refused", async () => {
    const fixture = await seedFixture(false);
    const response = await sendPatch("board", fixture, {
      responsibleUserId: fixture.otherMemberUserId,
    });
    await expectRefusedUnchanged(response, fixture);
  });

  it("agent key PATCH naming another active member is refused", async () => {
    const fixture = await seedFixture(true);
    const response = await sendPatch("agent", fixture, {
      responsibleUserId: fixture.otherMemberUserId,
    });
    await expectRefusedUnchanged(response, fixture);
  });

  it("board PATCH naming the current responsible person is refused", async () => {
    const fixture = await seedFixture(false);
    const response = await sendPatch("board", fixture, {
      responsibleUserId: fixture.ownerUserId,
    });
    await expectRefusedUnchanged(response, fixture);
  });

  it("board PATCH with projectId and responsibleUserId applies neither field", async () => {
    const fixture = await seedFixture(false);
    const response = await sendPatch("board", fixture, {
      projectId: fixture.projectBId,
      title: "Should not be applied",
      responsibleUserId: fixture.otherMemberUserId,
    });
    await expectRefusedUnchanged(response, fixture);
  });

  it("agent key PATCH with projectId and responsibleUserId applies neither field", async () => {
    const fixture = await seedFixture(true);
    const response = await sendPatch("agent", fixture, {
      projectId: fixture.projectBId,
      title: "Should not be applied",
      responsibleUserId: fixture.otherMemberUserId,
    });
    await expectRefusedUnchanged(response, fixture);
  });

  it("board PATCH without responsibleUserId still moves the project", async () => {
    const fixture = await seedFixture(false);
    const response = await sendPatch("board", fixture, {
      projectId: fixture.projectBId,
    });
    expect(response.status).toBe(200);
    expect(response.body?.error).toBeUndefined();
    const after = await storedIssue(fixture.issueId);
    expect(after.projectId).toBe(fixture.projectBId);
    expect(after.responsibleUserId).toBe(fixture.ownerUserId);
    expect(await commentCount(fixture.issueId)).toBe(1);
  });

  it("agent key PATCH without responsibleUserId still moves the project", async () => {
    const fixture = await seedFixture(true);
    const response = await sendPatch("agent", fixture, {
      projectId: fixture.projectBId,
    });
    expect(response.status).toBe(200);
    expect(response.body?.error).toBeUndefined();
    const after = await storedIssue(fixture.issueId);
    expect(after.projectId).toBe(fixture.projectBId);
    expect(after.responsibleUserId).toBe(fixture.ownerUserId);
  });
});
