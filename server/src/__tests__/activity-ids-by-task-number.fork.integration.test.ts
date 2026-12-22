import { randomBytes, randomUUID } from "node:crypto";
import express, { type Request } from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { companyRoutes } from "../routes/companies.js";
import { fileResourceRoutes } from "../routes/file-resources.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The activity log keeps the id a caller used, also when it is a task's number (a refused call) or any other text. Such an
// entry stays; the pages that look up the log's ids must leave it out instead of failing. Real routes and PostgreSQL.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("pages that read ids out of the activity log", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("activity-ids-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function company() {
    const userId = randomUUID(), prefix = "L" + randomBytes(3).toString("hex").toUpperCase();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const [row] = await db.insert(companies).values({ name: "Team", issuePrefix: prefix }).returning();
    const companyId = row!.id;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Reader", role: "engineer", adapterType: "process", status: "idle" }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Seen", status: "todo", issueNumber: 7, identifier: `${prefix}-7`, createdByUserId: userId }).returning();
    const app = (actor: Request["actor"]) => {
      const server = express();
      server.use(express.json());
      server.use((req, _res, next) => { req.actor = actor; next(); });
      server.use("/api/companies", companyRoutes(db));
      server.use("/api", fileResourceRoutes(db), activityRoutes(db));
      server.use(errorHandler);
      return server;
    };
    const person = app({ type: "board", source: "local_implicit", userId, companyIds: [companyId] });
    const timeline = async () => {
      const response = await request(person).get(`/api/companies/${companyId}/timeline`)
        .query({ from: new Date(Date.now() - 3_600_000).toISOString(), to: new Date(Date.now() + 60_000).toISOString() });
      return { status: response.status, tasks: response.body.pagination?.totalIssues, events: (response.body.events ?? []).map((event: { issueId: string }) => event.issueId) };
    };
    const log = (entry: Record<string, unknown>) => request(person).post(`/api/companies/${companyId}/activity`).send(entry);
    return { companyId, task: task!, person, timeline, log, agent: app({ type: "agent", source: "agent_key", agentId: agent!.id, companyId }) };
  }

  it("shows the timeline after an agent asked for a task's files by its number", async () => {
    const f = await company();
    const before = await f.timeline();
    expect(before).toEqual({ status: 200, tasks: 1, events: [f.task.id] });
    expect((await request(f.agent).get(`/api/issues/${f.task.identifier}/file-resources/list`)).status).toBe(403);
    expect(await f.timeline()).toEqual(before);
  }, 60_000);

  it("shows the timeline when a task's entry names an agent by something that is not an id", async () => {
    const f = await company();
    expect((await f.log({ actorType: "agent", actorId: "reader", action: "issue.updated", entityType: "issue", entityId: f.task.id,
      details: { assigneeAgentId: null, _previous: { assigneeAgentId: randomUUID() } } })).status).toBe(201);
    expect(await f.timeline()).toMatchObject({ status: 200, tasks: 1 });
  }, 60_000);

  it.each(["issue", "issue_comment", "issue_document"])("lists an entry on a %s by number in the audit pages, without a link", async entityType => {
    const f = await company();
    expect((await f.log({ actorId: "person", action: "note.kept", entityType: "issue", entityId: f.task.id })).status).toBe(201);
    expect((await f.log({ actorId: "person", action: "note.kept", entityType, entityId: f.task.identifier })).status).toBe(201);
    const audit = `/api/companies/${f.companyId}/audit/agent-actions`;
    const response = await request(f.person).get(audit).query({ actorScope: "all" });
    expect(response.status).toBe(200);
    const items = response.body.items as Array<{ entityId: string; entity: { issue: { id: string } | null } }>;
    expect(items.map(item => [item.entityId, item.entity.issue?.id ?? null])).toEqual([[f.task.identifier, null], [f.task.id, f.task.id]]);
    // The list of a company's activity had this check already.
    expect((await request(f.person).get(`/api/companies/${f.companyId}/activity`)).status).toBe(200);
  }, 60_000);

  it("lists an agent's refused call by a task's number in the audit of agents' actions, and in its file", async () => {
    const f = await company();
    expect((await request(f.agent).get(`/api/issues/${f.task.identifier}/file-resources/list`)).status).toBe(403);
    const audit = `/api/companies/${f.companyId}/audit/agent-actions`;
    const response = await request(f.person).get(audit);
    expect(response.status).toBe(200);
    expect(response.body.items.map((item: { entityId: string }) => item.entityId)).toEqual([f.task.identifier]);
    const file = await request(f.person).get(`${audit}.csv`);
    expect(file.status).toBe(200);
    expect(file.text).toContain(f.task.identifier!);
  }, 60_000);
});
