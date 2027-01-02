import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { agentApiKeys, agents, authUsers, companyMemberships, documents, heartbeatRuns, issues, projects } from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { expect, it } from "vitest";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { agentInteractionPermissionRoutes } from "../routes/agent-interaction-permissions.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { LOW_TRUST_QUARANTINED_BODY } from "../services/source-trust.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

type Db = Parameters<typeof agentRoutes>[0];
type Actor = Express.Request["actor"];

function app(db: Db, actor?: Actor) {
  const api = express();
  api.use(express.json());
  api.use(actor ? (req, _res, next) => { req.actor = actor; next(); } : actorMiddleware(db, { deploymentMode: "authenticated" }));
  api.use("/api", agentInteractionPermissionRoutes(db));
  api.use("/api", agentRoutes(db, {} as never));
  api.use("/api", issueRoutes(db, {} as never));
  api.use(errorHandler);
  return api;
}

async function seed(db: Db) {
  const company = await seedCompanyWithBoardAccess(db, `Result readers ${randomUUID().slice(0, 8)}`);
  const { companyId, userId } = company;
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  const board = app(db, company.actor as Actor), keyed = app(db);
  const hire = async (name: string, role = "engineer") => {
    const hired = await request(board).post(`/api/companies/${companyId}/agent-hires`).send({ name, role, adapterType: "process" });
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    const id = hired.body.agent.id as string, key = `pcp_${randomUUID()}`;
    await db.insert(agentApiKeys).values({ companyId, agentId: id, name, responsibleUserId: userId, scopeConfig: { kind: "standard" },
      keyHash: createHash("sha256").update(key).digest("hex") });
    return { id, get: (path: string) => request(keyed).get(`/api${path}`).set("Authorization", `Bearer ${key}`),
      patch: (path: string, body: object) => request(keyed).patch(`/api${path}`).set("Authorization", `Bearer ${key}`).send(body) };
  };
  const reader = await hire("Named reader"), other = await hire("Other agent"), ceo = await hire("Chief", "ceo");
  const [project] = await db.insert(projects).values({ companyId, name: "Outside text", status: "in_progress" }).returning();
  const limitedId = randomUUID();
  await db.insert(agents).values({ id: limitedId, companyId, name: "Limited", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {},
    permissions: { trustPreset: LOW_TRUST_REVIEW_PRESET, authorizationPolicy: { trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId, projectIds: [project!.id] } } } });
  await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: limitedId, membershipRole: "member", status: "active" });
  const [task] = await db.insert(issues).values({ companyId, projectId: project!.id, title: "Read upstream", status: "in_progress", assigneeAgentId: limitedId, responsibleUserId: userId }).returning();
  const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: limitedId, status: "running", contextSnapshot: { issueId: task!.id } }).returning();
  await db.update(issues).set({ checkoutRunId: run!.id, executionRunId: run!.id }).where(eq(issues.id, task!.id));
  const limited = app(db, { type: "agent", agentId: limitedId, companyId, runId: run!.id, source: "agent_jwt" });
  const text = `OUTSIDE-TEXT-${randomUUID()}`;
  for (const key of ["result", "notes"]) {
    const saved = await request(limited).put(`/api/issues/${task!.id}/documents/${key}`).send({ title: text, format: "markdown", body: text });
    expect(saved.status, JSON.stringify(saved.body)).toBe(201);
  }
  const said = await request(limited).post(`/api/issues/${task!.id}/comments`).send({ body: text });
  expect(said.status, JSON.stringify(said.body)).toBe(201);
  const permissions = `/agents/${limitedId}/interaction-permissions`;
  const name = (ids: string[] | null) => request(board).patch(`/api${permissions}`).send({ quarantinedResultReaderAgentIds: ids });
  return { companyId, limitedId, limited, reader, other, ceo, taskId: task!.id, commentId: said.body.id as string, text, permissions, name };
}

describeEmbeddedPostgres("named readers of a low-trust agent's quarantined result", () => {
  const ctx = useEmbeddedPostgres("quarantined-result-readers");

  it("opens the result to the named reader alone, until a person takes the name off", async () => {
    const f = await seed(ctx.db), result = `/issues/${f.taskId}/documents/result`;
    expect((await f.reader.get(result)).body.body).toBe(LOW_TRUST_QUARANTINED_BODY);

    const named = await f.name([f.reader.id]);
    expect(named.status, JSON.stringify(named.body)).toBe(200);
    expect(named.body.overrides).toEqual({ quarantinedResultReaderAgentIds: [f.reader.id] });
    const opened = await f.reader.get(result);
    expect(opened.status).toBe(200);
    expect(opened.body).toMatchObject({ title: f.text, body: f.text, sourceTrust: { disposition: "quarantined", sourceAgentId: f.limitedId } });
    const closed = await f.other.get(result);
    expect(closed.status).toBe(200);
    expect(JSON.stringify(closed.body)).not.toContain(f.text);
    const [stored] = await ctx.db.select({ sourceTrust: documents.sourceTrust }).from(documents).where(eq(documents.id, opened.body.id));
    expect(stored!.sourceTrust?.disposition).toBe("quarantined");

    expect((await f.name(null)).body.overrides).toEqual({});
    expect((await f.reader.get(result)).body.body).toBe(LOW_TRUST_QUARANTINED_BODY);
  }, 60_000);

  it("keeps everything but that one read from the named reader", async () => {
    const f = await seed(ctx.db), task = `/issues/${f.taskId}`;
    expect((await f.name([f.reader.id])).status).toBe(200);
    for (const path of ["/documents", "/documents/notes", "/documents/result/revisions", "/comments", "/heartbeat-context", ""]) {
      const answer = await f.reader.get(task + path);
      expect(answer.status, `${path} ${JSON.stringify(answer.body)}`).toBe(200);
      expect(JSON.stringify(answer.body), path).not.toContain(f.text);
    }
    const wake = await buildPaperclipWakePayload({ db: ctx.db, companyId: f.companyId, agentId: f.reader.id,
      contextSnapshot: { issueId: f.taskId, wakeReason: "issue_commented", wakeCommentIds: [f.commentId] } });
    expect(JSON.stringify(wake)).toContain(f.commentId);
    expect(JSON.stringify(wake)).not.toContain(f.text);

    // The same document on a task that its author no longer holds.
    await ctx.db.update(issues).set({ assigneeAgentId: f.other.id, checkoutRunId: null, executionRunId: null }).where(eq(issues.id, f.taskId));
    expect((await f.reader.get(`${task}/documents/result`)).body.body).toBe(LOW_TRUST_QUARANTINED_BODY);
  }, 60_000);

  it("lets only a person change the list", async () => {
    const f = await seed(ctx.db), list = { quarantinedResultReaderAgentIds: [f.other.id] };
    expect((await f.name([f.reader.id])).status).toBe(200);
    expect((await request(f.limited).patch(`/api${f.permissions}`).send(list)).status).toBe(403);
    for (const agent of [f.reader, f.other, f.ceo]) expect((await agent.patch(f.permissions, list)).status).toBe(403);
    const around = await f.ceo.patch(`/agents/${f.limitedId}/permissions`, { canCreateAgents: false, canAssignTasks: true, interactions: list });
    expect(around.status).toBe(400);
    expect((await f.ceo.patch(`/agents/${f.limitedId}`, { permissions: { interactions: list } })).status).toBe(422);
    // A save of other permissions keeps the list; a name that is no agent of this company, or the author itself, is refused.
    const kept = await f.ceo.patch(`/agents/${f.limitedId}/permissions`, { canCreateAgents: false, canAssignTasks: true });
    expect(kept.status, JSON.stringify(kept.body)).toBe(200);
    for (const id of [randomUUID(), f.limitedId]) expect((await f.name([id])).status).toBe(422);
    const [saved] = await ctx.db.select({ permissions: agents.permissions }).from(agents).where(eq(agents.id, f.limitedId));
    expect(saved!.permissions.interactions).toEqual({ quarantinedResultReaderAgentIds: [f.reader.id] });
    expect((await f.other.get(`/issues/${f.taskId}/documents/result`)).body.body).toBe(LOW_TRUST_QUARANTINED_BODY);
  }, 60_000);
});
