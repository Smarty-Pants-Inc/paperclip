import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, issues, userCompanyPreferences } from "@paperclipai/db";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Primary agent list tests unavailable: ${support.reason}`);

/** GET /companies/:companyId/primary-agents: the sidebar's list of other people's main agents. Real routes, real database. */
(support.supported ? describe : describe.skip)("other people's primary agents list", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-primary-agent-list-");
    db = createDb(temp.connectionString);
  }, 30_000);
  afterAll(async () => { await temp?.cleanup(); });

  const actor = (companyId: string, userId = "user-a"): Express.Request["actor"] => ({
    type: "board", source: "session", userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: "admin", status: "active" }],
  });
  const app = (identity: Express.Request["actor"]) => {
    const result = express(); result.use(express.json());
    result.use((req, _res, next) => { req.actor = identity; next(); });
    result.use("/api", primaryAgentRoutes(db));
    result.use(errorHandler);
    return result;
  };
  const now = new Date();
  const person = (id: string, name: string, email = `${id}@example.test`) =>
    db.insert(authUsers).values({ id, name, email, createdAt: now, updatedAt: now }).onConflictDoNothing();
  async function company(members: Array<[string, "active" | "suspended" | "pending"]> = []) {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "List test", issuePrefix: `L${id.slice(0, 7)}` });
    await db.insert(companyMemberships).values([["user-a", "active"] as const, ...members].map(([principalId, status]) => ({
      companyId: id, principalType: "user", principalId, status, membershipRole: "admin" })));
    return id;
  }
  const create = (companyId: string, name: string, userId: string) => createAgentLifecycle(db).requestHire(companyId, {
    name, adapterType: "process", status: "idle",
  }, { createdByUserId: userId });
  const list = (companyId: string, identity = actor(companyId)) => request(app(identity)).get(`/api/companies/${companyId}/primary-agents`);

  it("lists other people's primary agents with the owner's name, never the caller's own, terminated ones or another company's", async () => {
    const c = await company([["user-b", "active"], ["explicit", "active"]]), other = await company([["user-b", "active"]]);
    await person("user-a", "Ann Archer"); await person("user-b", "Bea Burns"); await person("explicit", "Eli Explicit");
    const a = await create(c, "A-main", "user-a"), b = await create(c, "B-main", "user-b"), gone = await create(c, "Gone-main", "explicit");
    const elsewhere = await create(other, "Elsewhere-main", "user-b");
    // A terminated agent that still sits in a preference row must not be offered.
    await db.update(agents).set({ status: "terminated", lifecycleState: "terminated" }).where(eq(agents.id, gone.id));
    const listed = await list(c).expect(200);
    expect(listed.body).toEqual([{ userId: "user-b", userName: "Bea Burns", agentId: b.id, conversationIssueId: null }]);
    expect(JSON.stringify(listed.body)).not.toContain(a.id);
    expect(JSON.stringify(listed.body)).not.toContain(elsewhere.id);
    const reverse = await list(c, actor(c, "user-b")).expect(200);
    expect(reverse.body.map((entry: { agentId: string }) => entry.agentId)).toEqual([a.id]);
    await list(c, { ...actor(c), memberships: [], companyIds: [] }).expect(403);
    await request(app(actor(c))).get(`/api/companies/${other}/primary-agents`).expect(403);
    // An agent that is nobody's primary agent is refused (a primary agent may read it: primary-agent-peer-directory).
    const worker = await create(c, "A-worker", "user-a");
    await list(c, { type: "agent", source: "agent_key", agentId: worker.id, companyId: c }).expect(403);
  });

  it("omits a person who is no longer an active member, even though their preference and agent remain", async () => {
    const c = await company([["user-b", "active"], ["suspended-user", "suspended"], ["pending-user", "pending"], ["removed-user", "active"]]);
    for (const [id, name] of [["user-a", "Ann Archer"], ["user-b", "Bea Burns"], ["suspended-user", "Sam Suspended"], ["pending-user", "Pat Pending"], ["removed-user", "Rex Removed"]] as const) await person(id, name);
    const b = await create(c, "B-main", "user-b");
    await create(c, "Suspended-main", "suspended-user"); await create(c, "Pending-main", "pending-user"); await create(c, "Removed-main", "removed-user");
    // Removal deletes the membership row; the preference row and the agent stay.
    await db.delete(companyMemberships).where(and(eq(companyMemberships.companyId, c), eq(companyMemberships.principalId, "removed-user")));
    const listed = await list(c).expect(200);
    expect(listed.body).toEqual([{ userId: "user-b", userName: "Bea Burns", agentId: b.id, conversationIssueId: null }]);
    expect(JSON.stringify(listed.body)).not.toMatch(/Sam|Pat|Rex|suspended-user|pending-user|removed-user/);
  });

  it("omits an owner with no user record", async () => {
    const c = await company([["user-b", "active"], ["ghost", "active"]]);
    await person("user-a", "Ann Archer"); await person("user-b", "Bea Burns");
    const b = await create(c, "B-main", "user-b"); await create(c, "Ghost-main", "ghost");
    expect((await list(c).expect(200)).body).toEqual([{ userId: "user-b", userName: "Bea Burns", agentId: b.id, conversationIssueId: null }]);
  });

  it("never returns an email address as the owner's name", async () => {
    const c = await company([["by-email", "active"], ["address-like", "active"], ["plain", "active"]]);
    await person("user-a", "Ann Archer");
    // The sign-up flow saves the email as the display name when none is given.
    await person("by-email", "casey@example.test", "casey@example.test");
    await person("address-like", "Dana <dana@corp.test>", "dana-login@example.test");
    await person("plain", "Pia Plain");
    const byEmail = await create(c, "Email-main", "by-email"), addressLike = await create(c, "Address-main", "address-like"), plain = await create(c, "Plain-main", "plain");
    const listed = await list(c).expect(200);
    expect(listed.body).toEqual(expect.arrayContaining([
      { userId: "by-email", userName: null, agentId: byEmail.id, conversationIssueId: null },
      { userId: "address-like", userName: null, agentId: addressLike.id, conversationIssueId: null },
      { userId: "plain", userName: "Pia Plain", agentId: plain.id, conversationIssueId: null },
    ]));
    expect(JSON.stringify(listed.body)).not.toContain("@");
  });

  it("leaves out the caller's own agent when another person picked it too, and lists a shared agent once per owner", async () => {
    const c = await company([["user-b", "active"], ["user-c", "active"], ["user-d", "active"]]);
    for (const [id, name] of [["user-a", "Ann Archer"], ["user-b", "Bea Burns"], ["user-c", "Cy Cole"], ["user-d", "Dee Dunn"]] as const) await person(id, name);
    const mine = await create(c, "A-main", "user-a"), shared = await create(c, "Shared-main", "user-b");
    // user-b also picked the caller's agent; user-c and user-d both picked the agent user-b made.
    await db.insert(userCompanyPreferences).values([
      { companyId: c, userId: "user-c", primaryAgentId: shared.id, primaryAgentInitialized: true },
      { companyId: c, userId: "user-d", primaryAgentId: shared.id, primaryAgentInitialized: true },
    ]);
    await db.update(userCompanyPreferences).set({ primaryAgentId: mine.id }).where(and(eq(userCompanyPreferences.companyId, c), eq(userCompanyPreferences.userId, "user-b")));
    const listed = await list(c).expect(200);
    expect(JSON.stringify(listed.body)).not.toContain(mine.id);
    expect(listed.body).toEqual([
      { userId: "user-c", userName: "Cy Cole", agentId: shared.id, conversationIssueId: null },
      { userId: "user-d", userName: "Dee Dunn", agentId: shared.id, conversationIssueId: null },
    ]);
  });

  it("names the owner's one conversation with the agent when the caller may read it, and never a private one", async () => {
    const c = await company([["user-b", "active"], ["user-c", "active"]]);
    for (const [id, name] of [["user-a", "Ann Archer"], ["user-b", "Bea Burns"], ["user-c", "Cy Cole"]] as const) await person(id, name);
    const b = await create(c, "B-main", "user-b"), cy = await create(c, "C-main", "user-c");
    const conversation = (agentId: string, userId: string, visibility: "open" | "private") => db.insert(issues).values({
      companyId: c, title: "Chat", status: "in_review", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "waiting", createdByUserId: userId, visibility,
    }).returning().then(rows => rows[0]!);
    const open = await conversation(b.id, "user-b", "open");
    // A conversation someone else holds with that agent is not the owner's.
    await conversation(b.id, "user-c", "open");
    await conversation(cy.id, "user-c", "private");
    const listed = await list(c).expect(200);
    expect(listed.body).toEqual([
      { userId: "user-b", userName: "Bea Burns", agentId: b.id, conversationIssueId: open.id },
      { userId: "user-c", userName: "Cy Cole", agentId: cy.id, conversationIssueId: null },
    ]);
  });

  it("refuses a restricted integration identity (a scoped board key) the team directory", async () => {
    const c = await company([["user-b", "active"]]);
    await person("user-a", "Ann Archer"); await person("user-b", "Bea Burns");
    await create(c, "B-main", "user-b");
    const restricted = (scopes: { channels?: string[]; actions?: string[] }): Express.Request["actor"] => ({
      type: "board", source: "board_key", userId: "user-a", companyIds: [c], keyCompanyId: c, keyScopes: scopes,
      memberships: [{ companyId: c, membershipRole: "admin", status: "active" }],
    } as Express.Request["actor"]);
    await list(c, restricted({ channels: ["eng/backend"], actions: ["issue.read"] })).expect(403);
    await list(c, restricted({ actions: ["issue.read"] })).expect(403);
    // A key scoped to another company is refused too; an unrestricted key for this company is not.
    await list(c, { ...restricted({ actions: ["*"] }), keyCompanyId: randomUUID() }).expect(403);
    await list(c, restricted({ actions: ["*"] })).expect(200);
  });
});
