import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, authUsers, companies, companyMemberships, createDb, userCompanyPreferences } from "@paperclipai/db";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentRoutes } from "../routes/primary-agent.js";
import { primaryAgentListingRoutes } from "../routes/primary-agent-listing.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Primary agent listing tests unavailable: ${support.reason}`);

/**
 * PUT /companies/:companyId/primary-agent/me/listing: a person's own switch to take their Smarty off other people's
 * SMARTIES list (GET /companies/:companyId/primary-agents). Real routes, real database: only the request's caller is set.
 */
(support.supported ? describe : describe.skip)("a person's own switch to show or hide their Smarty in SMARTIES", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-primary-agent-listing-");
    db = createDb(temp.connectionString);
  }, 30_000);
  afterAll(async () => { await temp?.cleanup(); });

  type Actor = Express.Request["actor"];
  const signedIn = (companyId: string, userId: string, extra: Partial<Actor> = {}): Actor => ({
    type: "board", source: "session", userId, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: "operator", status: "active" }], ...extra,
  });
  const app = (identity: Actor) => {
    const result = express(); result.use(express.json());
    result.use((req, _res, next) => { req.actor = identity; next(); });
    // Mounted as the server mounts them (server/src/app.ts).
    result.use("/api", primaryAgentRoutes(db));
    result.use("/api", primaryAgentListingRoutes(db));
    result.use(errorHandler);
    return result;
  };
  const now = new Date();
  async function company() {
    const id = randomUUID();
    await db.insert(companies).values({ id, name: "Listing test", issuePrefix: `H${id.slice(0, 7)}` });
    for (const [userId, name] of [["ann", "Ann Archer"], ["bea", "Bea Burns"], ["cy", "Cy Cole"]] as const) {
      await db.insert(authUsers).values({ id: userId, name, email: `${userId}@example.test`, createdAt: now, updatedAt: now }).onConflictDoNothing();
      await db.insert(companyMemberships).values({ companyId: id, principalType: "user", principalId: userId, status: "active", membershipRole: "operator" });
    }
    // The first agent a person creates becomes their primary agent.
    const lifecycle = createAgentLifecycle(db);
    const hire = (name: string, userId: string) => lifecycle.requestHire(id, { name, adapterType: "process", status: "idle" }, { createdByUserId: userId });
    return { id, ann: await hire("Ann's Smarty", "ann"), bea: await hire("Bea's Smarty", "bea"), cy: await hire("Cy's Smarty", "cy") };
  }
  const listedTo = async (companyId: string, userId: string) =>
    ((await request(app(signedIn(companyId, userId))).get(`/api/companies/${companyId}/primary-agents`).expect(200)).body as Array<{ agentId: string }>)
      .map(entry => entry.agentId);
  const setListing = (companyId: string, identity: Actor, body: unknown) =>
    request(app(identity)).put(`/api/companies/${companyId}/primary-agent/me/listing`).send(body as object);

  it("is shown by default, and the person alone hides it from everyone else and shows it again", async () => {
    const c = await company();
    expect((await request(app(signedIn(c.id, "bea"))).get(`/api/companies/${c.id}/primary-agent/me`).expect(200)).body)
      .toEqual({ companyId: c.id, userId: "bea", primaryAgentId: c.bea.id, initialized: true, listed: true, handover: "start" });
    expect(await listedTo(c.id, "ann")).toContain(c.bea.id);

    const hidden = await setListing(c.id, signedIn(c.id, "bea"), { listed: false }).expect(200);
    expect(hidden.body).toEqual({ companyId: c.id, userId: "bea", primaryAgentId: c.bea.id, initialized: true, listed: false, handover: "start" });
    // Off the list for every other person; the others stay listed.
    expect(await listedTo(c.id, "ann")).not.toContain(c.bea.id);
    expect(await listedTo(c.id, "ann")).toContain(c.cy.id);
    expect(await listedTo(c.id, "cy")).not.toContain(c.bea.id);
    // Still the person's own: their own view keeps it, and nothing about who owns it changed.
    expect((await request(app(signedIn(c.id, "bea"))).get(`/api/companies/${c.id}/primary-agent/me`).expect(200)).body)
      .toMatchObject({ primaryAgentId: c.bea.id, listed: false });

    await setListing(c.id, signedIn(c.id, "bea"), { listed: true }).expect(200);
    expect(await listedTo(c.id, "ann")).toContain(c.bea.id);
    expect(await listedTo(c.id, "cy")).toContain(c.bea.id);

    // One record per change, naming the person and the choice, never the agent.
    const records = await db.select().from(activityLog).where(and(eq(activityLog.companyId, c.id), eq(activityLog.action, "primary_agent.listing_updated")));
    expect(records.map(row => [row.actorId, row.entityId, row.details])).toEqual([["bea", "bea", { listed: false }], ["bea", "bea", { listed: true }]]);
    expect(JSON.stringify(records)).not.toContain(c.bea.id);
    // Setting the same value again records nothing.
    await setListing(c.id, signedIn(c.id, "bea"), { listed: true }).expect(200);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, c.id), eq(activityLog.action, "primary_agent.listing_updated")))).toHaveLength(2);
  });

  it("nobody else can hide or show it: not another member, an instance admin, an agent, a key, an assistant connection or a support login", async () => {
    const c = await company();
    await setListing(c.id, signedIn(c.id, "bea"), { listed: false }).expect(200);
    // Another person, even an instance admin, changes only their own row; no route takes someone else's.
    await setListing(c.id, signedIn(c.id, "ann", { isInstanceAdmin: true }), { listed: true }).expect(200);
    await request(app(signedIn(c.id, "ann", { isInstanceAdmin: true }))).put(`/api/companies/${c.id}/primary-agents/bea/listing`).send({ listed: true }).expect(404);
    await setListing(c.id, signedIn(c.id, "ann"), { listed: true, userId: "bea" }).expect(400);
    // Bea's own Smarty, its key, Bea's board key, an assistant connection acting as Bea, a support login as Bea, and the local board.
    const refused: Actor[] = [
      { type: "agent", source: "agent_key", agentId: c.bea.id, companyId: c.id },
      { type: "agent", source: "agent_jwt", agentId: c.bea.id, companyId: c.id, runId: randomUUID() },
      signedIn(c.id, "bea", { source: "board_key" }),
      signedIn(c.id, "bea", { source: "mcp_oauth" }),
      signedIn(c.id, "bea", { source: "cloud_tenant", supportSession: true }),
      { type: "board", source: "local_implicit", userId: "local-board", isInstanceAdmin: true },
    ];
    for (const identity of refused) {
      await setListing(c.id, identity, { listed: true }).expect(403);
    }
    // A person who is not an active member of this company, and a member of another company.
    await setListing(c.id, { ...signedIn(c.id, "bea"), memberships: [{ companyId: c.id, membershipRole: "operator", status: "suspended" }] }, { listed: true }).expect(403);
    const other = await company();
    await setListing(c.id, signedIn(other.id, "bea"), { listed: true }).expect(403);
    // Through all of that, Bea's Smarty stayed hidden.
    expect(await listedTo(c.id, "ann")).not.toContain(c.bea.id);
    expect((await db.select().from(userCompanyPreferences).where(and(eq(userCompanyPreferences.companyId, c.id), eq(userCompanyPreferences.userId, "bea"))))[0]?.primaryAgentListed).toBe(false);
    // A Cloud workspace session of the person themself may set it.
    await setListing(c.id, signedIn(c.id, "bea", { source: "cloud_tenant" }), { listed: true }).expect(200);
    expect(await listedTo(c.id, "ann")).toContain(c.bea.id);
  });

  it("refuses a body that is not exactly { listed: boolean }", async () => {
    const c = await company();
    await setListing(c.id, signedIn(c.id, "bea"), {}).expect(400);
    await setListing(c.id, signedIn(c.id, "bea"), { listed: "no" }).expect(400);
    await setListing(c.id, signedIn(c.id, "bea"), { listed: false, primaryAgentId: c.ann.id }).expect(400);
    expect(await listedTo(c.id, "ann")).toContain(c.bea.id);
  });

  it("the choice stays with the person when an instance admin gives them another primary agent", async () => {
    const c = await company();
    await setListing(c.id, signedIn(c.id, "bea"), { listed: false }).expect(200);
    const next = await createAgentLifecycle(db).requestHire(c.id, { name: "Bea's next Smarty", adapterType: "process", status: "idle" }, { createdByUserId: "ann" });
    await request(app(signedIn(c.id, "ann", { isInstanceAdmin: true }))).put(`/api/companies/${c.id}/primary-agents/bea`).send({ primaryAgentId: next.id }).expect(200);
    const listed = await listedTo(c.id, "cy");
    expect(listed).not.toContain(next.id);
    expect(listed).not.toContain(c.bea.id);
    expect((await request(app(signedIn(c.id, "bea"))).get(`/api/companies/${c.id}/primary-agent/me`).expect(200)).body)
      .toMatchObject({ primaryAgentId: next.id, listed: false });
    // Shown again, the new primary agent is the one listed: the check above is not true by accident.
    await setListing(c.id, signedIn(c.id, "bea"), { listed: true }).expect(200);
    expect(await listedTo(c.id, "cy")).toContain(next.id);
    expect(await listedTo(c.id, "cy")).not.toContain(c.bea.id);
  });
});
