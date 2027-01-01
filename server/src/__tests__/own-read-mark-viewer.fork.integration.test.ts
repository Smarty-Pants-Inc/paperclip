import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { companyMemberships, issueReadStates, issues } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import {
  describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres, type BoardActor,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a person's own read mark", () => {
  const ctx = useEmbeddedPostgres("own-read-mark-");
  const routes = (db: typeof ctx.db) => issueRoutes(db, {} as never);
  const marks = (issueId: string) => ctx.db.select({ userId: issueReadStates.userId }).from(issueReadStates).where(eq(issueReadStates.issueId, issueId));

  async function seed(role: "viewer" | "operator") {
    const { companyId, actor, userId: ownerId } = await seedCompanyWithBoardAccess(ctx.db, `Read marks ${role}`);
    const userId = `${role}-${randomUUID()}`, membership = { companyId, membershipRole: role, status: "active" };
    await ctx.db.insert(companyMemberships).values({ ...membership, principalType: "user", principalId: userId });
    const person: BoardActor = { ...actor, userId, source: "session", isInstanceAdmin: false, memberships: [membership] };
    const [open, hidden] = await ctx.db.insert(issues).values([
      { companyId, title: "Open task", createdByUserId: ownerId },
      { companyId, title: "Private task", createdByUserId: ownerId, visibility: "private" as const },
    ]).returning();
    return { companyId, person, open: open!, hidden: hidden! };
  }

  it.each(["viewer", "operator"] as const)("%s: sets and takes off their own mark, and learns nothing of a private task", async (role) => {
    const { person, open, hidden } = await seed(role);
    const app = routeApp(ctx.db, person, routes);
    expect((await request(app).post(`/api/issues/${open.id}/read`).send({})).status).toBe(200);
    expect(await marks(open.id)).toEqual([{ userId: person.userId }]);
    expect((await request(app).delete(`/api/issues/${open.id}/read`)).body).toEqual({ id: open.id, removed: true });
    expect(await marks(open.id)).toEqual([]);

    const missing = await request(app).post(`/api/issues/${randomUUID()}/read`).send({});
    for (const answer of [await request(app).post(`/api/issues/${hidden.id}/read`).send({}), await request(app).delete(`/api/issues/${hidden.id}/read`)]) {
      expect([answer.status, answer.body]).toEqual([404, missing.body]);
    }
    expect(await marks(hidden.id)).toEqual([]);
  });

  it("still refuses a viewer's change to the task, a viewer's board key and a suspended member", async () => {
    const { companyId, person, open } = await seed("viewer");
    const as = (actor: BoardActor) => routeApp(ctx.db, actor, routes);
    expect((await request(as(person)).patch(`/api/issues/${open.id}`).send({ title: "Changed" })).status).toBe(403);
    const suspended = { ...person, memberships: [{ companyId, membershipRole: "viewer", status: "suspended" }] };
    for (const denied of [{ ...person, source: "board_key" }, suspended]) {
      expect((await request(as(denied)).post(`/api/issues/${open.id}/read`).send({})).status).toBe(403);
      expect((await request(as(denied)).delete(`/api/issues/${open.id}/read`)).status).toBe(403);
    }
    expect(await marks(open.id)).toEqual([]);
    expect((await ctx.db.select({ title: issues.title }).from(issues).where(eq(issues.id, open.id)))[0]?.title).toBe("Open task");
  });
});
