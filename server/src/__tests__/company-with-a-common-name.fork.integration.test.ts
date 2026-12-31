import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { beforeAll, expect, it } from "vitest";
import { agents, authUsers, companies } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { accessService } from "../services/access.js";
import { companyService } from "../services/companies.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// Fork. Each further company of one name gets one more letter in its prefix from the writer itself, and nothing ends that.
// The page finds its company by that prefix at a reload: the saved chat and Mine have to open however long it has become.
describeEmbeddedPostgres("a company whose name many companies already have", () => {
  const ctx = useEmbeddedPostgres("company-same-name-");
  const owner = `owner-${randomUUID()}`, stranger = `stranger-${randomUUID()}`;
  const NAME = "Harbour Works";
  let last: { id: string; issuePrefix: string };

  /** The server as a signed-in person's browser reaches it. */
  function as(userId: string) {
    const app = express();
    app.use(express.json(), actorMiddleware(ctx.db, { deploymentMode: "authenticated", resolveSession: async () => ({
      session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Person", email: `${userId}@example.test` } }) }));
    app.use("/api/companies", companyRoutes(ctx.db));
    app.use("/api", issueRoutes(ctx.db, {} as never), errorHandler);
    return request(app);
  }

  beforeAll(async () => {
    for (const id of [owner, stranger]) await ctx.db.insert(authUsers).values({ id, name: "Person", email: `${id}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await accessService(ctx.db).promoteInstanceAdmin(owner);
    // Three letters of the name, then one more for each company that has it already: the 31st is the first with 33.
    for (let made = 1; made < 31; made++) await companyService(ctx.db).create({ name: NAME, defaultResponsibleUserId: owner });
    const created = await as(owner).post("/api/companies").send({ name: NAME }).expect(201);
    last = created.body;
  }, 120_000);

  it("opens its saved chat again, with the message in it", async () => {
    expect(last.issuePrefix).toBe(`HAR${"A".repeat(30)}`);
    // The agent is paused: the message is saved, and no run starts.
    const [agent] = await ctx.db.insert(agents).values({ companyId: last.id, name: "Mate", adapterType: "process", status: "paused" }).returning();
    const chat = await as(owner).post(`/api/companies/${last.id}/chats/${agent!.id}`).send({}).expect(200);
    const sent = await as(owner).post(`/api/issues/${chat.body.id}/comments`).send({ body: "When does the tide turn?", clientRequestId: randomUUID() }).expect(201);

    // The address bar carries the prefix in small letters as well.
    for (const prefix of [last.issuePrefix, last.issuePrefix.toLowerCase()]) {
      const reloaded = await as(owner).get(`/api/companies/by-prefix/${prefix}/chats/${agent!.id}/bootstrap`).expect(200);
      expect(reloaded.body).toMatchObject({ companyId: last.id, chat: { id: chat.body.id } });
      expect(reloaded.body.bootstrap.recentComments.comments.map((comment: { id: string; body: string }) => [comment.id, comment.body]))
        .toEqual([[sent.body.id, "When does the tide turn?"]]);
    }
    await refusesOthers(prefix => `/api/companies/by-prefix/${prefix}/chats/${agent!.id}/bootstrap`);
  });

  it("shows its tasks in Mine", async () => {
    const task = await as(owner).post(`/api/companies/${last.id}/issues`).send({ title: "Paint the mole", status: "todo" }).expect(201);
    expect(task.body.identifier.startsWith(`${last.issuePrefix}-`)).toBe(true);
    for (const prefix of [last.issuePrefix, last.issuePrefix.toLowerCase()]) {
      const mine = await as(owner).get(`/api/companies/by-prefix/${prefix}/inbox/mine`).expect(200);
      expect(mine.body).toMatchObject({ companyId: last.id, userId: owner });
      expect(mine.body.issues.map((issue: { id: string }) => issue.id)).toContain(task.body.id);
    }
    await refusesOthers(prefix => `/api/companies/by-prefix/${prefix}/inbox/mine`);
  });

  /** Somebody who is no member learns nothing: the company that exists and the one that doesn't get one answer. */
  async function refusesOthers(path: (prefix: string) => string) {
    const [next] = await ctx.db.select().from(companies).where(eq(companies.issuePrefix, `${last.issuePrefix}A`));
    expect(next).toBeUndefined();
    const existing = await as(stranger).get(path(last.issuePrefix)), missing = await as(stranger).get(path(`${last.issuePrefix}A`));
    expect([existing.status, existing.body]).toEqual([404, { error: "Company not found" }]);
    expect([missing.status, missing.body]).toEqual([existing.status, existing.body]);
  }
});
