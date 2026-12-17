import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterEach, expect, it } from "vitest";
import { activityLog, agents, companyMemberships, goals, issues, projects, companyOnboardingSeeds, userCompanyPreferences } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { requestAttribution } from "../lib/request-attribution.js";
import { onboardingSeedRoutes } from "../routes/onboarding-seed.js";
import {
  describeEmbeddedPostgres,
  resetCompanyIssueFixtures,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

const SEED = {
  revision: "a".repeat(32), mission: "Make robotics boring enough to trust",
  agent: { name: "Ada", role: "Chief of Staff" }, firstTask: { title: "Draft the one-page strategy", details: "One page, no more" },
};
const REVISED = { ...SEED, revision: "b".repeat(32), mission: "Make robotics dependable", agent: { name: "Grace", role: "Head of Ops" } };

/**
 * The first agent is its owner's main agent at once (the seed hires it for them), so its name is fixed like any
 * other main agent's. The seed may still revise it while that same person's onboarding is unfinished.
 */
describeEmbeddedPostgres("onboarding seed and the fixed name of a main agent", () => {
  const ctx = useEmbeddedPostgres("onboarding-seed-name-lock");

  afterEach(async () => {
    await ctx.db.delete(activityLog); await ctx.db.delete(companyOnboardingSeeds); await ctx.db.delete(issues);
    await ctx.db.delete(projects); await ctx.db.delete(agents); await ctx.db.delete(goals);
    await resetCompanyIssueFixtures(ctx.db);
  });

  const post = (app: ReturnType<typeof routeApp>, companyId: string, body: object) =>
    request(app).post(`/api/companies/${companyId}/onboarding-seed`).send(body);
  const agentOf = async (companyId: string) => (await ctx.db.select().from(agents).where(eq(agents.companyId, companyId)))[0]!;

  async function seeded() {
    const company = await seedCompanyWithBoardAccess(ctx.db, "Seed name lock");
    const app = routeApp(ctx.db, company.actor, onboardingSeedRoutes);
    expect((await post(app, company.companyId, SEED)).status).toBe(200);
    return { ...company, app };
  }

  it("lets the same person's revised answers rename the first agent while onboarding is unfinished", async () => {
    const { companyId, app } = await seeded();
    const revised = await post(app, companyId, REVISED);
    expect(revised.status, JSON.stringify(revised.body)).toBe(200);
    expect((await agentOf(companyId)).name).toBe("Grace");
  });

  it("keeps the name fixed once the onboarding first task is closed, and commits none of that revision", async () => {
    const { companyId, app, actor } = await seeded();
    await ctx.db.insert(issues).values({ companyId, title: "Onboarding", status: "done", originKind: "onboarding_first_task", createdByUserId: actor.userId });
    const refused = await post(app, companyId, REVISED);
    expect(refused.status).toBe(403);
    expect((await agentOf(companyId)).name).toBe("Ada");
    expect((await ctx.db.select().from(goals).where(eq(goals.companyId, companyId)))[0]?.title).toBe(SEED.mission);
  });

  it("does not let a different person's seed rename it", async () => {
    const { companyId, actor } = await seeded();
    const other = routeApp(ctx.db, { ...actor, userId: "someone-else" }, onboardingSeedRoutes);
    expect((await post(other, companyId, REVISED)).status).toBe(403);
    expect((await agentOf(companyId)).name).toBe("Ada");
  });

  // The real request path: the attribution middleware tells a signed-in person from a board key.
  const attributedApp = (db: typeof ctx.db, actor: Record<string, unknown>) => {
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
    app.use(requestAttribution());
    app.use("/api", onboardingSeedRoutes(db));
    app.use(errorHandler);
    return app;
  };
  const makePrimaryOf = async (companyId: string, userId: string, agentId: string) => {
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "member" });
    await ctx.db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
  };

  it("does not let the seed rename an agent that another person holds as their primary", async () => {
    const { companyId, actor } = await seeded();
    const app = attributedApp(ctx.db, actor);
    await makePrimaryOf(companyId, "colleague-b", (await agentOf(companyId)).id);
    const refused = await post(app, companyId, REVISED);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect((await agentOf(companyId)).name).toBe("Ada");
    expect((await ctx.db.select().from(goals).where(eq(goals.companyId, companyId)))[0]?.title).toBe(SEED.mission);
  });

  it("does not let the seed rename a lead the person did not create through the seed once someone else chose it", async () => {
    const company = await seedCompanyWithBoardAccess(ctx.db, "Seed pre-existing lead");
    const { companyId, actor } = company;
    const app = attributedApp(ctx.db, actor);
    // A lead the person created earlier, that nobody holds as primary yet.
    const [lead] = await ctx.db.insert(agents).values({ companyId, name: "Existing lead", role: "ceo", adapterType: "process", status: "idle", createdByUserId: actor.userId }).returning();
    expect((await post(app, companyId, SEED)).status).toBe(200); // the seed adopts the lead the person already had
    await makePrimaryOf(companyId, "colleague-b", lead!.id);
    const refused = await post(app, companyId, REVISED);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect((await agentOf(companyId)).name).toBe("Ada");
  });

  it("does not take a board key's seed as the person's own naming of the first agent", async () => {
    const { companyId, actor } = await seeded();
    const keyed = attributedApp(ctx.db, { ...actor, source: "board_key" });
    const refused = await post(keyed, companyId, REVISED);
    expect(refused.status, JSON.stringify(refused.body)).toBe(403);
    expect((await agentOf(companyId)).name).toBe("Ada");
    // The same person signed in still may, while onboarding is unfinished.
    expect((await post(attributedApp(ctx.db, actor), companyId, REVISED)).status).toBe(200);
    expect((await agentOf(companyId)).name).toBe("Grace");
  });
});
