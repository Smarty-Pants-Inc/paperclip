import request from "supertest";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { activityLog, agents, companyOnboardingSeeds, goals, issues, projects } from "@paperclipai/db";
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
  let runnerSelectionSpy: { mockRestore(): void } | undefined;

  beforeEach(async () => {
    const selection = await import("../services/agent-runner-selection.js");
    runnerSelectionSpy = vi.spyOn(selection, "resolveNewAgentRunnerForCompany").mockImplementation(async (_db, _companyId, input) =>
      selection.resolveNewAgentRunner({ ...input, target: { driver: "local", platform: "linux", architecture: "x64" } }));
  });
  afterEach(async () => {
    runnerSelectionSpy?.mockRestore();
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
});
