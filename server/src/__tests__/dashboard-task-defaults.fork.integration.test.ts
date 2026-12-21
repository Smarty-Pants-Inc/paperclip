import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import type { Db } from "@paperclipai/db";
import { agents, issues, projects } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { responsibilityDashboardRoutes } from "../routes/responsibility-dashboard.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

async function seedDashboard(db: Db, name: string) {
  await instanceSettingsService(db).updateExperimental({ enableResponsibilities: true });
  const seeded = await seedCompanyWithBoardAccess(db, name);
  const [agent] = await db.insert(agents).values({
    companyId: seeded.companyId,
    name: "Dashboard guide",
    role: "ceo",
    status: "idle",
    adapterType: "codex_local",
    adapterConfig: {},
  }).returning();
  const [project] = await db.insert(projects).values({
    companyId: seeded.companyId,
    name: "Operations",
    status: "in_progress",
    visibility: "open",
    createdAt: new Date("2026-12-01T00:00:00.000Z"),
  }).returning();
  return { ...seeded, agent: agent!, project: project! };
}

describeEmbeddedPostgres("dashboard-created task defaults", () => {
  const ctx = useEmbeddedPostgres("paperclip-dashboard-task-defaults-");

  it("files a dashboard-created task as open in an ordinary project and creates no personal private project", async () => {
    const seeded = await seedDashboard(ctx.db, "Dashboard defaults");
    const app = routeApp(ctx.db, seeded.actor, responsibilityDashboardRoutes, issueRoutes);

    const response = await request(app)
      .post(`/api/companies/${seeded.companyId}/responsibility-dashboard/conversation`)
      .send({ mode: "create", ownerUserId: seeded.userId });
    expect(response.status).toBe(201);

    const issueId = response.body.conversation?.issueId as string | undefined;
    expect(issueId).toBeTruthy();
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, issueId!));
    expect(task).toMatchObject({ visibility: "open", projectId: seeded.project.id });

    const personalProjects = await ctx.db.select().from(projects).where(and(
      eq(projects.companyId, seeded.companyId),
      eq(projects.personalOwnerUserId, seeded.userId),
    ));
    expect(personalProjects).toHaveLength(0);
  });

  it("still files an explicitly private task in the person's My private tasks project", async () => {
    const seeded = await seedDashboard(ctx.db, "Explicit private control");
    const app = routeApp(ctx.db, seeded.actor, responsibilityDashboardRoutes, issueRoutes);

    const response = await request(app)
      .post(`/api/companies/${seeded.companyId}/issues`)
      .send({
        title: "A task I chose to keep private",
        description: "Made up",
        status: "todo",
        priority: "medium",
        workMode: "standard",
        visibility: "private",
        allowDuplicate: true,
        idempotencyKey: randomUUID(),
      });
    expect(response.status).toBe(201);

    const personalProjects = await ctx.db.select().from(projects).where(and(
      eq(projects.companyId, seeded.companyId),
      eq(projects.personalOwnerUserId, seeded.userId),
    ));
    expect(personalProjects).toHaveLength(1);
    expect(personalProjects[0]).toMatchObject({
      name: "My private tasks",
      visibility: "private",
      personalOwnerUserId: seeded.userId,
    });
    expect(response.body).toMatchObject({
      visibility: "private",
      projectId: personalProjects[0]!.id,
    });
  });

  it("keeps an API caller's create unchanged when no project or visibility is picked", async () => {
    const seeded = await seedDashboard(ctx.db, "API caller control");
    const app = routeApp(ctx.db, seeded.actor, responsibilityDashboardRoutes, issueRoutes);

    const response = await request(app)
      .post(`/api/companies/${seeded.companyId}/issues`)
      .send({
        title: "An API caller's task",
        description: "Made up",
        status: "todo",
        priority: "medium",
        workMode: "standard",
        allowDuplicate: true,
        idempotencyKey: randomUUID(),
      });
    expect(response.status).toBe(201);
    expect(response.body).toMatchObject({ visibility: "open", projectId: null });

    const personalProjects = await ctx.db.select().from(projects).where(and(
      eq(projects.companyId, seeded.companyId),
      eq(projects.personalOwnerUserId, seeded.userId),
    ));
    expect(personalProjects).toHaveLength(0);
  });
});
