import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, expect, it } from "vitest";
import type { Db } from "@paperclipai/db";
import { agents, authUsers, companyMemberships, issues, projects, responsibilities } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { onboardingChatRoutes } from "../routes/onboarding-chat.js";
import { responsibilityAutomationRoutes } from "../routes/responsibility-automation.js";
import { responsibilityBarRoutes } from "../routes/responsibility-bars.js";
import { responsibilityDashboardRoutes } from "../routes/responsibility-dashboard.js";
import { responsibilityStatusReportRoutes } from "../routes/responsibility-status-reports.js";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
  type BoardActor,
} from "./helpers/route-test-harness.js";

const conversationRoutes = [
  responsibilityDashboardRoutes,
  responsibilityBarRoutes,
  responsibilityStatusReportRoutes,
  responsibilityAutomationRoutes,
  onboardingChatRoutes,
  issueRoutes,
] as const;

async function seedDashboard(db: Db, name: string) {
  await instanceSettingsService(db).updateExperimental({ enableResponsibilities: true, enableAgentChat: true });
  const seeded = await seedCompanyWithBoardAccess(db, name);
  const secondUserId = `user-${randomUUID()}`;
  await db.insert(authUsers).values([
    { id: seeded.userId, name: "Owner", email: `${seeded.userId}@example.test`, createdAt: new Date(), updatedAt: new Date() },
    { id: secondUserId, name: "Teammate", email: `${secondUserId}@example.test`, createdAt: new Date(), updatedAt: new Date() },
  ]);
  await db.insert(companyMemberships).values({
    companyId: seeded.companyId,
    principalType: "user",
    principalId: secondUserId,
    status: "active",
    membershipRole: "operator",
    updatedAt: new Date(),
  });
  await ensureHumanRoleDefaultGrants(db, {
    companyId: seeded.companyId,
    principalId: secondUserId,
    membershipRole: "operator",
    grantedByUserId: null,
  });
  const secondActor: BoardActor = {
    type: "board",
    source: "session",
    userId: secondUserId,
    companyIds: [seeded.companyId],
    memberships: [{ companyId: seeded.companyId, membershipRole: "operator", status: "active" }],
    isInstanceAdmin: false,
  };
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
  const [responsibility] = await db.insert(responsibilities).values({
    companyId: seeded.companyId,
    ownerUserId: seeded.userId,
    title: "Runway stays comfortable",
    standard: "Runway stays comfortable",
    metricKind: "volume",
    metricName: "Runway",
    metricUnit: "months",
    metricTarget: 12,
    metricCurrent: 14,
    status: "active",
  }).returning();
  return {
    ...seeded,
    secondUserId,
    secondActor,
    agent: agent!,
    project: project!,
    responsibility: responsibility!,
  };
}

describeEmbeddedPostgres("dashboard-created task defaults", () => {
  const ctx = useEmbeddedPostgres("paperclip-dashboard-task-defaults-");

  // The routes wake the conversation's agent in the background; that work is over before the database stops.
  afterEach(async () => {
    await drainHeartbeatRunsToQuiescence(ctx.db, heartbeatService(ctx.db));
  });

  function ownerApp(seeded: Awaited<ReturnType<typeof seedDashboard>>) {
    return routeApp(ctx.db, seeded.actor, ...conversationRoutes);
  }

  function secondMemberApp(seeded: Awaited<ReturnType<typeof seedDashboard>>) {
    return routeApp(ctx.db, seeded.secondActor, ...conversationRoutes);
  }

  // Access and filing are checked apart: a wrong project must not hide who can read the conversation.
  async function expectPrivateUnfiledAndOwnerOnly(
    seeded: Awaited<ReturnType<typeof seedDashboard>>,
    issueId: string,
    originKind: string,
    moment = "created",
  ) {
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, issueId));
    const personalProjects = await ctx.db.select().from(projects).where(and(
      eq(projects.companyId, seeded.companyId),
      eq(projects.personalOwnerUserId, seeded.userId),
    ));
    const ownerRead = await request(ownerApp(seeded)).get(`/api/issues/${issueId}`);
    const secondRead = await request(secondMemberApp(seeded)).get(`/api/issues/${issueId}`);
    console.log("personal conversation", JSON.stringify({
      kind: originKind, moment, owner: ownerRead.status, secondMember: secondRead.status, secondBody: secondRead.body,
      visibility: task?.visibility, filed: task?.projectId !== null, personalProjects: personalProjects.length,
    }));

    expect.soft(task).toMatchObject({ visibility: "private", originKind });
    expect.soft(ownerRead.status, "the owner reads it").toBe(200);
    expect.soft(ownerRead.body).toMatchObject({ id: issueId, visibility: "private" });
    expect.soft(secondRead.status, "another member does not").toBe(404);
    expect.soft(secondRead.body).toEqual({ error: "Issue not found" });
    expect.soft(task?.projectId, "it is filed in no project").toBeNull();
    expect.soft(personalProjects, "no per-person project is made").toHaveLength(0);
  }

  // Setting a conversation private again changes nothing: it is private already.
  async function setPrivateAgain(seeded: Awaited<ReturnType<typeof seedDashboard>>, issueId: string, originKind: string) {
    const response = await request(ownerApp(seeded)).patch(`/api/issues/${issueId}`).send({ visibility: "private" });
    expect.soft(response.status, JSON.stringify(response.body)).toBe(200);
    await expectPrivateUnfiledAndOwnerOnly(seeded, issueId, originKind, "set private again");
  }

  it("keeps a responsibility_dashboard conversation private and unfiled, readable only by its owner", async () => {
    const seeded = await seedDashboard(ctx.db, "Dashboard defaults");
    const response = await request(ownerApp(seeded))
      .post(`/api/companies/${seeded.companyId}/responsibility-dashboard/conversation`)
      .send({ mode: "create", ownerUserId: seeded.userId });
    expect(response.status).toBe(201);
    const issueId = response.body.conversation?.issueId as string | undefined;
    expect(issueId).toBeTruthy();

    await expectPrivateUnfiledAndOwnerOnly(seeded, issueId!, "responsibility_dashboard");
    await setPrivateAgain(seeded, issueId!, "responsibility_dashboard");
  });

  it("keeps a responsibility_bar conversation private and unfiled, readable only by its owner", async () => {
    const seeded = await seedDashboard(ctx.db, "Bar conversation defaults");
    const response = await request(ownerApp(seeded))
      .post(`/api/responsibilities/${seeded.responsibility.id}/bar-conversation`)
      .send({});
    expect(response.status).toBe(201);
    const issueId = response.body.conversation?.issueId as string | undefined;
    expect(issueId).toBeTruthy();

    await expectPrivateUnfiledAndOwnerOnly(seeded, issueId!, "responsibility_bar");
    await setPrivateAgain(seeded, issueId!, "responsibility_bar");
  });

  it("keeps a responsibility_status_update conversation private and unfiled, readable only by its owner", async () => {
    const seeded = await seedDashboard(ctx.db, "Status update defaults");
    const response = await request(ownerApp(seeded))
      .post(`/api/responsibilities/${seeded.responsibility.id}/status-report/request`)
      .send({});
    expect(response.status).toBe(201);
    const [task] = await ctx.db.select().from(issues).where(and(
      eq(issues.companyId, seeded.companyId),
      eq(issues.originKind, "responsibility_status_update"),
      eq(issues.originId, seeded.responsibility.id),
    ));
    expect(task).toBeTruthy();

    await expectPrivateUnfiledAndOwnerOnly(seeded, task!.id, "responsibility_status_update");
    await setPrivateAgain(seeded, task!.id, "responsibility_status_update");
  });

  it("keeps an automation_conversation private and unfiled, readable only by its owner", async () => {
    const seeded = await seedDashboard(ctx.db, "Automation conversation defaults");
    const app = ownerApp(seeded);
    const source = await request(app)
      .post(`/api/companies/${seeded.companyId}/issues`)
      .send({
        title: "Send the weekly investor update",
        description: "Made up task description",
        status: "todo",
        priority: "medium",
        workMode: "standard",
        allowDuplicate: true,
        idempotencyKey: randomUUID(),
      });
    expect(source.status).toBe(201);
    const sourceId = source.body.id as string;

    const response = await request(app)
      .post(`/api/issues/${sourceId}/automation-conversation`)
      .send({});
    expect(response.status).toBe(201);
    const issueId = response.body.conversation?.issueId as string | undefined;
    expect(issueId).toBeTruthy();

    await expectPrivateUnfiledAndOwnerOnly(seeded, issueId!, "automation_conversation");
    await setPrivateAgain(seeded, issueId!, "automation_conversation");
  });

  it("keeps the onboarding_chat conversation private and unfiled, readable only by its owner", async () => {
    const seeded = await seedDashboard(ctx.db, "Onboarding chat defaults");
    const response = await request(ownerApp(seeded))
      .post(`/api/companies/${seeded.companyId}/chats/${seeded.agent.id}/onboarding`);
    expect(response.status).toBe(200);
    const issueId = response.body.id as string | undefined;
    expect(issueId).toBeTruthy();

    await expectPrivateUnfiledAndOwnerOnly(seeded, issueId!, "onboarding_chat");
    await setPrivateAgain(seeded, issueId!, "onboarding_chat");
  });

  it("still files an explicitly private task in the person's My private tasks project", async () => {
    const seeded = await seedDashboard(ctx.db, "Explicit private control");
    const app = ownerApp(seeded);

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

  it("still files an ordinary task that is made private later in the person's My private tasks project", async () => {
    const seeded = await seedDashboard(ctx.db, "Made private later control");
    const app = ownerApp(seeded);
    const created = await request(app)
      .post(`/api/companies/${seeded.companyId}/issues`)
      .send({ title: "A task I make private later", description: "Made up", status: "todo", priority: "medium",
        workMode: "standard", allowDuplicate: true, idempotencyKey: randomUUID() });
    expect(created.status).toBe(201);
    const response = await request(app).patch(`/api/issues/${created.body.id}`).send({ visibility: "private" });
    expect(response.status).toBe(200);
    const personalProjects = await ctx.db.select().from(projects).where(and(
      eq(projects.companyId, seeded.companyId),
      eq(projects.personalOwnerUserId, seeded.userId),
    ));
    expect(personalProjects).toHaveLength(1);
    expect(response.body).toMatchObject({ visibility: "private", projectId: personalProjects[0]!.id });
  });

  it("keeps an API caller's create unchanged when no project or visibility is picked", async () => {
    const seeded = await seedDashboard(ctx.db, "API caller control");
    const app = ownerApp(seeded);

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
