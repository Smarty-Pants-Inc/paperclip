import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, createDb, instanceUserRoles } from "@paperclipai/db";
import { accessRoutes } from "../routes/access.js";
import { activityRoutes } from "../routes/activity.js";
import { errorHandler } from "../middleware/index.js";
import { requestAttribution } from "../lib/request-attribution.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Admin company-access activity tests unavailable: ${support.reason}`);

type ActivityRow = {
  id: string;
  action: string;
  actorType: string;
  actorId: string;
  entityType: string;
  entityId: string;
  details: Record<string, unknown> | null;
};

/**
 * An instance admin changes a person's company access with
 * PUT /api/admin/users/:userId/company-access. Every membership whose status
 * changes (archived, reactivated, inserted) publishes company_member activity
 * on that membership's own company, readable through the activity route.
 */
(support.supported ? describe : describe.skip)("instance admin company-access changes publish company member activity", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  const adminId = "root-instance-admin";

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-admin-company-access-member-activity-");
    db = createDb(temp.connectionString);
    const now = new Date();
    await db.insert(authUsers).values({
      id: adminId,
      name: "Instance Admin",
      email: `${adminId}@example.test`,
      createdAt: now,
      updatedAt: now,
    }).onConflictDoNothing();
    await db.insert(instanceUserRoles).values({
      userId: adminId,
      role: "instance_admin",
    }).onConflictDoNothing();
  }, 60_000);

  const app = (companyIds: string[]) => {
    const result = express();
    result.use(express.json());
    result.use((req, _res, next) => {
      req.actor = {
        type: "board",
        source: "session",
        userId: adminId,
        companyIds,
        memberships: companyIds.map((companyId) => ({
          companyId,
          membershipRole: "owner",
          status: "active",
        })),
        isInstanceAdmin: true,
      } as Express.Request["actor"];
      next();
    });
    result.use(requestAttribution());
    result.use("/api", accessRoutes(db, {
      deploymentMode: "authenticated",
      deploymentExposure: "private",
      bindHost: "127.0.0.1",
      allowedHostnames: [],
    }));
    result.use("/api", activityRoutes(db));
    result.use(errorHandler);
    return result;
  };

  async function person(id: string) {
    const now = new Date();
    await db.insert(authUsers).values({
      id,
      name: `Person ${id.slice(0, 8)}`,
      email: `${id}@example.test`,
      createdAt: now,
      updatedAt: now,
    }).onConflictDoNothing();
  }

  async function company(name: string) {
    const id = randomUUID();
    await db.insert(companies).values({
      id,
      name,
      issuePrefix: `S${id.slice(0, 7)}`,
    });
    return id;
  }

  async function membership(companyId: string, userId: string, membershipRole = "operator", status: "active" | "archived" = "active") {
    const [row] = await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status,
      membershipRole,
    }).returning();
    return row!;
  }

  async function activity(companyIds: string[], companyId: string): Promise<ActivityRow[]> {
    const response = await request(app(companyIds)).get(`/api/companies/${companyId}/activity`);
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    return response.body as ActivityRow[];
  }

  const companyMemberEvents = (rows: ActivityRow[], membershipId: string) =>
    rows.filter((row) => row.action.startsWith("company_member.") && row.entityId === membershipId);

  const newRows = (before: ActivityRow[], after: ActivityRow[]) => {
    const seen = new Set(before.map((row) => row.id));
    return after.filter((row) => !seen.has(row.id));
  };

  async function putCompanyAccess(companyIds: string[], userId: string, targetCompanyIds: string[]) {
    return request(app(companyIds))
      .put(`/api/admin/users/${userId}/company-access`)
      .send({ companyIds: targetCompanyIds });
  }

  it("(a) removal archives the dropped membership and publishes one event on that company only", async () => {
    const userId = `person-${randomUUID()}`;
    await person(userId);
    const companyA = await company("Access A");
    const companyB = await company("Access B");
    const membershipA = await membership(companyA, userId);
    const membershipB = await membership(companyB, userId);
    const all = [companyA, companyB];

    const response = await putCompanyAccess(all, userId, [companyA]);
    expect(response.status, JSON.stringify(response.body)).toBe(200);

    const bEvents = companyMemberEvents(await activity(all, companyB), membershipB.id);
    expect(bEvents).toHaveLength(1);
    expect(bEvents[0]).toMatchObject({
      action: "company_member.archived",
      actorType: "user",
      actorId: adminId,
      entityType: "company_membership",
      entityId: membershipB.id,
    });
    expect(JSON.stringify(bEvents[0])).not.toContain(companyA);
    expect(companyMemberEvents(await activity(all, companyA), membershipA.id)).toHaveLength(0);
  });

  it("(b) restore reactivates the membership and publishes one active event on that company", async () => {
    const userId = `person-${randomUUID()}`;
    await person(userId);
    const companyA = await company("Access A");
    const companyB = await company("Access B");
    const membershipB = await membership(companyB, userId);
    const all = [companyA, companyB];

    const removed = await putCompanyAccess(all, userId, [companyA]);
    expect(removed.status, JSON.stringify(removed.body)).toBe(200);
    const before = await activity(all, companyB);

    const restored = await putCompanyAccess(all, userId, [companyA, companyB]);
    expect(restored.status, JSON.stringify(restored.body)).toBe(200);

    const added = newRows(before, await activity(all, companyB))
      .filter((row) => row.action.startsWith("company_member."));
    expect(added).toHaveLength(1);
    expect(added[0]).toMatchObject({
      action: "company_member.updated",
      actorType: "user",
      actorId: adminId,
      entityType: "company_membership",
      entityId: membershipB.id,
      details: { membershipRole: "operator", status: "active" },
    });
    expect(JSON.stringify(added[0])).not.toContain(companyA);
  });

  it("(c) a new membership publishes one event on the added company", async () => {
    const userId = `person-${randomUUID()}`;
    await person(userId);
    const companyA = await company("Access A");
    const companyB = await company("Access B");
    const companyC = await company("Access C");
    await membership(companyA, userId);
    await membership(companyB, userId);
    const all = [companyA, companyB, companyC];
    const before = await activity(all, companyC);

    const response = await putCompanyAccess(all, userId, all);
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const membershipC = (await db.select().from(companyMemberships).where(and(
      eq(companyMemberships.companyId, companyC),
      eq(companyMemberships.principalId, userId),
    )))[0]!;
    expect(membershipC).toBeDefined();

    const added = newRows(before, await activity(all, companyC))
      .filter((row) => row.action.startsWith("company_member."));
    expect(added).toHaveLength(1);
    expect(added[0]).toMatchObject({
      action: "company_member.updated",
      actorType: "user",
      actorId: adminId,
      entityType: "company_membership",
      entityId: membershipC!.id,
      details: { membershipRole: "operator", status: "active" },
    });
    expect(JSON.stringify(added[0])).not.toContain(companyA);
    expect(JSON.stringify(added[0])).not.toContain(companyB);
  });

  it("(d) a request that changes no membership writes no company member activity", async () => {
    const userId = `person-${randomUUID()}`;
    await person(userId);
    const companyA = await company("Access A");
    const companyB = await company("Access B");
    await membership(companyA, userId);
    await membership(companyB, userId);
    const all = [companyA, companyB];
    const before = await Promise.all(all.map(async (companyId) => [companyId, await activity(all, companyId)] as const));

    const response = await putCompanyAccess(all, userId, all);
    expect(response.status, JSON.stringify(response.body)).toBe(200);

    for (const [companyId, rows] of before) {
      const added = newRows(rows, await activity(all, companyId))
        .filter((row) => row.action.startsWith("company_member."));
      expect(added).toHaveLength(0);
    }
  });

  it("(e) a refused request writes no company member activity", async () => {
    const userId = `person-${randomUUID()}`;
    await person(userId);
    const companyA = await company("Access A");
    const companyD = await company("Access D");
    await membership(companyA, userId);
    await membership(companyD, userId, "admin");
    const all = [companyA, companyD];
    const before = await Promise.all(all.map(async (companyId) => [companyId, await activity(all, companyId)] as const));

    const response = await putCompanyAccess(all, userId, [companyA]);
    expect(response.status, JSON.stringify(response.body)).toBe(409);

    for (const [companyId, rows] of before) {
      const added = newRows(rows, await activity(all, companyId))
        .filter((row) => row.action.startsWith("company_member."));
      expect(added).toHaveLength(0);
    }
  });
});
