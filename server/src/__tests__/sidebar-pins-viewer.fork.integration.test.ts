import { randomUUID } from "node:crypto";
import request from "supertest";
import { expect, it } from "vitest";
import { companyMemberships } from "@paperclipai/db";
import { sidebarPreferenceRoutes } from "../routes/sidebar-preferences.js";
import {
  describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres, type BoardActor,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("personal sidebar pins", () => {
  const ctx = useEmbeddedPostgres("sidebar-pins-");

  it("lets an active viewer save and import only their own pins, not project order", async () => {
    const { companyId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Viewer navigation");
    const userId = `viewer-${randomUUID()}`;
    const membership = { companyId, membershipRole: "viewer", status: "active" };
    await ctx.db.insert(companyMemberships).values({ ...membership, principalType: "user", principalId: userId });
    const viewer = routeApp(ctx.db, { ...actor, userId, memberships: [membership] }, sidebarPreferenceRoutes);
    const url = `/api/companies/${companyId}/sidebar-preferences/me`;
    const edit = { expectedUserId: userId, expectedPinnedNavigation: null, pinnedNavigation: ["/search"] };
    const saved = await request(viewer).put(url).send(edit);
    expect(saved.status).toBe(200);
    expect(saved.body.pinnedNavigation).toEqual(edit.pinnedNavigation);
    expect((await request(viewer).get(url)).body.pinnedNavigation).toEqual(edit.pinnedNavigation);
    const lateImport = await request(viewer).put(url).send({ expectedUserId: userId, importOnly: true, pinnedNavigation: [] });
    expect(lateImport.status).toBe(200);
    expect(lateImport.body.pinnedNavigation).toEqual(edit.pinnedNavigation);
    expect((await request(viewer).put(url).send({ ...edit, expectedUserId: actor.userId })).status).toBe(403);
    expect((await request(viewer).put(url).send({ orderedIds: [] })).status).toBe(403);
  });

  it("denies suspended memberships and board keys scoped to another company", async () => {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Restricted navigation");
    const other = await seedCompanyWithBoardAccess(ctx.db, "Other workspace");
    const url = `/api/companies/${companyId}/sidebar-preferences/me`;
    const edit = { expectedUserId: userId, expectedPinnedNavigation: null, pinnedNavigation: ["/projects"] };
    const suspended: BoardActor = { ...actor, memberships: [{ companyId, membershipRole: "owner", status: "suspended" }] };
    const scoped = { ...actor, source: "board_key", keyCompanyId: other.companyId };
    for (const denied of [suspended, scoped]) {
      expect((await request(routeApp(ctx.db, denied, sidebarPreferenceRoutes)).put(url).send(edit)).status).toBe(403);
    }
    expect((await request(routeApp(ctx.db, actor, sidebarPreferenceRoutes)).get(url)).body.pinnedNavigation).toBeNull();
  });
});
