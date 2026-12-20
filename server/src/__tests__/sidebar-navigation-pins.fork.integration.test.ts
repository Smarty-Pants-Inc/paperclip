// Fork-only suite: a person's Smarts pins and their order are kept on the server, one list per person per
// company, through GET and PUT /api/companies/:companyId/sidebar-preferences/me/navigation-pins. It drives the two
// routes over HTTP on a real database. Upstream's sidebar preference route tests stay untouched.
import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { activityLog, companyUserSidebarPreferences } from "@paperclipai/db";
import { sidebarPreferenceRoutes } from "../routes/sidebar-preferences.js";
import {
  describeEmbeddedPostgres,
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("a person's sidebar pins are kept on the server, per person per company (fork)", () => {
  // Each case seeds its own companies, so nothing is reset between cases.
  const ctx = useEmbeddedPostgres("sidebar-navigation-pins-");
  const path = (companyId: string) => `/api/companies/${companyId}/sidebar-preferences/me/navigation-pins`;
  const appFor = (actor: Parameters<typeof routeApp>[1]) => routeApp(ctx.db, actor, sidebarPreferenceRoutes);
  const storedPins = async (companyId: string, userId: string) => (await ctx.db.select().from(companyUserSidebarPreferences)
    .where(and(eq(companyUserSidebarPreferences.companyId, companyId), eq(companyUserSidebarPreferences.userId, userId))))[0]?.navigationPins;

  it("reads null before the first save, then the saved order, with duplicates removed", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const app = appFor(a.actor);
    expect((await request(app).get(path(a.companyId))).body).toMatchObject({ pins: null, updatedAt: null });

    const task = `task:${a.companyId}:${randomUUID()}`;
    const saved = await request(app).put(path(a.companyId)).send({ pins: ["/routines", "new-task", task, "/routines", "/issues"] });
    expect(saved.status).toBe(200);
    expect(saved.body.pins).toEqual(["/routines", "new-task", task, "/issues"]);

    const read = await request(app).get(path(a.companyId));
    expect(read.body.pins).toEqual(["/routines", "new-task", task, "/issues"]);
    expect(await storedPins(a.companyId, a.userId)).toEqual(["/routines", "new-task", task, "/issues"]);
  });

  it("refuses another company's pin and a pin of no known shape, and leaves the saved list as it was", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const b = await seedCompanyWithBoardAccess(ctx.db, "Pins B");
    const app = appFor(a.actor);
    await request(app).put(path(a.companyId)).send({ pins: ["/apps"] }).expect(200);

    const foreign = await request(app).put(path(a.companyId)).send({ pins: ["/apps", `task:${b.companyId}:${randomUUID()}`] });
    expect(foreign.status).toBe(400);
    const unknown = await request(app).put(path(a.companyId)).send({ pins: ["javascript:alert(1)"] });
    expect(unknown.status).toBe(400);
    const tooMany = await request(app).put(path(a.companyId)).send({ pins: Array.from({ length: 101 }, (_, i) => `/page-${i}`) });
    expect(tooMany.status).toBe(400);

    expect(await storedPins(a.companyId, a.userId)).toEqual(["/apps"]);
    expect(await storedPins(b.companyId, a.userId)).toBeUndefined();
  });

  it("refuses a company the person cannot reach, and a request with no session, and changes nothing", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const b = await seedCompanyWithBoardAccess(ctx.db, "Pins B");
    await request(appFor(b.actor)).put(path(b.companyId)).send({ pins: ["/skills"] }).expect(200);

    const fromA = appFor(a.actor);
    expect((await request(fromA).get(path(b.companyId))).status).toBe(403);
    expect((await request(fromA).put(path(b.companyId)).send({ pins: ["/apps"] })).status).toBe(403);
    const anonymous = appFor({ type: "none" } as never);
    expect((await request(anonymous).get(path(b.companyId))).status).toBe(401);
    expect((await request(anonymous).put(path(b.companyId)).send({ pins: ["/apps"] })).status).toBe(401);

    expect(await storedPins(b.companyId, b.userId)).toEqual(["/skills"]);
    expect(await storedPins(b.companyId, a.userId)).toBeUndefined();
  });

  it("keeps each person's list apart in one company, and logs the count of a save, not the pins", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const otherUserId = `user-${randomUUID()}`;
    const other = { ...a.actor, userId: otherUserId };
    await request(appFor(a.actor)).put(path(a.companyId)).send({ pins: ["/routines", "/issues"] }).expect(200);
    await request(appFor(other)).put(path(a.companyId)).send({ pins: ["/decisions"] }).expect(200);

    expect((await request(appFor(a.actor)).get(path(a.companyId))).body.pins).toEqual(["/routines", "/issues"]);
    expect((await request(appFor(other)).get(path(a.companyId))).body.pins).toEqual(["/decisions"]);

    const rows = await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.companyId, a.companyId), eq(activityLog.action, "sidebar_preferences.navigation_pins_updated")));
    const details = rows.map(row => row.details as { userId: string; count: number });
    expect(details.sort((x, y) => x.userId.localeCompare(y.userId)))
      .toEqual([{ userId: a.userId, count: 2 }, { userId: otherUserId, count: 1 }].sort((x, y) => x.userId.localeCompare(y.userId)));
  });
  it("saves a change only on the list it was made on, so a second client cannot erase the first one's pin", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const app = appFor(a.actor);
    await request(app).put(path(a.companyId)).send({ pins: ["/apps"], expected: null }).expect(200);
    // Client 1 pins Routines on the list it read.
    await request(app).put(path(a.companyId)).send({ pins: ["/apps", "/routines"], expected: ["/apps"] }).expect(200);
    // Client 2 still holds the older list, and pins Skills on it.
    const stale = await request(app).put(path(a.companyId)).send({ pins: ["/apps", "/skills"], expected: ["/apps"] });
    expect(stale.status).toBe(409);
    expect(stale.body.current.pins).toEqual(["/apps", "/routines"]);
    expect(await storedPins(a.companyId, a.userId)).toEqual(["/apps", "/routines"]);
    // Made again on the list the server returned, the change keeps both pins.
    await request(app).put(path(a.companyId)).send({ pins: ["/apps", "/routines", "/skills"], expected: stale.body.current.pins }).expect(200);
    expect(await storedPins(a.companyId, a.userId)).toEqual(["/apps", "/routines", "/skills"]);
  });

  it("imports a browser's list only while nothing was saved", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const app = appFor(a.actor);
    await request(app).put(path(a.companyId)).send({ pins: ["new-task", "/projects"], expected: null }).expect(200);
    const late = await request(app).put(path(a.companyId)).send({ pins: ["new-task", "/issues", "/decisions", "/apps"], expected: null });
    expect(late.status).toBe(409);
    expect(await storedPins(a.companyId, a.userId)).toEqual(["new-task", "/projects"]);
  });

  it("lets a viewer keep their own pins, as with Recents", async () => {
    const a = await seedCompanyWithBoardAccess(ctx.db, "Pins A");
    const viewerId = `user-${randomUUID()}`;
    const viewer = { ...a.actor, userId: viewerId, memberships: [{ companyId: a.companyId, membershipRole: "viewer", status: "active" }] };
    const app = appFor(viewer as typeof a.actor);
    await request(app).put(path(a.companyId)).send({ pins: ["/issues", "/apps"], expected: null }).expect(200);
    expect((await request(app).get(path(a.companyId))).body.pins).toEqual(["/issues", "/apps"]);
    expect(await storedPins(a.companyId, viewerId)).toEqual(["/issues", "/apps"]);
  });
});
