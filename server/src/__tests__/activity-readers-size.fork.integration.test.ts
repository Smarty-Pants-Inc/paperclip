// test-budget:allow-standalone-db: reads entries as older versions wrote them, through the routes and calls that answer with them.
import { randomBytes, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { userProfileRoutes } from "../routes/user-profiles.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// Older entries still hold the list of every task ever named on theirs. The audit list, a person's page and a plugin's
// search answer without it, and with everything else, newest first. In each case the same person has entries of the same
// minutes in a second company: none of those may show.
describe.skipIf(!support.supported)("readers of single entries leave out the list of all named tasks", () => {
  type Entry = { details: Record<string, unknown> | null };
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("activity-readers-size-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const count = 30;
  async function team() {
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Blake", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await addCompany(userId, "other");
    return addCompany(userId, "own");
  }
  async function addCompany(userId: string, team: string) {
    const prefix = "R" + randomBytes(3).toString("hex").toUpperCase();
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: prefix }).returning();
    const companyId = company!.id;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const [task] = await db.insert(issues).values({ companyId, title: "Old task", issueNumber: 1, identifier: `${prefix}-1` }).returning();
    // Number 1 is the newest. Two entries have no such list: one has no details, one has only its number.
    await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, responsible_user_id, action, entity_type, entity_id, created_at, details)
      select ${companyId}::uuid, 'user', ${userId}, ${userId}, 'issue.comment_added', 'issue', ${task!.id}, now() - n * interval '1 minute',
        case n when 2 then null when 3 then jsonb_build_object('n', n, 'team', ${team}::text) else jsonb_build_object('n', n, 'team', ${team}::text, 'addedReferencedIssues', jsonb_build_array(jsonb_build_object('id', n)),
          'currentReferencedIssues', (select jsonb_agg(jsonb_build_object('id', gen_random_uuid(), 'title', 'Other ' || i)) from generate_series(1, 40) i)) end
      from generate_series(1, ${sql.raw(String(count))}) n`);
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
      next();
    });
    app.use("/api", activityRoutes(db), userProfileRoutes(db));
    app.use(errorHandler);
    const get = async (path: string) => {
      const response = await request(app).get(`/api/companies/${companyId}${path}`);
      expect(response.status, response.text.slice(0, 500)).toBe(200);
      return response;
    };
    return { companyId, userId, get };
  }
  const expected = (from: number, to: number) => Array.from({ length: to - from + 1 }, (_, index) => from + index)
    .map(n => n === 2 ? null : { n, team: "own", ...(n === 3 ? {} : { addedReferencedIssues: [{ id: n }] }) });
  const details = (entries: Entry[]) => entries.map(entry => entry.details);

  it("in the audit list, page by page, for everybody and for one person", async () => {
    const { userId, get } = await team();
    for (const person of ["", `&responsibleUserId=${userId}`]) {
      const first = (await get(`/audit/agent-actions?actorScope=all&limit=20${person}`)).body;
      expect(details(first.items)).toEqual(expected(1, 20));
      const second = (await get(`/audit/agent-actions?actorScope=all&limit=20${person}&cursor=${encodeURIComponent(first.nextCursor)}`)).body;
      expect(details(second.items)).toEqual(expected(21, count));
      expect(second.nextCursor).toBeNull();
    }
  }, 120_000);

  it("on a person's page", async () => {
    const { userId, get } = await team();
    expect(details((await get(`/users/${userId}/profile`)).body.recentActivity)).toEqual(expected(1, 12));
  }, 120_000);

  it("in a plugin's search", async () => {
    const { companyId } = await team();
    const search = (offset: number) => buildHostServices(db, "plugin-record-id", "permissions-extension", createPluginEventBus())
      .authorization.searchAudit({ companyId, limit: 20, offset }) as Promise<Entry[]>;
    expect(details(await search(0))).toEqual(expected(1, 20));
    expect(details(await search(20))).toEqual(expected(21, count));
  }, 120_000);
});
