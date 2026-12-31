// test-budget:allow-standalone-db: writes entries through the real routes and reads what the database holds and answers.
import { randomBytes, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { issueRoutes } from "../routes/issues.js";
import { activityService } from "../services/activity.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// A task's history comes in a bounded form: an entry says which tasks it added or removed, not every task ever named on this
// one, and one answer has a highest number of entries. Older entries still hold the whole list; no reading brings it along.
describe.skipIf(!support.supported)("a task's history comes in a bounded form", () => {
  type Named = Array<{ id: string }>;
  type Entry = { id: string; action: string; entityId: string; details: Record<string, any> | null; actorName?: string };
  const highest = 5000;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("issue-activity-size-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function company() {
    const userId = randomUUID(), prefix = "S" + randomBytes(3).toString("hex").toUpperCase();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const [row] = await db.insert(companies).values({ name: "Team", issuePrefix: prefix, issueCounter: 1000 }).returning();
    const companyId = row!.id;
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true,
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]), activityRoutes(db));
    app.use(errorHandler);
    const send = async (method: "post" | "patch" | "put", path: string, body: object) => {
      const response = await request(app)[method](`/api${path}`).send(body);
      expect(response.status, JSON.stringify(response.body).slice(0, 500)).toBeLessThan(300);
      return response.body;
    };
    const read = async (path: string) => {
      const response = await request(app).get(`/api${path}`);
      expect(response.status).toBe(200);
      return { entries: response.body as Entry[], truncated: response.headers["x-activity-truncated"] };
    };
    return { companyId, prefix, send, read };
  }

  it("writes what a comment, a new task, a change and a document added or removed, and not the whole list", async () => {
    const f = await company();
    const others = await db.insert(issues).values(Array.from({ length: 301 }, (_, n) => ({
      companyId: f.companyId, title: `Other task with an ordinary title ${n}`, issueNumber: n + 1, identifier: `${f.prefix}-${n + 1}`,
    }))).returning({ id: issues.id, identifier: issues.identifier });
    const last = others.at(-1)!, names = others.slice(0, 300).map(other => other.identifier).join(" ");
    const task = await f.send("post", `/companies/${f.companyId}/issues`, { title: "Long task", description: `Collects ${names}` });
    const saved = async (action: string) => (await db.select().from(activityLog)
      .where(and(eq(activityLog.entityId, task.id), eq(activityLog.action, action)))
      .orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1))[0]!.details as Record<string, any>;
    const ids = (named: Named | undefined) => (named ?? []).map(other => other.id);

    expect(ids((await saved("issue.created")).addedReferencedIssues)).toHaveLength(300);
    await f.send("post", `/issues/${task.id}/comments`, { body: "Nothing new here." });
    const plain = await saved("issue.comment_added");
    await f.send("post", `/issues/${task.id}/comments`, { body: `See ${last.identifier} too.` });
    const naming = await saved("issue.comment_added");
    await f.send("put", `/issues/${task.id}/documents/notes`, { title: "Notes", format: "markdown", body: "Nothing new here." });
    const document = await saved("issue.document_created");
    await f.send("patch", `/issues/${task.id}`, { description: "Collects nothing now." });
    const change = await saved("issue.updated");

    expect(plain).not.toHaveProperty("addedReferencedIssues");
    expect(ids(naming.addedReferencedIssues)).toEqual([last.id]);
    expect(ids(change.removedReferencedIssues)).toHaveLength(300);
    for (const details of [plain, naming, document]) expect(JSON.stringify(details).length).toBeLessThan(2_000);
    const [whole] = await db.select({ n: sql<number>`count(*)::int` }).from(activityLog)
      .where(and(eq(activityLog.companyId, f.companyId), sql`${activityLog.details} ? 'currentReferencedIssues'`));
    expect(whole!.n).toBe(0);
  }, 120_000);

  /** A task with `count` older entries: the newest one is number 1. All but four of them hold the whole list. */
  async function oldTask(f: Awaited<ReturnType<typeof company>>, count: number) {
    const [task] = await db.insert(issues).values({ companyId: f.companyId, title: "Old task", issueNumber: 1001, identifier: `${f.prefix}-1001` }).returning();
    await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, action, entity_type, entity_id, created_at, details)
      select ${f.companyId}::uuid, 'system', 'server', 'issue.comment_added', 'issue', ${task!.id}, now() - n * interval '1 minute',
        case n when 2 then null when 3 then '"text"'::jsonb when 4 then '["currentReferencedIssues", "text"]'::jsonb when 5 then '{"n": 5}'::jsonb
          else jsonb_build_object('n', n, 'commentId', md5(n::text)::uuid, 'addedReferencedIssues', jsonb_build_array(jsonb_build_object('id', n)),
            'currentReferencedIssues', (select jsonb_agg(jsonb_build_object('id', gen_random_uuid(), 'title', 'Other ' || i)) from generate_series(1, 40) i)) end
      from generate_series(1, ${sql.raw(String(count))}) n`);
    const expected = (n: number) => n === 2 ? null : n === 3 ? "text" : n === 4 ? ["currentReferencedIssues", "text"] : n === 5 ? { n: 5 }
      : { n, commentId: expect.any(String), addedReferencedIssues: [{ id: n }] };
    return { id: task!.id, expected: (length: number) => Array.from({ length }, (_, index) => expected(index + 1)) };
  }

  it("answers with the newest entries, and says when there are older ones", async () => {
    const f = await company();
    const task = await oldTask(f, highest + 10);
    const full = await f.read(`/issues/${task.id}/activity`);
    expect(full.entries).toHaveLength(highest);
    expect(full.entries.map(entry => entry.details)).toEqual(task.expected(highest));
    expect(full.truncated).toBe(String(highest));
    const recent = await f.read(`/issues/${task.id}/activity?view=recent`);
    expect(recent.entries).toEqual(full.entries.slice(0, 50));
    expect(recent.truncated).toBeUndefined();
  }, 120_000);

  it("leaves the whole list out of every reading of entries, and nothing else", async () => {
    const f = await company();
    const task = await oldTask(f, 20);
    const full = await f.read(`/issues/${task.id}/activity`);
    expect(full.entries.map(entry => entry.details)).toEqual(task.expected(20));
    expect(full.truncated).toBeUndefined();

    const service = activityService(db);
    const saved = await db.select().from(activityLog).where(eq(activityLog.entityId, task.id)).orderBy(desc(activityLog.createdAt));
    const rows = saved.map(({ details, ...row }, index) => ({ ...row, details: task.expected(20)[index] }));
    const named = rows.map(row => ({ ...row, actorName: "Paperclip" }));
    expect(await service.forIssue(task.id)).toEqual(rows);
    expect((await service.forIssues(f.companyId, [task.id])).get(task.id)).toEqual(rows);
    expect(await service.forIssueWithActorNames(f.companyId, task.id)).toEqual(named);
    expect(await service.list({ companyId: f.companyId })).toEqual(rows);
    expect(await service.listWithActorNames({ companyId: f.companyId })).toEqual(named);
    const comments = saved.map(row => (row.details as { commentId?: string } | null)?.commentId).filter((id): id is string => Boolean(id));
    const facts = rows.filter(row => (row.details as { commentId?: unknown } | null)?.commentId);
    const byId = <T extends { id: string }>(list: T[]) => [...list].sort((a, b) => a.id.localeCompare(b.id));
    expect(facts).toHaveLength(16);
    expect(byId(await service.inputFactsForIssue(f.companyId, task.id, comments))).toEqual(byId(facts));
    expect(byId((await service.inputFactsForIssues(f.companyId, new Map([[task.id, comments]]))).get(task.id)!)).toEqual(byId(facts));
    expect(byId((await service.inputFactsForIssues(f.companyId, new Map([[task.id, comments], [randomUUID(), comments]]))).get(task.id)!)).toEqual(byId(facts));
  }, 120_000);
});
