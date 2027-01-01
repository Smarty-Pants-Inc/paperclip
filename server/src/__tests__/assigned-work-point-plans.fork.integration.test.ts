import { execFile } from "node:child_process";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { agents, companies, createDb, issues, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";

// test-budget:allow-standalone-db: count actual planner calls in an isolated cluster.
it("shares a point plan across singleton deliveries and direct checks and reuses short batch plans", async () => {
  const pg = await startEmbeddedPostgresTestDatabase("point-plans-", { trackPlanning: true });
  const db = createDb(pg.connectionString);
  try {
    await db.execute(sql`create extension pg_stat_statements`);
    const [company] = await db.insert(companies).values({ name: "Review" }).returning();
    const companyId = company!.id;
    const [agent] = await db.insert(agents).values({ companyId, name: "Reviewer" }).returning();
    const [open, done] = await db.insert(issues).values(["todo", "done"].map(status => ({
      companyId, title: status, status, assigneeAgentId: agent!.id,
    }))).returning();
    const [other] = await db.insert(companies).values({ name: "Design", issuePrefix: "DSN" }).returning();
    const [designer] = await db.insert(agents).values({ companyId: other!.id, name: "Designer" }).returning();
    const [design] = await db.insert(issues).values({
      companyId: other!.id, title: "Design", status: "todo", assigneeAgentId: designer!.id,
    }).returning();
    const fixture = fileURLToPath(new URL("./fixtures/assigned-work-point-plans.fork.ts", import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, [
      "--import", "tsx", fixture, companyId, open!.id, done!.id, other!.id, design!.id,
    ], { cwd: import.meta.dirname, env: { ...process.env, POINT_TEST_DATABASE: pg.connectionString } });
    const { results, batches } = JSON.parse(stdout.trim().split("\n").at(-1)!);
    const cycle = [
      [{ id: open!.id, companyId, updatedAt: open!.updatedAt.toISOString() }],
      [], // Same open issue, wrong company on the same connection.
      [{ id: design!.id, companyId: other!.id, updatedAt: design!.updatedAt.toISOString() }],
      [], // Completed issue in the original company.
    ];
    expect(results).toEqual(Array.from({ length: 32 }, (_, i) => cycle[i % cycle.length]));
    expect(batches).toEqual(Array.from({ length: 24 }, (_, i) => cycle[i % 4 < 2 ? 0 : 2]));

    // A named statement alone does not guarantee plan reuse. Count both shapes
    // together even when PostgreSQL normalizes IN (one item) to equality.
    const [stats, short] = await db.execute<{ calls: number; plans: number }>(sql`
      select sum(calls)::int as calls, sum(plans)::int as plans from pg_stat_statements
      where dbid = (select oid from pg_database where datname = current_database())
        and query like 'select %"id", "company_id", "updated_at" from "issues" where %'
        and query like '%agent_wakeup_requests%'
      group by query like '%paperclip:prepare-long%'
      order by query like '%paperclip:prepare-long%' desc `);
    console.info("Assigned-work point checks", stats);
    expect(stats!.calls).toBe(32);
    // Automatic planning tries five custom plans and then a generic one.
    expect(stats!.plans).toBeGreaterThan(0);
    expect(stats!.plans).toBeLessThanOrEqual(6);
    expect(short!.calls).toBe(24);
    expect(short!.plans).toBeGreaterThan(0);
    expect(short!.plans).toBeLessThanOrEqual(12);
  } finally {
    await pg.cleanup();
  }
}, 180_000);
