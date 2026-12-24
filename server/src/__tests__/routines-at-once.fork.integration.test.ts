import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { routineService } from "../services/routines.js";

// Fork: a routine's start holds its lock, and with it a connection of the pool, while it creates the task and asks for a
// run. Both need connections of their own. As many starts at once as the pool has connections stand still for good.
const support = await getEmbeddedPostgresTestSupport();
const POOL = 3;

describe.skipIf(!support.supported)("routines that start at the same time", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let outside: ReturnType<typeof createDb>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-routines-at-once-");
    outside = createDb(database.connectionString, { maxConnections: 2 });
  }, 90_000);
  afterAll(async () => {
    await outside?.$client.end({ timeout: 1 });
    await database?.cleanup();
  });

  it.each([["routines", POOL], ["starts of one routine", 1]])("starts as many %s at once as the pool has connections", async (_what, count) => {
    const name = `routines-at-once-${count}`;
    db = createDb(database.connectionString, { maxConnections: POOL, applicationName: name });
    const companyId = randomUUID(), agentId = randomUUID();
    await outside.insert(companies).values({ id: companyId, name: "Made up", issuePrefix: `R${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: "made-up-person" });
    await outside.insert(agents).values({ id: agentId, companyId, name: "Made up", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const woken: unknown[] = [];
    const service = routineService(db, { heartbeat: { wakeup: async (_agent, options) => {
      // A stand-in for the start of a run: it takes a moment, in which the others begin, and it needs a connection too.
      await new Promise(resolve => setTimeout(resolve, 300));
      await db.transaction(async tx => { await tx.select({ id: agents.id }).from(agents); });
      woken.push(options.payload?.issueId);
      return null;
    } } });
    const routines: { id: string }[] = [];
    for (let index = 0; index < count; index++) routines.push(await service.create(companyId, { title: `Made up ${index}`, assigneeAgentId: agentId,
      priority: "medium", status: "active", concurrencyPolicy: "always_enqueue", catchUpPolicy: "skip_missed", variables: [] }, {}));

    let done = false;
    const starting = Promise.all(Array.from({ length: POOL }, (_, index) =>
      service.runRoutine(routines[index % count]!.id, { source: "api" }, {})));
    starting.then(() => { done = true; }, () => { done = true; });
    try {
      try { await expect.poll(() => done, { timeout: 20_000 }).toBe(true); }
      catch {
        const [{ n }] = await outside.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
          where application_name = ${name} and xact_start is not null`);
        throw new Error(`The server stands still: ${n} of ${POOL} connections wait inside a transaction`);
      }
      const runs = await starting;
      expect(runs.map(run => run.status)).toEqual(Array(POOL).fill("issue_created"));
      expect(woken.sort()).toEqual(runs.map(run => run.linkedIssueId).sort());
      expect(await outside.$count(issues, sql`${issues.companyId} = ${companyId}`)).toBe(POOL);
    } finally {
      await outside.execute(sql`select pg_terminate_backend(pid) from pg_stat_activity where application_name = ${name}`);
      await db.$client.end({ timeout: 1 });
    }
  }, 60_000);
});
