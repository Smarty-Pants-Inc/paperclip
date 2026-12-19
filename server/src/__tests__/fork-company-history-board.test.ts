// test-budget:allow-standalone-db: caught board DELETE data loss, isolated database and real owner-role middleware
import { createHash, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentApiKeys, authUsers, boardApiKeys, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, type Db,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { companyRoutes } from "../routes/companies.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("board company deletion retains history before any side effect", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const app = express();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-history-board-");
    db = createDb(database.connectionString);
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api/companies", companyRoutes(db));
    app.use(errorHandler);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({timeout:5}); await database?.cleanup(); }, 60_000);

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    const key = `board-${randomUUID()}`;
    await db.insert(companies).values({id:companyId,name:"Delete test",issuePrefix:`K${companyId.slice(0,7)}`});
    await db.insert(authUsers).values({ id:userId, name:"Owner",email:`${userId}@example.test`,createdAt:new Date(),updatedAt:new Date() });
    await db.insert(companyMemberships).values({companyId,principalType:"user",principalId:userId,membershipRole:"owner",status:"active"});
    await db.insert(boardApiKeys).values({ userId, name:"Board", keyHash:createHash("sha256").update(key).digest("hex") });
    const remove = () => request(app).delete(`/api/companies/${companyId}`).set("authorization",`Bearer ${key}`);
    return {companyId, agentId, userId, remove};
  }

  // Compare every scoped row, not only the count of runs. Only digests enter failures.
  async function snapshot(companyId: string) {
    const tables = await db.execute<{name:string}>(sql`select c.relname as name from pg_class c
      join pg_namespace n on n.oid=c.relnamespace join pg_attribute a on a.attrelid=c.oid
      where n.nspname='public' and c.relkind in ('r','p') and a.attname='company_id' and not a.attisdropped order by c.relname`);
    const branches = ["companies", ...tables.map(t=>t.name)].map(name => sql`
      select ${name}::text as name,count(*)::int as rows,md5(string_agg(md5(to_jsonb(t)::text),',' order by md5(to_jsonb(t)::text))) as digest
      from ${sql.identifier(name)} t where ${sql.identifier(name === "companies" ? "id" : "company_id")}::text=${companyId} having count(*)>0`);
    return [...await db.execute(sql`${sql.join(branches,sql` union all `)} order by name`)];
  }

  it.each(["succeeded", "cancelled"])("keeps the only %s run and event without a cost row, on repeated owner requests", async status => {
    const {companyId,agentId,remove} = await fixture();
    await db.insert(agents).values({id:agentId,companyId,name:"Worker",adapterType:"process",
      ...(status === "succeeded" ? {status:"terminated",lifecycleState:"terminated" as const} : {status:"idle"})});
    await db.insert(agentApiKeys).values({companyId,agentId,name:"Worker",keyHash:createHash("sha256").update(randomUUID()).digest("hex")});
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({id:runId,companyId,agentId,status});
    await db.insert(heartbeatRunEvents).values({companyId,agentId,runId,seq:1,eventType:"lifecycle"});
    const before = await snapshot(companyId);
    const responses = [];
    for (let i=0; i<2; i++) {
      const res = await remove();
      responses.push([res.status,res.body.code]);
      expect.soft(await snapshot(companyId)).toEqual(before);
    }
    expect(responses).toEqual([[409,"company_run_history_retained"],[409,"company_run_history_retained"]]);
  });

  it("still deletes a never-run empty company", async () => {
    const {companyId,remove} = await fixture();
    expect((await remove()).status).toBe(200);
    expect(await db.select({id:companies.id}).from(companies).where(eq(companies.id,companyId))).toHaveLength(0);
  });
});
