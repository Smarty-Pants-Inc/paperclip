// test-budget:allow-standalone-db: caught lost message; run this exact fixture against both admission orders
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  issues, issueComments, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { companyService } from "../services/companies.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("company pause during comment admission", () => {
  let db: Db, database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    // A split API queues work but does not run the agent in the test process.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    database = await startEmbeddedPostgresTestDatabase("company-late-pause-",{localOnly:true});
    db = createDb(database.connectionString);
  },120_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); vi.unstubAllEnvs(); },60_000);

  it.each(["in_review", "backlog"] as const)("keeps an accepted %s comment when Pause wins after the active precheck", async status => {
    const companyId=randomUUID(), agentId=randomUUID(), issueId=randomUUID(), commentId=randomUUID(), userId=randomUUID();
    await db.insert(authUsers).values({id:userId,name:"Owner",email:`${userId}@example.test`,createdAt:new Date(),updatedAt:new Date()});
    await db.insert(companies).values({id:companyId,name:"Paused during admission",issuePrefix:status === "backlog" ? "LPB" : "LPA",defaultResponsibleUserId:userId});
    await db.insert(companyMemberships).values({companyId,principalId:userId,principalType:"user",membershipRole:"owner",status:"active"});
    await db.insert(agents).values({companyId,id:agentId,name:"Worker",status:"idle",adapterType:"process",
      adapterConfig:{command:process.execPath,args:["-e","process.exit(0)"]}});
    await db.insert(issues).values({companyId,id:issueId,title:"Follow up",status,assigneeAgentId:agentId,responsibleUserId:userId});
    const priorId=randomUUID();
    if (status === "in_review") {
      await db.insert(heartbeatRuns).values({ id: priorId, companyId, agentId, issueId, status: "succeeded",
        finishedAt: new Date(), contextSnapshot: { issueId } });
    }
    await db.insert(issueComments).values({id:commentId,companyId,issueId,authorUserId:userId,body:"Please revise."});
    const hb = heartbeatService(db,{runtimeEnv:{}});
    const start = () => hb.wakeup(agentId, {source:"automation",triggerDetail:"system",reason:"issue_commented",
      payload:{issueId,commentId,mutation:"comment"}, requestedByActorType:"user", requestedByActorId:userId,
      contextSnapshot:{issueId,taskId:issueId,commentId,wakeCommentId:commentId,source:"issue.comment",wakeReason:"issue_commented"}});
    let result!: Promise<PromiseSettledResult<unknown>[]>;
    try {
      await db.transaction(async tx => {
        // The wake reads the old active row under READ COMMITTED. Commit the
        // pause only once this transaction is blocking admission or its FK.
        const [owner] = await tx.execute<{pid:number}>(sql`select pg_backend_pid() as pid`);
        await tx.select({id:companies.id}).from(companies).where(eq(companies.id,companyId)).for("update");
        await tx.update(companies).set({status:"paused"}).where(eq(companies.id,companyId));
        let ended=false;
        // Observe rejection immediately; join the wake after releasing the lock.
        result = Promise.allSettled([start()]).finally(() => { ended = true; });
        const deadline=Date.now()+15_000;
        while (!ended && Date.now()<deadline) {
          const waiting=await db.execute(sql`select 1 from pg_stat_activity where datname=current_database()
            and ${owner!.pid}::int=any(pg_blocking_pids(pid))`);
          if (waiting.length) return;
          await new Promise(resolve=>setImmediate(resolve));
        }
        throw new Error("wake did not reach the locked company");
      });
      const [wake] = await result;
      if (wake!.status === "rejected") throw wake!.reason;
      const receipts=()=>db.select({status:agentWakeupRequests.status,runId:agentWakeupRequests.runId,
        comment:sql<string>`${agentWakeupRequests.payload}->>'commentId'`,
        trigger:sql<string>`${agentWakeupRequests.payload}->'executionWait'->>'trigger'`})
        .from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId,companyId));
      const runs=()=>db.select({id:heartbeatRuns.id}).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId,companyId),ne(heartbeatRuns.id,priorId)));
      const held = await receipts();
      expect({ receipts: held.map(r => r.status), runs: (await runs()).length })
        .toEqual({ receipts: ["deferred_issue_execution"], runs: 0 });
      expect(held).toMatchObject([{ runId: null, comment: commentId, trigger: "pause_lifted" }]);
      await companyService(db).update(companyId,{status:"active"});
      await hb.resumeDeferredExecutionReceipts({companyId});
      await hb.resumeDeferredExecutionReceipts({companyId});
      expect(await runs()).toHaveLength(1);
      expect((await receipts()).every(r=>r.status!=="deferred_issue_execution")).toBe(true);
    } finally {
      await result;
      await hb.drainActiveRunExecutions();
    }
  });
});
