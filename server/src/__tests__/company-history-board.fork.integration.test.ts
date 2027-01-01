// test-budget:allow-standalone-db: caught board DELETE data loss, isolated database and real owner-role middleware
import { spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentApiKeys, authUsers, boardApiKeys, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  approvalComments, approvals, environmentLeases, executionWorkspaces, inboxDismissals, issues, projects, projectWorkspaces, secretAccessEvents, workspaceRuntimeServices, type Db,
} from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { claimCompanyForDeletion } from "../services/company-deletion.js";
import { errorHandler } from "../middleware/error-handler.js";
import { approvalRoutes } from "../routes/approvals.js";
import { companyRoutes } from "../routes/companies.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { startRuntimeServicesForWorkspaceControl, stopRuntimeServicesForExecutionWorkspace } from "../services/workspace-runtime.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("board company deletion retains history before any side effect", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const app = express();
  let home: string;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("company-history-board-", {localOnly:true});
    db = createDb(database.connectionString);
    home = await mkdtemp(join(tmpdir(),"board-delete-live-"));
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api/companies", companyRoutes(db));
    app.use("/api", approvalRoutes(db));
    app.use("/api", issueRoutes(db,createStorageService(createLocalDiskStorageProvider(join(home,"assets")))));
    app.use(errorHandler);
  }, 120_000);
  afterAll(async () => {
    await db?.$client.end({timeout:5});
    await database?.cleanup();
    if (home) await rm(home,{recursive:true,force:true});
  }, 60_000);

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    const key = `board-${randomUUID()}`;
    await db.insert(companies).values({id:companyId,name:"Delete test",issuePrefix:`K${companyId.slice(0,7)}`});
    await db.insert(authUsers).values({ id:userId, name:"Owner",email:`${userId}@example.test`,createdAt:new Date(),updatedAt:new Date() });
    await db.insert(companyMemberships).values({companyId,principalType:"user",principalId:userId,membershipRole:"owner",status:"active"});
    await db.insert(boardApiKeys).values({ userId, name:"Board", keyHash:createHash("sha256").update(key).digest("hex") });
    const remove = () => request(app).delete(`/api/companies/${companyId}`).set("authorization",`Bearer ${key}`);
    const postNote = (issueId:string) => request(app).post(`/api/issues/${issueId}/comments`)
      .set("authorization",`Bearer ${key}`).send({body:"Keep this original board note."});
    const postApprovalNote = (approvalId:string) => request(app).post(`/api/approvals/${approvalId}/comments`)
      .set("authorization",`Bearer ${key}`).send({body:"Keep this original approval comment."});
    return {companyId, agentId, userId, remove, postNote, postApprovalNote};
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

  it("also checks runs owned by the company's agent when the run names a different company", async () => {
    const a = await fixture(), b = await fixture();
    await db.insert(agents).values({id:a.agentId,companyId:a.companyId,name:"Worker",adapterType:"process",status:"idle"});
    await db.insert(heartbeatRuns).values({companyId:b.companyId,agentId:a.agentId,status:"cancelled"});
    const before = await Promise.all([snapshot(a.companyId),snapshot(b.companyId)]);
    const response = await a.remove();
    expect([response.status,response.body.code]).toEqual([409,"company_run_history_retained"]);
    expect(await Promise.all([snapshot(a.companyId),snapshot(b.companyId)])).toEqual(before);
  });

  it.each([false,true])("keeps a board note accepted before DELETE (dismissal present: %s)", async dismissed => {
    const {companyId,userId,postNote,remove} = await fixture();
    const issueId = randomUUID();
    await db.insert(issues).values({companyId,id:issueId,title:"Original note",createdByUserId:userId});
    expect((await postNote(issueId)).status).toBe(201);
    if (dismissed) await db.insert(inboxDismissals).values({companyId,userId,itemKey:issueId});
    const before = await snapshot(companyId);
    const res = await remove();
    expect.soft(await snapshot(companyId)).toEqual(before);
    expect([res.status,res.body.code]).toEqual([409,"company_records_retained"]);
    expect(res.body.error).toContain(dismissed ? "inbox dismissals" : "user-authored issue comments");
  });

  it("retains and identifies the credential access audit on a never-run company", async () => {
    const { companyId, remove } = await fixture();
    await db.insert(secretAccessEvents).values({ companyId, provider: "local_encrypted", actorType: "system",
      consumerType: "tool_connection", consumerId: randomUUID(), outcome: "success" });
    const before = await snapshot(companyId);
    const response = await remove();
    expect([response.status,response.body.code]).toEqual([409,"company_records_retained"]);
    expect(response.body.error).toContain("credential access audit records");
    expect(await snapshot(companyId)).toEqual(before);
  });

  it("keeps a person's approval comment on a company that never ran", async () => {
    const {companyId,userId,remove,postApprovalNote} = await fixture();
    const approvalId = randomUUID();
    await db.insert(approvals).values({ companyId, id:approvalId, type:"request_board_approval", requestedByUserId:userId, payload:{} });
    expect((await postApprovalNote(approvalId)).status).toBe(201);
    expect(await db.select({ author:approvalComments.authorUserId }).from(approvalComments)
      .where(eq(approvalComments.approvalId,approvalId))).toEqual([{author:userId}]);
    const before = await snapshot(companyId);
    const response = await remove();
    expect.soft(await snapshot(companyId)).toEqual(before);
    expect([response.status,response.body.code]).toEqual([409,"company_records_retained"]);
    expect(response.body.error).toContain("user-authored approval comments");
  });

  it("still removes a never-run company with an uncommented approval", async () => {
    const {companyId,userId,remove} = await fixture();
    await db.insert(approvals).values({ companyId, type:"request_board_approval", requestedByUserId:userId, payload:{} });
    expect((await remove()).status).toBe(200);
    expect(await snapshot(companyId)).toEqual([]);
  });

  it("keeps Stop available for a saved agent's sandbox Test lease without a run", async () => {
    const { companyId, agentId, remove } = await fixture();
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType: "process", status: "idle" });
    // Test acquisitions are ephemeral, have no heartbeatRunId, and identify the agent in metadata.
    await db.insert(environmentLeases).values({
      companyId, status: "active", provider: "sandbox", providerLeaseId: randomUUID(),
      leasePolicy: "ephemeral", heartbeatRunId: null, metadata: { agentId, driver: "sandbox" },
    });
    const before = await snapshot(companyId);
    await expect(claimCompanyForDeletion(db, companyId)).rejects.toMatchObject({
      status: 409, details: { code: "company_records_retained" },
    });
    const response = await remove();
    expect([response.status, response.body.code]).toEqual([409, "company_records_retained"]);
    expect(await snapshot(companyId)).toEqual(before);
  });

  it("still archives a saved agent's never-run company without a lease", async () => {
    const { companyId, agentId } = await fixture();
    await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType: "process", status: "idle" });
    expect(await claimCompanyForDeletion(db, companyId)).toBe(true);
    expect(await db.select({ status: companies.status }).from(companies).where(eq(companies.id, companyId)))
      .toEqual([{ status: "archived" }]);
  });

  it("does not orphan a manual workspace service when there is no run", async () => {
    const {companyId,agentId,remove} = await fixture();
    const projectId = randomUUID(), projectWorkspaceId = randomUUID(), executionWorkspaceId = randomUUID();
    await db.insert(agents).values({companyId,id:agentId,name:"Worker",adapterType:"process",status:"terminated",lifecycleState:"terminated"});
    await db.insert(projects).values({companyId,id:projectId,name:"Manual service",status:"in_progress"});
    await db.insert(projectWorkspaces).values({companyId,id:projectWorkspaceId,projectId,name:"Primary",sourceType:"local_path",cwd:home,isPrimary:true});
    await db.insert(executionWorkspaces).values({companyId,id:executionWorkspaceId,projectId,projectWorkspaceId,mode:"shared_workspace",
      strategyType:"project_primary",name:"Synthetic",status:"active",providerType:"local_fs",cwd:home,providerRef:home});
    const program = "require('node:http').createServer((_,res)=>res.end('ok')).listen(Number(process.env.PORT),'127.0.0.1')";
    const urlTemplate = "http://127.0.0.1:{{port}}";
    try {
      const [started] = await startRuntimeServicesForWorkspaceControl({db,actor:{companyId,id:agentId,name:"Worker"},issue:null,
        workspace:{source:"task_session",baseCwd:home,cwd:home,projectId,workspaceId:projectWorkspaceId,strategy:"project_primary",
          repoUrl:null,repoRef:"HEAD",branchName:null,branchCreatedByRuntime:false,worktreePath:null,warnings:[],created:false},
        executionWorkspaceId,adapterEnv:{},config:{workspaceRuntime:{services:[{name:"web",command:`${JSON.stringify(process.execPath)} -e ${JSON.stringify(program)}`,
          port:{type:"auto"},readiness:{type:"http",urlTemplate,timeoutSec:5},expose:{type:"url",urlTemplate},lifecycle:"shared",
          reuseScope:"execution_workspace",stopPolicy:{type:"manual"}}]}}});
      const url = `http://127.0.0.1:${started!.port}`;
      expect(await (await fetch(url)).text()).toBe("ok");
      const before = await snapshot(companyId);
      const res = await remove();
      expect(await (await fetch(url)).text()).toBe("ok");
      expect.soft(await db.select({id:workspaceRuntimeServices.id}).from(workspaceRuntimeServices)
        .where(eq(workspaceRuntimeServices.companyId,companyId))).toHaveLength(1);
      expect.soft(await snapshot(companyId)).toEqual(before);
      expect([res.status,res.body.code]).toEqual([409,"company_records_retained"]);
      expect(res.body.error).toContain("workspace service records");
    } finally {
      await stopRuntimeServicesForExecutionWorkspace({executionWorkspaceId,workspaceCwd:home});
    }
  });

  it("preflights every matching demo before changing even the first", async () => {
    const first = await fixture(), second = await fixture();
    for (const row of [first,second]) await db.update(companies).set({name:"Needs You Demo"}).where(eq(companies.id,row.companyId));
    await db.insert(agents).values({companyId:second.companyId,id:second.agentId,name:"Worker",adapterType:"process",status:"idle"});
    await db.insert(heartbeatRuns).values({companyId:second.companyId,agentId:second.agentId,status:"cancelled"});
    const before = await Promise.all([snapshot(first.companyId),snapshot(second.companyId)]);
    // Run only against this file's own local cluster. Never log process output or the URL.
    const result = spawnSync(process.execPath,["--import","tsx","../scripts/seed-needs-you-demo.ts"], {
      cwd:join(import.meta.dirname,"../.."),env:{...process.env,DATABASE_URL:database.connectionString},encoding:"utf8",timeout:60_000,
    });
    expect(result.status).not.toBe(0);
    expect(result.stderr?.includes("Seed into a fresh database instead.")).toBe(true);
    expect(await Promise.all([snapshot(first.companyId),snapshot(second.companyId)])).toEqual(before);
  },90_000);

  it("still deletes a never-run empty company", async () => {
    const {companyId,remove} = await fixture();
    expect((await remove()).status).toBe(200);
    expect(await db.select({id:companies.id}).from(companies).where(eq(companies.id,companyId))).toHaveLength(0);
  });
});
