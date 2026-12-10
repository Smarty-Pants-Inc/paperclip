// A manager's retirement record carries the stop's scope and outcome, as the Board's does, including
// live descendants of an already retired direct report.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq, and } from 'drizzle-orm';
import { beforeAll,afterAll,it,expect } from 'vitest';
import { createDb,agents,companies,activityLog,principalPermissionGrants,companyMemberships,agentWakeupRequests,type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentRoutes } from '../routes/agents.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg:Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>,db:Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-retirement-audit-');db=createDb(pg.connectionString);},90000);
afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
it('records the scope and results of a successful stop, including live descendants of an already retired direct report',async()=>{
  const c=randomUUID(), lead=randomUUID(), hire=randomUUID(), middle=randomUUID(), leaf=randomUUID(), wake=randomUUID();
  await db.insert(companies).values({id:c,name:'Audit',issuePrefix:'Q'+c.slice(0,6)});
  for(const [id,name,reportsTo] of [[lead,'Lead',null],[hire,'Hire',lead],[middle,'Middle',hire],[leaf,'Leaf',middle]] as const){
    await db.insert(agents).values({id,companyId:c,name,reportsTo,role:'engineer',status:'idle',lifecycleState:'ready',adapterType:'pi_local',permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
    await db.insert(companyMemberships).values({companyId:c,principalType:'agent',principalId:id,status:'active',membershipRole:'member'});
    await db.insert(principalPermissionGrants).values({companyId:c,principalType:'agent',principalId:id,permissionKey:'agents:configure',scope:null});
    if(reportsTo)await db.insert(activityLog).values({companyId:c,actorType:'agent',actorId:reportsTo,agentId:reportsTo,entityId:id,entityType:'agent',action:'agent.hire_created'});
  }
  let board=true;
  const app=express();app.use(express.json());app.use((req,_res,next)=>{req.actor=board?{type:'board',userId:'board',source:'local_implicit',isInstanceAdmin:true,companyIds:[c]}:{type:'agent',source:'agent_key',agentId:lead,companyId:c};next();});app.use('/api',agentRoutes(db));app.use(errorHandler);
  const retire=(id:string)=>request(app).post(`/api/agents/${id}/terminate`);
  const auditFor=(id:string)=>db.select({actor:activityLog.actorType,details:activityLog.details}).from(activityLog).where(and(eq(activityLog.companyId,c),eq(activityLog.action,'agent.terminated'),eq(activityLog.entityId,id)));
  const first=await retire(middle);expect(first.status,first.body.error).toBe(200);const [boardReceipt]=await auditFor(middle);expect(boardReceipt.details?.invalidOrgChain).toMatchObject({descendantIds:[leaf]});
  board=false;
  await db.insert(agentWakeupRequests).values({id:wake,companyId:c,agentId:hire,source:'on_demand',status:'queued'});
  const second=await retire(hire);expect(second.status,second.body.error).toBe(200);const [managerReceipt]=await auditFor(hire);
  const [w]=await db.select({status:agentWakeupRequests.status}).from(agentWakeupRequests).where(eq(agentWakeupRequests.id,wake));
  expect(w.status).toBe('cancelled'); expect.soft(managerReceipt.details?.cancellation).toMatchObject({agentIds:[hire,leaf],runsCancelled:0,wakeupsCancelled:1}); expect(managerReceipt.details?.invalidOrgChain).toMatchObject({descendantCount:1,descendantIds:[leaf]});
},90000);
