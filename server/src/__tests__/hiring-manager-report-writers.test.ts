// A new live report is refused under a manager retired before the request: re-pointing an existing
// report there, and completing a new hire there.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentRoutes } from '../routes/agents.js';
import { createAgentLifecycle } from '../services/agent-lifecycle.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-report-writers-'); db=createDb(pg.connectionString);},90000);
afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
it.each(['repoint existing','finish a new hire'])('refuses to place a live report on a manager retired before submit: %s',async path=>{
  const companyId=randomUUID(), lead=randomUUID(), manager=randomUUID(), report=randomUUID();
  await db.insert(companies).values({id:companyId,name:'Report placement',issuePrefix:'W'+companyId.slice(0,7)});
  for(const [id,name,reportsTo] of [[lead,'Lead',null],[manager,'Manager',lead],[report,'Existing worker',lead]] as const){
    await db.insert(agents).values({id,companyId,name,reportsTo,status:'idle',lifecycleState:'ready',adapterType:'pi_local',permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
  }
  await db.insert(activityLog).values({companyId,actorType:'agent',actorId:lead,agentId:lead,entityType:'agent',entityId:manager,action:'agent.hire_created'});
  const app=express();app.use(express.json());app.use((req,_res,next)=>{req.actor={type:'agent',source:'agent_key',agentId:lead,companyId};next();});app.use('/api',agentRoutes(db));app.use(errorHandler);
  const retired=await request(app).post(`/api/agents/${manager}/terminate`);expect(retired.status,retired.body.error).toBe(200);expect(retired.body.status).toBe('terminated');
  const lifecycle=createAgentLifecycle(db);let result;
  try { const row=path==='repoint existing'?await lifecycle.updateConfiguration(report,{reportsTo:manager}):await lifecycle.requestHire(companyId,{name:'Incoming worker',reportsTo:manager,status:'idle',adapterType:'paperclip_runner',adapterConfig:{provider:'pi_rpc',model:'paperclip/claude-opus-5-5',piRpcThinkingLevel:'high'}},{runnerResolved:true,createdByAgentId:lead}); result={status:'accepted',reportsToRetired:row?.reportsTo===manager}; }
  catch(e){result={status:(e as any).status,message:(e as Error).message};}
  const live=(await db.select({status:agents.status}).from(agents).where(eq(agents.reportsTo,manager))).filter(a=>a.status!=='terminated');
  expect(result.status).toBe(409);expect(live).toHaveLength(0);
});
