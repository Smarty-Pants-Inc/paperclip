// A manager's retire of an agent the Board already retired is refused (409 agent_already_retired) and
// writes no record, so it passes no authority over that agent's former reports.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentRoutes } from '../routes/agents.js';
import { createAgentLifecycle } from '../services/agent-lifecycle.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-retry-retire-'); db=createDb(pg.connectionString);},90000);
afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
it('a manager retry after a Board retirement passes no authority on', async()=>{
  const companyId=randomUUID(), lead=randomUUID(), w=randomUUID(), x=randomUUID();
  await db.insert(companies).values({id:companyId,name:'Retry retire',issuePrefix:'R'+companyId.slice(0,7)});
  for(const [id,name,reportsTo] of [[lead,'Lead',null],[w,'W',lead],[x,'X',w]] as const){
    await db.insert(agents).values({id,companyId,name,reportsTo,status:'idle',lifecycleState:'ready',adapterType:'pi_local',adapterConfig:{},permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
    await db.insert(companyMemberships).values({companyId,principalType:'agent',principalId:id,status:'active',membershipRole:'member'});
    await db.insert(principalPermissionGrants).values({companyId,principalType:'agent',principalId:id,permissionKey:'agents:configure',scope:null});
  }
  await db.insert(activityLog).values({companyId,actorId:lead,actorType:'agent',agentId:lead,entityType:'agent',entityId:w,action:'agent.hire_created'});
  await db.insert(activityLog).values({companyId,actorId:w,actorType:'agent',agentId:w,entityType:'agent',entityId:x,action:'agent.hire_created'});
  const app=express();app.use(express.json());app.use((req,_res,next)=>{req.actor={type:'agent',source:'agent_key',agentId:lead,companyId};next();});app.use('/api',agentRoutes(db));app.use(errorHandler);
  const lifecycle=createAgentLifecycle(db);
  const board=await lifecycle.terminateAgent(w); expect(board?.status).toBe('terminated');
  // The Board hands X to the lead first, so W holds no work when the lead retries.
  await lifecycle.updateConfiguration(x,{reportsTo:lead});
  const retry=await request(app).post(`/api/agents/${w}/terminate`);
  const agentRows=(await db.select({actorType:activityLog.actorType,action:activityLog.action}).from(activityLog).where(eq(activityLog.entityId,w))).filter(r=>r.action==='agent.terminated'&&r.actorType==='agent').length;
  const pause=await request(app).post(`/api/agents/${x}/pause`);
  const [xs]=await db.select({status:agents.status}).from(agents).where(eq(agents.id,x));
  expect(retry.status).toBe(409); expect(agentRows).toBe(0); expect(pause.status).toBe(403); expect(xs.status).not.toBe('paused');
});
