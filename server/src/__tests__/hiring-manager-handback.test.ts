// A hiring manager's budget answer carries the budget only, and a manager keeps control of a worker
// after two consecutive hand-backs (each retiring manager takes over the reports).
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentRoutes } from '../routes/agents.js';
import { costRoutes } from '../routes/costs.js';
import { errorHandler } from '../middleware/error-handler.js';

let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async () => { pg = await startEmbeddedPostgresTestDatabase('hiring-manager-handback-'); db = createDb(pg.connectionString); }, 90000);
afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });
async function team() {
  const companyId = randomUUID();
  await db.insert(companies).values({id:companyId, name:'Handback check', issuePrefix:'H'+companyId.slice(0,7)});
  const ids = [randomUUID(),randomUUID(),randomUUID(),randomUUID()];
  for (const [i,id] of ids.entries()) {
    await db.insert(agents).values({id,companyId,name:['Lead','Middle','Junior','Worker'][i],role:'engineer',status:'idle', lifecycleState:'ready',reportsTo:i ? ids[i-1] : null, adapterType:'pi_local', adapterConfig:{},permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
    await db.insert(companyMemberships).values({companyId,principalType:'agent',principalId:id,status:'active',membershipRole:'member'});
    await db.insert(principalPermissionGrants).values({companyId,principalType:'agent',principalId:id,permissionKey:'agents:configure',scope:null});
    if (i) await db.insert(activityLog).values({companyId,actorId:ids[i-1],actorType:'agent',agentId:ids[i-1],entityType:'agent',entityId:id,action:'agent.hire_created'});
  }
  const appFor = (id:string) => {const app = express(); app.use(express.json()); app.use((req,_res,next)=>{req.actor={type:'agent',source:'agent_key',agentId:id,companyId}; next();}); app.use('/api',agentRoutes(db)); app.use('/api',costRoutes(db)); app.use(errorHandler); return app;};
  return {companyId,ids,appFor};
}
it('monthly budget update returns the contracted fields',async()=>{
  const {ids:[a,b],appFor}=await team(); const r=await request(appFor(a)).patch(`/api/agents/${b}/budgets`).send({budgetMonthlyCents:700});
  const keys=Object.keys(r.body).sort();
  expect(r.status).toBe(200); expect(keys).toEqual(['budgetMonthlyCents','companyId','id']);
});
it('keeps control of a worker after two legitimate, consecutive hand-backs',async()=>{
  const {ids:[a,b,c,d],appFor}=await team();
  for(const [who,verb,target,body,step] of [[b,'patch',d,{reportsTo:b},'B takes D from C'],[b,'terminate',c,{},'B retires C'],[b,'budgets',d,{budgetMonthlyCents:100},'B controls D'],[a,'patch',d,{reportsTo:a},'A takes D from B'],[a,'terminate',b,{},'A retires B'],[a,'pause',d,{},'A controls D']] as const){
    const client=request(appFor(who));const r=verb==='budgets'?await client.patch(`/api/agents/${target}/budgets`).send(body):verb==='patch'?await client.patch(`/api/agents/${target}`).send(body):await client.post(`/api/agents/${target}/${verb}`).send(body);
    const [stored]=await db.select({reportsTo:agents.reportsTo,status:agents.status}).from(agents).where(eq(agents.id,target));
    expect(r.status,step+' '+(r.body.error??'')).toBe(200);
  }
});
