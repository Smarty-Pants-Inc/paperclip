// A hiring manager's budget change never lifts a limit a person set: no 0 (no limit), no raise
// without its own budget, never above its own. Real routes and embedded PostgreSQL.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { costRoutes } from '../routes/costs.js';
import { budgetService } from '../services/index.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-budget-cap-'); db=createDb(pg.connectionString);},90000);
afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
it('a manager never lifts its hire\'s budget limit', async()=>{
  const companyId=randomUUID(), lead=randomUUID(), w=randomUUID();
  await db.insert(companies).values({id:companyId,name:'Budget cap',issuePrefix:'B'+companyId.slice(0,7)});
  for(const [id,name,reportsTo] of [[lead,'Lead',null],[w,'W',lead]] as const){
    await db.insert(agents).values({id,companyId,name,reportsTo,status:'idle',lifecycleState:'ready',adapterType:'pi_local',adapterConfig:{},permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
    await db.insert(companyMemberships).values({companyId,principalType:'agent',principalId:id,status:'active',membershipRole:'member'});
    await db.insert(principalPermissionGrants).values({companyId,principalType:'agent',principalId:id,permissionKey:'agents:configure',scope:null});
  }
  await db.insert(activityLog).values({companyId,actorId:lead,actorType:'agent',agentId:lead,entityType:'agent',entityId:w,action:'agent.hire_created'});
  const app=express();app.use(express.json());app.use((req,_res,next)=>{req.actor={type:'agent',source:'agent_key',agentId:lead,companyId};next();});app.use('/api',costRoutes(db));app.use(errorHandler);
  const budgets=budgetService(db);
  const boardSets=(id:string,amount:number)=>budgets.upsertPolicy(companyId,{scopeType:'agent',scopeId:id,amount,isActive:amount>0,windowKind:'calendar_month_utc'},'local-board');
  const lead_=(amount:number)=>request(app).patch(`/api/agents/${w}/budgets`).send({budgetMonthlyCents:amount}).then(r=>r.status);
  await boardSets(w,500);                       // a person caps W at 500; the lead has no budget
  const noOwn={toZero:await lead_(0)};
  await boardSets(w,500);
  Object.assign(noOwn,{raise:await lead_(900)});
  await boardSets(w,500);
  Object.assign(noOwn,{lower:await lead_(300)});
  await boardSets(lead,1000);                   // the lead now has 1000 of its own
  const withOwn={raiseWithinOwn:await lead_(900), aboveOwn:await lead_(1500), toZero:await lead_(0)};
  expect(noOwn).toEqual({toZero:403,raise:403,lower:200});
  expect(withOwn).toEqual({raiseWithinOwn:200,aboveOwn:403,toZero:403});
});
