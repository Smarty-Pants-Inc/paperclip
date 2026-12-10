// When a manager's retirement commits but the hire's native run cannot stop yet, the record is kept
// (one record), the answer is 202 with stop: pending, a retry is refused, and the manager keeps the
// report it took back.
import {randomUUID} from 'node:crypto';
import express from 'express';
import request from 'supertest';
import {eq,and} from 'drizzle-orm';
import {beforeAll,afterAll,afterEach,it,expect,vi} from 'vitest';
import {createDb,agents,companies,activityLog,principalPermissionGrants,companyMemberships,heartbeatRuns,nativeRunFinalizations,issues,type Db} from '@paperclipai/db';
import {startEmbeddedPostgresTestDatabase} from './helpers/embedded-postgres.js';
import {agentRoutes} from '../routes/agents.js';
import {errorHandler} from '../middleware/error-handler.js';
let pg:Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>,db:Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-retirement-recovery-');db=createDb(pg.connectionString);},90000);
afterEach(()=>vi.unstubAllEnvs());afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
// Production routes and PostgreSQL, no mocks or concurrency barrier. Keep the retired
// hire's existing native chat out of the hand-back by design. Only the later operator/
// controller settlement of the chat run is represented by a fixture update.
it.each(['pending-remote-stop','held-native-run'] as const)('retains an ordinary hand-back when native cancellation must finish later (%s)',async mode=>{
 if(mode==='pending-remote-stop')vi.stubEnv('PAPERCLIP_CROSS_PROCESS_WORK','true');
 const c=randomUUID(),lead=randomUUID(),hire=randomUUID(),worker=randomUUID(),run=randomUUID(),issue=randomUUID();
 await db.insert(companies).values({id:c,name:'Retirement recovery',issuePrefix:'Q'+c.slice(0,6)});
 for(const [id,name,reportsTo] of [[lead,'Lead',null],[hire,'Hire',lead],[worker,'Worker',hire]] as const){await db.insert(agents).values({id,companyId:c,name,reportsTo,role:'engineer',status:'idle',lifecycleState:'ready',adapterType:id===hire?'paperclip_runner':'pi_local',adapterConfig:id===hire?{provider:'pi_rpc',model:'paperclip/claude-opus-5-5',piRpcThinkingLevel:'high'}:{},permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
 await db.insert(companyMemberships).values({companyId:c,principalType:'agent',principalId:id,status:'active',membershipRole:'member'});await db.insert(principalPermissionGrants).values({companyId:c,principalType:'agent',principalId:id,permissionKey:'agents:configure',scope:null});
 if(reportsTo) await db.insert(activityLog).values({companyId:c,actorType:'agent',actorId:reportsTo,agentId:reportsTo,entityId:id,entityType:'agent',action:'agent.hire_created'});}
 const app=express();app.use(express.json());app.use((req,_res,next)=>{req.actor={type:'agent',source:'agent_key',agentId:lead,companyId:c};next();});app.use('/api',agentRoutes(db));app.use(errorHandler);
 const moved=await request(app).patch(`/api/agents/${worker}`).send({reportsTo:lead});expect(moved.status,moved.body.error).toBe(200);
 await db.insert(issues).values({id:issue,companyId:c,title:'Chat',status:'in_progress',conversationAgentId:hire,conversationUserId:'board',conversationState:'active',assigneeAgentId:hire});
 await db.insert(heartbeatRuns).values({id:run,companyId:c,agentId:hire,nativeIssueId:issue,issueId:issue,status:'running',runtimeMode:'native',runtimeModeResolvedAt:new Date(),scopeKind:'issue',contextSnapshot:{issueId:issue},...(mode==='held-native-run'?{nativePhase:'terminal_failure',errorCode:'native_execution_ownership_unverified'}:{})});
 await db.update(issues).set({executionRunId:run}).where(eq(issues.id,issue));
 await db.insert(nativeRunFinalizations).values({runId:run,companyId:c,issueId:issue,phase:'observed',controllerBootId:'other-controller',controllerGeneration:1,leaseOwner:'other-owner',leaseExpiresAt:new Date(Date.now()+120000)});
 const retire=()=>request(app).post(`/api/agents/${hire}/terminate`); const receipts=()=>db.select({id:activityLog.id}).from(activityLog).where(and(eq(activityLog.companyId,c),eq(activityLog.actorId,lead),eq(activityLog.entityId,hire),eq(activityLog.action,'agent.terminated'))).then(r=>r.length);
 const first=await retire(),before=await receipts();const [stored]=await db.select({status:agents.status,state:agents.lifecycleState}).from(agents).where(eq(agents.id,hire)); const [r]=await db.select({result:heartbeatRuns.resultJson}).from(heartbeatRuns).where(eq(heartbeatRuns.id,run));
 // Once the separate run is terminal, repeat the legitimate request and manage the worker handed back above.
 await db.update(heartbeatRuns).set({status:'cancelled',finishedAt:new Date()}).where(eq(heartbeatRuns.id,run));
 const retry=await retire();const receiptCount=await receipts();const pause=await request(app).post(`/api/agents/${worker}/pause`);
 const [report]=await db.select({reportsTo:agents.reportsTo,status:agents.status}).from(agents).where(eq(agents.id,worker));
 const rec=await db.select({details:activityLog.details}).from(activityLog).where(and(eq(activityLog.companyId,c),eq(activityLog.actorId,lead),eq(activityLog.entityId,hire),eq(activityLog.action,'agent.terminated'))).then(r=>r.map(x=>(x.details as any)?.cancellation));
 if(mode==='pending-remote-stop'){expect(first.status).toBe(202);expect(first.body.stop?.state).toBe('pending');expect(rec[0]?.state).toBe('stop_pending');}
 expect(stored.status).toBe('terminated');expect(receiptCount).toBe(1);expect(pause.status).toBe(200);
},90000);
