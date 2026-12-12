// Hiring-manager authority, on the real routes and services with one embedded PostgreSQL.
// Each describe uses its own company. These were the review probes that found each fault.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq, sql, and } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect, afterEach, vi, describe } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, issues, agentWakeupRequests, heartbeatRuns, nativeRunFinalizations, channels, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { costRoutes } from '../routes/costs.js';
import { budgetService, issueService } from '../services/index.js';
import { errorHandler } from '../middleware/error-handler.js';
import { createAgentLifecycle } from '../services/agent-lifecycle.js';
import { assignTask, handoffTask } from '../services/headless-task-workflows.js';
import { createBatchIssuesPlan } from '../services/headless-labels-batch.js';
import { createChannelPost } from '../services/headless-channels.js';
import { dispatchManagedChannelPool } from '../services/headless-managed-pool.js';
import { assertManagerMayRetire } from '../services/hiring-manager.js';
import { PgDialect } from 'drizzle-orm/pg-core';
import { agentRoutes } from '../routes/agents.js';
import { issueRoutes } from '../routes/issues.js';
import { agentPermissionGrantRoutes } from '../routes/agent-permission-grants.js';

let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async () => { pg = await startEmbeddedPostgresTestDatabase('hiring-manager-authority-'); db = createDb(pg.connectionString); }, 90000);
afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

describe('budget-cap', () => {
  // A hiring manager's budget change never lifts a limit a person set: no 0 (no limit), no raise
  // without its own budget, never above its own. Real routes and embedded PostgreSQL.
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
});

describe('followup-sites', () => {
  // New work for a retired agent is refused at the bulk import, the headless assign and the approval
  // of a pending hire under a retired manager.
  const attempt=async(fn:()=>Promise<unknown>)=>{try{await fn();return {status:'accepted'};}catch(e){return {status:(e as any).status ?? 'error',message:String((e as Error).message).slice(0,140)};}};
  it('refuses new work for a retired agent: bulk import, headless assign, hire approval', async()=>{
    const c=randomUUID(), lead=randomUUID(), retired=randomUUID(), pending=randomUUID();
    await db.insert(companies).values({id:c,name:'Follow-up sites',issuePrefix:'F'+c.slice(0,7)});
    for(const [id,name,reportsTo,status] of [[lead,'Lead',null,'idle'],[retired,'Retired',lead,'idle'],[pending,'Pending',retired,'pending_approval']] as const){
      await db.insert(agents).values({id,companyId:c,name,reportsTo,status,lifecycleState:status==='pending_approval'?'pending_approval':'ready',adapterType:'process',adapterConfig:{},permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
      await db.insert(companyMemberships).values({companyId:c,principalType:'agent',principalId:id,status:'active',membershipRole:'member'});
    }
    const lifecycle=createAgentLifecycle(db);
    const r=await lifecycle.terminateAgent(retired); expect(r?.status).toBe('terminated');
    // Bulk import of a task for the retired agent.
    const importedId=randomUUID();
    const imported=await attempt(()=>issueService(db).importIssues(c,[{id:importedId,ref:'x',title:'Imported for retired',projectId:null,projectWorkspaceId:null,description:null,assigneeAgentId:retired,status:'todo',priority:'medium',billingCode:null,assigneeAdapterOverrides:null,executionWorkspaceSettings:null,labelIds:[],monitorNotes:null,monitorScheduledBy:null} as any]));
    const importedRow=(await db.select({a:issues.assigneeAgentId}).from(issues).where(eq(issues.id,importedId)))[0];
    // Headless assign of an unassigned task to the retired agent.
    const looseIssue=await issueService(db).create(c,{title:'Loose task',status:'backlog'} as any);
    const actor={companyId:c,companyName:'F',companyPrefix:'F',agentIdentityPolicy:'open_local_profiles',principalType:'local_trusted',userId:null,agentId:null,agentName:null,agentRole:null,actorProfile:null,scopes:null,isInstanceAdmin:true,responsibleUserId:null} as any;
    const assigned=await attempt(()=>assignTask(db,looseIssue.id,actor,{assigneeAgentId:retired}));
    const assignedRow=(await db.select({a:issues.assigneeAgentId}).from(issues).where(eq(issues.id,looseIssue.id)))[0];
    // Approval of a pending hire whose manager is retired.
    const approved=await attempt(()=>lifecycle.approveHire(pending,'board'));
    const pendingRow=(await db.select({status:agents.status,reportsTo:agents.reportsTo}).from(agents).where(eq(agents.id,pending)))[0];
    expect(imported.status).toBe(409); expect(importedRow).toBeUndefined();
    // The headless assign finds no assignable agent (404) before it reaches the work lock.
    expect(assigned.status).toBe(404); expect(assignedRow?.a).not.toBe(retired);
    expect(approved.status).toBe(409); expect(pendingRow?.status).toBe('pending_approval');
  });
});

describe('handback', () => {
  // A hiring manager's budget answer carries the budget only, and a manager keeps control of a worker
  // after two consecutive hand-backs (each retiring manager takes over the reports).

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
      expect(r.status,step+' '+(r.body.error??'')).toBe(200);
    }
  });
});

describe('interaction-setting', () => {
  // A person's canConfigureOtherAgents: false on a hiring manager binds it: its pause, retire, budget and
  // grant changes on its own hire are each refused with 403 agent_interaction_denied, and nothing changes.

  it('a person\'s canConfigureOtherAgents: false refuses the manager\'s pause, retire, budget and grant', async () => {
    const companyId = randomUUID(), lead = randomUUID(), hire = randomUUID();
    await db.insert(companies).values({ id: companyId, name: 'Interaction setting', issuePrefix: 'I' + companyId.slice(0, 7) });
    for (const [id, name, reportsTo, permissions] of [
      [lead, 'Lead', null, { interactions: { canConfigureOtherAgents: false } }],
      [hire, 'Hire', lead, {}],
    ] as const) {
      await db.insert(agents).values({ id, companyId, name, reportsTo, role: 'engineer', status: 'idle', lifecycleState: 'ready', adapterType: 'pi_local',
        adapterConfig: {}, permissions, runtimeConfig: { heartbeat: { enabled: false } } });
      await db.insert(companyMemberships).values({ companyId, principalType: 'agent', principalId: id, status: 'active', membershipRole: 'member' });
      for (const permissionKey of ['agents:configure', 'agents:create'] as const) {
        await db.insert(principalPermissionGrants).values({ companyId, principalType: 'agent', principalId: id, permissionKey, scope: null });
      }
    }
    await db.insert(activityLog).values({ companyId, actorType: 'agent', actorId: lead, agentId: lead, entityType: 'agent', entityId: hire, action: 'agent.hire_created' });
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: 'agent', source: 'agent_key', agentId: lead, companyId } as typeof req.actor; next(); });
    app.use('/api', agentRoutes(db)); app.use('/api', costRoutes(db)); app.use('/api', agentPermissionGrantRoutes(db)); app.use(errorHandler);

    const answers = {
      pause: await request(app).post(`/api/agents/${hire}/pause`),
      terminate: await request(app).post(`/api/agents/${hire}/terminate`),
      budget: await request(app).patch(`/api/agents/${hire}/budgets`).send({ budgetMonthlyCents: 100 }),
      grant: await request(app).patch(`/api/agents/${hire}/permission-grants`).send({ permissionKey: 'agents:create', enabled: false }),
    };
    for (const [operation, answer] of Object.entries(answers)) {
      expect({ operation, status: answer.status, code: answer.body.code }).toEqual({ operation, status: 403, code: 'agent_interaction_denied' });
    }
    const [stored] = await db.select({ status: agents.status, budget: agents.budgetMonthlyCents }).from(agents).where(eq(agents.id, hire));
    expect(stored).toEqual({ status: 'idle', budget: 0 });
  }, 90000);
});

describe('keep-reportsto', () => {
  // A configuration write that keeps reportsTo naming a retired agent is allowed (for example a Board
  // rollback); a write that changes reportsTo to a retired agent is refused (409).
  it('keeps an unchanged reportsTo to a retired agent, refuses a change to one', async()=>{
    const companyId=randomUUID(), lead=randomUUID(), manager=randomUUID(), report=randomUUID(), other=randomUUID();
    await db.insert(companies).values({id:companyId,name:'Keep reportsTo',issuePrefix:'K'+companyId.slice(0,7)});
    for(const [id,name,reportsTo] of [[lead,'Lead',null],[manager,'Manager',lead],[report,'Report',manager],[other,'Other',lead]] as const){
      await db.insert(agents).values({id,companyId,name,reportsTo,status:'idle',lifecycleState:'ready',adapterType:'pi_local',permissions:{},runtimeConfig:{heartbeat:{enabled:false}}});
    }
    const lifecycle=createAgentLifecycle(db);
    const retired=await lifecycle.terminateAgent(manager);
    expect(retired?.status).toBe('terminated');
    const attempt=async(fn:()=>Promise<unknown>)=>{try{await fn();return {status:'accepted'};}catch(e){return {status:(e as any).status,message:(e as Error).message};}};
    const keep=await attempt(()=>lifecycle.updateConfiguration(report,{reportsTo:manager,title:'Kept under the retired manager'}));
    const change=await attempt(()=>lifecycle.updateConfiguration(other,{reportsTo:manager}));
    const [r]=await db.select({title:agents.title,reportsTo:agents.reportsTo}).from(agents).where(eq(agents.id,report));
    const [o]=await db.select({reportsTo:agents.reportsTo}).from(agents).where(eq(agents.id,other));
    expect(keep.status).toBe('accepted'); expect(r.title).toBe('Kept under the retired manager');
    expect(change.status).toBe(409); expect(o.reportsTo).toBe(lead);
  });
});

describe('report-writers', () => {
  // A new live report is refused under a manager retired before the request: re-pointing an existing
  // report there, and completing a new hire there.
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
});

describe('retire-race', () => {
  // A hiring manager's retirement and a task assignment to the same hire cannot interleave so that the
  // task lands on the retired hire. A separate transaction holds the task row, so the assignment stalls
  // inside its own transaction while the manager retires the hire; then the row is released.

  async function lockWaiters() {
    const rows = await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`);
    return Number(rows[0]?.n ?? 0);
  }
  async function until(predicate: () => Promise<boolean>, ms = 15000) {
    const deadline = Date.now() + ms;
    while (Date.now() < deadline) { if (await predicate()) return true; await new Promise(r => setTimeout(r, 50)); }
    return false;
  }

  it('never leaves a task on a hire that its manager retired in the same moment', async () => {
    const companyId = randomUUID(), lead = randomUUID(), hire = randomUUID();
    await db.insert(companies).values({ id: companyId, name: 'Retire race', issuePrefix: 'R' + companyId.slice(0, 7) });
    for (const [id, name, reportsTo] of [[lead, 'Lead', null], [hire, 'Hire', lead]] as const) {
      await db.insert(agents).values({ id, companyId, name, reportsTo, role: 'engineer', status: 'idle', lifecycleState: 'ready', adapterType: 'pi_local',
        adapterConfig: {}, permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
      await db.insert(companyMemberships).values({ companyId, principalType: 'agent', principalId: id, status: 'active', membershipRole: 'member' });
      await db.insert(principalPermissionGrants).values({ companyId, principalType: 'agent', principalId: id, permissionKey: 'agents:configure', scope: null });
    }
    await db.insert(activityLog).values({ companyId, actorType: 'agent', actorId: lead, agentId: lead, entityType: 'agent', entityId: hire, action: 'agent.hire_created' });
    const task = await issueService(db).create(companyId, { title: 'Race task', status: 'backlog' } as Parameters<ReturnType<typeof issueService>['create']>[1]);
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: 'agent', source: 'agent_key', agentId: lead, companyId } as typeof req.actor; next(); });
    app.use('/api', agentRoutes(db)); app.use(errorHandler);

    let release!: () => void;
    const held = new Promise<void>(r => { release = r; });
    let rowHeld!: () => void;
    const rowIsHeld = new Promise<void>(r => { rowHeld = r; });
    const holder = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, task.id)).for('update');
      rowHeld(); await held;
    });
    await rowIsHeld;
    const assignment = issueService(db).update(task.id, { assigneeAgentId: hire }).then(() => 'assigned', (e: { status?: number }) => `refused ${e.status ?? ''}`);
    expect(await until(async () => (await lockWaiters()) >= 1)).toBe(true);
    const retire = request(app).post(`/api/agents/${hire}/terminate`).then(r => ({ status: r.status, code: r.body.code ?? r.body.details?.code }));
    // Either the retire finishes now (nothing serializes it with the stalled assignment), or it waits on the assignment.
    await Promise.race([retire, until(async () => (await lockWaiters()) >= 2)]);
    release(); await holder;
    const [assigned, retired] = await Promise.all([assignment, retire]);
    const [after] = await db.select({ assignee: issues.assigneeAgentId }).from(issues).where(eq(issues.id, task.id));
    const [hireAfter] = await db.select({ status: agents.status }).from(agents).where(eq(agents.id, hire));
    // Exactly one side wins: the task lands and the retire is refused, or the hire retires and the assignment is refused.
    const outcome = { assigned, retired: retired.status, hireStatus: hireAfter.status, taskOnHire: after.assignee === hire };
    expect([
      { assigned: 'assigned', retired: 409, hireStatus: 'idle', taskOnHire: true },
      { assigned: 'refused 409', retired: 200, hireStatus: 'terminated', taskOnHire: false },
    ], JSON.stringify(outcome)).toContainEqual(outcome);
  }, 90000);
});

describe('retirement-audit', () => {
  // A manager's retirement record carries the stop's scope and outcome, as the Board's does, including
  // live descendants of an already retired direct report.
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
});

describe('retirement-recovery', () => {
  // When a manager's retirement commits but the hire's native run cannot stop yet, the record is kept
  // (one record), the answer is 202 with stop: pending, a retry is refused, and the manager keeps the
  // report it took back.
  afterEach(()=>vi.unstubAllEnvs());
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
   const first=await retire();const [stored]=await db.select({status:agents.status,state:agents.lifecycleState}).from(agents).where(eq(agents.id,hire));
   // Once the separate run is terminal, repeat the legitimate request and manage the worker handed back above.
   await db.update(heartbeatRuns).set({status:'cancelled',finishedAt:new Date()}).where(eq(heartbeatRuns.id,run));
   await retire();const receiptCount=await receipts();const pause=await request(app).post(`/api/agents/${worker}/pause`);
   const rec=await db.select({details:activityLog.details}).from(activityLog).where(and(eq(activityLog.companyId,c),eq(activityLog.actorId,lead),eq(activityLog.entityId,hire),eq(activityLog.action,'agent.terminated'))).then(r=>r.map(x=>(x.details as any)?.cancellation));
   if(mode==='pending-remote-stop'){expect(first.status).toBe(202);expect(first.body.stop?.state).toBe('pending');expect(rec[0]?.state).toBe('stop_pending');}
   expect(stored.status).toBe('terminated');expect(receiptCount).toBe(1);expect(pause.status).toBe(200);
  },90000);
});

describe('retry-grantor', () => {
  // A Retry grant acts for the person who saved it. A hiring manager may not enable tasks:retry on its hire,
  // and its re-enable of another grant keeps the person who saved that grant on record.

  it('keeps a person\'s Retry grant: the manager cannot enable tasks:retry, and a re-enable keeps the grantor', async () => {
    const companyId = randomUUID(), lead = randomUUID(), hire = randomUUID(), person = 'person-who-granted';
    await db.insert(companies).values({ id: companyId, name: 'Retry grantor', issuePrefix: 'G' + companyId.slice(0, 7) });
    for (const [id, name, reportsTo] of [[lead, 'Lead', null], [hire, 'Hire', lead]] as const) {
      await db.insert(agents).values({ id, companyId, name, reportsTo, role: 'engineer', status: 'idle', lifecycleState: 'ready', adapterType: 'pi_local',
        adapterConfig: {}, permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
      await db.insert(companyMemberships).values({ companyId, principalType: 'agent', principalId: id, status: 'active', membershipRole: 'member' });
    }
    // The lead holds both keys with no scope, so only the Retry rule can refuse it.
    for (const [principalId, grantedByUserId] of [[lead, null], [hire, person]] as const) {
      for (const permissionKey of ['tasks:retry', 'agents:create'] as const) {
        await db.insert(principalPermissionGrants).values({ companyId, principalType: 'agent', principalId, permissionKey, scope: null, grantedByUserId });
      }
    }
    await db.insert(activityLog).values({ companyId, actorType: 'agent', actorId: lead, agentId: lead, entityType: 'agent', entityId: hire, action: 'agent.hire_created' });
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: 'agent', source: 'agent_key', agentId: lead, companyId } as typeof req.actor; next(); });
    app.use('/api', agentPermissionGrantRoutes(db)); app.use(errorHandler);
    const grantor = (permissionKey: string) => db.select({ by: principalPermissionGrants.grantedByUserId }).from(principalPermissionGrants)
      .where(and(eq(principalPermissionGrants.principalId, hire), eq(principalPermissionGrants.permissionKey, permissionKey))).then(r => r[0]?.by);

    const retry = await request(app).patch(`/api/agents/${hire}/permission-grants`).send({ permissionKey: 'tasks:retry', enabled: true });
    expect(retry.status).toBe(403);
    expect(await grantor('tasks:retry')).toBe(person);
    const other = await request(app).patch(`/api/agents/${hire}/permission-grants`).send({ permissionKey: 'agents:create', enabled: true });
    expect(other.status).toBe(200);
    expect(await grantor('agents:create')).toBe(person);
  }, 90000);
});

describe('retry-retire', () => {
  // A manager's retire of an agent the Board already retired is refused (409 agent_already_retired) and
  // writes no record, so it passes no authority over that agent's former reports.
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
});

// A hiring manager's retirement and a new assignment to the same agent: exactly one wins.
// Retire first: the writer is refused (409 agent_terminated) and no task lands on the retired
// agent. Writer first: the retirement is refused (409 agent_holds_open_work). Both at each writer
// that puts a task on an agent: headless assign, handoff, batch, channel post, and pool dispatch.
describe('assignee-retire-race', () => {
  type Fixture = { c: string; a: string; ch: string; i: string; actor: any };
  type Outcome = { ok: boolean; status?: number; code?: string; dispatched?: number; pg?: string };
  const writers: Record<string, (d: Db, f: Fixture) => Promise<any>> = {
    assign: (d, f) => assignTask(d, f.i, f.actor, { assigneeAgentId: f.a }),
    handoff: (d, f) => handoffTask(d, f.i, f.actor, { assignee: f.a }),
    batch: (d, f) => createBatchIssuesPlan(d, f.c, f.actor, { tasks: [{ title: 'Batch task', assigneeAgentId: f.a }] }),
    post: (d, f) => createChannelPost(d, f.c, f.actor, { channel: 'editing', text: 'Please review the copy', assigneeAgentId: f.a }),
    pool: (d, f) => dispatchManagedChannelPool(d, f.c, f.ch, {}),
  };
  function signal() { let done!: () => void; const promise = new Promise<void>(r => { done = r; }); return { promise, done }; }
  async function observe(p: Promise<any>): Promise<Outcome> {
    try { const x = await p; return { ok: true, dispatched: x?.dispatchedIssueIds?.length }; } catch (e: any) {
      let pg: string | undefined;
      for (let c = e; c; c = c.cause) if (typeof c.code === 'string' && /^[0-9A-Z]{5}$/.test(c.code)) pg = c.code;
      return { ok: false, status: e.status, code: e.details?.code, pg };
    }
  }
  // Resolves once some session waits on a lock, or the write finished first.
  async function lockWaitOrFinish(p: Promise<unknown>) {
    let finished = false; void p.then(() => { finished = true; });
    while (!finished) {
      const rows = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`);
      if (rows.length) return 'waiting';
      await new Promise(r => setTimeout(r, 20));
    }
    return 'finished';
  }
  // Holds a writer's transaction just before its first raw statement that matches (no statement is replaced).
  function pausedBefore(match: (q: { sql: string }) => boolean, reached: ReturnType<typeof signal>, go: ReturnType<typeof signal>) {
    let done = false;
    const wrap = (tx: any) => new Proxy(tx, { get(target, key) {
      if (key !== 'execute') return Reflect.get(target, key, target);
      return async (q: any) => {
        if (!done && match(new PgDialect().sqlToQuery(q))) { done = true; reached.done(); await go.promise; }
        return tx.execute(q);
      };
    } });
    return new Proxy(db, { get(target, key) {
      if (key === 'transaction') return (fn: any, ...rest: any[]) => target.transaction((tx: any) => fn(wrap(tx)), ...rest);
      return Reflect.get(target, key, target);
    } }) as Db;
  }
  async function fixture(): Promise<Fixture> {
    const c = randomUUID(), a = randomUUID(), ch = randomUUID(), i = randomUUID();
    await db.insert(companies).values({ id: c, name: 'Editorial', issuePrefix: 'E' + c.slice(0, 7) });
    await db.insert(agents).values({ id: a, companyId: c, name: 'Editor', role: 'engineer', status: 'idle', lifecycleState: 'ready', adapterType: 'process', runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(companyMemberships).values({ companyId: c, principalId: a, principalType: 'agent', membershipRole: 'member', status: 'active' });
    await db.insert(channels).values({ id: ch, companyId: c, path: 'editing', queueConfig: { managedPool: { agentId: a, maxConcurrency: 3 } } });
    await db.insert(issues).values({ id: i, companyId: c, title: 'Review copy', status: 'todo', channelId: ch });
    const actor = { principalType: 'local_trusted', companyId: c, companyName: 'Editorial', companyPrefix: 'E', agentIdentityPolicy: 'strict_agent_keys',
      userId: 'board', isInstanceAdmin: true, agentId: null, actorProfile: null, scopes: null, responsibleUserId: null };
    return { c, a, ch, i, actor };
  }
  const retire = (f: Fixture, hook?: () => Promise<void>) => observe(createAgentLifecycle(db).updateAndTransition(f.a, 'terminate', {}, undefined,
    async (tx: Db) => { await assertManagerMayRetire(tx, f.c, f.a); await hook?.(); }));
  const state = async (f: Fixture) => ({
    agent: (await db.select({ status: agents.status }).from(agents).where(eq(agents.id, f.a)))[0].status,
    tasks: (await db.select({ id: issues.id }).from(issues).where(eq(issues.assigneeAgentId, f.a))).length,
  });

  for (const site of Object.keys(writers)) {
    it(`retire first, then ${site}: the writer leaves no task on the retired agent`, async () => {
      const f = await fixture(); const reached = signal(), go = signal();
      const retired = retire(f, async () => { reached.done(); await go.promise; });
      let wrote!: Promise<Outcome>;
      try {
        expect(await Promise.race([reached.promise.then(() => true), retired.then(() => false)])).toBe(true);
        wrote = observe(writers[site](db, f)); await lockWaitOrFinish(wrote);
      } finally { go.done(); }
      const [r, w] = await Promise.all([retired, wrote]);
      const after = await state(f);
      expect({ retire: r.ok, ...after }).toEqual({ retire: true, agent: 'terminated', tasks: 0 });
      if (site === 'pool') expect(w).toMatchObject({ ok: true, dispatched: 0 });
      else expect(w).toMatchObject({ ok: false, status: 409, code: 'agent_terminated' });
    }, 30000);

    it(`${site} first, then retire: the retirement is refused while the task is held`, async () => {
      const f = await fixture(); const reached = signal(), go = signal();
      const wrote = observe(writers[site](pausedBefore(q => /board_events/.test(q.sql), reached, go), f));
      let retired!: Promise<Outcome>;
      try {
        expect(await Promise.race([reached.promise.then(() => true), wrote.then(() => false)])).toBe(true);
        retired = retire(f); await lockWaitOrFinish(retired);
      } finally { go.done(); }
      const [w, r] = await Promise.all([wrote, retired]);
      expect(w.ok).toBe(true);
      expect(r).toMatchObject({ ok: false, status: 409, code: 'agent_holds_open_work' });
      expect(await state(f)).toMatchObject({ agent: 'idle' });
    }, 30000);
  }

  // An agent's PATCH with a comment locks the task row before the issue update runs; a plain
  // update giving the same task to the same agent must not deadlock with it.
  it('an agent PATCH with a comment and a plain update to the same assignee both commit', async () => {
    const f = await fixture(); const lead = randomUUID(), run = randomUUID(), reviewer = randomUUID();
    await db.insert(agents).values({ id: reviewer, companyId: f.c, name: 'Reviewer', role: 'qa', status: 'idle', lifecycleState: 'ready', adapterType: 'process', runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(agents).values({ id: lead, companyId: f.c, name: 'Lead', role: 'pm', status: 'running', lifecycleState: 'ready', adapterType: 'process', runtimeConfig: { heartbeat: { enabled: false } } });
    await db.insert(companyMemberships).values({ companyId: f.c, principalId: lead, principalType: 'agent', membershipRole: 'member', status: 'active' });
    await db.update(issues).set({ assigneeAgentId: lead, status: 'in_progress' }).where(eq(issues.id, f.i));
    await db.insert(heartbeatRuns).values({ id: run, companyId: f.c, agentId: lead, scopeKind: 'issue', issueId: f.i, status: 'running', contextSnapshot: { issueId: f.i } });
    // A side transaction holds the row of an agent that only the comment mentions, so the PATCH stops right
    // after its interaction check locks the task row (it locks the task, then the agent rows), on every tree.
    const held = signal(), release = signal();
    const holder = db.transaction(async tx => { await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, reviewer)).for('update'); held.done(); await release.promise; });
    await held.promise;
    const waiters = async () => Number((await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`))[0].n);
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: 'agent', companyId: f.c, agentId: lead, runId: run, source: 'agent_jwt', onBehalfOfUserId: null, onBehalfOfMemberships: [] } as typeof req.actor; next(); });
    app.use('/api', issueRoutes(db, {} as never)); app.use(errorHandler);
    let patched!: Promise<{ ok: boolean; status: number; code?: string }>, updated!: Promise<Outcome>;
    try {
      patched = request(app).patch(`/api/issues/${f.i}`).send({ assigneeAgentId: f.a, comment: `Handing this to the editor; [@Reviewer](agent://${reviewer}) please check.` })
        .then(r => ({ ok: r.status === 200, status: r.status, code: r.body?.code ?? r.body?.error }));
      while ((await waiters()) < 1) await new Promise(r => setTimeout(r, 20));
      updated = observe(issueService(db).update(f.i, { assigneeAgentId: f.a, title: 'Review copy (edited)' }));
      while ((await waiters()) < 2) await new Promise(r => setTimeout(r, 20));
    } finally { release.done(); await holder; }
    const results = await Promise.all([patched, updated]);
    expect(results.map(r => r.ok), JSON.stringify(results)).toEqual([true, true]);
  }, 30000);

  it('a pool dispatch and an issue create for the same agent and channel both commit', async () => {
    const f = await fixture(); const reached = signal(), go = signal();
    const created = observe(issueService(db).create(f.c, { title: 'Edit copy', status: 'todo', assigneeAgentId: f.a, channelId: f.ch,
      assertCanCreateIssue: async () => { reached.done(); await go.promise; } } as any));
    let pooled!: Promise<Outcome>;
    try {
      expect(await Promise.race([reached.promise.then(() => true), created.then(() => false)])).toBe(true);
      pooled = observe(dispatchManagedChannelPool(db, f.c, f.ch, {})); await lockWaitOrFinish(pooled);
    } finally { go.done(); }
    const results = await Promise.all([created, pooled]);
    expect(results.map(r => r.ok)).toEqual([true, true]);
    expect((await state(f)).tasks).toBe(2);
  }, 30000);
});

// The reviewer's lock-order probes from paperclip#887's reads (coordination, channel, channel-post),
// assertions unchanged: no valid concurrent write may abort with a deadlock.
describe('lock-order probe: coordination', () => {
  const delay=(ms:number)=>new Promise(r=>setTimeout(r,ms));
  function signal(){let done!:()=>void;const promise=new Promise<void>(r=>done=r);return {promise,done}}
  function status(e:any){let c=e;const a=[];while(c && a.length<4){a.push({code:c.code??c.details?.code??null,status:c.status??null,message:String(c.message).split('\n')[0].slice(0,180)});c=c.cause}return a}
  const observe=(p:Promise<any>)=>p.then(x=>({ok:true,dispatch:x?.dispatchedIssueIds?.length}),e=>({ok:false,error:status(e)}));
  async function fixture(){const c=randomUUID(),a=randomUUID(),i=randomUUID(),ch=randomUUID();await db.insert(companies).values({id:c,name:'Gate check',issuePrefix:'T'+c.slice(0,7)});await db.insert(agents).values({id:a,companyId:c,name:'Editor',role:'engineer',status:'idle',lifecycleState:'ready',adapterType:'process',runtimeConfig:{heartbeat:{enabled:false}}});await db.insert(companyMemberships).values({companyId:c,principalId:a,principalType:'agent',membershipRole:'member',status:'active'});await db.insert(channels).values({id:ch,companyId:c,path:'edits',queueConfig:{managedPool:{agentId:a,maxConcurrency:1}}});await db.insert(issues).values({id:i,companyId:c,title:'Existing fixture',status:'todo',channelId:ch}); const actor={principalType:'session_user',companyId:c,companyName:'Gate check',companyPrefix:'T',agentIdentityPolicy:'strict_agent_keys',userId:'board',isInstanceAdmin:true,agentId:null,actorProfile:null,scopes:null,responsibleUserId:null} as any;return {c,a,i,ch,actor}}
  // Only stretches a gap at an existing query boundary. No application query, result or lock is replaced.
  function pausedDb(at:(q:any)=>boolean,after:boolean,ready:ReturnType<typeof signal>,go:ReturnType<typeof signal>){let done=false;const wrap=(tx:any)=>new Proxy(tx,{get(target,k){if(k==='execute')return async(q:any)=>{const match=!done&&at(new PgDialect().sqlToQuery(q));if(match){done=true;if(!after){ready.done();await go.promise}}const value=await tx.execute(q);if(match&&after){ready.done();await go.promise}return value};return Reflect.get(target,k,target)}});return new Proxy(db,{get(target,k){if(k==='transaction')return (fn:any,...opts:any[])=>target.transaction((tx:any)=>fn(wrap(tx)),...opts);return Reflect.get(target,k,target)}})}
  async function waitLockOrFinish(p:Promise<any>){let finished=false;p.then(()=>finished=true);for(let n=0;n<160&&!finished;n++){const rows=await db.execute(sql`select query from pg_stat_activity where datname=current_database() and wait_event_type='Lock' and pid <> pg_backend_pid()`);if(rows.length)return rows.map((r:any)=>String(r.query).slice(0,110));await delay(30)}return finished?'finished':'not observed'}
  for(const mode of ['batch/create','assign/update','handoff/update'])it('both valid concurrent changes commit: '+mode,async()=>{const f=await fixture(),{c,a,i,actor}=f;const ready=signal(),go=signal();const batch=mode==='batch/create';const paused=pausedDb(q=>batch?q.params.includes('agent-work:'+a):/SELECT id FROM issues.+FOR UPDATE/i.test(q.sql),!batch,ready,go);
  const first=observe(batch?issueService(paused).create(c,{title:'Ordinary task',status:'todo',assigneeAgentId:a} as any):mode==='assign/update'?assignTask(paused,i,actor,{assigneeAgentId:a}):handoffTask(paused,i,actor,{assignee:a}));let second:any;try{const reached=await Promise.race([ready.promise.then(()=>true),first.then(()=>false)]);if(!reached){go.done();throw new Error('service did not reach its expected query')}second=observe(batch?createBatchIssuesPlan(db,c,actor,{tasks:[{title:'Batch task',assigneeAgentId:a}]}):issueService(db).update(i,{assigneeAgentId:a,title:'Edited title'}));await waitLockOrFinish(second)}finally{go.done()}const results=await Promise.all([first,second]);expect(results.map(r=>r.ok)).toEqual([true,true]);},35000);
});
describe('lock-order probe: channel', () => {
  const delay=(ms:number)=>new Promise(r=>setTimeout(r,ms));
  function signal(){let done!:()=>void;const promise=new Promise<void>(r=>done=r);return {promise,done}}
  function status(e:any){let c=e;const a=[];while(c && a.length<4){a.push({code:c.code??c.details?.code??null,status:c.status??null,message:String(c.message).split('\n')[0].slice(0,180)});c=c.cause}return a}
  const observe=(p:Promise<any>)=>p.then(x=>({ok:true,dispatch:x?.dispatchedIssueIds?.length}),e=>({ok:false,error:status(e)}));
  async function fixture(){const c=randomUUID(),a=randomUUID(),i=randomUUID(),ch=randomUUID();await db.insert(companies).values({id:c,name:'Gate check',issuePrefix:'T'+c.slice(0,7)});await db.insert(agents).values({id:a,companyId:c,name:'Editor',role:'engineer',status:'idle',lifecycleState:'ready',adapterType:'process',runtimeConfig:{heartbeat:{enabled:false}}});await db.insert(companyMemberships).values({companyId:c,principalId:a,principalType:'agent',membershipRole:'member',status:'active'});await db.insert(channels).values({id:ch,companyId:c,path:'edits',queueConfig:{managedPool:{agentId:a,maxConcurrency:1}}});await db.insert(issues).values({id:i,companyId:c,title:'Existing fixture',status:'todo',channelId:ch}); const actor={principalType:'session_user',companyId:c,companyName:'Gate check',companyPrefix:'T',agentIdentityPolicy:'strict_agent_keys',userId:'board',isInstanceAdmin:true,agentId:null,actorProfile:null,scopes:null,responsibleUserId:null} as any;return {c,a,i,ch,actor}}
  // Only stretches a gap at an existing query boundary. No application query, result or lock is replaced.
  function pausedDb(at:(q:any)=>boolean,after:boolean,ready:ReturnType<typeof signal>,go:ReturnType<typeof signal>){let done=false;const wrap=(tx:any)=>new Proxy(tx,{get(target,k){if(k==='execute')return async(q:any)=>{const match=!done&&at(new PgDialect().sqlToQuery(q));if(match){done=true;if(!after){ready.done();await go.promise}}const value=await tx.execute(q);if(match&&after){ready.done();await go.promise}return value};return Reflect.get(target,k,target)}});return new Proxy(db,{get(target,k){if(k==='transaction')return (fn:any,...opts:any[])=>target.transaction((tx:any)=>fn(wrap(tx)),...opts);return Reflect.get(target,k,target)}})}
  async function waitLockOrFinish(p:Promise<any>){let finished=false;p.then(()=>finished=true);for(let n=0;n<160&&!finished;n++){const rows=await db.execute(sql`select query from pg_stat_activity where datname=current_database() and wait_event_type='Lock' and pid <> pg_backend_pid()`);if(rows.length)return rows.map((r:any)=>String(r.query).slice(0,110));await delay(30)}return finished?'finished':'not observed'}
  it('batch and handoff to the same new channel and agent',async()=>{
   const {c,a,i,actor}=await fixture(); actor.principalType='local_trusted';
   const channel='release-review'; const ready=signal(),go=signal();
   const first=observe(handoffTask(pausedDb(q=>/SELECT id FROM issues.+FOR UPDATE/i.test(q.sql),true,ready,go),i,actor,{assignee:a,channel}));
   let second:any;try{if(!await Promise.race([ready.promise.then(()=>true),first.then(()=>false)]))throw Error('no issue checkpoint');second=observe(createBatchIssuesPlan(db,c,actor,{channel,tasks:[{title:'Review change',assigneeAgentId:a}]})); await waitLockOrFinish(second)}finally{go.done()}
   const results=await Promise.all([first,second]); expect(results.map(r=>r.ok)).toEqual([true,true]);
  },35000);
  it('same channel use, ordinary concurrent calls without a SQL barrier',async()=>{
   const {c,a,i,actor}=await fixture(); actor.principalType='local_trusted';const outcomes=[];
   for(let n=0;n<36;n++){
   const channel='review-'+n;
   const batch=observe(createBatchIssuesPlan(db,c,actor,{channel,tasks:[{title:'Review change',assigneeAgentId:a}]}));
   if(n%6) await delay(n%6);
   const handoff=observe(handoffTask(db,i,actor,{channel,assignee:a}));
   const results=await Promise.all([batch,handoff]);outcomes.push({n,results});
   }
   expect(outcomes.every(o=>o.results.every(r=>r.ok))).toBe(true);
  },100000);
});
describe('lock-order probe: channel-post', () => {
  const delay=(ms:number)=>new Promise(r=>setTimeout(r,ms));
  function observe(p:Promise<any>){return p.then(()=>({ok:true}),e=>{const chain=[];for(let c=e;c&&chain.length<4;c=c.cause)chain.push({code:c.code,msg:String(c.message).split('\n')[0].slice(0,160)});return {ok:false,chain}})}
  for(const mode of ['handoff','batch'])it('channel post alongside '+mode+' to same new channel, no forced waits',async()=>{
   const c=randomUUID(),a=randomUUID(),i=randomUUID();await db.insert(companies).values({id:c,name:'Editorial',issuePrefix:'T'+c.slice(0,7)});await db.insert(agents).values({id:a,companyId:c,name:'Editor',role:'engineer',status:'idle',lifecycleState:'ready',adapterType:'process',runtimeConfig:{heartbeat:{enabled:false}}});await db.insert(companyMemberships).values({companyId:c,principalId:a,principalType:'agent',membershipRole:'member',status:'active'});await db.insert(issues).values({id:i,companyId:c,title:'Editing',status:'todo'});
   const actor={principalType:'local_trusted',companyId:c,companyName:'Editorial',companyPrefix:'T',agentIdentityPolicy:'strict_agent_keys',userId:'board',isInstanceAdmin:true,agentId:null,actorProfile:null,scopes:null,responsibleUserId:null} as any;
   const rows=[];for(let n=0;n<56;n++) {const channel='release-review-'+n;
   const post=()=>observe(createChannelPost(db,c,actor,{channel,text:'Draft '+n,...(n%4<2?{idempotencyKey:'post-'+n}:{})}));
   const writer=()=>observe(mode==='handoff'?handoffTask(db,i,actor,{channel,assignee:a}):createBatchIssuesPlan(db,c,actor,{channel,tasks:[{title:'Review '+n,assigneeAgentId:a}]}));
   const postFirst=n%2===0,lag=Math.floor(n/4)%7;const first=postFirst?post():writer();if(lag)await delay(lag);const second=postFirst?writer():post();const [x,y]=await Promise.all([first,second]);rows.push({n,postFirst,lag,post:postFirst?x:y,writer:postFirst?y:x});}
   const aborted=rows.filter(r=>!r.post.ok||!r.writer.ok);   expect(aborted).toHaveLength(0);
  },150000);
});
