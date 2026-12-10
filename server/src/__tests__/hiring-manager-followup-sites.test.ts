// New work for a retired agent is refused at the bulk import, the headless assign and the approval
// of a pending hire under a retired manager.
import { randomUUID } from 'node:crypto';
import { eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, issues, companyMemberships, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { issueService } from '../services/index.js';
import { createAgentLifecycle } from '../services/agent-lifecycle.js';
import { assignTask } from '../services/headless-task-workflows.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-followup-sites-'); db=createDb(pg.connectionString);},90000);
afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
const attempt=async(fn:()=>Promise<unknown>)=>{try{await fn();return {status:'accepted'};}catch(e){return {status:(e as any).status ?? 'error',message:String((e as Error).message).slice(0,140)};}};
it('refuses new work for a retired agent: bulk import, headless assign, hire approval', async()=>{
  const c=randomUUID(), lead=randomUUID(), retired=randomUUID(), pending=randomUUID(), loose=randomUUID();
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
