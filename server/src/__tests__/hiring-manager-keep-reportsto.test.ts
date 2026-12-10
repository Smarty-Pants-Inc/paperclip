// A configuration write that keeps reportsTo naming a retired agent is allowed (for example a Board
// rollback); a write that changes reportsTo to a retired agent is refused (409).
import { randomUUID } from 'node:crypto';
import { eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { createAgentLifecycle } from '../services/agent-lifecycle.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async()=>{pg=await startEmbeddedPostgresTestDatabase('hiring-manager-keep-reportsto-'); db=createDb(pg.connectionString);},90000);
afterAll(async()=>{await db?.$client.end();await pg?.cleanup();});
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
