// A hiring manager's retirement and a task assignment to the same hire cannot interleave so that the
// task lands on the retired hire. A separate transaction holds the task row, so the assignment stalls
// inside its own transaction while the manager retires the hire; then the row is released.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq, sql } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, issues, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentRoutes } from '../routes/agents.js';
import { issueService } from '../services/index.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async () => { pg = await startEmbeddedPostgresTestDatabase('hiring-manager-retire-race-'); db = createDb(pg.connectionString); }, 90000);
afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

async function lockWaiters() {
  const rows = await db.execute(sql`select count(*)::int as n from pg_stat_activity
    where datname = current_database() and wait_event_type = 'Lock'`);
  return Number((rows as unknown as Array<{ n: number }>)[0]?.n ?? 0);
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
