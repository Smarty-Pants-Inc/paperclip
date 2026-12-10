// A Retry grant acts for the person who saved it. A hiring manager may not enable tasks:retry on its hire,
// and its re-enable of another grant keeps the person who saved that grant on record.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { and, eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentPermissionGrantRoutes } from '../routes/agent-permission-grants.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async () => { pg = await startEmbeddedPostgresTestDatabase('hiring-manager-retry-grantor-'); db = createDb(pg.connectionString); }, 90000);
afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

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
