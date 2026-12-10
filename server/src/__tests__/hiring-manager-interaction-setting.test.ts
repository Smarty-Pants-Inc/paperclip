// A person's canConfigureOtherAgents: false on a hiring manager binds it: its pause, retire, budget and
// grant changes on its own hire are each refused with 403 agent_interaction_denied, and nothing changes.
import { randomUUID } from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { eq } from 'drizzle-orm';
import { beforeAll, afterAll, it, expect } from 'vitest';
import { createDb, agents, companies, activityLog, companyMemberships, principalPermissionGrants, type Db } from '@paperclipai/db';
import { startEmbeddedPostgresTestDatabase } from './helpers/embedded-postgres.js';
import { agentRoutes } from '../routes/agents.js';
import { costRoutes } from '../routes/costs.js';
import { agentPermissionGrantRoutes } from '../routes/agent-permission-grants.js';
import { errorHandler } from '../middleware/error-handler.js';
let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
beforeAll(async () => { pg = await startEmbeddedPostgresTestDatabase('hiring-manager-interaction-setting-'); db = createDb(pg.connectionString); }, 90000);
afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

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
