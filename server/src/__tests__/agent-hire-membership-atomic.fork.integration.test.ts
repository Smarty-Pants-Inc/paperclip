import { createHash, randomUUID } from "node:crypto";
import express from "express";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import {
  agentApiKeys,
  agents,
  authUsers,
  companies,
  companyMemberships,
  principalPermissionGrants,
} from "@paperclipai/db";
import { NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS, newStandardAgentGrantScope } from "../lib/agent-permissions.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import {
  describeEmbeddedPostgres,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "./helpers/route-test-harness.js";

// A hire through the agent routes writes the agent row, its default grants, its
// active membership and its tasks:assign grant. When any of these writes fails,
// none of them may stay behind: a live agent without its membership is the fault.
// Board actors reach the lifecycle service; agent actors on /agent-hires reach the
// in-transaction hire. Both are driven here through the real routes on a real
// database; an agent actor signs in with its own API key.

const failingTrigger = "test_agent_hire_fail_agent_membership_insert";
const laterMembershipTrigger = "test_agent_hire_fail_later_membership_write";
const laterGrantTrigger = "test_agent_hire_fail_later_task_assign_write";
const grantFaultTrigger = "test_agent_hire_fail_task_assign_write";

type ActorKind = "board" | "agent";
type HireRoute = "agent-hires" | "agents";
const actorName = (kind: ActorKind) => kind === "agent" ? "an agent actor with its own key" : "a board actor";

const generated = (prefix: string) => `${prefix} ${randomUUID().slice(0, 8)}`;

async function seedCompany(db: Parameters<typeof seedCompanyWithBoardAccess>[0], name: string, kind: ActorKind) {
  const seeded = await seedCompanyWithBoardAccess(db, name);
  // Generated names, so a response that discloses a person, an agent or a credential is caught below.
  const ownerName = generated("Owner");
  const ownerEmail = `${seeded.userId}@fixture.invalid`;
  await db.insert(authUsers).values({ id: seeded.userId, name: ownerName, email: ownerEmail,
    emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  const ownerFacts = [seeded.userId, ownerName, ownerEmail];
  if (kind === "board") {
    const headers: Record<string, string> = {};
    return { ...seeded, app: hireApp(db, (req, _res, next) => { (req as any).actor = seeded.actor; next(); }), headers, undisclosed: ownerFacts };
  }

  // An agent that holds the hire permission, calling with its own key.
  const hiringAgentId = randomUUID();
  const hiringAgentName = generated("Lead");
  const keyName = generated("Key");
  await db.insert(agents).values({ id: hiringAgentId, companyId: seeded.companyId, name: hiringAgentName, role: "engineer",
    status: "idle", adapterType: "process", runtimeConfig: { heartbeat: { enabled: false } } });
  await db.insert(companyMemberships).values({ companyId: seeded.companyId, principalType: "agent", principalId: hiringAgentId,
    status: "active", membershipRole: "member" });
  await db.insert(principalPermissionGrants).values({ companyId: seeded.companyId, principalType: "agent",
    principalId: hiringAgentId, permissionKey: "agents:create", grantedByUserId: seeded.userId });
  const token = `pcp_${randomUUID()}`;
  await db.insert(agentApiKeys).values({ companyId: seeded.companyId, agentId: hiringAgentId, name: keyName,
    responsibleUserId: seeded.userId, scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(token).digest("hex") });
  const app = hireApp(db, actorMiddleware(db, { deploymentMode: "authenticated" }));
  const headers: Record<string, string> = { Authorization: `Bearer ${token}` };
  return { ...seeded, app, headers, undisclosed: [...ownerFacts, hiringAgentName, keyName, token] };
}

// The server's own JSON limit is 10 MiB, so a bundle file over the 1 MiB file limit reaches the route.
function hireApp(db: Parameters<typeof agentRoutes>[0], actor: express.RequestHandler) {
  const app = express();
  app.use(express.json({ limit: "10mb" }));
  app.use(actor);
  app.use("/api", agentRoutes(db, {} as never));
  app.use(errorHandler);
  return app;
}

function hire(app: express.Express, headers: Record<string, string>, companyId: string, route: HireRoute, name: string,
  extra: Record<string, unknown> = {}) {
  return request(app).post(`/api/companies/${companyId}/${route}`).set(headers)
    .send({ name, role: "engineer", adapterType: "process", ...extra });
}

describeEmbeddedPostgres("an agent hire commits its membership and tasks:assign grant with the hire", () => {
  const ctx = useEmbeddedPostgres("agent-hire-membership-atomic");

  async function readHire(companyId: string, name: string) {
    const rows = await ctx.db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.name, name)));
    return Promise.all(rows.map(async agent => ({
      id: agent.id,
      status: agent.status,
      memberships: await ctx.db.select().from(companyMemberships).where(and(eq(companyMemberships.companyId, companyId),
        eq(companyMemberships.principalType, "agent"), eq(companyMemberships.principalId, agent.id))),
      grants: await ctx.db.select().from(principalPermissionGrants).where(and(eq(principalPermissionGrants.companyId, companyId),
        eq(principalPermissionGrants.principalType, "agent"), eq(principalPermissionGrants.principalId, agent.id))),
    })));
  }

  for (const route of ["agent-hires", "agents"] as const) {
    for (const kind of ["board", "agent"] as const) {
      it(`POST /${route} by ${actorName(kind)} leaves no agent behind when the membership write fails`, async () => {
        const company = await seedCompany(ctx.db, `Rollback ${route} ${kind}`, kind);
        const name = `Rollback ${route} ${kind} hire`;
        // A real trigger fails the new agent's membership insert. The hiring
        // agent's own membership was written above, before the trigger exists.
        await ctx.db.execute(sql.raw(`CREATE OR REPLACE FUNCTION ${failingTrigger}() RETURNS trigger LANGUAGE plpgsql AS $$
          BEGIN
            IF NEW.principal_type = 'agent' AND NEW.company_id = '${company.companyId}' THEN
              RAISE EXCEPTION 'injected company_memberships insert failure';
            END IF;
            RETURN NEW;
          END; $$`));
        await ctx.db.execute(sql.raw(`CREATE TRIGGER ${failingTrigger} BEFORE INSERT ON company_memberships FOR EACH ROW EXECUTE FUNCTION ${failingTrigger}()`));
        let response: request.Response;
        try {
          response = await hire(company.app, company.headers, company.companyId, route, name);
        } finally {
          await ctx.db.execute(sql.raw(`DROP TRIGGER IF EXISTS ${failingTrigger} ON company_memberships`));
          await ctx.db.execute(sql.raw(`DROP FUNCTION IF EXISTS ${failingTrigger}()`));
        }

        expect(response.status, JSON.stringify(response.body)).toBe(500);
        expect(await readHire(company.companyId, name)).toEqual([]);
        // The error names no person, agent, credential or secret of the fixture.
        for (const fact of company.undisclosed) expect(response.text).not.toContain(fact);
      });
    }
  }

  // Real triggers fail any write to the hired agent's membership or tasks:assign
  // grant from a transaction that began after the agent row was written. Writes
  // in the hire's own transaction see now() equal to the row's created_at.
  async function withWritesAfterHireFailing<T>(companyId: string, hireName: string, run: () => Promise<T>) {
    const hiredAgentWrittenEarlier = `EXISTS (SELECT 1 FROM agents WHERE agents.id::text = NEW.principal_id
      AND agents.company_id = '${companyId}' AND agents.name = '${hireName}' AND agents.created_at < now())`;
    const triggers = [
      [laterMembershipTrigger, "company_memberships", "NEW.principal_type = 'agent'"],
      [laterGrantTrigger, "principal_permission_grants", "NEW.principal_type = 'agent' AND NEW.permission_key = 'tasks:assign'"],
    ] as const;
    for (const [trigger, table, condition] of triggers) {
      await ctx.db.execute(sql.raw(`CREATE OR REPLACE FUNCTION ${trigger}() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF ${condition} AND ${hiredAgentWrittenEarlier} THEN
            RAISE EXCEPTION 'injected write after the hire committed';
          END IF;
          RETURN NEW;
        END; $$`));
      await ctx.db.execute(sql.raw(`CREATE TRIGGER ${trigger} BEFORE INSERT OR UPDATE ON ${table} FOR EACH ROW EXECUTE FUNCTION ${trigger}()`));
    }
    try {
      return await run();
    } finally {
      for (const [trigger, table] of triggers) {
        await ctx.db.execute(sql.raw(`DROP TRIGGER IF EXISTS ${trigger} ON ${table}`));
        await ctx.db.execute(sql.raw(`DROP FUNCTION IF EXISTS ${trigger}()`));
      }
    }
  }

  // Membership and grant rows of the company that belong to no agent row.
  async function accessRowsWithoutAgent(companyId: string) {
    const ids = new Set((await ctx.db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, companyId))).map(row => row.id));
    const memberships = await ctx.db.select().from(companyMemberships).where(and(eq(companyMemberships.companyId, companyId),
      eq(companyMemberships.principalType, "agent")));
    const grants = await ctx.db.select().from(principalPermissionGrants).where(and(eq(principalPermissionGrants.companyId, companyId),
      eq(principalPermissionGrants.principalType, "agent")));
    return [...memberships, ...grants].filter(row => !ids.has(row.principalId));
  }

  // A real trigger fails the hired agent's tasks:assign grant write: the UPDATE
  // of the default grant on a standard hire, the INSERT on a pending hire.
  async function withTaskAssignWriteFailing<T>(companyId: string, hireName: string, event: "INSERT" | "UPDATE", run: () => Promise<T>) {
    await ctx.db.execute(sql.raw(`CREATE OR REPLACE FUNCTION ${grantFaultTrigger}() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN
        IF NEW.principal_type = 'agent' AND NEW.permission_key = 'tasks:assign' AND EXISTS (SELECT 1 FROM agents
          WHERE agents.id::text = NEW.principal_id AND agents.company_id = '${companyId}' AND agents.name = '${hireName}') THEN
          RAISE EXCEPTION 'injected tasks:assign ${event.toLowerCase()} failure';
        END IF;
        RETURN NEW;
      END; $$`));
    await ctx.db.execute(sql.raw(`CREATE TRIGGER ${grantFaultTrigger} BEFORE ${event} ON principal_permission_grants FOR EACH ROW EXECUTE FUNCTION ${grantFaultTrigger}()`));
    try {
      return await run();
    } finally {
      await ctx.db.execute(sql.raw(`DROP TRIGGER IF EXISTS ${grantFaultTrigger} ON principal_permission_grants`));
      await ctx.db.execute(sql.raw(`DROP FUNCTION IF EXISTS ${grantFaultTrigger}()`));
    }
  }

  for (const [label, event, requireApproval] of [["a standard hire", "UPDATE", false], ["a pending hire", "INSERT", true]] as const) {
    for (const kind of ["board", "agent"] as const) {
      it(`POST /agent-hires by ${actorName(kind)}, ${label}: a failed tasks:assign ${event} leaves no agent, membership or grant`, async () => {
        const company = await seedCompany(ctx.db, `Grant ${event} ${kind}`, kind);
        if (requireApproval) await ctx.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, company.companyId));
        const name = `Grant ${event} ${kind} hire`;
        const response = await withTaskAssignWriteFailing(company.companyId, name, event,
          () => hire(company.app, company.headers, company.companyId, "agent-hires", name));

        expect(response.status, JSON.stringify(response.body)).toBe(500);
        expect(await readHire(company.companyId, name)).toEqual([]);
        expect(await accessRowsWithoutAgent(company.companyId)).toEqual([]);
        for (const fact of company.undisclosed) expect(response.text).not.toContain(fact);
      });
    }
  }

  // Bundles the managed-bundle write refuses. No company prefix, so before the
  // fix nothing checked them until after the hire.
  const refusedBundles = [
    ["a bundle file over the 1 MiB limit", "Bundle", "1 MiB",
      { files: { "AGENTS.md": "# Instructions", "notes/extra.md": "a".repeat(1024 * 1024 + 1) } }],
    ["a reserved bundle file name", "Reserved", "reserved",
      { files: { "AGENTS.md": "# Instructions", "promptTemplate.legacy.md": "Legacy prompt" } }],
    ["an entry file of 515 characters that is not among the files", "Entry", "relative instructions path",
      { files: { "AGENTS.md": "# Instructions" }, entryFile: `${"e".repeat(512)}.md` }],
  ] as const;

  for (const [label, prefix, errorText, instructionsBundle] of refusedBundles) for (const route of ["agent-hires", "agents"] as const) {
    for (const kind of ["board", "agent"] as const) {
      it(`POST /${route} by ${actorName(kind)}: ${label} is refused before the hire, leaving no agent, membership or grant`, async () => {
        const company = await seedCompany(ctx.db, `${prefix} ${route} ${kind}`, kind);
        const name = `${prefix} ${route} ${kind} hire`;
        const response = await hire(company.app, company.headers, company.companyId, route, name, {
          adapterType: "claude_local", adapterConfig: {}, instructionsBundle,
        });

        expect(response.status, JSON.stringify(response.body)).toBe(422);
        expect(response.body.error).toContain(errorText);
        expect(await readHire(company.companyId, name)).toEqual([]);
        expect(await accessRowsWithoutAgent(company.companyId)).toEqual([]);
        for (const fact of company.undisclosed) expect(response.text).not.toContain(fact);
      });
    }
  }

  for (const route of ["agent-hires", "agents"] as const) {
    for (const kind of ["board", "agent"] as const) {
      it(`POST /${route} by ${actorName(kind)} answers 201 with the membership and tasks:assign when a later write to them would fail`, async () => {
        const company = await seedCompany(ctx.db, `Later write ${route} ${kind}`, kind);
        const name = `Later write ${route} ${kind} hire`;
        const response = await withWritesAfterHireFailing(company.companyId, name,
          () => hire(company.app, company.headers, company.companyId, route, name));
        expect(response.status, JSON.stringify(response.body)).toBe(201);

        const [hired] = await readHire(company.companyId, name);
        expect(hired?.memberships.map(row => ({ status: row.status, membershipRole: row.membershipRole })))
          .toEqual([{ status: "active", membershipRole: "member" }]);
        expect(hired?.grants.filter(row => row.permissionKey === "tasks:assign").map(row => row.grantedByUserId))
          .toEqual([kind === "board" ? company.userId : null]);
      });
    }
  }

  for (const kind of ["board", "agent"] as const) {
    it(`POST /agent-hires by ${actorName(kind)} pending approval answers 201 with the membership and tasks:assign when a later write to them would fail`, async () => {
      const company = await seedCompany(ctx.db, `Later write approval ${kind}`, kind);
      await ctx.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, company.companyId));
      const name = `Later write approval ${kind} hire`;
      const response = await withWritesAfterHireFailing(company.companyId, name,
        () => hire(company.app, company.headers, company.companyId, "agent-hires", name));
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      expect(response.body.approval?.status).toBe("pending");

      const [hired] = await readHire(company.companyId, name);
      expect(hired?.status).toBe("pending_approval");
      expect(hired?.memberships.map(row => ({ status: row.status, membershipRole: row.membershipRole })))
        .toEqual([{ status: "active", membershipRole: "member" }]);
      expect(hired?.grants.map(row => ({ key: row.permissionKey, grantedByUserId: row.grantedByUserId })))
        .toEqual([{ key: "tasks:assign", grantedByUserId: kind === "board" ? company.userId : null }]);
    });
  }

  for (const kind of ["board", "agent"] as const) {
    it(`POST /agent-hires by ${actorName(kind)} writes the membership, tasks:assign and the default grants`, async () => {
      const company = await seedCompany(ctx.db, `Success ${kind}`, kind);
      const name = `Success ${kind} hire`;
      const response = await hire(company.app, company.headers, company.companyId, "agent-hires", name);
      expect(response.status, JSON.stringify(response.body)).toBe(201);

      const [hired] = await readHire(company.companyId, name);
      expect(hired?.id).toBe(response.body.agent.id);
      expect(hired?.memberships.map(row => ({ status: row.status, membershipRole: row.membershipRole })))
        .toEqual([{ status: "active", membershipRole: "member" }]);
      const expectedGrantedBy = kind === "board" ? company.userId : null;
      expect(hired?.grants.map(row => ({ key: row.permissionKey, scope: row.scope, grantedByUserId: row.grantedByUserId }))
        .sort((a, b) => a.key.localeCompare(b.key))).toEqual([...NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS].sort().map(key => ({
        key,
        scope: newStandardAgentGrantScope(key, hired!.id),
        grantedByUserId: key === "tasks:assign" ? expectedGrantedBy : null,
      })));
    });

    it(`POST /agent-hires by ${actorName(kind)} in a company that requires approval writes the membership and tasks:assign only`, async () => {
      const company = await seedCompany(ctx.db, `Approval ${kind}`, kind);
      await ctx.db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, company.companyId));
      const name = `Approval ${kind} hire`;
      const response = await hire(company.app, company.headers, company.companyId, "agent-hires", name);
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      expect(response.body.approval?.status).toBe("pending");

      const [hired] = await readHire(company.companyId, name);
      expect(hired?.status).toBe("pending_approval");
      expect(hired?.memberships.map(row => ({ status: row.status, membershipRole: row.membershipRole })))
        .toEqual([{ status: "active", membershipRole: "member" }]);
      expect(hired?.grants.map(row => ({ key: row.permissionKey, scope: row.scope, grantedByUserId: row.grantedByUserId })))
        .toEqual([{ key: "tasks:assign", scope: null, grantedByUserId: kind === "board" ? company.userId : null }]);
    });
  }
});
