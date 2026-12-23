// Fork-only suite: environment_leases:read, an unscoped read-only grant a board user with
// users:manage_permissions gives one named agent. It lets that agent read its own company's
// environment lease rows through the board lease routes, with one
// environment_leases.read_by_agent activity row per accepted read. Every other environment route,
// every other agent, and task-bridge / skill-test keys keep their base behavior.
//
// On base the grant key does not exist, the lease routes answer 403 board_access_required to an
// agent holding the stored grant, and no audit row is written. This suite fails there and passes
// with the fix.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  authUsers,
  builtInManagedResources,
  companyMemberships,
  environmentLeases,
  environments,
  principalPermissionGrants,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { accessRoutes } from "../routes/access.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { environmentRoutes } from "../routes/environments.js";
import { accessService } from "../services/access.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import {
  describeEmbeddedPostgres,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
  type SeededCompany,
} from "./helpers/route-test-harness.js";

type TestKeyScope =
  | { kind: "standard" }
  | { kind: "task_bridge"; parentIssueId: string }
  | { kind: "skill_test"; issueId: string };

type TestActor =
  | {
      type: "board";
      userId: string;
      source: string;
      companyIds: string[];
      memberships?: Array<{ companyId: string; membershipRole: string; status: string }>;
      isInstanceAdmin: boolean;
    }
  | {
      type: "agent";
      agentId: string;
      companyId: string;
      source: "agent_key";
      keyScope?: TestKeyScope;
    };

describeEmbeddedPostgres("environment_leases:read agent grant (fork)", () => {
  const ctx = useEmbeddedPostgres("environment-leases-grant-");
  let f: SeededCompany;
  let f2: SeededCompany;
  let viewerUserId: string;
  let agentAId: string;
  let agentBId: string;
  let environmentId: string;
  let boundForeignEnvironmentId: string;
  let ownLeaseId: string;
  let foreignLeaseId: string;
  let boundForeignLeaseId: string;

  function appFor(actor: TestActor) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as unknown as { actor: TestActor }).actor = actor;
      next();
    });
    app.use("/api", agentPermissionGrantRoutes(ctx.db));
    app.use("/api", environmentRoutes(ctx.db));
    app.use(errorHandler);
    return app;
  }

  const agentActor = (agentId: string, companyId: string, keyScope?: TestKeyScope): TestActor => ({
    type: "agent",
    agentId,
    companyId,
    source: "agent_key",
    ...(keyScope ? { keyScope } : {}),
  });

  async function addAgent(companyId: string, name: string) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId,
      name,
      adapterType: "process",
      status: "idle",
      runtimeConfig: {},
      permissions: {},
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId,
      principalType: "agent",
      principalId: agent!.id,
      status: "active",
      membershipRole: "member",
      updatedAt: new Date(),
    });
    return agent!;
  }

  async function addViewer(companyId: string) {
    const id = `viewer-${randomUUID()}`;
    await ctx.db.insert(authUsers).values({
      id,
      name: "Viewer V",
      email: `${id}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await ctx.db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: id,
      status: "active",
      membershipRole: "viewer",
      updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId,
      principalId: id,
      membershipRole: "viewer",
      grantedByUserId: null,
    });
    return id;
  }

  const auditRows = (companyId: string, agentId: string) => ctx.db.select({
    action: activityLog.action,
    companyId: activityLog.companyId,
    actorType: activityLog.actorType,
    agentId: activityLog.agentId,
    entityType: activityLog.entityType,
    entityId: activityLog.entityId,
    details: activityLog.details,
  }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId),
    eq(activityLog.agentId, agentId),
    eq(activityLog.action, "environment_leases.read_by_agent"),
  ));

  beforeAll(async () => {
    f = await seedCompanyWithBoardAccess(ctx.db, "Env Lease Grant");
    f2 = await seedCompanyWithBoardAccess(ctx.db, "Env Lease Foreign");
    viewerUserId = await addViewer(f.companyId);

    const agentA = await addAgent(f.companyId, "Lease Reader A");
    const agentB = await addAgent(f.companyId, "Peer B");
    agentAId = agentA.id;
    agentBId = agentB.id;

    const [environment] = await ctx.db.insert(environments).values({
      name: `Lease env ${randomUUID()}`,
      driver: "sandbox",
      status: "active",
      config: {},
      envVars: {},
    }).returning();
    environmentId = environment!.id;

    const [boundEnvironment] = await ctx.db.insert(environments).values({
      name: `Bound foreign env ${randomUUID()}`,
      driver: "sandbox",
      status: "active",
      config: {},
      envVars: {},
    }).returning();
    boundForeignEnvironmentId = boundEnvironment!.id;
    await ctx.db.insert(builtInManagedResources).values({
      companyId: f2.companyId,
      bundleKey: "managed-environment",
      resourceKind: "environment",
      resourceKey: boundForeignEnvironmentId,
      resourceId: boundForeignEnvironmentId,
      stockVersion: "test",
      stockHash: "test",
    });

    const [ownLease] = await ctx.db.insert(environmentLeases).values({
      companyId: f.companyId,
      environmentId,
      status: "active",
      provider: "daytona",
      providerLeaseId: "own-provider-lease",
      metadata: { apiKey: "should-not-leak", env: { TOKEN: "should-not-leak" } },
    }).returning();
    ownLeaseId = ownLease!.id;

    const [foreignLease] = await ctx.db.insert(environmentLeases).values({
      companyId: f2.companyId,
      environmentId,
      status: "active",
      provider: "daytona",
      providerLeaseId: "foreign-provider-lease",
      metadata: { apiKey: "foreign-secret" },
    }).returning();
    foreignLeaseId = foreignLease!.id;

    const [boundForeignLease] = await ctx.db.insert(environmentLeases).values({
      companyId: f2.companyId,
      environmentId: boundForeignEnvironmentId,
      status: "active",
      provider: "daytona",
      providerLeaseId: "bound-foreign-provider-lease",
      metadata: { apiKey: "bound-foreign-secret" },
    }).returning();
    boundForeignLeaseId = boundForeignLease!.id;
  }, 120_000);

  it("grants environment_leases:read only through a board user with users:manage_permissions, unscoped", async () => {
    const grantUrl = `/api/agents/${agentAId}/permission-grants`;
    const body = { permissionKey: "environment_leases:read", enabled: true };

    const viewerActor: TestActor = {
      type: "board",
      userId: viewerUserId,
      source: "session",
      companyIds: [f.companyId],
      memberships: [{ companyId: f.companyId, membershipRole: "viewer", status: "active" }],
      isInstanceAdmin: false,
    };
    const viewerRes = await request(appFor(viewerActor)).patch(grantUrl).send(body);
    expect(viewerRes.status, JSON.stringify(viewerRes.body)).toBe(403);
    expect(typeof viewerRes.body.error).toBe("string");

    const agentRes = await request(appFor(agentActor(agentAId, f.companyId))).patch(grantUrl).send(body);
    expect(agentRes.status, JSON.stringify(agentRes.body)).toBe(403);
    expect(agentRes.body.code).toBe("board_access_required");

    const ownerRes = await request(appFor(f.actor as TestActor)).patch(grantUrl).send(body);
    expect(ownerRes.status, JSON.stringify(ownerRes.body)).toBe(200);
    expect(ownerRes.body).toMatchObject({
      agentId: agentAId,
      companyId: f.companyId,
      permissionKey: "environment_leases:read",
      enabled: true,
    });
    const grants = await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.companyId, f.companyId),
      eq(principalPermissionGrants.principalId, agentAId),
      eq(principalPermissionGrants.permissionKey, "environment_leases:read"),
    ));
    expect(grants).toHaveLength(1);
    expect(grants[0]?.scope).toBeNull();
  });

  it("lets the granted agent read its own company's leases with one audit row per read and no foreign leases", async () => {
    // On base the grant route refuses the key, so make sure the stored grant exists before the
    // route check: base then reaches the lease gate with the grant present and answers 403.
    const existing = await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.companyId, f.companyId),
      eq(principalPermissionGrants.principalId, agentAId),
      eq(principalPermissionGrants.permissionKey, "environment_leases:read"),
    ));
    if (existing.length === 0) {
      await ctx.db.insert(principalPermissionGrants).values({
        companyId: f.companyId,
        principalType: "agent",
        principalId: agentAId,
        permissionKey: "environment_leases:read",
        scope: null,
      });
    }

    const app = appFor(agentActor(agentAId, f.companyId, { kind: "standard" }));

    const leases = await request(app).get(`/api/environments/${environmentId}/leases`);
    expect(leases.status, JSON.stringify(leases.body)).toBe(200);
    expect(Array.isArray(leases.body)).toBe(true);
    expect(leases.body.some((lease: { id: string }) => lease.id === ownLeaseId)).toBe(true);
    expect(leases.body.some((lease: { id: string }) => lease.id === foreignLeaseId)).toBe(false);
    const ownLease = leases.body.find((lease: { id: string }) => lease.id === ownLeaseId);
    expect(ownLease.metadata).toBeNull();
    expect(JSON.stringify(leases.body)).not.toContain("should-not-leak");
    expect(JSON.stringify(leases.body)).not.toContain("foreign-secret");

    let rows = await auditRows(f.companyId, agentAId);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({
      companyId: f.companyId,
      actorType: "agent",
      agentId: agentAId,
      entityType: "environment",
      entityId: environmentId,
      details: { leaseCount: 1 },
    });

    // Each accepted read writes its own row.
    const second = await request(app).get(`/api/environments/${environmentId}/leases`);
    expect(second.status, JSON.stringify(second.body)).toBe(200);
    rows = await auditRows(f.companyId, agentAId);
    expect(rows).toHaveLength(2);

    const single = await request(app).get(`/api/environment-leases/${ownLeaseId}`);
    expect(single.status, JSON.stringify(single.body)).toBe(200);
    expect(single.body.id).toBe(ownLeaseId);
    expect(single.body.metadata).toBeNull();
    expect(JSON.stringify(single.body)).not.toContain("should-not-leak");
    rows = await auditRows(f.companyId, agentAId);
    expect(rows).toHaveLength(3);

    // Another company's lease answers like a missing one.
    const foreignSingle = await request(app).get(`/api/environment-leases/${foreignLeaseId}`);
    expect(foreignSingle.status, JSON.stringify(foreignSingle.body)).toBe(404);
    rows = await auditRows(f.companyId, agentAId);
    expect(rows).toHaveLength(3);

    // An environment bound only to another company is not readable either.
    const foreignEnvironment = await request(app).get(`/api/environments/${boundForeignEnvironmentId}/leases`);
    expect([403, 404]).toContain(foreignEnvironment.status);
    expect(JSON.stringify(foreignEnvironment.body)).not.toContain("bound-foreign-provider-lease");
    expect(boundForeignLeaseId).toBeTruthy();
  });

  it("refuses scoped or user grants and drops the key from invitation defaults and package imports", async () => {
    const access = accessService(ctx.db);
    await expect(access.setPrincipalPermission(
      f.companyId, "agent", agentBId, "environment_leases:read", true, f.userId, { companyId: f2.companyId },
    )).rejects.toMatchObject({ status: 422 });
    await expect(access.setPrincipalPermission(
      f.companyId, "user", viewerUserId, "environment_leases:read", true, f.userId, null,
    )).rejects.toMatchObject({ status: 422 });
    const bGrants = await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.companyId, f.companyId),
      eq(principalPermissionGrants.principalId, agentBId),
      eq(principalPermissionGrants.permissionKey, "environment_leases:read"),
    ));
    expect(bGrants).toHaveLength(0);

    // Invitation defaults through the real board route drop the key, warn, and log the drop.
    const inviteApp = express();
    inviteApp.use(express.json({ limit: "5mb" }));
    inviteApp.use((req, _res, next) => { (req as unknown as { actor: TestActor }).actor = f.actor as TestActor; next(); });
    inviteApp.use("/api", accessRoutes(ctx.db, {
      deploymentMode: "authenticated",
      deploymentExposure: "private",
      bindHost: "127.0.0.1",
      allowedHostnames: [],
    }));
    inviteApp.use(errorHandler);
    const inviteRes = await request(inviteApp).post(`/api/companies/${f.companyId}/invites`).send({
      allowedJoinTypes: "agent",
      defaultsPayload: {
        agent: { grants: [
          { permissionKey: "environment_leases:read", scope: null },
          { permissionKey: "tasks:assign", scope: null },
        ] },
      },
    });
    expect(inviteRes.status, inviteRes.text).toBe(201);
    expect(JSON.stringify(inviteRes.body.warnings)).toContain("environment_leases:read");
    expect(JSON.stringify(inviteRes.body.defaultsPayload)).not.toContain("environment_leases:read");
    expect(JSON.stringify(inviteRes.body.defaultsPayload)).toContain("tasks:assign");
    const inviteDropLogs = await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "invite.environment_leases_read_grant_dropped"),
    ));
    expect(inviteDropLogs.length).toBeGreaterThanOrEqual(1);
    expect(inviteDropLogs.at(-1)!.details).toMatchObject({
      reason: "invitation_defaults_never_carry_environment_leases_read",
      stage: "create",
    });

    // A package never carries it: dropped, warned and logged, while the rest still imports.
    const files = {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported Leases"\n---\n',
      "agents/reader/AGENTS.md": '---\nname: "Imported Lease Reader"\nslug: reader\nkind: agent\nrole: engineer\n---\nInstructions.\n',
      ".paperclip.yaml": "schema: paperclip/v1\nagents:\n  reader:\n    adapter:\n      type: claude_local\n      config: {}\n    permissionGrants:\n      - permissionKey: environment_leases:read\n        scope: null\n      - permissionKey: tasks:assign\n        scope: null\n",
    };
    const imported = await companyPortabilityService(ctx.db).importBundle({
      source: { type: "inline" as const, files },
      include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company" as const, companyId: f.companyId },
      collisionStrategy: "rename" as const,
    }, f.userId);
    expect(imported.warnings.join("\n")).toContain("environment_leases:read");
    const readGrantRows = await ctx.db.select().from(principalPermissionGrants).where(eq(
      principalPermissionGrants.permissionKey, "environment_leases:read",
    ));
    expect(readGrantRows.every((row) => row.principalId === agentAId)).toBe(true);
    const importDropLogs = await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "company.import_environment_leases_read_grant_dropped"),
    ));
    expect(importDropLogs.length).toBeGreaterThanOrEqual(1);
    expect(importDropLogs.at(-1)!.details).toMatchObject({
      reason: "packages_never_carry_environment_leases_read",
    });
  });

  it("refuses an agent without the grant, task-bridge and skill-test keys, and leaves other environment routes board-only", async () => {
    const bApp = appFor(agentActor(agentBId, f.companyId, { kind: "standard" }));
    const deniedList = await request(bApp).get(`/api/environments/${environmentId}/leases`);
    expect(deniedList.status, JSON.stringify(deniedList.body)).toBe(403);
    expect(deniedList.body.code).toBe("board_access_required");
    const deniedSingle = await request(bApp).get(`/api/environment-leases/${ownLeaseId}`);
    expect(deniedSingle.status, JSON.stringify(deniedSingle.body)).toBe(403);
    expect(deniedSingle.body.code).toBe("board_access_required");
    expect(await auditRows(f.companyId, agentBId)).toHaveLength(0);

    const rowsBeforeKeys = await auditRows(f.companyId, agentAId);
    for (const keyScope of [
      { kind: "task_bridge" as const, parentIssueId: ownLeaseId },
      { kind: "skill_test" as const, issueId: ownLeaseId },
    ]) {
      const list = await request(appFor(agentActor(agentAId, f.companyId, keyScope)))
        .get(`/api/environments/${environmentId}/leases`);
      expect(list.status, JSON.stringify(list.body)).toBe(403);
      expect(list.body.code).toBe("board_access_required");
      const single = await request(appFor(agentActor(agentAId, f.companyId, keyScope)))
        .get(`/api/environment-leases/${ownLeaseId}`);
      expect(single.status, JSON.stringify(single.body)).toBe(403);
      expect(single.body.code).toBe("board_access_required");
    }
    expect(await auditRows(f.companyId, agentAId)).toHaveLength(rowsBeforeKeys.length);

    // Other environment routes stay board-only for the granted agent.
    const grantedApp = appFor(agentActor(agentAId, f.companyId, { kind: "standard" }));
    const environmentRead = await request(grantedApp).get(`/api/environments/${environmentId}`);
    expect(environmentRead.status).toBe(403);
    expect(environmentRead.body.code).toBe("board_access_required");
    const environmentList = await request(grantedApp).get(`/api/companies/${f.companyId}/environments`);
    expect(environmentList.status).toBe(403);
    expect(environmentList.body.code).toBe("board_access_required");
  });
});
