// Fork-only suite: approvals:decide is a person's own delegation to their current main agent.
// Real database, real routes and the real auth middleware: people sign in through a session
// and agents present their own API key, never an injected actor. One case per blocker, plus
// controls that hold before and after the fix.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  activityLog,
  agentApiKeys,
  agentWakeupRequests,
  agents,
  approvals,
  budgetPolicies,
  companies,
  companyMemberships,
  heartbeatRuns,
  instanceUserRoles,
  invites,
  issues,
  joinRequests,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { accessRoutes } from "../routes/access.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("approvals:decide consent and ownership (fork)", () => {
  const ctx = useEmbeddedPostgres("agent-approval-decide-consent-");
  const ORIGIN = "http://127.0.0.1:41999";
  const browsers = new Map<string, ReturnType<typeof request.agent>>();
  let app!: express.Express;
  const originalEnv = {
    secret: process.env.BETTER_AUTH_SECRET,
    rateLimit: process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED,
  };

  beforeAll(() => {
    process.env.BETTER_AUTH_SECRET = originalEnv.secret ?? randomBytes(32).toString("hex");
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    const auth = createBetterAuthInstance(ctx.db, {
      deploymentMode: "authenticated",
      deploymentExposure: "private",
      authBaseUrlMode: "explicit",
      authPublicBaseUrl: ORIGIN,
      authDisableSignUp: false,
      allowedHostnames: ["127.0.0.1"],
      port: 41999,
    } as Config, [ORIGIN]);
    app = express();
    app.all("/api/auth/{*authPath}", createBetterAuthHandler(auth));
    app.use(express.json({ limit: "5mb" }));
    app.use(actorMiddleware(ctx.db, {
      deploymentMode: "authenticated",
      resolveSession: (req) => resolveBetterAuthSession(auth, req),
    }));
    app.use("/api", agentPermissionGrantRoutes(ctx.db));
    app.use("/api", approvalRoutes(ctx.db));
    app.use("/api", accessRoutes(ctx.db, {
      deploymentMode: "authenticated", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [],
    }));
    app.use("/api", issueRoutes(ctx.db, {} as never));
    app.use(errorHandler);
  });

  afterAll(() => {
    if (originalEnv.secret === undefined) delete process.env.BETTER_AUTH_SECRET;
    else process.env.BETTER_AUTH_SECRET = originalEnv.secret;
    if (originalEnv.rateLimit === undefined) delete process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;
    else process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = originalEnv.rateLimit;
  });

  async function signUpPerson(name: string) {
    const browser = request.agent(app).set("Origin", ORIGIN);
    const res = await browser.post("/api/auth/sign-up/email").send({
      name, email: `${randomUUID()}@example.test`, password: randomUUID(),
    });
    expect(res.status, res.text).toBe(200);
    const userId = res.body.user.id as string;
    browsers.set(userId, browser);
    return userId;
  }

  function personBrowser(userId: string) {
    const browser = browsers.get(userId);
    if (!browser) throw new Error(`No signed-in browser for ${userId}`);
    return browser;
  }

  async function addPerson(
    companyId: string,
    name: string,
    role: "owner" | "admin" | "operator" | "viewer" = "operator",
    options: { instanceAdmin?: boolean } = {},
  ) {
    const userId = await signUpPerson(name);
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: role, updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId, principalId: userId, membershipRole: role, grantedByUserId: null,
    });
    if (options.instanceAdmin) {
      await ctx.db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
    }
    return userId;
  }

  async function addAgent(
    companyId: string,
    createdByUserId: string,
    name: string,
    role = "agent",
  ) {
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name, role, adapterType: "process", status: "idle", createdByUserId,
    }).returning();
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: agent!.id, status: "active", membershipRole: "member", updatedAt: new Date(),
    });
    return agent!;
  }

  async function bindMainAgent(companyId: string, userId: string, agentId: string) {
    await ctx.db.insert(userCompanyPreferences).values({
      companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true,
    });
  }

  async function agentKey(companyId: string, agentId: string, responsibleUserId: string) {
    const token = `pcp_${randomUUID()}`;
    await ctx.db.insert(agentApiKeys).values({
      companyId, agentId, name: "Fork consent test key",
      keyHash: createHash("sha256").update(token).digest("hex"),
      responsibleUserId,
    });
    return token;
  }

  async function seed() {
    const companyId = randomUUID();
    const ownerId = await signUpPerson("Owner Person");
    await ctx.db.insert(companies).values({
      id: companyId,
      name: `Approvals decide consent ${companyId}`,
      issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: ownerId, status: "active",
      membershipRole: "owner", updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId, principalId: ownerId, membershipRole: "owner", grantedByUserId: null,
    });
    const main = await addAgent(companyId, ownerId, "Owner Person's main agent");
    await bindMainAgent(companyId, ownerId, main.id);
    return { companyId, ownerId, main };
  }

  const approvalDecideGrants = (companyId: string, agentId: string) => ctx.db.select().from(principalPermissionGrants).where(and(
    eq(principalPermissionGrants.companyId, companyId),
    eq(principalPermissionGrants.principalType, "agent"),
    eq(principalPermissionGrants.principalId, agentId),
    eq(principalPermissionGrants.permissionKey, "approvals:decide"),
  ));

  async function pendingApproval(companyId: string, requestedByUserId: string) {
    const [approval] = await ctx.db.insert(approvals).values({
      companyId, type: "request_board_approval", status: "pending",
      requestedByUserId, requestedByAgentId: null,
      payload: { title: "Release the banner" }, decisionNote: null, decidedByUserId: null, decidedAt: null,
    }).returning();
    return approval!;
  }

  const storedApproval = (id: string) =>
    ctx.db.select().from(approvals).where(eq(approvals.id, id)).then((rows) => rows[0]!);

  // ---- controls: pass on the base and on the fix ----

  it("control: a person grants approvals:decide to their own current main agent, who decides as them", async () => {
    const f = await seed();
    const approval = await pendingApproval(f.companyId, f.ownerId);
    const personApp = personBrowser(f.ownerId);

    const granted = await personApp
      .patch(`/api/agents/${f.main.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });
    expect(granted.status, granted.text).toBe(200);
    expect(await approvalDecideGrants(f.companyId, f.main.id)).toEqual([
      expect.objectContaining({ grantedByUserId: f.ownerId, scope: null }),
    ]);

    const token = await agentKey(f.companyId, f.main.id, f.ownerId);
    const decided = await request(app)
      .post(`/api/approvals/${approval.id}/approve`)
      .set("Authorization", `Bearer ${token}`)
      .send({ decisionNote: "Approved by my main agent" });
    expect(decided.status, decided.text).toBe(200);
    expect(decided.body).toMatchObject({ id: approval.id, status: "approved", decidedByUserId: f.ownerId });
    expect(await storedApproval(approval.id)).toMatchObject({
      status: "approved", decidedByUserId: f.ownerId, decisionNote: "Approved by my main agent",
    });
  });

  it("control: a person can still grant tasks:retry to an agent that is not their main agent, and its Retry works", async () => {
    const f = await seed();
    const worker = await addAgent(f.companyId, f.ownerId, "Retry worker");
    const personApp = personBrowser(f.ownerId);

    const granted = await personApp
      .patch(`/api/agents/${worker.id}/permission-grants`)
      .send({ permissionKey: "tasks:retry", enabled: true });
    expect(granted.status, granted.text).toBe(200);
    const rows = await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.companyId, f.companyId),
      eq(principalPermissionGrants.principalId, worker.id),
      eq(principalPermissionGrants.permissionKey, "tasks:retry"),
    ));
    expect(rows).toEqual([expect.objectContaining({ grantedByUserId: f.ownerId, scope: null })]);

    const [company] = await ctx.db.select().from(companies).where(eq(companies.id, f.companyId));
    const now = new Date("2026-05-06T18:00:00.000Z");
    const issueId = randomUUID();
    const sourceRunId = randomUUID();
    const retryRunId = randomUUID();
    const wakeupRequestId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: sourceRunId, companyId: f.companyId, agentId: worker.id,
      invocationSource: "assignment", triggerDetail: "system", status: "failed",
      error: "transient upstream error", errorCode: "adapter_failed", finishedAt: now,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" }, updatedAt: now, createdAt: now,
    });
    await ctx.db.insert(agentWakeupRequests).values({
      id: wakeupRequestId, companyId: f.companyId, agentId: worker.id,
      source: "automation", triggerDetail: "system", reason: "bounded_transient_heartbeat_retry",
      payload: {
        issueId, retryOfRunId: sourceRunId,
        scheduledRetryAt: new Date("2026-05-06T19:00:00.000Z").toISOString(),
      },
      status: "queued",
    });
    await ctx.db.insert(heartbeatRuns).values({
      id: retryRunId, companyId: f.companyId, agentId: worker.id,
      invocationSource: "automation", triggerDetail: "system", status: "scheduled_retry",
      wakeupRequestId, retryOfRunId: sourceRunId,
      scheduledRetryAt: new Date("2026-05-06T19:00:00.000Z"), scheduledRetryAttempt: 2,
      scheduledRetryReason: "transient_failure",
      contextSnapshot: {
        issueId, wakeReason: "bounded_transient_heartbeat_retry",
        retryOfRunId: sourceRunId,
        scheduledRetryAt: new Date("2026-05-06T19:00:00.000Z").toISOString(),
        scheduledRetryAttempt: 2, retryReason: "transient_failure",
      },
      updatedAt: now, createdAt: now,
    });
    await ctx.db.update(agentWakeupRequests).set({ runId: retryRunId }).where(eq(agentWakeupRequests.id, wakeupRequestId));
    await ctx.db.insert(issues).values({
      id: issueId, companyId: f.companyId, title: "Retryable issue", status: "in_progress",
      priority: "medium", assigneeAgentId: worker.id, executionRunId: retryRunId,
      executionAgentNameKey: "retry-worker", executionLockedAt: now, issueNumber: 1,
      identifier: `${company!.issuePrefix}-1`,
    });
    await ctx.db.update(heartbeatRuns).set({ createdAt: new Date("2026-05-06T18:00:01.000Z") })
      .where(eq(heartbeatRuns.id, retryRunId));

    const token = await agentKey(f.companyId, worker.id, f.ownerId);
    const retried = await request(app)
      .post(`/api/issues/${issueId}/retry`)
      .set("Authorization", `Bearer ${token}`)
      .set("x-paperclip-run-id", sourceRunId)
      .send({ idempotencyKey: randomUUID(), observedRunId: retryRunId });

    expect(retried.status, retried.text).toBe(202);
    expect(retried.body).toMatchObject({ accepted: true });
    const events = await ctx.db.select().from(activityLog).where(and(
      eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.retry_requested_by_agent"),
    ));
    expect(events).toEqual([expect.objectContaining({
      actorType: "agent", actorId: worker.id, details: expect.objectContaining({ grantedByUserId: f.ownerId }),
    })]);
  }, 90_000);

  // ---- blocker 1: the grantee must be the grantor's CURRENT main agent when the grant is used ----

  it("RED 1: a worker and a former main agent holding approvals:decide are refused when they try to decide", async () => {
    const f = await seed();
    const worker = await addAgent(f.companyId, f.ownerId, "Worker near the main agent");
    const former = await addAgent(f.companyId, f.ownerId, "Former main agent");
    // The person now follows a new main agent; the former main agent and the worker have stale grants.
    const current = await addAgent(f.companyId, f.ownerId, "Current main agent");
    await ctx.db.update(userCompanyPreferences).set({ primaryAgentId: current.id }).where(and(
      eq(userCompanyPreferences.companyId, f.companyId), eq(userCompanyPreferences.userId, f.ownerId),
    ));
    await ctx.db.insert(principalPermissionGrants).values([
      { companyId: f.companyId, principalType: "agent", principalId: worker.id, permissionKey: "approvals:decide", scope: null, grantedByUserId: f.ownerId },
      { companyId: f.companyId, principalType: "agent", principalId: former.id, permissionKey: "approvals:decide", scope: null, grantedByUserId: f.ownerId },
    ]);

    for (const [label, agent] of [["worker", worker], ["former main agent", former]] as const) {
      const approval = await pendingApproval(f.companyId, f.ownerId);
      const token = await agentKey(f.companyId, agent.id, f.ownerId);
      const res = await request(app)
        .post(`/api/approvals/${approval.id}/approve`)
        .set("Authorization", `Bearer ${token}`)
        .send({ decisionNote: `Decided by ${label}` });
      expect(res.status, `${label}: ${res.text}`).toBe(403);
      expect(await storedApproval(approval.id), label).toMatchObject({
        status: "pending", decidedByUserId: null, decisionNote: null,
      });
      expect(await ctx.db.select().from(activityLog).where(and(
        eq(activityLog.entityId, approval.id), eq(activityLog.action, "approval.approved"),
      )), label).toEqual([]);
    }
  });

  // ---- blocker 2: the personal key never travels through invitations or company packages ----

  it("RED 2: invitations and company packages drop approvals:decide, and a package export never carries it", async () => {
    const f = await seed();
    const inviterApp = personBrowser(f.ownerId);
    const grants = [
      { permissionKey: "approvals:decide", scope: null },
      { permissionKey: "tasks:assign", scope: null },
    ];

    const createdInvite = await inviterApp
      .post(`/api/companies/${f.companyId}/invites`)
      .send({ allowedJoinTypes: "agent", defaultsPayload: { agent: { grants } } });
    expect(createdInvite.status, createdInvite.text).toBe(201);
    expect(JSON.stringify(createdInvite.body.warnings)).toContain("approvals:decide");
    const [storedInvite] = await ctx.db.select().from(invites).where(eq(invites.id, createdInvite.body.id));
    expect(JSON.stringify(storedInvite!.defaultsPayload)).not.toContain("approvals:decide");
    expect(JSON.stringify(storedInvite!.defaultsPayload)).toContain("tasks:assign");

    // A legacy invite already holding approvals:decide in its stored defaults must not confer it either.
    const ceo = await addAgent(f.companyId, f.ownerId, "Company CEO", "ceo");
    expect(ceo.role).toBe("ceo");
    const legacyName = `Legacy joiner ${randomUUID().slice(0, 8)}`;
    const [legacyInvite] = await ctx.db.insert(invites).values({
      companyId: f.companyId, inviteType: "company_join", tokenHash: randomUUID(),
      allowedJoinTypes: "agent", expiresAt: new Date(Date.now() + 60_000),
      defaultsPayload: { agent: { grants } }, invitedByUserId: f.ownerId,
    }).returning();
    const [legacyJoin] = await ctx.db.insert(joinRequests).values({
      companyId: f.companyId, inviteId: legacyInvite!.id, requestType: "agent",
      requestIp: "127.0.0.1", agentName: legacyName, adapterType: "process",
    }).returning();
    const approved = await inviterApp
      .post(`/api/companies/${f.companyId}/join-requests/${legacyJoin!.id}/approve`)
      .send({});
    expect(approved.status, approved.text).toBeLessThan(300);
    expect(JSON.stringify(approved.body.warnings)).toContain("approvals:decide");
    const [legacyAgent] = await ctx.db.select().from(agents).where(and(
      eq(agents.companyId, f.companyId), eq(agents.name, legacyName),
    ));
    expect(legacyAgent).toBeTruthy();
    expect(await approvalDecideGrants(f.companyId, legacyAgent!.id)).toEqual([]);
    expect(await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, legacyAgent!.id),
      eq(principalPermissionGrants.permissionKey, "tasks:assign"),
    ))).toHaveLength(1);

    // Export drops the personal grant and keeps the ordinary one.
    await ctx.db.insert(principalPermissionGrants).values([
      { companyId: f.companyId, principalType: "agent", principalId: f.main.id, permissionKey: "approvals:decide", scope: null, grantedByUserId: f.ownerId },
      { companyId: f.companyId, principalType: "agent", principalId: f.main.id, permissionKey: "tasks:assign", scope: null, grantedByUserId: f.ownerId },
    ]);
    const portability = companyPortabilityService(ctx.db);
    const include = { company: false, agents: true, projects: false, issues: false, skills: false };
    const exported = await portability.exportBundle(f.companyId, { include });
    const exportedMain = exported.manifest.agents.find((agent) => agent.name === "Owner Person's main agent");
    expect(exportedMain).toBeTruthy();
    expect(exportedMain!.permissionGrants.some((grant) => grant.permissionKey === "approvals:decide")).toBe(false);
    expect(exportedMain!.permissionGrants.some((grant) => grant.permissionKey === "tasks:assign")).toBe(true);

    // Importing a package that names approvals:decide drops it, warns, logs, and keeps the rest.
    const importFiles = {
      "COMPANY.md": '---\nschema: "agentcompanies/v1"\nname: "Imported"\n---\n',
      "agents/reader/AGENTS.md": '---\nname: "Imported Reader"\nslug: reader\nkind: agent\nrole: engineer\n---\nInstructions.\n',
      ".paperclip.yaml": "schema: paperclip/v1\nagents:\n  reader:\n    adapter:\n      type: claude_local\n      config: {}\n    permissionGrants:\n      - permissionKey: approvals:decide\n        scope: null\n      - permissionKey: tasks:assign\n        scope: null\n",
    };
    const imported = await portability.importBundle({
      source: { type: "inline", files: importFiles },
      include: { company: false, agents: true, projects: false, issues: false },
      target: { mode: "existing_company", companyId: f.companyId },
      collisionStrategy: "rename",
    }, f.ownerId);
    expect(imported.warnings.join("\n")).toContain("approvals:decide");
    expect(await approvalDecideGrants(f.companyId, imported.agents[0]!.id!)).toEqual([]);
    expect(await ctx.db.select().from(principalPermissionGrants).where(and(
      eq(principalPermissionGrants.principalId, imported.agents[0]!.id!),
      eq(principalPermissionGrants.permissionKey, "tasks:assign"),
    ))).toHaveLength(1);
  }, 90_000);

  // ---- finding 2: a budget-bearing hire is a person's decision, never the agent's ----

  it("RED: a delegated hire decision refuses a positive monthly budget and allows a hire with none", async () => {
    const f = await seed();
    await ctx.db.insert(principalPermissionGrants).values({
      companyId: f.companyId, principalType: "agent", principalId: f.main.id,
      permissionKey: "approvals:decide", scope: null, grantedByUserId: f.ownerId,
    });
    const token = await agentKey(f.companyId, f.main.id, f.ownerId);
    const [budgeted] = await ctx.db.insert(approvals).values({
      companyId: f.companyId, type: "hire_agent", status: "pending",
      requestedByUserId: f.ownerId, requestedByAgentId: null,
      payload: { name: "Budgeted hire", role: "engineer", adapterType: "process", budgetMonthlyCents: 5000 },
      decisionNote: null, decidedByUserId: null, decidedAt: null,
    }).returning();
    const [unbudgeted] = await ctx.db.insert(approvals).values({
      companyId: f.companyId, type: "hire_agent", status: "pending",
      requestedByUserId: f.ownerId, requestedByAgentId: null,
      payload: { name: "Unbudgeted hire", role: "engineer", adapterType: "process" },
      decisionNote: null, decidedByUserId: null, decidedAt: null,
    }).returning();

    const refused = await request(app)
      .post(`/api/approvals/${budgeted!.id}/approve`)
      .set("Authorization", `Bearer ${token}`)
      .send({ decisionNote: "Delegated budgeted hire" });
    expect(refused.status, refused.text).toBe(403);
    expect(refused.body.error).toMatch(/budget/i);
    expect(refused.body.error).toMatch(/person/i);
    expect(refused.body.error).toMatch(/hire/i);
    expect(await storedApproval(budgeted!.id)).toMatchObject({
      status: "pending", decidedByUserId: null, decidedAt: null,
    });
    expect(await ctx.db.select().from(agents).where(and(
      eq(agents.companyId, f.companyId), eq(agents.name, "Budgeted hire"),
    ))).toEqual([]);

    const allowed = await request(app)
      .post(`/api/approvals/${unbudgeted!.id}/approve`)
      .set("Authorization", `Bearer ${token}`)
      .send({ decisionNote: "Delegated hire with no budget" });
    expect(allowed.status, allowed.text).toBe(200);
    expect(await storedApproval(unbudgeted!.id)).toMatchObject({
      status: "approved", decidedByUserId: f.ownerId,
    });
    const [created] = await ctx.db.select().from(agents).where(and(
      eq(agents.companyId, f.companyId), eq(agents.name, "Unbudgeted hire"),
    ));
    expect(created).toBeTruthy();
    expect(created!.budgetMonthlyCents).toBe(0);
    expect(await ctx.db.select().from(budgetPolicies).where(and(
      eq(budgetPolicies.companyId, f.companyId),
      eq(budgetPolicies.scopeType, "agent"),
      eq(budgetPolicies.scopeId, created!.id),
    ))).toEqual([]);
  });

  // ---- blocker 3: only the person may grant approvals:decide, to their own current main agent ----

  it("RED 3: an ordinary member toggles approvals:decide only for their own main agent, and admins cannot grant it to someone else or to an unowned agent", async () => {
    const f = await seed();
    const member = await addPerson(f.companyId, "Ordinary member", "operator");
    const memberMain = await addAgent(f.companyId, member, "Member's main agent");
    await bindMainAgent(f.companyId, member, memberMain.id);
    const memberApp = personBrowser(member);

    const enabled = await memberApp
      .patch(`/api/agents/${memberMain.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });
    expect(enabled.status, enabled.text).toBe(200);
    expect(await approvalDecideGrants(f.companyId, memberMain.id)).toEqual([
      expect.objectContaining({ grantedByUserId: member, scope: null }),
    ]);
    const disabled = await memberApp
      .patch(`/api/agents/${memberMain.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: false });
    expect(disabled.status, disabled.text).toBe(200);
    expect(await approvalDecideGrants(f.companyId, memberMain.id)).toEqual([]);

    // An instance admin (a company owner here) cannot grant it on another person's main agent.
    const admin = await addPerson(f.companyId, "Instance admin", "owner", { instanceAdmin: true });
    const otherPerson = await addPerson(f.companyId, "Other person", "operator");
    const otherMain = await addAgent(f.companyId, otherPerson, "Other person's main agent");
    await bindMainAgent(f.companyId, otherPerson, otherMain.id);
    const byAdmin = await personBrowser(admin)
      .patch(`/api/agents/${otherMain.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });
    expect(byAdmin.status, byAdmin.text).toBe(403);
    expect(await approvalDecideGrants(f.companyId, otherMain.id)).toEqual([]);

    // A company owner cannot grant it to an agent nobody owns.
    const unowned = await addAgent(f.companyId, f.ownerId, "Unowned worker");
    const byOwner = await personBrowser(f.ownerId)
      .patch(`/api/agents/${unowned.id}/permission-grants`)
      .send({ permissionKey: "approvals:decide", enabled: true });
    expect(byOwner.status, byOwner.text).toBe(403);
    expect(await approvalDecideGrants(f.companyId, unowned.id)).toEqual([]);
  });
});
