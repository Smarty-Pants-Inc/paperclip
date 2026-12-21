// Fork-only suite: a plugin's ordinary permission replacement keeps a person's own approvals:decide
// delegation; only that person's explicit revoke ends it. Real database, real routes, real sign-in,
// real agent API keys and the real plugin host services.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  agentApiKeys,
  agents,
  approvals,
  companies,
  companyMemberships,
  heartbeatRuns,
  principalPermissionGrants,
  userCompanyPreferences,
} from "@paperclipai/db";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { approvalRoutes } from "../routes/approvals.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { agentPermissionGrantActor } from "../services/agent-grant-actor.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { approvalForPerson, liveRunFor } from "./helpers/approval-for-person.fork.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describeEmbeddedPostgres("approvals:decide across a plugin's permission replacement (fork)", () => {
  const ctx = useEmbeddedPostgres("agent-approval-decide-replacement-");
  const ORIGIN = "http://127.0.0.1:41998";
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
      port: 41998,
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
    app.use(errorHandler);
  });

  afterAll(() => {
    if (originalEnv.secret === undefined) delete process.env.BETTER_AUTH_SECRET;
    else process.env.BETTER_AUTH_SECRET = originalEnv.secret;
    if (originalEnv.rateLimit === undefined) delete process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;
    else process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = originalEnv.rateLimit;
  });

  async function seed() {
    const browser = request.agent(app).set("Origin", ORIGIN);
    const signedUp = await browser.post("/api/auth/sign-up/email").send({
      name: "Owner Person", email: `${randomUUID()}@example.test`, password: randomUUID(),
    });
    expect(signedUp.status, signedUp.text).toBe(200);
    const ownerId = signedUp.body.user.id as string;
    const companyId = randomUUID();
    await ctx.db.insert(companies).values({
      id: companyId,
      name: `Permission replacement ${companyId}`,
      issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: ownerId, status: "active", membershipRole: "owner", updatedAt: new Date(),
    });
    await ensureHumanRoleDefaultGrants(ctx.db, {
      companyId, principalId: ownerId, membershipRole: "owner", grantedByUserId: null,
    });
    const [main] = await ctx.db.insert(agents).values({
      companyId, name: "Owner Person's main agent", role: "agent", adapterType: "process", status: "idle", createdByUserId: ownerId,
    }).returning();
    const mainId = main!.id;
    await ctx.db.insert(companyMemberships).values({
      companyId, principalType: "agent", principalId: mainId, status: "active", membershipRole: "member", updatedAt: new Date(),
    });
    await ctx.db.insert(userCompanyPreferences).values({
      companyId, userId: ownerId, primaryAgentId: mainId, primaryAgentInitialized: true,
    });
    const token = `pcp_${randomUUID()}`;
    await ctx.db.insert(agentApiKeys).values({
      companyId, agentId: mainId, name: "Fork replacement test key",
      keyHash: createHash("sha256").update(token).digest("hex"), responsibleUserId: ownerId,
    });
    const liveRun = await liveRunFor(ctx.db, companyId, mainId, ownerId);
    const asAgent = (path: string, runId: string | null = liveRun, bearer = token) => {
      const req = request(app).post(path).set("Authorization", `Bearer ${bearer}`);
      return runId === null ? req : req.set("X-Paperclip-Run-Id", runId);
    };

    return {
      companyId, ownerId, mainId, liveRun, asAgent,
      delegate: async (enabled: boolean) => {
        const res = await browser.patch(`/api/agents/${mainId}/permission-grants`)
          .send({ permissionKey: "approvals:decide", enabled });
        expect(res.status, res.text).toBe(200);
      },
      grants: async () => (await ctx.db.select().from(principalPermissionGrants).where(and(
        eq(principalPermissionGrants.companyId, companyId),
        eq(principalPermissionGrants.principalType, "agent"),
        eq(principalPermissionGrants.principalId, mainId),
      )).orderBy(principalPermissionGrants.permissionKey))
        .map(({ permissionKey, grantedByUserId, scope }) => ({ permissionKey, grantedByUserId, scope })),
      /** The agent decides an approval one of the person's workers asked for: the person is its recipient. */
      decide: async (runId?: string | null, bearer?: string, action: "approve" | "reject" = "approve") => {
        const approval = await approvalForPerson(ctx.db, companyId, ownerId);
        const res = await asAgent(`/api/approvals/${approval.id}/${action}`, runId, bearer)
          .send({ decisionNote: "Decided by my main agent" });
        return { httpStatus: res.status, ...await stored(companyId, approval.id) };
      },
      /** The person files a request through the real route; then the agent, or the person, decides it. */
      decideOwnRequest: async (action: "approve" | "reject", by: "agent" | "person") => {
        const created = await browser.post(`/api/companies/${companyId}/approvals`)
          .send({ type: "request_board_approval", payload: { title: "My own request" } });
        expect(created.status, created.text).toBe(201);
        const approvalId = created.body.id as string;
        const path = `/api/approvals/${approvalId}/${action}`;
        const res = by === "person"
          ? await browser.post(path).send({})
          : await asAgent(path).send({});
        return { httpStatus: res.status, ...await stored(companyId, approvalId) };
      },
    };
  }

  async function stored(companyId: string, approvalId: string) {
    const [row] = await ctx.db.select().from(approvals)
      .where(and(eq(approvals.companyId, companyId), eq(approvals.id, approvalId)));
    return { status: row!.status, decidedByUserId: row!.decidedByUserId };
  }

  async function withPlugin<T>(use: (services: ReturnType<typeof buildHostServices>) => Promise<T>) {
    const services = buildHostServices(ctx.db, randomUUID(), "grants-extension", createPluginEventBus());
    try {
      return await use(services);
    } finally {
      services.dispose();
    }
  }

  it("RED: the person's delegation survives a plugin's ordinary replacement, and only their revoke ends it", async () => {
    const f = await seed();
    const personal = { permissionKey: "approvals:decide", grantedByUserId: f.ownerId, scope: null };
    await f.delegate(true);
    expect(await f.grants()).toEqual([personal]);

    await withPlugin(async (services) => {
      const replace = (keys: string[]) => services.authorization.setGrants({
        companyId: f.companyId, principalType: "agent", principalId: f.mainId,
        grants: keys.map((permissionKey) => ({ permissionKey })),
      } as never);

      await replace(["tasks:assign"]);
      expect(await f.grants()).toEqual([personal, { permissionKey: "tasks:assign", grantedByUserId: null, scope: null }]);
      expect(await f.decide()).toEqual({ httpStatus: 200, status: "approved", decidedByUserId: f.ownerId });

      await replace([]);
      expect(await f.grants()).toEqual([personal]);
      expect(await f.decide()).toEqual({ httpStatus: 200, status: "approved", decidedByUserId: f.ownerId });

      await f.delegate(false);
      expect(await f.grants()).toEqual([]);
      expect(await f.decide()).toEqual({ httpStatus: 403, status: "pending", decidedByUserId: null });

      // A later replacement does not bring a revoked delegation back.
      await replace(["tasks:assign"]);
      expect(await f.decide()).toEqual({ httpStatus: 403, status: "pending", decidedByUserId: null });
    });
  });

  it("control: a plugin still replaces ordinary grants and can never set approvals:decide", async () => {
    const f = await seed();
    await withPlugin(async (services) => {
      const replace = (keys: string[]) => services.authorization.setGrants({
        companyId: f.companyId, principalType: "agent", principalId: f.mainId,
        grants: keys.map((permissionKey) => ({ permissionKey })),
      } as never);

      await replace(["agents:create", "tasks:assign"]);
      expect((await f.grants()).map((grant) => grant.permissionKey)).toEqual(["agents:create", "tasks:assign"]);
      await replace(["tasks:assign"]);
      expect((await f.grants()).map((grant) => grant.permissionKey)).toEqual(["tasks:assign"]);

      await expect(replace(["approvals:decide"])).rejects.toThrow(/approvals:decide/);
      expect((await f.grants()).map((grant) => grant.permissionKey)).toEqual(["tasks:assign"]);
      expect(await f.decide()).toEqual({ httpStatus: 403, status: "pending", decidedByUserId: null });
    });
  });

  it("RED: the agent never decides its person's own request, before or after a replacement, and the person still can", async () => {
    const f = await seed();
    await f.delegate(true);
    const refused = { httpStatus: 403, status: "pending", decidedByUserId: null };
    expect(await f.decideOwnRequest("approve", "agent")).toEqual(refused);
    expect(await f.decideOwnRequest("reject", "agent")).toEqual(refused);

    await withPlugin(async (services) => {
      await services.authorization.setGrants({
        companyId: f.companyId, principalType: "agent", principalId: f.mainId, grants: [{ permissionKey: "tasks:assign" }],
      } as never);
      expect(await f.decideOwnRequest("approve", "agent")).toEqual(refused);
      expect(await f.decideOwnRequest("reject", "agent")).toEqual(refused);
    });

    expect(await f.decideOwnRequest("approve", "person")).toEqual({ httpStatus: 200, status: "approved", decidedByUserId: f.ownerId });
  });

  it("RED: a grant check under another company never locks this company's agent row", async () => {
    const f = await seed();
    const other = await seed();
    await f.delegate(true);
    const free = () => ctx.db.transaction(async (probe) =>
      (await probe.select({ id: agents.id }).from(agents).where(eq(agents.id, f.mainId)).for("update", { skipLocked: true })).length === 1);

    await ctx.db.transaction(async (tx) => {
      expect(await agentPermissionGrantActor(tx as never, { companyId: other.companyId, agentId: f.mainId },
        "approvals:decide", { lockGrant: true })).toBeNull();
      expect(await free(), "the row stays free for another connection").toBe(true);
      // Control: the agent's own company does hold it.
      expect(await agentPermissionGrantActor(tx as never, { companyId: f.companyId, agentId: f.mainId },
        "approvals:decide", { lockGrant: true })).toMatchObject({ userId: f.ownerId });
      expect(await free(), "the row is held for the decision").toBe(false);
    });
  });

  it("RED: only a live run of that agent, under way for that person, uses the delegation", async () => {
    const f = await seed();
    const other = await seed();
    await f.delegate(true);
    await withPlugin((services) => services.authorization.setGrants({
      companyId: f.companyId, principalType: "agent", principalId: f.mainId, grants: [{ permissionKey: "tasks:assign" }],
    } as never));

    const anotherPerson = other.ownerId;
    await ctx.db.insert(companyMemberships).values({
      companyId: f.companyId, principalType: "user", principalId: anotherPerson, status: "active", membershipRole: "owner", updatedAt: new Date(),
    });
    const [worker] = await ctx.db.insert(agents).values({
      companyId: f.companyId, name: "Another agent", adapterType: "process", status: "idle", createdByUserId: f.ownerId,
    }).returning();
    const otherPersonsKey = `pcp_${randomUUID()}`;
    await ctx.db.insert(agentApiKeys).values({
      companyId: f.companyId, agentId: f.mainId, name: "Key for another person",
      keyHash: createHash("sha256").update(otherPersonsKey).digest("hex"), responsibleUserId: anotherPerson,
    });
    const run = (overrides: Partial<typeof heartbeatRuns.$inferInsert> = {}) =>
      liveRunFor(ctx.db, f.companyId, f.mainId, f.ownerId, overrides);
    const refusedOrigins: Array<[string, string | null, string?]> = [
      ["no run", null],
      ["an id that is no run", randomUUID()],
      ["not an id", "not-a-run"],
      ["a queued run", await run({ status: "queued", startedAt: null })],
      ["a finished run", await run({ status: "succeeded", finishedAt: new Date() })],
      ["a cancelled run", await run({ status: "cancelled", finishedAt: new Date() })],
      ["another agent's run", await liveRunFor(ctx.db, f.companyId, worker!.id, f.ownerId)],
      ["another company's run", other.liveRun],
      ["a run under way for another person", await run({ responsibleUserId: anotherPerson })],
      ["a run under way for nobody", await run({ responsibleUserId: null })],
      ["a key held for another person", f.liveRun, otherPersonsKey],
    ];
    for (const [origin, runId, bearer] of refusedOrigins) {
      for (const action of ["approve", "reject"] as const) {
        expect.soft(await f.decide(runId, bearer, action), `${origin}: ${action}`)
          .toEqual({ httpStatus: 403, status: "pending", decidedByUserId: null });
      }
    }
    // Control: the agent's ordinary run decides, both ways.
    expect(await f.decide()).toEqual({ httpStatus: 200, status: "approved", decidedByUserId: f.ownerId });
    expect(await f.decide(f.liveRun, undefined, "reject")).toEqual({ httpStatus: 200, status: "rejected", decidedByUserId: f.ownerId });
  });

  it("RED: a run that ends before the decision is written decides nothing", async () => {
    const f = await seed();
    await f.delegate(true);
    const approval = await approvalForPerson(ctx.db, f.companyId, f.ownerId);
    let locked!: () => void;
    let release!: () => void;
    const lockedPromise = new Promise<void>((resolve) => { locked = resolve; });
    const releasePromise = new Promise<void>((resolve) => { release = resolve; });
    const holder = ctx.db.transaction(async (tx) => {
      await tx.select({ id: approvals.id }).from(approvals).where(eq(approvals.id, approval.id)).for("update");
      locked();
      await releasePromise;
      await tx.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.liveRun));
    });
    try {
      await lockedPromise;
      const pending = f.asAgent(`/api/approvals/${approval.id}/approve`).send({}).then((res) => res);
      await vi.waitFor(async () => {
        const waiting = await ctx.db.execute(sql`
          select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`);
        expect(waiting.length, "the decision waits on the approval row").toBeGreaterThan(0);
      }, { timeout: 10_000, interval: 25 });
      release();
      await holder;
      const res = await pending;
      expect(res.status, res.text).toBe(403);
      expect(await stored(f.companyId, approval.id)).toEqual({ status: "pending", decidedByUserId: null });
    } finally {
      release();
      await holder.catch(() => {});
    }
  });
});
