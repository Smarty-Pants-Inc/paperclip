import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { authorizationService, type AuthorizationActor } from "../services/authorization.js";
import { authorizationReadScope, withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries } from "./helpers/query-plan.js";

describe("the current owner binding of a read actor", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    database = await startEmbeddedPostgresTestDatabase("read-actor-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    const userId = randomUUID(), now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Read test", issuePrefix: `RA${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values({
      id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: now, updatedAt: now,
    });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", role: "engineer", adapterType: "process" });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member" },
      { companyId, principalType: "user", principalId: userId, membershipRole: "owner" },
    ]);
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running" });
    // No assignment or grant: only the primary binding opens this task.
    await db.insert(issues).values({ id: issueId, companyId, title: "Private", visibility: "private", privacyRootIssueId: issueId });
    const removeBinding = () => db.update(userCompanyPreferences).set({ primaryAgentId: null })
      .where(eq(userCompanyPreferences.companyId, companyId));

    const app = express();
    app.use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async () => null }));
    app.use(authorizationReadScope);
    app.all("/:mode", async (req, res) => {
      const mode = req.params.mode;
      const actor = mode === "unseeded" ? { ...req.actor } : req.actor;
      const decide = (reader: AuthorizationActor = actor) => authorizationService(db).decide({
        actor: reader, action: "issue:read", resource: { type: "issue", companyId, issueId },
      });
      const first = await decide();
      if (mode === "fresh" || req.method === "POST") await removeBinding();
      const second = mode === "fresh" ? await withFreshAuthorizationReads(() => decide())
        : mode === "narrow" ? await decide({ ...actor, ignoreOwnerPrimary: true })
        : await decide();
      res.json({ first: first.allowed, second: second.allowed, reason: second.reason });
    });
    const token = createLocalAgentJwt(agentId, companyId, "process", runId)!;
    const check = async (mode: string, method: "get" | "post" = "get") => {
      const { result, queries } = await captureClientQueries(db, () =>
        request(app)[method](`/${mode}`).set("authorization", `Bearer ${token}`).expect(200));
      return { ...result.body, reads: queries.filter(q => /from "agents" where\b/.test(q.query)).length };
    };
    return { check, removeBinding };
  }

  it("denies the next request when the owner removes the binding", async () => {
    const { check, removeBinding } = await fixture();
    expect(await check("read")).toMatchObject({ first: true, second: true, reads: 1 });
    await removeBinding();
    expect(await check("read")).toMatchObject({ first: false, second: false, reason: "deny_issue_private", reads: 1 });
  });

  it("shares one lookup after sign-in when the actor has no sign-in seed", async () => {
    const { check } = await fixture();
    expect(await check("unseeded")).toMatchObject({ first: true, second: true, reads: 2 });
  });

  it("does not extend the binding to an owner-excluded read", async () => {
    const { check } = await fixture();
    expect(await check("narrow")).toMatchObject({ first: true, second: false, reason: "deny_issue_private" });
  });

  it("checks again inside a fresh pass in the same GET", async () => {
    const { check } = await fixture();
    expect(await check("fresh")).toMatchObject({ first: true, second: false, reason: "deny_issue_private", reads: 2 });
  });

  it("reads the binding for each decision in a POST", async () => {
    const { check } = await fixture();
    expect(await check("read", "post")).toMatchObject({ first: true, second: false, reason: "deny_issue_private", reads: 3 });
  });
});
