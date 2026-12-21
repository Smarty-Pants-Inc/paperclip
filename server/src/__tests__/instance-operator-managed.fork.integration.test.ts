// test-budget:allow-standalone-db: fork-only real-Postgres case for the instance operator-managed marker; the general-settings route has no fork-owned integration suite.
import { randomUUID } from "node:crypto";
import { hashPassword } from "better-auth/crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  authAccounts,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  instanceSettings,
  instanceUserRoles,
} from "@paperclipai/db";
import { DEFAULT_BACKUP_RETENTION } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { instanceSettingsRoutes } from "../routes/instance-settings.js";
import { boardAuthService } from "../services/board-auth.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { invalidateInstanceSettingsCache } from "../services/instance-settings-cache.js";
import * as instanceSettingsModule from "../services/instance-settings.js";

const ORIGIN = "http://127.0.0.1:41997";
const BOARD_PASSWORD = "correct-horse-battery-staple";

function testConfig(): Config {
  return {
    deploymentMode: "authenticated",
    deploymentExposure: "private",
    authBaseUrlMode: "explicit",
    authPublicBaseUrl: ORIGIN,
    authDisableSignUp: true,
    allowedHostnames: ["127.0.0.1"],
    port: 41997,
  } as unknown as Config;
}

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

suite("instance operator-managed marker", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let companyId = "";
  let adminId = "";
  let memberId = "";
  let restrictedKeyToken = "";
  let auth!: ReturnType<typeof createBetterAuthInstance>;
  let adminCookie = "";
  let memberCookie = "";
  const originalAuthEnv = {
    secret: process.env.BETTER_AUTH_SECRET,
    rateLimit: process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED,
  };

  beforeAll(async () => {
    process.env.BETTER_AUTH_SECRET = "instance-operator-managed-test-secret";
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-operator-managed-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID();
    adminId = `admin-${randomUUID()}`;
    memberId = `member-${randomUUID()}`;
    const now = new Date();
    const passwordHash = await hashPassword(BOARD_PASSWORD);
    await db.insert(authUsers).values([
      { id: adminId, name: "Instance Admin", email: `${adminId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: memberId, name: "Board Member", email: `${memberId}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(authAccounts).values([
      { id: randomUUID(), issuer: "local:credential", accountId: adminId, providerId: "credential", userId: adminId, password: passwordHash, createdAt: now, updatedAt: now },
      { id: randomUUID(), issuer: "local:credential", accountId: memberId, providerId: "credential", userId: memberId, password: passwordHash, createdAt: now, updatedAt: now },
    ]);
    await db.insert(instanceUserRoles).values({ userId: adminId, role: "instance_admin" });
    await db.insert(companies).values({
      id: companyId,
      name: "Operator marker company",
      issuePrefix: `O${companyId.replaceAll("-", "").slice(0, 7)}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: adminId, status: "active", membershipRole: "admin" },
      { companyId, principalType: "user", principalId: memberId, status: "active", membershipRole: "member" },
    ]);
    restrictedKeyToken = (await boardAuthService(db).createNamedBoardApiKey({
      userId: adminId,
      name: "Company restricted key",
      companyId,
    })).token;
    auth = createBetterAuthInstance(db, testConfig(), [ORIGIN]);
    adminCookie = await signIn(adminId);
    memberCookie = await signIn(memberId);
  }, 120_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (originalAuthEnv.secret === undefined) delete process.env.BETTER_AUTH_SECRET;
    else process.env.BETTER_AUTH_SECRET = originalAuthEnv.secret;
    if (originalAuthEnv.rateLimit === undefined) delete process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;
    else process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = originalAuthEnv.rateLimit;
  });

  beforeEach(async () => {
    await db.delete(instanceSettings);
    invalidateInstanceSettingsCache();
  });

  function app() {
    const server = express();
    server.all("/api/auth/{*authPath}", createBetterAuthHandler(auth));
    server.use(express.json());
    server.use(actorMiddleware(db, {
      deploymentMode: "authenticated",
      resolveSession: (req) => resolveBetterAuthSession(auth, req),
    }));
    server.use("/api", instanceSettingsRoutes(db));
    server.use(errorHandler);
    return server;
  }

  async function signIn(userId: string) {
    const response = await request(app())
      .post("/api/auth/sign-in/email")
      .set("origin", ORIGIN)
      .send({ email: `${userId}@example.test`, password: BOARD_PASSWORD });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const raw = response.headers["set-cookie"];
    const cookies = (Array.isArray(raw) ? raw : raw ? [raw] : [])
      .filter((cookie) => cookie.includes("session_token"))
      .map((cookie) => cookie.split(";")[0]);
    expect(cookies.length).toBeGreaterThan(0);
    return cookies.join("; ");
  }

  const generalPath = "/api/instance/settings/general";
  const asMember = (req: request.Test) => req.set("cookie", memberCookie);
  const asAdmin = (req: request.Test) => req.set("cookie", adminCookie);
  const asRestrictedKey = (req: request.Test) => req.set("authorization", `Bearer ${restrictedKeyToken}`);

  function exportedOperatorManagedRead(): ((database: typeof db) => Promise<boolean>) | undefined {
    const candidate = (instanceSettingsModule as unknown as Record<string, unknown>).isOperatorManagedInstance;
    return typeof candidate === "function" ? candidate as (database: typeof db) => Promise<boolean> : undefined;
  }

  it("control: existing general settings keep their defaults and round-trip", async () => {
    const server = app();
    const oldHeaderOnly = await request(server)
      .patch(generalPath)
      .set("x-test-user-id", adminId)
      .send({ censorUsernameInLogs: true });
    expect(oldHeaderOnly.status, "the retired test header does not sign in a board user").toBe(403);
    const defaults = await asMember(request(server).get(generalPath));
    expect(defaults.status, JSON.stringify(defaults.body)).toBe(200);
    expect(defaults.body).toMatchObject({
      censorUsernameInLogs: false,
      feedbackDataSharingPreference: "prompt",
      backupRetention: DEFAULT_BACKUP_RETENTION,
    });

    const patch = await asAdmin(request(server).patch(generalPath)).send({
      censorUsernameInLogs: true,
      feedbackDataSharingPreference: "allowed",
      backupRetention: { dailyDays: 14, weeklyWeeks: 2, monthlyMonths: 3 },
    });
    expect(patch.status, JSON.stringify(patch.body)).toBe(200);
    expect(patch.body).toMatchObject({
      censorUsernameInLogs: true,
      feedbackDataSharingPreference: "allowed",
      backupRetention: { dailyDays: 14, weeklyWeeks: 2, monthlyMonths: 3 },
    });

    const readBack = await asMember(request(server).get(generalPath));
    expect(readBack.status, JSON.stringify(readBack.body)).toBe(200);
    expect(readBack.body).toMatchObject({
      censorUsernameInLogs: true,
      feedbackDataSharingPreference: "allowed",
      backupRetention: { dailyDays: 14, weeklyWeeks: 2, monthlyMonths: 3 },
    });
  });

  it("control: a settings row with no operatorManaged key does not read as marked", async () => {
    await db.insert(instanceSettings).values({
      singletonKey: "default",
      general: { censorUsernameInLogs: true },
      experimental: {},
    });
    invalidateInstanceSettingsCache();

    const response = await asMember(request(app()).get(generalPath));
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(response.body.censorUsernameInLogs).toBe(true);
    // Before the marker exists, the key is absent; after it exists, it must be false.
    expect(response.body.operatorManaged ?? false).toBe(false);
  });

  it("an instance admin sets the marker, a GET reads it back, and the cached server read sees it in the same cycle", async () => {
    const server = app();
    const warm = await asMember(request(server).get(generalPath));
    expect(warm.status, JSON.stringify(warm.body)).toBe(200);
    expect(warm.body.operatorManaged ?? false).toBe(false);

    const readOperatorManaged = exportedOperatorManagedRead();
    expect(typeof readOperatorManaged, "the server exports isOperatorManagedInstance").toBe("function");
    expect(await readOperatorManaged!(db), "a fresh settings row is not operator-managed").toBe(false);

    const patched = await asAdmin(request(server).patch(generalPath)).send({ operatorManaged: true });
    expect(patched.status, JSON.stringify(patched.body)).toBe(200);
    expect(patched.body.operatorManaged).toBe(true);

    const readBack = await asMember(request(server).get(generalPath));
    expect(readBack.status, JSON.stringify(readBack.body)).toBe(200);
    expect(readBack.body.operatorManaged).toBe(true);

    // The write invalidates the read-through cache, so the server read and the
    // other general settings read both return the new value at once, without
    // waiting for the cache TTL.
    const [general, marker] = await Promise.all([
      instanceSettingsService(db).getGeneral(),
      readOperatorManaged!(db),
    ]);
    expect(general.censorUsernameInLogs).toBe(false);
    expect(general.operatorManaged).toBe(true);
    expect(marker).toBe(true);
    expect(await readOperatorManaged!(db)).toBe(true);
  });

  it("a non-admin board user's PATCH of the marker is refused as for other general settings", async () => {
    const server = app();
    const otherSetting = await asMember(request(server).patch(generalPath)).send({ censorUsernameInLogs: true });
    const markerSetting = await asMember(request(server).patch(generalPath)).send({ operatorManaged: true });

    expect(otherSetting.status, JSON.stringify(otherSetting.body)).toBe(403);
    expect(markerSetting.status, JSON.stringify(markerSetting.body)).toBe(403);
    expect(markerSetting.body).toEqual(otherSetting.body);
    const readBack = await asMember(request(server).get(generalPath));
    expect(readBack.status, JSON.stringify(readBack.body)).toBe(200);
    expect(readBack.body.operatorManaged ?? false).toBe(false);
    expect(readBack.body.censorUsernameInLogs).toBe(false);
  });

  it("a board API key restricted to a company cannot set the marker", async () => {
    const server = app();
    const denied = await asRestrictedKey(request(server).patch(generalPath)).send({ operatorManaged: true });

    expect(denied.status, JSON.stringify(denied.body)).toBe(403);
    const readBack = await asMember(request(server).get(generalPath));
    expect(readBack.status, JSON.stringify(readBack.body)).toBe(200);
    expect(readBack.body.operatorManaged ?? false).toBe(false);

    // The key's owner is an instance admin, so only the company restriction stops it.
    const adminPatch = await asAdmin(request(server).patch(generalPath)).send({ operatorManaged: true });
    expect(adminPatch.status, JSON.stringify(adminPatch.body)).toBe(200);
    expect(adminPatch.body.operatorManaged).toBe(true);

    const deniedClear = await asRestrictedKey(request(server).patch(generalPath)).send({ operatorManaged: false });
    expect(deniedClear.status, JSON.stringify(deniedClear.body)).toBe(403);
    const stillMarked = await asMember(request(server).get(generalPath));
    expect(stillMarked.status, JSON.stringify(stillMarked.body)).toBe(200);
    expect(stillMarked.body.operatorManaged).toBe(true);
  });
});
