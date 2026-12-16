/**
 * Google sign-in admits an existing user and nothing else. Driven through the real Better Auth mount against the real
 * schema and a migrated Postgres; the one thing replaced is Google's own token endpoint, which answers with the ID token
 * the case describes (the library decodes the token it receives over that connection, as it does with Google's).
 */

import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { authAccounts, authSessions, authUsers, createDb } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createBetterAuthHandler, createBetterAuthInstance } from "../auth/better-auth.js";
import type { Config } from "../config.js";

const ORIGIN = "http://127.0.0.1:41998";
const DOMAIN = "acme.test";
const PASSWORD = "correct-horse-battery-staple";
const REFUSED = "/auth?google=refused";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

function testConfig(): Config {
  return {
    deploymentMode: "authenticated",
    deploymentExposure: "private",
    authBaseUrlMode: "explicit",
    authPublicBaseUrl: ORIGIN,
    authDisableSignUp: false,
    allowedHostnames: ["127.0.0.1"],
    port: 41998,
  } as unknown as Config;
}

function b64(value: unknown) {
  return Buffer.from(JSON.stringify(value)).toString("base64url");
}

function idToken(claims: Record<string, unknown>) {
  const now = Math.floor(Date.now() / 1000);
  return `${b64({ alg: "RS256", typ: "JWT" })}.${b64({
    iss: "https://accounts.google.com", aud: "client-id", iat: now, exp: now + 3600, name: "Someone", ...claims,
  })}.signature`;
}

describeEmbeddedPostgres("Google sign-in against the real schema", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let app!: express.Express;
  let appWithoutGoogle!: express.Express;
  let googleAnswers: Record<string, unknown> = {};
  const realFetch = globalThis.fetch;
  const saved = new Map<string, string | undefined>();
  const setEnv = (key: string, value: string | undefined) => {
    if (!saved.has(key)) saved.set(key, process.env[key]);
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  };

  beforeAll(async () => {
    setEnv("BETTER_AUTH_SECRET", "better-auth-secret-for-google-sign-in-tests");
    setEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    database = await startEmbeddedPostgresTestDatabase("paperclip-google-sign-in-");
    db = createDb(database.connectionString);

    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_ID", undefined);
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET", undefined);
    setEnv("PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN", undefined);
    // Only two of the three settings: Google stays off.
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_ID", "client-id");
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET", "client-secret");
    appWithoutGoogle = express();
    appWithoutGoogle.all("/api/auth/{*authPath}", createBetterAuthHandler(createBetterAuthInstance(db, testConfig(), [ORIGIN])));

    setEnv("PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN", DOMAIN);
    app = express();
    app.all("/api/auth/{*authPath}", createBetterAuthHandler(createBetterAuthInstance(db, testConfig(), [ORIGIN])));

    globalThis.fetch = (async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (url.startsWith("https://oauth2.googleapis.com/token")) {
        return new Response(JSON.stringify(googleAnswers), { status: 200, headers: { "content-type": "application/json" } });
      }
      return realFetch(input, init);
    }) as typeof fetch;
  }, 60_000);

  afterEach(() => {
    googleAnswers = {};
  });

  afterAll(async () => {
    globalThis.fetch = realFetch;
    await database?.cleanup();
    for (const [key, value] of saved) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
    vi.restoreAllMocks();
  });

  async function existingUser(email: string) {
    const signUp = await request(app).post("/api/auth/sign-up/email").set("origin", ORIGIN)
      .send({ email, password: PASSWORD, name: "Existing" });
    expect(signUp.status).toBe(200);
  }

  /** The person goes through Google; Google says `claims` about them. Returns where they end up and what cookies they got. */
  async function viaGoogle(claims: Record<string, unknown>) {
    googleAnswers = { access_token: "at", token_type: "Bearer", expires_in: 3600, scope: "openid email profile", id_token: idToken(claims) };
    const start = await request(app).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/", errorCallbackURL: REFUSED });
    expect(start.status).toBe(200);
    const url = new URL(start.body.url as string);
    expect(url.hostname).toBe("accounts.google.com");
    expect(url.searchParams.get("hd")).toBe(DOMAIN);
    const cookies = ([] as string[]).concat(start.headers["set-cookie"] ?? []).map((cookie) => cookie.split(";")[0]!);
    const callback = await request(app).get(`/api/auth/callback/google?code=abc&state=${url.searchParams.get("state")}`)
      .set("origin", ORIGIN).set("cookie", cookies.join("; "));
    const set = ([] as string[]).concat(callback.headers["set-cookie"] ?? []);
    return { status: callback.status, location: String(callback.headers.location ?? ""), signedIn: set.some((cookie) => cookie.includes("session_token=") && !/session_token=;/.test(cookie)) };
  }

  const userCount = async () => (await db.select().from(authUsers)).length;
  const googleAccounts = async () => (await db.select().from(authAccounts)).filter((account) => account.providerId === "google");

  it("signs in the existing user whose verified Google email is theirs, in the allowed domain", async () => {
    await existingUser(`alice@${DOMAIN}`);
    const before = await userCount();
    const result = await viaGoogle({ sub: "g-alice", email: `alice@${DOMAIN}`, email_verified: true, hd: DOMAIN });
    expect(result.location).not.toContain(REFUSED);
    expect(result.signedIn).toBe(true);
    expect(await userCount()).toBe(before);
    expect(await googleAccounts()).toHaveLength(1);
    expect((await db.select().from(authSessions)).length).toBeGreaterThan(0);
    // And once linked, the same person comes back in the same way.
    const again = await viaGoogle({ sub: "g-alice", email: `alice@${DOMAIN}`, email_verified: true, hd: DOMAIN });
    expect(again.signedIn).toBe(true);
    expect(await googleAccounts()).toHaveLength(1);
  });

  it("refuses an unknown email in the allowed domain and creates no user", async () => {
    const before = await userCount();
    const result = await viaGoogle({ sub: "g-new", email: `newcomer@${DOMAIN}`, email_verified: true, hd: DOMAIN });
    expect(result.location).toContain(REFUSED);
    expect(result.signedIn).toBe(false);
    expect(await userCount()).toBe(before);
    expect((await db.select().from(authUsers)).some((user) => user.email === `newcomer@${DOMAIN}`)).toBe(false);
  });

  it("refuses another Workspace domain, even for an existing user with that email", async () => {
    await existingUser("mallory@other.test");
    const before = await userCount();
    const accountsBefore = (await googleAccounts()).length;
    const result = await viaGoogle({ sub: "g-mallory", email: "mallory@other.test", email_verified: true, hd: "other.test" });
    expect(result.location).toContain(REFUSED);
    expect(result.signedIn).toBe(false);
    expect(await userCount()).toBe(before);
    expect(await googleAccounts()).toHaveLength(accountsBefore);
  });

  it("refuses a token whose hd is the allowed domain but whose email is in another domain", async () => {
    await existingUser("eve@gmail.test");
    const accountsBefore = (await googleAccounts()).length;
    const result = await viaGoogle({ sub: "g-eve", email: "eve@gmail.test", email_verified: true, hd: DOMAIN });
    expect(result.location).toContain(REFUSED);
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accountsBefore);
  });

  it("refuses a personal Google account with no hd claim, even with an email in the allowed domain", async () => {
    await existingUser(`carol@${DOMAIN}`);
    const accountsBefore = (await googleAccounts()).length;
    const result = await viaGoogle({ sub: "g-carol", email: `carol@${DOMAIN}`, email_verified: true });
    expect(result.location).toContain(REFUSED);
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accountsBefore);
  });

  it("refuses an email Google does not report as verified, for an existing user in the allowed domain", async () => {
    await existingUser(`dave@${DOMAIN}`);
    const accountsBefore = (await googleAccounts()).length;
    const result = await viaGoogle({ sub: "g-dave", email: `dave@${DOMAIN}`, email_verified: false, hd: DOMAIN });
    expect(result.location).toContain(REFUSED);
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accountsBefore);
  });

  it("is off with only two of the three settings: no Google provider is offered", async () => {
    const start = await request(appWithoutGoogle).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/", errorCallbackURL: REFUSED });
    expect(start.status).toBeGreaterThanOrEqual(400);
    expect(start.body?.url).toBeUndefined();
  });
});
