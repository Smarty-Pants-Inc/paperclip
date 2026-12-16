/**
 * The organization's rules on the OpenID Connect sign-in, shown with Google's settings: it admits an existing user of one
 * Workspace domain and nothing else. Driven through the real Better Auth mount, the plugin's own ID-token verification
 * and the real schema on a migrated Postgres. The only things replaced are Google's own endpoints (discovery, keys, token
 * exchange), which answer with an ID token signed by a key the case holds.
 */

import { generateKeyPairSync, sign, type KeyObject } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { authAccounts, authSessions, authUsers, createDb } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createBetterAuthHandler, createBetterAuthInstance } from "../auth/better-auth.js";
import { googleOidcFromEnv } from "../auth/oidc-domain.js";
import type { Config } from "../config.js";

const ORIGIN = "http://127.0.0.1:41997";
const DOMAIN = "acme.test";
const ISSUER = "https://accounts.google.com";
const REFUSED = "/auth?sso=refused";
const KID = "test-key";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

const b64 = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");

function signedIdToken(privateKey: KeyObject, claims: Record<string, unknown>, kid = KID) {
  const now = Math.floor(Date.now() / 1000);
  const head = b64({ alg: "ES256", typ: "JWT", kid });
  const body = b64({ iss: ISSUER, aud: "client-id", iat: now, exp: now + 3600, name: "Someone", ...claims });
  const signature = sign("sha256", Buffer.from(`${head}.${body}`), { key: privateKey, dsaEncoding: "ieee-p1363" });
  return `${head}.${body}.${signature.toString("base64url")}`;
}

describeEmbeddedPostgres("OpenID Connect sign-in with an allowed domain against the real schema", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let closedApp!: express.Express; // password sign-up closed: the organization's setup
  let openApp!: express.Express; // password sign-up open
  let offApp!: express.Express; // no provider configured
  const signingKey = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const otherKey = generateKeyPairSync("ec", { namedCurve: "P-256" });
  let nextClaims: Record<string, unknown> = {};
  let signWith: KeyObject = signingKey.privateKey;
  const saved = new Map<string, string | undefined>();
  const setEnv = (key: string, value: string | undefined) => {
    if (!saved.has(key)) saved.set(key, process.env[key]);
    if (value === undefined) delete process.env[key];
    else process.env[key] = value;
  };

  const baseConfig = (extra: Record<string, unknown>) => ({
    deploymentMode: "authenticated",
    deploymentExposure: "private",
    authBaseUrlMode: "explicit",
    authPublicBaseUrl: ORIGIN,
    allowedHostnames: ["127.0.0.1"],
    port: 41997,
    ...extra,
  }) as unknown as Config;

  const mount = (config: Config) => {
    const app = express();
    app.all("/api/auth/{*authPath}", createBetterAuthHandler(createBetterAuthInstance(db, config, [ORIGIN])));
    return app;
  };

  beforeAll(async () => {
    setEnv("BETTER_AUTH_SECRET", "better-auth-secret-for-oidc-domain-tests");
    setEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    setEnv("PAPERCLIP_AUTH_OIDC_CLIENT_SECRET", undefined);
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_ID", "client-id");
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET", "client-secret");
    setEnv("PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN", DOMAIN);
    database = await startEmbeddedPostgresTestDatabase("paperclip-oidc-domain-");
    db = createDb(database.connectionString);

    const realFetch = globalThis.fetch;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (url === `${ISSUER}/.well-known/openid-configuration`) {
        return Response.json({
          issuer: ISSUER,
          authorization_endpoint: `${ISSUER}/o/oauth2/v2/auth`,
          token_endpoint: "https://oauth2.googleapis.com/token",
          jwks_uri: "https://www.googleapis.com/oauth2/v3/certs",
          id_token_signing_alg_values_supported: ["ES256"],
        });
      }
      if (url === "https://www.googleapis.com/oauth2/v3/certs") {
        return Response.json({ keys: [{ ...signingKey.publicKey.export({ format: "jwk" }), kid: KID, alg: "ES256", use: "sig" }] });
      }
      if (url === "https://oauth2.googleapis.com/token") {
        return Response.json({
          access_token: "access-token", token_type: "Bearer", expires_in: 3600,
          id_token: signedIdToken(signWith, nextClaims),
        });
      }
      return realFetch(input, init);
    }));

    const google = googleOidcFromEnv(process.env);
    expect(google).toMatchObject({ providerId: "google", allowedDomain: DOMAIN });
    closedApp = mount(baseConfig({ authDisableSignUp: true, authOidc: google }));
    openApp = mount(baseConfig({ authDisableSignUp: false, authOidc: google }));
    offApp = mount(baseConfig({ authDisableSignUp: true, authOidc: undefined }));
  }, 60_000);

  afterEach(() => {
    nextClaims = {};
    signWith = signingKey.privateKey;
  });

  afterAll(async () => {
    vi.unstubAllGlobals();
    await database?.cleanup();
    for (const [key, value] of saved) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  });

  async function user(email: string, emailVerified: boolean) {
    const now = new Date();
    await db.insert(authUsers).values({ id: `u-${email}`, name: "Existing", email, emailVerified, createdAt: now, updatedAt: now });
  }

  /** The person goes through Google; Google signs `claims` about them. */
  async function viaGoogle(app: express.Express, claims: Record<string, unknown>) {
    const start = await request(app).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/", errorCallbackURL: REFUSED });
    expect(start.status).toBe(200);
    const url = new URL(start.body.url as string);
    expect(url.hostname).toBe("accounts.google.com");
    expect(url.searchParams.get("hd")).toBe(DOMAIN);
    nextClaims = { nonce: url.searchParams.get("nonce"), ...claims };
    const cookies = ([] as string[]).concat(start.headers["set-cookie"] ?? []).map((cookie) => cookie.split(";")[0]!);
    const callback = await request(app).get(`/api/auth/callback/google?code=abc&state=${url.searchParams.get("state")}`)
      .set("origin", ORIGIN).set("cookie", cookies.join("; "));
    const set = ([] as string[]).concat(callback.headers["set-cookie"] ?? []);
    return {
      location: String(callback.headers.location ?? ""),
      signedIn: set.some((cookie) => cookie.includes("session_token=") && !/Max-Age=0/i.test(cookie)),
    };
  }

  const userCount = async () => (await db.select().from(authUsers)).length;
  const googleAccounts = async () => (await db.select().from(authAccounts)).filter((account) => account.providerId === "google");
  const valid = (email: string, sub: string, extra: Record<string, unknown> = {}) =>
    ({ sub, email, email_verified: true, hd: DOMAIN, ...extra });

  it("signs in the existing user (a password user, email never verified) whose verified Google email is theirs, and again", async () => {
    await user(`alice@${DOMAIN}`, false);
    const before = await userCount();
    const first = await viaGoogle(closedApp, valid(`alice@${DOMAIN}`, "g-alice"));
    expect(first.location).not.toContain("sso=refused");
    expect(first.signedIn).toBe(true);
    expect(await userCount()).toBe(before);
    expect(await googleAccounts()).toHaveLength(1);
    expect((await db.select().from(authSessions)).length).toBeGreaterThan(0);
    const again = await viaGoogle(closedApp, valid(`alice@${DOMAIN}`, "g-alice"));
    expect(again.signedIn).toBe(true);
    expect(await googleAccounts()).toHaveLength(1);
  });

  it("refuses an unknown email in the allowed domain and creates no user", async () => {
    const before = await userCount();
    const result = await viaGoogle(closedApp, valid(`newcomer@${DOMAIN}`, "g-new"));
    expect(result.signedIn).toBe(false);
    expect(result.location).toContain("sso=refused");
    expect(await userCount()).toBe(before);
    expect((await db.select().from(authUsers)).some((row) => row.email === `newcomer@${DOMAIN}`)).toBe(false);
  });

  it("refuses another Workspace domain, even for an existing user with that email", async () => {
    await user("mallory@other.test", false);
    const accounts = (await googleAccounts()).length;
    const result = await viaGoogle(closedApp, valid("mallory@other.test", "g-mallory", { hd: "other.test" }));
    expect(result.signedIn).toBe(false);
    expect(result.location).toContain("sso=refused");
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("refuses a token whose hd is the allowed domain but whose email is in another domain", async () => {
    await user("eve@gmail.test", false);
    const accounts = (await googleAccounts()).length;
    const result = await viaGoogle(closedApp, valid("eve@gmail.test", "g-eve"));
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("refuses a personal Google account with no hd claim, even with an email in the allowed domain", async () => {
    await user(`carol@${DOMAIN}`, false);
    const accounts = (await googleAccounts()).length;
    const result = await viaGoogle(closedApp, { sub: "g-carol", email: `carol@${DOMAIN}`, email_verified: true });
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("refuses an email Google does not report as verified, for an existing user in the allowed domain", async () => {
    await user(`dave@${DOMAIN}`, false);
    const accounts = (await googleAccounts()).length;
    const result = await viaGoogle(closedApp, valid(`dave@${DOMAIN}`, "g-dave", { email_verified: false }));
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("refuses an ID token that Google's keys did not sign", async () => {
    await user(`frank@${DOMAIN}`, false);
    const accounts = (await googleAccounts()).length;
    signWith = otherKey.privateKey;
    const result = await viaGoogle(closedApp, valid(`frank@${DOMAIN}`, "g-frank"));
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("with password sign-up open, does not link a user whose own email was never verified", async () => {
    await user(`grace@${DOMAIN}`, false);
    const accounts = (await googleAccounts()).length;
    const result = await viaGoogle(openApp, valid(`grace@${DOMAIN}`, "g-grace"));
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("with password sign-up open, still signs in a user whose own email is verified", async () => {
    await user(`heidi@${DOMAIN}`, true);
    const result = await viaGoogle(openApp, valid(`heidi@${DOMAIN}`, "g-heidi"));
    expect(result.signedIn).toBe(true);
  });

  it("is off with no provider configured: no Google sign-in is offered", async () => {
    const start = await request(offApp).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/", errorCallbackURL: REFUSED });
    expect(start.status).toBeGreaterThanOrEqual(400);
    expect(start.body?.url).toBeUndefined();
  });
});
