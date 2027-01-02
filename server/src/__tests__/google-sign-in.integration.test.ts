/**
 * The organization's rules on the OpenID Connect sign-in, shown with Google's settings: it admits an existing user of one
 * Workspace domain and nothing else. Driven through the real Better Auth mount, the plugin's own ID-token verification
 * and the real schema on a migrated Postgres. The only things replaced are Google's own endpoints (discovery, keys, token
 * exchange), which answer with an ID token signed by a key the case holds.
 */

import { generateKeyPairSync, randomUUID, sign, type KeyObject } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { authAccounts, authSessions, authUsers, createDb } from "@paperclipai/db";
import { loadConfig } from "../config.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createBetterAuthHandler, createBetterAuthInstance } from "../auth/better-auth.js";
import { googleOidcFromEnv } from "../auth/oidc-domain.js";
import type { Config } from "../config.js";

const ORIGIN = "http://127.0.0.1:41997";
const DOMAIN = "acme.test";
const ISSUER = "https://accounts.google.com";
const REFUSED = "/auth?sso=refused";
const KID = "test-key";

const b64 = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");

function signedIdToken(privateKey: KeyObject, claims: Record<string, unknown>, kid = KID) {
  const now = Math.floor(Date.now() / 1000);
  const head = b64({ alg: "ES256", typ: "JWT", kid });
  const body = b64({ iss: ISSUER, aud: "client-id", iat: now, exp: now + 3600, name: "Someone", ...claims });
  const signature = sign("sha256", Buffer.from(`${head}.${body}`), { key: privateKey, dsaEncoding: "ieee-p1363" });
  return `${head}.${body}.${signature.toString("base64url")}`;
}

describe("OpenID Connect sign-in with an allowed domain against the real schema", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db!: ReturnType<typeof createDb>;
  let closedApp!: express.Express; // password sign-up closed: the organization's setup
  let openApp!: express.Express; // password sign-up open
  let offApp!: express.Express; // no provider configured
  let multiOriginApp!: express.Express; // a second origin on the trusted list
  let directAuth!: ReturnType<typeof createBetterAuthInstance>;
  let kiteApp!: express.Express; // another allowed domain, one with a letter that has a non-ASCII look-alike
  let offline = false;
  const password = "test-only-passphrase";
  let tokenRequests: string[] = [];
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

  const mount = (config: Config, trustedOrigins: string[] = [ORIGIN]) => {
    const app = express();
    app.all("/api/auth/{*authPath}", createBetterAuthHandler(createBetterAuthInstance(db, config, trustedOrigins)));
    return app;
  };

  beforeAll(async () => {
    setEnv("BETTER_AUTH_SECRET", "better-auth-secret-for-oidc-domain-tests");
    setEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    // A stray OIDC secret next to the Google settings: the Google secret must still be the one sent to Google.
    setEnv("PAPERCLIP_AUTH_OIDC_CLIENT_SECRET", "stray-oidc-secret");
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_ID", "client-id");
    setEnv("PAPERCLIP_AUTH_GOOGLE_CLIENT_SECRET", "client-secret");
    setEnv("PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN", DOMAIN);
    database = await startEmbeddedPostgresTestDatabase("paperclip-oidc-domain-");
    db = createDb(database.connectionString);

    const realFetch = globalThis.fetch;
    vi.stubGlobal("fetch", vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
      const url = typeof input === "string" ? input : input instanceof URL ? input.href : input.url;
      if (offline && /google/.test(url)) throw new Error("offline");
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
        tokenRequests.push(String(init?.body ?? ""));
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
    multiOriginApp = mount(baseConfig({ authDisableSignUp: true, authOidc: google }), [ORIGIN, "https://second.test"]);
    directAuth = createBetterAuthInstance(db, baseConfig({ authDisableSignUp: true, authOidc: google }), [ORIGIN]);
    kiteApp = mount(baseConfig({ authDisableSignUp: true, authOidc: { ...google!, allowedDomain: "kite.test" } }));
  }, 60_000);

  afterEach(() => {
    offline = false;
    tokenRequests = [];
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
    expect(url.searchParams.get("hd")).toBe(app === kiteApp ? "kite.test" : DOMAIN);
    expect(url.searchParams.get("code_challenge_method")).toBe("S256");
    expect(url.searchParams.get("nonce")).toBeTruthy();
    nextClaims = { nonce: url.searchParams.get("nonce"), ...claims };
    const cookies = ([] as string[]).concat(start.headers["set-cookie"] ?? []).map((cookie) => cookie.split(";")[0]!);
    const callback = await request(app).get(`/api/auth/callback/google?code=abc&state=${url.searchParams.get("state")}`)
      .set("origin", ORIGIN).set("cookie", cookies.join("; "));
    const set = ([] as string[]).concat(callback.headers["set-cookie"] ?? []);
    return {
      cookie: set.map((cookie) => cookie.split(";")[0]!).join("; "),
      location: String(callback.headers.location ?? ""),
      signedIn: set.some((cookie) => cookie.includes("session_token=") && !/Max-Age=0/i.test(cookie)),
    };
  }

  async function passwordUser(email: string) {
    const created = await request(openApp).post("/api/auth/sign-up/email").set("origin", ORIGIN)
      .send({ name: "Existing", email, password });
    expect(created.status).toBe(200);
    return created.body.user.id as string;
  }

  function confirm(app: express.Express, cookie: string, email: string, value: string) {
    return request(app).post("/api/auth/sign-in/email").set("origin", ORIGIN)
      .set("cookie", cookie).set("x-paperclip-link-oidc", "true").send({ email, password: value });
  }

  const userCount = async () => (await db.select().from(authUsers)).length;
  const googleAccounts = async () => (await db.select().from(authAccounts)).filter((account) => account.providerId === "google");
  const valid = (email: string, sub: string, extra: Record<string, unknown> = {}) =>
    ({ sub, email, email_verified: true, hd: DOMAIN, ...extra });

  it("requires the password once, then signs in the same user with Google alone", async () => {
    const email = `alice@${DOMAIN}`;
    const id = await passwordUser(email);
    const before = await userCount();
    const first = await viaGoogle(closedApp, valid(email, "g-alice"));
    expect(first.signedIn).toBe(false);
    expect(first.location).toContain("sso=connect");
    expect(await googleAccounts()).toHaveLength(0);
    expect((await confirm(closedApp, first.cookie, email, "wrong")).status).toBe(401);
    expect(await googleAccounts()).toHaveLength(0);
    const confirmed = await confirm(closedApp, first.cookie, email, password);
    expect(confirmed.status).toBe(200);
    expect(confirmed.body.user.id).toBe(id);
    expect(await userCount()).toBe(before);
    expect(await googleAccounts()).toMatchObject([{ userId: id, accountId: "g-alice" }]);
    expect((await confirm(closedApp, first.cookie, email, password)).status).toBe(400);
    // Nothing of what Google sent is kept: not the ID token, not the access token, not a refresh token.
    expect((await googleAccounts())[0]).toMatchObject({ idToken: null, accessToken: null, refreshToken: null });
    // The client secret sent to Google is the Google one, not the stray OIDC one.
    expect(tokenRequests.join("\n")).toContain("client_secret=client-secret");
    expect(tokenRequests.join("\n")).not.toContain("stray-oidc-secret");
    const again = await viaGoogle(closedApp, valid(`alice@${DOMAIN}`, "g-alice"));
    expect(again.signedIn).toBe(true);
    const session = await request(closedApp).get("/api/auth/get-session").set("cookie", again.cookie);
    expect(session.body.user.id).toBe(id);
    expect((await viaGoogle(closedApp, valid(`different@${DOMAIN}`, "g-alice"))).signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(1);
    // The second sign-in refreshes the account: still nothing kept.
    expect((await googleAccounts())[0]).toMatchObject({ idToken: null, accessToken: null, refreshToken: null });
  });

  it("refuses an unknown email in the allowed domain and creates no user", async () => {
    const before = await userCount();
    const result = await viaGoogle(closedApp, valid(`newcomer@${DOMAIN}`, "g-new"));
    expect(result.signedIn).toBe(false);
    expect(result.location).toBe("/auth?sso=invite");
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

  it("rejects a different Workspace or nonce even with a matching verified email", async () => {
    const email = `binding@${DOMAIN}`;
    const id = await passwordUser(email);
    for (const claims of [{ hd: "other.test" }, { nonce: "different" }]) {
      const result = await viaGoogle(closedApp, valid(email, "g-binding", claims));
      expect(result.signedIn).toBe(false);
      expect(result.location).toBe(REFUSED);
      expect((await confirm(closedApp, result.cookie, email, password)).status).toBe(400);
    }
    expect((await googleAccounts()).some((a) => a.userId === id)).toBe(false);
  });

  it("refuses an ID token that Google's keys did not sign", async () => {
    await user(`frank@${DOMAIN}`, false);
    const accounts = (await googleAccounts()).length;
    signWith = otherKey.privateKey;
    const result = await viaGoogle(closedApp, valid(`frank@${DOMAIN}`, "g-frank"));
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("disables the provider entirely with open sign-up, even for locally verified users", async () => {
    await user(`heidi@${DOMAIN}`, true);
    const start = await request(openApp).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/" });
    expect(start.status).toBeGreaterThanOrEqual(400);
    expect(start.body.url).toBeUndefined();
    const signup = await request(closedApp).post("/api/auth/sign-up/email").set("origin", ORIGIN)
      .send({ email: `public@${DOMAIN}`, name: "Test", password });
    expect(signup.status).toBeGreaterThanOrEqual(400);
  });

  it("cannot link with a matching verified address, another user's password, a session, or ordinary sign-in", async () => {
    const email = `proof@${DOMAIN}`;
    const other = `other@${DOMAIN}`;
    const id = await passwordUser(email);
    await passwordUser(other);
    await db.update(authUsers).set({ emailVerified: true }).where(eq(authUsers.id, id));
    const first = await viaGoogle(closedApp, valid(email, "g-proof"));
    expect(first.signedIn).toBe(false);
    expect(first.location).toContain("sso=connect");
    expect((await confirm(closedApp, "", email, password)).status).toBe(400);
    expect((await confirm(closedApp, first.cookie, other, password)).status).toBe(400);
    const ordinary = await request(closedApp).post("/api/auth/sign-in/email").set("origin", ORIGIN)
      .set("cookie", first.cookie).send({ email, password });
    expect(ordinary.status).toBe(200);
    const link = await request(closedApp).post("/api/auth/link-social").set("origin", ORIGIN)
      .set("cookie", ordinary.headers["set-cookie"]).send({ provider: "google", callbackURL: "/" });
    expect(link.status).toBe(400);
    expect((await googleAccounts()).some((a) => a.userId === id)).toBe(false);
  });

  it("counts confirmation failures against the ordinary password sign-in limit", async () => {
    const email = `limit@${DOMAIN}`;
    const id = await passwordUser(email);
    setEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "true");
    const limited = mount(baseConfig({ authDisableSignUp: true, authOidc: googleOidcFromEnv() }));
    setEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    const first = await viaGoogle(limited, valid(email, "g-limit"));
    expect((await confirm(limited, first.cookie, email, "wrong")).status).toBe(401);
    for (let i = 0; i < 2; i++) {
      const ordinary = await request(limited).post("/api/auth/sign-in/email").set("origin", ORIGIN)
        .send({ email, password: "wrong" });
      expect(ordinary.status).toBe(401);
    }
    expect((await confirm(limited, first.cookie, email, password)).status).toBe(429);
    expect((await googleAccounts()).some((a) => a.userId === id)).toBe(false);
  });

  it("keeps password sign-in usable during a discovery outage and fails closed on exchange failure", async () => {
    const email = `offline@${DOMAIN}`;
    const id = await passwordUser(email);
    offline = true;
    const unavailable = mount(baseConfig({ authDisableSignUp: true, authOidc: googleOidcFromEnv() }));
    const start = await request(unavailable).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/" });
    expect(start.status).toBeGreaterThanOrEqual(400);
    expect(start.body.url).toBeUndefined();
    const ordinary = await request(unavailable).post("/api/auth/sign-in/email").set("origin", ORIGIN)
      .send({ email, password });
    expect(ordinary.status).toBe(200);
    const failed = await viaGoogle(closedApp, valid(email, "g-offline"));
    expect(failed.signedIn).toBe(false);
    expect(failed.location).toBe(REFUSED);
    expect((await googleAccounts()).some((a) => a.userId === id)).toBe(false);
  });

  // The provider's own sign-in endpoints take an ID token in the body and skip the code, PKCE, state and nonce: a captured token
  // would sign in for its whole hour. Both are refused before anything is read from the token.
  it("refuses a valid signed ID token posted directly, to sign in or to link, and mints no session", async () => {
    await user(`ivan@${DOMAIN}`, false);
    const sessions = (await db.select().from(authSessions)).length;
    const token = signedIdToken(signingKey.privateKey, valid(`ivan@${DOMAIN}`, "g-ivan"));
    const direct = await request(closedApp).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", idToken: { token } });
    expect(direct.status).toBe(400);
    expect(([] as string[]).concat(direct.headers["set-cookie"] ?? []).some((cookie) => cookie.includes("session_token="))).toBe(false);
    const link = await request(closedApp).post("/api/auth/link-social").set("origin", ORIGIN)
      .send({ provider: "google", idToken: { token } });
    expect(link.status).toBe(400);
    expect(await db.select().from(authSessions)).toHaveLength(sessions);
    expect((await googleAccounts()).some((account) => account.accountId === "g-ivan")).toBe(false);
  });

  it("checks the authorized party: another client's token, and several audiences without one, are refused", async () => {
    await passwordUser(`judy@${DOMAIN}`);
    const accounts = (await googleAccounts()).length;
    const foreign = await viaGoogle(closedApp, valid(`judy@${DOMAIN}`, "g-judy", { aud: ["client-id", "other-client"], azp: "other-client" }));
    expect(foreign.signedIn).toBe(false);
    const unnamed = await viaGoogle(closedApp, valid(`judy@${DOMAIN}`, "g-judy", { aud: ["client-id", "other-client"] }));
    expect(unnamed.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
    const named = await viaGoogle(closedApp, valid(`judy@${DOMAIN}`, "g-judy", { aud: ["client-id", "other-client"], azp: "client-id" }));
    expect(named.signedIn).toBe(false);
    expect(named.location).toContain("sso=connect");
  });

  // JavaScript lower-cases the Kelvin sign to a plain k, so an email at "<Kelvin>ite.test" would be read as the user bob@kite.test.
  it("does not read a non-ASCII look-alike of the allowed domain as the domain", async () => {
    await user("bob@kite.test", false);
    const accounts = (await googleAccounts()).length;
    const result = await viaGoogle(kiteApp, { sub: "g-bob", email: "bob@\u212Aite.test", email_verified: true, hd: "kite.test" });
    expect(result.signedIn).toBe(false);
    expect(await googleAccounts()).toHaveLength(accounts);
  });

  it("stops the start for a domain that is not one plain domain, instead of turning the sign-in off", () => {
    // The last one folds to ASCII when lower-cased (the Kelvin sign): it must be refused as written.
    for (const bad of ["@acme.test", "@", "*", "acme.test,other.test", "\u212Aite.test"]) {
      setEnv("PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN", bad);
      expect(() => loadConfig(null as never)).toThrow(/ALLOWED_DOMAIN/);
    }
    setEnv("PAPERCLIP_AUTH_GOOGLE_ALLOWED_DOMAIN", DOMAIN);
    setEnv("PAPERCLIP_AUTH_DISABLE_SIGN_UP", "true");
    expect(loadConfig(null).authOidc).toMatchObject({ providerId: "google", allowedDomain: DOMAIN });
  });

  // A refresh updates the account row with the new tokens and names no provider. Whatever the row held before, and whatever the
  // update carries, nothing of the provider is kept.
  it("keeps no token of an account whose stored tokens are refreshed by a partial update", async () => {
    await user(`mona@${DOMAIN}`, false);
    const id = `acct-${randomUUID()}`;
    await db.insert(authAccounts).values({
      id, userId: `u-mona@${DOMAIN}`, providerId: "google", accountId: "g-mona", accessToken: "old-access", refreshToken: "old-refresh",
      idToken: "old-id-token", createdAt: new Date(), updatedAt: new Date(),
    });
    const context = await directAuth.$context;
    await context.internalAdapter.updateAccount(id, { accessToken: "new-access" });
    const [row] = await db.select().from(authAccounts).where(eq(authAccounts.id, id));
    expect(row).toMatchObject({ accessToken: null, refreshToken: null, idToken: null });
  });

  // The library accepts every origin of the trusted list as a return address; the sign-in returns to the application only.
  it("returns only to the application's own address, though the trusted list holds another origin", async () => {
    const start = (app: express.Express, extra: Record<string, unknown>) =>
      request(app).post("/api/auth/sign-in/social").set("origin", ORIGIN).send({ provider: "google", ...extra });
    expect((await start(multiOriginApp, { callbackURL: "/" })).status).toBe(200);
    expect((await start(multiOriginApp, { callbackURL: `${ORIGIN}/board` })).status).toBe(200);
    for (const callbackURL of ["https://second.test/board", "//evil.test/x", "/\\evil.test", "https://evil.test/"]) {
      expect((await start(multiOriginApp, { callbackURL })).status).toBe(400);
    }
    expect((await start(multiOriginApp, { callbackURL: "/", errorCallbackURL: "https://second.test/auth" })).status).toBe(400);
    expect((await start(multiOriginApp, { callbackURL: "/", newUserCallbackURL: "https://second.test/welcome" })).status).toBe(400);
  });

  it("is off with no provider configured: no Google sign-in is offered", async () => {
    const start = await request(offApp).post("/api/auth/sign-in/social").set("origin", ORIGIN)
      .send({ provider: "google", callbackURL: "/", errorCallbackURL: REFUSED });
    expect(start.status).toBeGreaterThanOrEqual(400);
    expect(start.body?.url).toBeUndefined();
  });
});
