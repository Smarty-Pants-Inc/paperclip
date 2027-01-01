// test-budget:allow-standalone-db: two independent servers, real password sessions and HTTP exchange
import { createDecipheriv, createHash, createPrivateKey, generateKeyPairSync, randomBytes, randomUUID, sign } from "node:crypto";
import { createServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Writable } from "node:stream";
import pino from "pino";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { callersFor } from "./helpers/person-link-callers.js";
import { agentLinksOf, loseAnswers, makeRequest, offline } from "./helpers/person-link-requests.js";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { agentApiKeys, agentWakeupRequests, agents, authSessions, authUsers, boardApiKeys, heartbeatRuns, companyWorkloadIdentityKeys, issueComments, issues, primaryAgentLinkAuditEvents, primaryAgentLinkMessages, companies, companyMemberships, createDb, instanceSettings, instanceUserRoles, personLinkAudit, personLinks, personLinkPins, personLinkSigningKeys, primaryAgentAccountLinks, primaryAgentLinks, primaryAgentLinkSigningKeys, startEmbeddedPostgresTestDatabase, userCompanyPreferences } from "@paperclipai/db";
import { createApp } from "../app.js";
import { buildWorkspaceHandoffExchangeUrl, issueWorkspaceHandoffTicket } from "../auth/workspace-login-handoff.js";
import { createBetterAuthInstance, createBetterAuthHandler, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { resolvePaperclipInstanceId } from "../home-paths.js";
import { createHttpLogger } from "../middleware/logger.js";
import { HTTP_LOG_REDACT_PATHS } from "../middleware/http-log-redaction.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

async function start(host = "127.0.0.1") {
  const root = await mkdtemp(join(tmpdir(), "person-link-"));
  const database = await startEmbeddedPostgresTestDatabase("person-link-");
  let db = createDb(database.connectionString);
  await db.insert(instanceSettings).values({ primaryAgentLinksEnabled: true })
    .onConflictDoUpdate({ target: instanceSettings.singletonKey, set: { primaryAgentLinksEnabled: true } });
  const http = createServer();
  await new Promise<void>(resolve => http.listen(0, host, resolve));
  const address = http.address();
  if (!address || typeof address === "string") throw Error("Missing test address");
  const origin = "http://" + host + ":" + address.port;
  const port = address.port;
  // The server's own request logger, writing to memory instead of the console.
  const log: string[] = [];
  const logged = createHttpLogger(pino({ redact:[...HTTP_LOG_REDACT_PATHS] }, new Writable({
    write(line, _encoding, done) { log.push(String(line)); done(); } })));
  async function assemble() {
  const auth = createBetterAuthInstance(db, {
    deploymentMode: "authenticated", deploymentExposure: "private", authBaseUrlMode: "explicit",
    authPublicBaseUrl: origin, authDisableSignUp: false,
  } as Config, [origin]);
  const app = await createApp(db, {
    uiMode: process.env.PERSON_LINK_BROWSER ? "static" : "none", serverPort: port, bindHost: host, allowedHostnames: [host],
    deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
    decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) }, managedPluginAutoInstall: [], authPublicBaseUrl: origin, localPluginDir: join(root, "plugins"),
    storageService: createStorageService(createLocalDiskStorageProvider(join(root, "storage"))),
    betterAuthHandler: createBetterAuthHandler(auth), resolveSession: req => resolveBetterAuthSession(auth, req),
  });
  await app.locals.bundledPluginsStartup;
  const serve = (req: import("node:http").IncomingMessage, res: import("node:http").ServerResponse) => { logged(req,res); app(req,res); };
  http.on("request", serve);
  return { app, serve };
  }
  let { app, serve } = await assemble();
  let incoming = 0;
  http.on("request", () => { incoming++; });
  return { origin, get db() { return db; }, http, log, requests: () => incoming, async restart() {
    await new Promise<void>(resolve => http.close(() => resolve()));
    http.off("request", serve);
    await app.locals.paperclipShutdown?.();
    await db.$client.end({ timeout: 5 });
    db = createDb(database.connectionString);
    ({ app, serve } = await assemble());
    await new Promise<void>(resolve => http.listen(port, host, resolve));
  }, async close() {
    await new Promise<void>(resolve => http.close(() => resolve()));
    await app.locals.paperclipShutdown?.();
    await db.$client.end({ timeout: 5 });
    await database.cleanup();
    await rm(root, { recursive: true, force: true });
  } };
}
type Site = Awaited<ReturnType<typeof start>>;
let first: Site, second: Site;
const saved = { ...process.env };
beforeAll(async () => {
  // Disposable databases: many different people sign up on the same loopback listener.
  process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
  process.env.BETTER_AUTH_SECRET = randomBytes(32).toString("hex");
  process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
  process.env.PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK = "true";
  for (const key of ["PAPERCLIP_PUBLIC_URL", "PAPERCLIP_AUTH_PUBLIC_BASE_URL", "PAPERCLIP_API_URL"]) delete process.env[key];
  first = await start();
  second = await start("127.0.0.2");
  if (process.env.PERSON_LINK_BROWSER) {
    const { provePersonLinks } = await import("./helpers/person-links-browser.js");
    await provePersonLinks([first, second], process.env.PERSON_LINK_BROWSER);
  }
}, 360_000);
afterAll(async () => {
  await second?.close();
  await first?.close();
  for (const key of Object.keys(process.env)) if (!(key in saved)) delete process.env[key];
  Object.assign(process.env, saved);
}, 60_000);

async function login(site: Site, email = randomUUID() + "@example.test") {
  const jar = new Map<string, string>();
  async function call(path: string, body?: unknown, status = 200) {
    const response = await fetch(site.origin + "/api/" + path, {
      method: body === undefined ? "GET" : "POST",
      headers: { origin: site.origin, "content-type": "application/json", cookie: [...jar].map(([k,v]) => k+"="+v).join("; ") },
      body: JSON.stringify(body),
    });
    if (status) expect(response.status, path).toBe(status);
    for (const header of response.headers.getSetCookie()) {
      const [name, value] = header.split(";")[0]!.split("=");
      jar.set(name!, value!);
    }
    const result = await response.json();
    return status ? result : { status: response.status, result };
  }
  const password = randomUUID();
  const { user } = await call("auth/sign-up/email", { name: "Example", email, password });
  return { site, call, user, password, jar };
}

it("27-2 / P8: fresh sign-ins, no companies, one press on each server and both confirm", async () => {
  const a = await login(first);
  const b = await login(second);
  const page = await a.call("person-links");
  expect(page.account.id).toBe(a.user.id);
  const { round } = await a.call("person-links/start", { peer: second.origin, account: page.account.id, companies: [] });
  const visit = await b.call("person-links/visit", { round, peer: first.origin });
  const { code } = await a.call("person-links/bind", { round, ...visit });
  const preview = await b.call("person-links/read", { id: visit.id, code });
  expect(preview.account.id).toBe(b.user.id);
  expect(preview.other.id).toBe(a.user.id);
  expect(preview.other.email).toBe(a.user.email);
  const result = await b.call("person-links/confirm", { id: visit.id, account: b.user.id, other: a.user.id, companies: [] });
  expect(result.state).toBe("linked");
  for (const [local, remote] of [[a,b],[b,a]] as const) {
    const { links } = await local.call("person-links");
    expect(links.map((l: any) => [l.id,l.state,l.other.id])).toEqual([[visit.id,"linked",remote.user.id]]);
  }
}, 60_000);

type Browser = Awaited<ReturnType<typeof login>>;
async function company(browser: Browser, existing?: string) {
  const db = browser.site.db, userId = browser.user.id, companyId = existing ?? randomUUID(), agentId = randomUUID();
  if (!existing) await db.insert(companies).values({ id: companyId, name: "Test " + companyId, issuePrefix: "E" + companyId.replaceAll("-", "") });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
  await db.insert(agents).values({ companyId, id: agentId, name: "Main", role: "engineer", adapterType: "process", status: "idle", runtimeConfig: { heartbeat: { enabled:false, wakeOnDemand:false } } });
  await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
  return { server: browser.site.origin, companyId, userId };
}
const ownRoute = (id: string) => "companies/" + id + "/primary-agent-account-links";
const halves = (browser: Browser) => agentLinksOf(browser.site.db,browser.user.id);

it("P1: a direct cross-server claim is refused before it stores anything", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  const answer = await b.call(ownRoute(right.companyId) + "/claims", { peer: left }, 0);
  expect(answer.status).toBe(403);
  expect((await second.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.userId, b.user.id))).length).toBe(0);
});

it("P2: one account still links two local companies", async () => {
  const a = await login(first);
  const left = await company(a), right = await company(a);
  await a.call(ownRoute(left.companyId), { peer: right }, 201);
  expect((await halves(a)).length).toBe(2);
}, 30_000);

async function selected(a: Browser, b: Browser, mine: string[], choices: { local: string; remote: string }[]) {
  const { round } = await a.call("person-links/start", { peer: b.site.origin, account: a.user.id, companies: mine });
  const visit = await b.call("person-links/visit", { round, peer: a.site.origin });
  const { code } = await a.call("person-links/bind", { round, ...visit });
  await b.call("person-links/read", { id: visit.id, code });
  const press = await b.call("person-links/confirm", { id: visit.id, account: b.user.id, other: a.user.id, companies: choices });
  expect(press.state).toBe("linked");
  return visit.id as string;
}

async function authorize(a: Browser, b: Browser, earlier: string, later: string) {
  const id = await selected(a, b, [earlier], [{ local: later, remote: earlier }]);
  const claim = await b.call("person-links/claim", { id, local: later, remote: earlier }, 201);
  return { id, local: earlier, remote: later, claimToken: claim.claimToken };
}

it("P1: a live code does not open the direct redemption route", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  const old = await b.call(ownRoute(right.companyId) + "/claims", { peer: left }, 0);
  const claim = old.status === 201 ? old.result : await authorize(a, b, left.companyId, right.companyId);
  expect(typeof claim.claimToken).toBe("string");
  const answer = await a.call(ownRoute(left.companyId), { peer: right, claimToken: claim.claimToken }, 0);
  expect(answer.status).toBe(403);
  expect([(await halves(a)).length, (await halves(b)).length]).toEqual([0, 0]);
}, 30_000);

it("P11: an act with a valid company signature on an open person link changes neither agent nor link", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  const old = await b.call(ownRoute(right.companyId) + "/claims", { peer: left }, 0);
  if (old.status === 201) {
    await a.call(ownRoute(left.companyId), { peer: right, claimToken: old.result.claimToken }, 201);
  } else {
    await a.call("person-links/redeem", await authorize(a, b, left.companyId, right.companyId), 201);
  }
  const [half] = await halves(a);
  expect(half?.madeByKind).toBe("person");
  expect(half?.confirmedGeneration).toBe(half?.stopGeneration);
  const [key] = await first.db.select().from(primaryAgentLinkSigningKeys).where(eq(primaryAgentLinkSigningKeys.companyId, left.companyId));
  const box = key!.privateKeyMaterial as Record<string, string>;
  const decipher = createDecipheriv("aes-256-gcm", Buffer.from(process.env.PAPERCLIP_SECRETS_MASTER_KEY!, "hex"), Buffer.from(box.iv!, "base64"));
  decipher.setAuthTag(Buffer.from(box.tag!, "base64"));
  const privateKey = createPrivateKey(Buffer.concat([decipher.update(Buffer.from(box.ciphertext!, "base64")), decipher.final()]));
  const encode = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
  const path = "/api/primary-agent-link-exchange";
  const body = JSON.stringify({ kind: "act", generation: half!.stopGeneration });
  const now = Math.floor(Date.now() / 1000);
  const header = encode({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid: key!.keyId });
  const claims = encode({
    iss: half!.localIssuer, sub: "primary-agent-link-user:" + a.user.id, aud: second.origin + path,
    to_company: right.companyId, to_user: right.userId, kind: "act", body_sha256: createHash("sha256").update(body).digest("hex"),
    iat: now, nbf: now, exp: now + 60, jti: randomUUID(),
  });
  const signature = sign("sha256", Buffer.from(header + "." + claims), { key: privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
  const snapshot = async () => JSON.stringify([await halves(a), await halves(b),
    await first.db.select().from(agents).where(eq(agents.companyId, left.companyId)),
    await second.db.select().from(agents).where(eq(agents.companyId, right.companyId))]);
  const before = await snapshot();
  const response = await fetch(second.origin + path, { method: "POST", body,
    headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": [header,claims,signature].join(".") } });
  expect([401, 422]).toContain(response.status);
  expect(await snapshot() === before).toBe(true);
}, 30_000);

it("P12: twenty unsigned approval requests cause zero callbacks", async () => {
  const a = await login(first), b = await login(second);
  await selected(a, b, [], []);
  const key = await (await fetch(first.origin + "/api/person-links/exchange/key")).json();
  const count = first.requests();
  for (let n = 0; n < 20; n++) {
    const message = Buffer.from(JSON.stringify({
      from: first.origin, to: second.origin, at: Date.now(), purpose: "paperclip.person-links.v1",
      nonce: randomUUID(), kid: key.kid, key, request: { kind: "approval" },
    })).toString("base64url");
    await b.call("person-links/exchange/approval", { message, signature: Buffer.alloc(64).toString("base64url") }, 403);
  }
  expect(first.requests() - count).toBe(0);
}, 30_000);

it("P14: the twenty-first open step is refused before contacting the peer", async () => {
  const a = await login(first);
  const body = { peer: second.origin, account: a.user.id, companies: [] };
  for (let n = 0; n < 20; n++) await a.call("person-links/start", body);
  const before = second.requests();
  await a.call("person-links/start", body, 403);
  expect(second.requests()).toBe(before);
  const open = await first.db.select().from(personLinks).where(eq(personLinks.userId, a.user.id));
  expect(open.length).toBe(20);
  // An Unlink that the other server never answered holds a place too, and gives it back with the answer.
  await first.db.update(personLinks).set({ state:"failed",pending:null }).where(eq(personLinks.userId,a.user.id));
  await first.db.update(personLinks).set({ state:"ended",pending:"unlink",id:sql`gen_random_uuid()`,dueAt:new Date(Date.now()+3_600_000) }).where(eq(personLinks.userId,a.user.id));
  await a.call("person-links/start", body, 403);
  await first.db.update(personLinks).set({ pending:null }).where(eq(personLinks.step,open[0]!.step));
  await a.call("person-links/start", body);
}, 60_000);

it("P15: Unlink commits locally and reaches a returning peer without either person visiting again", async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a, b, [], []);
  const port = Number(new URL(second.origin).port);
  await new Promise<void>(resolve => second.http.close(() => resolve()));
  try {
    expect((await a.call("person-links/unlink", { id })).state).toBe("ended");
    expect((await a.call("person-links")).links.length).toBe(0);
  } finally {
    await new Promise<void>(resolve => second.http.listen(port, "127.0.0.2", resolve));
  }
  await waitForUnlink(second,id);
  const [remote] = await second.db.select().from(personLinks).where(eq(personLinks.id, id));
  expect(remote?.state).toBe("ended");
  expect([remote?.otherName,remote?.otherEmail]).toEqual([null,null]);
}, 60_000);

it("P16: rejects more than 128 KiB before parsing malformed JSON", async () => {
  const response = await fetch(first.origin + "/api/person-links/exchange/approval", {
    method: "POST", headers: { "content-type": "application/json" }, body: "{" + " ".repeat(128 * 1024),
  });
  expect(response.status).toBe(413);
});

it("P13: only a successor announced by the current key keeps links working", async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a, b, [], []);
  const admin = await login(first);
  await first.db.insert(instanceUserRoles).values({ userId: admin.user.id, role: "instance_admin" }).onConflictDoNothing();
  const keyId = async () => (await (await fetch(first.origin + "/api/person-links/exchange/key")).json()).kid;
  const old = await keyId();
  expect((await admin.call("person-links/rotate", { step: "begin" })).rotated).toBe(true);
  expect((await admin.call("person-links/rotate", { step: "complete" })).rotated).toBe(true);
  expect(await keyId() === old).toBe(false);
  const c = await login(first), d = await login(second);
  await selected(c, d, [], []);
  expect((await a.call("person-links")).links[0].state).toBe("linked");
  const [pin] = await second.db.select().from(personLinkPins).where(eq(personLinkPins.peer, first.origin));
  expect(pin!.keyId === await keyId()).toBe(true);
  // Isolate an unrelated replacement on this disposable instance; no private
  // material crosses the database boundary.
  await first.db.update(personLinkSigningKeys).set({ slot: "original" }).where(eq(personLinkSigningKeys.slot, "active"));
  try {
    const x = await login(first), y = await login(second);
    await y.call("person-links/start", { account: y.user.id, peer: first.origin, companies: [] }, 403);
    await x.call("person-links/start", { account: x.user.id, peer: second.origin, companies: [] }, 403);
    const page = await b.call("person-links");
    expect(page.links[0].state).toBe("key_changed");
    for (const site of [first, second]) {
      const [row] = await site.db.select().from(personLinks).where(eq(personLinks.id, id));
      expect(row!.state).toBe("linked");
    }
  } finally {
    await first.db.delete(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot, "active"));
    await first.db.update(personLinkSigningKeys).set({ slot: "active" }).where(eq(personLinkSigningKeys.slot, "original"));
    await second.db.update(personLinkPins).set({ changedAt: null }).where(eq(personLinkPins.peer, first.origin));
  }
}, 60_000);

it("P13b / P10: three starts forget only a removed peer; the other pin and both links survive", async () => {
  const third = await start("127.0.0.3");
  const list = (...sites: Site[]) => { process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS = sites.map(s => s.origin).join(","); };
  try {
    list(first, second, third);
    const a = await login(first), b = await login(second), c = await login(third);
    const left = await company(a), right = await company(b);
    const ticket = await authorize(a,b,left.companyId,right.companyId);
    await a.call("person-links/redeem", ticket, 201);
    const cid = await selected(a,c,[],[]);
    // Neither of the two others is linked with the other one, or shows a link that it is no side of.
    expect((await linksOf(b)).map(link => link.id)).toEqual([ticket.id]);
    expect((await linksOf(c)).map(link => link.id)).toEqual([cid]);
    const message = await sender(a);
    const admin = await login(second);
    await second.db.insert(instanceUserRoles).values({ userId: admin.user.id, role: "instance_admin" }).onConflictDoNothing();
    const pin = async (site: Site) => (await first.db.select().from(personLinkPins).where(eq(personLinkPins.peer, site.origin)))[0];
    const cKey = (await pin(third))!.keyId;
    const bKey = (await pin(second))!.keyId;
    const count = async (state: string, kid: string) =>
      (await first.db.select().from(personLinkAudit).where(eq(personLinkAudit.keyId, kid)))
        .filter(e => e.state === state && !e.step && !e.userId && !e.peerHash).length;
    const checker = await login(third), starter = await login(first), responder = await login(second);
    for (const person of [checker,starter,responder]) expect(await linksOf(person)).toEqual([]);
    const checkC = async () => {
      expect((await pin(third))?.keyId === cKey).toBe(true);
      await checker.call("person-links/start", { account: checker.user.id, peer: first.origin, companies: [] });
      expect((await a.call("person-links")).links.some((l: any) => l.id === cid && l.state === "linked")).toBe(true);
    };
    const halfState = async () => (await a.call("companies/" + left.companyId + "/primary-agent-links/me")).links[0].state;
    expect(await halfState()).toBe("open");
    // Form a valid approval using the disposable instance's original public
    // identity. Hold the statement in memory only; its first delivery is after
    // the third start. No session, cookie or private material is on the wire.
    const [original] = await second.db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot, "active"));
    const publicKey = await (await fetch(second.origin + "/api/person-links/exchange/key")).json();
    expect((await admin.call("person-links/rotate", { step: "emergency" })).rotated).toBe(true);
    const startA = () => starter.call("person-links/start", { account: starter.user.id, peer: second.origin, companies: [] }, 403);
    const startB = (status: number) => responder.call("person-links/start", { account: responder.user.id, peer: first.origin, companies: [] }, status);
    await first.restart();
    await checkC();
    await startA();
    await startB(403);
    expect((await a.call("person-links")).links.find((l: any) => l.id === ticket.id).state).toBe("key_changed");
    expect((await pin(second))?.keyId === bKey).toBe(true);

    list(first, third);
    await first.restart();
    await checkC();
    expect(!!await pin(second)).toBe(false);
    expect(await count("key_forgotten", bKey)).toBe(1);
    const requests = second.requests();
    await startA();
    expect(await halfState()).not.toBe("open");
    expect((await message("While absent")).status).toBe(409);
    expect(await thread(b,"While absent")).toBe(0);
    expect(second.requests()).toBe(requests);
    await startB(403);
    expect((await halves(a)).length).toBe(1);

    list(first, second, third);
    await first.restart();
    const box = original!.privateKeyMaterial as Record<string,string>;
    const decoder = createDecipheriv("aes-256-gcm", Buffer.from(process.env.PAPERCLIP_SECRETS_MASTER_KEY!, "hex"), Buffer.from(box.iv!, "base64"));
    decoder.setAuthTag(Buffer.from(box.tag!, "base64"));
    const signingKey = createPrivateKey(Buffer.concat([decoder.update(Buffer.from(box.ciphertext!, "base64")), decoder.final()]));
    const bytes = Buffer.from(JSON.stringify({
      purpose: "paperclip.person-links.v1", from: second.origin, to: first.origin, nonce: randomUUID(),
      at: Date.now(), kid: bKey, key: publicKey, request: { kind: "approval" },
    }));
    const signature = sign("sha256", bytes, { key: signingKey, dsaEncoding: "ieee-p1363" });
    await a.call("person-links/exchange/approval", { message: bytes.toString("base64url"), signature: signature.toString("base64url") }, 403);
    const renewed = await pin(second);
    expect(!!renewed && renewed.keyId !== bKey).toBe(true);
    expect(await count("key_pinned", renewed!.keyId)).toBe(1);
    await checkC();
    expect(await halfState()).toBe("open");
    const [existing] = await halves(a);
    const route = "companies/" + left.companyId + "/primary-agent-links/me/" + existing!.id;
    await a.call(route + "/stop", {});
    await a.call(route + "/restart", {});
    expect(await halfState()).toBe("open");
    await startB(200);
    expect((await message("Restored")).state).toBe("delivered");
    expect(await thread(b,"Restored")).toBe(1);
    expect(await thread(b,"While absent")).toBe(0);
    const [same] = await halves(a);
    expect(same!.id).toBe(existing!.id);
    expect((await a.call("person-links")).links.some((l: any) => l.id === ticket.id && l.state === "linked")).toBe(true);
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await third.close();
  }
}, 180_000);

async function visit(a: Browser, b: Browser, companies: string[] = []) {
  const { round, deadline } = await a.call("person-links/start", { peer: b.site.origin, account: a.user.id, companies });
  const step = await b.call("person-links/visit", { round, deadline, peer: a.site.origin });
  return { round, ...step };
}
async function offered(a: Browser, b: Browser, mine: string[] = []) {
  const step = await visit(a,b,mine);
  const { code } = await a.call("person-links/bind", step);
  return { id: step.id, code };
}
async function waiting(a: Browser, b: Browser, mine: string[] = []) {
  const offer = await offered(a,b,mine);
  const preview = await b.call("person-links/read", offer);
  expect(preview.other.id === a.user.id && preview.account.id === b.user.id).toBe(true);
  return { id: offer.id, account: b.user.id, other: a.user.id, companies: [] as { local: string; remote: string }[] };
}
const expire = (site: Site, id: string) => site.db.update(personLinks).set({ deadline: new Date(Date.now()-60_000) }).where(eq(personLinks.id,id));
const stored = async (site: Site, id: string) => (await site.db.select().from(personLinks).where(eq(personLinks.id,id)))[0]!;
const age = (p: Browser) => p.site.db.update(authSessions).set({ createdAt: new Date(Date.now()-960_000) }).where(eq(authSessions.userId,p.user.id));

it("27-4a: first deadline is final, including at the earlier decision", async () => {
  const a = await login(first), b = await login(second);
  const press = await waiting(a,b);
  await expire(first,press.id);
  expect((await b.call("person-links/confirm", press)).state).toBe("failed");
  for (const s of [first,second]) {
    const row = await stored(s,press.id);
    expect([row.state,row.otherId,row.otherName,row.otherEmail,row.codeHash]).toEqual(["failed",null,null,null,null]);
  }
}, 30_000);

it("27-4b: cancellation on either page keeps an open step from finishing", async () => {
  for (const early of [true,false]) {
    const a = await login(first), b = await login(second);
    const press = await waiting(a,b);
    expect((await (early ? a : b).call("person-links/cancel", { id: press.id })).state).toBe("failed");
    await b.call("person-links/confirm", press, 0);
    expect((await a.call("person-links")).links.length + (await b.call("person-links")).links.length).toBe(0);
  }
}, 30_000);

it("27-4c: changing accounts by signing out on the earlier server kills the step", async () => {
  const a = await login(first), b = await login(second);
  const press = await waiting(a,b);
  await a.call("auth/sign-out", {});
  const next = await login(first);
  expect((await b.call("person-links/confirm", press)).state).toBe("failed");
  expect((await next.call("person-links")).links.length).toBe(0);
}, 30_000);

it("27-4d / 27-5 / P9: crossed tabs, forwarding either way, missing browser proof and reused or late codes", async () => {
  const a = await login(first), b = await login(second);
  const tab = await offered(a,b), other = await offered(a,b);
  await b.call("person-links/read", { id: tab.id, code: other.code }, 403);
  await b.call("person-links/read", tab, 403);
  const x = await login(first), y = await login(second);
  const start = await visit(x,y);
  const stranger = await login(first);
  await stranger.call("person-links/bind", start, 403);
  const cookieName = "person-link-" + start.round;
  const cookie = x.jar.get(cookieName)!;
  x.jar.delete(cookieName);
  await x.call("person-links/bind", start, 403);
  x.jar.set(cookieName, cookie);
  const { code } = await x.call("person-links/bind", start);
  const grant = { id: start.id, code };
  const otherPerson = await login(second);
  await otherPerson.call("person-links/read", grant, 403);
  await y.call("person-links/read", grant);
  await y.call("person-links/read", grant, 403);
  const v = await login(first), w = await login(second);
  const late = await offered(v,w);
  await expire(first,late.id);
  await w.call("person-links/read", late, 403);
  for (const person of [a,b,x,y,stranger,otherPerson,v,w]) expect((await person.call("person-links")).links.length).toBe(0);
}, 60_000);

it("27-4e: an old session cannot press at either end; reauthentication on the same login works", async () => {
  const a = await login(first), b = await login(second);
  await age(a);
  await a.call("person-links/start", { peer: second.origin, account: a.user.id, companies: [] }, 403);
  expect((await a.call("person-links")).fresh).toBe(false);
  const x = await login(first);
  await age(b);
  const press = await waiting(x,b);
  await b.call("person-links/confirm", press, 403);
  await b.call("auth/sign-in/email", { email: b.user.email, password: b.password });
  expect((await b.call("person-links/confirm", press)).state).toBe("linked");
}, 30_000);

it("27-4f/g/h: equal email does not link; duplicate presses, two tabs and another login cannot replace a link", async () => {
  const a = await login(first), b = await login(second,a.user.email);
  const left = await waiting(a,b), right = await waiting(a,b);
  expect((await a.call("person-links")).links.length).toBe(0);
  for (let i=0; i<2; i++) expect((await b.call("person-links/confirm",left)).state).toBe("linked");
  expect((await b.call("person-links/confirm",right)).reason).toBe("Already linked");
  for (const [p, other] of [[a,b], [b,a]] as const) {
    await p.call("person-links/start",{ account:p.user.id, peer:other.site.origin, companies:[] },403);
    const links = (await p.call("person-links")).links;
    expect(links.map((l: any) => l.id)).toEqual([left.id]);
  }
  const different = await login(second);
  const { round } = await different.call("person-links/start",{ account:different.user.id, peer:first.origin, companies:[] });
  await a.call("person-links/visit", { round, peer:second.origin },403);
  expect((await different.call("person-links")).links.length).toBe(0);
}, 30_000);

it("27-4i: the page cannot set the guard, choose a different person or accept a board or agent key", async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a,b,[],[]);
  const other = await login(first);
  const { companyId } = await company(other);
  const [agent] = await first.db.select().from(agents).where(eq(agents.companyId,companyId));
  const board = randomUUID(), worker = randomUUID();
  const hash = (s:string) => createHash("sha256").update(s).digest("hex");
  await first.db.insert(boardApiKeys).values({ userId: a.user.id, name: "Test", keyHash: hash(board) });
  await first.db.insert(agentApiKeys).values({ agentId: agent!.id, companyId, name: "Test", keyHash: hash(worker), responsibleUserId: other.user.id });
  const data = { peer:second.origin, account:a.user.id, companies:[] };
  for (const bearer of [board, worker, null]) {
    for (const [action, body] of [["start", data], ["unlink", {id}], ["rotate", {step:"emergency"}]] as const) {
      const response = await fetch(first.origin + "/api/person-links/" + action, { method:"POST",
        headers: { origin:first.origin, "content-type":"application/json", ...(bearer && { authorization:"Bearer " + bearer }) },
        body:JSON.stringify(body),
      });
      expect([401,403]).toContain(response.status);
    }
  }
  for (const step of ["begin","complete","emergency"]) await other.call("person-links/rotate", {step},403);
  await other.call("person-links/start", { ...data, enablePrimaryAgentLinks:true },403);
  await other.call("person-links/start", { ...data, servers:[second.origin] },403);
  await first.db.insert(instanceUserRoles).values({ userId:other.user.id, role:"instance_admin" });
  await other.call("person-links/start", data,403);
  await other.call("person-links/unlink", { id },403);
  expect((await other.call("person-links")).links.length).toBe(0);
  expect((await a.call("person-links")).links[0].id).toBe(id);
}, 30_000);

it("P4/P5/P8: omitted companies, inactive members, disabled companies and missing main agents do not undo the account link", async () => {
  const a = await login(first), b = await login(second);
  const mine = await company(a);
  const permitted = await company(b), off = await company(b), missing = await company(b), left = await company(b), omitted = await company(b);
  const press = await waiting(a,b,[mine.companyId]);
  const selected = [permitted, off, missing, left].map(c => ({ local: c.companyId, remote: mine.companyId }));
  await b.call("person-links/confirm", { ...press, companies:selected });
  await second.db.update(companies).set({ primaryAgentsCrossCompanyEnabled:false }).where(eq(companies.id, off.companyId));
  await second.db.update(userCompanyPreferences).set({ primaryAgentId:null }).where(eq(userCompanyPreferences.companyId, missing.companyId));
  await second.db.update(companyMemberships).set({ status:"archived" }).where(eq(companyMemberships.companyId, left.companyId));
  for (const [c, code] of [[off,"company_setting_off"], [missing,"no_primary_agent"], [left,"member_inactive"], [omitted,"claim_invalid"]] as const) {
    const answer = await b.call("person-links/claim", { id:press.id, local:c.companyId, remote:mine.companyId },0);
    expect(answer.result.code).toBe(code);
  }
  const { claimToken } = await b.call("person-links/claim", {id:press.id,...selected[0]},201);
  await a.call("person-links/redeem", {id:press.id,local:mine.companyId,remote:permitted.companyId,claimToken},201);
  for (const person of [a,b]) {
    expect((await halves(person)).length).toBe(1);
    expect((await person.call("person-links")).links[0].state).toBe("linked");
  }
  const c = await login(first), d = await login(second);
  const own = await company(c);
  await company(d);
  const none = await waiting(c,d,[own.companyId]);
  await d.call("person-links/confirm",none);
  expect([(await halves(c)).length,(await halves(d)).length]).toEqual([0,0]);
}, 60_000);

it("P6 / 27-4k: Unlink removes only attached halves and an old id cannot end a replacement", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  const proof = await authorize(a,b,left.companyId,right.companyId);
  await a.call("person-links/redeem",proof,201);
  const fromA = await sender(a), fromB = await sender(b);
  expect((await fromA("Before unlink")).state).toBe("delivered");
  expect(await thread(b,"Before unlink")).toBe(1);
  await offline(second, async () => expect((await fromA("Still in A")).state).toBe("not_confirmed"));
  await offline(first, async () => expect((await fromB("Still in B")).state).toBe("not_confirmed"));
  await offline(first, async () => {
    await b.call("person-links/unlink",{id:proof.id});
    expect(await outgoing(b)).toContain("cancelled");
  });
  await waitForUnlink(first,proof.id);
  expect(await outgoing(a)).toContain("cancelled");
  expect(await thread(b,"Still in A")).toBe(0);
  expect(await thread(a,"Still in B")).toBe(0);
  expect(await thread(b,"Before unlink")).toBe(1);
  for (const owner of [a,b]) {
    const [half] = await halves(owner);
    expect(half?.endedReason).toBe("account_unlinked");
    const log = await owner.site.db.select().from(primaryAgentLinkAuditEvents).where(eq(primaryAgentLinkAuditEvents.linkId,half!.id));
    expect(log.some(event => event.reason === "account_unlinked")).toBe(true);
    expect(half!.threadIssueId !== null).toBe(true);
    const [thread] = await owner.site.db.select().from(issues).where(eq(issues.id,half!.threadIssueId!));
    expect(thread?.assigneeAgentId).toBeNull();
  }
  const next = await login(second);
  const replacement = await selected(a,next,[],[]);
  await a.call("person-links/unlink",{id:proof.id},403);
  expect((await a.call("person-links")).links[0].id).toBe(replacement);
}, 60_000);

async function sender(person: Browser) {
  const half = (await halves(person)).find(row => !row.endedReason);
  const { id, companyId, primaryAgentId: agentId, userId } = half!;
  if (!agentId) throw Error("Missing main agent");
  const { db } = person.site;
  const runId = randomUUID(), issueId = randomUUID(), token = "agent-" + randomUUID();
  await db.insert(issues).values({ id:issueId, companyId, issueNumber:1000 + (await halves(person)).length, identifier:"ASK-" + issueId.slice(0,8),
    title:"Ask the other company", status:"in_progress", workMode:"standard", visibility:"open", assigneeAgentId:agentId,
    responsibleUserId:userId });
  await db.insert(heartbeatRuns).values({ id:runId, companyId, agentId, status:"running", responsibleUserId:userId,
    invocationSource:"assignment", triggerDetail:"system", issueId, contextSnapshot:{ issueId } });
  await db.update(issues).set({ executionRunId:runId, checkoutRunId:runId }).where(eq(issues.id,issueId));
  await db.insert(agentApiKeys).values({ companyId, agentId, responsibleUserId:userId, name:"Test",
    keyHash:createHash("sha256").update(token).digest("hex") });
  const list = async () => {
    const response = await fetch(person.site.origin + "/api/agents/me/primary-agent-links", {
      headers:{ authorization:"Bearer " + token, "x-paperclip-run-id":runId },
    });
    expect(response.status).toBe(200);
    return (await response.json()).links.map((link:{linkId:string;state:string}) => [link.linkId,link.state]);
  };
  const send = async (body:string) => {
    const result = await fetch(person.site.origin + "/api/agents/me/primary-agent-links/" + id + "/messages", {
      method:"POST", headers:{ "content-type":"application/json", authorization:"Bearer " + token, "x-paperclip-run-id":runId },
      body:JSON.stringify({ body, idempotencyKey:body.replaceAll(" ","-") }),
    });
    const answer = await result.json();
    return { status:result.status, state:answer.state, code:answer.code, reason:answer.reason, messageId:answer.messageId, replayed:answer.replayed };
  };
  return Object.assign(send, { list });
}

async function thread(person: Browser, body:string) {
  const history = await halves(person);
  const half = history.find(h => !h.endedReason) ?? history[0];
  if (!half?.threadIssueId) return 0;
  return (await person.site.db.select().from(issueComments).where(and(eq(issueComments.companyId,half.companyId),eq(issueComments.issueId,half.threadIssueId),
    eq(issueComments.body,body)))).length;
}
async function outgoing(person: Browser) {
  const [half] = await halves(person);
  const rows = await person.site.db.select().from(primaryAgentLinkMessages).where(and(
    eq(primaryAgentLinkMessages.companyId,half!.companyId),eq(primaryAgentLinkMessages.linkId,half!.id),eq(primaryAgentLinkMessages.direction,"outbound")));
  return rows.map(r => r.state);
}
it("P7: a legacy person-made link carries one message and offers Stop, never Unlink", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  // Seed exactly the old shape: generation zero, no person_links record.
  const claimId = randomUUID();
  for (const [owner,local,peer] of [[a,left,right],[b,right,left]] as const) {
    const { db } = owner.site;
    const [agent] = await db.select().from(agents).where(eq(agents.companyId,local.companyId));
    const fields = { companyId:local.companyId,userId:local.userId,peerServer:peer.server,peerCompanyId:peer.companyId,peerUserId:peer.userId };
    await db.insert(primaryAgentAccountLinks).values({ ...fields,id:claimId,claimTokenHash:createHash("sha256").update(randomUUID()).digest("hex"),
      claimExpiresAt:new Date(),acceptedAt:new Date() });
    await db.insert(primaryAgentLinks).values({ ...fields, primaryAgentId:agent!.id,accountLinkId:claimId,
      madeByKind:"person", madeByUserId:local.userId,checkedAt:new Date(),peerGeneration:0,confirmedGeneration:0,peerConfirmedAt:new Date(),
      localIssuer:local.server + "/oidc/companies/" + local.companyId + "/primary-agent-links" });
  }
  const page = await a.call("person-links");
  expect([page.legacy.length,page.links.length]).toEqual([1,0]);
  const colleague = await login(first);
  await company(colleague,left.companyId);
  const theirs = await colleague.call("person-links");
  expect([theirs.companies.map((c: { id:string }) => c.id),theirs.legacy]).toEqual([[left.companyId],[]]);
  expect((await (await sender(a))("Legacy delivery")).state).toBe("delivered");
  expect(await thread(b,"Legacy delivery")).toBe(1);
  await a.call("person-links/unlink",{id:page.legacy[0].id},403);
  await a.call("companies/" + left.companyId + "/primary-agent-links/me/" + page.legacy[0].id + "/stop",{});
  expect(!!(await a.call("person-links")).legacy[0].stopped).toBe(true);
}, 60_000);

// Reconciliation can deliver several pending Unlinks concurrently. A
// response for another ID never proves this link has actually ended.
async function waitForUnlink(site: Site, id: string) {
  await expect.poll(async () => (await stored(site,id)).state, { timeout:50_000 }).toBe("ended");
}

async function unlink(a: Browser, b: Browser, id: string) {
  await a.call("person-links/unlink",{id});
  await waitForUnlink(b.site,id);
}

async function linkedAccounts() {
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId;
  const proof = await authorize(a,b,left,right);
  await a.call("person-links/redeem",proof,201);
  return { a,b,left,right,id:proof.id };
}

it("P17 same accounts: the old half, thread and history reopen, with no second row", async () => {
  const {a,b,left,right,id} = await linkedAccounts();
  const send = await sender(a);
  expect((await send("Before")).state).toBe("delivered");
  const [before] = await halves(b);
  await unlink(a,b,id);
  const fresh = await authorize(a,b,left,right);
  await a.call("person-links/redeem",fresh,200);
  expect((await send("After")).state).toBe("delivered");
  const reopened = await halves(b);
  expect(reopened.map(h => [h.id,h.threadIssueId,h.endedReason])).toEqual([[before!.id,before!.threadIssueId,null]]);
  expect([await thread(b,"Before"),await thread(b,"After")]).toEqual([1,1]);
},60_000);

it("P17 another login or person: no inheritance of earlier threads and no send on the old half", async () => {
  for (const changeLeft of [false,true]) {
    const {a,b,left,right,id} = await linkedAccounts();
    const oldSend = await sender(a);
    expect((await oldSend("Original")).state).toBe("delivered");
    await unlink(a,b,id);
    const original = (await halves(b))[0]!;
    const x = changeLeft ? await login(first) : a, y = changeLeft ? b : await login(second);
    if (changeLeft) await company(x,left);
    else await company(y,right);
    const fresh = await authorize(x,y,left,right);
    await x.call("person-links/redeem",fresh,201);
    expect((await oldSend("Too late")).status).toBeGreaterThanOrEqual(400);
    expect((await (await sender(x))("Separate")).state).toBe("delivered");
    const old = (await halves(b)).find(h => h.id === original.id)!;
    expect([old.endedReason,old.threadIssueId,old.stopGeneration]).toEqual(["account_unlinked",original.threadIssueId,original.stopGeneration]);
    expect(await thread(y,"Separate")).toBe(1);
    expect(await thread(y,"Original")).toBe(0);
  }
},90_000);

it("P17 person and admin stops survive both kinds of relink", async () => {
  const admin = await login(first);
  await first.db.insert(instanceUserRoles).values({ userId:admin.user.id,role:"instance_admin" }).onConflictDoNothing();
  for (const stopByAdmin of [false,true]) for (const replace of [false,true]) {
    const {a,b,left,right,id} = await linkedAccounts();
    const route = "companies/" + left + "/primary-agent-links/";
    const [old] = await halves(a);
    if (stopByAdmin) await admin.call(route + old!.id + "/admin-stop",{});
    else await a.call(route + "me/" + old!.id + "/stop",{});
    await unlink(a,b,id);
    const target = replace ? await login(second) : b;
    if (replace) await company(target,right);
    const fresh = await authorize(a,target,left,right);
    await a.call("person-links/redeem",fresh,replace ? 201 : 200);
    const live = (await halves(a)).find(h => !h.endedReason)!;
    expect([!!live.personStoppedAt,!!live.adminStoppedAt,live.adminStoppedByUserId]).toEqual([!stopByAdmin,stopByAdmin,stopByAdmin ? admin.user.id : null]);
    const mine = route + "me/" + live.id + "/restart";
    const adminPath = route + live.id + "/admin-restart";
    if (stopByAdmin) await a.call(mine,{});
    else await admin.call(adminPath,{});
    const state = async () => (await a.call(route + "me")).links.find((l:any) => l.id === live.id).state;
    expect(await state()).toBe("stopped");
    if (stopByAdmin) await admin.call(adminPath,{});
    else await a.call(mine,{});
    expect(await state()).toBe("open");
  }
},120_000);

it("P17 a previously ended half releases its slot too", async () => {
  const {a,b,left,right,id} = await linkedAccounts();
  const newAgent = randomUUID();
  await first.db.insert(agents).values({ id:newAgent,companyId:left,name:"Replacement",role:"engineer",adapterType:"process",status:"idle" });
  await first.db.update(userCompanyPreferences).set({ primaryAgentId:newAgent }).where(eq(userCompanyPreferences.companyId,left));
  const [old] = await halves(a);
  await a.call("companies/" + left + "/primary-agent-links/me/" + old!.id + "/stop",{},0);
  await first.db.update(primaryAgentLinks).set({ endedAt:new Date(),endedReason:"primary_agent_replaced" }).where(eq(primaryAgentLinks.id,old!.id));
  await unlink(a,b,id);
  expect((await halves(a))[0]!.endedReason).toBe("account_unlinked");
  const next = await login(second);
  await company(next,right);
  const changed = await authorize(a,next,left,right);
  await a.call("person-links/redeem",changed,201);
  expect((await halves(a)).length).toBe(2);
},60_000);

it("P31: each main agent lists only current account links, retaining ordinary ends", async () => {
  const {a,b,left,right,id} = await linkedAccounts();
  const agentA = await sender(a), agentB = await sender(b);
  const originalA = (await halves(a))[0]!.id, originalB = (await halves(b))[0]!.id;
  expect(await agentA.list()).toEqual([[originalA,"open"]]);
  expect(await agentB.list()).toEqual([[originalB,"open"]]);
  await unlink(a,b,id);
  expect(await agentA.list()).toEqual([]);
  expect(await agentB.list()).toEqual([]);
  const c = await login(second);
  await company(c,right);
  const replacement = await authorize(a,c,left,right);
  await a.call("person-links/redeem",replacement,201);
  const newerA = (await halves(a)).find(row => !row.endedReason)!.id;
  const agentC = await sender(c);
  expect(await agentA.list()).toEqual([[newerA,"open"]]);
  expect(await agentC.list()).toEqual([[(await halves(c))[0]!.id,"open"]]);
  expect(await agentB.list()).toEqual([]);
  const route = "companies/" + left + "/primary-agent-links";
  const admin = await adminAt(first);
  expect((await admin.call(route)).links.length).toBe(2);
  expect((await a.call(route + "/me")).links.find((h:{id:string})=>h.id === originalA).stoppedBy).toBe("account_unlinked");
  await unlink(c,a,replacement.id);
  expect(await agentA.list()).toEqual([]);
  expect(await agentC.list()).toEqual([]);
  const reopened = await authorize(a,b,left,right);
  await a.call("person-links/redeem",reopened,200);
  expect(await agentA.list()).toEqual([[originalA,"open"]]);
  expect(await agentB.list()).toEqual([[originalB,"open"]]);
  await first.db.update(primaryAgentLinks).set({endedAt:new Date(),endedReason:"primary_agent_replaced"})
    .where(and(eq(primaryAgentLinks.companyId,left),eq(primaryAgentLinks.id,originalA)));
  expect(await agentA.list()).toEqual([[originalA,"stopped"]]);
},90_000);

it("P30: an unanswered delivery stays with the old login and is not duplicated after relink", async () => {
  const {a,b,left,right,id} = await linkedAccounts();
  const send = await sender(a);
  const [receiver] = await halves(b);
  const [local] = await halves(a);
  const words = "Which shelf holds the parcels";
  let calls = 0;
  let socket: import("node:net").Socket | undefined;
  function observe(req: import("node:http").IncomingMessage) {
    if (req.url !== "/api/primary-agent-link-exchange") return;
    const statement = req.headers["paperclip-primary-agent-link-assertion"];
    if (typeof statement !== "string") return;
    const {kind} = JSON.parse(Buffer.from(statement.split(".")[1]!, "base64url").toString());
    if (kind === "message") {
      socket = req.socket;
      calls++;
    }
  }
  second.http.prependListener("request",observe);
  try {
    // The real handler has consumed the request and is waiting for the
    // receiving half. Break only the return connection, then let it commit.
    const { sent } = await second.db.transaction(async tx => {
      await tx.select({ id:primaryAgentLinks.id }).from(primaryAgentLinks).where(and(
        eq(primaryAgentLinks.companyId,right),eq(primaryAgentLinks.id,receiver!.id))).for("update");
      const [lock] = await tx.execute<{pid:number}>(sql`select pg_backend_pid() as pid`);
      const sent = send(words);
      await expect.poll(async () => {
        const [waiting] = await second.db.execute<{n:number}>(sql`select count(*)::int as n from pg_stat_activity
          where ${lock!.pid} = any(pg_blocking_pids(pid))`);
        return !!socket && waiting!.n > 0;
      },{timeout:15_000}).toBe(true);
      socket!.destroy();
      return {sent};
    });
    const lost = await sent;
    expect([lost.state,lost.reason]).toEqual(["not_confirmed","may_have_arrived"]);
    await expect.poll(() => thread(b,words),{timeout:20_000}).toBe(1);
    const storedMessage = async () => {
      const [row] = await first.db.select().from(primaryAgentLinkMessages).where(and(
        eq(primaryAgentLinkMessages.companyId,left),eq(primaryAgentLinkMessages.linkId,local!.id),
        eq(primaryAgentLinkMessages.messageId,lost.messageId),eq(primaryAgentLinkMessages.direction,"outbound")));
      return [row?.state,row?.reason];
    };
    await unlink(a,b,id);
    const before = calls;
    await send(words);
    expect(await storedMessage()).toEqual(["not_confirmed","may_have_arrived"]);
    const c = await login(second);
    await company(c,right);
    const different = await authorize(a,c,left,right);
    await a.call("person-links/redeem",different,201);
    await send(words);
    expect(calls).toBe(before);
    expect(await storedMessage()).toEqual(["not_confirmed","may_have_arrived"]);
    expect(await thread(c,words)).toBe(0);
    await unlink(a,c,different.id);
    const original = await authorize(a,b,left,right);
    await a.call("person-links/redeem",original,200);
    const replay = await send(words);
    expect([replay.messageId,replay.state]).toEqual([lost.messageId,"delivered"]);
    expect(await thread(b,words)).toBe(1);
    expect(await thread(c,words)).toBe(0);
  } finally { second.http.off("request",observe); }
},120_000);

it("P17 eight prior logins cap the history but never prevent Unlink", async () => {
  const {a,b,left,right,id} = await linkedAccounts();
  const [half] = await halves(a);
  await first.db.execute(sql`insert into primary_agent_link_audit_events
    (company_id,link_id,event,actor_type,actor_id,created_at)
    select ${left}::uuid,${half!.id}::uuid,'link_reissued','user',${a.user.id},now()-interval '2 days'
    from generate_series(1,4095)`);
  await first.db.execute(sql`insert into primary_agent_link_messages
    (company_id,link_id,direction,message_id,body_sha256,state,created_at)
    select ${left}::uuid,${half!.id}::uuid,'inbound',gen_random_uuid(),'synthetic','delivered',now()-interval '2 days'
    from generate_series(1,100000)`);
  const full = await (await sender(a))("No more room");
  expect([full.status,full.code]).toEqual([409,"link_limit"]);
  await unlink(a,b,id);
  expect((await halves(a))[0]!.endedReason).toBe("account_unlinked");
  for (let n=2; n<=9; n++) {
    const next = await login(second);
    await company(next,right);
    const proof = await authorize(a,next,left,right);
    const answer = await a.call("person-links/redeem",proof,n === 9 ? 409 : 201);
    if (n === 9) expect(answer.code).toBe("link_limit");
    await unlink(a,next,proof.id);
  }
  expect((await halves(a)).filter(row => row.endedReason === "account_unlinked").length).toBe(8);
},120_000);

it("27-8: every server purpose is distinct, pair and third-party operations are refused", async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a,b,[],[]);
  const requests = [
    { kind:"approval" },
    { kind:"read", id, round:randomUUID(), code:randomBytes(32).toString("base64url"), cookie:randomBytes(32).toString("base64url") },
    { kind:"finish", id, account:{ id:b.user.id, name:b.user.name, email:b.user.email },other:a.user.id,companies:[] },
    { kind:"status", id, state:"linked" },
    { kind:"cancel", id },
    { kind:"unlink", id },
  ];
  for (const item of requests) {
    const post = await makeRequest(second,first,item);
    for (const wrong of requests) if (wrong.kind !== item.kind) expect((await post(wrong.kind)).status).toBe(403);
    expect((await post("pair")).status).toBe(403);
  }
  const check = await makeRequest(second,first,{ kind:"status",id,state:"linked" });
  expect(await check()).toEqual({ status:200, state:"linked", fields:["id","state"] });
  expect((await check()).status).toBe(403);
  const approve = await makeRequest(second,first,{kind:"approval"});
  expect((await approve()).fields).toEqual(["approved"]);
  const cancel = await makeRequest(second,first,{kind:"cancel",id});
  expect((await cancel()).status).toBe(200);
  const third = await start("127.0.0.3");
  try {
    const other = await login(third);
    await other.call("person-links/start",{account:other.user.id,peer:first.origin,companies:[]});
    for (const kind of ["unlink","cancel"]) {
      const wrong = await makeRequest(third,first,{kind,id});
      const unknown = await makeRequest(third,first,{kind,id:randomUUID()});
      expect(await wrong()).toEqual(await unknown());
      expect((await stored(first,id)).state).toBe("linked");
    }
    const forged = await makeRequest(third,first,{kind:"finish",id,account:b.user,other:a.user.id,companies:[]});
    expect((await forged()).status).toBe(403);
  } finally { await third.close(); }
},120_000);

it("27-4j / status: undecided before expiry, recorded failed after expiry, no late finish", async () => {
  for (const [early,late] of [[first,second],[second,first]] as const) {
    const a = await login(early), b = await login(late);
    const {id} = await waiting(a,b);
    const status = () => makeRequest(late,early,{kind:"status",id,state:"waiting"});
    expect((await (await status())()).state).toBe("open");
    await expire(early,id);
    expect((await (await status())()).state).toBe("failed");
    expect((await stored(early,id)).state).toBe("failed");
    const finish = await makeRequest(late,early,{kind:"finish",id,account:{id:b.user.id,name:b.user.name,email:b.user.email},other:a.user.id,companies:[]});
    expect((await finish()).state).toBe("failed");
    expect((await a.call("person-links")).links.length).toBe(0);
  }
},60_000);

it("27-4j: no use before both confirmations, lost finish answer across expiry, cancel cannot reverse a decision", async () => {
  for (const [early,late] of [[first,second],[second,first]] as const) {
    const a = await login(early), b = await login(late);
    const left = await company(a), right = await company(b);
    const press = await waiting(a,b,[left.companyId]);
    press.companies.push({local:right.companyId,remote:left.companyId});
    await offline(early,async () => {
      expect((await b.call("person-links/confirm",press)).state).toBe("waiting");
      await b.call("person-links/claim",{id:press.id,...press.companies[0]},403);
    });
    // The decision reaches the earlier server; its answer is not delivered to
    // the waiting application. The next exchange is after both deadlines.
    const decision = await makeRequest(late,early,{kind:"finish", id:press.id,
      account:{ id:b.user.id,name:b.user.name,email:b.user.email },other:a.user.id,companies:press.companies});
    expect((await decision()).state).toBe("decided");
    expect((await stored(late,press.id)).state).toBe("waiting");
    await a.call("person-links/claim",{id:press.id,local:left.companyId,remote:right.companyId},403);
    await expire(early,press.id);
    await expire(late,press.id);
    expect((await b.call("person-links/cancel",{id:press.id})).state).toBe("waiting");
    await expect.poll(async () => [(await stored(early,press.id)).state,(await stored(late,press.id)).state],
      { timeout:60_000 }).toEqual(["linked","linked"]);
    expect((await a.call("person-links/cancel",{id:press.id})).state).toBe("linked");
  }
},150_000);

it("27-4j: durable retry before expiry and status after, on either server", async () => {
  for (const [early,late] of [[first,second],[second,first]] as const) for (const timedOut of [false,true]) {
    const a = await login(early), b = await login(late);
    const press = await waiting(a,b);
    await offline(early,async () => {
      expect((await b.call("person-links/confirm",press)).state).toBe("waiting");
      if (timedOut) {
        await expire(early,press.id);
        await expire(late,press.id);
      }
    });
    await late.restart();
    const expected = timedOut ? "failed" : "linked";
    await expect.poll(async () => [(await stored(early,press.id)).state,(await stored(late,press.id)).state],
      { timeout:60_000 }).toEqual([expected,expected]);
  }
},300_000);

it("27-1: non-admin and page cannot turn links on; either single missing list entry prevents a visit", async () => {
  const a = await login(first);
  const data = { peer:second.origin, account:a.user.id,companies:[] };
  const list = "PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS";
  try {
    const initial = second.requests();
    process.env[list] = first.origin;
    await a.call("person-links/start",data,403);
    expect(second.requests()).toBe(initial);
    process.env[list] = second.origin;
    await a.call("person-links/start",data,403);
    expect((await second.db.select().from(personLinks).where(eq(personLinks.userId,a.user.id))).length).toBe(0);
  } finally { delete process.env[list]; }

  const admin = await login(first);
  await first.db.insert(instanceUserRoles).values({ userId:admin.user.id,role:"instance_admin" });
  async function setting(user: Browser, group:string, fields:Record<string,boolean>) {
    return (await fetch(first.origin + "/api/instance/settings/" + group,{
      method:"PATCH", headers:{origin:first.origin,"content-type":"application/json",cookie:[...user.jar].map(([k,v]) => k+"="+v).join("; ")},
      body:JSON.stringify(fields),
    })).status;
  }
  for (const [group, name, off] of [["experimental","enablePrimaryAgentLinks",false],["general","primaryAgentLinksStopped",true]] as const) {
    expect(await setting(admin,group,{[name]:off})).toBe(200);
    try {
      expect((await a.call("person-links")).enabled).toBe(false);
      await a.call("person-links/start",data,403);
      expect(await setting(a,group,{[name]:!off})).toBe(403);
      expect((await a.call("person-links")).enabled).toBe(false);
    } finally {
      expect(await setting(admin,group,{[name]:!off})).toBe(200);
    }
  }
},90_000);

it("P3 / 27-11 / 27-4m: no company names on the wire; IDs only after a press; broken steps keep no remote login", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  const seen: string[] = [];
  const problems: string[] = [];
  let laterPressed = false;
  function observe(req:import("node:http").IncomingMessage,res:import("node:http").ServerResponse) {
    const path = req.url;
    if (!path?.startsWith("/api/person-links/exchange/") && path !== "/api/primary-agent-link-exchange") return;
    // Read only after Express has consumed the request; a data listener
    // would start the stream before the exchange's bounded parser is ready.
    res.once("finish",() => {
      const parsed = (req as import("express").Request).body;
      const message = parsed?.message;
      const text = message ? Buffer.from(message,"base64url").toString() : Buffer.isBuffer(parsed) ? parsed.toString() : "";
      const kind = message ? JSON.parse(text).request.kind : path;
      seen.push(kind);
      if (text.includes("Test " + left.companyId) || text.includes("Test " + right.companyId)) problems.push("company name");
      if (!laterPressed && [right.companyId,b.user.id,b.user.email].some(value => text.includes(value))) problems.push("too early");
      if (text.includes("PRIVATE KEY")) problems.push("key material");
    });
  }
  first.http.prependListener("request",observe);
  second.http.prependListener("request",observe);
  try {
    const press = await waiting(a,b,[left.companyId]);
    expect((await stored(first,press.id)).otherId).toBeNull();
    laterPressed = true;
    const choice = {local:right.companyId,remote:left.companyId};
    await b.call("person-links/confirm",{...press, companies:[choice]});
    const code = await b.call("person-links/claim",{id:press.id,...choice},201);
    await a.call("person-links/redeem",{id:press.id,local:left.companyId,remote:right.companyId,claimToken:code.claimToken},201);
    expect(problems).toEqual([]);
    for (const kind of ["approval","read","finish","status","/api/primary-agent-link-exchange"]) expect(seen.includes(kind)).toBe(true);
    for (const person of [a,b]) {
      const row = await stored(person.site,press.id);
      const events = await person.site.db.select().from(personLinkAudit).where(eq(personLinkAudit.userId,person.user.id));
      const audit = JSON.stringify(events);
      for (const field of [a.user.email,b.user.email,a.user.name,first.origin,second.origin,code.claimToken]) {
        expect(audit.includes(field)).toBe(false);
      }
      expect(row.codeHash).toBeNull();
      const keyRows = await person.site.db.select().from(personLinkSigningKeys);
      expect(keyRows.every(k => !!k.privateKeyMaterial.ciphertext && !JSON.stringify(k).includes("PRIVATE KEY"))).toBe(true);
    }
  } finally {
    first.http.off("request",observe);
    second.http.off("request",observe);
  }
  const x = await login(first), y = await login(second);
  const preview = await waiting(x,y);
  await y.call("person-links/cancel",{id:preview.id});
  const abandoned = await stored(second,preview.id);
  expect([abandoned.otherId,abandoned.otherName,abandoned.otherEmail,abandoned.round,abandoned.cookieHash]).toEqual([null,null,null,null,null]);
},60_000);

it("P14: hourly admission and audit bounds; cleanup of a failed step never drops an unanswered Unlink", async () => {
  const a = await login(first);
  const userId = a.user.id;
  const fields = { userId, peer:second.origin, deciding:true, deadline:new Date(Date.now()-60_000) };
  await first.db.insert(personLinks).values(Array.from({length:59},()=>({...fields,state:"failed" as const})));
  await first.db.insert(personLinkAudit).values(Array.from({length:4096},()=>({
    step:randomUUID(), state:"failed",userId,actor:"system",
  })));
  const data = { peer:second.origin,account:userId,companies:[] };
  await a.call("person-links/start",data);
  await a.call("person-links/start",data,403);
  expect((await first.db.select({id:personLinkAudit.event}).from(personLinkAudit).where(eq(personLinkAudit.userId,userId))).length).toBe(4096);
  const old = new Date(Date.now()-2*86_400_000);
  const dead = randomUUID(), kept = randomUUID();
  await first.db.insert(personLinks).values([
    {...fields,id:dead,state:"failed",dueAt:old,createdAt:old,updatedAt:old},
    {...fields,id:kept,state:"ended",pending:"unlink",dueAt:old,createdAt:old,updatedAt:old},
  ]);
  // The other server would answer, so it isn't on the list while this one works through what is due.
  process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS = first.origin;
  try {
    await first.restart();
    await expect.poll(async () => !!await stored(first,dead),{timeout:45_000}).toBe(false);
    await expect.poll(async () => (await stored(first,kept)).dueAt!.getTime(),{timeout:15_000}).toBeGreaterThan(Date.now());
    expect((await stored(first,kept)).pending).toBe("unlink");
  } finally { delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS; }
},120_000);

it("P37: a refused address counts toward the 60 starts an hour of its login", async () => {
  const a = await login(first), other = await login(first);
  const start = (who: Browser, peer: string, status = 200) =>
    who.call("person-links/start",{ peer,account:who.user.id,companies:[] },status);
  // Counted one after the other, under the login's lock, also when more than 60 come at once.
  let held!: Promise<unknown>;
  await first.db.transaction(async tx => {
    await tx.select().from(authUsers).where(eq(authUsers.id,a.user.id)).for("no key update");
    const [lock] = await tx.execute<{pid:number}>(sql`select pg_backend_pid() as pid`);
    held = start(a,"https://held.example.test",403);
    await expect.poll(async () => (await first.db.execute(sql`select 1 from pg_stat_activity
      where ${lock!.pid} = any(pg_blocking_pids(pid))`)).length,{ timeout:15_000 }).toBeGreaterThan(0);
  });
  await held;
  await Promise.all(Array.from({ length:32 },(_,i) => [
    start(a,"https://start-" + i + ".example.test",403),
    a.call("person-links/visit",{ peer:"https://visit-" + i + ".example.test",round:randomUUID() },403),
  ]).flat());
  await start(a,second.origin,403);
  await start(other,second.origin);
  expect(await first.db.select().from(personLinks).where(eq(personLinks.userId,a.user.id))).toEqual([]);
  const kept = await first.db.select().from(personLinkAudit).where(eq(personLinkAudit.userId,a.user.id));
  expect(kept.map(({ state,actor,step,id,peerHash,sessionHash }) => ({ state,actor,step,id,peerHash,sessionHash })))
    .toEqual(Array(60).fill({ state:"refused",actor:"person",step:null,id:null,peerHash:null,sessionHash:null }));
  // An hour later that one no longer counts, and the accepted start takes its place.
  await first.db.update(personLinkAudit).set({ at:new Date(Date.now()-3_601_000) }).where(eq(personLinkAudit.event,kept[0]!.event));
  await start(a,second.origin);
  await start(a,second.origin,403);
  await first.db.update(personLinks).set({ createdAt:new Date(Date.now()-3_601_000) }).where(eq(personLinks.userId,a.user.id));
  await start(a,second.origin);
  await start(a,second.origin,403);
  // The audit keeps its bound here too.
  await first.db.insert(personLinkAudit).values(Array.from({ length:4096 },() => ({ userId:other.user.id,state:"failed",actor:"system" })));
  await start(other,"https://bound.example.test",403);
  expect((await first.db.select({ id:personLinkAudit.event }).from(personLinkAudit).where(eq(personLinkAudit.userId,other.user.id))).length).toBe(4096);
},60_000);

it("27-8: a check from a server with a newer release gets the same answer as any other", async () => {
  const other = await keyServer(), key = randomBytes(32).toString("base64url"), round = randomUUID();
  const asks = async (fields: object) => {
    const { status, body } = await signedCall(first,other.origin,{ signer:other.signer, request:{ kind:"approval", ...fields } });
    return [status,body];
  };
  const admin = await adminAt(first);
  try {
    for (const approved of [true,false]) {
      await adminRequest(admin,"PATCH","settings/experimental",{ enablePrimaryAgentLinks:approved });
      for (const fields of [{},{ key },{ round },{ key,round }]) expect(await asks(fields)).toEqual([200,{ approved }]);
    }
    for (const fields of [{ key:"short" },{ round:"no ID" },{ key,round,more:true }]) expect((await asks(fields))[0]).toBe(403);
    // Nor does the answer say how many others are listed.
    await adminRequest(admin,"PATCH","settings/experimental",{ enablePrimaryAgentLinks:true });
    for (const others of [[],[second.origin],[second.origin,"https://more.example.test","https://another.example.test"]]) {
      listOf(first.origin,other.origin,...others);
      expect(await asks({})).toEqual([200,{ approved:true }]);
    }
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await adminRequest(admin,"PATCH","settings/experimental",{ enablePrimaryAgentLinks:true });
    await other.close();
  }
},60_000);

it("P38: a direct request for another server needs a round", async () => {
  const a = await login(first), mine = await company(a);
  const peer = { server:"https://another.example.test",companyId:randomUUID(),userId:"someone" };
  for (const [path,body] of [["/claims",{ peer }],["",{ peer }],["",{ peer,claimToken:"made-up" }]] as const) {
    expect(await a.call(ownRoute(mine.companyId) + path,body,0)).toEqual(
      { status:403,result:{ error:"Use Link my accounts.",code:"round_required",details:{ code:"round_required" } } });
  }
  expect(await first.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.userId,a.user.id))).toEqual([]);
  expect(await halves(a)).toEqual([]);
},60_000);

it("27-8: server, company and connection signing keys stay in their own purpose", async () => {
  const {a,b,left,id} = await linkedAccounts();
  await a.call("companies/" + left + "/workload-identity/rotation",{step:"emergency"});
  const [companyKey] = await first.db.select().from(primaryAgentLinkSigningKeys).where(eq(primaryAgentLinkSigningKeys.companyId,left));
  const [connectionKey] = await first.db.select().from(companyWorkloadIdentityKeys).where(eq(companyWorkloadIdentityKeys.companyId,left));
  const [serverKey] = await first.db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot,"active"));
  const companyRoot = first.origin + "/oidc/companies/" + left;
  const getKeys = async (path:string) => (await (await fetch(path)).json()).keys;
  const sets = [
    [await (await fetch(first.origin + "/api/person-links/exchange/key")).json()],
    await getKeys(companyRoot + "/primary-agent-links/jwks.json"),
    await getKeys(companyRoot + "/jwks.json"),
  ];
  const rows = [serverKey!,companyKey!,connectionKey!];
  for (const [i,key] of rows.entries()) {
    for (const [j,set] of sets.entries()) {
      expect(set.some((k:{kid:string}) => k.kid === key.keyId)).toBe(i === j);
      expect(JSON.stringify(set).includes('"d":')).toBe(false);
    }
  }
  for (const foreign of [companyKey!,connectionKey!]) {
    const box = foreign.privateKeyMaterial as Record<string,string>;
    const decoder = createDecipheriv("aes-256-gcm",Buffer.from(process.env.PAPERCLIP_SECRETS_MASTER_KEY!,"hex"),Buffer.from(box.iv!,"base64"));
    decoder.setAuthTag(Buffer.from(box.tag!,"base64"));
    const key = createPrivateKey(Buffer.concat([decoder.update(Buffer.from(box.ciphertext!,"base64")), decoder.final()]));
    const { x,y,crv,kty } = foreign.publicJwk;
    const bytes = Buffer.from(JSON.stringify({ purpose:"paperclip.person-links.v1",from:first.origin,to:second.origin,
      nonce:randomUUID(),at:Date.now(),kid:foreign.keyId,key:{x,y,crv,kty,kid:foreign.keyId},request:{kind:"unlink",id} }));
    const signature = sign("sha256",bytes,{key,dsaEncoding:"ieee-p1363"});
    await b.call("person-links/exchange/unlink",{message:bytes.toString("base64url"),signature:signature.toString("base64url")},403);
    expect((await stored(second,id)).state).toBe("linked");
  }
  const starter = await login(first);
  const master = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  const request = {account:starter.user.id,peer:second.origin,companies:[]};
  try {
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
    await starter.call("person-links/start",request,403);
  } finally { process.env.PAPERCLIP_SECRETS_MASTER_KEY = master; }
  // A private half that does not belong to the published ID signs nothing at all.
  const sent: string[] = [];
  const observe = (req: import("node:http").IncomingMessage) => { sent.push(req.method + " " + req.url); };
  second.http.on("request",observe);
  try {
    await first.db.update(personLinkSigningKeys).set({ privateKeyMaterial:companyKey!.privateKeyMaterial }).where(eq(personLinkSigningKeys.slot,"active"));
    await starter.call("person-links/start",request,403);
    expect(sent).toContain("GET /api/person-links/exchange/key");
    expect(sent.filter(line => line.startsWith("POST"))).toEqual([]);
  } finally {
    second.http.off("request",observe);
    await first.db.update(personLinkSigningKeys).set({ privateKeyMaterial:serverKey!.privateKeyMaterial }).where(eq(personLinkSigningKeys.slot,"active"));
  }
  await starter.call("person-links/start",request);
},60_000);

async function adminAt(site: Site) {
  const admin = await login(site);
  await site.db.insert(instanceUserRoles).values({ userId: admin.user.id, role: "instance_admin" }).onConflictDoNothing();
  return admin;
}

async function adminRequest(admin: Browser, method: string, path: string, data?: object) {
  const response = await fetch(admin.site.origin + "/api/instance/" + path, {
    method, headers: { origin: admin.site.origin, "content-type": "application/json",
      cookie: [...admin.jar].map(([k,v]) => k + "=" + v).join("; ") },
    body: JSON.stringify(data),
  });
  expect(response.status, path).toBe(200);
  return response.json();
}

type StopBy = "person" | "admin";

async function stopHistory(side: Site, other: Site, admin: Browser) {
  const owner = await login(side), x = await login(other), y = await login(other);
  const local = (await company(owner)).companyId;
  const remote = (await company(x)).companyId;
  await company(y,remote);
  const root = "companies/" + local + "/primary-agent-links/";
  async function connect(peer: Browser) {
    // Exercise the local stop on both the claim and the redeem side.
    const [a,b,left,right] = side === first
      ? [owner,peer,local,remote] as const : [peer,owner,remote,local] as const;
    const proof = await authorize(a,b,left,right);
    const answer = await a.call("person-links/redeem",proof,0);
    expect([200,201]).toContain(answer.status);
    const row = (await halves(owner)).find(h => h.peerUserId === peer.user.id && !h.endedReason)!;
    expect(!!row).toBe(true);
    return { half:row.id, end:() => unlink(owner,peer,proof.id) };
  }
  async function act(half:string, by:StopBy, name:"stop"|"restart", status=200) {
    if (by === "admin") await admin.call(root + half + "/admin-" + name,{},status);
    else await owner.call(root + "me/" + half + "/" + name,{},status);
  }
  async function check(half:string, person:boolean, operator:boolean) {
    const found = (await halves(owner)).find(h => h.id === half)!;
    expect([!!found.personStoppedAt,!!found.adminStoppedAt,found.adminStoppedByUserId])
      .toEqual([person,operator,operator ? admin.user.id : null]);
    const page = await owner.call(root + "me");
    expect(page.links.find((h:{id:string}) => h.id === half).state).toBe(person || operator ? "stopped" : "open");
  }
  return { owner,x,y,local,remote,connect,act,check };
}

for (const by of ["person","admin"] as const) {
  for (const orientation of ["first","second"] as const) {
    it("P18: " + orientation + " late " + by + " stop of X holds on X, Y and Z", async () => {
      const [side,other] = orientation === "first" ? [first,second] : [second,first];
      const admin = await adminAt(side);
      for (const loginName of ["X","Y","Z"]) {
        const f = await stopHistory(side,other,admin);
        const old = await f.connect(f.x);
        await old.end();
        await (await f.connect(f.y)).end();
        await f.act(old.half,by,"stop");
        await f.act(old.half,by,"restart",403);
        const target = loginName === "X" ? f.x : loginName === "Y" ? f.y : await login(other);
        if (loginName === "Z") await company(target,f.remote);
        const current = await f.connect(target);
        await f.check(current.half,by === "person",by === "admin");
        const result = await (await sender(f.owner))("After late stop");
        expect([result.status,result.code]).toEqual([409,"link_stopped"]);
        expect(await thread(target,"After late stop")).toBe(0);
      }
    },180_000);

    it("P18: " + orientation + " lifting the " + by + " stop clears and audits X and Y; neither revives", async () => {
      const [side,other] = orientation === "first" ? [first,second] : [second,first];
      const f = await stopHistory(side,other,await adminAt(side));
      const x = await f.connect(f.x);
      await f.act(x.half,by,"stop");
      await x.end();
      const y = await f.connect(f.y);
      await f.check(y.half,by === "person",by === "admin");
      await f.act(y.half,by,"restart");
      for (const half of [x.half,y.half]) {
        const events = await side.db.select().from(primaryAgentLinkAuditEvents).where(and(
          eq(primaryAgentLinkAuditEvents.companyId,f.local),eq(primaryAgentLinkAuditEvents.linkId,half),
          eq(primaryAgentLinkAuditEvents.event,"link_restarted"),eq(primaryAgentLinkAuditEvents.stopKind,by),
        ));
        expect(events.length).toBe(1);
      }
      await y.end();
      const again = await f.connect(f.x);
      await f.check(again.half,false,false);
      expect((await (await sender(f.owner))("After restart")).state).toBe("delivered");
      expect(await thread(f.x,"After restart")).toBe(1);
      await again.end();
      await f.check((await f.connect(f.y)).half,false,false);
    },120_000);

    it("P18: " + orientation + " lifting only the " + by + " stop keeps the other through relink",async () => {
      const [side,other] = orientation === "first" ? [first,second] : [second,first];
      const f = await stopHistory(side,other,await adminAt(side));
      const x = await f.connect(f.x);
      await f.act(x.half,"person","stop");
      await f.act(x.half,"admin","stop");
      await x.end();
      const y = await f.connect(f.y);
      await f.check(y.half,true,true);
      await f.act(y.half,by,"restart");
      await f.check(y.half,by !== "person",by !== "admin");
      await y.end();
      await f.check((await f.connect(f.x)).half,by !== "person",by !== "admin");
    },120_000);
  }
}

it("P18: an admin-made new half inherits the latest of several stops; a late stop never stops a live sibling",async () => {
  const admin = await adminAt(first), later = await adminAt(first);
  const f = await stopHistory(first,second,admin);
  const x = await f.connect(f.x);
  await x.end();
  const y = await f.connect(f.y);
  await f.act(x.half,"admin","stop");
  await f.check(y.half,false,false);
  await y.end();
  const root = "companies/" + f.local + "/primary-agent-links";
  await later.call(root + "/" + y.half + "/admin-stop",{});
  await f.act(x.half,"person","stop");
  const z = await login(second);
  await company(z,f.remote);
  const answer = await admin.call(root,{userId:f.owner.user.id,checkedAt:new Date().toISOString(),
    peer:{server:second.origin,companyId:f.remote,userId:z.user.id}},201);
  expect(answer.link.state).toBe("stopped");
  expect(answer.link.stops.admin.byUserId).toBe(later.user.id);
  expect(!!answer.link.stops.person).toBe(true);
},90_000);

it("P19: local or peer guard, kill switch and both allow rotation but not linking; emergency follows list recovery", async () => {
  const site = await start("127.0.0.4");
  const peer = await start("127.0.0.5");
  const list = "PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS";
  try {
    process.env[list] = [site.origin,peer.origin].join(",");
    const admin = await adminAt(site), peerAdmin = await adminAt(peer);
    const a = await login(site), b = await login(peer);
    const left = await company(a), right = await company(b);
    const proof = await authorize(a,b,left.companyId,right.companyId);
    await a.call("person-links/redeem",proof,201);
    const send = await sender(a);
    const stale = await adminAt(site);
    await age(stale);
    const rotate = async (step:string) => expect((await admin.call("person-links/rotate",{step})).rotated).toBe(true);
    const key = async () => (await (await fetch(site.origin + "/api/person-links/exchange/key")).json()).kid;
    async function switches(who: Browser, off:boolean, kill:boolean) {
      await adminRequest(who,"PATCH","settings/experimental",{ enablePrimaryAgentLinks: !off });
      await adminRequest(who,"PATCH","settings/general",{ primaryAgentLinksStopped: kill });
    }
    async function refused() {
      for (const [here,there] of [[site,peer],[peer,site]] as const) {
        const fresh = await login(here);
        await fresh.call("person-links/start",{account:fresh.user.id,peer:there.origin,companies:[]},403);
        const rows = await here.db.select().from(personLinks).where(eq(personLinks.userId,fresh.user.id));
        expect(rows.every(r => r.state === "failed")).toBe(true);
        expect((await halves(fresh)).length).toBe(0);
      }
      for (const step of ["begin","complete","emergency"]) {
        await a.call("person-links/rotate",{step},403);
        await stale.call("person-links/rotate",{step},403);
      }
    }
    async function delivered(body:string) {
      await expect.poll(async () => (await a.call("companies/" + left.companyId + "/primary-agent-links/me")).links[0].state,
        { timeout:45_000 }).toBe("open");
      expect((await send(body)).state).toBe("delivered");
      expect(await thread(b,body)).toBe(1);
      expect((await stored(site,proof.id)).state).toBe("linked");
    }
    for (const [off,kill] of [[true,false],[false,true],[true,true]] as const) {
      for (const who of [admin,peerAdmin]) {
        await switches(who,off,kill);
        const old = await key();
        await rotate("begin");
        await rotate("complete");
        expect(old === await key()).toBe(false);
        await refused();
        await switches(who,false,false);
        await delivered("Planned " + (who === admin ? "local" : "remote") + off + kill);
      }
      await switches(admin,off,kill);
      process.env[list] = peer.origin;
      await peer.restart();
      const old = await key();
      await rotate("emergency");
      expect(old === await key()).toBe(false);
      process.env[list] = [site.origin,peer.origin].join(",");
      await peer.restart();
      await refused();
      await switches(admin,false,false);
      const current = await makeRequest(site,peer,{kind:"status",id:proof.id,state:"linked"});
      expect((await current()).state).toBe("linked");
      await delivered("Emergency " + off + kill);
    }
  } finally {
    delete process.env[list];
    await peer.close();
    await site.close();
  }
},300_000);

it("P20: a kept Unlink schedules a 30 second retry, then backs off even off-list", async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a,b,[],[]);
  const list = "PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS";
  process.env[list] = first.origin;
  try {
    const before = second.requests();
    await a.call("person-links/unlink",{id});
    const delay = async () => {
      const row = await stored(first,id);
      return row.dueAt!.getTime() - row.updatedAt.getTime();
    };
    await expect.poll(delay,{timeout:12_000}).toBeGreaterThanOrEqual(30_000);
    expect(await delay()).toBeLessThan(120_000);
    expect(second.requests()).toBe(before);
    const due = new Date(Date.now()-1_000);
    await first.db.update(personLinks).set({dueAt:due,updatedAt:new Date(due.getTime()-30_000)}).where(eq(personLinks.id,id));
    await first.restart();
    await expect.poll(async () => (await stored(first,id)).dueAt!.getTime()-due.getTime(),{timeout:15_000})
      .toBeGreaterThanOrEqual(120_000);
    expect((await stored(first,id)).pending).toBe("unlink");
  } finally { delete process.env[list]; }
},60_000);

it("P21: a waiting link can be ended after expiry even if the other step is gone", async () => {
  const a = await login(first), b = await login(second);
  const press = await waiting(a,b);
  await offline(first,async () => {
    expect((await b.call("person-links/confirm",press)).state).toBe("waiting");
    expect((await b.call("person-links")).links[0].canUnlink).toBe(false);
    await expire(second,press.id);
    expect((await b.call("person-links")).links[0].canUnlink).toBe(true);
    expect((await b.call("person-links/unlink",{id:press.id})).state).toBe("ended");
    expect((await b.call("person-links")).links.length).toBe(0);
  });
},60_000);

it("P22: both logins receive a private, dismissible confirmation and end notice without a company", async () => {
  const a = await login(first), b = await login(second), other = await login(first);
  const id = await selected(a,b,[],[]);
  const line = async (p:Browser) => (await p.call("person-links/notices")).notice;
  for (const owner of [a,b]) {
    const notice = await line(owner);
    expect(notice.state).toBe("linked");
    expect(Object.keys(notice).sort()).toEqual(["event","state"]);
    expect(await line(other)).toBeNull();
    await other.call("person-links/dismiss",{ event:notice.event },403);
    expect(await line(owner)).toEqual(notice);
    await owner.call("person-links/dismiss",{ event:notice.event });
    expect(await line(owner)).toBeNull();
  }
  await unlink(a,b,id);
  for (const owner of [a,b]) {
    const notice = await line(owner);
    expect(notice.state).toBe("ended");
    await owner.call("person-links/dismiss",{event:notice.event});
    expect(await line(owner)).toBeNull();
  }
},60_000);

it("P23: a live old session can unlink itself without signing in again", async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a,b,[],[]);
  await age(a);
  expect((await a.call("person-links")).fresh).toBe(false);
  await unlink(a,b,id);
  await a.call("person-links/start",{peer:second.origin,account:a.user.id,companies:[]},403);
},60_000);

it("P25: an inbound message queues a run, Unlink prevents it from starting when capacity returns", async () => {
  const {a,b,id} = await linkedAccounts();
  const admin = await adminAt(second);
  const [half] = await halves(b);
  const capacity = async (maxConcurrentRuns:number) => second.db.update(agents).set({
    runtimeConfig:{heartbeat:{enabled:false,wakeOnDemand:true,maxConcurrentRuns}},
  }).where(eq(agents.id,half!.primaryAgentId!));
  await capacity(1);
  await sender(b); // Occupy the one slot with a separate task; never edit that run.
  expect((await (await sender(a))("Message before unlink")).state).toBe("delivered");
  const [received] = await halves(b), threadId = received!.threadIssueId!;
  const runs = async () => (await second.db.select({state:heartbeatRuns.status,started:heartbeatRuns.startedAt})
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId,received!.companyId),eq(heartbeatRuns.issueId,threadId)))).map(r => [r.state,r.started]);
  await expect.poll(runs,{timeout:30_000}).toEqual([["queued",null]]);
  await unlink(b,a,id);
  await adminRequest(admin,"POST","task-drain",{});
  try { await capacity(2); }
  finally { await adminRequest(admin,"DELETE","task-drain"); }
  await expect.poll(runs,{timeout:30_000}).toEqual([["cancelled",null]]);
},100_000);

it("admin make: an admin cannot move a person link to another server, and an ended one needs the two logins again", async () => {
  const {a,b,id,left,right} = await linkedAccounts();
  const admin = await adminAt(first);
  const [half] = await halves(a);
  const moved = await admin.call("companies/" + left + "/primary-agent-links/" + half!.id + "/reissue", {
    peer:{server:"http://127.0.0.8:9"},checkedAt:new Date().toISOString() },0);
  expect([moved.status,(await halves(a)).map(h => h.peerServer)]).toEqual([403,[second.origin]]);
  await unlink(a,b,id);
  const answer = await admin.call("companies/" + left + "/primary-agent-links", {
    userId:a.user.id, peer:{server:second.origin,companyId:right,userId:b.user.id},checkedAt:new Date().toISOString(),
  },0);
  expect([answer.status,answer.result.code]).toEqual([409,"person_link_required"]);
  expect((await halves(a)).map(h => h.endedReason)).toEqual(["account_unlinked"]);
},60_000);

it("admin make: a replaced agent on a person half can be remade locally only", async () => {
  for (const here of [true,false]) {
    const a = await login(first);
    const b = here ? a : await login(second);
    const admin = await adminAt(first);
    const left = await company(a), right = await company(b);
    if (here) await a.call(ownRoute(left.companyId),{peer:right},201);
    else await a.call("person-links/redeem",await authorize(a,b,left.companyId,right.companyId),201);
    const replacement = randomUUID();
    await first.db.insert(agents).values({id:replacement,companyId:left.companyId,name:"New main",role:"engineer",adapterType:"process",status:"idle"});
    await first.db.update(userCompanyPreferences).set({primaryAgentId:replacement})
      .where(and(eq(userCompanyPreferences.companyId,left.companyId),eq(userCompanyPreferences.userId,a.user.id)));
    await first.db.update(primaryAgentLinks).set({endedAt:new Date(Date.now()-60_000),endedReason:"primary_agent_replaced"})
      .where(and(eq(primaryAgentLinks.companyId,left.companyId),eq(primaryAgentLinks.userId,a.user.id)));
    const answer = await admin.call("companies/" + left.companyId + "/primary-agent-links",{
      userId:a.user.id,peer:right,checkedAt:new Date().toISOString(),
    },0);
    if (here) expect([answer.status,answer.result.remade]).toEqual([200,true]);
    else expect([answer.status,answer.result.code]).toEqual([409,"person_link_required"]);
  }
},60_000);

it("P26: ordinary ends keep Stop delivery, canRestart and both lifts; Unlink alone forbids a lift", async () => {
  for (const reason of ["primary_agent_replaced","membership_ended","account_unlinked"] as const) {
    const {a,b,left,id} = await linkedAccounts();
    const admin = await adminAt(first);
    const [half] = await halves(a);
    const root = "companies/" + left + "/primary-agent-links/";
    if (reason === "account_unlinked") await unlink(a,b,id);
    else await first.db.update(primaryAgentLinks).set({endedAt:new Date(),endedReason:reason})
      .where(and(eq(primaryAgentLinks.companyId,left),eq(primaryAgentLinks.id,half!.id)));
    const before = second.requests();
    await admin.call(root + half!.id + "/admin-stop",{});
    await a.call(root + "me/" + half!.id + "/stop",{});
    expect.soft(second.requests() > before,reason).toBe(reason !== "account_unlinked");
    const page = await a.call(root+"me");
    expect.soft(page.links[0].canRestart,reason).toBe(reason !== "account_unlinked");
    const personal = await a.call(root + "me/" + half!.id + "/restart",{},0);
    const operator = await admin.call(root + half!.id + "/admin-restart",{},0);
    const status = reason === "account_unlinked" ? 403 : 200;
    expect.soft([personal.status,operator.status],reason).toEqual([status,status]);
    const [after] = await halves(a);
    expect([after!.endedReason,!!after!.adminStoppedAt,!!after!.personStoppedAt]).toEqual([reason,status===403,status===403]);
  }
},120_000);

it("P27: unresolved waiting states back off from the deadline, even if the peer is no longer listed",async () => {
  const list = "PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS";
  const site = await start("127.0.0.6");
  try {
    const cases = [];
    // The server's first look at its queue can come after these rows are in, so the clock starts before them.
    process.env[list] = site.origin;
    const requests = first.requests();
    const before = Date.now();
    for (const [i, delay] of [30_000,120_000,600_000,3_600_000,21_600_000].entries()) {
      const owner = await login(site);
      const id = randomUUID();
      const elapsed = [0,30_000,150_000,750_000,4_350_000][i]!;
      const state = (["waiting","confirmed","decided","waiting","waiting"] as const)[i]!;
      const when = new Date(Date.now()-elapsed-500);
      await site.db.insert(personLinks).values({id,deciding:state==="decided",peer:first.origin,userId:owner.user.id,
        state,otherId:randomUUID(),deadline:when,dueAt:new Date(before-1000),updatedAt:new Date(),pending:i===4?"cancel":null});
      cases.push({id,delay});
    }
    await site.restart();
    for (const {id,delay} of cases) {
      await expect.poll(async () => (await stored(site,id)).dueAt!.getTime(),{timeout:20_000}).toBeGreaterThan(before);
      const due = (await stored(site,id)).dueAt!.getTime();
      expect(due).toBeGreaterThanOrEqual(before+delay);
      expect(due).toBeLessThanOrEqual(Date.now()+delay);
    }
    expect(first.requests()).toBe(requests);
  } finally {
    delete process.env[list];
    await site.close();
  }
},120_000);

async function signInAgain(person: Browser) {
  const response = await fetch(person.site.origin + "/api/auth/sign-in/email",{
    method:"POST", headers:{origin:person.site.origin,"content-type":"application/json"},
    body:JSON.stringify({email:person.user.email,password:person.password}),
  });
  expect(response.status).toBe(200);
  const cookie = response.headers.getSetCookie().map(line => line.split(";")[0]).join("; ");
  return async (event?:string, unlinkId?:string) => {
    const result = await fetch(person.site.origin + "/api/person-links/" + (unlinkId ? "unlink" : event ? "dismiss" : "notices"), {
      method:event || unlinkId ? "POST":"GET",headers:{cookie,origin:person.site.origin,"content-type":"application/json"},
      body:unlinkId ? JSON.stringify({id:unlinkId}) : event ? JSON.stringify({event}):undefined,
    });
    expect(result.status).toBe(200);
    return (await result.json()).notice;
  };
}

it("P28: pressing sessions hide only their own notices, another sign-in can clear them for the login",async () => {
  const a = await login(first), b = await login(second);
  const otherA = await signInAgain(a), otherB = await signInAgain(b);
  const id = await selected(a,b,[],[]);
  for (const [who, other] of [[a,otherA],[b,otherB]] as const) {
    const notice = (await who.call("person-links/notices")).notice;
    expect(notice.state).toBe("linked");
    await who.call("person-links/dismiss",{event:notice.event});
    expect((await who.call("person-links/notices")).notice).toBeNull();
    expect(await other()).toEqual(notice);
    const later = await signInAgain(who);
    expect(await later()).toEqual(notice);
    await other(notice.event);
    expect(await later()).toBeNull();
  }
  await unlink(a,b,id);
  const ended = (await a.call("person-links/notices")).notice;
  expect(ended.state).toBe("ended");
  await a.call("person-links/dismiss",{event:ended.event});
  expect((await a.call("person-links/notices")).notice).toBeNull();
  const later = await signInAgain(a);
  expect(await later()).toEqual(ended);
  await later(ended.event);
  expect(await otherA()).toBeNull();
  const audit = await first.db.select().from(personLinkAudit).where(eq(personLinkAudit.userId,a.user.id));
  const ids = await first.db.select({id:authSessions.id}).from(authSessions).where(eq(authSessions.userId,a.user.id));
  expect(ids.some(s => JSON.stringify(audit).includes(s.id))).toBe(false);
},90_000);

it("P28: the Unlink notice belongs to the session which ended it, not the original Link press",async () => {
  const a = await login(first), b = await login(second);
  const id = await selected(a,b,[],[]);
  const ending = await signInAgain(a);
  await ending(undefined,id);
  const notice = await ending();
  expect(notice.state).toBe("ended");
  await ending(notice.event);
  expect(await ending()).toBeNull();
  const original = (await a.call("person-links/notices")).notice;
  expect(original).toEqual(notice);
  await a.call("person-links/dismiss",{event:notice.event});
  const later = await signInAgain(a);
  expect(await later()).toBeNull();
},60_000);

// Sign one call with a new key and time its answer as the caller sees it.
function newKey() {
  const { publicKey, privateKey } = generateKeyPairSync("ec", { namedCurve:"P-256" });
  const { kty, crv, x, y } = publicKey.export({ format:"jwk" });
  const kid = createHash("sha256").update(JSON.stringify({ crv, kty, x, y })).digest("base64url");
  return { privateKey, key:{ kty, crv, x, y, kid } };
}
async function signedCall(to: Site, from: string, { signer = newKey(), request = { kind:"approval" } as Record<string,unknown>,
  at = Date.now(), addressed = to.origin } = {}) {
  const { privateKey, key } = signer;
  const bytes = Buffer.from(JSON.stringify({ purpose:"paperclip.person-links.v1", from, to:addressed, nonce:randomUUID(),
    at, kid:key.kid, key, request }));
  const signature = sign("sha256",bytes,{ key:privateKey, dsaEncoding:"ieee-p1363" });
  const sent = performance.now();
  const response = await fetch(to.origin + "/api/person-links/exchange/" + String(request.kind),{ method:"POST",
    headers:{ "content-type":"application/json" },
    body:JSON.stringify({ message:bytes.toString("base64url"), signature:signature.toString("base64url") }) });
  const text = await response.text();
  return { from, status:response.status, body:JSON.parse(text), answer:[response.status, [...response.headers.keys()].join(), text].join(" "), ms:performance.now() - sent };
}
// Another server's published key and nothing else. `hold` delays that answer.
// With `reply` it also answers signed calls, and keeps what it was sent.
async function keyServer(hold?: Promise<void>, signer = newKey()) {
  type Message = { request:{ kind:string } & Record<string,unknown> } & Record<string,unknown>;
  const server = { origin:"", asked:0, signer, key:signer.key, calls:[] as Message[],
    reply:undefined as ((request: Message["request"]) => unknown) | undefined, close:() => new Promise<void>(done => {
    http.close(() => done()); http.closeAllConnections(); }) };
  const http = createServer(async (req,res) => {
    if (req.method !== "GET") {
      let answer: unknown;
      if (server.reply) {
        let body = "";
        for await (const chunk of req) body += chunk;
        const message: Message = JSON.parse(Buffer.from(JSON.parse(body).message,"base64url").toString());
        server.calls.push(message);
        answer = server.reply(message.request);
      }
      res.statusCode = answer ? 200 : 404;
      res.end(JSON.stringify(answer ?? {}));
      return;
    }
    server.asked++;
    await hold;
    res.end(JSON.stringify(server.key));
  });
  await new Promise<void>(done => http.listen(0,"127.0.0.9",done));
  server.origin = "http://127.0.0.9:" + (http.address() as { port:number }).port;
  return server;
}
const listOf = (...origins: string[]) => { process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS = origins.join(","); };
const never = new Promise<void>(() => {});

it("P32: a signed call that is not accepted is answered five seconds after it came in", async () => {
  let answerSlow!: () => void;
  const plain = await keyServer(), fresh = await keyServer(), changed = await keyServer();
  const slow = await keyServer(new Promise(done => { answerSlow = done; })), silent = await keyServer(never), gone = await keyServer();
  await gone.close();
  listOf(first.origin, second.origin, ...[fresh,changed,slow,silent,gone].map(s => s.origin));
  try {
    const a = await login(first), b = await login(second);
    await a.call("person-links/start",{ account:a.user.id, peer:second.origin, companies:[] });
    // The second attempt finds another key at the address than the saved one.
    for (let n = 0; n < 2; n++) {
      await b.call("person-links/start",{ account:b.user.id, peer:changed.origin, companies:[] },403);
      changed.key = newKey().key;
    }
    const pins = async () => Object.fromEntries((await second.db.select().from(personLinkPins)).map(p => [p.peer,!!p.changedAt]));
    expect(await pins()).toMatchObject({ [first.origin]:false, [changed.origin]:true });
    for (const s of [fresh,slow,silent,plain]) expect(await pins()).not.toHaveProperty([s.origin]);
    const counts = () => [first.requests(), ...[plain,changed,fresh,slow,silent].map(s => s.asked)];
    // The queue may retry steps of earlier cases at any moment. Those requests don't count here.
    await second.db.update(personLinks).set({ dueAt:null });
    const before = counts();
    // Once with nothing saved, and once more after the calls of the first time.
    for (const time of ["first","again"]) {
      const calls = [plain.origin,first.origin,changed.origin,fresh.origin,slow.origin,silent.origin,gone.origin].map(name => signedCall(second,name));
      // This key arrives after the first answer, without a sleep.
      void calls[0]!.then(answerSlow);
      const answers = await Promise.all(calls), ms = answers.map(r => Math.round(r.ms));
      console.info("P32", time, "answered after ms", ms.join(" "));
      expect(new Set(answers.map(r => r.answer)).size).toBe(1);
      expect(answers[0]!.answer).toMatch(/^403 .*Could not confirm this account link/);
      expect(Math.max(...ms) - Math.min(...ms)).toBeLessThan(1_000);
      expect(Math.min(...ms)).toBeGreaterThan(4_900);
    }
    // A missing key is read once for all calls.
    expect(counts().map((n,i) => n - before[i]!)).toEqual([0,0,0,1,1,1]);
    // A saved key came from its own server, never from the call.
    const saved = await second.db.select().from(personLinkPins);
    for (const s of [fresh,slow]) expect(saved.find(p => p.peer === s.origin)?.keyId).toBe(s.key.kid);
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await Promise.all([plain,fresh,changed,slow,silent].map(s => s.close()));
  }
},90_000);

it("P32: two servers that never met link in one round, from either side", async () => {
  for (const [host,forward] of [["127.0.0.3",true],["127.0.0.4",false]] as const) {
    const third = await start(host);
    listOf(first.origin,second.origin,third.origin);
    try {
      const known = await login(first), met = await login(third);
      const pin = async (at: Site, of: Site) => (await at.db.select().from(personLinkPins).where(eq(personLinkPins.peer,of.origin)))[0]?.keyId;
      expect([await pin(first,third), await pin(third,first)]).toEqual([undefined,undefined]);
      await (forward ? selected(known,met,[],[]) : selected(met,known,[],[]));
      for (const [at,of] of [[first,third],[third,first]] as const) {
        const { kid } = await (await fetch(of.origin + "/api/person-links/exchange/key")).json();
        expect(await pin(at,of)).toBe(kid);
      }
    } finally {
      delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
      await third.close();
    }
  }
},120_000);

it("P32: at most 256 calls wait, and they keep nobody out", async () => {
  const third = await start("127.0.0.3");
  const silent = await keyServer(never), plain = await keyServer();
  listOf(first.origin,third.origin,silent.origin);
  try {
    const a = await login(first), c = await login(third);
    let left = 300, arrived!: () => void;
    const all = new Promise<void>(done => { arrived = done; });
    const count = () => { if (--left === 0) arrived(); };
    third.http.on("request",count);
    const crowd = Array.from({ length:300 },(_,n) => signedCall(third, n % 2 ? silent.origin : plain.origin));
    await all;
    third.http.off("request",count);
    // These two servers never met either: the first contact is made in the crowd.
    await selected(a,c,[],[]);
    const answers = await Promise.all(crowd);
    expect(new Set(answers.map(r => r.answer)).size).toBe(1);
    // 256 may wait. The first ones to come make place.
    const early = (name: string) => answers.filter(r => r.from === name && r.ms < 4_900).length;
    const [odd,even] = [early(silent.origin),early(plain.origin)];
    console.info("P32 crowd: answered early", odd, even);
    expect(odd + even).toBeGreaterThanOrEqual(44);
    expect(odd + even).toBeLessThan(100);
    expect(Math.abs(odd - even)).toBeLessThan(30);
    expect([silent.asked,plain.asked]).toEqual([1,0]);
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await Promise.all([silent.close(),plain.close(),third.close()]);
  }
},90_000);

const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");
const secretText = () => randomBytes(32).toString("base64url");
const linksOf = async (person: Browser) => (await person.call("person-links")).links as { id:string; state:string }[];

it("27-4i: a field the page does not send is refused at every step", async () => {
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId;
  // The same call without the extra field goes through, so nothing else refuses it.
  async function strict(person: Browser, step: string, body: object, status = 200) {
    for (const extra of [{ enablePrimaryAgentLinks:true }, { servers:[second.origin] }, { userId:person.user.id }]) {
      await person.call("person-links/" + step,{ ...body, ...extra },403);
    }
    return person.call("person-links/" + step,body,status);
  }
  const { round, deadline } = await strict(a,"start",{ peer:second.origin, account:a.user.id, companies:[left] });
  const visited = await strict(b,"visit",{ round, deadline, peer:first.origin });
  const { code } = await strict(a,"bind",{ round, ...visited });
  const id = visited.id as string;
  await strict(b,"read",{ id, code });
  const choice = { local:right, remote:left };
  expect((await strict(b,"confirm",{ id, account:b.user.id, other:a.user.id, companies:[choice] })).state).toBe("linked");
  const { claimToken } = await strict(b,"claim",{ id, ...choice },201);
  await strict(a,"redeem",{ id, local:left, remote:right, claimToken },201);
  const { notice } = await a.call("person-links/notices");
  await strict(a,"dismiss",{ event:notice.event });
  await strict(a,"cancel",{ id });
  expect((await strict(a,"unlink",{ id })).state).toBe("ended");
},60_000);

it("27-4i: no agent, key, assistant, Cloud sign-in or support login takes any step, reads the page or changes the key", async () => {
  const a = await login(first), b = await login(second);
  const left = await company(a), right = await company(b);
  const [agent] = await first.db.select().from(agents).where(eq(agents.companyId,left.companyId));
  const callers = await callersFor(a,{ companyId:left.companyId,agentId:agent!.id });
  const kept = async () => JSON.stringify([
    await first.db.select().from(personLinks).where(eq(personLinks.userId,a.user.id)).orderBy(personLinks.step),
    (await halves(a)).map(h => [h.id,h.endedReason,h.stopGeneration]),
    await first.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.userId,a.user.id)),
    await first.db.select().from(personLinkSigningKeys).orderBy(personLinkSigningKeys.slot),
  ]);
  const tried = new Map<string,number>();
  async function refused(path: string, body?: object) {
    const before = await kept();
    for (const [name,caller] of Object.entries(callers)) {
      const answer = await caller.act(path,body);
      expect([answer.status,answer.body.links,answer.body.notice],name + " at " + path).toEqual([name === "an assistant" ? 401 : 403,undefined,undefined]);
      if (body && name !== "an assistant") expect(answer.body.code,name + " at " + path).toBe("signed_in_person_required");
      tried.set(name,(tried.get(name) ?? 0) + 1);
    }
    expect(await kept(),path).toBe(before);
  }
  // Each time the same request then goes through from the person's own sign-in.
  async function own(step: string, body: object, status = 200) {
    await refused("person-links/" + step,body);
    return a.call("person-links/" + step,body,status);
  }
  for (const [name,caller] of Object.entries(callers)) expect(await caller.works(),name).toBe(200);
  // The server where the person begins.
  const { round, deadline } = await own("start",{ peer:second.origin,account:a.user.id,companies:[left.companyId] });
  const step = await b.call("person-links/visit",{ round,deadline,peer:first.origin });
  const { code } = await own("bind",{ round,...step });
  await b.call("person-links/read",{ id:step.id,code });
  const choice = { local:right.companyId,remote:left.companyId };
  await b.call("person-links/confirm",{ id:step.id,account:b.user.id,other:a.user.id,companies:[choice] });
  await refused("person-links");
  await refused("person-links/notices");
  const { claimToken } = await b.call("person-links/claim",{ id:step.id,...choice },201);
  await own("redeem",{ id:step.id,local:left.companyId,remote:right.companyId,claimToken },201);
  await own("dismiss",{ event:(await a.call("person-links/notices")).notice.event });
  expect((await own("unlink",{ id:step.id })).state).toBe("ended");
  await waitForUnlink(second,step.id);
  // The server where he comes to, with the last press.
  const back = await b.call("person-links/start",{ peer:first.origin,account:b.user.id,companies:[right.companyId] });
  const visited = await own("visit",{ ...back,peer:second.origin });
  const bound = await b.call("person-links/bind",{ round:back.round,...visited });
  await own("read",{ id:visited.id,code:bound.code });
  const mine = { local:left.companyId,remote:right.companyId };
  expect((await own("confirm",{ id:visited.id,account:a.user.id,other:b.user.id,companies:[mine] })).state).toBe("linked");
  await own("claim",{ id:visited.id,...mine },201);
  await own("cancel",{ id:visited.id });
  // An admin's own change of the key is in P19 and P35. Here it would change the key for every later case.
  for (const phase of ["begin","complete","emergency"]) await refused("person-links/rotate",{ step:phase });
  expect([...tried]).toEqual(Object.keys(callers).map(name => [name,15]));
  for (const [name,caller] of Object.entries(callers)) expect(await caller.works(),name).toBe(200);
},120_000);

it("27-4e: another live sign-in of the same login does not press in place of the one that opened the step", async () => {
  const a = await login(first), b = await login(second);
  const earlier = new Map(b.jar);
  const again = () => b.call("auth/sign-in/email",{ email:b.user.email, password:b.password });
  await again();
  const press = await waiting(a,b);
  const { sessionId } = await stored(second,press.id);
  const opened = (createdAt: Date) => second.db.update(authSessions).set({ createdAt }).where(eq(authSessions.id,sessionId!));
  const old = new Date(Date.now()-960_000);
  // The step's own cookie is there every time; only the sign-in differs.
  const wear = (jar: Map<string,string>) => { for (const [name,value] of jar) b.jar.set(name,value); };
  wear(earlier);
  await b.call("person-links/confirm",press,403);
  await opened(old);
  await b.call("person-links/confirm",press,403);
  await opened(new Date());
  await again();
  await b.call("person-links/confirm",press,403);
  expect((await stored(second,press.id)).state).toBe("preview");
  await opened(old);
  expect((await b.call("person-links/confirm",press)).state).toBe("linked");
  // Signing out ends the step's sign-in for good; a fresh one afterwards does not take it over.
  const c = await login(first), d = await login(second);
  const left = await waiting(c,d);
  await d.call("auth/sign-out",{});
  await d.call("auth/sign-in/email",{ email:d.user.email, password:d.password });
  await d.call("person-links/confirm",left,403);
  expect((await stored(second,left.id)).state).toBe("preview");
},60_000);

it("27-5 / P9: another login in the same browser and a proof from another browser are refused on each server", async () => {
  const a = await login(first), b = await login(second);
  const carry = (from: Browser, to: Browser, name: string) => to.jar.set("person-link-" + name,from.jar.get("person-link-" + name)!);
  const step = await visit(a,b);
  const x = await login(first);
  carry(a,x,step.round);
  await x.call("person-links/bind",step,403);
  const { code } = await a.call("person-links/bind",step);
  const y = await login(second);
  carry(b,y,step.id);
  await y.call("person-links/read",{ id:step.id, code },403);
  await b.call("person-links/read",{ id:step.id, code });
  await y.call("person-links/confirm",{ id:step.id, account:y.user.id, other:a.user.id, companies:[] },403);
  expect((await b.call("person-links/confirm",{ id:step.id, account:b.user.id, other:a.user.id, companies:[] })).state).toBe("linked");
  // The first server compares the proof that comes back with the one its own browser brought.
  const c = await login(first), d = await login(second);
  const crossed = await visit(c,d);
  const forged = await c.call("person-links/bind",{ ...crossed, challenge:sha256(secretText()) });
  await d.call("person-links/read",{ id:crossed.id, code:forged.code },403);
  for (const person of [c,d,x,y]) expect(await linksOf(person)).toEqual([]);
},60_000);

it("P4: a company unticked on the first server, or somebody else's on either, is not linked", async () => {
  const a = await login(first), b = await login(second), x = await login(first), y = await login(second);
  const ticked = (await company(a)).companyId, left = (await company(a)).companyId, right = (await company(b)).companyId;
  const theirs = (await company(x)).companyId, others = (await company(y)).companyId;
  const start = { peer:second.origin, account:a.user.id };
  await a.call("person-links/start",{ ...start, companies:[theirs] },403);
  const press = await waiting(a,b,[ticked]);
  await b.call("person-links/confirm",{ ...press, companies:[{ local:others, remote:ticked }] },403);
  expect((await b.call("person-links/confirm",{ ...press, companies:[{ local:right, remote:left }] })).state).toBe("failed");
  expect((await stored(first,press.id)).state).toBe("failed");
  expect([await linksOf(a),await linksOf(b)]).toEqual([[],[]]);
  const next = await waiting(a,b,[ticked]);
  expect((await b.call("person-links/confirm",{ ...next, companies:[{ local:right, remote:ticked }] })).state).toBe("linked");
},60_000);

it("P1 / 27-5: a company code from outside the round or after its end links nothing", async () => {
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId;
  const choice = { local:right, remote:left };
  const id = await selected(a,b,[left],[choice]);
  const redeem = (claimToken: string, status: number) => a.call("person-links/redeem",{ id, local:left, remote:right, claimToken },status);
  const none = async () => expect([(await halves(a)).length,(await halves(b)).length]).toEqual([0,0]);
  // A live code for the same two companies and logins, made without this round.
  const outside = secretText();
  await second.db.insert(primaryAgentAccountLinks).values({ companyId:right, userId:b.user.id, peerServer:first.origin,
    peerCompanyId:left, peerUserId:a.user.id, claimTokenHash:sha256(outside), claimExpiresAt:new Date(Date.now()+600_000) });
  await redeem(outside,403);
  await none();
  const { claimToken } = await b.call("person-links/claim",{ id, ...choice },201);
  const until = (site: Site, ms: number) => site.db.update(personLinks).set({ deadline:new Date(Date.now()+ms) }).where(eq(personLinks.id,id));
  for (const late of [second,first]) {
    await until(late,-1_000);
    await redeem(claimToken,403);
    await none();
    const person = late === first ? a : b;
    const own = late === first ? { local:left, remote:right } : choice;
    expect((await person.call("person-links/claim",{ id, ...own },403)).code).toBe("claim_invalid");
    await until(late,600_000);
  }
  await redeem(claimToken,201);
  expect([(await halves(a)).length,(await halves(b)).length]).toEqual([1,1]);
},60_000);

it("27-5: a company code meant for another account, company or server links nothing", async () => {
  const third = await start("127.0.0.3");
  listOf(first.origin,second.origin,third.origin);
  try {
    const a = await login(first), b = await login(second), x = await login(first), y = await login(third);
    const [left,leftToo] = [(await company(a)).companyId,(await company(a)).companyId];
    const [right,rightToo] = [(await company(b)).companyId,(await company(b)).companyId], far = (await company(y)).companyId;
    await company(x,left);
    const id = await selected(a,b,[left,leftToo],[left,leftToo].flatMap(remote => [right,rightToo].map(local => ({ local,remote }))));
    const elsewhere = await selected(a,y,[left],[{ local:far,remote:left }]);
    const { claimToken } = await b.call("person-links/claim",{ id,local:right,remote:left },201);
    const none = async () => expect((await Promise.all([a,b,x,y].map(halves))).flat()).toEqual([]);
    for (const [person,body] of [
      [x,{ id,local:left,remote:right }],            // another account
      [a,{ id,local:leftToo,remote:right }],         // another company here
      [a,{ id,local:left,remote:rightToo }],         // another company over there
      [a,{ id:elsewhere,local:left,remote:far }],    // another server
      [b,{ id,local:right,remote:left }],            // the server that gave the code
    ] as const) {
      const answer = await person.call("person-links/redeem",{ ...body,claimToken },0);
      expect(answer.status,JSON.stringify(body)).toBeGreaterThanOrEqual(400);
      await none();
    }
    await a.call("person-links/redeem",{ id,local:left,remote:right,claimToken },201);
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await third.close();
  }
},120_000);

it("27-1: links turned off in the middle of a round, on either server, stop it", async () => {
  const admins = { first:await adminAt(first), second:await adminAt(second) };
  const enabled = (at: "first"|"second", on: boolean) => adminRequest(admins[at],"PATCH","settings/experimental",{ enablePrimaryAgentLinks:on });
  const stopped = (at: "first"|"second", on: boolean) => adminRequest(admins[at],"PATCH","settings/general",{ primaryAgentLinksStopped:on });
  try {
    // Before the press on the later server.
    const a = await login(first), b = await login(second);
    const press = await waiting(a,b);
    await enabled("second",false);
    await b.call("person-links/confirm",press,403);
    await enabled("second",true);
    // Before the decision on the earlier one.
    await stopped("first",true);
    expect((await b.call("person-links/confirm",press)).state).toBe("failed");
    expect((await stored(first,press.id)).state).toBe("failed");
    await stopped("first",false);
    // Between the press and its delivery.
    const c = await login(first), d = await login(second);
    const later = await waiting(c,d);
    await offline(first,async () => {
      expect((await d.call("person-links/confirm",later)).state).toBe("waiting");
      await stopped("second",true);
    });
    const calls: string[] = [];
    const observe = (req: import("node:http").IncomingMessage) => { calls.push(req.url!.split("/").at(-1)!); };
    first.http.on("request",observe);
    try { await expect.poll(() => calls.includes("status"),{ timeout:30_000 }).toBe(true); }
    finally { first.http.off("request",observe); }
    expect(calls).not.toContain("finish");
    expect([(await stored(first,later.id)).state,(await stored(second,later.id)).state]).toEqual(["preview","waiting"]);
    await stopped("second",false);
    await expect.poll(async () => [(await stored(first,later.id)).state,(await stored(second,later.id)).state],
      { timeout:30_000 }).toEqual(["linked","linked"]);
  } finally {
    for (const at of ["first","second"] as const) { await enabled(at,true); await stopped(at,false); }
  }
},120_000);

it("27-8 / 27-11: a listed server learns only this server's address first; its old, misdirected and unrelated words change nothing", async () => {
  const other = await keyServer();
  listOf(first.origin,second.origin,other.origin);
  try {
    const a = await login(first);
    const { companyId } = await company(a);
    const start = { peer:other.origin, account:a.user.id, companies:[companyId] };
    // The first call, with the answer that this server is not on the other list.
    other.reply = () => ({ approved:false });
    await a.call("person-links/start",start,403);
    expect(other.calls.map(call => call.request)).toEqual([{ kind:"approval" }]);
    expect(Object.keys(other.calls[0]!).sort()).toEqual(["at","from","key","kid","nonce","purpose","request","to"]);
    expect([other.calls[0]!.from,other.calls[0]!.to]).toEqual([first.origin,other.origin]);
    // A call counts for 60 seconds, at the address it names.
    const say = (request: Record<string,unknown>, more: { at?: number; addressed?: string } = {}) =>
      signedCall(first,other.origin,{ signer:other.signer, request, ...more });
    const ask = { kind:"approval" };
    expect((await say(ask,{ at:Date.now()-30_000 })).status).toBe(200);
    for (const at of [-90_000,90_000]) expect((await say(ask,{ at:Date.now()+at })).status).toBe(403);
    expect((await say(ask,{ addressed:second.origin })).status).toBe(403);
    // A whole round, decided here; then its answers about another link.
    const id = randomUUID(), account = { id:randomUUID(), name:"Made up", email:"made-up@example.test" };
    let answer: { id:string; state:string } | undefined;
    other.reply = request => request.kind === "approval" ? { approved:true } : request.kind === "status" ? answer : undefined;
    const { round } = await a.call("person-links/start",start);
    const cookie = secretText();
    const { code } = await a.call("person-links/bind",{ round, id, challenge:sha256(cookie) });
    expect((await say({ kind:"read", id, round, code, cookie })).body.account.id).toBe(a.user.id);
    expect((await say({ kind:"finish", id, account, other:a.user.id, companies:[] })).body).toEqual({ id, state:"decided" });
    answer = { id:randomUUID(), state:"ended" };
    const asked = () => other.calls.filter(call => call.request.kind === "status").length;
    await expect.poll(asked,{ timeout:45_000 }).toBeGreaterThan(1);
    expect((await linksOf(a)).map(link => [link.id,link.state])).toEqual([[id,"waiting"]]);
    answer = { id, state:"confirmed" };
    await expect.poll(async () => (await linksOf(a)).map(link => [link.id,link.state]),{ timeout:30_000 }).toEqual([[id,"linked"]]);
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await other.close();
  }
},120_000);

it("27-4m: a request log line of the page or the exchange names no code, login, company or server", async () => {
  const from = [first.log.length,second.log.length] as const;
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId;
  const { round, deadline } = await a.call("person-links/start",{ peer:second.origin, account:a.user.id, companies:[left] });
  const step = await b.call("person-links/visit",{ round, deadline, peer:first.origin });
  const { code } = await a.call("person-links/bind",{ round, ...step });
  await b.call("person-links/read",{ id:step.id, code });
  const choice = { local:right, remote:left };
  await b.call("person-links/confirm",{ id:step.id, account:b.user.id, other:a.user.id, companies:[choice] });
  const { claimToken } = await b.call("person-links/claim",{ id:step.id, ...choice },201);
  await a.call("person-links/redeem",{ id:step.id, local:left, remote:right, claimToken },201);
  // Refused ones too: their bodies carry the same values.
  await b.call("person-links/read",{ id:step.id, code },403);
  await a.call("person-links/start",{ peer:second.origin, account:a.user.id, companies:[left] },403);
  await a.call("person-links/redeem",{ id:step.id, local:left, remote:right, claimToken, name:a.user.email },403);
  const wrong = await makeRequest(second,first,{ kind:"unlink", id:step.id });
  expect((await wrong("status")).status).toBe(403);
  const lines = [...first.log.slice(from[0]),...second.log.slice(from[1])].filter(line => line.includes("person-links"));
  const about = lines.map(line => JSON.parse(line));
  expect(about.filter(line => line.res.statusCode === 403).length).toBe(4);
  expect(about.some(line => line.res.statusCode === 200)).toBe(true);
  for (const line of about) {
    expect([Object.keys(line.req).sort(),line.req.url]).toEqual([["id","method","url"],"/api/person-links"]);
  }
  const cookies = [...a.jar,...b.jar].map(([,value]) => value).filter(Boolean);
  for (const value of [code,claimToken,round,step.id,step.challenge,a.user.id,b.user.id,a.user.email,b.user.email,left,right,
    first.origin,second.origin,new URL(first.origin).host,new URL(second.origin).host,...cookies]) {
    expect(lines.filter(line => line.includes(value)).length).toBe(0);
  }
},60_000);

it("P35: an emergency change works whatever is left of the old key", async () => {
  const site = await start("127.0.0.7");
  try {
    const admin = await adminAt(site);
    const rotate = async (step: string) => (await admin.call("person-links/rotate",{ step })).rotated;
    const active = eq(personLinkSigningKeys.slot,"active");
    const keys = () => site.db.select().from(personLinkSigningKeys);
    const other = newKey().key;
    const damage = {
      missing:() => site.db.delete(personLinkSigningKeys).where(active),
      "public half":() => site.db.update(personLinkSigningKeys).set({ publicJwk:{ ...other } }).where(active),
      "no public half":() => site.db.update(personLinkSigningKeys).set({ publicJwk:{} }).where(active),
      id:() => site.db.update(personLinkSigningKeys).set({ keyId:other.kid }).where(active),
      "private half":() => site.db.update(personLinkSigningKeys).set({ privateKeyMaterial:{} }).where(active),
      "prepared key too":async () => {
        expect(await rotate("begin")).toBe(true);
        await site.db.update(personLinkSigningKeys).set({ publicJwk:{} });
      },
    };
    for (const [name,apply] of Object.entries(damage)) {
      const response = await fetch(site.origin + "/api/person-links/exchange/key");
      const old = (await response.json()).kid;
      await apply();
      expect(await rotate("emergency"),name).toBe(true);
      const { kid } = await (await fetch(site.origin + "/api/person-links/exchange/key")).json();
      expect(kid === old || kid === other.kid,name).toBe(false);
      expect((await keys()).map(row => [row.slot,row.keyId === kid]),name).toEqual([["active",true]]);
    }
    await selected(await login(site),await login(second),[],[]);
  } finally { await site.close(); }
},120_000);

it("P35: a prepared key that this server cannot open, or whose halves differ, never replaces the one in use", async () => {
  const site = await start("127.0.0.8");
  const master = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  try {
    const admin = await adminAt(site);
    const rotate = async (step: string) => (await admin.call("person-links/rotate",{ step })).rotated;
    const works = async () => { await selected(await login(site),await login(second),[],[]); };
    await works();
    const slot = async (name: string) => (await site.db.select().from(personLinkSigningKeys).where(eq(personLinkSigningKeys.slot,name)))[0]!;
    const pin = async () => (await second.db.select().from(personLinkPins).where(eq(personLinkPins.peer,site.origin)))[0]!;
    const used = await slot("active");
    async function refused(name: string) {
      expect(await rotate("complete"),name).toBe(false);
      expect((await slot("active")).keyId === used.keyId,name).toBe(true);
      expect([(await pin()).keyId === used.keyId,(await pin()).successor],name).toEqual([true,null]);
      await works();
    }
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
    try { expect(await rotate("begin")).toBe(true); }
    finally { process.env.PAPERCLIP_SECRETS_MASTER_KEY = master; }
    await refused("another master key");
    const next = eq(personLinkSigningKeys.slot,"next");
    await site.db.update(personLinkSigningKeys).set({ privateKeyMaterial:used.privateKeyMaterial }).where(next);
    await refused("another private half");
    await site.db.update(personLinkSigningKeys).set({ publicJwk:{ ...newKey().key } }).where(next);
    await refused("another public half");
    await site.db.delete(personLinkSigningKeys).where(next);
    expect([await rotate("begin"),await rotate("complete")]).toEqual([true,true]);
    expect((await slot("active")).keyId === used.keyId).toBe(false);
    await works();
  } finally { await site.close(); }
},120_000);

it("P36: the answers between servers carry no Server-Timing header; the page's own answers keep it", async () => {
  const answers: { path:string; timing:unknown }[] = [];
  function observe(req: import("node:http").IncomingMessage, res: import("node:http").ServerResponse) {
    const path = req.url!;
    res.once("finish",() => answers.push({ path, timing:res.getHeader("server-timing") }));
  }
  first.http.prependListener("request",observe);
  try {
    const a = await login(first), b = await login(second);
    await selected(a,b,[],[]);
    await selected(await login(second),await login(first),[],[]);
    const post = (path: string, body: string, type = "application/json") => fetch(first.origin + path,{ method:"POST", headers:{ "content-type":type }, body });
    const root = "/api/person-links/exchange/";
    const refused = [
      await post(root + "approval","{}"), await post("/API/Person-Links/Exchange/approval","{}"), await post(root + "unknown","{}"),
      await post(root + "approval","{" + " ".repeat(128 * 1024)), await post(root + "approval","{}","text/plain"), await post(root + "approval","{"),
    ];
    expect(refused.map(response => response.status)).toEqual([403,403,403,413,415,400]);
    for (const response of refused) expect(response.headers.has("server-timing")).toBe(false);
  } finally { first.http.off("request",observe); }
  const exchange = answers.filter(({ path }) => /^\/api\/person-links\/exchange\//i.test(path));
  const page = answers.filter(answer => !exchange.includes(answer));
  for (const kind of ["key","approval","read","finish","status"]) expect(exchange.some(({ path }) => path.endsWith("/" + kind)),kind).toBe(true);
  expect(exchange.filter(({ timing }) => timing !== undefined)).toEqual([]);
  expect(page.length).toBeGreaterThan(4);
  for (const { timing } of page) expect(String(timing)).toContain("paperclip_api;dur=");
},60_000);

it("P42: a sign-in without a password isn't fresh", async () => {
  const keys = { PAPERCLIP_WORKSPACE_HANDOFF_KEY:secretText(), PAPERCLIP_EXECUTION_WORKSPACE_ID:randomUUID(), PAPERCLIP_EXECUTION_WORKSPACE_COMPANY_ID:randomUUID() };
  Object.assign(process.env,keys);
  let copy: Site | undefined;
  try {
    copy = await start("127.0.0.4");
    const a = await login(copy), companyId = keys.PAPERCLIP_EXECUTION_WORKSPACE_COMPANY_ID;
    await copy.db.insert(companies).values({ id:companyId, name:"Test", issuePrefix:"E" + companyId.replaceAll("-","") });
    await company(a,companyId);
    const { ticket } = issueWorkspaceHandoffTicket({ key:keys.PAPERCLIP_WORKSPACE_HANDOFF_KEY, userId:a.user.id, email:a.user.email, companyId,
      executionWorkspaceId:keys.PAPERCLIP_EXECUTION_WORKSPACE_ID, instanceId:resolvePaperclipInstanceId(), origin:copy.origin, issuerInstanceId:"test" });
    const answer = await fetch(buildWorkspaceHandoffExchangeUrl({ origin:copy.origin, ticket }),{ redirect:"manual" });
    const handed = { cookie:answer.headers.getSetCookie().map(line => line.split(";")[0]).join("; ") };
    expect((await fetch(copy.origin + "/api/auth/get-session",{ headers:handed }).then(r => r.json())).user.id).toBe(a.user.id);
    const typed = { cookie:[...a.jar].map(pair => pair.join("=")).join("; ") };
    const wanted = { peer:second.origin, account:a.user.id, companies:[] };
    for (const headers of [typed,handed]) {
      const page = await fetch(copy.origin + "/api/person-links",{ headers });
      expect([page.status,Object.keys(await page.json())]).toEqual([403,["error"]]);
      const press = await fetch(copy.origin + "/api/person-links/start",{ method:"POST", body:JSON.stringify(wanted),
        headers:{ ...headers, origin:copy.origin, "content-type":"application/json" } });
      expect(press.status).toBe(403);
    }
    expect(await copy.db.select().from(personLinks)).toEqual([]);
    // The same password sign-in, on a server that takes no other kind.
    for (const name of Object.keys(keys)) delete process.env[name];
    expect((await a.call("person-links")).fresh).toBe(true);
    await a.call("person-links/start",wanted);
  } finally {
    for (const name of Object.keys(keys)) delete process.env[name];
    await copy?.close();
  }
},120_000);

it("P40: at most 64 companies in one round, at each step", async () => {
  const a = await login(first), b = await login(second);
  const made = Array.from({ length:65 },(_, n) => ({ id:randomUUID(), name:"Test " + n }));
  await first.db.insert(companies).values(made.map(c => ({ ...c, issuePrefix:"E" + c.id.replaceAll("-","") })));
  await first.db.insert(companyMemberships).values(made.map(c => ({ companyId:c.id, principalType:"user", principalId:a.user.id, membershipRole:"operator", status:"active" })));
  const ids = made.map(c => c.id), mine = ids.slice(0,64), right = [(await company(b)).companyId,(await company(b)).companyId] as const;
  await a.call("person-links/start",{ peer:second.origin, account:a.user.id, companies:ids },403);
  const press = await waiting(a,b,mine);
  const choices = [...mine.map(remote => ({ local:right[0], remote })),{ local:right[1], remote:mine[0]! }];
  await b.call("person-links/confirm",{ ...press, companies:choices },403);
  expect((await b.call("person-links/confirm",{ ...press, companies:choices.slice(1) })).state).toBe("linked");
  // The same count in the call between two servers.
  const other = await keyServer();
  other.reply = request => request.kind === "approval" ? { approved:true } : undefined;
  try {
    const c = await login(first), said = await saidBy(other,c);
    const pairs = (n: number) => Array.from({ length:n },() => ({ local:randomUUID(), remote:randomUUID() }));
    expect((await said.finish({ companies:pairs(65) })).status).toBe(403);
    expect((await stored(first,said.id)).state).toBe("preview");
    // One that fits is read. It names companies that were not ticked here, so the link fails.
    expect((await said.finish({ companies:pairs(64) })).body).toEqual({ id:said.id, state:"failed" });
  } finally { await other.close(); }
},60_000);

// A round that `person` starts with a server made up here, up to the read of the press.
async function saidBy(other: Awaited<ReturnType<typeof keyServer>>, person: Browser, companies: string[] = []) {
  const id = randomUUID(), cookie = secretText(), account = { id:randomUUID(), name:"Made up", email:"made-up@example.test" };
  const say = (request: Record<string,unknown>) => signedCall(person.site,other.origin,{ signer:other.signer, request });
  const { round } = await person.call("person-links/start",{ peer:other.origin, account:person.user.id, companies });
  const { code } = await person.call("person-links/bind",{ round, id, challenge:sha256(cookie) });
  expect((await say({ kind:"read", id, round, code, cookie })).body.account.id).toBe(person.user.id);
  return { id, say, finish:(more: object = {}) => say({ kind:"finish", id, account, other:person.user.id, companies:[], ...more }) };
}

it("P43: a press or a decision that names another account than the step's changes nothing", async () => {
  const a = await login(first), b = await login(second), press = await waiting(a,b);
  await b.call("person-links/confirm",{ ...press, other:(await login(first)).user.id },403);
  expect([(await stored(first,press.id)).state,(await stored(second,press.id)).state]).toEqual(["preview","preview"]);
  const other = await keyServer();
  other.reply = request => request.kind === "approval" ? { approved:true } : undefined;
  try {
    const said = await saidBy(other,a);
    expect((await said.finish({ other:b.user.id })).status).toBe(403);
    expect((await stored(first,said.id)).state).toBe("preview");
    // Nothing is taken from a server whose key has changed, until an operator renews the trust.
    const marked = (changedAt: Date | null) => first.db.update(personLinkPins).set({ changedAt }).where(eq(personLinkPins.peer,other.origin));
    await marked(new Date());
    expect((await said.finish()).status).toBe(403);
    expect((await stored(first,said.id)).state).toBe("preview");
    await marked(null);
    expect((await said.finish()).body).toEqual({ id:said.id, state:"decided" });
  } finally { await other.close(); }
},60_000);

it("P43: a new sign-in needs the step's cookie for the later press, and a company code the sign-in that pressed", async () => {
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId, choice = { local:right, remote:left };
  const again = () => b.call("auth/sign-in/email",{ email:b.user.email, password:b.password });
  const press = { ...await waiting(a,b,[left]), companies:[choice] }, name = "person-link-" + press.id, proof = b.jar.get(name)!;
  await age(b);
  await again();
  b.jar.delete(name);
  await b.call("person-links/confirm",press,403);
  b.jar.set(name,proof);
  expect((await b.call("person-links/confirm",press)).state).toBe("linked");
  const pressed = new Map(b.jar);
  await again();
  expect(b.jar.get(name)).toBe(proof);
  expect((await b.call("person-links/claim",{ id:press.id, ...choice },403)).code).toBe("claim_invalid");
  for (const [key,value] of pressed) b.jar.set(key,value);
  await b.call("person-links/claim",{ id:press.id, ...choice },201);
},60_000);

it("P47: an Unlink whose answer was lost is settled, and gives its place back, after the other server has cleared its ended step", async () => {
  for (const [near,far] of [[first,second],[second,first]] as const) {
    const a = await login(near), b = await login(far), id = await selected(a,b,[],[]);
    // The other server ends its side, but the line breaks before its answer is through.
    let lost = 0;
    const cut = (req: import("node:http").IncomingMessage, res: import("node:http").ServerResponse) => {
      if (req.url?.endsWith("/exchange/unlink")) res.end = () => { lost++; req.socket.destroy(); return res; };
    };
    far.http.prependListener("request",cut);
    try {
      await a.call("person-links/unlink",{ id });
      await waitForUnlink(far,id);
      await expect.poll(() => lost,{ timeout:15_000 }).toBeGreaterThan(0);
    } finally { far.http.off("request",cut); }
    expect((await stored(near,id)).pending).toBe("unlink");
    const next = (status: number) => a.call("person-links/start",{ peer:far.origin,account:a.user.id,companies:[] },status);
    for (let n = 0; n < 19; n++) await next(200);
    await next(403);
    // A day later the other server clears ended steps.
    const old = new Date(Date.now()-2*86_400_000);
    await far.db.update(personLinks).set({ dueAt:old,updatedAt:old }).where(eq(personLinks.id,id));
    await far.restart();
    await expect.poll(async () => !!await stored(far,id),{ timeout:45_000 }).toBe(false);
    await near.db.update(personLinks).set({ dueAt:old }).where(eq(personLinks.id,id));
    await near.restart();
    await expect.poll(async () => (await stored(near,id)).pending,{ timeout:45_000 }).toBeNull();
    await next(200);
  }
},240_000);

it("P47: a link that can't be ended now is never called ended, and the Unlink stays open until it is", async () => {
  const {a,b,id} = await linkedAccounts();
  const mine = async () => [(await linksOf(b)).map(link => [link.id,link.state]),(await halves(b)).map(h => h.endedReason)];
  const before = await mine();
  expect(before).toEqual([[[id,"linked"]],[null]]);
  // The other server's database refuses to end this one, as it would in any failure there.
  await second.db.execute(sql`create function keep_open() returns trigger language plpgsql as $$ begin raise exception 'kept open'; end $$`);
  await second.db.execute(sql.raw(`create trigger keep_open before update on person_links for each row when (new.id = '${id}' and new.state = 'ended') execute function keep_open()`));
  try {
    await a.call("person-links/unlink",{ id });
    expect(await (await makeRequest(first,second,{ kind:"unlink",id }))()).toEqual({ status:403,state:undefined,fields:["error"] });
    expect([await mine(),(await stored(first,id)).pending]).toEqual([before,"unlink"]);
  } finally {
    await second.db.execute(sql`drop trigger keep_open on person_links`);
    await second.db.execute(sql`drop function keep_open()`);
  }
  await first.db.update(personLinks).set({ dueAt:new Date(Date.now()-1_000) }).where(eq(personLinks.id,id));
  await first.restart();
  await expect.poll(async () => (await stored(first,id)).pending,{ timeout:45_000 }).toBeNull();
  expect(await mine()).toEqual([[],["account_unlinked"]]);
},120_000);

it("P47: a listed server gets the same words for a link that ended, was never there or is another server's; that one stays, with one entry that names nobody", async () => {
  const other = await keyServer(), further = await keyServer();
  other.reply = request => request.kind === "approval" ? { approved:true } : undefined;
  listOf(first.origin,second.origin,other.origin,further.origin);
  try {
    const a = await login(first), b = await login(second), c = await login(first);
    const theirs = await selected(a,b,[],[]), said = await saidBy(other,c);
    expect((await said.finish()).body).toEqual({ id:said.id,state:"decided" });
    const kept = async () => [await stored(first,theirs),await stored(second,theirs)], before = await kept();
    const ask = async (id: string, kind = "unlink", more: object = {}) => {
      const { answer } = await said.say({ kind,id,...more });
      return answer.replaceAll(id,"ID");
    };
    const open = await ask(said.id);
    expect((await stored(first,said.id)).state).toBe("ended");
    const gone = randomUUID(), ended = await ask(said.id), never = await ask(gone);
    const entries = async () => (await first.db.select({ id:personLinkAudit.id,peerHash:personLinkAudit.peerHash,actor:personLinkAudit.actor,state:personLinkAudit.state,
      userId:personLinkAudit.userId,step:personLinkAudit.step,sessionHash:personLinkAudit.sessionHash }).from(personLinkAudit)
      .where(eq(personLinkAudit.state,"foreign_unlink")).orderBy(personLinkAudit.at)).filter(entry => [theirs,said.id,gone].includes(entry.id!));
    const notices = async () => Promise.all([a,b].map(async who => (await who.call("person-links/notices")).notice)), told = await notices();
    expect([await entries(),told.map(notice => notice.state)]).toEqual([[],["linked","linked"]]);
    // Several at once, then once more, and another listed server.
    const [foreign,...more] = await Promise.all(Array.from({ length:5 },() => ask(theirs)));
    expect([...more,await ask(theirs)]).toEqual(Array(5).fill(foreign));
    expect((await signedCall(first,further.origin,{ signer:further.signer,request:{ kind:"unlink",id:theirs } })).body).toEqual({ id:theirs,state:"ended" });
    expect(ended).toBe('200 ' + ended.split(" ")[1] + ' {"id":"ID","state":"ended"}');
    expect([open,never,foreign]).toEqual([ended,ended,ended]);
    expect(await kept()).toEqual(before);
    // One entry for each asking server, without a person. So the two owners hear nothing of it.
    expect(await entries()).toEqual([other,further].map(({ origin }) => ({ id:theirs,peerHash:sha256(origin),actor:"peer",state:"foreign_unlink",userId:null,step:null,sessionHash:null })));
    expect(await notices()).toEqual(told);
    // For anything but ending, an ID that isn't there stays refused, and so does a server without a place on the list or its own key.
    for (const id of [gone,theirs]) for (const [kind,more] of [["status",{ state:"ended" }],["cancel",{}],
      ["read",{ round:randomUUID(),code:secretText(),cookie:secretText() }],
      ["finish",{ account:{ id:randomUUID(),name:"Made up",email:"made-up@example.test" },other:a.user.id,companies:[] }]] as const) {
      expect((await ask(id,kind,more)).slice(0,3),kind).toBe("403");
    }
    expect((await signedCall(first,other.origin,{ request:{ kind:"unlink",id:gone } })).status).toBe(403);
    listOf(first.origin,second.origin);
    expect((await said.say({ kind:"unlink",id:gone })).status).toBe(403);
    expect(await kept()).toEqual(before);
  } finally {
    delete process.env.PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS;
    await Promise.all([other.close(),further.close()]);
  }
},120_000);

it("P47: an Unlink with the ID of an open company link gets the words for an ID that was never there; the link stays open and works", async () => {
  const {a,b,left,right} = await linkedAccounts();
  // What the two persons see of it: the page, its notice, and the company's own list.
  const seen = async () => Promise.all(([[a,left],[b,right]] as const).map(async ([who,companyId]) => ({
    accounts:(await who.call("person-links")).links, notice:(await who.call("person-links/notices")).notice,
    companies:(await who.call("companies/" + companyId + "/primary-agent-links/me")).links, rows:await halves(who) })));
  const before = await seen();
  expect(before.map(({ accounts,notice,companies,rows }) => [accounts.map((link:{ state:string; companies:{ linked:boolean }[] }) => [link.state,link.companies.map(one => one.linked)]),
    notice.state,companies.length,companies[0].stoppedBy,rows.map(half => half.endedReason)])).toEqual(Array(2).fill([[["linked",[true]]],"linked",1,null,[null]]));
  for (const [asking,asked] of [[a,b],[b,a]] as const) {
    const { site } = asked, [half] = await halves(asked), gone = randomUUID();
    expect(half!.peerServer).toBe(asking.site.origin);
    const entries = () => site.db.select().from(personLinkAudit).where(or(inArray(personLinkAudit.id,[half!.id,gone]),
      inArray(personLinkAudit.userId,[a.user.id,b.user.id]))).orderBy(personLinkAudit.event);
    const noted = await entries();
    const ask = async (id: string) => {
      const call = await makeRequest(asking.site,site,{ kind:"unlink",id }), from = site.log.length;
      const { words } = await call("unlink",true);
      // One line in the request log for the call, and nothing there names the ID.
      const lines = () => site.log.slice(from);
      await expect.poll(() => lines().map(line => JSON.parse(line)).map(({ req,res }) => [req.method,req.url,res.statusCode])).toEqual([["POST","/api/person-links",200]]);
      expect(lines().filter(line => line.includes(id))).toEqual([]);
      return words!.replaceAll(id,"ID");
    };
    const open = await ask(half!.id), never = await ask(gone);
    expect(open).toBe(never);
    expect(open).toBe("200 " + open.split(" ")[1] + ' {"id":"ID","state":"ended"}');
    expect(await entries()).toEqual(noted);
  }
  expect(await seen()).toEqual(before);
  expect([(await (await sender(a))("Still open")).state,(await (await sender(b))("Here too")).state]).toEqual(["delivered","delivered"]);
  expect([await thread(b,"Still open"),await thread(a,"Here too")]).toEqual([1,1]);
},60_000);

it("delivers a message once when the answer that made its link was lost after the hello, and the agent sends it again", async () => {
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId;
  const proof = await authorize(a,b,left,right), words = "Which day suits you?";
  // The other server has said hello: both sides are open. Only now, before its answer to the code is lost, the agent sends.
  let send!: Awaited<ReturnType<typeof sender>>, sent: Awaited<ReturnType<typeof send>> | undefined;
  const cut = (req: import("node:http").IncomingMessage, res: import("node:http").ServerResponse) => {
    const statement = req.headers["paperclip-primary-agent-link-assertion"];
    if (sent || typeof statement !== "string" || JSON.parse(Buffer.from(statement.split(".")[1]!,"base64url").toString()).kind !== "account_link") return;
    res.end = () => {
      void (async () => { send = await sender(a); sent = await send(words); })().finally(() => req.socket.destroy());
      return res;
    };
  };
  second.http.prependListener("request",cut);
  let made: { status: number };
  try { made = await a.call("person-links/redeem",proof,0); } finally { second.http.off("request",cut); }
  expect([sent?.status,sent?.state]).toEqual([201,"delivered"]);
  if (made.status !== 201) {
    const { claimToken } = await b.call("person-links/claim",{ id:proof.id,local:right,remote:left },201);
    await a.call("person-links/redeem",{ ...proof,claimToken },0);
  }
  // The same run says it again, as an agent does that got no answer.
  const again = await send(words);
  expect([again.status,again.state,again.messageId,again.replayed]).toEqual([200,"delivered",sent!.messageId,true]);
  expect(await thread(b,words)).toBe(1);
  const [there] = await halves(b);
  expect((await second.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId,there!.primaryAgentId!),
    sql`${agentWakeupRequests.payload}->>'linkId' is not null`))).length).toBe(1);
},90_000);

/** What the page's list says about the one account link: may this sign-in finish it, and does the link of its companies stand? */
async function standing(person: Browser, cookie?: string) {
  const response = cookie && await fetch(person.site.origin + "/api/person-links",{ headers:{ cookie } });
  const { links:[link] } = response ? await response.json() : await person.call("person-links");
  return [link.state,link.canFinish,link.companies.map((c: { linked: boolean }) => c.linked)];
}

it("P45: an account link that was confirmed late says which companies are left, and either server can link them", async () => {
  for (const claimsOnTheLater of [true,false]) {
    const a = await login(first), b = await login(second);
    const left = (await company(a)).companyId, right = (await company(b)).companyId;
    const press = await waiting(a,b,[left]);
    press.companies.push({ local:right,remote:left });
    await offline(first,async () => {
      expect((await b.call("person-links/confirm",press)).state).toBe("waiting");
    });
    expect((await standing(b))[1]).toBe(false);
    await expect.poll(async () => [(await stored(first,press.id)).state,(await stored(second,press.id)).state],
      { timeout:60_000 }).toEqual(["linked","linked"]);
    for (const person of [a,b]) {
      expect(await standing(person)).toEqual(["linked",true,[false]]);
      const again = await fetch(person.site.origin + "/api/auth/sign-in/email",{ method:"POST",
        headers:{ origin:person.site.origin,"content-type":"application/json" },body:JSON.stringify({ email:person.user.email,password:person.password }) });
      const other = again.headers.getSetCookie().map(line => line.split(";")[0]).join("; ");
      expect(await standing(person,other)).toEqual(["linked",false,[false]]);
    }
    const [gives,uses] = claimsOnTheLater ? [b,a] : [a,b];
    const [here,there] = claimsOnTheLater ? [right,left] : [left,right];
    const { claimToken } = await gives.call("person-links/claim",{ id:press.id,local:here,remote:there },201);
    await uses.call("person-links/redeem",{ id:press.id,local:there,remote:here,claimToken },201);
    for (const person of [a,b]) {
      expect(await standing(person)).toEqual(["linked",true,[true]]);
      const [half] = await halves(person);
      expect(half!.confirmedGeneration).toBe(half!.stopGeneration);
    }
    expect((await (await sender(a))("After a late answer")).state).toBe("delivered");
    expect(await thread(b,"After a late answer")).toBe(1);
  }
},180_000);

it("P45: a company link whose answer never came, or that ended, doesn't count; a stopped one does; after the round only Unlink helps", async () => {
  const a = await login(first), b = await login(second);
  const left = (await company(a)).companyId, right = (await company(b)).companyId;
  const proof = await authorize(a,b,left,right);
  await offline(second,async () => { await a.call("person-links/redeem",proof,502); });
  // The ID of the half that was taken away again is still in the selection.
  expect([(await halves(a)).length,!!(await stored(first,proof.id)).selection[0]!.linkId]).toEqual([0,true]);
  expect(await standing(a)).toEqual(["linked",true,[false]]);
  const { claimToken } = await b.call("person-links/claim",{ id:proof.id,local:right,remote:left },201);
  await a.call("person-links/redeem",{ ...proof,claimToken },201);
  expect([await standing(a),await standing(b)]).toEqual([["linked",true,[true]],["linked",true,[true]]]);
  const [half] = await halves(a);
  await a.call("companies/" + left + "/primary-agent-links/me/" + half!.id + "/stop",{});
  expect(await standing(a)).toEqual(["linked",true,[true]]);
  await first.db.update(primaryAgentLinks).set({ endedAt:new Date(),endedReason:"primary_agent_replaced" }).where(eq(primaryAgentLinks.id,half!.id));
  expect(await standing(a)).toEqual(["linked",true,[false]]);
  await expire(first,proof.id);
  expect(await standing(a)).toEqual(["linked",false,[false]]);
  await a.call("person-links/claim",{ id:proof.id,local:left,remote:right },403);
  await unlink(a,b,proof.id);
  await a.call("person-links/redeem",await authorize(a,b,left,right),200);
  expect(await standing(a)).toEqual(["linked",true,[true]]);
},120_000);

it("P48: after Unlink and a new round, both servers name a company whose code was taken but whose answer was lost, and either one can finish it", async () => {
  for (const codeFromTheLater of [true,false]) for (const finishedWhereTheCodeCameFrom of [true,false]) {
    const {a,b,left,right,id} = await linkedAccounts();
    await unlink(a,b,id);
    const round = await selected(a,b,[left],[{ local:right,remote:left }]);
    const mine = { local:left,remote:right }, theirs = { local:right,remote:left };
    const sides = { a:{ person:a,choice:mine }, b:{ person:b,choice:theirs } };
    const [gives,uses] = codeFromTheLater ? [sides.b,sides.a] : [sides.a,sides.b];
    const bring = async (from: typeof gives, to: typeof gives, status: number) => {
      const { claimToken } = await from.person.call("person-links/claim",{ id:round,...from.choice },201);
      await to.person.call("person-links/redeem",{ id:round,...to.choice,claimToken },status);
    };
    const cut = loseAnswers(gives.person.site,"account_link");
    try { await bring(gives,uses,502); } finally { cut.off(); }
    expect(cut.lost()).toBe(1);
    // The one that gave the code has made its half again, the other one hasn't. Neither may call that linked.
    expect([(await halves(gives.person)).map(h => h.endedReason),(await halves(uses.person)).map(h => h.endedReason)]).toEqual([[null],["account_unlinked"]]);
    expect([await standing(a),await standing(b)]).toEqual([["linked",true,[false]],["linked",true,[false]]]);
    for (const site of [first,second]) await expire(site,round);
    expect([await standing(a),await standing(b)]).toEqual([["linked",false,[false]],["linked",false,[false]]]);
    for (const site of [first,second]) await site.db.update(personLinks).set({ deadline:new Date(Date.now()+600_000) }).where(eq(personLinks.id,round));
    await bring(...(finishedWhereTheCodeCameFrom ? [gives,uses] as const : [uses,gives] as const),200);
    expect([await standing(a),await standing(b)]).toEqual([["linked",true,[true]],["linked",true,[true]]]);
    expect((await (await sender(a))("After a lost code")).state).toBe("delivered");
    expect(await thread(b,"After a lost code")).toBe(1);
  }
},180_000);

it("P48: a company link that carries an earlier Stop counts as linked on both servers, with the same or another account, from either side", async () => {
  for (const stoppedOnTheFirst of [true,false]) for (const another of [false,true]) for (const codeFromTheLater of [true,false]) {
    const {a,b,left,right,id} = await linkedAccounts();
    const [who,own] = stoppedOnTheFirst ? [a,left] : [b,right];
    const route = "companies/" + own + "/primary-agent-links/me";
    await who.call(route + "/" + (await halves(who))[0]!.id + "/stop",{});
    await unlink(a,b,id);
    // The other person is new on the server where nothing was stopped.
    const c = !another ? a : stoppedOnTheFirst ? a : await login(first), d = !another ? b : stoppedOnTheFirst ? await login(second) : b;
    if (another) await (stoppedOnTheFirst ? company(d,right) : company(c,left));
    const round = await selected(c,d,[left],[{ local:right,remote:left }]);
    const mine = { local:left,remote:right }, theirs = { local:right,remote:left };
    const { claimToken } = codeFromTheLater ? await d.call("person-links/claim",{ id:round,...theirs },201) : await c.call("person-links/claim",{ id:round,...mine },201);
    const made = codeFromTheLater ? await c.call("person-links/redeem",{ id:round,...mine,claimToken },0) : await d.call("person-links/redeem",{ id:round,...theirs,claimToken },0);
    const which = JSON.stringify({ stoppedOnTheFirst,another,codeFromTheLater });
    expect([200,201],which).toContain(made.status);
    expect([await standing(c),await standing(d)],which).toEqual([["linked",true,[true]],["linked",true,[true]]]);
    // It is linked, but nothing goes over it until the one who stopped it lifts that.
    const live = async (person: Browser) => (await halves(person)).find(h => !h.endedReason)!;
    const state = async (person: Browser, companyId: string) => {
      const { id:half } = await live(person);
      return (await person.call("companies/" + companyId + "/primary-agent-links/me")).links.find((l: { id: string }) => l.id === half).state;
    };
    expect([await state(c,left),await state(d,right)],which).toEqual(["stopped","stopped"]);
    await who.call(route + "/" + (await live(who)).id + "/restart",{});
    expect([await state(c,left),await state(d,right)],which).toEqual(["open","open"]);
    expect([await standing(c),await standing(d)],which).toEqual([["linked",true,[true]],["linked",true,[true]]]);
  }
},240_000);

// By hand, with PERSON_LINK_BROWSER=<video directory> and a built UI, like the paths before the first case.
for (const device of ["computer","phone"] as const) for (const journey of ["a late confirmation","companies with the same name","companies that are left"] as const) {
  it.runIf(process.env.PERSON_LINK_BROWSER)("P46: in Chrome on a " + device + ": " + journey, async () => {
    const { proveJourney } = await import("./helpers/person-links-browser.js");
    await proveJourney([first,second],process.env.PERSON_LINK_BROWSER!,journey,device);
  },240_000);
}
