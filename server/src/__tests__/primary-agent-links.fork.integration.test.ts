// test-budget:allow-standalone-db: two assembled servers, each with its own embedded database and its own 127.0.0.1 listener, talking real HTTP
import { createHash, generateKeyPairSync, randomUUID, sign } from "node:crypto";
import { createServer, type Server as HttpServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentApiKeys, agents, authUsers, boardApiKeys, companies, companyMemberships, createDb, instanceSettings, instanceUserRoles,
  userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { createApp } from "../app.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { invalidateInstanceSettingsCache } from "../services/instance-settings-cache.js";
import { purgeExpiredLinkStatements } from "../services/primary-agent-link-trust.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Two servers in one box, made-up people only. Server one holds the companies Acorn and Aspen, server two holds
// Bluebird. Ada and Cy are members of Acorn and of Bluebird, each with a primary agent in both; Ben is in Acorn
// only and is never linked. Every step goes through the servers' own HTTP routes and is read back through them.

const SESSION_HEADER = "x-test-session-user";
const EXCHANGE = "/api/primary-agent-link-exchange";
const support = await getEmbeddedPostgresTestSupport();

type Started = {
  name: string;
  port: number;
  base: string;
  db: Db;
  connectionString?: string;
  http: HttpServer;
  shutdown: () => Promise<void>;
  cleanup: () => Promise<void>;
};

type Answer = { status: number; body: any };

(support.supported ? describe : describe.skip)("links between a person's primary agents on two servers", () => {
  let home: string;
  let one: Started;
  let two: Started;
  const ids = {
    acorn: randomUUID(), aspen: randomUUID(), bluebird: randomUUID(),
    admin1: randomUUID(), olivia: randomUUID(), ada: randomUUID(), cy: randomUUID(), ben: randomUUID(),
    finn: randomUUID(), dee: randomUUID(), eve: randomUUID(), outsider: randomUUID(),
    admin2: randomUUID(), ada2: randomUUID(), cy2: randomUUID(), bob: randomUUID(),
  };
  const agentIds = {
    adaAcorn: randomUUID(), adaAspen: randomUUID(), cyAcorn: randomUUID(), cyAcornNext: randomUUID(),
    benAcorn: randomUUID(), oliviaAcorn: randomUUID(), sharedAcorn: randomUUID(), workerForAda: randomUUID(),
    adaBluebird: randomUUID(), cyBluebird: randomUUID(),
  };
  const tokens: Record<string, string> = {};
  const checked = "2026-12-01T00:00:00.000Z";
  const later = "2026-12-10T00:00:00.000Z";

  async function startServer(name: string): Promise<Started> {
    const database = await startEmbeddedPostgresTestDatabase(`primary-agent-links-${name}-`);
    const db = createDb(database.connectionString);
    const http = createServer();
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    const base = `http://127.0.0.1:${address.port}`;
    const app = await createApp(db, {
      uiMode: "none", serverPort: address.port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      managedPluginAutoInstall: [], authPublicBaseUrl: base,
      storageService: createStorageService(createLocalDiskStorageProvider(join(home, `storage-${name}`))),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId
          ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Made-up person", email: `${userId}@example.test` } }
          : null;
      },
    } as Parameters<typeof createApp>[1]);
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    return {
      name, port: address.port, base, db, http, connectionString: database.connectionString,
      shutdown: async () => { await app.locals.paperclipShutdown?.(); },
      cleanup: async () => {
        await db.$client.end({ timeout: 5 });
        await database.cleanup();
      },
    };
  }

  async function person(db: Db, id: string) {
    await db.insert(authUsers).values({ id, name: "Made-up person", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
  }
  async function member(db: Db, companyId: string, userId: string, role: "owner" | "operator" = "operator") {
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
  }
  async function agent(db: Db, companyId: string, id: string, name: string, role: "ceo" | "engineer" = "engineer") {
    await db.insert(agents).values({ id, companyId, name, role, adapterType: "process", status: "idle" });
  }
  async function primary(db: Db, companyId: string, userId: string, agentId: string) {
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
  }
  async function agentKey(db: Db, companyId: string, agentId: string, responsibleUserId: string) {
    const token = `agent-${randomUUID()}`;
    await db.insert(agentApiKeys).values({ companyId, agentId, name: "Made-up key", responsibleUserId, keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  const asSession = (userId: string) => ({ [SESSION_HEADER]: userId });
  const asBearer = (token: string) => ({ authorization: `Bearer ${token}` });

  async function call(server: Started, method: string, path: string, headers: Record<string, string> = {}, body?: unknown): Promise<Answer> {
    const res = await fetch(`${server.base}${path}`, {
      method,
      headers: { "content-type": "application/json", origin: server.base, ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    let parsed: unknown = text;
    try { parsed = text ? JSON.parse(text) : null; } catch { parsed = text; }
    return { status: res.status, body: parsed };
  }

  const links = (companyId: string) => `/api/companies/${companyId}/primary-agent-links`;
  const make = (server: Started, admin: string, companyId: string, body: unknown) => call(server, "POST", links(companyId), asSession(admin), body);
  async function halfOf(server: Started, admin: string, companyId: string, userId: string) {
    const res = await call(server, "GET", `${links(companyId)}?userId=${userId}`, asSession(admin));
    expect(res.status).toBe(200);
    return res.body.links[0] ?? null;
  }
  const brief = (link: any) => link && ({ state: link.state, stoppedBy: link.stoppedBy, peerRefusal: link.peerRefusal, pairConfirmed: link.pairConfirmed });
  const adaLink = (server: "one" | "two") => server === "one"
    ? { userId: ids.ada, peer: { server: two.base, companyId: ids.bluebird, userId: ids.ada2, companyName: "Bluebird" }, checkedAt: checked }
    : { userId: ids.ada2, peer: { server: one.base, companyId: ids.acorn, userId: ids.ada, companyName: "Acorn" }, checkedAt: checked };
  const cyLink = (server: "one" | "two", checkedAt = checked) => server === "one"
    ? { userId: ids.cy, peer: { server: two.base, companyId: ids.bluebird, userId: ids.cy2, companyName: "Bluebird" }, checkedAt }
    : { userId: ids.cy2, peer: { server: one.base, companyId: ids.acorn, userId: ids.cy, companyName: "Acorn" }, checkedAt };
  const setGeneral = (server: Started, admin: string, body: unknown) => call(server, "PATCH", "/api/instance/settings/general", asSession(admin), body);
  const setGuard = (server: Started, admin: string, on: boolean) =>
    call(server, "PATCH", "/api/instance/settings/experimental", asSession(admin), { enablePrimaryAgentLinks: on });

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-primary-agent-links-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(home, "master.key"));
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", "");
    vi.stubEnv("PAPERCLIP_AUTH_PUBLIC_BASE_URL", "");
    vi.stubEnv("PAPERCLIP_API_URL", "");
    // An isolated TEST box: both servers listen on 127.0.0.1 over http.
    vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK", "true");
    one = await startServer("one");
    two = await startServer("two");

    const a = one.db;
    for (const id of [ids.admin1, ids.olivia, ids.ada, ids.cy, ids.ben, ids.finn, ids.dee, ids.eve, ids.outsider]) await person(a, id);
    await a.insert(instanceUserRoles).values({ userId: ids.admin1, role: "instance_admin" });
    await a.insert(companies).values([
      { id: ids.acorn, name: "Acorn", issuePrefix: `AC${ids.acorn.slice(0, 4).toUpperCase()}` },
      { id: ids.aspen, name: "Aspen", issuePrefix: `AS${ids.aspen.slice(0, 4).toUpperCase()}` },
    ]);
    await member(a, ids.acorn, ids.olivia, "owner");
    // The instance admin also belongs to Acorn, as the routes that set a person's primary agent and archive a member ask.
    await member(a, ids.acorn, ids.admin1, "owner");
    await member(a, ids.aspen, ids.olivia, "owner");
    for (const id of [ids.ada, ids.cy, ids.ben, ids.finn, ids.dee, ids.eve]) await member(a, ids.acorn, id);
    await member(a, ids.aspen, ids.ada);
    await agent(a, ids.acorn, agentIds.adaAcorn, "Ada's agent");
    await agent(a, ids.aspen, agentIds.adaAspen, "Ada's agent in Aspen");
    await agent(a, ids.acorn, agentIds.cyAcorn, "Cy's agent");
    await agent(a, ids.acorn, agentIds.cyAcornNext, "Cy's next agent");
    await agent(a, ids.acorn, agentIds.benAcorn, "Ben's agent");
    await agent(a, ids.acorn, agentIds.oliviaAcorn, "Olivia's agent", "ceo");
    await agent(a, ids.acorn, agentIds.sharedAcorn, "Shared agent");
    await agent(a, ids.acorn, agentIds.workerForAda, "Worker for Ada");
    await primary(a, ids.acorn, ids.ada, agentIds.adaAcorn);
    await primary(a, ids.aspen, ids.ada, agentIds.adaAspen);
    await primary(a, ids.acorn, ids.cy, agentIds.cyAcorn);
    await primary(a, ids.acorn, ids.ben, agentIds.benAcorn);
    await primary(a, ids.acorn, ids.olivia, agentIds.oliviaAcorn);
    await primary(a, ids.acorn, ids.dee, agentIds.sharedAcorn);
    await primary(a, ids.acorn, ids.eve, agentIds.sharedAcorn);
    tokens.adaPrimary = await agentKey(a, ids.acorn, agentIds.adaAcorn, ids.ada);
    tokens.workerForAda = await agentKey(a, ids.acorn, agentIds.workerForAda, ids.ada);
    tokens.ownerPrimary = await agentKey(a, ids.acorn, agentIds.oliviaAcorn, ids.olivia);
    tokens.adaBoard = `board-${randomUUID()}`;
    await a.insert(boardApiKeys).values({ userId: ids.ada, name: "Ada's key", keyHash: createHash("sha256").update(tokens.adaBoard).digest("hex") });

    const b = two.db;
    for (const id of [ids.admin2, ids.ada2, ids.cy2, ids.bob]) await person(b, id);
    await b.insert(instanceUserRoles).values({ userId: ids.admin2, role: "instance_admin" });
    await b.insert(companies).values({ id: ids.bluebird, name: "Bluebird", issuePrefix: `BB${ids.bluebird.slice(0, 4).toUpperCase()}` });
    await member(b, ids.bluebird, ids.bob, "owner");
    await member(b, ids.bluebird, ids.ada2);
    await member(b, ids.bluebird, ids.cy2);
    await agent(b, ids.bluebird, agentIds.adaBluebird, "Ada's agent in Bluebird");
    await agent(b, ids.bluebird, agentIds.cyBluebird, "Cy's agent in Bluebird");
    await primary(b, ids.bluebird, ids.ada2, agentIds.adaBluebird);
    await primary(b, ids.bluebird, ids.cy2, agentIds.cyBluebird);
  }, 300_000);

  afterAll(async () => {
    for (const server of [one, two]) {
      if (!server) continue;
      await server.shutdown();
      server.http.closeAllConnections();
      await new Promise<void>((resolve) => server.http.close(() => resolve()));
    }
    for (const server of [one, two]) await server?.cleanup();
    vi.unstubAllEnvs();
    if (home) await rm(home, { recursive: true, force: true });
  }, 120_000);

  it("the guard is off by default and refuses makes; an instance admin turns it on, and off again", async () => {
    const views = [
      await call(one, "GET", "/api/instance/settings/experimental", asSession(ids.admin1)),
      await call(two, "GET", "/api/instance/settings/experimental", asSession(ids.admin2)),
    ];
    expect(views.map((res) => [res.status, res.body?.enablePrimaryAgentLinks])).toEqual([[200, false], [200, false]]);
    const before = await make(one, ids.admin1, ids.acorn, adaLink("one"));
    expect({ status: before.status, code: before.body?.code }).toEqual({ status: 422, code: "links_disabled" });
    expect([(await setGuard(one, ids.admin1, true)).body?.enablePrimaryAgentLinks, (await setGuard(one, ids.admin1, false)).body?.enablePrimaryAgentLinks]).toEqual([true, false]);
    const turnedOn = [await setGuard(one, ids.admin1, true), await setGuard(two, ids.admin2, true)];
    expect(turnedOn.map((res) => [res.status, res.body?.enablePrimaryAgentLinks])).toEqual([[200, true], [200, true]]);
  }, 60_000);

  it("only an instance admin turns the guard on: an owner who is not one is refused", async () => {
    const res = await setGuard(one, ids.olivia, true);
    expect(res.status).toBe(403);
  }, 60_000);

  it("R1 on both servers links Ada's two primary agents, and both halves show their generations confirmed", async () => {
    const first = await make(one, ids.admin1, ids.acorn, adaLink("one"));
    expect({ status: first.status, created: first.body?.created, state: first.body?.link?.state })
      .toEqual({ status: 201, created: true, state: "waiting_for_peer" });
    const second = await make(two, ids.admin2, ids.bluebird, adaLink("two"));
    expect({ status: second.status, created: second.body?.created, state: second.body?.link?.state })
      .toEqual({ status: 201, created: true, state: "open" });
    const onOne = await halfOf(one, ids.admin1, ids.acorn, ids.ada);
    const onTwo = await halfOf(two, ids.admin2, ids.bluebird, ids.ada2);
    expect([brief(onOne), brief(onTwo)]).toEqual([
      { state: "open", stoppedBy: null, peerRefusal: null, pairConfirmed: true },
      { state: "open", stoppedBy: null, peerRefusal: null, pairConfirmed: true },
    ]);
    expect(onOne.peerConfirmedAt).toEqual(expect.any(String));
    expect(onOne.peer).toEqual({ server: two.base, companyId: ids.bluebird, userId: ids.ada2 });
    expect(onOne.primaryAgentId).toBe(agentIds.adaAcorn);
    expect(onOne.madeBy).toBe(ids.admin1);
    // The admin's list leaves out the label given for the other company.
    expect(JSON.stringify(onOne)).not.toContain("Bluebird");
  }, 120_000);

  it("R2: making the same link again returns the same half and changes nothing", async () => {
    const again = await make(one, ids.admin1, ids.acorn, adaLink("one"));
    const onOne = await halfOf(one, ids.admin1, ids.acorn, ids.ada);
    expect({ status: again.status, created: again.body?.created, remade: again.body?.remade, id: again.body?.link?.id })
      .toEqual({ status: 200, created: false, remade: false, id: onOne.id });
    const audit = await call(one, "GET", `${links(ids.acorn)}/audit?linkId=${onOne.id}`, asSession(ids.admin1));
    expect(audit.body.events.filter((event: any) => event.event === "link_made")).toHaveLength(1);
  }, 60_000);

  it("R4: each refusal of a make has its own code", async () => {
    const refusals: Array<[string, Started, string, string, unknown]> = [
      ["self_link", one, ids.admin1, ids.acorn, { userId: ids.ada, peer: { server: one.base, companyId: ids.acorn, userId: ids.ada }, checkedAt: checked }],
      ["invalid_peer_server", one, ids.admin1, ids.acorn, { userId: ids.ada, peer: { server: "http://example.test", companyId: ids.aspen, userId: ids.ada }, checkedAt: checked }],
      ["invalid_peer_server", one, ids.admin1, ids.acorn, { userId: ids.ada, peer: { server: "https://10.0.0.7", companyId: ids.aspen, userId: ids.ada }, checkedAt: checked }],
      ["checked_at_in_future", one, ids.admin1, ids.acorn, { userId: ids.ben, peer: { server: two.base, companyId: ids.bluebird, userId: randomUUID() }, checkedAt: "2999-01-01T00:00:00.000Z" }],
      ["member_inactive", one, ids.admin1, ids.acorn, { userId: ids.outsider, peer: { server: two.base, companyId: ids.bluebird, userId: randomUUID() }, checkedAt: checked }],
      ["no_primary_agent", one, ids.admin1, ids.acorn, { userId: ids.finn, peer: { server: two.base, companyId: ids.bluebird, userId: randomUUID() }, checkedAt: checked }],
    ];
    const seen: Array<[string, number, unknown]> = [];
    for (const [code, server, admin, companyId, body] of refusals) {
      const res = await make(server, admin, companyId, body);
      seen.push([code, res.status, res.body?.code]);
    }
    expect(seen).toEqual(refusals.map(([code]) => [code, 422, code]));
    // The same person and other company under another remote login, or another person for a taken remote login.
    const otherLogin = await make(one, ids.admin1, ids.acorn, { ...adaLink("one"), peer: { ...adaLink("one").peer, userId: randomUUID() } });
    const takenLogin = await make(one, ids.admin1, ids.acorn, { ...adaLink("one"), userId: ids.ben });
    expect([otherLogin.status, otherLogin.body?.code, takenLogin.status, takenLogin.body?.code]).toEqual([409, "peer_conflict", 409, "peer_conflict"]);
    expect(otherLogin.body?.link?.userId).toBe(ids.ada);
    // A company whose setting is off, and a server whose kill switch is on, make no new link.
    expect((await call(one, "PUT", `/api/companies/${ids.aspen}/primary-agents-cross-company`, asSession(ids.olivia), { enabled: false })).status).toBe(200);
    const settingOff = await make(one, ids.admin1, ids.aspen, { userId: ids.ada, peer: { server: one.base, companyId: ids.acorn, userId: ids.ada }, checkedAt: checked });
    expect((await call(one, "PUT", `/api/companies/${ids.aspen}/primary-agents-cross-company`, asSession(ids.olivia), { enabled: true })).status).toBe(200);
    expect((await setGeneral(two, ids.admin2, { primaryAgentLinksStopped: true })).status).toBe(200);
    const killed = await make(two, ids.admin2, ids.bluebird, cyLink("two"));
    expect((await setGeneral(two, ids.admin2, { primaryAgentLinksStopped: false })).status).toBe(200);
    expect([settingOff.status, settingOff.body?.code, killed.status, killed.body?.code])
      .toEqual([422, "company_setting_off", 422, "kill_switch_on"]);
  }, 120_000);

  it("only an instance admin reaches the admin routes: owners, agents and the person's own keys are refused", async () => {
    const callers: Array<[string, Record<string, string>]> = [
      ["owner who is not an instance admin", asSession(ids.olivia)],
      ["the person herself", asSession(ids.ada)],
      ["the person's primary agent", asBearer(tokens.adaPrimary)],
      ["a worker acting for the person", asBearer(tokens.workerForAda)],
      ["the owner's primary agent", asBearer(tokens.ownerPrimary)],
      ["the person's board key", asBearer(tokens.adaBoard)],
    ];
    const seen: Array<[string, number, number]> = [];
    for (const [name, headers] of callers) {
      const list = await call(one, "GET", links(ids.acorn), headers);
      const created = await call(one, "POST", links(ids.acorn), headers, cyLink("one"));
      seen.push([name, list.status, created.status]);
    }
    expect(seen).toEqual(callers.map(([name]) => [name, 403, 403]));
    expect(await halfOf(one, ids.admin1, ids.acorn, ids.cy)).toBeNull();
  }, 60_000);

  it("R6 and R7: a second linked person, the list, the audit, and the unlinked third with no half", async () => {
    expect((await make(one, ids.admin1, ids.acorn, cyLink("one"))).status).toBe(201);
    expect((await make(two, ids.admin2, ids.bluebird, cyLink("two"))).status).toBe(201);
    const all = await call(one, "GET", links(ids.acorn), asSession(ids.admin1));
    expect(all.body.links.map((link: any) => [link.userId, link.state, link.madeBy]).sort()).toEqual([
      [ids.ada, "open", ids.admin1], [ids.cy, "open", ids.admin1],
    ].sort());
    expect((await call(one, "GET", `${links(ids.acorn)}?userId=${ids.ben}`, asSession(ids.admin1))).body.links).toEqual([]);
    const benOwn = await call(one, "GET", `${links(ids.acorn)}/me`, asSession(ids.ben));
    expect({ status: benOwn.status, links: benOwn.body?.links }).toEqual({ status: 200, links: [] });
    const audit = await call(one, "GET", `${links(ids.acorn)}/audit`, asSession(ids.admin1));
    const made = audit.body.events.filter((event: any) => event.event === "link_made");
    expect(made.map((event: any) => [event.userId, event.actorType, event.actorId]).sort()).toEqual([
      [ids.ada, "user", ids.admin1], [ids.cy, "user", ids.admin1],
    ].sort());
    // The audit holds ids and results, never a statement or a key.
    expect(JSON.stringify(audit.body)).not.toMatch(/eyJ|BEGIN|private/i);
    // Link activity is the person's own: not in another member's company feed.
    const benFeed = await call(one, "GET", `/api/companies/${ids.acorn}/activity`, asSession(ids.ben));
    expect(benFeed.status).toBe(200);
    expect((benFeed.body as any[]).filter((row) => row.entityType === "primary_agent_link")).toEqual([]);
  }, 120_000);

  it("the person's Stop shows on the other half after one call, R3 returns it stopped, and only she restarts it", async () => {
    const own = await call(one, "GET", `${links(ids.acorn)}/me`, asSession(ids.ada));
    expect(own.body.links.map((link: any) => [link.peerCompanyLabel, link.state, link.canStop, link.canRestart]))
      .toEqual([["Bluebird", "open", true, false]]);
    const linkId = own.body.links[0].id as string;
    const stopped = await call(one, "POST", `${links(ids.acorn)}/me/${linkId}/stop`, asSession(ids.ada), {});
    expect(stopped.body.links.map((link: any) => [link.state, link.stoppedBy, link.canRestart])).toEqual([["stopped", "person", true]]);
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.ada2))).toEqual({ state: "stopped", stoppedBy: null, peerRefusal: "stopped", pairConfirmed: false });
    // R3: making it again returns it as it is, stopped by the person, and does not clear the stop.
    const remake = await make(one, ids.admin1, ids.acorn, { ...adaLink("one"), checkedAt: later });
    expect({ status: remake.status, remade: remake.body?.remade, state: remake.body?.link?.state, stoppedBy: remake.body?.link?.stoppedBy })
      .toEqual({ status: 200, remade: false, state: "stopped", stoppedBy: "person" });
    // An admin's restart clears only an admin's stop.
    await call(one, "POST", `${links(ids.acorn)}/${linkId}/admin-restart`, asSession(ids.admin1), {});
    expect((await halfOf(one, ids.admin1, ids.acorn, ids.ada)).stoppedBy).toBe("person");
    const refusedRestarts: Array<[string, Record<string, string>, number]> = [
      ["another linked person", asSession(ids.cy), 404],
      ["the unlinked third", asSession(ids.ben), 404],
      ["the owner", asSession(ids.olivia), 404],
      ["the person's primary agent", asBearer(tokens.adaPrimary), 403],
      ["a worker acting for the person", asBearer(tokens.workerForAda), 403],
      ["the owner's primary agent", asBearer(tokens.ownerPrimary), 403],
      ["the person's board key", asBearer(tokens.adaBoard), 403],
    ];
    const seen: Array<[string, number]> = [];
    for (const [name, headers] of refusedRestarts) {
      seen.push([name, (await call(one, "POST", `${links(ids.acorn)}/me/${linkId}/restart`, headers, {})).status]);
    }
    expect(seen).toEqual(refusedRestarts.map(([name, , status]) => [name, status]));
    expect((await halfOf(one, ids.admin1, ids.acorn, ids.ada)).stoppedBy).toBe("person");
    const restarted = await call(one, "POST", `${links(ids.acorn)}/me/${linkId}/restart`, asSession(ids.ada), {});
    expect(restarted.body.links.map((link: any) => link.state)).toEqual(["open"]);
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.ada2))).toEqual({ state: "open", stoppedBy: null, peerRefusal: null, pairConfirmed: true });
  }, 120_000);

  it("an instance admin's stop of one link shows on the other half, and the person cannot restart it", async () => {
    const cyHalf = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    const stopped = await call(one, "POST", `${links(ids.acorn)}/${cyHalf.id}/admin-stop`, asSession(ids.admin1), {});
    expect({ status: stopped.status, state: stopped.body?.state, stoppedBy: stopped.body?.stoppedBy }).toEqual({ status: 200, state: "stopped", stoppedBy: "admin" });
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.peerRefusal).toBe("stopped");
    const own = await call(one, "POST", `${links(ids.acorn)}/me/${cyHalf.id}/restart`, asSession(ids.cy), {});
    expect(own.body.links.map((link: any) => [link.state, link.stoppedBy, link.canRestart])).toEqual([["stopped", "admin", false]]);
    await call(one, "POST", `${links(ids.acorn)}/${cyHalf.id}/admin-restart`, asSession(ids.admin1), {});
    expect([brief(await halfOf(one, ids.admin1, ids.acorn, ids.cy))?.state, brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.state])
      .toEqual(["open", "open"]);
  }, 120_000);

  it("the kill switch pauses every link of its server, sends nothing while on, and turning it off restores exactly those it paused", async () => {
    const ada = await halfOf(one, ids.admin1, ids.acorn, ids.ada);
    await call(one, "POST", `${links(ids.acorn)}/me/${ada.id}/stop`, asSession(ids.ada), {});
    const cyBefore = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    expect((await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: true })).body?.primaryAgentLinksStopped).toBe(true);
    const cyPaused = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    expect([cyPaused.state, cyPaused.blocks, cyPaused.stopGeneration > cyBefore.stopGeneration]).toEqual(["paused", ["kill_switch_on"], true]);
    // No notice left server one; server two learns at its next call, which server one refuses as paused.
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.state).toBe("open");
    const cyTwo = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    await call(two, "POST", `${links(ids.bluebird)}/${cyTwo.id}/reissue`, asSession(ids.admin2), {});
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.peerRefusal).toBe("paused");
    const off = await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: false });
    expect(off.body?.primaryAgentLinksStopped ?? false).toBe(false);
    expect([(await halfOf(one, ids.admin1, ids.acorn, ids.cy)).state, (await halfOf(two, ids.admin2, ids.bluebird, ids.cy2)).state]).toEqual(["open", "open"]);
    // Ada's own Stop is still there: the switch never wrote onto her half.
    expect(brief(await halfOf(one, ids.admin1, ids.acorn, ids.ada))).toMatchObject({ state: "stopped", stoppedBy: "person" });
    await call(one, "POST", `${links(ids.acorn)}/me/${ada.id}/restart`, asSession(ids.ada), {});
  }, 120_000);

  it("the company setting Off pauses its links on both sides after one call, and On restores them", async () => {
    expect((await call(one, "PUT", `/api/companies/${ids.acorn}/primary-agents-cross-company`, asSession(ids.olivia), { enabled: false })).status).toBe(200);
    const cy = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    expect([cy.state, cy.blocks]).toEqual(["paused", ["company_setting_off"]]);
    const cyTwo = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    await call(two, "POST", `${links(ids.bluebird)}/${cyTwo.id}/reissue`, asSession(ids.admin2), {});
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.peerRefusal).toBe("paused");
    expect((await call(one, "PUT", `/api/companies/${ids.acorn}/primary-agents-cross-company`, asSession(ids.olivia), { enabled: true })).status).toBe(200);
    expect([(await halfOf(one, ids.admin1, ids.acorn, ids.cy)).state, (await halfOf(two, ids.admin2, ids.bluebird, ids.cy2)).state]).toEqual(["open", "open"]);
    const audit = await call(one, "GET", `${links(ids.acorn)}/audit`, asSession(ids.admin1));
    expect(audit.body.events.filter((event: any) => event.event === "company_setting_changed").map((event: any) => [event.reason, event.actorId]))
      .toEqual([["on", ids.olivia], ["off", ids.olivia]]);
  }, 120_000);

  it("the guard turned off pauses every link and refuses every make; turned on, the links resume", async () => {
    expect((await setGuard(two, ids.admin2, false)).status).toBe(200);
    const cyTwo = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    expect([cyTwo.state, cyTwo.blocks]).toEqual(["paused", ["links_disabled"]]);
    const refused = await make(two, ids.admin2, ids.bluebird, { ...cyLink("two"), userId: ids.bob });
    expect(refused.body?.code).toBe("links_disabled");
    // Its key set is not served either, so server one's next call is refused before any statement is read.
    expect((await fetch(`${two.base}/oidc/companies/${ids.bluebird}/primary-agent-links/jwks.json`)).status).toBe(404);
    const cyOne = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    await call(one, "POST", `${links(ids.acorn)}/${cyOne.id}/reissue`, asSession(ids.admin1), {});
    expect(brief(await halfOf(one, ids.admin1, ids.acorn, ids.cy))?.peerRefusal).toBe("paused");
    expect((await setGuard(two, ids.admin2, true)).status).toBe(200);
    expect([(await halfOf(one, ids.admin1, ids.acorn, ids.cy)).state, (await halfOf(two, ids.admin2, ids.bluebird, ids.cy2)).state]).toEqual(["open", "open"]);
  }, 120_000);

  /** Both switches together are changed more often in this file than an hour allows. What was changed before counts as long ago. */
  async function nextHour() {
    await one.db.$client.unsafe("update primary_agent_link_audit_events set created_at = created_at - interval '2 hours'");
  }

  it("saves of a switch in the same moment count each real change once, and nothing else", async () => {
    const cy = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    const generation = async () => (await halfOf(one, ids.admin1, ids.acorn, ids.cy)).stopGeneration;
    const kinds = [
      { event: "kill_switch_changed", save: (on: boolean) => setGeneral(one, ids.admin1, { primaryAgentLinksStopped: on }), rest: false },
      { event: "links_enabled_changed", save: (on: boolean) => setGuard(one, ids.admin1, on), rest: true },
    ];
    for (const { event, save, rest } of kinds) {
      expect((await save(rest)).status).toBe(200);
      await nextHour();
      const changes = async () => (await one.db.$client.unsafe(
        "select reason from primary_agent_link_audit_events where company_id = $1 and event = $2 and created_at > now() - interval '1 hour' order by created_at", [ids.acorn, event],
      ) as unknown as Array<{ reason: string }>).map((row) => row.reason);
      const before = await generation();
      // Ten saves of the same new value, then ten that set it back: two changes. Beside them, saves that name no switch.
      for (const on of [!rest, rest]) {
        const saved = await Promise.all([...Array.from({ length: 10 }, () => save(on)),
          ...Array.from({ length: 5 }, (_, n) => setGeneral(one, ids.admin1, { censorUsernameInLogs: n % 2 === 0 }))]);
        expect(new Set(saved.map((res) => res.status))).toEqual(new Set([200]));
      }
      const word = (on: boolean) => on ? "on" : "off";
      expect({ event, changes: await changes(), generations: await generation() - before })
        .toEqual({ event, changes: [word(!rest), word(rest)], generations: 2 });
      // Saves of both values mixed: whatever order they take, every counted change follows its opposite.
      const mixed = await Promise.all(Array.from({ length: 20 }, (_, n) => save(n % 2 === 0)));
      expect(new Set(mixed.map((res) => res.status))).toEqual(new Set([200]));
      expect((await save(rest)).status).toBe(200);
      const all = await changes();
      expect(all.filter((reason, n) => reason !== (n % 2 === 0 ? word(!rest) : word(rest)))).toEqual([]);
      expect(await generation() - before).toBe(all.length);
    }
    await nextHour();
    expect(cy.id).toBe((await halfOf(one, ids.admin1, ids.acorn, ids.cy)).id);
  }, 120_000);

  it("a saved off survives an older build's save, a damaged neighbour and a save in the same moment", async () => {
    await nextHour();
    const seen = async () => [
      (await call(one, "GET", "/api/instance/settings/general", asSession(ids.admin1))).body?.primaryAgentLinksStopped ?? false,
      (await call(one, "GET", "/api/instance/settings/experimental", asSession(ids.admin1))).body?.enablePrimaryAgentLinks,
    ];
    const damaged = async (general: unknown, experimental: unknown) => {
      await one.db.update(instanceSettings).set({ general: general as Record<string, unknown>, experimental: experimental as Record<string, unknown> });
      invalidateInstanceSettingsCache();
    };
    const [before] = await one.db.select().from(instanceSettings);
    try {
      expect((await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: true })).status).toBe(200);
      expect((await setGuard(one, ids.admin1, false)).status).toBe(200);
      expect(await seen()).toEqual([true, false]);
      // The build before the links writes both texts whole, with the keys it knows.
      await damaged({ censorUsernameInLogs: true }, { enableEnvironments: true });
      expect(await seen()).toEqual([true, false]);
      await damaged({ backupRetention: "made-up damage" }, { enableDecisions: "made-up damage" });
      expect(await seen()).toEqual([true, false]);
      await damaged(before!.general, before!.experimental);
      expect((await setGuard(one, ids.admin1, true)).status).toBe(200);
      for (let round = 0; round < 20; round += 1) {
        expect((await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: false })).status).toBe(200);
        const both = await Promise.all([
          setGeneral(one, ids.admin1, { censorUsernameInLogs: round % 2 === 0 }), setGeneral(one, ids.admin1, { primaryAgentLinksStopped: true }),
        ]);
        expect([both.map((res) => res.status), (await seen())[0]]).toEqual([[200, 200], true]);
      }
    } finally {
      await damaged(before!.general, before!.experimental);
      await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: false });
      await setGuard(one, ids.admin1, true);
    }
  }, 120_000);

  it("a Stop in the same moment as the company setting or a re-issue is always kept", async () => {
    const cy = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    const me = `${links(ids.acorn)}/me/${cy.id}`;
    const setting = (enabled: boolean) => call(one, "PUT", `/api/companies/${ids.acorn}/primary-agents-cross-company`, asSession(ids.olivia), { enabled });
    for (let round = 0; round < 20; round += 1) {
      const both = await Promise.all([
        call(one, "POST", `${me}/stop`, asSession(ids.cy), {}),
        round % 2 ? setting(round % 4 === 1) : call(one, "POST", `${links(ids.acorn)}/${cy.id}/reissue`, asSession(ids.admin1), {}),
      ]);
      expect([both.map((res) => res.status), (await halfOf(one, ids.admin1, ids.acorn, ids.cy)).stoppedBy]).toEqual([[200, 200], "person"]);
      expect((await call(one, "POST", `${me}/restart`, asSession(ids.cy), {})).status).toBe(200);
    }
    expect((await setting(true)).status).toBe(200);
  }, 180_000);

  it("a short Off and On whose notice was missed still leaves the other half holding the old generation until its next call", async () => {
    const before = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    one.http.closeAllConnections();
    await new Promise<void>((resolve) => one.http.close(() => resolve()));
    try {
      await setGeneral(two, ids.admin2, { primaryAgentLinksStopped: true });
      await setGeneral(two, ids.admin2, { primaryAgentLinksStopped: false });
    } finally {
      await new Promise<void>((resolve) => one.http.listen(one.port, "127.0.0.1", resolve));
    }
    const twoAfter = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    const oneStale = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    expect(twoAfter.stopGeneration).toBe(before.stopGeneration + 2);
    expect([twoAfter.state, twoAfter.pairConfirmed]).toEqual(["waiting_for_peer", false]);
    expect(oneStale.peerGeneration).toBe(before.stopGeneration);
    await call(one, "POST", `${links(ids.acorn)}/${oneStale.id}/reissue`, asSession(ids.admin1), {});
    const oneFresh = await halfOf(one, ids.admin1, ids.acorn, ids.cy);
    const twoFresh = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    expect([oneFresh.peerGeneration, oneFresh.state, twoFresh.state, twoFresh.peerGeneration])
      .toEqual([twoAfter.stopGeneration, "open", "open", oneFresh.stopGeneration]);
  }, 120_000);

  it("a replaced primary agent ends the link on both sides; R1 remakes it only with a later checkedAt", async () => {
    const replaced = await call(one, "PUT", `/api/companies/${ids.acorn}/primary-agents/${ids.cy}`, asSession(ids.admin1), { primaryAgentId: agentIds.cyAcornNext });
    expect({ status: replaced.status, error: replaced.body?.error }).toEqual({ status: 200, error: undefined });
    expect(brief(await halfOf(one, ids.admin1, ids.acorn, ids.cy))).toMatchObject({ state: "stopped", stoppedBy: "primary_agent_replaced" });
    const cyTwo = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    await call(two, "POST", `${links(ids.bluebird)}/${cyTwo.id}/reissue`, asSession(ids.admin2), {});
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.peerRefusal).toBe("stopped");
    const same = await make(one, ids.admin1, ids.acorn, cyLink("one"));
    expect([same.status, same.body?.remade, same.body?.link?.stoppedBy]).toEqual([200, false, "primary_agent_replaced"]);
    // A checked line dated after the end itself.
    const remade = await make(one, ids.admin1, ids.acorn, cyLink("one", new Date().toISOString()));
    expect([remade.status, remade.body?.remade, remade.body?.link?.primaryAgentId, remade.body?.link?.state])
      .toEqual([200, true, agentIds.cyAcornNext, "open"]);
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))).toEqual({ state: "open", stoppedBy: null, peerRefusal: null, pairConfirmed: true });
  }, 120_000);

  it("two companies on one server link the same way, and one side's Stop shows on the other", async () => {
    const inAcorn = await make(one, ids.admin1, ids.acorn, { userId: ids.ada, peer: { server: one.base, companyId: ids.aspen, userId: ids.ada, companyName: "Aspen" }, checkedAt: checked });
    const inAspen = await make(one, ids.admin1, ids.aspen, { userId: ids.ada, peer: { server: one.base, companyId: ids.acorn, userId: ids.ada, companyName: "Acorn" }, checkedAt: checked });
    expect([inAcorn.status, inAspen.status, inAspen.body?.link?.state]).toEqual([201, 201, "open"]);
    await call(one, "POST", `${links(ids.aspen)}/me/${inAspen.body.link.id}/stop`, asSession(ids.ada), {});
    const acornSide = (await call(one, "GET", `${links(ids.acorn)}?userId=${ids.ada}`, asSession(ids.admin1))).body.links
      .find((link: any) => link.peer.companyId === ids.aspen);
    expect(brief(acornSide)).toEqual({ state: "stopped", stoppedBy: null, peerRefusal: "stopped", pairConfirmed: false });
  }, 120_000);

  it("a person sharing a primary agent with a linked person sees and stops nothing of that link", async () => {
    const deeLink = await make(one, ids.admin1, ids.acorn, { userId: ids.dee, peer: { server: two.base, companyId: ids.bluebird, userId: randomUUID() }, checkedAt: checked });
    expect([deeLink.status, deeLink.body?.link?.state]).toEqual([201, "waiting_for_peer"]);
    const eveOwn = await call(one, "GET", `${links(ids.acorn)}/me`, asSession(ids.eve));
    expect(eveOwn.body.links).toEqual([]);
    const eveStop = await call(one, "POST", `${links(ids.acorn)}/me/${deeLink.body.link.id}/stop`, asSession(ids.eve), {});
    expect(eveStop.status).toBe(404);
    expect((await call(one, "GET", `${links(ids.acorn)}/me`, asSession(ids.dee))).body.links.map((link: any) => link.canStop)).toEqual([true]);
  }, 60_000);

  it("an archived membership ends the person's link, seen on the other half after one call", async () => {
    const [membership] = await one.db.select({ id: companyMemberships.id }).from(companyMemberships)
      .where(and(eq(companyMemberships.companyId, ids.acorn), eq(companyMemberships.principalId, ids.cy)));
    const archived = await call(one, "POST", `/api/companies/${ids.acorn}/members/${membership!.id}/archive`, asSession(ids.admin1), {});
    expect({ status: archived.status, error: archived.body?.error }).toEqual({ status: 200, error: undefined });
    expect(brief(await halfOf(one, ids.admin1, ids.acorn, ids.cy))).toMatchObject({ state: "stopped", stoppedBy: "membership_ended" });
    const cyTwo = await halfOf(two, ids.admin2, ids.bluebird, ids.cy2);
    await call(two, "POST", `${links(ids.bluebird)}/${cyTwo.id}/reissue`, asSession(ids.admin2), {});
    expect(brief(await halfOf(two, ids.admin2, ids.bluebird, ids.cy2))?.peerRefusal).toBe("stopped");
  }, 120_000);

  it("the exchange refuses what it cannot verify, and the link key set is not the connection key set", async () => {
    const noStatement = await fetch(`${one.base}${EXCHANGE}`, { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ kind: "hello", generation: 0 }) });
    const forged = await fetch(`${one.base}${EXCHANGE}`, {
      method: "POST",
      headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": "eyJhbGciOiJub25lIn0.e30.x" },
      body: JSON.stringify({ kind: "hello", generation: 0 }),
    });
    const tooLarge = await fetch(`${one.base}${EXCHANGE}`, {
      method: "POST",
      headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": "x.y.z" },
      body: JSON.stringify({ kind: "message", generation: 0, body: "a".repeat(140 * 1024) }),
    });
    const codeOf = async (res: Response) => { try { return (await res.json()).code; } catch { return null; } };
    expect([
      [noStatement.status, await codeOf(noStatement)],
      [forged.status, await codeOf(forged)],
      [tooLarge.status, await codeOf(tooLarge)],
    ]).toEqual([[401, "assertion_invalid"], [401, "assertion_invalid"], [413, "body_too_large"]]);
    const linkKeys = await fetch(`${one.base}/oidc/companies/${ids.acorn}/primary-agent-links/jwks.json`);
    const connectionKeys = await fetch(`${one.base}/oidc/companies/${ids.acorn}/jwks.json`);
    expect([linkKeys.status, connectionKeys.status]).toEqual([200, 404]);
    const linkKeyBody = linkKeys.status === 200 ? await linkKeys.json() : { keys: [] };
    expect(linkKeyBody.keys.map((key: any) => key.kty)).toEqual(["EC"]);
  }, 60_000);
  /** A made-up person with a primary agent in Acorn on server one and in Bluebird on server two, linked both ways. */
  async function linkedPerson(name: string, companyOne = ids.acorn, labelOne = "Acorn") {
    const p1 = randomUUID(), p2 = randomUUID(), a1 = randomUUID(), a2 = randomUUID();
    await person(one.db, p1);
    await member(one.db, companyOne, p1);
    await agent(one.db, companyOne, a1, `${name}'s agent`);
    await primary(one.db, companyOne, p1, a1);
    await person(two.db, p2);
    await member(two.db, ids.bluebird, p2);
    await agent(two.db, ids.bluebird, a2, `${name}'s agent in Bluebird`);
    await primary(two.db, ids.bluebird, p2, a2);
    const first = await make(one, ids.admin1, companyOne, { userId: p1, peer: { server: two.base, companyId: ids.bluebird, userId: p2, companyName: "Bluebird" }, checkedAt: checked });
    const second = await make(two, ids.admin2, ids.bluebird, { userId: p2, peer: { server: one.base, companyId: companyOne, userId: p1, companyName: labelOne }, checkedAt: checked });
    expect([first.status, second.status, second.body?.link?.state]).toEqual([201, 201, "open"]);
    return { one: p1, two: p2 };
  }

  it("saving a switch at the value it already has changes nothing: no generation moves, no hello and no audit row", async () => {
    const gus = await linkedPerson("Gus");
    const snapshot = async () => {
      const h1 = await halfOf(one, ids.admin1, ids.acorn, gus.one);
      const h2 = await halfOf(two, ids.admin2, ids.bluebird, gus.two);
      const a1 = await call(one, "GET", `${links(ids.acorn)}/audit?linkId=${h1.id}&limit=500`, asSession(ids.admin1));
      const a2 = await call(two, "GET", `${links(ids.bluebird)}/audit?linkId=${h2.id}&limit=500`, asSession(ids.admin2));
      return {
        one: [h1.state, h1.stopGeneration, h1.peerGeneration], two: [h2.state, h2.stopGeneration, h2.peerGeneration],
        audit: [a1.body.events.length, a2.body.events.length],
      };
    };
    const before = await snapshot();
    expect([before.one[0], before.two[0]]).toEqual(["open", "open"]);
    // Each switch saved again at the value it has now, on both servers.
    for (const [server, admin, companyId] of [[one, ids.admin1, ids.acorn], [two, ids.admin2, ids.bluebird]] as const) {
      // Both companies' setting is on here: the earlier cases turned Acorn's back on and never changed Bluebird's.
      const setting = await call(server, "PUT", `/api/companies/${companyId}/primary-agents-cross-company`, asSession(admin), { enabled: true });
      const general = await call(server, "GET", "/api/instance/settings/general", asSession(admin));
      const killSwitch = await setGeneral(server, admin, { primaryAgentLinksStopped: general.body.primaryAgentLinksStopped === true });
      const experimental = await call(server, "GET", "/api/instance/settings/experimental", asSession(admin));
      const guard = await setGuard(server, admin, experimental.body.enablePrimaryAgentLinks === true);
      expect([setting.status, setting.body?.primaryAgentsCrossCompanyEnabled, killSwitch.status, guard.status]).toEqual([200, true, 200, 200]);
    }
    expect(await snapshot()).toEqual(before);
  }, 120_000);

  it("restoring a person's company access advances the generation of their halves and keeps their end", async () => {
    const hal = await linkedPerson("Hal");
    const access = (companyIds: string[]) => call(one, "PUT", `/api/admin/users/${hal.one}/company-access`, asSession(ids.admin1), { companyIds });
    expect((await access([])).status).toBe(200);
    const ended = await halfOf(one, ids.admin1, ids.acorn, hal.one);
    expect(brief(ended)).toMatchObject({ state: "stopped", stoppedBy: "membership_ended" });
    expect((await access([ids.acorn])).status).toBe(200);
    const restored = await halfOf(one, ids.admin1, ids.acorn, hal.one);
    expect([restored.stopGeneration, restored.state, restored.stoppedBy]).toEqual([ended.stopGeneration + 1, "stopped", "membership_ended"]);
  }, 120_000);

  it("a half is reached only within its own company: another company's routes answer 404 for its id", async () => {
    const ada = await halfOf(one, ids.admin1, ids.acorn, ids.ada);
    const adminStop = await call(one, "POST", `${links(ids.aspen)}/${ada.id}/admin-stop`, asSession(ids.admin1), {});
    const personStop = await call(one, "POST", `${links(ids.aspen)}/me/${ada.id}/stop`, asSession(ids.ada), {});
    const audit = await call(one, "GET", `${links(ids.aspen)}/audit?linkId=${ada.id}`, asSession(ids.admin1));
    expect([adminStop.status, personStop.status, audit.status, audit.body.events.length]).toEqual([404, 404, 200, 0]);
    expect((await halfOf(one, ids.admin1, ids.acorn, ids.ada)).stopGeneration).toBe(ada.stopGeneration);
  }, 60_000);

  it("turning a switch back on says hello to at most one batch at once, and later passes confirm every half", async () => {
    const cedar = randomUUID();
    await one.db.insert(companies).values({ id: cedar, name: "Cedar", issuePrefix: `CD${cedar.slice(0, 4).toUpperCase()}` });
    // More halves than one batch of ten.
    const count = 12;
    for (let index = 0; index < count; index += 1) await linkedPerson(`Person ${index}`, cedar, "Cedar");
    const confirmed = async () => (await call(one, "GET", links(cedar), asSession(ids.admin1))).body.links
      .filter((link: any) => link.pairConfirmed).length;
    const setting = (enabled: boolean) => call(one, "PUT", `/api/companies/${cedar}/primary-agents-cross-company`, asSession(ids.admin1), { enabled });
    expect(await confirmed()).toBe(count);
    expect((await setting(false)).status).toBe(200);
    expect(await confirmed()).toBe(0);
    expect((await setting(true)).status).toBe(200);
    // Inside the request: one batch, no more.
    expect(await confirmed()).toBe(10);
    // Later passes carry on with the rest.
    await vi.waitFor(async () => expect(await confirmed()).toBe(count), { timeout: 30_000, interval: 250 });
  }, 240_000);
  /**
   * A made-up other server that this test signs for itself, as a dishonest peer could: it publishes its own link key
   * set and answers every exchange call with 200, and it sends signed statements of its own to a server here.
   */
  type PeerAnswer = { status: number; json: Record<string, unknown> };
  const openAnswer: PeerAnswer = { status: 200, json: { ok: true, state: "open", generation: 0 } };
  async function fakePeer(answer: (kind: string) => PeerAnswer | Promise<PeerAnswer> = () => openAnswer) {
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const jwk = publicKey.export({ format: "jwk" }) as { x: string; y: string };
    const kid = `made-up-${randomUUID()}`;
    const companyId = randomUUID();
    const http = createServer((req, res) => {
      if (req.method === "GET" && req.url === `/oidc/companies/${companyId}/primary-agent-links/jwks.json`) {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ keys: [{ kty: "EC", crv: "P-256", x: jwk.x, y: jwk.y, kid, alg: "ES256", use: "sig" }] }));
        return;
      }
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", async () => {
        let kind = "";
        try { kind = String(JSON.parse(Buffer.concat(chunks).toString("utf8")).kind ?? ""); } catch { kind = ""; }
        const chosen = await answer(kind);
        res.writeHead(chosen.status, { "content-type": "application/json" });
        res.end(JSON.stringify(chosen.json));
      });
    });
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    const base = `http://127.0.0.1:${address.port}`;
    const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
    /** One signed statement with a lifetime of 60 s from `issuedAt` (seconds); `post` sends the same bytes each time. */
    function statement(target: Started, toCompany: string, toUser: string, fromUser: string, envelope: Record<string, unknown>,
      jti = randomUUID(), issuedAt = Math.floor(Date.now() / 1000)) {
      const body = JSON.stringify(envelope);
      const header = part({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid });
      const claims = part({
        iss: `${base}/oidc/companies/${companyId}/primary-agent-links`, sub: `primary-agent-link-user:${fromUser}`,
        aud: `${target.base}${EXCHANGE}`, to_company: toCompany, to_user: toUser, kind: envelope.kind,
        body_sha256: createHash("sha256").update(body).digest("hex"), iat: issuedAt, nbf: issuedAt, exp: issuedAt + 60, jti,
      });
      const signature = sign("sha256", Buffer.from(`${header}.${claims}`), { key: privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
      return { target, body, assertion: `${header}.${claims}.${signature}` };
    }
    async function post(signed: ReturnType<typeof statement>) {
      const res = await fetch(`${signed.target.base}${EXCHANGE}`, {
        method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": signed.assertion },
        body: signed.body,
      });
      return { status: res.status, body: await res.json().catch(() => null) };
    }
    async function send(target: Started, toCompany: string, toUser: string, fromUser: string, envelope: Record<string, unknown>, jti = randomUUID()) {
      return post(statement(target, toCompany, toUser, fromUser, envelope, jti));
    }
    return { base, companyId, send, statement, post, close: () => new Promise<void>((resolve) => http.close(() => resolve())) };
  }

  it("a peer that repeats the same hello, or the same refused hello, adds no audit row after the first", async () => {
    const peer = await fakePeer();
    try {
      const ivy = randomUUID(), ivyAgent = randomUUID(), remoteIvy = `remote-${randomUUID()}`;
      await person(one.db, ivy);
      await member(one.db, ids.acorn, ivy);
      await agent(one.db, ids.acorn, ivyAgent, "Ivy's agent");
      await primary(one.db, ids.acorn, ivy, ivyAgent);
      const made = await make(one, ids.admin1, ids.acorn, { userId: ivy, peer: { server: peer.base, companyId: peer.companyId, userId: remoteIvy, companyName: "Juniper" }, checkedAt: checked });
      expect(made.status).toBe(201);
      const linkId = made.body.link.id;
      const auditCount = async () => (await call(one, "GET", `${links(ids.acorn)}/audit?linkId=${linkId}&limit=500`, asSession(ids.admin1))).body.events.length;
      const hello = () => peer.send(one, ids.acorn, ivy, remoteIvy, { kind: "hello", generation: 0 });
      expect((await hello()).status).toBe(200);
      const afterFirstHello = await auditCount();
      for (let index = 0; index < 5; index += 1) expect((await hello()).status).toBe(200);
      const afterRepeatedHellos = await auditCount();
      // Ivy stops her link; the peer's same hello is now refused, five more times.
      expect((await call(one, "POST", `${links(ids.acorn)}/me/${linkId}/stop`, asSession(ivy), {})).status).toBe(200);
      expect((await hello()).status).toBe(409);
      const afterFirstRefusal = await auditCount();
      for (let index = 0; index < 5; index += 1) expect((await hello()).status).toBe(409);
      const afterRepeatedRefusals = await auditCount();
      expect({ repeatedHellos: afterRepeatedHellos - afterFirstHello, repeatedRefusals: afterRepeatedRefusals - afterFirstRefusal })
        .toEqual({ repeatedHellos: 0, repeatedRefusals: 0 });
    } finally {
      await peer.close();
    }
  }, 120_000);

  it("one company's switch and admin stop advance only that company's halves; another company's halves and audit stay the same", async () => {
    const dogwood = randomUUID();
    await one.db.insert(companies).values({ id: dogwood, name: "Dogwood", issuePrefix: `DW${dogwood.slice(0, 4).toUpperCase()}` });
    for (const name of ["Kay", "Lou"]) await linkedPerson(name, dogwood, "Dogwood");
    const mo = await linkedPerson("Mo");
    const dogwoodState = async () => ({
      halves: (await call(one, "GET", links(dogwood), asSession(ids.admin1))).body.links
        .map((link: any) => [link.state, link.stopGeneration, link.peerGeneration, link.pairConfirmed]),
      audit: (await call(one, "GET", `${links(dogwood)}/audit?limit=500`, asSession(ids.admin1))).body.events.length,
    });
    const before = await dogwoodState();
    const moBefore = await halfOf(one, ids.admin1, ids.acorn, mo.one);
    const acornSetting = (enabled: boolean) => call(one, "PUT", `/api/companies/${ids.acorn}/primary-agents-cross-company`, asSession(ids.olivia), { enabled });
    expect([(await acornSetting(false)).status, (await acornSetting(true)).status]).toEqual([200, 200]);
    const adminStop = await call(one, "POST", `${links(ids.acorn)}/${moBefore.id}/admin-stop`, asSession(ids.admin1), {});
    const adminRestart = await call(one, "POST", `${links(ids.acorn)}/${moBefore.id}/admin-restart`, asSession(ids.admin1), {});
    // Mo's half named under Dogwood: not found, and nothing changes.
    const foreign = await call(one, "POST", `${links(dogwood)}/${moBefore.id}/admin-stop`, asSession(ids.admin1), {});
    expect([adminStop.status, adminRestart.status, foreign.status]).toEqual([200, 200, 404]);
    const moAfter = await halfOf(one, ids.admin1, ids.acorn, mo.one);
    expect([moAfter.stopGeneration - moBefore.stopGeneration, moAfter.stoppedBy]).toEqual([4, null]);
    expect(await dogwoodState()).toEqual(before);
    expect(before.halves.map((half: any) => half[0])).toEqual(["open", "open"]);
  }, 180_000);
  it("switch cycles keep the exchange's own events as counts on each half and add no audit rows", async () => {
    const elm = randomUUID();
    await one.db.insert(companies).values({ id: elm, name: "Elm", issuePrefix: `EL${elm.slice(0, 4).toUpperCase()}` });
    const count = 12;
    const remote = new Set<string>();
    for (let index = 0; index < count; index += 1) remote.add((await linkedPerson(`Elm person ${index}`, elm, "Elm")).two);
    const halvesOne = async () => (await call(one, "GET", links(elm), asSession(ids.admin1))).body.links as any[];
    const halvesTwo = async () => ((await call(two, "GET", links(ids.bluebird), asSession(ids.admin2))).body.links as any[])
      .filter((link) => remote.has(link.userId));
    const auditRows = async (server: Started, admin: string, companyId: string, halves: any[]) => {
      let total = 0;
      for (const half of halves) {
        total += (await call(server, "GET", `${links(companyId)}/audit?linkId=${half.id}&limit=500`, asSession(admin))).body.events.length;
      }
      return total;
    };
    // The company-level rows (no half named): an owner's or an admin's switch change, one per real change.
    const companyRows = async (server: Started, admin: string, companyId: string) => {
      const events = (await call(server, "GET", `${links(companyId)}/audit?limit=500`, asSession(admin))).body.events as any[];
      expect(events.length).toBeLessThan(500);
      return events.filter((event) => event.linkId === null).length;
    };
    const measure = async () => {
      const [h1, h2] = [await halvesOne(), await halvesTwo()];
      return {
        audit: [await auditRows(one, ids.admin1, elm, h1), await auditRows(two, ids.admin2, ids.bluebird, h2)],
        companyRows: [await companyRows(one, ids.admin1, elm), await companyRows(two, ids.admin2, ids.bluebird)],
        confirmations: [h1, h2].map((halves) => halves.reduce((sum, half) => sum + (half.exchange?.confirmations ?? 0), 0)),
      };
    };
    const setting = (enabled: boolean) => call(one, "PUT", `/api/companies/${elm}/primary-agents-cross-company`, asSession(ids.admin1), { enabled });
    const before = await measure();
    for (let cycle = 0; cycle < 3; cycle += 1) {
      expect([(await setting(false)).status, (await setting(true)).status]).toEqual([200, 200]);
      await vi.waitFor(async () => expect((await halvesOne()).filter((half) => half.pairConfirmed)).toHaveLength(count), { timeout: 30_000, interval: 250 });
    }
    const after = await measure();
    // Three Off and On cycles of twelve links: no new per-link audit row on either server. The server whose setting
    // is turned writes one company-level row per real change (six), the other server none; each half counts three
    // more confirmations.
    expect({
      audit: [after.audit[0] - before.audit[0], after.audit[1] - before.audit[1]],
      companyRows: [after.companyRows[0] - before.companyRows[0], after.companyRows[1] - before.companyRows[1]],
      confirmations: [after.confirmations[0] - before.confirmations[0], after.confirmations[1] - before.confirmations[1]],
    }).toEqual({ audit: [0, 0], companyRows: [6, 0], confirmations: [3 * count, 3 * count] });
    // The statement ids each half holds stay within its cap of 20 on both servers: the one turned and the other.
    const held = async (server: Started, companyId: string, halves: any[]) => {
      const rows = await server.db.$client.unsafe(
        "select link_id, count(*)::int as n from primary_agent_link_seen_statements where company_id = $1 and link_id = any($2::uuid[]) group by link_id",
        [companyId, halves.map((half) => half.id)],
      ) as unknown as Array<{ n: number }>;
      return Math.max(0, ...rows.map((row) => row.n));
    };
    // The other server holds the last cycle's hellos under its own company, so the scoped count is not empty there.
    const most = [await held(one, elm, await halvesOne()), await held(two, ids.bluebird, await halvesTwo())];
    expect(most[1]).toBeGreaterThan(0);
    expect(most.every((value) => value <= 20)).toBe(true);
  }, 240_000);
  /** A second app on server one's database, from fresh module instances: as after a restart, or a second process. */
  async function startAppOn(connectionString: string, publicBase: string) {
    const fresh = await import("../app.js");
    const db = (await import("@paperclipai/db")).createDb(connectionString);
    const http = createServer();
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    const base = `http://127.0.0.1:${address.port}`;
    const app = await fresh.createApp(db, {
      uiMode: "none", serverPort: address.port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      managedPluginAutoInstall: [], authPublicBaseUrl: publicBase,
      storageService: createStorageService(createLocalDiskStorageProvider(join(home, "storage-one-again"))),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId
          ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Made-up person", email: `${userId}@example.test` } }
          : null;
      },
    } as Parameters<typeof createApp>[1]);
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    const started = { name: "one-again", port: address.port, base, db, http, shutdown: async () => {}, cleanup: async () => {} } as Started;
    return {
      started,
      stop: async () => {
        await app.locals.paperclipShutdown?.();
        http.closeAllConnections();
        await new Promise<void>((resolve) => http.close(() => resolve()));
        await db.$client.end({ timeout: 5 });
      },
    };
  }

  it("the other server's refused statements are counted on the half, so a restart between two still marks it for re-issue", async () => {
    const refusing = await fakePeer((kind) => kind === "hello"
      ? { status: 401, json: { error: "Made-up refusal.", code: "assertion_invalid" } } : openAnswer);
    let second: Awaited<ReturnType<typeof startAppOn>> | null = null;
    try {
      const jo = randomUUID(), joAgent = randomUUID();
      await person(one.db, jo);
      await member(one.db, ids.acorn, jo);
      await agent(one.db, ids.acorn, joAgent, "Jo's agent");
      await primary(one.db, ids.acorn, jo, joAgent);
      // The make says hello once, and the other server refuses its statement: the first refusal.
      const made = await make(one, ids.admin1, ids.acorn, { userId: jo, peer: { server: refusing.base, companyId: refusing.companyId, userId: `remote-${randomUUID()}`, companyName: "Juniper" }, checkedAt: checked });
      expect(made.status).toBe(201);
      const linkId = made.body.link.id;
      // Fresh module instances on the same database, as after a restart or in a second server process.
      vi.resetModules();
      second = await startAppOn(one.connectionString!, one.base);
      // Jo's Stop and Restart through it say hello again: the second refusal in a row.
      expect((await call(second.started, "POST", `${links(ids.acorn)}/me/${linkId}/stop`, asSession(jo), {})).status).toBe(200);
      expect((await call(second.started, "POST", `${links(ids.acorn)}/me/${linkId}/restart`, asSession(jo), {})).status).toBe(200);
      const half = (await call(one, "GET", `${links(ids.acorn)}?userId=${jo}`, asSession(ids.admin1))).body.links[0];
      expect([half.reissueNeeded, half.reissueReason, half.state]).toEqual([true, "peer_refused_statement", "needs_reissue"]);
    } finally {
      await second?.stop();
      await refusing.close();
    }
  }, 180_000);

  it("a peer that sends more fresh statements than the cap is refused with 429, and the half holds at most the cap", async () => {
    const peer = await fakePeer();
    try {
      const kim = randomUUID(), kimAgent = randomUUID(), remoteKim = `remote-${randomUUID()}`;
      await person(one.db, kim);
      await member(one.db, ids.acorn, kim);
      await agent(one.db, ids.acorn, kimAgent, "Kim's agent");
      await primary(one.db, ids.acorn, kim, kimAgent);
      const made = await make(one, ids.admin1, ids.acorn, { userId: kim, peer: { server: peer.base, companyId: peer.companyId, userId: remoteKim, companyName: "Juniper" }, checkedAt: checked });
      expect(made.status).toBe(201);
      const linkId = made.body.link.id;
      // Twenty-five fresh hellos in quick succession: five more than the cap of twenty.
      const answers: number[] = [];
      for (let index = 0; index < 25; index += 1) answers.push((await peer.send(one, ids.acorn, kim, remoteKim, { kind: "hello", generation: 0 })).status);
      const rows = await one.db.$client.unsafe(
        "select count(*)::int as n from primary_agent_link_seen_statements where company_id = $1 and link_id = $2", [ids.acorn, linkId],
      ) as unknown as Array<{ n: number }>;
      const audit = (await call(one, "GET", `${links(ids.acorn)}/audit?linkId=${linkId}&limit=500`, asSession(ids.admin1))).body.events.length;
      expect({ held: rows[0]?.n, limited: answers.filter((status) => status === 429).length, audit })
        .toEqual({ held: 20, limited: 5, audit: 1 });
    } finally {
      await peer.close();
    }
  }, 120_000);

  it("Stop gets through after twenty hellos and Restart opens both halves again", async () => {
    const users = await linkedPerson("North");
    const local = await halfOf(one, ids.admin1, ids.acorn, users.one);
    const remote = () => halfOf(two, ids.admin2, ids.bluebird, users.two);
    const before = await remote();
    const held = async () => (await two.db.$client.unsafe(
      "select count(*)::int as n from primary_agent_link_seen_statements where company_id = $1 and link_id = $2",
      [ids.bluebird, before.id],
    ))[0]?.n;
    for (let index = 0; index < 20; index++) {
      const result = await call(one, "POST", `${links(ids.acorn)}/${local.id}/reissue`, asSession(ids.admin1), {});
      expect(result.body.state).toBe("open");
    }
    expect(await held()).toBe(20);
    const action = (name: string) => call(one, "POST", `${links(ids.acorn)}/me/${local.id}/${name}`, asSession(users.one), {});
    expect((await action("stop")).body.links[0].state).toBe("stopped");
    const seen = await remote();
    expect(seen).toMatchObject({ state: "stopped", peerRefusal: "stopped", peerGeneration: local.stopGeneration + 21 });
    expect((await call(two, "GET", `${links(ids.bluebird)}/me`, asSession(users.two))).body.links[0].state).toBe("stopped");
    expect(await held()).toBeLessThanOrEqual(20);
    expect((await action("restart")).body.links[0].state).toBe("open");
    expect((await remote()).state).toBe("open");
  }, 120_000);

  it("a refused restart counts at its own generation even if the other half was already stopped", async () => {
    const users = await linkedPerson("South");
    const local = await halfOf(one, ids.admin1, ids.acorn, users.one);
    const remote = () => halfOf(two, ids.admin2, ids.bluebird, users.two);
    expect((await call(one, "POST", `${links(ids.acorn)}/me/${local.id}/stop`, asSession(users.one), {})).status).toBe(200);
    const first = await remote();
    expect(first.peerRefusal).toBe("stopped");
    for (const action of ["stop", "restart"]) {
      expect((await call(two, "POST", `${links(ids.bluebird)}/me/${first.id}/${action}`, asSession(users.two), {})).status).toBe(200);
    }
    const second = await remote();
    expect(second.peerRefusal).toBe("stopped");
    expect(second.exchange).toMatchObject({
      peerRefusals: first.exchange.peerRefusals + 1, lastPeerRefusalGeneration: first.stopGeneration + 2,
    });
    expect(second.exchange.lastPeerRefusalAt).toBe(second.peerRefusalAt);
    expect(second.peerRefusalAt > first.peerRefusalAt).toBe(true);
  }, 120_000);

  it("a fresh stop at the same peer generation counts once for each local generation", async () => {
    const peer = await fakePeer();
    try {
      const user = randomUUID(), other = randomUUID();
      await person(one.db, user);
      await member(one.db, ids.acorn, user);
      await primary(one.db, ids.acorn, user, agentIds.sharedAcorn);
      const made = await make(one, ids.admin1, ids.acorn, {
        userId: user, peer: { server: peer.base, companyId: peer.companyId, userId: other }, checkedAt: checked,
      });
      expect(made.status).toBe(201);
      const stop = () => peer.send(one, ids.acorn, user, other, { kind: "stop", generation: 1 });
      const read = () => halfOf(one, ids.admin1, ids.acorn, user);
      expect((await stop()).status).toBe(200);
      const first = await read();
      expect((await stop()).status).toBe(200);
      expect(await read()).toEqual(first);
      expect((await call(one, "POST", `${links(ids.acorn)}/me/${first.id}/stop`, asSession(user), {})).status).toBe(200);
      expect((await stop()).status).toBe(200);
      const second = await read();
      expect(second.exchange).toMatchObject({
        peerRefusals: first.exchange.peerRefusals + 1, lastPeerRefusalGeneration: first.stopGeneration + 1,
      });
      expect(second.exchange.lastPeerRefusalAt > first.exchange.lastPeerRefusalAt).toBe(true);
      expect((await stop()).status).toBe(200);
      expect(await read()).toEqual(second);
    } finally {
      await peer.close();
    }
  }, 120_000);

  it("a late refusal cannot undo the confirmation of a newer generation", async () => {
    let release!: () => void;
    let arrived!: () => void;
    const pending = new Promise<void>((resolve) => { release = resolve; });
    const sent = new Promise<void>((resolve) => { arrived = resolve; });
    let calls = 0;
    const peer = await fakePeer(async () => {
      if (++calls !== 2) return openAnswer;
      arrived();
      await pending;
      return { status: 409, json: { code: "paused" } };
    });
    try {
      const user = randomUUID();
      await person(one.db, user);
      await member(one.db, ids.acorn, user);
      await primary(one.db, ids.acorn, user, agentIds.sharedAcorn);
      const made = await make(one, ids.admin1, ids.acorn, {
        userId: user, peer: { server: peer.base, companyId: peer.companyId, userId: randomUUID() }, checkedAt: checked,
      });
      expect(made.status).toBe(201);
      const renew = () => call(one, "POST", `${links(ids.acorn)}/${made.body.link.id}/reissue`, asSession(ids.admin1), {});
      const earlier = renew();
      await sent;
      const current = await renew();
      expect(current.body.state).toBe("open");
      release();
      expect((await earlier).status).toBe(200);
      expect(await halfOf(one, ids.admin1, ids.acorn, user)).toEqual(current.body);
    } finally {
      release();
      await peer.close();
    }
  }, 120_000);

  it("a verified refusal answered after this half's generation moved still ends a run of refused statements", async () => {
    // Each of these the other server sends only after the statement verified.
    const verifiedRefusals: PeerAnswer[] = [
      { status: 409, json: { code: "stopped", error: "This link is stopped." } },
      { status: 409, json: { code: "paused", error: "This link is paused." } },
      { status: 409, json: { code: "stale_generation", error: "This statement is older than one already seen." } },
    ];
    const outcomes: Array<{ code: unknown; hellos: number; reissueNeeded: boolean; reissuesNeeded: number }> = [];
    for (const late of verifiedRefusals) {
      let release!: () => void;
      let arrived!: () => void;
      const pending = new Promise<void>((resolve) => { release = resolve; });
      const sent = new Promise<void>((resolve) => { arrived = resolve; });
      let hellos = 0;
      // The first and third hello are refused statements; the second is held, then refused after it verified.
      const peer = await fakePeer(async (kind) => {
        if (kind !== "hello") return openAnswer;
        hellos += 1;
        if (hellos !== 2) return { status: 401, json: { code: "assertion_invalid", error: "The signed statement was refused." } };
        arrived();
        await pending;
        return late;
      });
      try {
        const user = randomUUID();
        await person(one.db, user);
        await member(one.db, ids.acorn, user);
        await primary(one.db, ids.acorn, user, agentIds.sharedAcorn);
        const made = await make(one, ids.admin1, ids.acorn, {
          userId: user, peer: { server: peer.base, companyId: peer.companyId, userId: randomUUID() }, checkedAt: checked,
        });
        expect(made.status).toBe(201);
        const act = (name: string) => call(one, "POST", `${links(ids.acorn)}/me/${made.body.link.id}/${name}`, asSession(user), {});
        expect((await act("stop")).status).toBe(200);
        const restarted = act("restart");
        await sent;
        // This half's generation moves on while the other server holds its answer to the second hello.
        expect((await act("stop")).status).toBe(200);
        release();
        expect((await restarted).status).toBe(200);
        expect((await act("restart")).status).toBe(200);
        const after = await halfOf(one, ids.admin1, ids.acorn, user);
        outcomes.push({ code: late.json.code, hellos, reissueNeeded: after.reissueNeeded, reissuesNeeded: after.exchange.reissuesNeeded });
      } finally {
        release();
        await peer.close();
      }
    }
    // The two refused statements were not in a row, so the half needs no re-issue.
    expect(outcomes).toEqual(verifiedRefusals.map((late) => ({ code: late.json.code, hellos: 3, reissueNeeded: false, reissuesNeeded: 0 })));
  }, 120_000);

  it("a newer stop supersedes older statements without admitting their replay after re-issue", async () => {
    const peer = await fakePeer();
    try {
      const user = randomUUID(), other = randomUUID();
      await person(one.db, user);
      await member(one.db, ids.acorn, user);
      await primary(one.db, ids.acorn, user, agentIds.sharedAcorn);
      const made = await make(one, ids.admin1, ids.acorn, {
        userId: user, peer: { server: peer.base, companyId: peer.companyId, userId: other }, checkedAt: checked,
      });
      expect(made.status).toBe(201);
      const notice = (generation: number, id = randomUUID()) =>
        peer.send(one, ids.acorn, user, other, { kind: "stop", generation }, id);
      const initial = randomUUID(), latest = randomUUID();
      expect((await notice(1, initial)).status).toBe(200);
      for (let n = 2; n <= 20; n++) expect((await notice(n)).status).toBe(200);
      expect((await notice(21, latest)).status).toBe(200);
      expect((await notice(21, latest)).body.code).toBe("statement_replayed");
      const renewed = await call(one, "POST", `${links(ids.acorn)}/${made.body.link.id}/reissue`, asSession(ids.admin1), {});
      expect(renewed.status).toBe(200);
      expect((await notice(1, initial)).body.code).toBe("stale_generation");
      expect(await halfOf(one, ids.admin1, ids.acorn, user)).toEqual(renewed.body);
    } finally {
      await peer.close();
    }
  }, 120_000);

  it("a copy of an accepted statement that verified in time but waits for the half until its key expired is refused", async () => {
    const peer = await fakePeer();
    const own = createDb(one.connectionString!);
    try {
      const user = randomUUID(), other = randomUUID();
      await person(one.db, user);
      await member(one.db, ids.acorn, user);
      await primary(one.db, ids.acorn, user, agentIds.sharedAcorn);
      const made = await make(one, ids.admin1, ids.acorn, {
        userId: user, peer: { server: peer.base, companyId: peer.companyId, userId: other }, checkedAt: checked,
      });
      expect(made.status).toBe(201);
      const linkId = made.body.link.id;
      // Issued so that the receiver still takes it (until exp + 30 s) for about ten more seconds.
      const issuedAt = Math.floor(Date.now() / 1000) - 60 - 30 + 10;
      const hello = peer.statement(one, ids.acorn, user, other, { kind: "hello", generation: 0 }, randomUUID(), issuedAt);
      expect((await peer.post(hello)).status).toBe(200);
      const keys = await own.$client.unsafe(
        "select expires_at from primary_agent_link_seen_statements where company_id = $1 and link_id = $2", [ids.acorn, linkId],
      ) as unknown as Array<{ expires_at: Date }>;
      expect(keys).toHaveLength(1);
      const keyExpires = new Date(keys[0]!.expires_at).getTime();
      // This test holds the half from its own connection while a copy of the same statement arrives.
      const { copy } = await own.$client.begin(async (tx) => {
        await tx.unsafe("select id from primary_agent_links where company_id = $1 and id = $2 for update", [ids.acorn, linkId]);
        const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
        const copy = peer.post(hello);
        // The copy verified while still current and now waits for the half.
        await vi.waitFor(async () => {
          const [waiting] = await one.db.$client.unsafe(
            "select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid],
          ) as unknown as Array<{ n: number }>;
          expect(waiting?.n).toBe(1);
        }, { timeout: 5_000, interval: 50 });
        // Then on the clock alone, one deadline: until the statement's key has expired.
        while (Date.now() <= keyExpires) await new Promise<void>((resolve) => setTimeout(resolve, keyExpires + 1 - Date.now()));
        return { copy };
      });
      const answer = await copy;
      expect({ status: answer.status, code: answer.body?.code }).toEqual({ status: 401, code: "assertion_invalid" });
    } finally {
      await own.$client.end({ timeout: 5 });
      await peer.close();
    }
  }, 120_000);

  async function storageCompany() {
    await setGuard(one, ids.admin1, true);
    await setGuard(two, ids.admin2, true);
    const id = randomUUID();
    await one.db.insert(companies).values({ id, name: "Birch", issuePrefix: `BR${id.slice(0, 6).toUpperCase()}` });
    return id;
  }

  it("storage: counts stopped halves across addresses and companies, without blocking reads of an existing half", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Member", company, "Birch");
    const half = await halfOf(one, ids.admin1, company, user.one);
    const request = { userId: user.one, peer: { server: two.base, companyId: ids.bluebird, userId: user.two }, checkedAt: checked };
    // Fill the remaining slots with stopped halves, as of a company that moved its server.
    const fill = (n: number, peer: string | null) => one.db.$client.unsafe(`
      insert into primary_agent_links
        (company_id, user_id, peer_server, peer_company_id, peer_user_id, checked_at, local_issuer, person_stopped_at)
      select $1, gen_random_uuid()::text, 'https://old.example.test', coalesce($2::uuid, gen_random_uuid()),
        gen_random_uuid()::text, now(), $3, now() from generate_series(1, $4::int)`, [company, peer, one.base, n]);
    await fill(255, ids.bluebird);
    const other = randomUUID();
    await person(one.db, other);
    await member(one.db, company, other);
    await primary(one.db, company, other, half.primaryAgentId);
    const next = { ...request, userId: other, peer: { ...request.peer, userId: randomUUID() } };
    const peerFull = await make(one, ids.admin1, company, next);
    await fill(768, null);
    const full = await make(one, ids.admin1, company, { ...next, peer: { ...next.peer, companyId: randomUUID() } });
    const again = await make(one, ids.admin1, company, request);
    const [rows] = await one.db.$client.unsafe("select count(*)::int as n from primary_agent_links where company_id = $1", [company]);
    expect.soft([peerFull.body.code, full.body.code]).toEqual(["link_limit", "link_limit"]);
    expect([peerFull.status, full.status, again.status, again.body.link.id, rows?.n]).toEqual([409, 409, 200, half.id, 1024]);
  }, 120_000);

  async function longAdmin(bytes: number) {
    const id = randomUUID().padEnd(bytes, "x");
    await person(one.db, id);
    await one.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    return id;
  }

  it("storage: refuses an oversized maker or audit entry without changing a half or leaving a partial audit", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Member", company, "Birch");
    const half = await halfOf(one, ids.admin1, company, user.one);
    const admin = async (bytes: number) => asSession(await longAdmin(bytes));
    const made = await call(one, "POST", links(company), await admin(1025), {
      userId: user.one, peer: { server: two.base, companyId: randomUUID(), userId: user.two }, checkedAt: checked,
    });
    const changed = await call(one, "POST", `${links(company)}/${half.id}/reissue`, await admin(8500), {});
    const events = (await call(one, "GET", `${links(company)}/audit`, asSession(ids.admin1))).body.events;
    const rows = (await call(one, "GET", links(company), asSession(ids.admin1))).body.links;
    expect.soft([made.body.code, changed.body.code]).toEqual(["link_field_too_long", "link_audit_too_large"]);
    expect([made.status, changed.status, rows.length, rows[0].stopGeneration, events.length])
      .toEqual([422, 422, 1, half.stopGeneration, 1]);
  }, 120_000);

  it("storage: two writers contend for the last audit slot, then a person can still stop", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Member", company, "Birch");
    const half = await halfOf(one, ids.admin1, company, user.one);
    await one.db.$client.unsafe(`
      insert into primary_agent_link_audit_events (company_id, link_id, event, actor_type, actor_id)
      select $1, $2, 'link_reissued', 'user', $3 from generate_series(1, 58)`, [company, half.id, ids.admin1]);
    const reissue = () => call(one, "POST", `${links(company)}/${half.id}/reissue`, asSession(ids.admin1), {});
    const results = await Promise.all([reissue(), reissue()]);
    const stop = await call(one, "POST", `${links(company)}/me/${half.id}/stop`, asSession(user.one), {});
    const audit = await call(one, "GET", `${links(company)}/audit`, asSession(ids.admin1));
    expect.soft(results.find((r) => r.status === 429)?.body.code).toBe("link_change_limit");
    expect([results.map((r) => r.status).sort(), stop.status, stop.body.links[0].state, audit.body.events.length])
      .toEqual([[200, 429], 200, "stopped", 61]);
    const restart = await call(one, "POST", `${links(company)}/me/${half.id}/restart`, asSession(user.one), {});
    expect([restart.status, (await halfOf(one, ids.admin1, company, user.one)).stops.person]).toEqual([200, null]);
  }, 120_000);

  it("storage: admin and personal changes cannot use up each other's restart allowance", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Member", company, "Birch");
    const half = await halfOf(one, ids.admin1, company, user.one);
    const admin = (action: string) => call(one, "POST", `${links(company)}/${half.id}/${action}`, asSession(ids.admin1), {});
    const self = (action: string) => call(one, "POST", `${links(company)}/me/${half.id}/${action}`, asSession(user.one), {});
    for (let i = 0; i < 30; i++) {
      expect((await self("stop")).status).toBe(200);
      expect.soft((await self("restart")).status).toBe(200);
    }
    expect.soft((await admin("reissue")).status).toBe(200);
    expect((await admin("admin-stop")).status).toBe(200);
    expect.soft((await admin("admin-restart")).status).toBe(200);
    expect((await self("stop")).status).toBe(200);
    const limited = await self("restart");
    expect([limited.status, limited.body.code]).toEqual([429, "link_change_limit"]);
    const stopped = await halfOf(one, ids.admin1, company, user.one);
    expect([stopped.stops.admin, !!stopped.stops.person]).toEqual([null, true]);
  }, 120_000);

  it("storage: a half's recorded changes have a fixed total, and at it a person can still stop", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Member", company, "Birch");
    const half = await halfOf(one, ids.admin1, company, user.one);
    const self = (action: string) => call(one, "POST", `${links(company)}/me/${half.id}/${action}`, asSession(user.one), {});
    // Long ago, so the hour's allowance is untouched.
    await one.db.$client.unsafe(`
      insert into primary_agent_link_audit_events (company_id, link_id, event, stop_kind, actor_type, actor_id, created_at)
      select $1, $2, 'link_restarted', 'person', 'user', $3, now() - interval '2 days' from generate_series(1, 4094)`, [company, half.id, user.one]);
    expect([(await self("stop")).status, (await self("restart")).status], "the last two of 4096").toEqual([200, 200]);
    expect((await self("stop")).status).toBe(200);
    const over = await self("restart");
    expect([over.status, over.body.code]).toEqual([409, "link_limit"]);
    expect(!!(await halfOf(one, ids.admin1, company, user.one)).stops.person).toBe(true);
    const admin = await call(one, "POST", `${links(company)}/${half.id}/reissue`, asSession(ids.admin1), {});
    const [rows] = await one.db.$client.unsafe("select count(*)::int as n from primary_agent_link_audit_events where link_id = $1 and stop_kind = 'person'", [half.id]) as unknown as Array<{ n: number }>;
    expect([admin.status, rows!.n], "an admin's changes count apart, and nothing was deleted").toEqual([200, 4097]);
  }, 120_000);

  it("a start takes the expired replay keys of every company and leaves the others", async () => {
    const halves: Array<{ company: string; id: string }> = [];
    for (const name of ["Rowan", "Alder"]) {
      const company = await storageCompany();
      const user = await linkedPerson(name, company, "Birch");
      halves.push({ company, id: (await halfOf(one, ids.admin1, company, user.one)).id });
    }
    for (const half of halves) {
      await one.db.$client.unsafe(`insert into primary_agent_link_seen_statements (company_id, link_id, jti, expires_at)
        values ($1, $2, 'made-up-old', now() - interval '1 minute'), ($1, $2, 'made-up-new', now() + interval '10 minutes')`, [half.company, half.id]);
    }
    await purgeExpiredLinkStatements(one.db);
    const left = await one.db.$client.unsafe("select jti from primary_agent_link_seen_statements where jti like 'made-up-%'") as unknown as Array<{ jti: string }>;
    expect(left.map((row) => row.jti)).toEqual(["made-up-new", "made-up-new"]);
  }, 120_000);

  it("storage: long ids cannot prevent an admin stop or company Off, and both keep full attribution", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Member", company, "Birch");
    const half = await halfOf(one, ids.admin1, company, user.one);
    const admin = await longAdmin(1025);
    const owner = await longAdmin(8500);
    const stopped = await call(one, "POST", `${links(company)}/${half.id}/admin-stop`, asSession(admin), {});
    const off = await call(one, "PUT", `/api/companies/${company}/primary-agents-cross-company`, asSession(owner), { enabled: false });
    expect.soft([stopped.status, stopped.body.code, off.status, off.body.code]).toEqual([200, undefined, 200, undefined]);
    const saved = await halfOf(one, ids.admin1, company, user.one);
    expect.soft(saved.stops.admin?.byUserId === admin).toBe(true);
    expect.soft(saved.blocks).toContain("company_setting_off");
    const events = (await call(one, "GET", `${links(company)}/audit`, asSession(ids.admin1))).body.events;
    expect.soft(events.find((e: any) => e.event === "link_stopped")?.actorId === admin).toBe(true);
    expect.soft(events.find((e: any) => e.event === "company_setting_changed")?.actorId === owner).toBe(true);
    const [sizes] = await one.db.$client.unsafe(`
      select octet_length(l.admin_stopped_by_user_id) as admin, max(octet_length(a.actor_id)) as actor
      from primary_agent_links l join primary_agent_link_audit_events a on a.company_id = l.company_id
      where l.id = $1 group by l.id`, [half.id]);
    expect(sizes?.admin).toBeLessThanOrEqual(1024);
    expect(sizes?.actor).toBeLessThanOrEqual(1024);
  }, 120_000);

  it("storage: first signing respects a full ring and reclaims only old retired keys", async () => {
    const rings = [];
    for (const expired of [0, 1]) {
      const company = await storageCompany();
      // Only retired rows: first use must acquire a slot to publish an active key.
      await one.db.$client.unsafe(`
        insert into primary_agent_link_signing_keys
          (company_id, key_id, algorithm, public_jwk, private_key_material, status, status_changed_at)
        select $1, gen_random_uuid()::text, 'ES256', '{}', '{}', 'retired',
          now() - case when n <= $2::int then interval '25 hours' else interval '1 hour' end
        from generate_series(1, 32) as n`, [company, expired]);
      const userId = randomUUID(), agentId = randomUUID();
      await person(one.db, userId);
      await member(one.db, company, userId);
      await agent(one.db, company, agentId, "Primary");
      await primary(one.db, company, userId, agentId);
      const made = await make(one, ids.admin1, company, {
        userId, peer: { server: two.base, companyId: ids.bluebird, userId: randomUUID() }, checkedAt: checked,
      });
      // Sending is best effort after commit: even a full ring must not undo the make.
      expect(made.status).toBe(201);
      const [row] = await one.db.$client.unsafe(`
        select count(*)::int as n, count(*) filter (where status = 'active')::int as active,
          max(pg_column_size(k)) as bytes from primary_agent_link_signing_keys k where company_id = $1`, [company]);
      expect(row?.bytes).toBeLessThanOrEqual(4096);
      rings.push([row?.n, row?.active]);
    }
    expect(rings).toEqual([[32, 0], [32, 1]]);
  }, 120_000);

  it("served OpenAPI lists link limits on the operations that return them", async () => {
    const spec = await call(one, "GET", "/api/openapi.json", asSession(ids.admin1));
    expect(spec.status).toBe(200);
    const company = "/api/companies/{companyId}";
    const halves = links("{companyId}");
    const paths = spec.body.paths;
    const makeHalf = paths[halves].post;
    const adminRestart = paths[`${halves}/{linkId}/admin-restart`].post;
    const reissue = paths[`${halves}/{linkId}/reissue`].post;
    const companySwitch = paths[`${company}/primary-agents-cross-company`].put;
    const changes = [
      makeHalf, adminRestart, reissue, companySwitch,
      paths[`${halves}/me/{linkId}/restart`].post,
      paths["/api/instance/settings/general"].patch,
      paths["/api/instance/settings/experimental"].patch,
    ];
    const exchange = paths["/api/primary-agent-link-exchange"].post;
    expect.soft(exchange.responses[429]?.description).toContain("statement_limit");
    for (const op of changes) {
      const description = op.responses[429]?.description;
      expect.soft(description, op.summary).toContain("link_change_limit");
      expect.soft(description, op.summary).toContain("60");
      expect.soft(description, op.summary).toContain("each switch");
      expect.soft(op.responses[409]?.description, op.summary).toContain("4,096 recorded changes");
    }
    const own = paths[`${company}/primary-agent-account-links`].post, claim = paths[`${company}/primary-agent-account-links/claims`].post;
    expect.soft(own.responses[403]?.description).toContain("not_link_person");
    for (const op of [own, claim]) expect.soft(op.description, op.summary).toContain("422 self_link, invalid_peer_server");
    // Another server needs a round of Link my accounts, so none of its answers come through here. A success is not an open link.
    for (const op of [own, claim]) expect.soft(op.description, op.summary).toContain("403 round_required");
    for (const op of [own, claim]) expect.soft(op.responses[403]?.description, op.summary).toContain("round_required");
    expect.soft(own.responses[502]).toBeUndefined();
    expect.soft(own.description).toContain("does not say that the link is open");
    // How long an older or unused claim stays is not promised.
    expect.soft(claim.description).toContain("Rely only on the newest claim");
    for (const status of [400, 403, 503]) expect.soft(paths["/api/primary-agent-link-exchange"].post.responses[status], `exchange ${status}`).toBeDefined();
    expect.soft(makeHalf.responses[409]?.description).toContain("link_limit");
    const adminStop = paths[`${halves}/{linkId}/admin-stop`].post;
    expect(adminStop.responses[422]).toBeUndefined();
    for (const op of [makeHalf, reissue]) {
      expect.soft(op.responses[422]?.description, op.summary).toContain("link_field_too_long");
    }
    for (const op of [adminRestart, reissue, companySwitch]) {
      expect.soft(op.responses[422]?.description, op.summary).toContain("link_audit_too_large");
    }
    expect(adminStop.responses[429]).toBeUndefined();
    expect(paths[`${halves}/me/{linkId}/stop`].post.responses[429]).toBeUndefined();
    expect(paths[`${company}/workload-identity/rotation`].post.responses[429]).toBeUndefined();
  });

  it("storage: a company that uses up its own switch's changes does not hold back the server's kill switch or guard", async () => {
    const company = await storageCompany();
    const user = await linkedPerson("Sage", company, "Birch");
    await halfOf(one, ids.admin1, company, user.one);
    const owner = randomUUID();
    await person(one.db, owner);
    await member(one.db, company, owner, "owner");
    const own = (on: boolean) => call(one, "PUT", `/api/companies/${company}/primary-agents-cross-company`, asSession(owner), { enabled: on });
    // The owner uses up the company's own switch: 60 changes, the last one back on.
    const used = new Set<number>();
    for (let change = 1; change <= 60; change += 1) used.add((await own(change % 2 === 0)).status);
    // The instance admin cuts contact for the whole server and allows it again, with the kill switch and with the guard.
    const admin = [await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: true }), await setGeneral(one, ids.admin1, { primaryAgentLinksStopped: false }),
      await setGuard(one, ids.admin1, false), await setGuard(one, ids.admin1, true)].map((res) => res.status);
    const off = await own(false);
    const on = await own(true);
    expect({ used, admin, off: off.status, on: [on.status, on.body.code] })
      .toEqual({ used: new Set([200]), admin: [200, 200, 200, 200], off: 200, on: [429, "link_change_limit"] });
  }, 120_000);
});
