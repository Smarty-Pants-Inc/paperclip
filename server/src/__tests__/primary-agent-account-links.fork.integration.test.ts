// test-budget:allow-standalone-db: one assembled server for one-server links, or two assembled servers each with its own embedded database and its own 127.0.0.1 listener, talking real HTTP
import { createHash, generateKeyPairSync, randomUUID, sign } from "node:crypto";
import { createServer, type Server as HttpServer } from "node:http";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentApiKeys, agents, authUsers, boardApiKeys, companies, companyMemberships, createDb, instanceUserRoles,
  authSessions, personLinks as rounds, primaryAgentAccountLinks, primaryAgentLinks, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { createApp } from "../app.js";
import { errorHandler } from "../middleware/index.js";
import { primaryAgentLinkRoutes } from "../routes/primary-agent.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { guardedRemoteHttpFetch } from "../services/remote-http-fetch.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real call out, counted: every statement and every key set this server asks another one for goes through it.
vi.mock("../services/remote-http-fetch.js", async (original) => {
  const real = await original<typeof import("../services/remote-http-fetch.js")>();
  return { ...real, guardedRemoteHttpFetch: vi.fn(real.guardedRemoteHttpFetch) };
});

const SESSION_HEADER = "x-test-session-user";
const EXCHANGE = "/api/primary-agent-link-exchange";
const support = await getEmbeddedPostgresTestSupport();

type Started = {
  name?: string;
  port: number;
  base: string;
  db: Db;
  connectionString?: string;
  http: HttpServer;
  shutdown: () => Promise<void>;
  cleanup: () => Promise<void>;
};

type Answer = { status: number; body: any };

(support.supported ? describe : describe.skip)("a signed-in person links their own two companies on one server", () => {
  let home: string;
  let one: Started;
  const ids = {
    acorn: randomUUID(), aspen: randomUUID(),
    admin: randomUUID(), owner: randomUUID(), ada: randomUUID(), ben: randomUUID(), cara: randomUUID(),
    dina: randomUUID(), finn: randomUUID(), outsider: randomUUID(), gus: randomUUID(), hana: randomUUID(),
    jon: randomUUID(), lena: randomUUID(), max: randomUUID(), nora: randomUUID(), jules: randomUUID(),
    ivy: randomUUID(), cedar: randomUUID(),
  };
  const agentIds = {
    adaAcorn: randomUUID(), adaAspen: randomUUID(),
    gusAcorn: randomUUID(), gusAspen: randomUUID(),
    hanaAcorn: randomUUID(), hanaAspen: randomUUID(),
    jonAcorn: randomUUID(), jonAspen: randomUUID(), jonAcornNext: randomUUID(),
    lenaAcorn: randomUUID(), lenaAspen: randomUUID(),
    maxAcorn: randomUUID(), maxAspen: randomUUID(),
    noraAcorn: randomUUID(), noraAspen: randomUUID(),
    julesAcorn: randomUUID(), julesAspen: randomUUID(),
    ivyAcorn: randomUUID(), ivyAspen: randomUUID(),
    benAcorn: randomUUID(), dinaAcorn: randomUUID(), dinaAspen: randomUUID(),
    finnAcorn: randomUUID(), finnAspen: randomUUID(),
  };
  const tokens: Record<string, string> = {};
  const checked = "2026-12-01T00:00:00.000Z";

  async function startServer(): Promise<Started> {
    const database = await startEmbeddedPostgresTestDatabase("primary-agent-account-links-");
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
      storageService: createStorageService(createLocalDiskStorageProvider(join(home, "storage-one"))),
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
      port: address.port, base, db, http, connectionString: database.connectionString,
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
  async function boardKey(db: Db, userId: string) {
    const token = `board-${randomUUID()}`;
    await db.insert(boardApiKeys).values({ userId, name: "Made-up board key", keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  const asSession = (userId: string) => ({ [SESSION_HEADER]: userId });
  const asBearer = (token: string) => ({ authorization: `Bearer ${token}` });

  async function call(method: string, path: string, headers: Record<string, string> = {}, body?: unknown): Promise<Answer> {
    const res = await fetch(`${one.base}${path}`, {
      method,
      headers: { "content-type": "application/json", origin: one.base, ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    const text = await res.text();
    let parsed: unknown = text;
    try { parsed = text ? JSON.parse(text) : null; } catch { parsed = text; }
    return { status: res.status, body: parsed };
  }

  const links = (companyId: string) => `/api/companies/${companyId}/primary-agent-links`;
  const accountLinks = (companyId: string) => `/api/companies/${companyId}/primary-agent-account-links`;
  const linkOwn = (companyId: string, userId: string, body: unknown) =>
    call("POST", accountLinks(companyId), asSession(userId), body);
  const peerOf = (companyId: string, userId: string, companyName?: string) => ({
    peer: { companyId, userId, ...(companyName ? { companyName } : {}) },
  });
  const makeAsAdmin = (companyId: string, userId: string, peerCompanyId: string, peerUserId = userId) =>
    call("POST", links(companyId), asSession(ids.admin), {
      userId,
      peer: { server: one.base, companyId: peerCompanyId, userId: peerUserId, companyName: peerCompanyId === ids.aspen ? "Aspen" : "Acorn" },
      checkedAt: checked,
    });
  const setGeneral = (body: unknown) => call("PATCH", "/api/instance/settings/general", asSession(ids.admin), body);
  const setGuard = (on: boolean) =>
    call("PATCH", "/api/instance/settings/experimental", asSession(ids.admin), { enablePrimaryAgentLinks: on });
  const setCompanySetting = (companyId: string, enabled: boolean) =>
    call("PUT", `/api/companies/${companyId}/primary-agents-cross-company`, asSession(ids.owner), { enabled });
  const adminLinksOf = async (companyId: string, userId: string) => {
    const res = await call("GET", `${links(companyId)}?userId=${userId}`, asSession(ids.admin));
    expect(res.status).toBe(200);
    return res.body.links as any[];
  };
  const ownLinks = async (companyId: string, userId: string) => {
    const res = await call("GET", `${links(companyId)}/me`, asSession(userId));
    expect(res.status).toBe(200);
    return res.body.links as any[];
  };
  async function rawLinks(userId: string) {
    return await one.db.$client.unsafe(
      "select id, company_id, user_id, primary_agent_id, peer_server, peer_company_id, peer_user_id, checked_at, "
      + "made_by_user_id, made_by_kind, account_link_id, stop_generation, peer_generation, confirmed_generation "
      + "from primary_agent_links where user_id = $1 order by company_id",
      [userId],
    ) as unknown as Array<Record<string, any>>;
  }
  async function rawCount(table: string, column: string, value: string): Promise<number> {
    const rows = await one.db.$client.unsafe(
      `select count(*)::int as n from ${table} where ${column} = $1`, [value],
    ) as unknown as Array<{ n: number }>;
    return rows[0]?.n ?? 0;
  }

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-primary-agent-account-links-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(home, "master.key"));
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", "");
    vi.stubEnv("PAPERCLIP_AUTH_PUBLIC_BASE_URL", "");
    vi.stubEnv("PAPERCLIP_API_URL", "");
    vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK", "true");
    one = await startServer();

    const db = one.db;
    const userIds = [ids.admin, ids.owner, ids.ada, ids.ben, ids.cara, ids.dina, ids.finn, ids.outsider,
      ids.gus, ids.hana, ids.jon, ids.lena, ids.max, ids.nora, ids.jules, ids.ivy];
    for (const id of userIds) await person(db, id);
    await db.insert(instanceUserRoles).values({ userId: ids.admin, role: "instance_admin" });
    await db.insert(companies).values([
      { id: ids.acorn, name: "Acorn", issuePrefix: `AC${ids.acorn.slice(0, 4).toUpperCase()}` },
      { id: ids.aspen, name: "Aspen", issuePrefix: `AS${ids.aspen.slice(0, 4).toUpperCase()}` },
    ]);
    await member(db, ids.acorn, ids.owner, "owner");
    await member(db, ids.aspen, ids.owner, "owner");
    await member(db, ids.acorn, ids.admin, "owner");
    await member(db, ids.aspen, ids.admin, "owner");
    await member(db, ids.acorn, ids.ben);
    await member(db, ids.acorn, ids.cara);
    for (const id of [ids.ada, ids.dina, ids.finn, ids.gus, ids.hana, ids.jon, ids.lena, ids.max, ids.nora, ids.jules, ids.ivy]) {
      await member(db, ids.acorn, id);
      await member(db, ids.aspen, id);
    }
    await agent(db, ids.acorn, agentIds.adaAcorn, "Ada's Acorn agent");
    await agent(db, ids.aspen, agentIds.adaAspen, "Ada's Aspen agent");
    await agent(db, ids.acorn, agentIds.gusAcorn, "Gus's Acorn agent");
    await agent(db, ids.aspen, agentIds.gusAspen, "Gus's Aspen agent");
    await agent(db, ids.acorn, agentIds.hanaAcorn, "Hana's Acorn agent");
    await agent(db, ids.aspen, agentIds.hanaAspen, "Hana's Aspen agent");
    await agent(db, ids.acorn, agentIds.jonAcorn, "Jon's Acorn agent");
    await agent(db, ids.aspen, agentIds.jonAspen, "Jon's Aspen agent");
    await agent(db, ids.acorn, agentIds.jonAcornNext, "Jon's next Acorn agent");
    await agent(db, ids.acorn, agentIds.lenaAcorn, "Lena's Acorn agent");
    await agent(db, ids.aspen, agentIds.lenaAspen, "Lena's Aspen agent");
    await agent(db, ids.acorn, agentIds.maxAcorn, "Max's Acorn agent");
    await agent(db, ids.aspen, agentIds.maxAspen, "Max's Aspen agent");
    await agent(db, ids.acorn, agentIds.noraAcorn, "Nora's Acorn agent");
    await agent(db, ids.aspen, agentIds.noraAspen, "Nora's Aspen agent");
    await agent(db, ids.acorn, agentIds.julesAcorn, "Jules's Acorn agent");
    await agent(db, ids.aspen, agentIds.julesAspen, "Jules's Aspen agent");
    await agent(db, ids.acorn, agentIds.ivyAcorn, "Ivy's Acorn agent");
    await agent(db, ids.aspen, agentIds.ivyAspen, "Ivy's Aspen agent");
    await agent(db, ids.acorn, agentIds.benAcorn, "Ben's Acorn agent");
    await agent(db, ids.acorn, agentIds.dinaAcorn, "Dina's Acorn agent");
    await agent(db, ids.aspen, agentIds.dinaAspen, "Dina's Aspen agent");
    await agent(db, ids.acorn, agentIds.finnAcorn, "Finn's Acorn agent");
    await agent(db, ids.aspen, agentIds.finnAspen, "Finn's Aspen agent");
    await primary(db, ids.acorn, ids.ada, agentIds.adaAcorn);
    await primary(db, ids.aspen, ids.ada, agentIds.adaAspen);
    await primary(db, ids.acorn, ids.gus, agentIds.gusAcorn);
    await primary(db, ids.aspen, ids.gus, agentIds.gusAspen);
    await primary(db, ids.acorn, ids.hana, agentIds.hanaAcorn);
    await primary(db, ids.aspen, ids.hana, agentIds.hanaAspen);
    await primary(db, ids.acorn, ids.jon, agentIds.jonAcorn);
    await primary(db, ids.aspen, ids.jon, agentIds.jonAspen);
    await primary(db, ids.acorn, ids.lena, agentIds.lenaAcorn);
    await primary(db, ids.aspen, ids.lena, agentIds.lenaAspen);
    await primary(db, ids.acorn, ids.max, agentIds.maxAcorn);
    await primary(db, ids.aspen, ids.max, agentIds.maxAspen);
    await primary(db, ids.acorn, ids.nora, agentIds.noraAcorn);
    await primary(db, ids.aspen, ids.nora, agentIds.noraAspen);
    await primary(db, ids.acorn, ids.jules, agentIds.julesAcorn);
    await primary(db, ids.aspen, ids.jules, agentIds.julesAspen);
    await primary(db, ids.acorn, ids.ivy, agentIds.ivyAcorn);
    await primary(db, ids.aspen, ids.ivy, agentIds.ivyAspen);
    await primary(db, ids.acorn, ids.ben, agentIds.benAcorn);
    await primary(db, ids.acorn, ids.dina, agentIds.dinaAcorn);
    await primary(db, ids.aspen, ids.finn, agentIds.finnAspen);
    tokens.adaAgent = await agentKey(db, ids.acorn, agentIds.adaAcorn, ids.ada);
    tokens.adaBoard = await boardKey(db, ids.ada);
  }, 300_000);

  afterAll(async () => {
    if (one) {
      await one.shutdown();
      one.http.closeAllConnections();
      await new Promise<void>((resolve) => one.http.close(() => resolve()));
      await one.cleanup();
    }
    vi.unstubAllEnvs();
    if (home) await rm(home, { recursive: true, force: true });
  }, 120_000);

  it("the guard is off on a fresh server; once an instance admin turns it on, a person links their own accounts without one", async () => {
    const early = [
      await makeAsAdmin(ids.acorn, ids.ivy, ids.aspen),
      await linkOwn(ids.acorn, ids.jules, peerOf(ids.aspen, ids.jules, "Aspen")),
    ];
    expect(early.map((res) => [res.status, res.body?.code])).toEqual([[422, "links_disabled"], [422, "links_disabled"]]);
    expect((await call("GET", "/api/instance/settings/experimental", asSession(ids.admin))).body?.enablePrimaryAgentLinks).toBe(false);
    const on = await setGuard(true);
    expect([on.status, on.body?.enablePrimaryAgentLinks]).toEqual([200, true]);
    const adminMade = await makeAsAdmin(ids.acorn, ids.ivy, ids.aspen);
    expect({ status: adminMade.status, created: adminMade.body?.created, code: adminMade.body?.code })
      .toEqual({ status: 201, created: true, code: undefined });
    // Every company starts on, so the person needs nothing else from an admin.
    const jules = await linkOwn(ids.acorn, ids.jules, peerOf(ids.aspen, ids.jules, "Aspen"));
    expect({ status: jules.status, code: jules.body?.code }).toEqual({ status: 201, code: undefined });
    // Off again: existing halves pause.
    expect((await setGuard(false)).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.jules)).map((link: any) => [link.state, link.blocks])).toEqual([["paused", ["links_disabled"]]]);
    expect((await ownLinks(ids.aspen, ids.jules)).map((link: any) => [link.state, link.blocks])).toEqual([["paused", ["links_disabled"]]]);
    const refused = await linkOwn(ids.acorn, ids.lena, peerOf(ids.aspen, ids.lena, "Aspen"));
    expect({ status: refused.status, code: refused.body?.code }).toEqual({ status: 422, code: "links_disabled" });
    expect((await setGuard(true)).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.jules)).map((link: any) => link.state)).toEqual(["open"]);
    expect((await ownLinks(ids.aspen, ids.jules)).map((link: any) => link.state)).toEqual(["open"]);
  }, 120_000);

  it("ONE call links a signed-in person's two companies on one server: both halves in one transaction, person-made, confirmed", async () => {
    const before = await rawCount("primary_agent_links", "user_id", ids.ada);
    expect(before).toBe(0);
    const res = await linkOwn(ids.acorn, ids.ada, peerOf(ids.aspen, ids.ada, "Aspen"));
    expect({ status: res.status, created: res.body?.created }).toEqual({ status: 201, created: true });
    const rows = await rawLinks(ids.ada);
    expect(rows).toHaveLength(2);
    expect(rows.map((row) => row.company_id).sort()).toEqual([ids.acorn, ids.aspen].sort());
    // Both halves are person-made by this one call and share the one account-link row.
    expect(rows.map((row) => row.made_by_kind)).toEqual(["person", "person"]);
    expect(rows.map((row) => row.made_by_user_id)).toEqual([ids.ada, ids.ada]);
    expect(rows[0]!.account_link_id).toEqual(expect.any(String));
    expect(rows[1]!.account_link_id).toBe(rows[0]!.account_link_id);
    expect(await rawCount("primary_agent_account_links", "id", rows[0]!.account_link_id)).toBe(1);
    const accountLink = (await one.db.$client.unsafe(
      "select id, company_id, user_id, peer_server, peer_company_id, peer_user_id, accepted_at from primary_agent_account_links where id = $1",
      [rows[0]!.account_link_id],
    ) as unknown as Array<Record<string, any>>)[0]!;
    expect([accountLink.company_id, accountLink.user_id, accountLink.peer_server, accountLink.peer_company_id, accountLink.peer_user_id])
      .toEqual([ids.acorn, ids.ada, one.base, ids.aspen, ids.ada]);
    expect(accountLink.accepted_at).toBeTruthy();
    // Reciprocal halves, each bound to the person's primary agent in that company.
    const acorn = rows.find((row) => row.company_id === ids.acorn)!;
    const aspen = rows.find((row) => row.company_id === ids.aspen)!;
    expect([acorn.primary_agent_id, acorn.peer_company_id, acorn.peer_user_id, acorn.peer_server])
      .toEqual([agentIds.adaAcorn, ids.aspen, ids.ada, one.base]);
    expect([aspen.primary_agent_id, aspen.peer_company_id, aspen.peer_user_id, aspen.peer_server])
      .toEqual([agentIds.adaAspen, ids.acorn, ids.ada, one.base]);
    // checkedAt is the person's own link time, not an operator's earlier evidence date.
    expect(new Date(acorn.checked_at).getTime()).toBeGreaterThan(Date.now() - 60_000);
    // Both halves confirmed by the automatic hello.
    expect(rows.every((row) => row.peer_generation !== null && row.confirmed_generation === row.stop_generation)).toBe(true);
    expect((await ownLinks(ids.acorn, ids.ada)).map((link: any) => link.state)).toEqual(["open"]);
    expect((await ownLinks(ids.aspen, ids.ada)).map((link: any) => link.state)).toEqual(["open"]);
    const audit = await one.db.$client.unsafe(
      "select event, actor_type, actor_id from primary_agent_link_audit_events where link_id = any($1::uuid[]) and event = 'link_made'",
      [rows.map((row) => row.id)],
    ) as unknown as Array<{ event: string; actor_type: string; actor_id: string }>;
    expect(audit).toHaveLength(2);
    expect(audit.every((event) => event.actor_type === "user" && event.actor_id === ids.ada)).toBe(true);
    // Calling again is idempotent: same two halves, no new link row.
    const again = await linkOwn(ids.acorn, ids.ada, peerOf(ids.aspen, ids.ada, "Aspen"));
    expect({ status: again.status, created: again.body?.created, remade: again.body?.remade })
      .toEqual({ status: 200, created: false, remade: false });
    expect(await rawLinks(ids.ada)).toHaveLength(2);
    expect(await rawCount("primary_agent_account_links", "user_id", ids.ada)).toBe(1);
  }, 120_000);

  it("a guard that an admin turned on stays on when an older build's save drops it from the settings text; stored stops stay", async () => {
    expect((await setGuard(true)).status).toBe(200);
    for (const userId of [ids.max, ids.nora]) {
      expect((await makeAsAdmin(ids.acorn, userId, ids.aspen)).status).toBe(201);
      expect((await makeAsAdmin(ids.aspen, userId, ids.acorn)).status).toBe(201);
    }
    // Nora stops hers as a person before that save.
    const noraAcorn = (await adminLinksOf(ids.acorn, ids.nora))[0]!;
    expect((await call("POST", `${links(ids.acorn)}/me/${noraAcorn.id}/stop`, asSession(ids.nora), {})).status).toBe(200);
    // An older build saves the text whole, without the guard.
    await one.db.$client.unsafe(
      "update instance_settings set experimental = coalesce(experimental, '{}'::jsonb) - 'enablePrimaryAgentLinks' where singleton_key = 'default'",
    );
    await new Promise<void>((resolve) => setTimeout(resolve, 2_100));
    expect((await adminLinksOf(ids.acorn, ids.max)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["open", []]]);
    expect((await adminLinksOf(ids.aspen, ids.max)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["open", []]]);
    // A stored person stop is never cleared by it.
    expect((await adminLinksOf(ids.acorn, ids.nora)).map((link: any) => [link.state, link.stoppedBy]))
      .toEqual([["stopped", "person"]]);
    expect((await adminLinksOf(ids.aspen, ids.nora)).map((link: any) => [link.state, link.peerRefusal]))
      .toEqual([["stopped", "stopped"]]);
  }, 120_000);

  it("takes only an account id where one is typed: an email address or a name is refused before anything is stored or sent", async () => {
    const claims = `${accountLinks(ids.acorn)}/claims`;
    const before = [await one.db.select().from(primaryAgentLinks), await one.db.select().from(primaryAgentAccountLinks)].map((rows) => rows.length);
    for (const typed of ["ivy@example.invalid", "Ivy Example", "ivy.example", "ivy:1", "-ivy", "ivy/1"]) {
      const answers = [
        await makeAsAdmin(ids.acorn, ids.lena, ids.aspen, typed),
        await linkOwn(ids.acorn, ids.lena, peerOf(ids.aspen, typed, "Aspen")),
        await call("POST", claims, asSession(ids.lena), { peer: { server: "https://birch.example.invalid", companyId: ids.aspen, userId: typed } }),
      ];
      expect(answers.map((res) => res.status), typed).toEqual([400, 400, 400]);
    }
    expect([await one.db.select().from(primaryAgentLinks), await one.db.select().from(primaryAgentAccountLinks)].map((rows) => rows.length)).toEqual(before);
  }, 60_000);

  it("links only with servers its operator listed, and with none beside itself by default", async () => {
    const birch = "https://birch.example.invalid", birchCompany = randomUUID();
    const tries = async () => [
      await call("POST", links(ids.acorn), asSession(ids.admin), { userId: ids.lena, peer: { server: birch, companyId: birchCompany, userId: "lena-there" }, checkedAt: checked }),
      await linkOwn(ids.acorn, ids.lena, { peer: { server: birch, companyId: birchCompany, userId: "lena-there" }, claimToken: "made-up" }),
      await call("POST", `${accountLinks(ids.acorn)}/claims`, asSession(ids.lena), { peer: { server: birch, companyId: birchCompany, userId: "lena-there" } }),
    ];
    const half = async () => (await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.peerServer, birch)))[0];
    // A statement in Birch's name, unsigned: enough to see whether this server would look for its keys.
    const calledByBirch = async (kind = "hello", body = JSON.stringify({ kind: "hello", generation: 1 })) => {
      const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
      const now = Math.floor(Date.now() / 1000);
      const statement = [part({ typ: "paperclip-primary-agent-link+jwt", alg: "ES256", kid: "k" }), part({
        iss: `${birch}/oidc/companies/${birchCompany}/primary-agent-links`, sub: "primary-agent-link-user:lena-there",
        aud: `${one.base}/api/primary-agent-link-exchange`, to_company: ids.acorn, to_user: ids.lena, kind,
        body_sha256: createHash("sha256").update(body).digest("hex"), iat: now, nbf: now, exp: now + 60, jti: randomUUID() }), "AA"].join(".");
      const res = await fetch(`${one.base}/api/primary-agent-link-exchange`, { method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": statement }, body });
      const answer = await res.json() as { code?: string };
      expect(res.headers.get("server-timing"), "the exchange answers without it").toBeNull();
      answers.push([res.status, answer]);
      return [res.status, answer.code];
    };
    const answers: unknown[] = [];
    /** The answers to a hello, and to an account exchange without JSON, without a code and with a made-up one. */
    const allAnswers = async () => {
      answers.length = 0;
      await calledByBirch();
      for (const body of ["no JSON", JSON.stringify({ kind: "account_link", generation: 0 }), JSON.stringify({ kind: "account_link", generation: 0, claimToken: "made-up" })]) await calledByBirch("account_link", body);
      return structuredClone(answers);
    };
    const callsOut = () => vi.mocked(guardedRemoteHttpFetch).mock.calls.filter(([url]) => String(url).startsWith(`${birch}/`)).length;
    for (const list of [undefined, "", "https://birch.example", "http://birch.example.invalid", "https://birch.example.invalid.evil.example"]) {
      if (list !== undefined) vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS", list);
      expect((await tries()).map((res) => [res.status, res.body?.code]), String(list))
        .toEqual([[422, "peer_server_not_approved"], [403, "round_required"], [403, "round_required"]]);
      expect([await half(), await calledByBirch(), callsOut()], String(list)).toEqual([undefined, [404, "no_link"], 0]);
    }
    const withoutList = await allAnswers();
    expect((await fetch(`${one.base}/api/health`)).headers.get("server-timing"), "every other address has it").toContain("dur=");
    vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS", "https://cedar.example.invalid, https://BIRCH.example.invalid/");
    try {
      expect(await allAnswers(), "the same answers with a list").toEqual(withoutList);
      expect((await tries()).map((res) => res.body?.code)).not.toContain("peer_server_not_approved");
      const made = await half();
      expect(made?.peerCompanyId).toBe(birchCompany);
      expect((await calledByBirch())[1]).not.toBe("no_link");
      const mine = async (act: "stop" | "restart") => (await call("POST", `${links(ids.acorn)}/me/${made!.id}/${act}`, asSession(ids.lena), {})).status;
      const listed = callsOut();
      expect([listed > 0, await mine("stop"), await mine("restart"), callsOut() > listed]).toEqual([true, 200, 200, true]);
      // Taken off the list: not answered and not called, neither for its keys nor with a stop or a hello. The half can still be stopped.
      vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS", "https://cedar.example.invalid");
      const before = callsOut();
      expect([await calledByBirch(), await mine("stop"), await mine("restart"), await mine("stop")]).toEqual([[404, "no_link"], 200, 200, 200]);
      // The account exchange reads the list too.
      const code = "the right code";
      await one.db.insert(primaryAgentAccountLinks).values({ companyId: ids.acorn, userId: ids.lena, peerServer: birch, peerCompanyId: birchCompany,
        peerUserId: "lena-there", claimTokenHash: createHash("sha256").update(code).digest("hex"), claimExpiresAt: new Date(Date.now() + 600_000) });
      expect(await calledByBirch("account_link", JSON.stringify({ kind: "account_link", generation: 0, claimToken: code }))).toEqual([403, "claim_invalid"]);
      expect(callsOut() - before).toBe(0);
    } finally {
      await one.db.delete(primaryAgentLinks).where(eq(primaryAgentLinks.peerServer, birch));
      await one.db.delete(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.peerServer, birch));
      vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS", "");
    }
  }, 60_000);

  it("refuses the person route's bad callers, inactive members, missing primary agents, switches, other people and other servers — and leaves no half", async () => {
    const lenaBody = peerOf(ids.aspen, ids.lena, "Aspen");
    // Agents and API keys cannot use the person route.
    const byAgent = await call("POST", accountLinks(ids.acorn), asBearer(tokens.adaAgent), lenaBody);
    const byBoardKey = await call("POST", accountLinks(ids.acorn), asBearer(tokens.adaBoard), lenaBody);
    expect([byAgent.status, byAgent.body?.code, byBoardKey.status, byBoardKey.body?.code])
      .toEqual([403, "signed_in_person_required", 403, "signed_in_person_required"]);
    // A signed-in non-member of the company gets no route access.
    expect((await linkOwn(ids.acorn, ids.outsider, lenaBody)).status).toBe(403);
    // Member of Acorn only: the peer company membership fails, and Acorn gets no half (one transaction).
    const ben = await linkOwn(ids.acorn, ids.ben, peerOf(ids.aspen, ids.ben, "Aspen"));
    expect({ status: ben.status, code: ben.body?.code }).toEqual({ status: 422, code: "member_inactive" });
    expect(await rawCount("primary_agent_links", "user_id", ids.ben)).toBe(0);
    // Member without a primary agent, on the local side and on the peer side.
    const cara = await linkOwn(ids.acorn, ids.cara, peerOf(ids.aspen, ids.cara, "Aspen"));
    const dina = await linkOwn(ids.acorn, ids.dina, peerOf(ids.aspen, ids.dina, "Aspen"));
    const finn = await linkOwn(ids.acorn, ids.finn, peerOf(ids.aspen, ids.finn, "Aspen"));
    expect([cara.status, cara.body?.code, dina.status, dina.body?.code, finn.status, finn.body?.code])
      .toEqual([422, "no_primary_agent", 422, "no_primary_agent", 422, "no_primary_agent"]);
    // Company setting off in either company.
    expect((await setCompanySetting(ids.acorn, false)).status).toBe(200);
    const acornOff = await linkOwn(ids.acorn, ids.lena, lenaBody);
    expect((await setCompanySetting(ids.acorn, true)).status).toBe(200);
    expect((await setCompanySetting(ids.aspen, false)).status).toBe(200);
    const aspenOff = await linkOwn(ids.acorn, ids.lena, lenaBody);
    expect((await setCompanySetting(ids.aspen, true)).status).toBe(200);
    expect([acornOff.status, acornOff.body?.code, aspenOff.status, aspenOff.body?.code])
      .toEqual([422, "company_setting_off", 422, "company_setting_off"]);
    // Server kill switch.
    expect((await setGeneral({ primaryAgentLinksStopped: true })).status).toBe(200);
    const killed = await linkOwn(ids.acorn, ids.lena, lenaBody);
    expect((await setGeneral({ primaryAgentLinksStopped: false })).status).toBe(200);
    expect({ status: killed.status, code: killed.body?.code }).toEqual({ status: 422, code: "kill_switch_on" });
    // Explicit guard off.
    expect((await setGuard(false)).status).toBe(200);
    const guardOff = await linkOwn(ids.acorn, ids.lena, lenaBody);
    expect((await setGuard(true)).status).toBe(200);
    expect({ status: guardOff.status, code: guardOff.body?.code }).toEqual({ status: 422, code: "links_disabled" });
    // Another person's account on the same server, linking a company to itself, and a different server.
    const otherPerson = await linkOwn(ids.acorn, ids.lena, peerOf(ids.aspen, ids.ada, "Aspen"));
    const self = await linkOwn(ids.acorn, ids.lena, { peer: { companyId: ids.acorn, userId: ids.lena } });
    vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS", "https://other.example.test");
    const otherServer = await linkOwn(ids.acorn, ids.lena, { peer: { server: "https://other.example.test", companyId: ids.aspen, userId: ids.lena } });
    vi.stubEnv("PAPERCLIP_PRIMARY_AGENT_LINK_SERVERS", "");
    expect([otherPerson.status, otherPerson.body?.code, self.status, self.body?.code, otherServer.status, otherServer.body?.code])
      .toEqual([403, "not_link_person", 422, "self_link", 403, "round_required"]);
    for (const userId of [ids.lena, ids.ben, ids.cara, ids.dina, ids.finn]) {
      expect(await rawCount("primary_agent_links", "user_id", userId)).toBe(0);
    }
    expect(await rawCount("primary_agent_account_links", "user_id", ids.lena)).toBe(0);
  }, 180_000);

  it("turn-off still works in both directions and both companies: setting, guard and kill switch pause and restore", async () => {
    // A fresh company's own setting defaults on.
    await one.db.insert(companies).values({ id: ids.cedar, name: "Cedar", issuePrefix: `CD${ids.cedar.slice(0, 4).toUpperCase()}` });
    const [cedar] = await one.db.select({ enabled: companies.primaryAgentsCrossCompanyEnabled }).from(companies).where(eq(companies.id, ids.cedar));
    expect(cedar?.enabled).toBe(true);
    expect((await linkOwn(ids.acorn, ids.gus, peerOf(ids.aspen, ids.gus, "Aspen"))).status).toBe(201);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    const aspenId = (await ownLinks(ids.aspen, ids.gus))[0]!.id as string;
    const acornId = (await ownLinks(ids.acorn, ids.gus))[0]!.id as string;
    // Acorn's setting off pauses Acorn's half; Aspen's half learns at its next call and is refused paused.
    expect((await setCompanySetting(ids.acorn, false)).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["paused", ["company_setting_off"]]]);
    expect((await call("POST", `${links(ids.aspen)}/${aspenId}/reissue`, asSession(ids.admin), {})).status).toBe(200);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => [link.state, link.peerRefusal]))
      .toEqual([["paused", "paused"]]);
    expect((await setCompanySetting(ids.acorn, true)).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    // Aspen's setting off pauses Aspen's half; Acorn's half learns at its next call.
    expect((await setCompanySetting(ids.aspen, false)).status).toBe(200);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["paused", ["company_setting_off"]]]);
    expect((await call("POST", `${links(ids.acorn)}/${acornId}/reissue`, asSession(ids.admin), {})).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => [link.state, link.peerRefusal]))
      .toEqual([["paused", "paused"]]);
    expect((await setCompanySetting(ids.aspen, true)).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    // Explicit guard false pauses both directions; true restores both.
    expect((await setGuard(false)).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["paused", ["links_disabled"]]]);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["paused", ["links_disabled"]]]);
    expect((await setGuard(true)).status).toBe(200);
    await vi.waitFor(async () => {
      expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
      expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    }, { timeout: 15_000, interval: 250 });
    // The kill switch pauses both directions; off restores both.
    expect((await setGeneral({ primaryAgentLinksStopped: true })).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["paused", ["kill_switch_on"]]]);
    expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => [link.state, link.blocks]))
      .toEqual([["paused", ["kill_switch_on"]]]);
    expect((await setGeneral({ primaryAgentLinksStopped: false })).status).toBe(200);
    await vi.waitFor(async () => {
      expect((await ownLinks(ids.acorn, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
      expect((await ownLinks(ids.aspen, ids.gus)).map((link: any) => link.state)).toEqual(["open"]);
    }, { timeout: 15_000, interval: 250 });
  }, 180_000);

  it("lifecycle: stop/restart work as today; an archived membership and a replaced primary agent end person-made halves", async () => {
    // Stop and restart as the person, then as an admin, on a person-made link.
    expect((await linkOwn(ids.acorn, ids.hana, peerOf(ids.aspen, ids.hana, "Aspen"))).status).toBe(201);
    const hanaAcorn = (await ownLinks(ids.acorn, ids.hana))[0]!;
    const hanaAspen = (await ownLinks(ids.aspen, ids.hana))[0]!;
    const stopped = await call("POST", `${links(ids.acorn)}/me/${hanaAcorn.id}/stop`, asSession(ids.hana), {});
    expect(stopped.status).toBe(200);
    expect(stopped.body.links.map((link: any) => [link.state, link.stoppedBy])).toEqual([["stopped", "person"]]);
    expect((await ownLinks(ids.aspen, ids.hana)).map((link: any) => [link.state, link.peerRefusal]))
      .toEqual([["stopped", "stopped"]]);
    const restarted = await call("POST", `${links(ids.acorn)}/me/${hanaAcorn.id}/restart`, asSession(ids.hana), {});
    expect(restarted.status).toBe(200);
    expect(restarted.body.links.map((link: any) => link.state)).toEqual(["open"]);
    expect((await ownLinks(ids.aspen, ids.hana)).map((link: any) => link.state)).toEqual(["open"]);
    expect((await call("POST", `${links(ids.acorn)}/${hanaAcorn.id}/admin-stop`, asSession(ids.admin), {})).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.hana)).map((link: any) => [link.state, link.stoppedBy]))
      .toEqual([["stopped", "admin"]]);
    expect((await call("POST", `${links(ids.acorn)}/${hanaAcorn.id}/admin-restart`, asSession(ids.admin), {})).status).toBe(200);
    expect((await ownLinks(ids.acorn, ids.hana)).map((link: any) => link.state)).toEqual(["open"]);
    // Archived membership in Acorn ends the person-made Acorn half; Aspen's half sees stopped at its next call.
    const [membership] = await one.db.select({ id: companyMemberships.id }).from(companyMemberships).where(and(
      eq(companyMemberships.companyId, ids.acorn), eq(companyMemberships.principalType, "user"), eq(companyMemberships.principalId, ids.hana),
    ));
    const archived = await call("POST", `/api/companies/${ids.acorn}/members/${membership!.id}/archive`, asSession(ids.admin), {});
    expect({ status: archived.status, error: archived.body?.error }).toEqual({ status: 200, error: undefined });
    const hanaEnded = await adminLinksOf(ids.acorn, ids.hana);
    expect(hanaEnded.map((link: any) => [link.state, link.stoppedBy, link.madeAt !== undefined]))
      .toEqual([["stopped", "membership_ended", true]]);
    expect((await call("POST", `${links(ids.aspen)}/${hanaAspen.id}/reissue`, asSession(ids.admin), {})).status).toBe(200);
    expect((await adminLinksOf(ids.aspen, ids.hana)).map((link: any) => [link.state, link.peerRefusal]))
      .toEqual([["stopped", "stopped"]]);
    // A replaced primary agent ends the person-made Acorn half; Aspen's half sees stopped at its next call.
    expect((await linkOwn(ids.acorn, ids.jon, peerOf(ids.aspen, ids.jon, "Aspen"))).status).toBe(201);
    const jonAspen = (await ownLinks(ids.aspen, ids.jon))[0]!;
    const replaced = await call("PUT", `/api/companies/${ids.acorn}/primary-agents/${ids.jon}`, asSession(ids.admin), {
      primaryAgentId: agentIds.jonAcornNext,
    });
    expect({ status: replaced.status, error: replaced.body?.error }).toEqual({ status: 200, error: undefined });
    const jonEnded = await adminLinksOf(ids.acorn, ids.jon);
    expect(jonEnded.map((link: any) => [link.state, link.stoppedBy])).toEqual([["stopped", "primary_agent_replaced"]]);
    expect((await call("POST", `${links(ids.aspen)}/${jonAspen.id}/reissue`, asSession(ids.admin), {})).status).toBe(200);
    expect((await adminLinksOf(ids.aspen, ids.jon)).map((link: any) => [link.state, link.peerRefusal]))
      .toEqual([["stopped", "stopped"]]);
  }, 180_000);

  it("a claim made for this same server does not stand in the way of the one call", async () => {
    const claim = await call("POST", `${accountLinks(ids.acorn)}/claims`, asSession(ids.lena), {
      peer: { server: one.base, companyId: ids.aspen, userId: ids.lena },
    });
    expect(claim.status).toBe(201);
    const made = await linkOwn(ids.acorn, ids.lena, peerOf(ids.aspen, ids.lena, "Aspen"));
    expect({ status: made.status, error: made.body?.error }).toEqual({ status: made.body?.created ? 201 : 200, error: undefined });
    expect((await ownLinks(ids.aspen, ids.lena)).map((link: any) => link.state)).toEqual(["open"]);
  }, 60_000);

  it("a colleague who opens the person's profile sees nothing of their link; the person does", async () => {
    const actionsFor = async (viewer: string) => {
      const res = await call("GET", `/api/companies/${ids.acorn}/users/${ids.lena}/profile`, asSession(viewer));
      expect(res.status).toBe(200);
      return (res.body.recentActivity as any[]).map((entry) => entry.action);
    };
    expect(await actionsFor(ids.lena)).toContain("primary_agent_link.made");
    for (const viewer of [ids.ben, ids.owner]) expect((await actionsFor(viewer)).filter((action) => action.startsWith("primary_agent_link"))).toEqual([]);
  }, 60_000);
});

(support.supported ? describe : describe.skip)("a person links their own accounts across two servers with a claim", () => {
  let home: string;
  let one: Started;
  let two: Started;
  const ids = { acorn: randomUUID(), bluebird: randomUUID() };

  async function startServer(name: string): Promise<Started> {
    const database = await startEmbeddedPostgresTestDatabase(`primary-agent-account-links-${name}-`);
    const db = createDb(database.connectionString);
    const http = createServer();
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    // Links are off on a server until an instance admin turns them on; on these two they are on from the start.
    await instanceSettingsService(db).updateExperimental({ enablePrimaryAgentLinks: true });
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
      name, port: address.port, base, db, http,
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
  async function member(db: Db, companyId: string, userId: string) {
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "operator", status: "active" });
  }
  async function agent(db: Db, companyId: string, id: string, name: string) {
    await db.insert(agents).values({ id, companyId, name, role: "engineer", adapterType: "process", status: "idle" });
  }
  async function primary(db: Db, companyId: string, userId: string, agentId: string) {
    await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId, primaryAgentInitialized: true });
  }

  const asSession = (userId: string) => ({ [SESSION_HEADER]: userId });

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

  const accountLinks = (companyId: string) => `/api/companies/${companyId}/primary-agent-account-links`;
  const personLinks = (companyId: string) => `/api/companies/${companyId}/primary-agent-links/me`;
  const proofs = new Map<string, { id: string; cookie: string }>();
  type CompanyRequest = { peer: { server: string; companyId: string; userId: string }; claimToken?: string };
  async function inRound(server: Started, userId: string, action: string, body: object, cookie = "") {
    return call(server, "POST", "/api/person-links/" + action, { ...asSession(userId), cookie }, body);
  }
  const makeClaim = (server: Started, userId: string, local: string, body: CompanyRequest) => {
    const proof = proofs.get(userId)!;
    return inRound(server, userId, "claim", { id: proof.id, local, remote: body.peer.companyId }, proof.cookie);
  };
  const linkWithClaim = (server: Started, userId: string, local: string, body: CompanyRequest) => {
    const proof = proofs.get(userId)!;
    return inRound(server, userId, "redeem", { id: proof.id, local, remote: body.peer.companyId, claimToken: body.claimToken }, proof.cookie);
  };

  async function roundPress(server: Started, userId: string, action: string, body: object, cookie = "") {
    const res = await fetch(server.base + "/api/person-links/" + action, {
      method: "POST", headers: { ...asSession(userId), cookie, origin: server.base, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    expect(res.status, action).toBe(200);
    return { result: await res.json() as any, cookie: res.headers.getSetCookie()[0]?.split(";")[0] ?? "" };
  }

  // The cap and key-publication cases exercise a peer with no interactive
  // browser. Supply only the previously confirmed selection as fixture data.
  async function selectedFixture(userId: string, server: string, otherId: string, remote: string[]) {
    const id = randomUUID(), cookie = randomUUID();
    await two.db.insert(rounds).values({ id, userId, sessionId: "session-" + userId, deciding: false,
      peer: server, otherId, state: "linked", cookieHash: createHash("sha256").update(cookie).digest("hex"),
      deadline: new Date(Date.now() + 900_000), selection: remote.map(companyId => ({ local: ids.bluebird, remote: companyId })),
    });
    proofs.set(userId, { id, cookie: "person-link-" + id + "=" + cookie });
  }

  /** One made-up person's account on one server: active member with a chosen primary agent. */
  async function localAccount(server: Started, companyId: string, label: string) {
    const userId = randomUUID();
    const agentId = randomUUID();
    await person(server.db, userId);
    await server.db.insert(authSessions).values({ id: "session-" + userId, userId, token: randomUUID(),
      expiresAt: new Date(Date.now() + 3_600_000), createdAt: new Date(), updatedAt: new Date() });
    await member(server.db, companyId, userId);
    await agent(server.db, companyId, agentId, `${label}'s agent`);
    await primary(server.db, companyId, userId, agentId);
    return { userId, agentId };
  }

  /** A made-up pair of accounts for one person: one on server one, one on server two. */
  async function pair(label: string, include?: (a: string,b: string) => Promise<{local:string;remote:string}[]>) {
    const a = await localAccount(one, ids.acorn, `${label} in Acorn`);
    const b = await localAccount(two, ids.bluebird, `${label} in Bluebird`);
    const choices = [{local:ids.bluebird,remote:ids.acorn}, ...await include?.(a.userId,b.userId) ?? []];
    const start = await roundPress(one, a.userId, "start", { account: a.userId, peer: two.base, companies: [...new Set(choices.map(c => c.remote))] });
    const round = start.result.round;
    const visit = await roundPress(two, b.userId, "visit", { peer: one.base, round });
    const id = visit.result.id;
    const bound = await roundPress(one, a.userId, "bind", { round, ...visit.result }, start.cookie);
    await roundPress(two, b.userId, "read", { id, code: bound.result.code }, visit.cookie);
    const answer = await roundPress(two, b.userId, "confirm", {
      id, account: b.userId, other: a.userId, companies: choices,
    }, visit.cookie);
    expect(answer.result.state).toBe("linked");
    proofs.set(a.userId, { id, cookie: bound.cookie });
    proofs.set(b.userId, { id, cookie: visit.cookie });
    return { one: a, two: b };
  }

  /**
   * A made-up other server that signs with its own key and publishes its own link key set: a dishonest peer
   * could do this. It is used to prove the receiver anchors verification to the peer_server recorded on its own
   * claim, never to the issuer named in the statement.
   */
  async function fakePeer() {
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const jwk = publicKey.export({ format: "jwk" }) as { x: string; y: string };
    const kid = `made-up-${randomUUID()}`;
    const companyId = randomUUID(), otherCompanyId = randomUUID();
    const peer = { keys: "published" as "published" | "withdrawn" | "down", keyReads: 0 };
    const http = createServer((req, res) => {
      if (req.method === "GET" && [companyId, otherCompanyId].some((id) => req.url === `/oidc/companies/${id}/primary-agent-links/jwks.json`)) {
        peer.keyReads += 1;
        res.writeHead(peer.keys === "down" ? 500 : 200, { "content-type": "application/json" });
        res.end(JSON.stringify({ keys: peer.keys === "withdrawn" ? [] : [{ kty: "EC", crv: "P-256", x: jwk.x, y: jwk.y, kid, alg: "ES256", use: "sig" }] }));
        return;
      }
      res.writeHead(404, { "content-type": "application/json" });
      res.end("{}");
    });
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    const base = `http://127.0.0.1:${address.port}`;
    const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
    async function send(target: Started, toCompany: string, toUser: string, fromUser: string, envelope: Record<string, unknown>, fromCompany = companyId) {
      const body = JSON.stringify(envelope);
      const header = part({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid });
      const now = Math.floor(Date.now() / 1000);
      const claims = part({
        iss: `${base}/oidc/companies/${fromCompany}/primary-agent-links`, sub: `primary-agent-link-user:${fromUser}`,
        aud: `${target.base}${EXCHANGE}`, to_company: toCompany, to_user: toUser, kind: envelope.kind,
        body_sha256: createHash("sha256").update(body).digest("hex"), iat: now, nbf: now, exp: now + 60, jti: randomUUID(),
      });
      const signature = sign("sha256", Buffer.from(`${header}.${claims}`), { key: privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
      const res = await fetch(`${target.base}${EXCHANGE}`, {
        method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": `${header}.${claims}.${signature}` },
        body,
      });
      return { status: res.status, body: await res.json().catch(() => null) };
    }
    return Object.assign(peer, { base, companyId, otherCompanyId, send, close: () => new Promise<void>((resolve) => http.close(() => resolve())) });
  }

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-primary-agent-account-links-"));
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
    await one.db.insert(companies).values({ id: ids.acorn, name: "Acorn", issuePrefix: `AC${ids.acorn.slice(0, 4).toUpperCase()}` });
    await two.db.insert(companies).values({ id: ids.bluebird, name: "Bluebird", issuePrefix: `BB${ids.bluebird.slice(0, 4).toUpperCase()}` });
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

  it("RED test 3: Ada signed in at server B mints a claim, then links A to B with it on server A; both halves exist and confirm by hello with no admin call", async () => {
    const ada = await pair("Ada");
    const claim = await makeClaim(two, ada.two.userId, ids.bluebird, {
      peer: { server: one.base, companyId: ids.acorn, userId: ada.one.userId },
    });
    expect({ status: claim.status, hasToken: typeof claim.body?.claimToken === "string" && claim.body.claimToken.length >= 40 })
      .toEqual({ status: 201, hasToken: true });
    const claimToken = claim.body.claimToken as string;
    const claimId = claim.body.accountLinkId as string;
    // At rest only the hash of the one-time token exists, bound to the signed-in person, company and peer origin.
    const [storedClaim] = await two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.id, claimId));
    expect({
      companyId: storedClaim?.companyId, userId: storedClaim?.userId,
      peerServer: storedClaim?.peerServer, peerCompanyId: storedClaim?.peerCompanyId, peerUserId: storedClaim?.peerUserId,
      hashed: storedClaim?.claimTokenHash === createHash("sha256").update(claimToken).digest("hex"),
      notRaw: storedClaim?.claimTokenHash !== claimToken,
      accepted: storedClaim?.acceptedAt ?? null,
    }).toEqual({
      companyId: ids.bluebird, userId: ada.two.userId,
      peerServer: one.base, peerCompanyId: ids.acorn, peerUserId: ada.one.userId,
      hashed: true, notRaw: true, accepted: null,
    });

    const linked = await linkWithClaim(one, ada.one.userId, ids.acorn, {
      peer: { server: two.base, companyId: ids.bluebird, userId: ada.two.userId },
      claimToken,
    });
    expect({ status: linked.status, created: linked.body?.created }).toEqual({ status: 201, created: true });

    // Both halves exist, are the person's own, are confirmed by the signed hello, and no admin made either.
    const halvesOne = await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, ada.one.userId));
    const halvesTwo = await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, ada.two.userId));
    expect(halvesOne).toHaveLength(1);
    expect(halvesTwo).toHaveLength(1);
    const [onOne, onTwo] = [halvesOne[0]!, halvesTwo[0]!];
    expect({
      one: [onOne.companyId, onOne.peerServer, onOne.peerCompanyId, onOne.peerUserId, onOne.madeByKind, onOne.madeByUserId],
      two: [onTwo.companyId, onTwo.peerServer, onTwo.peerCompanyId, onTwo.peerUserId, onTwo.madeByKind, onTwo.madeByUserId],
    }).toEqual({
      one: [ids.acorn, two.base, ids.bluebird, ada.two.userId, "person", ada.one.userId],
      two: [ids.bluebird, one.base, ids.acorn, ada.one.userId, "person", ada.two.userId],
    });
    expect([onOne.accountLinkId, onTwo.accountLinkId]).toEqual([claimId, claimId]);
    expect([onOne.peerGeneration, onOne.confirmedGeneration, onOne.stopGeneration]).toEqual([onTwo.stopGeneration, onOne.stopGeneration, 0]);
    expect([onTwo.peerGeneration, onTwo.confirmedGeneration, onTwo.stopGeneration]).toEqual([onOne.stopGeneration, onTwo.stopGeneration, 0]);
    const accepted = (await two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.id, claimId)))[0];
    expect(accepted?.acceptedAt).toBeInstanceOf(Date);
    // Both people's own views show the link open.
    const ownOne = await call(one, "GET", personLinks(ids.acorn), asSession(ada.one.userId));
    const ownTwo = await call(two, "GET", personLinks(ids.bluebird), asSession(ada.two.userId));
    expect([ownOne.status, ownOne.body?.links?.[0]?.state, ownTwo.status, ownTwo.body?.links?.[0]?.state])
      .toEqual([200, "open", 200, "open"]);
  }, 120_000);

  it("a weak or unknown claim token is refused and writes no half on either server", async () => {
    const weak = await pair("Weak");
    const refused = await linkWithClaim(one, weak.one.userId, ids.acorn, {
      peer: { server: two.base, companyId: ids.bluebird, userId: weak.two.userId },
      claimToken: "not-a-real-claim-token",
    });
    expect({ status: refused.status, code: refused.body?.code }).toEqual({ status: 403, code: "claim_invalid" });
    expect(await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, weak.one.userId))).toHaveLength(0);
    expect(await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, weak.two.userId))).toHaveLength(0);
  }, 120_000);

  it("a replayed claim token is refused on the second use and leaves the accepted link unchanged", async () => {
    const replay = await pair("Replay");
    const claim = await makeClaim(two, replay.two.userId, ids.bluebird, {
      peer: { server: one.base, companyId: ids.acorn, userId: replay.one.userId },
    });
    expect(claim.status).toBe(201);
    const body = {
      peer: { server: two.base, companyId: ids.bluebird, userId: replay.two.userId },
      claimToken: claim.body.claimToken as string,
    };
    expect((await linkWithClaim(one, replay.one.userId, ids.acorn, body)).status).toBe(201);
    const beforeOne = await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, replay.one.userId));
    const beforeTwo = await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, replay.two.userId));
    const again = await linkWithClaim(one, replay.one.userId, ids.acorn, body);
    expect({ status: again.status, code: again.body?.code }).toEqual({ status: 409, code: "claim_replayed" });
    expect(await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, replay.one.userId))).toEqual(beforeOne);
    expect(await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, replay.two.userId))).toEqual(beforeTwo);
  }, 120_000);

  it("an expired claim token is refused and writes no half on either server", async () => {
    const expired = await pair("Expired");
    const claim = await makeClaim(two, expired.two.userId, ids.bluebird, {
      peer: { server: one.base, companyId: ids.acorn, userId: expired.one.userId },
    });
    expect(claim.status).toBe(201);
    await two.db.update(primaryAgentAccountLinks)
      .set({ claimExpiresAt: new Date(Date.now() - 60_000) })
      .where(eq(primaryAgentAccountLinks.id, claim.body.accountLinkId as string));
    const refused = await linkWithClaim(one, expired.one.userId, ids.acorn, {
      peer: { server: two.base, companyId: ids.bluebird, userId: expired.two.userId },
      claimToken: claim.body.claimToken as string,
    });
    expect({ status: refused.status, code: refused.body?.code }).toEqual({ status: 409, code: "claim_expired" });
    expect(await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, expired.one.userId))).toHaveLength(0);
    expect(await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, expired.two.userId))).toHaveLength(0);
    const row = (await two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.id, claim.body.accountLinkId as string)))[0];
    expect(row?.acceptedAt ?? null).toBeNull();
  }, 120_000);

  it("a claim token is bound to the signed-in user it was minted for", async () => {
    const owner = await pair("BoundOwner");
    const other = (await pair("Someone else in Acorn")).one;
    const claim = await makeClaim(two, owner.two.userId, ids.bluebird, {
      peer: { server: one.base, companyId: ids.acorn, userId: owner.one.userId },
    });
    expect(claim.status).toBe(201);
    // Another signed-in person on server A presents the owner's claim: the statement's sub is not the claim's peer user.
    const refused = await linkWithClaim(one, other.userId, ids.acorn, {
      peer: { server: two.base, companyId: ids.bluebird, userId: owner.two.userId },
      claimToken: claim.body.claimToken as string,
    });
    expect({ status: refused.status, code: refused.body?.code }).toEqual({ status: 401, code: "assertion_invalid" });
    expect(await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, other.userId))).toHaveLength(0);
    expect(await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, owner.two.userId))).toHaveLength(0);
    const row = (await two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.id, claim.body.accountLinkId as string)))[0];
    expect(row?.acceptedAt ?? null).toBeNull();
  }, 120_000);

  it("the key anchor is the peer_server recorded on the claim, never the statement's issuer", async () => {
    const target = await pair("Anchor");
    const claim = await makeClaim(two, target.two.userId, ids.bluebird, {
      peer: { server: one.base, companyId: ids.acorn, userId: target.one.userId },
    });
    expect(claim.status).toBe(201);
    const attacker = await fakePeer();
    try {
      // The attacker signs its own account_link statement with its own published key and names itself as issuer.
      const answer = await attacker.send(two, ids.bluebird, target.two.userId, target.one.userId, {
        kind: "account_link", generation: 0, claimToken: claim.body.claimToken as string,
      });
      expect({ status: answer.status, code: answer.body?.code }).toEqual({ status: 401, code: "assertion_invalid" });
      expect(await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, target.two.userId))).toHaveLength(0);
      const row = (await two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.id, claim.body.accountLinkId as string)))[0];
      expect(row?.acceptedAt ?? null).toBeNull();
      expect(row?.peerServer).toBe(one.base);
    } finally {
      await attacker.close();
    }
  }, 120_000);

  const linked = async (label: string) => {
    const p = await pair(label);
    const token = await claimFor(p);
    expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, token))).status).toBe(201);
    return p;
  };
  type Pair = Awaited<ReturnType<typeof pair>>;
  /** A new claim, made by the person on server two for their account on server one. */
  async function claimFor(p: Pair) {
    const claim = await makeClaim(two, p.two.userId, ids.bluebird, { peer: { server: one.base, companyId: ids.acorn, userId: p.one.userId } });
    expect({ status: claim.status, error: claim.body?.error }).toEqual({ status: 201, error: undefined });
    return claim.body.claimToken as string;
  }
  const bodyFor = (p: Pair, claimToken: string) => ({ peer: { server: two.base, companyId: ids.bluebird, userId: p.two.userId }, claimToken });
  const states = async (p: Pair) => [
    (await call(one, "GET", personLinks(ids.acorn), asSession(p.one.userId))).body.links.map((link: any) => link.state),
    (await call(two, "GET", personLinks(ids.bluebird), asSession(p.two.userId))).body.links.map((link: any) => link.state),
  ];
  const storedHalf = async (server: Started, userId: string) =>
    (await server.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, userId)))[0]!;
  async function nextAgent(server: Started, companyId: string, userId: string) {
    const agentId = randomUUID();
    await agent(server.db, companyId, agentId, "The next agent");
    await server.db.update(userCompanyPreferences).set({ primaryAgentId: agentId }).where(eq(userCompanyPreferences.userId, userId));
    return agentId;
  }

  /** While `work` runs, this server handles each exchange call to its end and then cuts the connection, or never sees the call. */
  async function cutOff(server: Started, what: "answers" | "calls", work: () => Promise<Answer>, beforeCut: () => Promise<void> = async () => {}) {
    const [app] = server.http.listeners("request") as Array<(req: unknown, res: unknown) => void>;
    server.http.removeAllListeners("request");
    server.http.on("request", (req, res) => {
      if (req.url === EXCHANGE && what === "calls") return void res.destroy();
      if (req.url === EXCHANGE) res.end = (() => { void beforeCut().finally(() => res.destroy()); return res; }) as typeof res.end;
      app!(req, res);
    });
    return work().finally(() => { server.http.removeAllListeners("request"); server.http.on("request", app!); });
  }

  it("when neither the answer nor the hello arrives, the person makes a new claim and finishes with the half the other server kept", async () => {
    const p = await pair("Lost");
    const token = await claimFor(p);
    // Server two takes the claim and writes its half; neither its hello nor its answer arrives.
    const lost = await cutOff(one, "calls", () => cutOff(two, "answers", () => linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, token))));
    expect(lost.body?.code).toBe("unreachable");
    expect(await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, p.one.userId))).toHaveLength(0);
    const kept = await storedHalf(two, p.two.userId);
    // The claim was used, and stays used.
    const again = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, token));
    expect({ status: again.status, code: again.body?.code }).toEqual({ status: 409, code: "claim_replayed" });
    const finished = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)));
    expect({ status: finished.status, created: finished.body?.created }).toEqual({ status: 201, created: true });
    expect(await states(p)).toEqual([["open"], ["open"]]);
    const after = await storedHalf(two, p.two.userId);
    expect([after.id, after.madeAt, after.accountLinkId]).toEqual([kept.id, kept.madeAt, kept.accountLinkId]);
  }, 120_000);

  it("when only the answer is lost, after the hello, the link stands as made, and a later claim finds the same halves", async () => {
    const p = await pair("Hello first");
    const token = await claimFor(p);
    let seen: string | undefined;
    const made = await cutOff(two, "answers", () => linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, token)),
      async () => { seen ??= (await storedHalf(one, p.one.userId))?.id; });
    expect({ status: made.status, created: made.body?.created, id: made.body?.link?.id }).toEqual({ status: 201, created: true, id: seen });
    expect(await states(p)).toEqual([["open"], ["open"]]);
    const before = [await storedHalf(one, p.one.userId), await storedHalf(two, p.two.userId)].map((half) => half.id);
    const again = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)));
    expect({ status: again.status, created: again.body?.created }).toEqual({ status: 200, created: false });
    // Also from the other side: a claim made on server one, used on server two.
    const back = await makeClaim(one, p.one.userId, ids.acorn, { peer: { server: two.base, companyId: ids.bluebird, userId: p.two.userId } });
    const used = await linkWithClaim(two, p.two.userId, ids.bluebird, { peer: { server: one.base, companyId: ids.acorn, userId: p.one.userId }, claimToken: back.body.claimToken });
    expect({ claim: back.status, used: used.status, error: used.body?.error }).toEqual({ claim: 201, used: 200, error: undefined });
    expect([await storedHalf(one, p.one.userId), await storedHalf(two, p.two.userId)].map((half) => half.id)).toEqual(before);
    expect(await states(p)).toEqual([["open"], ["open"]]);
  }, 120_000);

  it("a half that was confirmed once stays when its answer is lost and an admin re-issues it in that moment", async () => {
    const p = await pair("Reissued meanwhile");
    const admin = `made-up-admin-${randomUUID()}`;
    await person(one.db, admin);
    await one.db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
    const token = await claimFor(p);
    let seen: string | undefined;
    // Server two has answered the claim with its hello; before its answer is cut off, an admin re-issues the half here.
    const made = await cutOff(two, "answers", () => linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, token)), async () => {
      if (seen) return;
      seen = (await storedHalf(one, p.one.userId))?.id;
      expect((await call(one, "POST", `/api/companies/${ids.acorn}/primary-agent-links/${seen}/reissue`, asSession(admin), {})).status).toBe(200);
    });
    expect({ status: made.status, id: made.body?.link?.id }).toEqual({ status: 201, id: seen });
    expect((await storedHalf(one, p.one.userId)).id).toBe(seen);
    const again = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)));
    expect({ status: again.status, created: again.body?.created, id: again.body?.link?.id }).toEqual({ status: 200, created: false, id: seen });
    expect(await states(p)).toEqual([["open"], ["open"]]);
  }, 120_000);

  it("a Stop pressed while the answer is lost stays, and holds when they link again", async () => {
    const p = await pair("Stopped meanwhile");
    const token = await claimFor(p);
    const lost = await cutOff(one, "calls", () => cutOff(two, "answers", () => linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, token)), async () => {
      const half = await storedHalf(one, p.one.userId);
      expect((await call(one, "POST", `${personLinks(ids.acorn)}/${half.id}/stop`, asSession(p.one.userId), {})).status).toBe(200);
    }));
    expect(lost.body?.code).toBe("unreachable");
    expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)))).status).toBe(200);
    expect((await states(p))[0]).toEqual(["stopped"]);
    const half = await storedHalf(one, p.one.userId);
    expect((await call(one, "POST", `${personLinks(ids.acorn)}/${half.id}/restart`, asSession(p.one.userId), {})).status).toBe(200);
    expect(await states(p)).toEqual([["open"], ["open"]]);
  }, 120_000);

  it("after a replaced primary agent on either server a new claim opens the link again; a refused one changes nothing and a stop stays", async () => {
    const p = await linked("Again");
    const halfTwo = await storedHalf(two, p.two.userId);
    const stop = await call(two, "POST", `${personLinks(ids.bluebird)}/${halfTwo.id}/stop`, asSession(p.two.userId), {});
    expect(stop.status).toBe(200);
    const next = await nextAgent(one, ids.acorn, p.one.userId);
    expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, "made-up-token"))).body?.code).toBe("claim_invalid");
    expect((await storedHalf(one, p.one.userId)).endedReason).toBe("primary_agent_replaced");
    const remade = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)));
    expect({ status: remade.status, created: remade.body?.created, remade: remade.body?.remade }).toEqual({ status: 200, created: false, remade: true });
    const halfOne = await storedHalf(one, p.one.userId);
    expect([halfOne.primaryAgentId, halfOne.endedReason]).toEqual([next, null]);
    // The person's own stop on server two is theirs to lift.
    expect((await storedHalf(two, p.two.userId)).personStoppedAt).not.toBeNull();
    expect((await states(p))[1]).toEqual(["stopped"]);
    expect((await call(two, "POST", `${personLinks(ids.bluebird)}/${halfTwo.id}/restart`, asSession(p.two.userId), {})).status).toBe(200);
    expect(await states(p)).toEqual([["open"], ["open"]]);
    // The same when the agent on the server that makes the claim was replaced.
    const nextTwo = await nextAgent(two, ids.bluebird, p.two.userId);
    expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)))).status).toBe(200);
    expect((await storedHalf(two, p.two.userId)).primaryAgentId).toBe(nextTwo);
    expect(await states(p)).toEqual([["open"], ["open"]]);
  }, 120_000);

  it("a claim made on both servers ends in one link", async () => {
    const p = await pair("Both");
    const mine = await makeClaim(one, p.one.userId, ids.acorn, { peer: { server: two.base, companyId: ids.bluebird, userId: p.two.userId } });
    expect(mine.status).toBe(201);
    const made = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)));
    expect({ status: made.status, created: made.body?.created }).toEqual({ status: 201, created: true });
    expect(await states(p)).toEqual([["open"], ["open"]]);
  }, 120_000);

  it("claims used on both servers in the same moment end in one open link, which a later claim from either side still finds", async () => {
    const claimOn = async (server: Started, p: Pair) => server === two ? claimFor(p)
      : (await makeClaim(one, p.one.userId, ids.acorn, { peer: { server: two.base, companyId: ids.bluebird, userId: p.two.userId } })).body.claimToken as string;
    const useOn = (server: Started, p: Pair, claimToken: string) => server === one ? linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, claimToken))
      : linkWithClaim(two, p.two.userId, ids.bluebird, { peer: { server: one.base, companyId: ids.acorn, userId: p.one.userId }, claimToken });
    for (let round = 0; round < 24; round += 1) {
      const p = await pair(`Same moment ${round}`);
      const [onOne, onTwo] = [await claimOn(one, p), await claimOn(two, p)];
      const both = await Promise.all([useOn(one, p, onTwo), useOn(two, p, onOne)]);
      expect(both.every((answer) => answer.status < 500), JSON.stringify(both.map((answer) => [answer.status, answer.body?.code]))).toBe(true);
      if (both.some((answer) => answer.status >= 400)) expect((await useOn(one, p, await claimOn(two, p))).status).toBeLessThan(300);
      expect(await states(p)).toEqual([["open"], ["open"]]);
      // The agent on each side is replaced in turn; the claim is made on each side in turn.
      for (const [replaced, claimed] of [[one, two], [two, one], [one, one], [two, two]] as const) {
        await (replaced === one ? nextAgent(one, ids.acorn, p.one.userId) : nextAgent(two, ids.bluebird, p.two.userId));
        const again = await useOn(claimed === one ? two : one, p, await claimOn(claimed, p));
        expect({ round, status: again.status, code: again.body?.code }).toEqual({ round, status: 200, code: undefined });
        expect(await states(p)).toEqual([["open"], ["open"]]);
      }
    }
  }, 120_000);

  it("another person's half is never shown in a refusal, and the other server is not asked", async () => {
    const p = await linked("Owner of the half");
    const other = await localAccount(one, ids.acorn, "A colleague");
    const proof = proofs.get(p.one.userId)!;
    const refused = await inRound(one, other.userId, "redeem", { id: proof.id, local: ids.acorn, remote: ids.bluebird, claimToken: "made-up-token" }, proof.cookie);
    expect(refused.status).toBe(403);
    expect(refused.body.link).toBeUndefined();
    expect(JSON.stringify(refused.body)).not.toContain(p.one.userId);
  }, 120_000);

  it("someone who left the company sees nothing of their link there, and can neither stop nor restart it", async () => {
    const p = await linked("Left");
    const halfOne = await storedHalf(one, p.one.userId);
    await one.db.update(companyMemberships).set({ status: "archived" }).where(and(
      eq(companyMemberships.companyId, ids.acorn), eq(companyMemberships.principalId, p.one.userId)));
    const seen = await call(one, "GET", personLinks(ids.acorn), asSession(p.one.userId));
    expect({ status: seen.status, body: seen.body }).toEqual({ status: 200, body: { links: [] } });
    for (const act of ["stop", "restart"]) {
      expect((await call(one, "POST", `${personLinks(ids.acorn)}/${halfOne.id}/${act}`, asSession(p.one.userId), {})).status).toBe(404);
    }
  }, 120_000);

  it("a Cloud support login acts for the owner, but not on their links", async () => {
    const p = await linked("Owner");
    const halfTwo = await storedHalf(two, p.two.userId);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = { type: "board", source: "cloud_tenant", supportSession: true, userId: p.two.userId, companyIds: [ids.bluebird],
        memberships: [{ companyId: ids.bluebird, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", primaryAgentLinkRoutes(two.db));
    app.use(errorHandler);
    const http = createServer(app);
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    const support = { ...two, base: `http://127.0.0.1:${address.port}` };
    try {
      const answers = [
        await call(support, "GET", personLinks(ids.bluebird)),
        await call(support, "POST", `${personLinks(ids.bluebird)}/${halfTwo.id}/stop`, {}, {}),
        await call(support, "POST", `${personLinks(ids.bluebird)}/${halfTwo.id}/restart`, {}, {}),
        await call(support, "POST", `${accountLinks(ids.bluebird)}/claims`, {}, { peer: { server: one.base, companyId: ids.acorn, userId: p.one.userId } }),
      ];
      expect(answers.map((answer) => [answer.status, answer.body?.code])).toEqual(answers.map(() => [403, "signed_in_person_required"]));
    } finally {
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    }
  }, 120_000);

  /** What this server sent to another one since `from`: each address, each header and each field, the signed ones too. */
  const sentSince = (from: number) => vi.mocked(guardedRemoteHttpFetch).mock.calls.slice(from).map(([url, init]) => {
    const headers = (init?.headers ?? {}) as Record<string, string>;
    const statement = headers["Paperclip-Primary-Agent-Link-Assertion"];
    return { to: String(url), method: init?.method ?? "GET", headers: Object.keys(headers).sort(),
      signed: statement ? JSON.parse(Buffer.from(statement.split(".")[1]!, "base64url").toString("utf8")) as Record<string, unknown> : null,
      body: init?.body ? JSON.parse(Buffer.from(init.body as Uint8Array).toString("utf8")) as Record<string, unknown> : null };
  });

  it("a connected assistant, a key, an agent, a control credential or a support login makes neither a link nor a code for the person it acts for", async () => {
    const p = await pair("Principal");
    const code = await claimFor(p);
    const board = { type: "board", userId: p.one.userId, isInstanceAdmin: true, companyIds: [ids.acorn], memberships: [{ companyId: ids.acorn, membershipRole: "owner", status: "active" }] };
    const callers: Record<string, Record<string, unknown>> = {
      assistant: { ...board, source: "mcp_oauth" }, key: { ...board, source: "board_key" }, control: { ...board, source: "cloud_control" },
      support: { ...board, source: "cloud_tenant", supportSession: true }, unnamed: { ...board, source: undefined },
      agent: { type: "agent", source: "agent_jwt", agentId: p.one.agentId, companyId: ids.acorn, onBehalfOfUserId: p.one.userId, runId: randomUUID() },
    };
    let actor: Record<string, unknown> = {};
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as any).actor = actor; next(); });
    app.use("/api", primaryAgentLinkRoutes(one.db));
    app.use(errorHandler);
    const http = createServer(app);
    await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
    const address = http.address();
    if (!address || typeof address === "string") throw new Error("No HTTP test address");
    const acting = { ...one, base: `http://127.0.0.1:${address.port}` };
    const peer = bodyFor(p, code).peer;
    const before = vi.mocked(guardedRemoteHttpFetch).mock.calls.length;
    try {
      for (const [name, caller] of Object.entries(callers)) {
        actor = caller;
        const own = [
          await call(acting, "POST", accountLinks(ids.acorn), {}, bodyFor(p, code)),
          await call(acting, "POST", `${accountLinks(ids.acorn)}/claims`, {}, { peer }),
          await call(acting, "GET", personLinks(ids.acorn)),
        ];
        expect({ name, own: own.map((answer) => [answer.status, answer.body?.code]) }).toEqual({ name, own: own.map(() => [403, "signed_in_person_required"]) });
        if (!["assistant", "agent"].includes(name)) continue;
        // The first contact of an admin's link is an admin's own act as well.
        const first = await call(acting, "POST", `/api/companies/${ids.acorn}/primary-agent-links`, {}, { userId: p.one.userId, peer, checkedAt: new Date().toISOString() });
        expect({ name, first: [first.status, first.body?.code] }).toEqual({ name, first: [403, "instance_admin_required"] });
      }
    } finally {
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    }
    expect(await one.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, p.one.userId))).toHaveLength(0);
    expect(await one.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.userId, p.one.userId))).toHaveLength(0);
    expect(sentSince(before)).toEqual([]);
    expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, code))).status, "the person's own code still works for them").toBe(201);
  }, 120_000);

  it("a code opens only the one pair it was made for: another company, person, account or server gets nothing, on either side", async () => {
    const peer = await fakePeer(), stranger = await fakePeer();
    const [birch, cedar] = [randomUUID(), randomUUID()];
    await one.db.insert(companies).values({ id: birch, name: "Birch", issuePrefix: `BI${birch.slice(0, 4).toUpperCase()}` });
    await two.db.insert(companies).values({ id: cedar, name: "Cedar", issuePrefix: `CE${cedar.slice(0, 4).toUpperCase()}` });
    const alsoIn = async (server: Started, companyId: string, userId: string) => {
      const agentId = randomUUID();
      await member(server.db, companyId, userId);
      await agent(server.db, companyId, agentId, "Their agent there");
      await primary(server.db, companyId, userId, agentId);
    };
    const halvesOf = async (userId: string) => [
      ...await one.db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, userId)),
      ...await two.db.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, userId)),
    ].length;
    const unused = async (userId: string) => (await two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.userId, userId))).map((row) => row.acceptedAt);
    try {
      // What another server sends, rightly signed by it each time.
      const local = await localAccount(two, ids.bluebird, "Bound"), neighbour = await localAccount(two, ids.bluebird, "Neighbour");
      await alsoIn(two, cedar, local.userId);
      const from = `made-up-${randomUUID()}`;
      await selectedFixture(local.userId, peer.base, from, [peer.companyId]);
      const claim = await makeClaim(two, local.userId, ids.bluebird, { peer: { server: peer.base, companyId: peer.companyId, userId: from } });
      const envelope = { kind: "account_link", generation: 0, claimToken: claim.body.claimToken };
      const wrong = {
        "the person's other company": await peer.send(two, cedar, local.userId, from, envelope),
        "another person of the company": await peer.send(two, ids.bluebird, neighbour.userId, from, envelope),
        "another account over there": await peer.send(two, ids.bluebird, local.userId, `made-up-${randomUUID()}`, envelope),
        "another company over there": await peer.send(two, ids.bluebird, local.userId, from, envelope, peer.otherCompanyId),
        "another server": await stranger.send(two, ids.bluebird, local.userId, from, envelope),
      };
      expect(Object.fromEntries(Object.entries(wrong).map(([what, answer]) => [what, [answer.status, answer.body?.code, Object.keys(answer.body ?? {}).sort()]])))
        .toEqual({
          "the person's other company": [403, "claim_invalid", ["code", "error"]],
          "another person of the company": [401, "assertion_invalid", ["code", "error"]],
          "another account over there": [401, "assertion_invalid", ["code", "error"]],
          "another company over there": [401, "assertion_invalid", ["code", "error"]],
          "another server": [401, "assertion_invalid", ["code", "error"]],
        });
      expect([await halvesOf(local.userId), await halvesOf(neighbour.userId), await unused(local.userId)]).toEqual([0, 0, [null]]);
      const right = await peer.send(two, ids.bluebird, local.userId, from, envelope);
      expect([right.status, Object.keys(right.body).sort()]).toEqual([200, ["accountLinkId", "claimExpiresAt", "generation", "linkId", "ok", "state"]]);

      // What the person themselves sends from here, with the code in the wrong place.
      const p = await pair("Mixed up", async (a,b) => {
        await alsoIn(one,birch,a);
        await alsoIn(two,cedar,b);
        // Select all three so the code itself must still reject a mix-up.
        return [{local:ids.bluebird,remote:birch},{local:cedar,remote:ids.acorn}];
      });
      const code = await claimFor(p);
      const elsewhere = [
        await linkWithClaim(one, p.one.userId, birch, bodyFor(p, code)),
        await linkWithClaim(one, p.one.userId, ids.acorn, { peer: { ...bodyFor(p, code).peer, companyId: cedar }, claimToken: code }),
      ];
      expect(elsewhere.map((answer) => [answer.status, answer.body?.code])).toEqual([[401, "assertion_invalid"], [403, "claim_invalid"]]);
      expect([await halvesOf(p.one.userId), await halvesOf(p.two.userId), await unused(p.two.userId)]).toEqual([0, 0, [null]]);
      expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, code))).status, "in its own place it works").toBe(201);
    } finally {
      await peer.close();
      await stranger.close();
    }
  }, 120_000);

  it("first contact and a person's own link send ids to the one address on record, and nothing else", async () => {
    const calls = () => vi.mocked(guardedRemoteHttpFetch).mock.calls.length;
    const address = `${two.base}${EXCHANGE}`;
    const headers = ["Paperclip-Primary-Agent-Link-Assertion", "accept", "content-type"];
    const signed = (p: Pair, kind: string) => ({
      iss: `${one.base}/oidc/companies/${ids.acorn}/primary-agent-links`, sub: `primary-agent-link-user:${p.one.userId}`, aud: address,
      to_company: ids.bluebird, to_user: p.two.userId, kind, body_sha256: expect.stringMatching(/^[0-9a-f]{64}$/),
      iat: expect.any(Number), nbf: expect.any(Number), exp: expect.any(Number), jti: expect.any(String),
    });
    // An instance admin makes a half here; the other server has none yet.
    const first = await pair("First contact");
    const admin = randomUUID();
    await person(one.db, admin);
    await one.db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
    let from = calls();
    const made = await call(one, "POST", `/api/companies/${ids.acorn}/primary-agent-links`, asSession(admin), {
      userId: first.one.userId, peer: { server: two.base, companyId: ids.bluebird, userId: first.two.userId, companyName: "Bluebird, as we call it" }, checkedAt: new Date().toISOString(),
    });
    expect(made.status).toBe(201);
    const hellos = sentSince(from).filter((sent) => sent.to.startsWith(two.base));
    expect(hellos.length).toBeGreaterThan(0);
    for (const sent of hellos) expect(sent).toEqual({ to: address, method: "POST", headers, signed: signed(first, "hello"), body: { kind: "hello", generation: expect.any(Number) } });
    expect(sentSince(from).filter((sent) => !sent.to.startsWith(two.base) && !sent.to.startsWith(one.base))).toEqual([]);
    // The person links their own accounts: the code goes out once, in the body of that one call.
    const own = await pair("Own link");
    const code = await claimFor(own);
    from = calls();
    expect((await linkWithClaim(one, own.one.userId, ids.acorn, bodyFor(own, code))).status).toBe(201);
    const exchanged = sentSince(from).filter((sent) => sent.to === address && sent.signed?.sub === `primary-agent-link-user:${own.one.userId}`);
    expect(exchanged.filter((sent) => sent.signed?.kind === "account_link"))
      .toEqual([{ to: address, method: "POST", headers, signed: signed(own, "account_link"), body: { kind: "account_link", generation: expect.any(Number), claimToken: code } }]);
    for (const sent of exchanged.filter((sent) => sent.signed?.kind !== "account_link")) {
      expect(sent).toEqual({ to: address, method: "POST", headers, signed: signed(own, "hello"), body: { kind: "hello", generation: expect.any(Number) } });
    }
    expect(JSON.stringify(sentSince(from)).split(code).length - 1, "the code is sent once").toBe(1);
  }, 120_000);

  /** Takes slots of a company with stopped halves, as of a company that moved its server. */
  const fill = (server: Started, companyId: string, n: number) => server.db.$client.unsafe(`
    insert into primary_agent_links
      (company_id, user_id, peer_server, peer_company_id, peer_user_id, checked_at, local_issuer, person_stopped_at)
    select $1, gen_random_uuid()::text, 'https://old.example.test', gen_random_uuid(), gen_random_uuid()::text, now(), $2, now()
    from generate_series(1, $3::int)`, [companyId, server.base, n]);
  const emptyAgain = (server: Started, companyId: string) =>
    server.db.$client.unsafe("delete from primary_agent_links where company_id = $1 and peer_server = 'https://old.example.test'", [companyId]);
  const halvesIn = async (server: Started, companyId: string) =>
    (await server.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.companyId, companyId))).length;

  it("storage: a company at its limit takes no link that a person makes, here or over there, and nothing is left behind", async () => {
    const p = await pair("Late");
    for (const [full, companyId] of [[one, ids.acorn], [two, ids.bluebird]] as const) {
      const claim = await claimFor(p);
      const other = [await halvesIn(one, ids.acorn), await halvesIn(two, ids.bluebird)];
      await fill(full, companyId, 1024 - await halvesIn(full, companyId));
      try {
        const made = await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, claim));
        expect([made.status, made.body?.code], full.name).toEqual([409, "link_limit"]);
      } finally {
        await emptyAgain(full, companyId);
      }
      expect([await halvesIn(one, ids.acorn), await halvesIn(two, ids.bluebird)], full.name).toEqual(other);
    }
    expect((await linkWithClaim(one, p.one.userId, ids.acorn, bodyFor(p, await claimFor(p)))).status).toBe(201);
    expect(await states(p)).toEqual([["open"], ["open"]]);
  }, 120_000);

  it("storage: a person keeps at most 64 claims in a company, and unused ones go a day after they expire", async () => {
    const local = await localAccount(two, ids.bluebird, "Collector");
    const mint = (companyId: string) => makeClaim(two, local.userId, ids.bluebird, { peer: { server: one.base, companyId, userId: "someone" } });
    const remote = Array.from({ length: 65 }, () => randomUUID());
    const first = remote[0]!;
    await selectedFixture(local.userId, one.base, "someone", remote);
    const answers = [(await mint(first)).status];
    for (let n = 1; n < 64; n++) answers.push((await mint(remote[n]!)).status);
    expect(new Set(answers)).toEqual(new Set([201]));
    const over = await mint(remote[64]!);
    expect([over.status, over.body?.code]).toEqual([409, "link_limit"]);
    expect((await mint(first)).status, "a new code for the same pair takes no slot").toBe(201);
    const mine = eq(primaryAgentAccountLinks.userId, local.userId);
    await two.db.update(primaryAgentAccountLinks).set({ claimExpiresAt: new Date(Date.now() - 23 * 60 * 60 * 1000) }).where(mine);
    expect((await mint(remote[64]!)).status).toBe(409);
    await two.db.update(primaryAgentAccountLinks).set({ claimExpiresAt: new Date(Date.now() - 25 * 60 * 60 * 1000) }).where(mine);
    expect((await mint(remote[64]!)).status).toBe(201);
    expect(await two.db.select().from(primaryAgentAccountLinks).where(mine)).toHaveLength(1);
  }, 120_000);

  it("a claim whose statement runs out while it waits for the company is refused and stays unused", async () => {
    const peer = await fakePeer();
    const local = await localAccount(two, ids.bluebird, "Waiting");
    const fromUser = `made-up-${randomUUID()}`;
    await selectedFixture(local.userId, peer.base, fromUser, [peer.companyId]);
    try {
      const claim = await makeClaim(two, local.userId, ids.bluebird, { peer: { server: peer.base, companyId: peer.companyId, userId: fromUser } });
      const use = () => peer.send(two, ids.bluebird, local.userId, fromUser, { kind: "account_link", generation: 0, claimToken: claim.body.claimToken });
      const { sent } = await two.db.$client.begin(async (tx) => {
        await tx.unsafe("select id from companies where id = $1 for update", [ids.bluebird]);
        const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
        const sent = use();
        await vi.waitFor(async () => {
          const [waiting] = await two.db.$client.unsafe(
            "select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid],
          ) as unknown as Array<{ n: number }>;
          expect(waiting?.n).toBeGreaterThan(0);
        }, { timeout: 5_000, interval: 50 });
        vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 100_000 });
        return { sent };
      });
      const late = await sent;
      expect([late.status, late.body?.code]).toEqual([401, "assertion_invalid"]);
      expect(await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, local.userId))).toHaveLength(0);
      expect((await use()).status, "a fresh statement still uses the claim").toBe(200);
    } finally {
      vi.useRealTimers();
      await peer.close();
    }
  }, 60_000);

  it("a claim whose statement runs out while it waits for the half itself is refused and stays unused", async () => {
    const peer = await fakePeer();
    const local = await localAccount(two, ids.bluebird, "Holding");
    const fromUser = `made-up-${randomUUID()}`;
    await selectedFixture(local.userId, peer.base, fromUser, [peer.companyId]);
    const code = () => makeClaim(two, local.userId, ids.bluebird, { peer: { server: peer.base, companyId: peer.companyId, userId: fromUser } });
    const use = (claimToken: string) => peer.send(two, ids.bluebird, local.userId, fromUser, { kind: "account_link", generation: 0, claimToken });
    const claims = () => two.db.select().from(primaryAgentAccountLinks).where(eq(primaryAgentAccountLinks.userId, local.userId));
    try {
      expect((await use((await code()).body.claimToken)).status).toBe(200);
      const [half] = await two.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, local.userId));
      const again = (await code()).body.claimToken;
      // A hello or a stop holds the half without the company's lock.
      const { sent } = await two.db.$client.begin(async (tx) => {
        await tx.unsafe("select id from primary_agent_links where id = $1 for update", [half!.id]);
        const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
        const sent = use(again);
        await vi.waitFor(async () => {
          const [waiting] = await two.db.$client.unsafe(
            "select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid],
          ) as unknown as Array<{ n: number }>;
          expect(waiting?.n).toBeGreaterThan(0);
        }, { timeout: 5_000, interval: 50 });
        vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 100_000 });
        return { sent };
      });
      const late = await sent;
      expect([late.status, late.body?.code]).toEqual([401, "assertion_invalid"]);
      expect((await claims()).map((row) => row.acceptedAt)).toEqual([null]);
      expect((await use(again)).status, "a fresh statement still uses the claim").toBe(200);
    } finally {
      vi.useRealTimers();
      await peer.close();
    }
  }, 60_000);

  it("a key set past its five minutes is not trusted while it cannot be read, and the sender is told to try again", async () => {
    const peer = await fakePeer();
    const local = await localAccount(two, ids.bluebird, "Keys");
    const fromUser = `made-up-${randomUUID()}`;
    try {
      await selectedFixture(local.userId, peer.base, fromUser, [peer.companyId]);
      const claim = await makeClaim(two, local.userId, ids.bluebird, { peer: { server: peer.base, companyId: peer.companyId, userId: fromUser } });
      const hello = (generation: number) => peer.send(two, ids.bluebird, local.userId, fromUser, { kind: "hello", generation });
      expect((await peer.send(two, ids.bluebird, local.userId, fromUser, { kind: "account_link", generation: 0, claimToken: claim.body.claimToken })).status).toBe(200);
      expect((await hello(1)).status).toBe(200);
      peer.keys = "down";
      expect((await hello(2)).status).toBe(200); // still within its five minutes
      vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 5 * 60 * 1000 + 1_000 });
      const asked = peer.keyReads;
      const refused = [await hello(3), await hello(3), await hello(3)];
      expect(refused.map((answer) => [answer.status, answer.body?.code])).toEqual(refused.map(() => [503, "server_error"]));
      expect(peer.keyReads - asked).toBe(1);
      peer.keys = "withdrawn";
      vi.setSystemTime(Date.now() + 11_000);
      expect((await hello(3)).body?.code).toBe("assertion_invalid");
      peer.keys = "published";
      vi.setSystemTime(Date.now() + 61_000);
      expect((await hello(3)).status).toBe(200);
    } finally {
      vi.useRealTimers();
      await peer.close();
    }
  }, 120_000);
});
