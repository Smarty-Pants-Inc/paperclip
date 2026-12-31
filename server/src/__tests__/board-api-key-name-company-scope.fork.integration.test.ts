// test-budget:allow-standalone-db: one server with its own embedded database and a 127.0.0.1 listener, talking real HTTP
//
// A person who belongs to two companies makes a user API key restricted to one of them, then revokes it. The server
// writes a "key created" and a "key revoked" row into each company the person belongs to. The key's name, and the
// company it is restricted to, belong to that one company: another company's members must not read them, from the
// activity route or from the company's live events. A key with no company restriction belongs to every company of
// its person, so each company's rows keep its name. Everything is driven through the server's own routes, by made-up
// people in made-up companies.
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import request from "supertest";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, createDb, principalPermissionGrants, type Db } from "@paperclipai/db";
import { createApp } from "../app.js";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const SESSION_HEADER = "x-test-session-user";
const SCOPED_KEY_NAME = "Example Acorn-only helper";
const OPEN_KEY_NAME = "Example everywhere helper";

type ActivityRow = { action: string; actorType: string; actorId: string; details: Record<string, unknown> | null };

/** What an assertion message may say about a response: its status and error code, never its body (it can hold a key). */
function failure(res: { status: number; body?: unknown }): string {
  const body = res.body && typeof res.body === "object" ? (res.body as Record<string, unknown>) : {};
  const error = body.error && typeof body.error === "object" ? (body.error as Record<string, unknown>).code : body.error;
  const code = [body.code, error].find((value) => typeof value === "string" || typeof value === "number");
  return `status ${res.status}${code === undefined ? "" : ` code ${String(code).slice(0, 80)}`}`;
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a user API key's name stays in the companies the key belongs to", () => {
  const previousEnv: Record<string, string | undefined> = {};
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  let http: Server;
  let sockets: ReturnType<typeof setupLiveEventsWebSocketServer>;
  let app: Awaited<ReturnType<typeof createApp>>;
  let origin: string;
  const names = new Map<string, string>();

  const sessionFor = (userId: string | null) => (userId
    ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: names.get(userId) ?? "Made-up person", email: `${userId}@example.test` } } as never
    : null);

  beforeAll(async () => {
    for (const [name, value] of Object.entries({ PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex") })) {
      previousEnv[name] = process.env[name];
      process.env[name] = value;
    }
    database = await startEmbeddedPostgresTestDatabase("board-key-name-scope-", { localOnly: true });
    db = createDb(database.connectionString);
    directory = await mkdtemp(join(tmpdir(), "board-key-name-scope-"));
    http = createServer();
    http.listen(0, "127.0.0.1");
    await once(http, "listening");
    const port = (http.address() as AddressInfo).port;
    origin = `http://127.0.0.1:${port}`;
    app = await createApp(db, {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => sessionFor(req.header(SESSION_HEADER) ?? null),
    } as Parameters<typeof createApp>[1]);
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    // The company's live events, on the same listener, as the server serves them to a signed-in browser.
    sockets = setupLiveEventsWebSocketServer(http, db, {
      deploymentMode: "authenticated", allowedHostnames: ["127.0.0.1"],
      resolveSessionFromHeaders: async (headers) => sessionFor(headers.get(SESSION_HEADER)),
    });
  }, 240_000);

  afterAll(async () => {
    for (const client of sockets?.clients ?? []) client.terminate();
    if (http) {
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    }
    await app?.locals.paperclipShutdown?.();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (directory) await rm(directory, { recursive: true, force: true });
    for (const [name, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  async function person(name: string) {
    const userId = `${name.toLowerCase()}-${randomUUID().slice(0, 8)}`;
    names.set(userId, `${name} Example`);
    await db.insert(authUsers).values({ id: userId, name: `${name} Example`, email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    return userId;
  }

  async function company(name: string) {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name, issuePrefix: `X${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    return companyId;
  }

  async function addMember(companyId: string, userId: string, membershipRole: "owner" | "member") {
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole, status: "active" });
  }

  /** Ada belongs to Acorn and to Birch; Bea, an owner of Birch who may read its audit feed, does not belong to Acorn. */
  async function setup() {
    const ada = await person("Ada");
    const bea = await person("Bea");
    const acorn = await company("Acorn Example");
    const birch = await company("Birch Example");
    await addMember(acorn, ada, "owner");
    await addMember(birch, ada, "owner");
    await addMember(birch, bea, "owner");
    // Bea may read Birch's audit feed in full, with each row's details.
    await db.insert(principalPermissionGrants).values({ companyId: birch, principalType: "user", principalId: bea, permissionKey: "audit:view_agent_actions" });
    return { ada, bea, acorn, birch };
  }

  const asPerson = (userId: string) => ({ [SESSION_HEADER]: userId, origin });

  /** The person makes a named key in a signed-in session, through the key route, and later revokes it there. */
  async function makeKey(userId: string, name: string, companyId?: string) {
    const res = await request(origin).post("/api/board-api-keys").set(asPerson(userId)).send({ name, ...(companyId ? { companyId } : {}) });
    expect(res.status, failure(res)).toBe(201);
    return res.body.id as string;
  }

  async function revokeKey(userId: string, keyId: string) {
    const res = await request(origin).delete(`/api/board-api-keys/${keyId}`).set(asPerson(userId));
    expect(res.status, failure(res)).toBe(200);
  }

  /** The key's created and revoked rows, as the reader reads the company's activity page. */
  async function keyRows(readerId: string, companyId: string, keyId: string): Promise<ActivityRow[]> {
    const res = await request(origin).get(`/api/companies/${companyId}/activity`).query({ limit: 200 }).set(asPerson(readerId));
    expect(res.status, failure(res)).toBe(200);
    return (res.body as ActivityRow[])
      .filter((row) => row.action.startsWith("board_api_key.") && row.details?.boardApiKeyId === keyId)
      .sort((a, b) => a.action.localeCompare(b.action));
  }

  /** The reader's signed-in browser, listening to one company's live events. */
  async function liveEvents(readerId: string, companyId: string) {
    const socket = new WebSocket(`ws://127.0.0.1:${(http.address() as AddressInfo).port}/api/companies/${companyId}/events/ws`,
      { headers: { [SESSION_HEADER]: readerId, origin } });
    const received: Array<{ type: string; payload: Record<string, unknown> }> = [];
    const waiters: Array<() => void> = [];
    socket.on("message", (bytes) => {
      received.push(JSON.parse(bytes.toString()));
      for (const wake of waiters.splice(0)) wake();
    });
    await once(socket, "open");
    /** The first activity event with this action about this person; waits for it when it has not arrived yet. */
    async function activity(action: string, userId: string) {
      for (;;) {
        const event = received.find((entry) => entry.type === "activity.logged" && entry.payload.action === action
          && entry.payload.entityId === userId);
        if (event) return event.payload;
        await new Promise<void>((resolve) => waiters.push(resolve));
      }
    }
    return { activity, close: () => socket.terminate() };
  }

  it("keeps a key restricted to one company, its name and that company out of the other company's rows and live events", async () => {
    const { ada, bea, acorn, birch } = await setup();
    const birchLive = await liveEvents(bea, birch);
    try {
      const keyId = await makeKey(ada, SCOPED_KEY_NAME, acorn);
      await revokeKey(ada, keyId);

      // Acorn, the key's own company: both rows name the key, as before.
      const acornRows = await keyRows(ada, acorn, keyId);
      expect(acornRows.map((row) => [row.action, row.actorId, row.details?.name])).toEqual([
        ["board_api_key.created", ada, SCOPED_KEY_NAME],
        ["board_api_key.revoked", ada, SCOPED_KEY_NAME],
      ]);
      expect(acornRows[0]!.details?.companyId).toBe(acorn);

      // For each row or event: does it carry the key's name, and does it carry Acorn's id?
      const shows = (value: unknown) => {
        const text = JSON.stringify(value);
        return { name: text.includes(SCOPED_KEY_NAME), acorn: text.includes(acorn) };
      };
      const hidden = { name: false, acorn: false };

      // Birch: Bea, who is not in Acorn, still sees that Ada made and revoked a key, but not its name or its company.
      const birchRows = await keyRows(bea, birch, keyId);
      expect(birchRows.map((row) => [row.action, row.actorId, shows(row.details)])).toEqual([
        ["board_api_key.created", ada, hidden],
        ["board_api_key.revoked", ada, hidden],
      ]);
      expect(birchRows[1]!.details?.revokedVia).toBe("board_api_key_lifecycle");

      // Birch's audit feed, all actors, as Bea (an owner of Birch) reads it.
      const audit = await request(origin).get(`/api/companies/${birch}/audit/agent-actions`).query({ actorScope: "all", limit: 200 }).set(asPerson(bea));
      expect(audit.status, failure(audit)).toBe(200);
      const auditRows = (audit.body.items as ActivityRow[])
        .filter((row) => row.action.startsWith("board_api_key.") && row.actorId === ada)
        .sort((a, b) => a.action.localeCompare(b.action));
      expect([audit.body.accessTier, auditRows.map((row) => [row.action, shows(row.details)])]).toEqual(["full", [
        ["board_api_key.created", hidden],
        ["board_api_key.revoked", hidden],
      ]]);

      // Birch's live events, as Bea's browser receives them (the browser's events carry no details at all).
      const birchEvents = [];
      for (const action of ["board_api_key.created", "board_api_key.revoked"]) {
        birchEvents.push([action, shows(await birchLive.activity(action, ada))]);
      }
      expect(birchEvents).toEqual([["board_api_key.created", hidden], ["board_api_key.revoked", hidden]]);
    } finally {
      birchLive.close();
    }
  });

  it("keeps the name on every company's rows for a key with no company restriction", async () => {
    const { ada, bea, acorn, birch } = await setup();
    const keyId = await makeKey(ada, OPEN_KEY_NAME);
    await revokeKey(ada, keyId);
    for (const [reader, companyId] of [[ada, acorn], [bea, birch]] as const) {
      const rows = await keyRows(reader, companyId, keyId);
      expect(rows.map((row) => [row.action, row.details?.name])).toEqual([
        ["board_api_key.created", OPEN_KEY_NAME],
        ["board_api_key.revoked", OPEN_KEY_NAME],
      ]);
    }
  });
});
