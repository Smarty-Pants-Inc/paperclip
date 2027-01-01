import { AsyncResource } from "node:async_hooks";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  companies, companyMemberships, companySecretBindings, companySecrets, companySecretVersions, connectionGrants, createDb, toolAccessAuditEvents, toolConnections, toolProfileBindings, toolProfileEntries, toolProfiles,
  userSecretDeclarations,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { withAccountHomeSecretMutationLock } from "@paperclipai/adapter-codex-local/server";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";

const original = randomUUID();
const replacement = randomUUID();
const second = randomUUID();
const names: Record<string, string> = { [original]: "original", [replacement]: "replacement", [second]: "second" };
/** Run something as if it had not been started from here. */
const outer = new AsyncResource("outside");
const outside = <T>(run: () => T): T => outer.runInAsyncScope(run);
const digest = (value: string) => createHash("sha256").update(value).digest("hex");
const field = "credentials.authorization";
const header = "headers.X-Kite-Key";
const twin = "headers.X-Kite-Twin";

describe("Change sign-in method on a connected custom app", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const board = express();
  let link: string;
  const received: string[] = [];
  /** The key the app got in a second header, if it got one. */
  let receivedTwin: string | undefined;
  /** While set, the app has a new key in its hands and does not answer yet. */
  let slow: { key: string; asked: () => void; answer: Promise<void> } | null = null;
  /** A wrong key that the app takes its time to turn down. */
  let refuseSlowly: { key: string; asked: () => void; answer: Promise<void> } | null = null;
  /** Runs as the app gets any request with the replacement key, before it answers. */
  let onReplacement: (() => Promise<void>) | null = null;
  /** How the app turns a wrong key down: plainly, or by asking for a sign-in it offers. */
  let refusal: "plain" | "sign-in" = "plain";
  // A private, one-tool MCP endpoint. Only the synthetic keys work.
  const app = createServer(async (req, res) => {
    const origin = `http://${req.headers.host}`;
    const json = (value: unknown) => res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(value));
    if (req.url?.startsWith("/.well-known/oauth-protected-resource")) return json({ resource: `${origin}/mcp`, authorization_servers: [origin] });
    if (req.url?.startsWith("/.well-known/")) {
      return json({ issuer: origin, authorization_endpoint: `${origin}/authorize`, token_endpoint: `${origin}/token`,
        registration_endpoint: `${origin}/register`, response_types_supported: ["code"], code_challenge_methods_supported: ["S256"] });
    }
    const key = Object.keys(names).find((value) => req.headers.authorization === `Bearer ${value}` || req.headers["x-kite-key"] === value);
    // An address of the app may hold a key too; then that one has to be right as well.
    const addressed = new URL(req.url ?? "/", origin).searchParams.get("key");
    if (addressed !== null && !names[addressed]) return res.writeHead(403).end();
    if (refuseSlowly && req.headers.authorization === `Bearer ${refuseSlowly.key}`) { const { asked, answer } = refuseSlowly; asked(); await answer; }
    if (!key && refusal === "plain") return res.writeHead(403).end();
    if (!key) return res.writeHead(401, { "WWW-Authenticate": `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"` }).end();
    if (key === replacement) await onReplacement?.();
    if (slow?.key === key) { slow.asked(); await slow.answer; }
    if (req.method !== "POST") return res.writeHead(405).end();
    let body = "";
    for await (const chunk of req) body += chunk;
    const { id, method, params } = JSON.parse(body);
    if (id == null) return res.writeHead(202).end();
    if (method === "tools/list") {
      received.push(names[key]!);
      receivedTwin = names[String(req.headers["x-kite-twin"])];
    }
    const result = method === "initialize"
      ? { protocolVersion: params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "Kites", version: "1" } }
      : { tools: ["list_kites", ...(names[key] === "second" ? ["count_kites"] : [])] // This key may do more.
          .map((name) => ({ name, description: "Read-only", inputSchema: { type: "object" }, annotations: { readOnlyHint: true } })) };
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id, result }));
  });

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("connection-key-", { localOnly: true });
    db = createDb(database.connectionString);
    board.use(express.json(), actorMiddleware(db, { deploymentMode: "local_trusted" }));
    board.use("/api", toolAccessRoutes(db, { deploymentMode: "local_trusted", deploymentExposure: "private" }), secretRoutes(db));
    board.use(errorHandler);
    app.listen(0, "127.0.0.1");
    await once(app, "listening");
    const address = app.address();
    if (!address || typeof address === "string") throw new Error("No MCP port");
    link = `http://127.0.0.1:${address.port}/mcp`;
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    if (app.listening) await new Promise<void>((resolve) => app.close(() => resolve()));
    await database?.cleanup();
  });

  /** Hold the app's answer to this key. `asked` resolves once the app has it; `answer` lets it go on. */
  function hold(key: string) {
    let asked!: () => void, answer!: () => void;
    const wasAsked = new Promise<void>((resolve) => { asked = resolve; });
    slow = { key, asked, answer: new Promise<void>((resolve) => { answer = resolve; }) };
    return { asked: wasAsked, answer: () => { slow = null; answer(); } };
  }

  /** Until this request waits for a row another transaction holds, or is over. */
  async function waitsOrEnds(running: Promise<unknown>) {
    let over = false;
    void running.finally(() => { over = true; });
    await vi.waitFor(async () => {
      const waiting = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`);
      expect(over || waiting.length > 0).toBe(true);
    }, { timeout: 20_000, interval: 50 });
  }

  async function connect(grantKind: "organization" | "user" = "organization", options: { path?: string; companyId?: string; address?: string } = {}) {
    const companyId = options.companyId ?? randomUUID(), keyPath = options.path ?? field;
    if (!options.companyId) await db.insert(companies).values({ id: companyId, name: "Kites", issuePrefix: `KT${companyId.slice(0, 6).toUpperCase()}` });
    const before = new Set((await db.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.companyId, companyId))).map((row) => row.id));
    const path = `/api/companies/${companyId}/tools/apps`;
    const input = { name: "Kites", link, authMode: keyPath === field ? "bearer" : "custom_headers", grantKind };
    const { body } = await request(board).post(`${path}/connect`)
      .send({ ...input, link: options.address ?? link, credentialValues: { [keyPath]: original } }).expect(201);
    const id: string = body.connectionId;
    const finish = (enabled: string[] = body.catalog.map((entry: { id: string }) => entry.id), more: { preserveExistingAccess?: true; keepSavedAccess?: true } = {}, status = 200) =>
      request(board).post(`${path}/${id}/finish`).send({ access: "all_agents", enabledCatalogEntryIds: enabled, ...more }).expect(status);
    await finish();
    const change = (value: string, more: Record<string, string> = {}, setup: { canKeepSavedAccess?: boolean } = { canKeepSavedAccess: true }) =>
      request(board).post(`${path}/connect`)
        .send({ ...input, ...setup, applicationId: body.application.id, reconnectConnectionId: id, credentialValues: { [keyPath]: value, ...more } });
    const row = async () => {
      const [{ status, enabled, authKind, config, credentialRefs, credentialSecretRefs, healthStatus }] = await db.select().from(toolConnections).where(eq(toolConnections.id, id));
      return { status, enabled, authKind, config, credentialRefs, credentialSecretRefs, healthStatus };
    };
    const url = `/api/tool-connections/${id}`;
    const check = async (expected: string) => {
      received.length = 0;
      const response = await request(board).post(`${url}/health-check`);
      expect(response.status, response.body.details?.code).toBe(200);
      expect([...new Set(received)]).toEqual([expected]);
    };
    const secrets = () => db.select({ id: companySecrets.id, key: companySecrets.key, name: companySecrets.name,
      latestVersion: companySecrets.latestVersion }).from(companySecrets).where(eq(companySecrets.companyId, companyId))
      .then((rows) => rows.filter((secret) => !before.has(secret.id)));
    const versions = async () => {
      const rows = await db.select({ id: companySecrets.id, version: companySecretVersions.version,
        status: companySecretVersions.status, hash: companySecretVersions.valueSha256 })
        .from(companySecrets).innerJoin(companySecretVersions, eq(companySecrets.id, companySecretVersions.secretId))
        .where(eq(companySecrets.companyId, companyId)).orderBy(companySecretVersions.version);
      return rows.filter((version) => !before.has(version.id)).map(({ hash, ...row }) => ({ ...row,
        value: Object.keys(names).filter((value) => digest(value) === hash).map((value) => names[value])[0] ?? "unknown" }));
    };
    const [secret] = await secrets();
    const expectRotated = async () => {
      await check("replacement");
      expect(await versions()).toEqual([
        { id: secret.id, version: 1, value: "original", status: "previous" },
        { id: secret.id, version: 2, value: "replacement", status: "current" },
      ]);
      const expected = [{ ...secret, latestVersion: 2 }];
      expect(await secrets()).toEqual(expected);
      if (grantKind === "organization") {
        const list = await request(board).get(`/api/companies/${companyId}/secrets`).expect(200);
        expect(list.body.filter((entry: { id: string }) => !before.has(entry.id))).toMatchObject(expected);
      }
    };
    return { id, companyId, url, change, finish, check, row, secrets, versions, secret, expectRotated };
  }

  it("creates just one App key at version 1", async () => {
    const { secrets, versions, secret, check } = await connect();
    expect(await secrets()).toEqual([{ ...secret, key: expect.stringMatching(/^tool_app\..+\.credentials_authorization$/), latestVersion: 1 }]);
    expect(await versions()).toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
    await check("original");
  });

  it.each(["organization", "user"] as const)("versions the same %s key when Check link accepts the token", async (kind) => {
    const { id, change, finish, expectRotated } = await connect(kind);
    const result = await change(replacement).expect(201);
    expect(result.body.connectionId).toBe(id);
    await finish();
    await expectRotated();
  });

  it("versions a key that goes in a header of its own", async () => {
    const { change, expectRotated } = await connect("organization", { path: header });
    await change(replacement).expect(201);
    await expectRotated();
  });

  it.each([["organization", "plain"], ["organization", "sign-in"], ["user", "plain"], ["user", "sign-in"]] as const)(
    "leaves the %s connection as it was when the app turns the new key down (%s)", async (kind, how) => {
      const { change, secret, secrets, versions, check, row } = await connect(kind);
      await check("original");
      const before = await row();
      refusal = how;
      try {
        const refused = await change(randomUUID());
        expect.soft({ status: refused.status, code: refused.body.details?.code }).toEqual({ status: 422, code: "connection_key_not_accepted" });
      } finally { refusal = "plain"; }
      expect(await row()).toEqual(before);
      expect(before).toMatchObject({ status: "active", enabled: true, authKind: "api_key", healthStatus: "ok" });
      expect(await secrets()).toEqual([secret]);
      expect(await versions()).toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
      await check("original");
    });

  it.each(["organization", "user"] as const)("lets agents go on with the old %s key while the app takes its time over the new one", async (kind) => {
    const { id, companyId, change, check, row, expectRotated } = await connect(kind);
    const app = hold(replacement);
    const changing = change(replacement).then((response) => response);
    try {
      await app.asked;
      expect(await row()).toMatchObject({ status: "active", enabled: true });
      // Nothing is locked: a row another request held would refuse at once.
      await db.transaction(async (tx) => {
        await tx.select().from(toolConnections).where(eq(toolConnections.id, id)).for("update", { noWait: true });
        await tx.select().from(connectionGrants).where(eq(connectionGrants.connectionId, id)).for("update", { noWait: true });
        await tx.select().from(companySecrets).where(eq(companySecrets.companyId, companyId)).for("update", { noWait: true });
      });
      await check("original");
    } finally { app.answer(); }
    expect((await changing).status).toBe(201);
    await expectRotated();
  });

  it("saves nothing when the app was disconnected while the new key was tried", async () => {
    const { url, change, secrets, row } = await connect();
    const app = hold(replacement);
    const changing = change(replacement).then((response) => response);
    try {
      await app.asked;
      await request(board).delete(url).expect(200);
    } finally { app.answer(); }
    expect((await changing).status).toBe(409);
    expect(await secrets()).toEqual([]);
    expect(await row()).toMatchObject({ status: "archived", enabled: false });
  });

  it.each(["organization", "user"] as const)("does not give %s access back that was taken away while the new key was tried", async (kind) => {
    const { id, url, change } = await connect(kind);
    const active = () => db.select({ id: connectionGrants.id }).from(connectionGrants)
      .where(and(eq(connectionGrants.connectionId, id), eq(connectionGrants.status, "active")));
    const [granted] = await active();
    const app = hold(replacement);
    const changing = change(replacement).then((response) => response);
    try {
      await app.asked;
      await request(board).delete(`${url}/grants/${granted!.id}`).expect(200);
      expect(await active()).toEqual([]);
    } finally { app.answer(); }
    const answer = await changing;
    expect({ status: answer.status, code: answer.body.details?.code }).toEqual({ status: 409, code: "connection_sign_in_changed" });
    expect(await active()).toEqual([]);
  });

  it("saves nothing when the app was opened to more people while the new key was tried", async () => {
    const { id, companyId, url, change, check, secrets, secret } = await connect();
    const people = ["kite-flyer", "kite-maker"];
    await db.insert(companyMemberships).values(people.map((principalId) => ({ companyId, principalType: "user" as const, principalId, status: "active" as const, membershipRole: "member" })));
    const [granted] = await db.select({ id: connectionGrants.id }).from(connectionGrants).where(eq(connectionGrants.connectionId, id));
    const openTo = (memberUserIds: string[]) => request(board).put(`${url}/grants/${granted!.id}/members`).send({ memberUserIds }).expect(200);
    await openTo(people.slice(0, 1));
    const app = hold(replacement);
    const changing = change(replacement).then((response) => response);
    try {
      await app.asked;
      await openTo(people);
    } finally { app.answer(); }
    const answer = await changing;
    expect({ status: answer.status, code: answer.body.details?.code }).toEqual({ status: 409, code: "connection_sign_in_changed" });
    expect(await secrets()).toEqual([secret]);
    await check("original");
    // Asked again, with the new circle of people known, it goes through.
    await change(replacement).expect(201);
    await check("replacement");
  });

  it("keeps one key, the last one saved, when two people replace it at once", async () => {
    const { change, secret, secrets, versions, check } = await connect();
    const answers = await Promise.all([change(replacement), change(second)]);
    expect(answers.map((answer) => answer.status)).toEqual([201, 201]);
    const stored = await versions();
    expect(stored.map(({ id, version, status }) => ({ id, version, status }))).toEqual([
      { id: secret.id, version: 1, status: "previous" }, { id: secret.id, version: 2, status: "previous" }, { id: secret.id, version: 3, status: "current" },
    ]);
    expect(stored.map((version) => version.value).sort()).toEqual(["original", "replacement", "second"]);
    expect(await secrets()).toEqual([{ ...secret, latestVersion: 3 }]);
    await check(stored[2]!.value);
  });

  it("replaces a personal key and leaves the company's own key for the same app alone", async () => {
    const company = await connect();
    const personal = await connect("user", { companyId: company.companyId });
    await personal.change(replacement).expect(201);
    await personal.expectRotated();
    expect((await company.versions()).filter((version) => version.id === company.secret.id))
      .toEqual([{ id: company.secret.id, version: 1, value: "original", status: "current" }]);
    await company.check("original");
  });

  it("gives the company's own access back, if it had been taken away, along with the new key", async () => {
    const { id, url, change, expectRotated } = await connect();
    const access = () => db.select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, id), eq(connectionGrants.isDefault, true)));
    const [granted] = await access();
    expect(granted).toMatchObject({ status: "active" });
    await request(board).delete(`${url}/grants/${granted!.id}`).expect(200);
    expect(await access()).toEqual([]);
    await change(replacement).expect(201);
    expect(await access()).toMatchObject([{ kind: "organization", status: "active", revokedAt: null, credentialSecretRefs: granted!.credentialSecretRefs }]);
    await expectRotated();
  });

  it("records the change of a personal key", async () => {
    const { id, change } = await connect("user");
    const recorded = async () => (await db.select().from(toolAccessAuditEvents).where(eq(toolAccessAuditEvents.connectionId, id)))
      .filter((event) => event.action.startsWith("connection_grant.")).map(({ action, reasonCode, details }) => ({ action, reasonCode, details }));
    expect(await recorded()).toEqual([{ action: "connection_grant.created", reasonCode: "personal_identity_created", details: { kind: "user", credentialSecretRefCount: 1 } }]);
    await change(replacement).expect(201);
    expect(await recorded()).toContainEqual({ action: "connection_grant.updated", reasonCode: "personal_identity_reconnected", details: { kind: "user", credentialSecretRefCount: 1 } });
    expect(await recorded()).toHaveLength(2);
  });

  it("never stores a new secret address that the app was not asked at", async () => {
    const { url, change, row, secrets } = await connect("organization", { address: `${link}?key=${original}` });
    const before = await row();
    expect(before.credentialRefs.map((ref) => ref.placement).sort()).toEqual(["header", "url"]);
    const stored = await secrets();
    const answer = await change(replacement, { "remote.url": `${link}?key=${randomUUID()}` });
    if (answer.status >= 400) { expect(await row()).toEqual(before); expect(await secrets()).toEqual(stored); }
    await request(board).post(`${url}/health-check`).expect(200);
  });

  /** What the setup page sends as its last step after a key change: every action on, and that saved access is to be kept. */
  const lastStep = { preserveExistingAccess: true, keepSavedAccess: true } as const;

  it("keeps the access that was saved for the app when the change is finished", async () => {
    const { change, finish, row } = await connect();
    await finish([]);
    const result = await change(replacement).expect(201);
    expect(result.body.catalog).toHaveLength(1);
    expect(result.body).toMatchObject({ keepsSavedAccess: true, connection: { status: "active", enabled: true } });
    // The setup page sends its own defaults here; what was saved wins.
    const finished = await finish(undefined, lastStep);
    expect(finished.body.profileEntries, "actions allowed that were off before").toEqual([]);
    expect((await row()).config).not.toHaveProperty("mcpPreserveAccess");
  });

  it("allows an action that only the new key offers, and leaves one off that was turned off", async () => {
    const { change, finish } = await connect();
    await finish([]);
    const { body } = await change(second).expect(201);
    const finished = await finish(undefined, lastStep);
    const added = body.catalog.find((entry: { toolName: string }) => entry.toolName === "count_kites");
    expect(finished.body.profileEntries.map((entry: { catalogEntryId: string }) => entry.catalogEntryId)).toEqual([added.id]);
  });

  it("does what the Permissions page says next when the setup was left before its last step", async () => {
    const { change, finish, row, check } = await connect();
    await change(replacement).expect(201);
    // The person closes the setup here. Later the Permissions page turns the action off; it sends its choice to the same address.
    const saved = await finish([]);
    expect(saved.body.profileEntries, "actions still allowed after they were turned off").toEqual([]);
    expect((await row()).config).not.toHaveProperty("mcpPreserveAccess");
    expect(await row()).toMatchObject({ status: "active", enabled: true });
    await check("replacement");
  });

  it("leaves permissions alone that were changed, and an app that was paused, before the setup's last step arrived", async () => {
    const { id, change, finish, row } = await connect();
    await change(replacement).expect(201);
    await finish([]); // The Permissions page, in another tab.
    await db.update(toolConnections).set({ enabled: false }).where(eq(toolConnections.id, id));
    const finished = await finish(undefined, lastStep);
    expect(finished.body.profileEntries, "actions the setup's last step turned on again").toEqual([]);
    expect(await row()).toMatchObject({ enabled: false });
  });

  it("changes nothing, and says why, while another installation of the app uses the same stored key", async () => {
    const { url, change, check, row, secret, versions } = await connect();
    const before = await row();
    await request(board).post(`${url}/grants/installations`)
      .send({ providerTenant: { name: "Second workspace" }, credentialSecretRefs: before.credentialSecretRefs }).expect(201);
    const answer = await change(replacement);
    expect.soft({ status: answer.status, code: answer.body.details?.code }).toEqual({ status: 409, code: "connection_key_shared_by_installation" });
    expect(await versions()).toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
    expect(await row()).toMatchObject({ ...before, healthStatus: expect.anything() });
    await check("original");
  });

  it("sees a project that is just taking up the same stored key", async () => {
    const { companyId, change, check, secret, versions } = await connect();
    let commit!: () => void;
    const mayCommit = new Promise<void>((resolve) => { commit = resolve; });
    let written!: () => void;
    const isWritten = new Promise<void>((resolve) => { written = resolve; });
    const binding = db.transaction(async (tx) => {
      await tx.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "project", targetId: randomUUID(), configPath: "env.KITE_KEY" });
      written();
      await mayCommit;
    });
    await isWritten;
    const changing = change(replacement).then((response) => response);
    await waitsOrEnds(changing);
    commit();
    await binding;
    expect((await changing).status).toBe(201);
    await check("replacement");
    expect((await versions()).filter((version) => version.id === secret.id), "the key the project uses").toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
  });

  it("sees a project that is just taking up the same personal key", async () => {
    const { companyId, change, check, secret, versions } = await connect("user");
    const [{ definitionId }] = await db.select({ definitionId: companySecrets.userSecretDefinitionId }).from(companySecrets).where(eq(companySecrets.id, secret.id));
    let commit!: () => void, written!: () => void;
    const mayCommit = new Promise<void>((resolve) => { commit = resolve; }), isWritten = new Promise<void>((resolve) => { written = resolve; });
    const declaring = db.transaction(async (tx) => {
      await tx.insert(userSecretDeclarations).values({ companyId, userSecretDefinitionId: definitionId!, targetType: "project", targetId: randomUUID(), configPath: "env.KITE_KEY", envKey: "KITE_KEY" });
      written();
      await mayCommit;
    });
    await isWritten;
    const changing = change(replacement).then((response) => response);
    await waitsOrEnds(changing);
    commit();
    await declaring;
    expect((await changing).status).toBe(201);
    await check("replacement");
    expect((await versions()).filter((version) => version.id === secret.id), "the key the project uses").toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
  });

  it("sets the app up as before for a page that does not know how to keep its access", async () => {
    const { change, finish, row, check } = await connect();
    await finish([]);
    const result = await change(replacement, {}, {}).expect(201); // A page that was opened before this version.
    expect(result.body).not.toHaveProperty("keepsSavedAccess");
    expect(await row()).toMatchObject({ status: "draft", enabled: false });
    const finished = await finish(undefined, { preserveExistingAccess: true });
    expect(finished.body.profileEntries, "actions allowed that were off before").toEqual([]);
    expect(await row()).toMatchObject({ status: "active", enabled: true });
    await check("replacement");
  });

  it("does not make access anew that was removed before the setup's last step arrived", async () => {
    const { id, companyId, change, finish, check } = await connect();
    await change(replacement).expect(201);
    const saved = () => db.select({ id: toolProfiles.id }).from(toolProfiles).where(and(eq(toolProfiles.companyId, companyId), eq(toolProfiles.profileKey, `app:${id}`)));
    expect(await saved()).toHaveLength(1);
    await db.delete(toolProfiles).where(eq(toolProfiles.companyId, companyId));
    const answer = await finish(undefined, lastStep, 409);
    expect(answer.body.details?.code).toBe("connection_access_removed");
    expect(await saved()).toEqual([]);
    await check("replacement");
  });

  it("does not make access anew that was removed while the app was asked", async () => {
    const { id, companyId, change, finish, check } = await connect();
    const app = hold(replacement);
    const changing = change(replacement).then((response) => response);
    try {
      await app.asked;
      await db.delete(toolProfiles).where(eq(toolProfiles.companyId, companyId));
    } finally { app.answer(); }
    expect(await changing).toMatchObject({ status: 201, body: { keepsSavedAccess: true } });
    expect((await finish(undefined, lastStep, 409)).body.details?.code).toBe("connection_access_removed");
    expect(await db.select({ id: toolProfiles.id }).from(toolProfiles).where(and(eq(toolProfiles.companyId, companyId), eq(toolProfiles.profileKey, `app:${id}`)))).toEqual([]);
    await check("replacement");
  });

  it.each(["deleted", "archived"] as const)("leaves saved access %s, whichever of the change's questions the app is answering just then", async (how) => {
    // Count the questions first; then take the access away during each of them in turn, as the Profiles page does.
    let questions = 0;
    const counted = await connect();
    onReplacement = async () => { questions += 1; };
    try { await counted.change(replacement).expect(201); } finally { onReplacement = null; }
    expect(questions).toBeGreaterThan(1);
    const broughtBack: unknown[] = [];
    for (let moment = 1; moment <= questions; moment += 1) {
      const { id, companyId, change, finish, check } = await connect();
      const saved = async () => {
        const [profile] = await db.select({ id: toolProfiles.id, status: toolProfiles.status }).from(toolProfiles)
          .where(and(eq(toolProfiles.companyId, companyId), eq(toolProfiles.profileKey, `app:${id}`)));
        if (!profile) return { status: "deleted", actions: 0, bindings: 0 };
        const of = async (table: typeof toolProfileEntries | typeof toolProfileBindings) => (await db.select().from(table).where(eq(table.profileId, profile.id))).length;
        return { status: profile.status, actions: await of(toolProfileEntries), bindings: await of(toolProfileBindings) };
      };
      const [{ id: profileId }] = await db.select({ id: toolProfiles.id }).from(toolProfiles).where(eq(toolProfiles.profileKey, `app:${id}`));
      let asked = 0, takenAway: Awaited<ReturnType<typeof saved>> | undefined;
      onReplacement = async () => {
        if (++asked !== moment) return;
        if (how === "deleted") await request(board).delete(`/api/tool-profiles/${profileId}`).send({ force: true }).expect(200);
        else await request(board).patch(`/api/tool-profiles/${profileId}`).send({ status: "archived" }).expect(200);
        takenAway = await saved();
      };
      try { await change(replacement).expect(201); } finally { onReplacement = null; }
      expect(takenAway).toMatchObject({ status: how });
      const afterChange = await saved();
      await finish(undefined, lastStep, how === "deleted" ? 409 : 200);
      const afterLastStep = await saved();
      for (const [step, now] of Object.entries({ afterChange, afterLastStep })) {
        if (JSON.stringify(now) !== JSON.stringify(takenAway)) broughtBack.push({ question: `${moment} of ${questions}`, step, takenAway, now });
      }
      await check("replacement");
    }
    expect(broughtBack, "access that came back").toEqual([]);
  });

  it("keeps an accepted key when an older setup of the same app fails afterwards", async () => {
    const { change, check, row } = await connect();
    // A page from before this version has the app in setup, and waits for its answer to a key that will be refused.
    const refused = randomUUID();
    let asked!: () => void, answer!: () => void;
    const wasAsked = new Promise<void>((resolve) => { asked = resolve; }), mayAnswer = new Promise<void>((resolve) => { answer = resolve; });
    refuseSlowly = { key: refused, asked, answer: mayAnswer };
    const older = change(refused, {}, {}).then((response) => response);
    try {
      await wasAsked;
      expect(await row()).toMatchObject({ status: "draft" });
      expect((await change(replacement)).status).toBe(201);
    } finally { answer(); refuseSlowly = null; }
    expect((await older).status).toBeGreaterThanOrEqual(400);
    await check("replacement");
  });

  it("does not hold the stored key while it waits for other changes to the company's keys", async () => {
    const { companyId, change, expectRotated } = await connect();
    let changing: Promise<{ status: number }> | undefined;
    await withAccountHomeSecretMutationLock(undefined, companyId, async () => { // As the Secrets page holds it while it changes a key.
      received.length = 0;
      // Not awaited in here: it must not count as part of this lock's holder.
      changing = outside(() => change(replacement).then((response) => response));
      await vi.waitFor(() => expect(received).toContain("replacement"), { timeout: 10_000 });
      await new Promise((resolve) => setTimeout(resolve, 500));
      await db.transaction((tx) => tx.select().from(companySecrets).where(eq(companySecrets.companyId, companyId)).for("update", { noWait: true }));
    });
    expect((await changing!).status).toBe(201);
    await expectRotated();
  });

  it("leaves another app's key alone when both used the same stored one", async () => {
    const { companyId, change, check, row, secret, secrets, versions } = await connect();
    const { credentialRefs, credentialSecretRefs } = await row();
    const other = await request(board).post(`/api/companies/${companyId}/tools/connections`).send({
      name: "Kites for the other team", transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
      config: { url: link }, credentialRefs, credentialSecretRefs });
    expect(other.status, JSON.stringify(other.body)).toBe(201);
    const checkOther = async () => {
      received.length = 0;
      await request(board).post(`/api/tool-connections/${other.body.id}/health-check`).expect(200);
      return [...new Set(received)];
    };
    expect(await checkOther()).toEqual(["original"]);
    await change(replacement).expect(201);
    expect.soft(await checkOther(), "the key the other app's calls carry").toEqual(["original"]);
    await check("replacement");
    expect((await versions()).filter((version) => version.id === secret.id)).toEqual([{ id: secret.id, version: 1, value: "original", status: "current" }]);
    expect(await secrets()).toHaveLength(2);
    // It has a key of its own now, so the next change is a new version of that one.
    await change(second).expect(201);
    await check("second");
    expect(await secrets()).toHaveLength(2);
    expect(await checkOther()).toEqual(["original"]);
  });

  it("stores each header's own key when both used the same stored one", async () => {
    const { url, change, check, row, secrets } = await connect("organization", { path: header });
    const { credentialRefs: [ref], credentialSecretRefs: [secretRef] } = await row();
    await request(board).patch(url).send({
      credentialRefs: [ref, { ...ref, name: twin, key: "X-Kite-Twin" }], credentialSecretRefs: [secretRef, { ...secretRef, configPath: twin }],
    }).expect(200);
    await check("original");
    expect(receivedTwin).toBe("original");
    await change(replacement, { [twin]: second }).expect(201);
    await check("replacement");
    expect(receivedTwin, "the key in the second header").toBe("second");
    expect(await secrets()).toHaveLength(2);
  });

  it("still versions the key through Secrets → Replace value", async () => {
    const { secret, expectRotated } = await connect();
    await request(board).post(`/api/secrets/${secret.id}/rotate`).send({ value: replacement }).expect(200);
    await expectRotated();
  });

  it("archives the connection and removes its owned key on disconnect", async () => {
    const { url, secrets } = await connect();
    const result = await request(board).delete(url).expect(200);
    expect(result.body).toMatchObject({ status: "archived", removal: { secretsRevoked: 1 } });
    expect(await secrets()).toEqual([]);
  });
});
