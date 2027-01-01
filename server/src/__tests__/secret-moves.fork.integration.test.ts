/**
 * Fork: a signed-in person switches a stored secret, in place, to the 1Password field that holds the same value, and back. The server's real
 * routes, a real database, the real readers of an AI account's key and of a routine trigger's key, and the provider's real worker; only
 * 1Password itself and the AI account's gateway are stand-ins. Made-up values only.
 */
import { createHash, createHmac, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  activityLog, agents, authUsers, companyMemberships, companySecretMoves, companySecrets, companySecretVersions, connectionGrants, heartbeatRuns,
  principalPermissionGrants, secretAccessEvents, toolApplications, toolConnections,
} from "@paperclipai/db";
import type { SecretMove } from "@paperclipai/shared";
import { and, asc, desc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { secretMoveService } from "../services/secret-moves.js";
import { secretService } from "../services/secrets.js";
import { startOnePasswordStandIn, useOnePasswordStandIn } from "./helpers/onepassword-stand-in.fork.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const VAULTS = "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS";
const SAVED_ENV = [VAULTS, "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS", "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN", "PAPERCLIP_AGENT_JWT_SECRET",
  "PAPERCLIP_SECRETS_MASTER_KEY_FILE", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "PAPERCLIP_HOME", "PAPERCLIP_API_URL"];
const REFUSED_ITEM = "r".repeat(26);
const MODEL = "made-up-model";
const sha256 = (text: string) => createHash("sha256").update(text, "utf8").digest("hex");
const objectId = () => randomUUID().replaceAll("-", "").slice(0, 26);

type Reply = { status: number; body: any };

describe("switching a stored secret to its 1Password field", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let onePassword: Awaited<ReturnType<typeof startOnePasswordStandIn>>;
  let restoreSdk: () => void;
  let gateway: Server;
  let home: string;
  /** The keys the AI account's gateway was called with since the last look. */
  const gatewayKeys: string[] = [];
  /** Everything the routes answered, to look for a value in it. */
  const answers: string[] = [];
  const saved = new Map(SAVED_ENV.map((name) => [name, process.env[name]]));

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "paperclip-secret-moves-"));
    onePassword = await startOnePasswordStandIn();
    restoreSdk = useOnePasswordStandIn(onePassword.address);
    gateway = createServer((request, response) => {
      gatewayKeys.push(request.headers.authorization ?? "");
      request.resume().on("end", () => response.setHeader("content-type", "application/json").end(JSON.stringify({
        id: "made-up", object: "chat.completion", created: 1, model: MODEL, usage: { prompt_tokens: 1, completion_tokens: 1, total_tokens: 2 },
        choices: [{ index: 0, message: { role: "assistant", content: JSON.stringify({ violation: false, findings: [] }) }, finish_reason: "stop" }],
      })));
    }).listen(0, "127.0.0.1");
    await once(gateway, "listening");
    Object.assign(process.env, {
      PAPERCLIP_HOME: home, PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
      PAPERCLIP_SECRETS_MASTER_KEY_FILE: join(home, "master.key"), PAPERCLIP_API_URL: "https://paperclip.fixture.invalid",
      PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: "made-up-provider-token", PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: REFUSED_ITEM,
    });
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
  }, 90_000);
  afterEach(() => {
    onePassword.fail(null);
    onePassword.reads();
    gatewayKeys.length = answers.length = 0;
  });
  afterAll(async () => {
    try { await server?.close(); }
    finally {
      restoreSdk?.();
      await onePassword?.close();
      gateway?.closeAllConnections();
      gateway?.close();
      for (const [name, value] of saved) {
        if (value === undefined) delete process.env[name];
        else process.env[name] = value;
      }
      if (home) await rm(home, { recursive: true, force: true });
    }
  });

  async function send(headers: Record<string, string>, method: string, path: string, body?: unknown): Promise<Reply> {
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method, headers: { ...headers, ...(body === undefined ? {} : { "Content-Type": "application/json" }) },
      ...(body === undefined ? {} : { body: typeof body === "string" ? body : JSON.stringify(body) }),
    });
    const text = await response.text();
    answers.push(text);
    try { return { status: response.status, body: JSON.parse(text) }; } catch { return { status: response.status, body: text }; }
  }
  const ok = (reply: Reply) => {
    expect(reply.status, JSON.stringify(reply.body)).toBeLessThan(300);
    return reply.body;
  };
  function expectRefusal(reply: Reply, status: number, code?: string) {
    expect(reply.status, JSON.stringify(reply.body)).toBe(status);
    if (code) expect(reply.body.details?.code, JSON.stringify(reply.body)).toBe(code);
  }

  async function person(companyId: string, membershipRole: string) {
    const userId = randomUUID();
    await server.db.insert(authUsers).values({ id: userId, name: "Made up", email: `${userId}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole });
    const cookie = await server.humanSession(userId);
    return (method: string, path: string, body?: unknown) => send({ cookie, origin: server.apiUrl }, method, path, body);
  }

  /** A company with its owner, its 1Password vault, and an agent in a running run. */
  async function company() {
    const { companyId, foreignCompanyId, agentId, runId, blockerId, responsibleUserId } = await server.fixture({ connectionScenario: "fresh" });
    const userId = responsibleUserId!;
    await server.db.update(companyMemberships).set({ membershipRole: "owner" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    await server.db.insert(principalPermissionGrants).values(["agents:configure", "connections:configure", "tasks:assign"].map((permissionKey) => ({
      companyId, principalType: "user", principalId: userId, permissionKey, grantedByUserId: userId,
    })) as Array<typeof principalPermissionGrants.$inferInsert>);
    const cookie = await server.humanSession(userId);
    const board = (method: string, path: string, body?: unknown) => send({ cookie, origin: server.apiUrl }, method, path, body);
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId);
    const agent = (method: string, path: string, body?: unknown) =>
      send({ Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId }, method, path, body);
    const vaultId = objectId();
    process.env[VAULTS] = [process.env[VAULTS], `${companyId}:${vaultId}`].filter(Boolean).join(",");
    const vault = ok(await board("POST", `/companies/${companyId}/secret-provider-configs`, {
      provider: "onepassword", displayName: "Made-up vault", status: "ready", config: { vaultId },
    }));
    /** An item whose field `credential` holds this value. */
    const item = (value: string, tags?: string[]) => {
      const itemId = objectId();
      onePassword.set(itemId, { credential: value }, tags);
      return { itemId, externalRef: `op://${vaultId}/${itemId}/credential` };
    };
    const secret = async (value: string) => ok(await board("POST", `/companies/${companyId}/secrets`, {
      name: `Made up ${randomUUID().slice(0, 8)}`, provider: "local_encrypted", value,
    })) as { id: string; key: string };
    const bindToAgent = (secretId: string, version: number | "latest" = "latest") =>
      board("PATCH", `/agents/${agentId}`, { adapterConfig: { env: { MADE_UP_KEY: { type: "secret_ref", secretId, version } } } });
    const start = (secretId: string, externalRef: string, providerConfigId: string = vault.id) =>
      board("POST", `/companies/${companyId}/secrets/${secretId}/moves`, { providerConfigId, externalRef });
    const rollBack = (move: SecretMove, body: unknown = {}) => board("POST", `/companies/${companyId}/secret-moves/${move.id}/rollback`, body);
    const moves = async (secretId: string) => ok(await board("GET", `/companies/${companyId}/secrets/${secretId}/moves`)) as SecretMove[];
    /** All that a move may change. */
    const state = async (secretId: string) => ({
      secret: (await server.db.select().from(companySecrets).where(eq(companySecrets.id, secretId)))[0],
      versions: await server.db.select().from(companySecretVersions).where(eq(companySecretVersions.secretId, secretId))
        .orderBy(asc(companySecretVersions.version)),
      moves: await server.db.select().from(companySecretMoves).where(eq(companySecretMoves.secretId, secretId)),
      logged: await server.db.select({ action: activityLog.action }).from(activityLog)
        .where(and(eq(activityLog.entityId, secretId), sql`${activityLog.action} like 'secret.move%'`)),
    });
    const statuses = async (secretId: string) => (await state(secretId)).versions.map(({ version, status }) => [version, status]);
    /** The newest record of a read of this secret. */
    const lastRead = async (secretId: string) => {
      const [event] = await server.db.select().from(secretAccessEvents).where(eq(secretAccessEvents.secretId, secretId))
        .orderBy(desc(secretAccessEvents.createdAt)).limit(1);
      return event && { provider: event.provider, version: event.version, outcome: event.outcome, consumerType: event.consumerType,
        consumerId: event.consumerId, configPath: event.configPath };
    };
    return { companyId, foreignCompanyId, agentId, blockerId, userId, board, agent, vault, vaultId, item, secret, bindToAgent, start, rollBack, moves, state,
      statuses, lastRead };
  }
  type Company = Awaited<ReturnType<typeof company>>;

  const inUse = { before: { provider: "local_encrypted", version: 1 }, switched: { provider: "onepassword", version: 2 },
    rolledBack: { provider: "local_encrypted", version: 3 } };

  async function aiAccount(f: Company, value: string) {
    const input = (apiKey: string) => ({
      provider: "openai", method: "api_key", ownership: "shared", name: "Made-up gateway", apiKey, allAgents: true, agentIds: [],
      routing: { kind: "gateway", protocol: "chat", auth: "bearer", models: [{ id: MODEL }],
        baseUrl: `http://127.0.0.1:${(gateway.address() as AddressInfo).port}/v1` },
    });
    const { connectionId, grantId } = ok(await f.board("POST", `/companies/${f.companyId}/ai-connections`, input(value)));
    const [grant] = await server.db.select().from(connectionGrants).where(eq(connectionGrants.id, grantId));
    return { connectionId, grantId, secretId: grant!.credentialSecretRefs[0]!.secretId,
      reconnect: (apiKey: string) => f.board("POST", `/companies/${f.companyId}/ai-connections`, { ...input(apiKey), connectionId }) };
  }

  it("an AI account goes on with its key: every read gives the field's value after the switch, and the old one after the way back", async () => {
    const f = await company();
    const value = `made-up-ai-key-${randomUUID()}`;
    const account = await aiAccount(f, value);
    const { itemId, externalRef } = f.item(value);
    ok(await f.board("PUT", `/companies/${f.companyId}/prompt-injection-prevention`,
      { enabled: true, connectionId: account.connectionId, grantId: account.grantId, model: MODEL }));
    const place = { consumerType: "tool_connection", consumerId: account.connectionId, configPath: "ai.credential" };
    /** The two ways into the account's one read: the start of an agent's run, and the server's own call to the gateway. */
    const use = async (expected: string, version: { provider: string; version: number }) => {
      const runtime = await prepareManagedAiRuntime(server.db, {
        companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", config: { provider: "pi_rpc", model: `paperclip/${MODEL}` },
        responsibleUserId: f.userId, binding: { mode: "shared", provider: "openai", method: "api_key", connectionId: account.connectionId, grantId: account.grantId },
      });
      try {
        // An account's identity ends with the first signs of its key's digest.
        expect(runtime.identity.endsWith(`:${sha256(expected).slice(0, 16)}`)).toBe(true);
        expect(await f.lastRead(account.secretId)).toEqual({ ...version, outcome: "success", ...place });
        gatewayKeys.length = 0;
        ok(await f.board("POST", `/companies/${f.companyId}/prompt-injection-prevention/test`, {}));
        expect([...new Set(gatewayKeys)]).toEqual([`Bearer ${expected}`]);
        expect(await f.lastRead(account.secretId)).toEqual({ ...version, outcome: "success", ...place });
        return runtime.sessionIdentity;
      } finally { await runtime.cleanup(); }
    };
    const conversation = await use(value, inUse.before);
    expect(onePassword.reads()).toEqual([]);

    const before = await f.state(account.secretId);
    const move = ok(await f.start(account.secretId, externalRef)) as SecretMove;
    expect(onePassword.reads()).toEqual([itemId, itemId]);
    expect(move).toMatchObject({ secretId: account.secretId, status: "switched", externalRef, localVersion: 1, pointerVersion: 2, versionInUse: 2,
      startedByUserId: f.userId, allConsumersChecked: false });
    expect(move.consumers).toEqual([{ kind: "binding", ...place, readAt: null, confirmedAt: null, confirmedByUserId: null }]);
    let after = await f.state(account.secretId);
    // The id, the name and the key stay, and so does the old value, switched off.
    expect(after.secret).toEqual({ ...before.secret, provider: "onepassword", providerConfigId: f.vault.id, managedMode: "external_reference", externalRef,
      latestVersion: 2, updatedAt: expect.any(Date) });
    expect(after.versions[0]).toEqual({ ...before.versions[0], status: "disabled" });

    // A conversation saved with the account goes on: its identity is the same.
    expect(await use(value, inUse.switched)).toBe(conversation);
    expect([...new Set(onePassword.reads())]).toEqual([itemId]);
    expect(await f.moves(account.secretId)).toEqual([expect.objectContaining({ allConsumersChecked: true,
      consumers: [expect.objectContaining({ ...place, readAt: expect.any(String) })] })]);

    // From now on the key is changed in 1Password.
    const changed = `made-up-changed-${randomUUID()}`;
    onePassword.set(itemId, { credential: changed });
    await use(changed, inUse.switched);

    // The way back needs no 1Password.
    onePassword.fail("made-up outage");
    onePassword.reads();
    const rolledBack = ok(await f.rollBack(move, { reason: "Made-up reason" })) as SecretMove;
    expect(rolledBack).toMatchObject({ id: move.id, status: "rolled_back", rollbackVersion: 3, versionInUse: 3, rolledBackByUserId: f.userId,
      rollbackReason: "Made-up reason", allConsumersChecked: false });
    expect(await use(value, inUse.rolledBack)).toBe(conversation);
    expect(onePassword.reads()).toEqual([]);
    expect(await f.moves(account.secretId)).toEqual([expect.objectContaining({ allConsumersChecked: true })]);
    after = await f.state(account.secretId);
    expect(after.secret).toEqual({ ...before.secret, latestVersion: 3, updatedAt: expect.any(Date) });
    expect(after.versions[2]).toMatchObject({ status: "current", material: before.versions[0]!.material, valueSha256: before.versions[0]!.valueSha256 });
    expect(after.logged.map(({ action }) => action).sort()).toEqual(["secret.move_rolled_back", "secret.moved"]);

    // No answer shows a value or its digest.
    for (const text of answers) for (const hidden of [value, sha256(value), changed, sha256(changed)]) expect(text).not.toContain(hidden);
  }, 120_000);

  it("an AI account whose key changed in 1Password is reconnected with the key the field holds, and with no other", async () => {
    const f = await company();
    const account = await aiAccount(f, "made-up-first-key");
    const { itemId, externalRef } = f.item("made-up-first-key");
    ok(await f.start(account.secretId, externalRef));
    await server.db.update(connectionGrants).set({ status: "needs_reauthorization" }).where(eq(connectionGrants.id, account.grantId));
    const before = await f.state(account.secretId);
    expectRefusal(await account.reconnect("made-up-second-key"), 422, "ai_connection_key_in_onepassword");
    expect(await f.state(account.secretId)).toEqual(before);

    onePassword.set(itemId, { credential: "made-up-second-key" });
    ok(await account.reconnect("made-up-second-key"));
    const after = await f.state(account.secretId);
    expect(after.versions).toEqual(before.versions);
    expect(after.secret!.updatedAt.getTime()).toBeGreaterThan(before.secret!.updatedAt.getTime());
    const [grant] = await server.db.select().from(connectionGrants).where(eq(connectionGrants.id, account.grantId));
    expect(grant).toMatchObject({ status: "active", credentialSecretRefs: [expect.objectContaining({ secretId: account.secretId })] });
    const [connection] = await server.db.select().from(toolConnections).where(eq(toolConnections.id, account.connectionId));
    expect(await aiConnectionService(server.db).credential({ connection: connection!, grant: grant! })).toBe("made-up-second-key");
  }, 60_000);

  const hmac = (secret: string, text: string) => `sha256=${createHmac("sha256", secret).update(text).digest("hex")}`;
  /** How a sender signs, for each way a routine's trigger can check it. */
  const signed: Record<string, (secret: string, body: string) => Record<string, string>> = {
    bearer: (secret) => ({ authorization: `Bearer ${secret}` }),
    app_webhook: (secret, body) => ({ "x-hub-signature-256": hmac(secret, body) }),
    hmac_sha256: (secret, body) => {
      const at = String(Date.now());
      return { "x-paperclip-timestamp": at, "x-paperclip-signature": hmac(secret, `${at}.${body}`) };
    },
    github_hmac: (secret, body) => ({ "x-hub-signature-256": hmac(secret, body) }),
    fireflies_hmac: (secret, body) => ({ "x-hub-signature": hmac(secret, body) }),
  };

  async function trigger(f: Company, signingMode: string) {
    const routine = ok(await f.board("POST", `/companies/${f.companyId}/routines`, { title: `Made up ${signingMode}`, assigneeAgentId: f.agentId }));
    // `setupPending` takes calls as a test: each is checked as always, and starts no work.
    const created = ok(await f.board("POST", `/routines/${routine.id}/triggers`, { kind: "webhook", signingMode, setupPending: true }));
    const value = created.secretMaterial.webhookSecret as string;
    return {
      id: created.trigger.id as string, value, secretId: created.trigger.secretId as string,
      place: { consumerType: "routine", consumerId: routine.id, configPath: `webhookSecret:${created.trigger.secretId}` },
      call: (secret: string) => {
        const body = JSON.stringify({ event: "made.up", meeting_id: randomUUID(), timestamp: Date.now() });
        return send({ "Content-Type": "application/json", ...signed[signingMode]?.(secret, body) }, "POST",
          `/routine-triggers/public/${created.trigger.publicId}/fire`, body);
      },
    };
  }

  it.each(Object.keys(signed))("a routine's trigger goes on with its key, checked by %s", async (signingMode) => {
    const f = await company();
    const t = await trigger(f, signingMode);
    const { itemId, externalRef } = f.item(t.value);
    const use = async (version: { provider: string; version: number }) => {
      expect((await t.call(t.value)).status).toBe(202);
      expect(await f.lastRead(t.secretId)).toEqual({ ...version, outcome: "success", ...t.place });
      expect((await t.call(`${t.value.slice(0, -1)}-`)).status).toBe(401);
    };
    await use(inUse.before);
    const move = ok(await f.start(t.secretId, externalRef)) as SecretMove;
    expect(move.consumers).toEqual([expect.objectContaining({ kind: "binding", ...t.place, readAt: null })]);
    expect((await t.call("not-the-key")).status).toBe(401);
    await use(inUse.switched);
    expect((await f.moves(t.secretId))[0]).toMatchObject({ allConsumersChecked: true });

    // A new key is made in 1Password now, not here.
    expectRefusal(await f.board("POST", `/routine-triggers/${t.id}/rotate-secret`, {}), 422, "invalid_request");
    onePassword.set(itemId, { credential: "made-up-new-trigger-key" });
    expect((await t.call("made-up-new-trigger-key")).status).toBe(202);

    onePassword.fail("made-up outage");
    ok(await f.rollBack(move));
    await use(inUse.rolledBack);
    expect((await f.moves(t.secretId))[0]).toMatchObject({ status: "rolled_back", allConsumersChecked: true });
    expect((await t.call("made-up-new-trigger-key")).status).toBe(401);
    // After the way back a new key is made here again.
    const rotated = ok(await f.board("POST", `/routine-triggers/${t.id}/rotate-secret`, {}));
    expect((await t.call(rotated.secretMaterial.webhookSecret)).status).toBe(202);
  }, 60_000);

  it("a place that never reads its key is confirmed by a person, for the version in use then", async () => {
    const f = await company();
    // Nothing checks the calls of this trigger, so its key is never read and no record can show that it works.
    const t = await trigger(f, "none");
    const move = ok(await f.start(t.secretId, f.item(t.value).externalRef)) as SecretMove;
    expect((await t.call("")).status).toBe(202);
    expect((await f.moves(t.secretId))[0]).toMatchObject({ allConsumersChecked: false, consumers: [{ ...t.place, readAt: null }] });
    const confirm = (place: unknown) => f.board("POST", `/companies/${f.companyId}/secret-moves/${move.id}/confirmations`, place);
    expectRefusal(await confirm({ ...t.place, consumerId: randomUUID() }), 404);
    expect(ok(await confirm(t.place))).toMatchObject({ allConsumersChecked: true,
      consumers: [{ ...t.place, readAt: null, confirmedAt: expect.any(String), confirmedByUserId: f.userId }] });
    const [logged] = await server.db.select().from(activityLog).where(eq(activityLog.action, "secret.move_consumer_confirmed"))
      .orderBy(desc(activityLog.createdAt)).limit(1);
    expect(logged).toMatchObject({ actorType: "user", actorId: f.userId, entityId: t.secretId, details: { moveId: move.id, version: 2, ...t.place } });
    // After the way back it is looked at once more.
    expect(ok(await f.rollBack(move))).toMatchObject({ allConsumersChecked: false, consumers: [{ confirmedAt: null }] });
    expect(ok(await confirm(t.place))).toMatchObject({ allConsumersChecked: true });
  }, 60_000);

  it("only a signed-in person of the company can look at, start, confirm or take back a switch", async () => {
    const f = await company();
    const value = "made-up-guarded-key";
    const switched = await f.secret(value);
    const move = ok(await f.start(switched.id, f.item(value).externalRef)) as SecretMove;
    const other = await f.secret(value);
    const { externalRef } = f.item(value);
    const outsider = await person(f.foreignCompanyId, "owner");
    const viewer = await person(f.companyId, "viewer");
    const steps: Array<[string, string, unknown?]> = [
      ["GET", `/companies/${f.companyId}/secrets/${switched.id}/moves`],
      ["POST", `/companies/${f.companyId}/secrets/${other.id}/moves`, { providerConfigId: f.vault.id, externalRef }],
      ["POST", `/companies/${f.companyId}/secret-moves/${move.id}/confirmations`, { consumerType: "agent", consumerId: f.agentId, configPath: null }],
      ["POST", `/companies/${f.companyId}/secret-moves/${move.id}/rollback`, {}],
    ];
    const before = [await f.state(switched.id), await f.state(other.id)];
    onePassword.reads();
    for (const [method, path, body] of steps) {
      expect((await f.agent(method, path, body)).status, `agent ${method} ${path}`).toBe(403);
      expect((await outsider(method, path, body)).status, `outsider ${method} ${path}`).toBe(403);
      expect([401, 403], `nobody ${method} ${path}`).toContain((await send({}, method, path, body)).status);
      if (method !== "GET") expect((await viewer(method, path, body)).status, `viewer ${method} ${path}`).toBe(403);
    }
    // Through their own company, its people find neither the secret nor its move.
    const foreign = `/companies/${f.foreignCompanyId}`;
    expect((await outsider("GET", `${foreign}/secrets/${switched.id}/moves`)).body).toEqual([]);
    expectRefusal(await outsider("POST", `${foreign}/secrets/${other.id}/moves`, steps[1]![2]), 404);
    expectRefusal(await outsider("POST", `${foreign}/secret-moves/${move.id}/rollback`, {}), 404);
    expectRefusal(await outsider("POST", `${foreign}/secret-moves/${move.id}/confirmations`, steps[2]![2]), 404);
    expect([await f.state(switched.id), await f.state(other.id)]).toEqual(before);
    expect(onePassword.reads()).toEqual([]);
    const member = await person(f.companyId, "member");
    expect(ok(await member("POST", steps[1]![1], steps[1]![2]))).toMatchObject({ status: "switched" });
  }, 60_000);

  it("refuses what it can't switch, and then changes nothing", async () => {
    const f = await company();
    const value = "made-up-value-in-both";
    const field = f.item(value);
    const refuses = async (secretId: string, status: number, code: string, externalRef = field.externalRef, providerConfigId?: string) => {
      const before = await f.state(secretId);
      expectRefusal(await f.start(secretId, externalRef, providerConfigId), status, code);
      expect(await f.state(secretId), code).toEqual(before);
    };
    const plain = await f.secret(value);

    // The field: another value, blank, gone, tagged as a service's own key, never served, in another vault, named by a title, or unreadable.
    await refuses(plain.id, 422, "secret_move_value_differs", f.item(`${value} `).externalRef);
    await refuses(plain.id, 422, "invalid_request", f.item(" ").externalRef);
    await refuses(plain.id, 404, "not_found", `op://${f.vaultId}/${objectId()}/credential`);
    await refuses(plain.id, 403, "access_denied", f.item(value, ["service/paperclip", "use/service"]).externalRef);
    await refuses(plain.id, 403, "access_denied", `op://${f.vaultId}/${REFUSED_ITEM}/credential`);
    await refuses(plain.id, 403, "access_denied", `op://${objectId()}/${field.itemId}/credential`);
    await refuses(plain.id, 422, "invalid_request", "op://Made up/Made up/password");
    await refuses(plain.id, 422, "invalid_request", field.externalRef, randomUUID());
    onePassword.fail("made-up outage");
    await refuses(plain.id, 503, "provider_unavailable");
    onePassword.fail(null);

    // What uses the secret: an AI account's sign-in, which Paperclip renews, and another connection's key.
    const person = f.userId;
    const signIn = await aiConnectionService(server.db).save(f.companyId, person, { provider: "openai", method: "subscription", ownership: "shared",
      name: "Made-up sign-in", allAgents: true, agentIds: [] } as never, JSON.stringify({ tokens: { refresh_token: "made-up" } }));
    const [signInGrant] = await server.db.select().from(connectionGrants).where(eq(connectionGrants.id, signIn.grantId));
    await refuses(signInGrant!.credentialSecretRefs[0]!.secretId, 422, "secret_move_renewed_sign_in");
    const [application] = await server.db.insert(toolApplications).values({ companyId: f.companyId, name: "Made-up billing", type: "rest_api" }).returning();
    for (const refs of ["credentialSecretRefs", "credentialRefs"] as const) {
      const credential = await f.secret(value);
      const [connection] = await server.db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id, name: refs, uid: randomUUID(),
        transport: "rest_api", authKind: "api_key", [refs]: [{ secretId: credential.id, name: "apiKey", configPath: "credentials.apiKey" }] }).returning();
      await refuses(credential.id, 422, "secret_move_connection_credential");
      await server.db.update(toolConnections).set({ credentialSecretRefs: [], credentialRefs: [] }).where(eq(toolConnections.id, connection!.id));
      await server.db.insert(connectionGrants).values({ companyId: f.companyId, connectionId: connection!.id, kind: "organization", status: "active",
        credentialSecretRefs: [{ secretId: credential.id, configPath: "credentials.apiKey" }] });
      await refuses(credential.id, 422, "secret_move_connection_credential");
    }
    const profileKey = await f.secret(value);
    ok(await f.board("POST", `/companies/${f.companyId}/managed-agent-profiles`, { profileKey: "made-up", displayName: "Made up",
      anthropicAgentId: "agent_made_up", agentVersion: "1", environmentId: "env_made_up", apiKeySecretId: profileKey.id, enabled: false }));
    await refuses(profileKey.id, 422, "secret_move_held_elsewhere");
    const pinned = await f.secret(value);
    ok(await f.bindToAgent(pinned.id, 1));
    await refuses(pinned.id, 422, "secret_move_pinned_version");

    // The secret itself: one that only the server reads, one that is switched off, and one that is a link already.
    const own = await f.secret(value);
    await server.db.update(companySecrets).set({ systemPurpose: "connection_oauth" }).where(eq(companySecrets.id, own.id));
    await refuses(own.id, 422, "secret_move_system_owned");
    const off = await f.secret(value);
    ok(await f.board("PATCH", `/secrets/${off.id}`, { status: "disabled" }));
    await refuses(off.id, 422, "secret_move_inactive");
    ok(await f.start(plain.id, field.externalRef));
    await refuses(plain.id, 422, "secret_move_not_local");
    const second = await f.secret(value);
    await refuses(second.id, 409, "secret_move_field_taken");
    expectRefusal(await f.start(randomUUID(), field.externalRef), 404);
  }, 120_000);

  it("an AI account's key that only its connection may read is switched, and stays so", async () => {
    const f = await company();
    const account = await aiAccount(f, "made-up-marked-key");
    await server.db.update(companySecrets).set({ systemPurpose: "connection_oauth" }).where(eq(companySecrets.id, account.secretId));
    ok(await f.start(account.secretId, f.item("made-up-marked-key").externalRef));
    expect((await f.state(account.secretId)).secret).toMatchObject({ provider: "onepassword", systemPurpose: "connection_oauth" });
    const [row] = await server.db.select({ connection: toolConnections, grant: connectionGrants }).from(connectionGrants)
      .innerJoin(toolConnections, eq(toolConnections.id, connectionGrants.connectionId)).where(eq(connectionGrants.id, account.grantId));
    expect(await aiConnectionService(server.db).credential(row!)).toBe("made-up-marked-key");
    expectRefusal(await f.bindToAgent(account.secretId), 403);
  }, 60_000);

  it.each([
    { name: "changes", then: (itemId: string) => onePassword.set(itemId, { credential: "made-up-other-value" }), status: 409, code: "secret_move_value_differs" },
    { name: "can't be read", then: () => onePassword.fail("made-up outage"), status: 503, code: "provider_unavailable" },
  ])("uses the old value again when the field $name during the switch", async ({ then, status, code }) => {
    const f = await company();
    const secret = await f.secret("made-up-steady-value");
    ok(await f.bindToAgent(secret.id));
    const { itemId, externalRef } = f.item("");
    // Right after the first read, which compares the two values.
    onePassword.set(itemId, { get credential() { then(itemId); return "made-up-steady-value"; } });
    const reply = await f.start(secret.id, externalRef);
    expectRefusal(reply, status, code);
    expect(reply.body.error).toContain("The secret uses its old value again.");
    expect(await f.statuses(secret.id)).toEqual([[1, "disabled"], [2, "disabled"], [3, "current"]]);
    expect((await f.agent("POST", `/agents/me/secrets/${secret.key}/value`)).body).toMatchObject({ value: "made-up-steady-value", version: 3 });
    expect(await f.moves(secret.id)).toEqual([expect.objectContaining({ id: reply.body.details.moveId, status: "rolled_back" })]);
  }, 60_000);

  it("keeps every switched-off version off through later changes, and can be switched again", async () => {
    const f = await company();
    const secret = await f.secret("made-up-round-trip");
    ok(await f.bindToAgent(secret.id));
    const read = () => f.agent("POST", `/agents/me/secrets/${secret.key}/value`);
    ok(await read());
    const { itemId, externalRef } = f.item("made-up-round-trip");
    // A turn of the agent that waits with the version it started with ends after each change, as after a rotation.
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running", responsibleUserId: f.userId,
      runtimeMode: "native", nativeIssueId: f.blockerId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: f.blockerId } });
    const asked = async () => {
      const [run] = await server.db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await server.db.update(heartbeatRuns).set({ resultJson: null }).where(eq(heartbeatRuns.id, runId));
      return (run!.result as Record<string, unknown> | null)?.heldNativeConfigurationEnd === true;
    };
    await asked();
    const move = ok(await f.start(secret.id, externalRef)) as SecretMove;
    expect(await asked()).toBe(true);
    // The agent's own read has a record of its own kind, so it is a place of its own on the move.
    expect(move.consumers.map(({ kind, consumerType }) => [kind, consumerType]).sort()).toEqual([["binding", "agent"], ["recent_reader", "agent_api"]]);
    expect((await read()).body).toMatchObject({ value: "made-up-round-trip", version: 2 });
    expectRefusal(await f.board("POST", `/secrets/${secret.id}/rotate`, { value: "made-up" }), 422, "invalid_request");

    // The way back also works with the vault switched off, and once.
    ok(await f.board("PATCH", `/secret-provider-configs/${f.vault.id}`, { status: "disabled" }));
    ok(await f.rollBack(move));
    expect(await asked()).toBe(true);
    expectRefusal(await f.rollBack(move), 409, "secret_move_rolled_back");
    ok(await f.board("POST", `/secrets/${secret.id}/rotate`, { value: "made-up-later" }));
    expect(await f.statuses(secret.id)).toEqual([[1, "disabled"], [2, "disabled"], [3, "previous"], [4, "current"]]);
    for (const version of [1, 2]) {
      ok(await f.bindToAgent(secret.id, version));
      expectRefusal(await read(), 422, "version_inactive");
    }
    ok(await f.bindToAgent(secret.id));
    expect((await read()).body).toMatchObject({ value: "made-up-later", version: 4 });

    ok(await f.board("PATCH", `/secret-provider-configs/${f.vault.id}`, { status: "ready" }));
    onePassword.set(itemId, { credential: "made-up-later" });
    const again = ok(await f.start(secret.id, externalRef)) as SecretMove;
    expect(again).toMatchObject({ localVersion: 4, pointerVersion: 5 });
    expect((await f.moves(secret.id)).map(({ id, status }) => [id, status])).toEqual([[again.id, "switched"], [move.id, "rolled_back"]]);
    // A secret that is removed takes its moves along. Its 1Password item stays as it is.
    ok(await f.board("DELETE", `/secrets/${secret.id}`));
    expect(await f.moves(secret.id)).toEqual([]);
  }, 60_000);

  it("a run that had read its key just before the switch starts by itself with the version in use", async () => {
    const f = await company();
    const key = await f.secret("made-up-key-of-the-run");
    const slow = f.item("made-up-slow-key");
    const linked = ok(await f.board("POST", `/companies/${f.companyId}/secrets`, { name: "Made up", provider: "onepassword", providerConfigId: f.vault.id,
      managedMode: "external_reference", externalRef: slow.externalRef })) as { id: string };
    const got = join(home, `got-${randomUUID()}`);
    const [agent] = await server.db.insert(agents).values({ companyId: f.companyId, name: "Made up", role: "engineer", adapterType: "process", status: "idle",
      lifecycleState: "ready", runtimeConfig: { heartbeat: { enabled: false } }, adapterConfig: { command: process.execPath, args: ["-e",
        `require("node:fs").appendFileSync(${JSON.stringify(got)}, process.env.KEY + "\\n")`] } }).returning();
    ok(await f.board("PATCH", `/agents/${agent!.id}`, { adapterConfig: { env: {
      KEY: { type: "secret_ref", secretId: key.id, version: "latest" }, SLOW_KEY: { type: "secret_ref", secretId: linked.id, version: "latest" } } } }));
    onePassword.reads();
    // The run reads its first key, then waits for 1Password's answer to the second. In that time the first one is switched.
    const answer = onePassword.hold(slow.itemId);
    ok(await f.board("POST", `/agents/${agent!.id}/heartbeat/invoke`, {}));
    await vi.waitFor(() => expect(onePassword.reads()).toContain(slow.itemId), { timeout: 20_000, interval: 20 });
    ok(await f.start(key.id, f.item("made-up-key-of-the-run").externalRef));
    answer();
    await vi.waitFor(async () => expect(await readFile(got, "utf8")).toBe("made-up-key-of-the-run\n"), { timeout: 30_000, interval: 50 });
    expect(await f.lastRead(key.id)).toMatchObject(inUse.switched);
    const runs = await server.db.select({ status: heartbeatRuns.status, error: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent!.id));
    expect(runs.filter(({ status }) => status === "failed")).toEqual([]);
  }, 60_000);

  it("a switch between the two reads at a run's start is not taken for a switched-off secret", async () => {
    const f = await company();
    const key = await f.secret("made-up-key-in-between");
    ok(await f.bindToAgent(key.id));
    const { externalRef } = f.item("made-up-key-in-between");
    let env!: Promise<{ env: Record<string, string> }>;
    await server.db.transaction(async (tx) => {
      // Whoever reads the versions waits for this transaction; the secrets can be read.
      await tx.execute(sql`lock table company_secret_versions in access exclusive mode`);
      env = secretService(server.db).resolveEnvBindings(f.companyId, { MADE_UP_KEY: { type: "secret_ref", secretId: key.id, version: "latest" } },
        { consumerType: "agent", consumerId: f.agentId });
      env.catch(() => undefined);
      await vi.waitFor(async () => {
        const [row] = await tx.execute(sql`select count(*)::int as waiting from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`);
        expect(row!.waiting).toBeGreaterThan(0);
      }, { timeout: 10_000, interval: 20 });
      await secretMoveService(tx as never).start(f.companyId, key.id, { providerConfigId: f.vault.id, externalRef }, { userId: f.userId });
    });
    expect((await env).env).toEqual({ MADE_UP_KEY: "made-up-key-in-between" });
    expect(await f.lastRead(key.id)).toMatchObject(inUse.switched);
  }, 60_000);

  it("of two switches at the same moment one is made", async () => {
    const f = await company();
    const secret = await f.secret("made-up-twice");
    const replies = await Promise.all([f.start(secret.id, f.item("made-up-twice").externalRef), f.start(secret.id, f.item("made-up-twice").externalRef)]);
    expect(replies.map(({ status }) => status).sort()).toEqual([201, 422]);
    expect(await f.statuses(secret.id)).toEqual([[1, "disabled"], [2, "current"]]);
    const secrets = [await f.secret("made-up-shared"), await f.secret("made-up-shared")];
    const { externalRef } = f.item("made-up-shared");
    const shared = await Promise.all(secrets.map(({ id }) => f.start(id, externalRef)));
    expect(shared.map(({ status }) => status).sort()).toEqual([201, 409]);
  }, 60_000);
});
