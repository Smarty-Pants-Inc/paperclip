// Fork: somebody removes an app while somebody else saves that app's key for a new app, a new SSH environment or a
// managed agent profile. Either he's told that it's saved and the key stays, or he's refused and nothing is stored.
// Real database and the real routes. Triggers of this test hold a request at one step; they change nothing.
// Made-up values only.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, companyMemberships, companySecretBindings, companySecrets, createDb, environments,
  managedAgentProfiles, toolApplications, toolConnections,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { environmentRoutes } from "../routes/environments.js";
import { managedAgentProfileRoutes } from "../routes/managed-agent-profiles.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { secretService } from "../services/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;
type Tx = Parameters<Parameters<Db["transaction"]>[0]>[0];

const BOARD_USER = "board-user";
const HEADER_PATH = "credentials.authorization";
const APP_URL = "http://127.0.0.1:9/mcp";

// While the test holds one of these, a request waits at that step.
const MARKING = 7_310_001; // Remove has locked the key and is about to mark it as deleted.
const SAVING = 7_310_002; // The save has made its checks and is about to write what names the key.

const WAYS = ["a new app", "a new SSH environment", "a managed agent profile"] as const;
type Way = (typeof WAYS)[number];

describeEmbeddedPostgres("saving a key while its app is removed", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-saved-key-removed-app-");
    db = createDb(tempDb.connectionString);
    await db.execute(sql.raw(`
      CREATE FUNCTION test_wait_at_step() RETURNS trigger LANGUAGE plpgsql AS $$
      BEGIN PERFORM pg_advisory_xact_lock_shared(TG_ARGV[0]::bigint); RETURN NEW; END; $$;
      CREATE TRIGGER test_marking BEFORE UPDATE ON company_secrets FOR EACH ROW
        WHEN (NEW.status = 'deleted' AND OLD.status <> 'deleted') EXECUTE FUNCTION test_wait_at_step(${MARKING});
      CREATE TRIGGER test_saving BEFORE INSERT ON company_secret_bindings FOR EACH ROW
        WHEN (NEW.target_type = 'environment') EXECUTE FUNCTION test_wait_at_step(${SAVING});
      CREATE TRIGGER test_saving BEFORE INSERT ON managed_agent_profiles FOR EACH ROW EXECUTE FUNCTION test_wait_at_step(${SAVING});
      CREATE TRIGGER test_saving BEFORE INSERT ON tool_connections FOR EACH ROW EXECUTE FUNCTION test_wait_at_step(${SAVING});
    `));
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  function app(router: express.Router) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = {
        type: "board", userId: BOARD_USER, userName: "Board User", userEmail: null, isInstanceAdmin: true, source: "local_implicit",
      };
      next();
    });
    server.use("/api", router);
    server.use(errorHandler);
    return server;
  }

  type Answer = { status: number; body: { error?: string } };
  const send = (pending: PromiseLike<Answer>) => Promise.resolve(pending).then(({ status, body }) => ({ status, body }));

  const createApp = (companyId: string, name: string, secretId: string, through: Db = db) =>
    send(request(app(toolAccessRoutes(through))).post(`/api/companies/${companyId}/tools/connections`).send({
      name, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true, config: { url: APP_URL },
      credentialRefs: [{ name: HEADER_PATH, secretId, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer " }],
      credentialSecretRefs: [{ secretId, versionSelector: "latest", configPath: HEADER_PATH, required: true, label: "Made-up key" }],
    }));
  const remove = (connectionId: string) => send(request(app(toolAccessRoutes(db))).delete(`/api/tool-connections/${connectionId}`));

  // A company whose one app holds a key that Remove deletes with it.
  async function seed() {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId, name: `Saved key ${companyId}`, issuePrefix: `S${companyId.replace(/-/g, "").slice(0, 7).toUpperCase()}`,
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
    });
    const value = `made-up-${randomUUID()}`;
    const secret = await secretService(db).create(companyId, { name: `Key ${randomUUID()}`, provider: "local_encrypted", value });
    const made = await createApp(companyId, `First app ${randomUUID()}`, secret.id);
    expect(made.status, made.body.error).toBe(201);
    // The name that connection setup gives the keys it saves.
    await secretService(db).update(secret.id, { key: `tool_app.${randomUUID()}.authorization` });
    return { companyId, secretId: secret.id, value, appId: (made.body as { id: string }).id };
  }

  function save(way: Way, companyId: string, name: string, secretId: string) {
    if (way === "a new app") return createApp(companyId, name, secretId);
    if (way === "a new SSH environment") {
      return send(request(app(environmentRoutes(db))).post(`/api/companies/${companyId}/environments`).send({
        name, driver: "ssh", config: {
          host: "127.0.0.1", port: 9, username: "made-up", remoteWorkspacePath: "/made-up", strictHostKeyChecking: false,
          privateKeySecretRef: { type: "secret_ref", secretId, version: "latest" },
        },
      }));
    }
    return send(request(app(managedAgentProfileRoutes(db))).post(`/api/companies/${companyId}/managed-agent-profiles`).send({
      profileKey: name, displayName: name, anthropicAgentId: "agent_made_up", agentVersion: "1", environmentId: "env_made_up",
      defaultModel: "claude-sonnet-5", defaultMaxListCostUsd: 1, apiKeySecretId: secretId, enabled: false,
      retentionAcknowledged: false, qualification: {},
    }));
  }

  // Everything that carries the name of the save, or belongs to it.
  async function stored(companyId: string, name: string) {
    const [apps, connections, places, profiles, bindings] = await Promise.all([
      db.select({ id: toolApplications.id }).from(toolApplications).where(eq(toolApplications.name, name)),
      db.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.name, name)),
      db.select({ id: environments.id }).from(environments).where(eq(environments.name, name)),
      db.select({ id: managedAgentProfiles.id }).from(managedAgentProfiles).where(eq(managedAgentProfiles.profileKey, name)),
      db.select({ targetType: companySecretBindings.targetType }).from(companySecretBindings).where(eq(companySecretBindings.companyId, companyId)),
    ]);
    return apps.length + connections.length + places.length + profiles.length + bindings.filter((row) => row.targetType === "environment").length;
  }

  async function keyState(companyId: string, secretId: string, value: string) {
    const [row] = await db.select({ status: companySecrets.status }).from(companySecrets).where(eq(companySecrets.id, secretId));
    if (row?.status !== "active") return row?.status ?? "gone";
    return await secretService(db).resolveSecretValue(companyId, secretId, "latest") === value ? "kept" : "another value";
  }

  // `lock` is taken first; `during` runs while it's held.
  const holding = (lock: number | string, during: (tx: Tx) => Promise<void>) => db.transaction(async (tx) => {
    await tx.execute(typeof lock === "number"
      ? sql`select pg_advisory_xact_lock(${lock}::bigint)`
      : sql`select pg_advisory_xact_lock(hashtextextended(${lock}, 0))`);
    await during(tx);
  });

  async function untilWaiting(count: number) {
    const deadline = Date.now() + 15_000;
    for (;;) {
      const rows = await db.execute(sql`select count(*)::int as waiting from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock'`) as unknown as Array<{ waiting: number }>;
      if (rows[0]!.waiting >= count) return;
      if (Date.now() > deadline) throw new Error(`Expected ${count} requests waiting for a lock`);
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  }

  it.each(WAYS)("%s: refused and not stored, when Remove was first", async (way) => {
    const { companyId, secretId, value, appId } = await seed();
    const name = `save-${randomUUID()}`;
    let removing!: Promise<Answer>, saving!: Promise<Answer>;
    await holding(MARKING, async () => {
      removing = remove(appId);
      await untilWaiting(1);
      saving = save(way, companyId, name, secretId);
      await untilWaiting(2);
    });
    const answer = await saving;
    expect(answer.status, answer.body.error).toBe(422);
    expect(answer.body.error).toMatch({
      "a new app": /key was deleted while you were adding the app/,
      "a new SSH environment": /privateKeySecretRef was not found/,
      "a managed agent profile": /API-key secret reference is invalid/,
    }[way]);
    expect(await stored(companyId, name)).toBe(0);
    expect((await removing).status).toBe(200);
    expect(await keyState(companyId, secretId, value)).toBe("gone");
  }, 60_000);

  it("a new app: refused and not stored, when Remove began after the save's first checks", async () => {
    const { companyId, secretId, value, appId } = await seed();
    const name = `save-${randomUUID()}`;
    let removing: Promise<Answer> | undefined, saving!: Promise<Answer>;
    await holding(MARKING, async () => {
      // The same database; the save's transaction begins once Remove holds the key.
      const through = new Proxy(db, {
        get(target, property) {
          if (property !== "transaction") return Reflect.get(target, property, target);
          return async (...args: Parameters<Db["transaction"]>) => {
            if (!removing) {
              removing = remove(appId);
              await untilWaiting(1);
            }
            return target.transaction(...args);
          };
        },
      });
      saving = createApp(companyId, name, secretId, through);
      await untilWaiting(2);
    });
    const answer = await saving;
    expect(answer.status, answer.body.error).toBe(422);
    expect(answer.body.error).toMatch(/key was deleted while you were adding the app/);
    expect(await stored(companyId, name)).toBe(0);
    expect((await removing!).status).toBe(200);
    expect(await keyState(companyId, secretId, value)).toBe("gone");
  }, 60_000);

  it.each(WAYS)("%s: saved and the key stays, when the save was first", async (way) => {
    const { companyId, secretId, value, appId } = await seed();
    const name = `save-${randomUUID()}`;
    let saving!: Promise<Answer>;
    await holding(SAVING, async () => {
      saving = save(way, companyId, name, secretId);
      await untilWaiting(1);
      const first = await remove(appId);
      expect(first.status, first.body.error).toBe(409);
    });
    const answer = await saving;
    expect(answer.status, answer.body.error).toBe(201);
    expect((await remove(appId)).status).toBe(200);
    expect(await keyState(companyId, secretId, value)).toBe("kept");
    expect(await stored(companyId, name)).toBeGreaterThan(0);
  }, 60_000);

  it.each(WAYS)("%s: a run, Remove and the save at once all come to an end", async (way) => {
    const { companyId, secretId, value, appId } = await seed();
    const [agent] = await db.insert(agents).values({
      companyId, name: "Agent", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    const name = `save-${randomUUID()}`;
    let removing!: Promise<Answer>, saving!: Promise<Answer>;
    // A run's transaction holds its agent first and reads the key's row after.
    await holding(`paperclip_agent_runtime:${agent!.id}`, async (tx) => {
      saving = save(way, companyId, name, secretId);
      // A profile takes no lock on an agent, so only the other two wait here.
      if (way === "a managed agent profile") await saving;
      else await untilWaiting(1);
      removing = remove(appId);
      await untilWaiting(way === "a managed agent profile" ? 1 : 2);
      await tx.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.id, secretId)).for("key share");
    });
    const answer = await saving;
    expect(answer.status, answer.body.error).toBe(201);
    let removed = await removing;
    if (removed.status === 409) removed = await remove(appId);
    expect(removed.status, removed.body.error).toBe(200);
    expect(await keyState(companyId, secretId, value)).toBe("kept");
  }, 60_000);
});
