// Fork guard (Smarty-Pants-Inc/paperclip): 5cb83d85 identifies disabled company
// secrets before dispatch. collectMissingRuntimeBindings now reads company
// secrets once (upstream's query budget); it must still report a bound but
// disabled company secret as secret_inactive, name an unbound one, and look up
// user secrets only for the responsible user.
import { randomUUID } from "node:crypto";
import { mkdirSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import { agents, companies, companySecrets, createDb } from "@paperclipai/db";
import type { AgentEnvConfig } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { secretService } from "../services/secrets.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("collectMissingRuntimeBindings fork guards", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let masterKeyDir = "";
  const prevMasterKeyFile = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
  const prevMasterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;

  beforeAll(async () => {
    masterKeyDir = path.join(os.tmpdir(), `paperclip-secrets-missing-${randomUUID()}`);
    mkdirSync(masterKeyDir, { recursive: true });
    process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = path.join(masterKeyDir, "master.key");
    delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-secrets-missing-");
    db = createDb(tempDb.connectionString);
  }, 60_000);

  afterAll(async () => {
    if (tempDb) await tempDb.cleanup();
    if (masterKeyDir) rmSync(masterKeyDir, { recursive: true, force: true });
    if (prevMasterKeyFile === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE = prevMasterKeyFile;
    if (prevMasterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = prevMasterKey;
  });

  it("reports a bound disabled secret as inactive, names an unbound one, and scopes user secrets", async () => {
    const svc = secretService(db);
    const [company] = await db.insert(companies).values({
      name: `Secrets Missing ${randomUUID().slice(0, 8)}`,
      issuePrefix: `SM${randomUUID().replace(/-/g, "").slice(0, 4).toUpperCase()}`,
    }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company.id, name: "Agent", role: "engineer", adapterType: "claude_local",
      adapterConfig: {}, runtimeConfig: {},
    }).returning();
    const owner = `user-${randomUUID()}`;
    const other = `user-${randomUUID()}`;
    const make = (name: string) => svc.create(company.id, {
      name, key: name.toLowerCase().replace(/ /g, "_"), provider: "local_encrypted", value: `${name}-value`,
    }, { userId: owner });
    const active = await make("Active Secret");
    const disabled = await make("Disabled Secret");
    const unbound = await make("Unbound Secret");
    const def = await svc.createUserSecretDefinition(company.id, {
      name: "Personal Token", key: "PERSONAL_TOKEN", provider: "local_encrypted",
    }, { userId: owner });
    // Only the other user holds a value; the responsible user has none.
    await svc.createCurrentUserSecretValue(company.id, other, { definitionId: def.id, value: "theirs" }, { userId: other });
    const bound: AgentEnvConfig = {
      ACTIVE: { type: "secret_ref", secretId: active.id, version: "latest" },
      DISABLED: { type: "secret_ref", secretId: disabled.id, version: "latest" },
      PERSONAL: { type: "user_secret_ref", key: "PERSONAL_TOKEN", version: "latest", required: true },
    };
    await svc.syncEnvBindingsForTarget(company.id, { targetType: "agent", targetId: agent.id }, bound);
    await db.update(companySecrets).set({ status: "disabled" }).where(eq(companySecrets.id, disabled.id));

    const missing = await svc.collectMissingRuntimeBindings(company.id, {
      ...bound,
      UNBOUND: { type: "secret_ref", secretId: unbound.id, version: "latest" },
    }, { consumerType: "agent", consumerId: agent.id, responsibleUserId: owner });

    const byKey = new Map(missing.map((entry) => [entry.envKey, entry]));
    expect(byKey.has("ACTIVE")).toBe(false);
    expect(byKey.get("DISABLED")).toMatchObject({ errorCode: "secret_inactive", secretId: disabled.id, secretName: "Disabled Secret" });
    expect(byKey.get("UNBOUND")).toMatchObject({ secretId: unbound.id, secretName: "Unbound Secret" });
    expect(byKey.get("UNBOUND")?.errorCode).toBeUndefined();
    // Another user's value never satisfies the responsible user's reference.
    expect(byKey.has("PERSONAL")).toBe(true);
  });
});
