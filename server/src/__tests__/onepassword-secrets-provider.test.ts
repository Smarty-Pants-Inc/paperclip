import { createHash, randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import {
  companies,
  companySecrets,
  companySecretVersions,
  createDb,
  secretAccessEvents,
  toolApplications,
  toolConnections,
  type Db,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A fake 1Password account behind the provider's worker. The real worker operations run against it, so only the
// thread and the SDK's network calls are replaced. All material here is synthetic.
const fake = vi.hoisted(() => ({
  items: new Map<string, {
    id: string; vaultId: string; title: string; category: string; tags: string[]; state?: string;
    fields: Array<{ id: string; title: string; sectionId?: string; fieldType: string; value: string }>;
  }>(),
  calls: [] as string[],
  resolvedItemOverride: null as string | null,
  resolveErrorType: null as string | null,
  /** When set, `items.get` answers with this item, whatever was asked: a 1Password answer for another item. */
  getItemOverride: null as string | null,
}));

vi.mock("../secrets/onepassword/client.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../secrets/onepassword/client.js")>();
  const { runOnePasswordOperation, onePasswordSafeCode } = await import("../secrets/onepassword/operations.js");
  const notFound = () => new Error("item not found");
  const client = {
    items: {
      get: async (vaultId: string, itemId: string) => {
        const item = fake.items.get(fake.getItemOverride ?? itemId);
        if (!item || item.vaultId !== vaultId) throw notFound();
        return structuredClone(item);
      },
      list: async (vaultId: string) => [...fake.items.values()].filter((item) => item.vaultId === vaultId)
        .map(({ fields: _fields, ...overview }) => ({ ...overview, websites: [], state: overview.state ?? "active" })),
    },
    secrets: {
      resolveAll: async (references: string[]) => ({
        individualResponses: Object.fromEntries(references.map((reference) => {
          if (fake.resolveErrorType) return [reference, { error: { type: fake.resolveErrorType } }];
          const [vaultId, itemId, ...rest] = reference.slice("op://".length).split("/");
          const fieldId = rest.at(-1);
          const sectionId = rest.length === 2 ? rest[0] : undefined;
          const item = fake.items.get(itemId!);
          const field = item?.vaultId === vaultId
            ? item.fields.find((entry) => entry.id === fieldId && (entry.sectionId ?? undefined) === sectionId) : undefined;
          return [reference, field
            ? { content: { secret: field.value, itemId: fake.resolvedItemOverride ?? item!.id, vaultId: item!.vaultId } }
            : { error: { type: "fieldNotFound" } }];
        })),
      }),
    },
    vaults: { getOverview: async (vaultId: string) => ({ id: vaultId }) },
  };
  return {
    ...actual,
    callOnePasswordProviderWorker: async (input: { operation: string }) => {
      fake.calls.push(input.operation);
      try {
        return JSON.parse(JSON.stringify(await runOnePasswordOperation(client as never, input as never)));
      } catch (error) {
        throw actual.onePasswordProviderError(onePasswordSafeCode(error), input.operation);
      }
    },
  };
});

const { secretService } = await import("../services/secrets.js");

const VAULT = "v".repeat(26);
const OTHER_VAULT = "w".repeat(26);
const ITEM = "i".repeat(26);
const ITEM_TWO = "j".repeat(26);
const TAGGED_ITEM = "t".repeat(26);
const ARCHIVED_ITEM = "a".repeat(26);
const REFUSED_ITEM = "r".repeat(26);
const PROVIDER_TOKEN = "ops_synthetic-provider-token";
const FIELD_VALUE = "synthetic-field-value";
const ref = (itemId: string, fieldId = "credential", vaultId = VAULT) => `op://${vaultId}/${itemId}/${fieldId}`;

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("onepassword secrets provider in the secret service", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let companyId: string;
  let providerConfigId: string;
  const actor = { userId: "board-user" };

  function stubSettings(overrides: Record<string, string | undefined> = {}) {
    const settings: Record<string, string | undefined> = {
      PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: PROVIDER_TOKEN,
      PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: `${companyId}:${VAULT}`,
      PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: REFUSED_ITEM,
      ...overrides,
    };
    for (const [name, value] of Object.entries(settings)) vi.stubEnv(name, value as string);
  }

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    database = await startEmbeddedPostgresTestDatabase("paperclip-onepassword-provider-");
    db = createDb(database.connectionString);
  }, 90_000);

  afterAll(async () => { await database?.cleanup(); vi.unstubAllEnvs(); });

  beforeEach(async () => {
    // Each test has its own company, mapped to the synthetic vault, and its own provider vault.
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "1Password provider fixture", issuePrefix: `P${randomUUID().slice(0, 7).toUpperCase()}` });
    stubSettings();
    providerConfigId = (await secretService(db).createProviderConfig(companyId, {
      provider: "onepassword", displayName: "Synthetic vault", config: { vaultId: VAULT },
    }, actor)).id;
    fake.calls.length = 0;
    fake.resolvedItemOverride = null;
    fake.resolveErrorType = null;
    fake.getItemOverride = null;
    fake.items.clear();
    const field = (value: string) => [
      { id: "label-lookalike", title: "credential", fieldType: "Concealed", value: "not-this-one" },
      { id: "credential", title: "API key", fieldType: "Concealed", value },
      { id: "nested", title: "Nested", sectionId: "sec1", fieldType: "Concealed", value: `${value}-nested` },
    ];
    fake.items.set(ITEM, { id: ITEM, vaultId: VAULT, title: "Synthetic API item", category: "ApiCredentials", tags: [], fields: field(FIELD_VALUE) });
    fake.items.set(ITEM_TWO, { id: ITEM_TWO, vaultId: VAULT, title: "Second synthetic item", category: "Password", tags: [], fields: [
      { id: "password", title: "password", fieldType: "Concealed", value: "second-synthetic-value" },
    ] });
    fake.items.set(TAGGED_ITEM, { id: TAGGED_ITEM, vaultId: VAULT, title: "Tagged", category: "ApiCredentials", tags: ["service/paperclip", "use/service"], fields: field("tagged") });
    fake.items.set(ARCHIVED_ITEM, { id: ARCHIVED_ITEM, vaultId: VAULT, title: "Archived", category: "ApiCredentials", tags: [], state: "archived", fields: field("archived") });
    fake.items.set(REFUSED_ITEM, { id: REFUSED_ITEM, vaultId: VAULT, title: "Server key", category: "Password", tags: [], fields: [
      { id: "password", title: "password", fieldType: "Concealed", value: "refused-synthetic-value" },
    ] });
  });

  const link = (externalRef: string, extra: Record<string, unknown> = {}) => secretService(db).create(companyId, {
    name: "Caller's own name", provider: "onepassword", providerConfigId, managedMode: "external_reference", externalRef, ...extra,
  }, actor);

  async function accessEvents(secretId: string) {
    return db.select().from(secretAccessEvents).where(eq(secretAccessEvents.secretId, secretId));
  }

  it("creates a provider vault only for the company's mapped vault", async () => {
    await expect(secretService(db).createProviderConfig(companyId, {
      provider: "onepassword", displayName: "Unmapped", config: { vaultId: OTHER_VAULT },
    }, actor)).rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).createProviderConfig(companyId, {
      provider: "onepassword", displayName: "By title", config: { vaultId: "Engineering" },
    }, actor)).rejects.toMatchObject({ status: 422 });
    const created = await secretService(db).getProviderConfigById(providerConfigId);
    expect(created).toMatchObject({ provider: "onepassword", status: "ready", config: { vaultId: VAULT } });
  });

  it("links a field once, by ids, with one verifying read, and builds the name and key from the ids", async () => {
    const secret = await link(ref(ITEM));
    expect(secret).toMatchObject({
      provider: "onepassword", managedMode: "external_reference", status: "active", scope: "company",
      externalRef: ref(ITEM), name: ref(ITEM), providerConfigId, latestVersion: 1,
    });
    expect(secret.key).toMatch(new RegExp(`^op\\.${ITEM}\\.credential\\.[0-9a-f]{12}$`));
    expect(JSON.stringify(secret)).not.toContain("Synthetic API item");
    expect(fake.calls).toEqual(["provider_verify"]);
    const [version] = await db.select().from(companySecretVersions).where(eq(companySecretVersions.secretId, secret.id));
    const valueHash = createHash("sha256").update(FIELD_VALUE).digest("hex");
    expect(version).toMatchObject({ status: "current", providerVersionRef: null });
    expect(version!.valueSha256).toBe(version!.fingerprintSha256);
    expect(version!.valueSha256).not.toBe(valueHash);
    expect(JSON.stringify(version)).not.toContain(FIELD_VALUE);

    // The same field again is the same row, with no new read.
    expect((await link(ref(ITEM))).id).toBe(secret.id);
    expect(fake.calls).toEqual(["provider_verify"]);
  });

  it("two links of one field at once end on one row", async () => {
    const nested = `op://${VAULT}/${ITEM}/sec1/nested`;
    const [first, second] = await Promise.all([link(nested), link(nested)]);
    expect(first.id).toBe(second.id);
    const rows = await db.select().from(companySecrets).where(and(
      eq(companySecrets.companyId, companyId), eq(companySecrets.externalRef, `op://${VAULT}/${ITEM}/sec1/nested`),
    ));
    expect(rows).toHaveLength(1);
  });

  it("refuses before any call: values, pinned versions, names, other vaults and refused items", async () => {
    const attempts: Array<[string, () => Promise<unknown>, number]> = [
      ["a value", () => secretService(db).create(companyId, { name: "x", provider: "onepassword", providerConfigId, value: "a-value" }, actor), 422],
      ["a pinned version", () => link(ref(ITEM), { providerVersionRef: "3" }), 422],
      ["a reference by name", () => link("op://Engineering/Synthetic API item/credential"), 422],
      ["a query part", () => link(`${ref(ITEM)}?attribute=otp`), 422],
      ["another vault", () => link(ref(ITEM, "credential", OTHER_VAULT)), 403],
      ["a refused item", () => link(ref(REFUSED_ITEM, "password")), 403],
      ["no provider vault", () => secretService(db).create(companyId, { name: "x", provider: "onepassword", managedMode: "external_reference", externalRef: ref(ITEM_TWO, "password") }, actor), 503],
    ];
    for (const [label, attempt, status] of attempts) {
      await expect(attempt(), label).rejects.toMatchObject({ status });
    }
    expect(fake.calls).toEqual([]);
  });

  it("verification refuses an archived item, a service-tagged item and a missing field", async () => {
    await expect(link(ref(ARCHIVED_ITEM))).rejects.toMatchObject({ status: 404, details: { code: "not_found" } });
    await expect(link(ref(TAGGED_ITEM))).rejects.toMatchObject({ status: 403, details: { code: "access_denied" } });
    await expect(link(ref(ITEM, "missing"))).rejects.toMatchObject({ status: 404, details: { code: "not_found" } });
    expect(fake.calls).toEqual(["provider_verify", "provider_verify", "provider_verify"]);
    const rows = await db.select().from(companySecrets).where(eq(companySecrets.provider, "onepassword"));
    expect(rows.map((row) => row.externalRef)).not.toContain(ref(ARCHIVED_ITEM));
  });

  it("resolves through resolveAll, checks the item that came back, and records the safe codes", async () => {
    const secret = await link(ref(ITEM_TWO, "password"));
    const context = { consumerType: "system" as const, consumerId: "onepassword-test", actorType: "system" as const };
    expect(await secretService(db).resolveSecretValue(companyId, secret.id, "latest", { accessContext: context })).toBe("second-synthetic-value");
    expect(fake.calls.at(-1)).toBe("provider_resolve");

    await expect(secretService(db).resolveSecretValue(companyId, secret.id, 1, { accessContext: context })).rejects.toMatchObject({ code: "invalid_request" });
    fake.resolvedItemOverride = ITEM;
    await expect(secretService(db).resolveSecretValue(companyId, secret.id, "latest", { accessContext: context })).rejects.toMatchObject({ code: "not_found" });
    fake.resolvedItemOverride = REFUSED_ITEM;
    await expect(secretService(db).resolveSecretValue(companyId, secret.id, "latest", { accessContext: context })).rejects.toMatchObject({ code: "not_found" });
    fake.resolvedItemOverride = null;
    fake.resolveErrorType = "tooManyMatchingFields";
    await expect(secretService(db).resolveSecretValue(companyId, secret.id, "latest", { accessContext: context })).rejects.toMatchObject({ code: "invalid_request" });
    fake.resolveErrorType = null;

    const events = await accessEvents(secret.id);
    expect(events.map((event) => [event.provider, event.outcome, event.errorCode])).toEqual([
      ["onepassword", "success", null],
      ["onepassword", "failure", "invalid_request"],
      ["onepassword", "failure", "not_found"],
      ["onepassword", "failure", "not_found"],
      ["onepassword", "failure", "invalid_request"],
    ]);
    expect(events.some((event) => event.errorCode === "provider_error")).toBe(false);
  });

  it("serves nothing when the refused list is absent, or the provider vault is not exactly ready", async () => {
    const secret = await link(ref(ITEM));
    const context = { consumerType: "system" as const, consumerId: "onepassword-test", actorType: "system" as const };
    vi.stubEnv("PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS", undefined as unknown as string);
    delete process.env.PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS;
    await expect(secretService(db).resolveSecretValue(companyId, secret.id, "latest", { accessContext: context })).rejects.toMatchObject({ code: "provider_unavailable" });
    stubSettings();
    await secretService(db).updateProviderConfig(providerConfigId, { status: "warning" });
    try {
      await expect(secretService(db).resolveSecretValue(companyId, secret.id, "latest", { accessContext: context })).rejects.toMatchObject({ code: "provider_unavailable" });
      await expect(link(ref(ITEM_TWO, "password"))).rejects.toMatchObject({ status: 503 });
    } finally {
      await secretService(db).updateProviderConfig(providerConfigId, { status: "ready" });
    }
    expect(fake.calls.filter((call) => call === "provider_resolve")).toEqual([]);
  });

  it("binds only `latest`, and only while the pointer can be served", async () => {
    const secret = await link(ref(ITEM));
    const target = { targetType: "agent" as const, targetId: randomUUID() };
    await expect(secretService(db).syncSecretRefsForTarget(companyId, target, [{ secretId: secret.id, configPath: "env.API_KEY", versionSelector: 1 }]))
      .rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).normalizeEnvBindingsForPersistence(companyId, { API_KEY: { type: "secret_ref", secretId: secret.id, version: 1 } }))
      .rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).syncSecretRefsForTarget(companyId, target, [{ secretId: secret.id, configPath: "env.API_KEY", versionSelector: "latest" }]))
      .resolves.toHaveLength(1);
    vi.stubEnv("PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS", ITEM);
    await expect(secretService(db).syncSecretRefsForTarget(companyId, target, [{ secretId: secret.id, configPath: "env.API_KEY" }]))
      .rejects.toMatchObject({ status: 403 });
    expect(fake.calls).toEqual(["provider_verify"]);
  });

  it("stage 1 writes nothing to 1Password and refuses relinks and renames", async () => {
    const secret = await link(ref(ITEM));
    await expect(secretService(db).rotate(secret.id, { value: "new-synthetic-value" }, actor)).rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).rotate(secret.id, { externalRef: ref(ITEM_TWO, "password") }, actor)).rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).update(secret.id, { externalRef: ref(ITEM_TWO, "password") })).rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).update(secret.id, { name: "Synthetic API item" })).rejects.toMatchObject({ status: 422 });
    await expect(secretService(db).createUserSecretDefinition(companyId, {
      key: "PERSONAL_KEY", name: "Personal", provider: "onepassword", providerConfigId, managedMode: "external_reference",
    }, actor)).rejects.toMatchObject({ status: 422 });
    expect(fake.calls).toEqual(["provider_verify"]);
  });

  it("lists for import with names from ids, links each committed row once, and leaves out refused items", async () => {
    const preview = await secretService(db).previewRemoteImport(companyId, { providerConfigId });
    expect(fake.calls).toEqual(["provider_list"]);
    const refs = preview.candidates.map((candidate) => candidate.externalRef);
    expect(refs).toContain(ref(ITEM));
    expect(refs).toContain(ref(ITEM_TWO, "password"));
    expect(refs.some((candidate) => candidate.includes(REFUSED_ITEM))).toBe(false);
    const candidate = preview.candidates.find((entry) => entry.externalRef === ref(ITEM_TWO, "password"))!;
    expect(candidate).toMatchObject({ name: ref(ITEM_TWO, "password"), remoteName: "Second synthetic item", providerMetadata: { category: "Password" } });

    const first = await secretService(db).importRemoteSecrets(companyId, {
      providerConfigId, secrets: [{ externalRef: candidate.externalRef, name: "Title-based name" }],
    }, actor);
    expect(first).toMatchObject({ importedCount: 1, skippedCount: 0, errorCount: 0 });
    expect(first.results[0]).toMatchObject({ name: ref(ITEM_TWO, "password"), status: "imported" });
    const again = await secretService(db).importRemoteSecrets(companyId, { providerConfigId, secrets: [{ externalRef: candidate.externalRef }] }, actor);
    expect(again).toMatchObject({ importedCount: 0, skippedCount: 1 });
    expect(fake.calls).toEqual(["provider_list", "provider_verify"]);
  });

  it("per-vault health reads the vault once and says which 1Password connections hold the provider's token, showing neither", async () => {
    const [application] = await db.insert(toolApplications).values({ companyId, name: "1Password", type: "rest_api" }).returning();
    const connection = async (name: string, token: string) => {
      const credential = await secretService(db).create(companyId, { name: `${name} token`, provider: "local_encrypted", value: token }, actor);
      await db.insert(toolConnections).values({
        companyId, applicationId: application!.id, name, uid: randomUUID(), transport: "rest_api", authKind: "api_key", status: "active", enabled: true,
        config: { sourceTemplateKey: "1password", connectionMethodKey: "service-account", url: "https://my.1password.com/" },
        credentialSecretRefs: [{ secretId: credential.id, configPath: "credentials.authorization" }],
      });
    };
    await connection("Same token", PROVIDER_TOKEN);
    await connection("Other token", "ops_another-synthetic-token");
    const health = await secretService(db).checkProviderConfigHealth(providerConfigId);
    expect(health).toMatchObject({ status: "ready", details: { onePassword: { vaultMapped: true, vaultVisible: true, tokenPresent: true, deniedItemCount: 1 } } });
    const byName = Object.fromEntries(health!.details!.onePassword!.connections.map((entry) => [entry.name, entry.credentialIsProviderToken]));
    expect(byName).toEqual({ "Same token": true, "Other token": false });
    const text = JSON.stringify(health);
    expect(text).not.toContain(PROVIDER_TOKEN);
    expect(text).not.toContain(createHash("sha256").update(PROVIDER_TOKEN).digest("hex"));
    expect(fake.calls).toEqual(["provider_health"]);
  });

  it("verifies a given pointer for a secret that is still local, stores nothing, and keeps every verification rule", async () => {
    const { verifyPointerField } = await import("../secrets/onepassword-verify.js");
    const local = await secretService(db).create(companyId, { name: "LOCAL_KEY", provider: "local_encrypted", value: FIELD_VALUE }, actor);
    const pointer = { providerConfigId, externalRef: ref(ITEM) };
    expect(await verifyPointerField({ companyId, secretId: local.id, pointer }, db))
      .toEqual({ sha256: createHash("sha256").update(FIELD_VALUE).digest("hex") });
    expect(fake.calls).toEqual(["provider_verify"]);
    expect(await secretService(db).getById(local.id)).toMatchObject({ provider: "local_encrypted", externalRef: null, latestVersion: 1 });
    expect(await db.select().from(companySecrets).where(and(eq(companySecrets.companyId, companyId), eq(companySecrets.provider, "onepassword"))))
      .toHaveLength(0);

    const localVault = await secretService(db).createProviderConfig(companyId, { provider: "local_encrypted", displayName: "Local", config: {} }, actor);
    const refusals: Array<[string, () => Promise<unknown>, number, string]> = [
      ["no pointer for a local secret", () => verifyPointerField({ companyId, secretId: local.id }, db), 422, "invalid_request"],
      ["another company", () => verifyPointerField({ companyId: randomUUID(), secretId: local.id, pointer }, db), 404, "not_found"],
      ["not a 1Password provider vault", () => verifyPointerField({ companyId, secretId: local.id, pointer: { ...pointer, providerConfigId: localVault.id } }, db), 422, "invalid_request"],
      ["a reference by name", () => verifyPointerField({ companyId, secretId: local.id, pointer: { providerConfigId, externalRef: "op://Engineering/Item/credential" } }, db), 422, "invalid_request"],
      ["another vault", () => verifyPointerField({ companyId, secretId: local.id, pointer: { providerConfigId, externalRef: ref(ITEM, "credential", OTHER_VAULT) } }, db), 403, "access_denied"],
      ["a refused item", () => verifyPointerField({ companyId, secretId: local.id, pointer: { providerConfigId, externalRef: ref(REFUSED_ITEM, "password") } }, db), 403, "access_denied"],
    ];
    for (const [label, attempt, status, code] of refusals) {
      await expect(attempt(), label).rejects.toMatchObject({ status, details: { code } });
    }
    // All of those were refused before any read.
    expect(fake.calls).toEqual(["provider_verify"]);

    // Checked again on the ids 1Password returns: a refused item, another item, an archived item.
    fake.getItemOverride = REFUSED_ITEM;
    await expect(verifyPointerField({ companyId, secretId: local.id, pointer: { providerConfigId, externalRef: ref(ITEM_TWO, "password") } }, db))
      .rejects.toMatchObject({ status: 403, details: { code: "access_denied" } });
    fake.getItemOverride = ITEM_TWO;
    await expect(verifyPointerField({ companyId, secretId: local.id, pointer: { providerConfigId, externalRef: ref(ITEM, "password") } }, db))
      .rejects.toMatchObject({ status: 404, details: { code: "not_found" } });
    fake.getItemOverride = null;
    await expect(verifyPointerField({ companyId, secretId: local.id, pointer: { providerConfigId, externalRef: ref(ARCHIVED_ITEM) } }, db))
      .rejects.toMatchObject({ status: 404, details: { code: "not_found" } });
    expect(fake.calls).toEqual(["provider_verify", "provider_verify", "provider_verify", "provider_verify"]);
  });

  it("verifies a stored pointer's field for an internal comparison, returning its SHA-256", async () => {
    const secret = await link(ref(ITEM));
    const verified = await secretService(db).verifyPointerField({ companyId, secretId: secret.id });
    expect(verified).toMatchObject({
      secretId: secret.id, reference: ref(ITEM), sha256: createHash("sha256").update(FIELD_VALUE).digest("hex"),
      byteLength: Buffer.byteLength(FIELD_VALUE), archived: false,
    });
    expect(JSON.stringify(verified)).not.toContain(FIELD_VALUE);
  });
});
