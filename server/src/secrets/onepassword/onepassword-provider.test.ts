import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { AuthExpiredError, RateLimitExceededError, type ResolveReferenceError } from "@1password/sdk";
import { isOnePasswordProviderToken, onePasswordProviderTokenSha256 } from "../onepassword-token.js";
import {
  ONEPASSWORD_RESOLVE_ERROR_CODES,
  onePasswordSafeCode,
  runOnePasswordOperation,
  type OnePasswordSdkClient,
} from "./operations.js";
import { formatOnePasswordReference, onePasswordPointerIdentity, parseOnePasswordReference } from "./reference.js";
import { readOnePasswordProviderSettings } from "./settings.js";
import { encodeOnePasswordWorkerFailure, encodeOnePasswordWorkerResult } from "./worker-result.js";

const VAULT = "v".repeat(26);
const ITEM = "i".repeat(26);
const OTHER_ITEM = "o".repeat(26);
const COMPANY = "11111111-2222-4333-8444-555555555555";
// Synthetic, obviously fake material only.
const TOKEN = "ops_synthetic-provider-token-for-tests";
const FIELD_VALUE = "synthetic-field-value";

function fakeItem(overrides: Record<string, unknown> = {}) {
  return {
    id: ITEM,
    vaultId: VAULT,
    title: "Synthetic item",
    category: "ApiCredentials",
    tags: [],
    fields: [
      // A field whose label equals another field's id: verification must pick by id, never by label.
      { id: "label-lookalike", title: "credential", fieldType: "Concealed", value: "not-this-one" },
      { id: "credential", title: "API key", fieldType: "Concealed", value: FIELD_VALUE },
      { id: "nested", title: "Nested", sectionId: "sec1", fieldType: "Text", value: "in-a-section" },
    ],
    sections: [{ id: "sec1", title: "Section" }],
    notes: "",
    websites: [],
    version: 1,
    files: [],
    createdAt: new Date(0),
    updatedAt: new Date(0),
    ...overrides,
  };
}

function fakeClient(overrides: Partial<{
  get: (vaultId: string, itemId: string) => Promise<unknown>;
  list: (vaultId: string) => Promise<unknown>;
  resolveAll: (refs: string[]) => Promise<unknown>;
  getOverview: (vaultId: string) => Promise<unknown>;
}> = {}) {
  const calls = { get: vi.fn(), list: vi.fn(), resolveAll: vi.fn(), getOverview: vi.fn() };
  const client = {
    items: {
      get: async (vaultId: string, itemId: string) => { calls.get(vaultId, itemId); return (overrides.get ?? (async () => fakeItem()))(vaultId, itemId); },
      list: async (vaultId: string) => { calls.list(vaultId); return (overrides.list ?? (async () => []))(vaultId); },
    },
    secrets: {
      resolveAll: async (refs: string[]) => { calls.resolveAll(refs); return (overrides.resolveAll ?? (async () => ({ individualResponses: {} })))(refs); },
    },
    vaults: {
      getOverview: async (vaultId: string) => { calls.getOverview(vaultId); return (overrides.getOverview ?? (async (id: string) => ({ id })))(vaultId); },
    },
  } as unknown as OnePasswordSdkClient;
  return { client, calls };
}

describe("onepassword-token (shared contract)", () => {
  it("hashes the provider's token and compares candidates by SHA-256 without returning either", () => {
    const env = { PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: ` ${TOKEN}\n` } as NodeJS.ProcessEnv;
    expect(onePasswordProviderTokenSha256(env)).toBe(createHash("sha256").update(TOKEN).digest("hex"));
    expect(isOnePasswordProviderToken(TOKEN, env)).toBe(true);
    expect(isOnePasswordProviderToken(`${TOKEN}x`, env)).toBe(false);
    expect(isOnePasswordProviderToken("", env)).toBe(false);
    expect(onePasswordProviderTokenSha256({})).toBeNull();
    expect(isOnePasswordProviderToken(TOKEN, {})).toBe(false);
  });
});

describe("onepassword provider settings", () => {
  const ready = {
    PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: TOKEN,
    PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: `${COMPANY}:${VAULT}`,
    PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: `${OTHER_ITEM}`,
  } as NodeJS.ProcessEnv;

  it("is ready only with the token, a mapping that parses and a refused list that is present", () => {
    const settings = readOnePasswordProviderSettings(ready);
    expect(settings.ready).toBe(true);
    expect(settings.allowedVaults.get(COMPANY)).toBe(VAULT);
    expect(settings.deniedItemIds.has(OTHER_ITEM)).toBe(true);
    expect(readOnePasswordProviderSettings({ ...ready, PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: "" }).ready).toBe(true);
  });

  it("fails closed: an absent refused list is not an empty list, and a bad entry spoils the whole setting", () => {
    const { PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: _denied, ...withoutDenied } = ready;
    expect(readOnePasswordProviderSettings(withoutDenied).problems).toEqual(["denied_items_missing"]);
    expect(readOnePasswordProviderSettings({ ...ready, PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: " " }).problems).toEqual(["token_missing"]);
    expect(readOnePasswordProviderSettings({ ...ready, PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: "not-an-id" }).ready).toBe(false);
    expect(readOnePasswordProviderSettings({ ...ready, PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: `${COMPANY}:Vault Name` }).ready).toBe(false);
    expect(readOnePasswordProviderSettings({
      ...ready, PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: `${COMPANY}:${VAULT},${COMPANY}:${"w".repeat(26)}`,
    }).problems).toEqual(["allowed_vaults_invalid"]);
  });
});

describe("onepassword references", () => {
  it("accepts ids only and stores the reference built from ids", () => {
    expect(parseOnePasswordReference(`op://${VAULT}/${ITEM}/credential`)).toEqual({ vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "credential" });
    expect(parseOnePasswordReference(`op://${VAULT.toUpperCase()}/${ITEM}/sec1/nested`)).toEqual({ vaultId: VAULT, itemId: ITEM, sectionId: "sec1", fieldId: "nested" });
    for (const bad of [
      "op://Engineering/Example API key/credential",
      `op://${VAULT}/${ITEM}/credential?attribute=otp`,
      `op://${VAULT}/${ITEM}/a/b/c`,
      ` op://${VAULT}/${ITEM}/credential`,
      `op://${VAULT}/${ITEM}/`,
      `op://${VAULT}/${ITEM}/field with space`,
    ]) expect(parseOnePasswordReference(bad)).toBeNull();
    expect(formatOnePasswordReference({ vaultId: VAULT, itemId: ITEM, sectionId: "sec1", fieldId: "nested" })).toBe(`op://${VAULT}/${ITEM}/sec1/nested`);
  });

  it("builds a pointer's name and key from the ids, never from a title", () => {
    const identity = onePasswordPointerIdentity({ vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "credential" });
    expect(identity.name).toBe(`op://${VAULT}/${ITEM}/credential`);
    expect(identity.key).toMatch(new RegExp(`^op\\.${ITEM}\\.credential\\.[0-9a-f]{12}$`));
    expect(onePasswordPointerIdentity({ vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "Credential" }).key)
      .not.toBe(identity.key);
  });
});

describe("onepassword worker operations with SDK fakes", () => {
  it("verification reads the item once and finds the field by id and section, never by label", async () => {
    const { client, calls } = fakeClient();
    const result = await runOnePasswordOperation(client, { operation: "provider_verify", vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "credential" });
    expect(calls.get).toHaveBeenCalledExactlyOnceWith(VAULT, ITEM);
    expect(result).toEqual({
      vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "credential", fieldType: "Concealed",
      byteLength: Buffer.byteLength(FIELD_VALUE), sha256: createHash("sha256").update(FIELD_VALUE).digest("hex"),
      archived: false, carriesServiceTags: false, fitsConnectorResultLimit: true,
    });
    expect(JSON.stringify(result)).not.toContain(FIELD_VALUE);
    await expect(runOnePasswordOperation(client, { operation: "provider_verify", vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "nested" }))
      .rejects.toMatchObject({ code: "not_found" });
    await expect(runOnePasswordOperation(client, { operation: "provider_verify", vaultId: VAULT, itemId: ITEM, sectionId: "sec1", fieldId: "nested" }))
      .resolves.toMatchObject({ sectionId: "sec1", fieldId: "nested" });
  });

  it("verification reports archive state, both service tags and an item over the connector's limit", async () => {
    const big = "x".repeat(1024 * 1024);
    const { client } = fakeClient({ get: async () => fakeItem({ state: "archived", tags: ["service/paperclip", "use/service"], notes: big }) });
    await expect(runOnePasswordOperation(client, { operation: "provider_verify", vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "credential" }))
      .resolves.toMatchObject({ archived: true, carriesServiceTags: true, fitsConnectorResultLimit: false });
    const duplicate = fakeClient({ get: async () => fakeItem({ fields: [
      { id: "credential", title: "a", fieldType: "Concealed", value: "a" },
      { id: "credential", title: "b", fieldType: "Concealed", value: "b" },
    ] }) });
    await expect(runOnePasswordOperation(duplicate.client, { operation: "provider_verify", vaultId: VAULT, itemId: ITEM, sectionId: null, fieldId: "credential" }))
      .rejects.toMatchObject({ code: "invalid_request" });
  });

  describe("contract check, pinned to SDK 0.5.0", () => {
    it("pins the SDK version this contract was written against", () => {
      const require = createRequire(import.meta.url);
      const entry = require.resolve("@1password/sdk");
      const packageRoot = entry.slice(0, entry.lastIndexOf(`${path.sep}dist${path.sep}`));
      const installed = JSON.parse(readFileSync(path.join(packageRoot, "package.json"), "utf8")) as { version: string };
      expect(installed.version).toBe("0.5.0");
      const declared = JSON.parse(readFileSync(new URL("../../../package.json", import.meta.url), "utf8")) as { dependencies: Record<string, string> };
      expect(declared.dependencies["@1password/sdk"]).toBe("0.5.0");
    });

    it("a single resolveAll returns the value with its item and vault ids", async () => {
      const ref = `op://${VAULT}/${ITEM}/credential`;
      const { client, calls } = fakeClient({ resolveAll: async () => ({ individualResponses: { [ref]: { content: { secret: FIELD_VALUE, itemId: ITEM, vaultId: VAULT } } } }) });
      expect(await runOnePasswordOperation(client, { operation: "provider_resolve", references: [ref] }))
        .toEqual({ results: [{ reference: ref, ok: true, value: FIELD_VALUE, itemId: ITEM, vaultId: VAULT }] });
      expect(calls.resolveAll).toHaveBeenCalledExactlyOnceWith([ref]);
    });

    it("a mixed resolveAll, a missing and a duplicated reference", async () => {
      const good = `op://${VAULT}/${ITEM}/credential`;
      const bad = `op://${VAULT}/${ITEM}/missing`;
      const absent = `op://${VAULT}/${OTHER_ITEM}/credential`;
      const { client, calls } = fakeClient({ resolveAll: async () => ({ individualResponses: {
        [good]: { content: { secret: FIELD_VALUE, itemId: ITEM, vaultId: VAULT } },
        [bad]: { error: { type: "fieldNotFound" } },
      } }) });
      const { results } = await runOnePasswordOperation(client, { operation: "provider_resolve", references: [good, bad, good, absent] }) as { results: unknown[] };
      // One call with each reference once; every requested position is answered.
      expect(calls.resolveAll).toHaveBeenCalledExactlyOnceWith([good, bad, absent]);
      expect(results).toEqual([
        { reference: good, ok: true, value: FIELD_VALUE, itemId: ITEM, vaultId: VAULT },
        { reference: bad, ok: false, code: "not_found" },
        { reference: good, ok: true, value: FIELD_VALUE, itemId: ITEM, vaultId: VAULT },
        { reference: absent, ok: false, code: "provider_unavailable" },
      ]);
    });

    it("maps each typed error of SDK 0.5.0 to a fixed safe code, and never returns its message", async () => {
      const ref = `op://${VAULT}/${ITEM}/credential`;
      const expected: Record<string, string> = {
        parsing: "invalid_request", fieldNotFound: "not_found", vaultNotFound: "not_found", tooManyVaults: "invalid_request",
        itemNotFound: "not_found", tooManyItems: "invalid_request", tooManyMatchingFields: "invalid_request", noMatchingSections: "not_found",
        incompatibleTOTPQueryParameterField: "provider_unavailable", unableToGenerateTotpCode: "provider_unavailable",
        sSHKeyMetadataNotFound: "provider_unavailable", unsupportedFileFormat: "provider_unavailable",
        incompatibleSshKeyQueryParameterField: "provider_unavailable", unableToParsePrivateKey: "provider_unavailable",
        unableToFormatPrivateKeyToOpenSsh: "provider_unavailable", other: "provider_unavailable",
      };
      expect(ONEPASSWORD_RESOLVE_ERROR_CODES).toEqual(expected);
      for (const type of Object.keys(expected) as Array<ResolveReferenceError["type"]>) {
        const { client } = fakeClient({ resolveAll: async () => ({ individualResponses: { [ref]: { error: { type, message: "sdk text that must not leak" } } } }) });
        const result = await runOnePasswordOperation(client, { operation: "provider_resolve", references: [ref] });
        expect(result).toEqual({ results: [{ reference: ref, ok: false, code: expected[type] }] });
        expect(JSON.stringify(result)).not.toContain("sdk text");
      }
    });

    it("a failure of the whole call throws, and its class decides the safe code", async () => {
      const ref = `op://${VAULT}/${ITEM}/credential`;
      const { client } = fakeClient({ resolveAll: async () => { throw new RateLimitExceededError("limit"); } });
      const error = await runOnePasswordOperation(client, { operation: "provider_resolve", references: [ref] }).catch((caught) => caught);
      expect(onePasswordSafeCode(error)).toBe("throttled");
      expect(onePasswordSafeCode(new AuthExpiredError("expired"))).toBe("access_denied");
      expect(onePasswordSafeCode(new Error("item not found"))).toBe("not_found");
      expect(onePasswordSafeCode(new Error("something odd"))).toBe("provider_unavailable");
      expect(onePasswordSafeCode("timeout")).toBe("provider_unavailable");
    });
  });

  it("listing keeps title, id and category only, and leaves out refused and archived items", async () => {
    const { client, calls } = fakeClient({ list: async () => [
      { id: ITEM, title: "Kept", category: "Password", vaultId: VAULT, tags: ["secret-tag"], websites: [], state: "active" },
      { id: OTHER_ITEM, title: "Refused", category: "Password", vaultId: VAULT, tags: [], websites: [], state: "active" },
      { id: "a".repeat(26), title: "Archived", category: "Login", vaultId: VAULT, tags: [], websites: [], state: "archived" },
    ] });
    expect(await runOnePasswordOperation(client, { operation: "provider_list", vaultId: VAULT, deniedItemIds: [OTHER_ITEM.toUpperCase()] }))
      .toEqual({ items: [{ id: ITEM, title: "Kept", category: "Password" }] });
    expect(calls.list).toHaveBeenCalledExactlyOnceWith(VAULT);
  });

  it("per-vault health is one read of the vault", async () => {
    const { client, calls } = fakeClient();
    expect(await runOnePasswordOperation(client, { operation: "provider_health", vaultId: VAULT })).toEqual({ vaultVisible: true });
    expect(calls.getOverview).toHaveBeenCalledExactlyOnceWith(VAULT);
    const other = fakeClient({ getOverview: async () => ({ id: "z".repeat(26) }) });
    await expect(runOnePasswordOperation(other.client, { operation: "provider_health", vaultId: VAULT })).rejects.toMatchObject({ code: "not_found" });
  });
});

describe("onepassword worker results", () => {
  it("counts the 1 MiB limit in bytes, not characters", () => {
    const multiByte = "é".repeat(600 * 1024); // 600 Ki characters, 1.2 MiB of UTF-8
    expect(multiByte.length).toBeLessThan(1024 * 1024);
    expect(encodeOnePasswordWorkerResult({ value: multiByte }, TOKEN)).toEqual({ ok: false, code: "result_too_large" });
    expect(encodeOnePasswordWorkerResult({ value: "é".repeat(1000) }, TOKEN)).toMatchObject({ ok: true });
  });

  it("refuses a result that holds the token with a fixed error, and never alters it", () => {
    const refused = encodeOnePasswordWorkerResult({ results: [{ value: `before ${TOKEN} after` }] }, TOKEN);
    expect(refused).toEqual({ ok: false, code: "result_holds_token" });
    expect(JSON.stringify(refused)).not.toContain(TOKEN);
    expect(encodeOnePasswordWorkerResult({ value: "clean" }, TOKEN)).toEqual({ ok: true, json: JSON.stringify({ value: "clean" }) });
  });

  it("a failure posts a safe code only", () => {
    expect(encodeOnePasswordWorkerFailure(new Error(`failed for ${TOKEN}`))).toEqual({ ok: false, code: "provider_unavailable" });
  });
});

describe("onepassword worker isolation", () => {
  beforeEach(() => { vi.resetModules(); });
  afterEach(() => { vi.unstubAllEnvs(); });

  it("refuses without spawning when the token is absent, and stops real SDK work at the deadline without leaking the token", async () => {
    const { callOnePasswordProviderWorker } = await import("./client.js");
    await expect(callOnePasswordProviderWorker({ operation: "provider_health", vaultId: VAULT }, { env: {} }))
      .rejects.toMatchObject({ code: "provider_unavailable", provider: "onepassword" });
    const token = `ops_${Buffer.from(JSON.stringify({ signInAddress: "my.1password.com" })).toString("base64url")}`;
    const started = Date.now();
    const error = await callOnePasswordProviderWorker(
      { operation: "provider_health", vaultId: VAULT },
      { env: { PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: token }, timeoutMs: 1 },
    ).catch((caught) => caught);
    expect(error).toMatchObject({ code: "provider_unavailable", provider: "onepassword" });
    expect(String(error?.message)).not.toContain(token);
    expect(Date.now() - started).toBeLessThan(5000);
  });
});
