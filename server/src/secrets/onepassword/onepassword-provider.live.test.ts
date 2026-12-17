/**
 * Live test of the `onepassword` secrets provider against a real 1Password account. It is skipped unless
 * `PAPERCLIP_ONEPASSWORD_LIVE=1`. Run it from the repository root:
 *
 *   PAPERCLIP_ONEPASSWORD_LIVE=1 \
 *   PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN=<service account token> \
 *   PAPERCLIP_ONEPASSWORD_LIVE_VAULT_ID=<26-character id of a vault the token can read and write> \
 *   pnpm --filter @paperclipai/server exec vitest run src/secrets/onepassword/onepassword-provider.live.test.ts
 *
 * The token needs Read Items and Write Items on that vault: the test creates its own synthetic items (titles start
 * with `paperclip-provider-live-`), reads them through the provider's worker, and archives every item it created at
 * the end. It touches no other item. It prints timings, lengths and codes only, never a value or the token.
 *
 * If the `op` CLI is on PATH, the test also reads `op service-account ratelimit` before and after the joined read
 * to show how 1Password charged it; otherwise it says the charge was not measured.
 *
 * What it settles (SDK 0.5.0): three cold reads in a row; a joined read of three references in one `resolveAll`;
 * a 61,440-byte field; a reference made of ids resolving by id when another field's label equals that id; an
 * archived item verifying as `not_found`; a missing and a duplicated reference; and a failure of the whole call.
 */
import { execFileSync } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createClient, ItemCategory, ItemFieldType, type Client } from "@1password/sdk";
import { callOnePasswordProviderWorker } from "./client.js";
import { resolveOnePasswordReferences, verifyOnePasswordField } from "../onepassword-provider.js";
import type { SecretProviderVaultRuntimeConfig } from "../types.js";

const live = process.env.PAPERCLIP_ONEPASSWORD_LIVE === "1";
const token = process.env.PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN?.trim() ?? "";
const vaultId = process.env.PAPERCLIP_ONEPASSWORD_LIVE_VAULT_ID?.trim().toLowerCase() ?? "";
const companyId = randomUUID();
const runTag = `paperclip-provider-live-${randomBytes(4).toString("hex")}`;
const LARGE_FIELD_BYTES = 61_440;

function sha256(value: string) {
  return createHash("sha256").update(value, "utf8").digest("hex");
}

function opRateLimit(): string | null {
  try {
    return execFileSync("op", ["service-account", "ratelimit"], {
      env: { PATH: process.env.PATH ?? "", OP_SERVICE_ACCOUNT_TOKEN: token },
      encoding: "utf8",
      timeout: 30_000,
    });
  } catch {
    return null;
  }
}

(live ? describe : describe.skip)("onepassword provider LIVE (SDK 0.5.0)", () => {
  let client: Client;
  const created: string[] = [];
  let env: NodeJS.ProcessEnv;
  let providerConfig: SecretProviderVaultRuntimeConfig;
  const values = {
    plain: `live-${randomBytes(16).toString("hex")}`,
    byId: `live-by-id-${randomBytes(16).toString("hex")}`,
    byLabel: `live-by-label-${randomBytes(16).toString("hex")}`,
    large: randomBytes(LARGE_FIELD_BYTES).toString("base64url").slice(0, LARGE_FIELD_BYTES),
  };
  const ids = { plain: "", lookalike: "", large: "", archived: "" };

  beforeAll(async () => {
    if (!token || !/^[a-z0-9]{26}$/.test(vaultId)) {
      throw new Error("Set PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN and PAPERCLIP_ONEPASSWORD_LIVE_VAULT_ID (26 letters and digits).");
    }
    env = {
      PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: token,
      PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS: `${companyId}:${vaultId}`,
      PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS: "",
    };
    providerConfig = { id: "live-provider-vault", provider: "onepassword", status: "ready", config: { vaultId } };
    client = await createClient({ auth: token, integrationName: "Paperclip provider live test", integrationVersion: "1.0.0" });
    const make = async (title: string, fields: Array<{ id: string; title: string; value: string }>) => {
      const item = await client.items.create({
        vaultId,
        category: ItemCategory.SecureNote,
        title: `${runTag} ${title}`,
        fields: fields.map((field) => ({ ...field, fieldType: ItemFieldType.Concealed })),
      });
      created.push(item.id);
      return item.id;
    };
    ids.plain = await make("plain", [{ id: "credential", title: "credential", value: values.plain }]);
    // The id-versus-label case: one field's label equals the other field's id.
    ids.lookalike = await make("id versus label", [
      { id: "labelfield", title: "targetid", value: values.byLabel },
      { id: "targetid", title: "something else", value: values.byId },
    ]);
    ids.large = await make("large field", [{ id: "large", title: "large", value: values.large }]);
    ids.archived = await make("archived", [{ id: "credential", title: "credential", value: values.plain }]);
    await client.items.archive(vaultId, ids.archived);
  }, 120_000);

  afterAll(async () => {
    for (const itemId of created) {
      if (itemId === ids.archived) continue;
      await client?.items.archive(vaultId, itemId).catch(() => undefined);
    }
  }, 120_000);

  const reference = (itemId: string, fieldId: string) => `op://${vaultId}/${itemId}/${fieldId}`;

  it("three cold reads in a row: each a new worker and a new SDK client", async () => {
    const timings: number[] = [];
    for (let i = 0; i < 3; i += 1) {
      const started = performance.now();
      const [result] = await resolveOnePasswordReferences({ companyId, providerConfig, references: [reference(ids.plain, "credential")], env });
      timings.push(Math.round(performance.now() - started));
      expect(result).toMatchObject({ ok: true });
      expect(result!.ok && sha256(result!.value)).toBe(sha256(values.plain));
    }
    console.info(`[live] three cold reads (ms): ${timings.join(", ")}; total ${timings.reduce((a, b) => a + b, 0)}`);
  }, 120_000);

  it("a joined read: three references in one resolveAll, and how 1Password charged it", async () => {
    const before = opRateLimit();
    const started = performance.now();
    const results = await resolveOnePasswordReferences({
      companyId, providerConfig, env,
      references: [reference(ids.plain, "credential"), reference(ids.lookalike, "targetid"), reference(ids.large, "large")],
    });
    const elapsed = Math.round(performance.now() - started);
    const after = opRateLimit();
    expect(results.map((result) => result.ok)).toEqual([true, true, true]);
    console.info(`[live] joined read of 3 references (ms): ${elapsed}`);
    if (before !== null && after !== null) {
      console.info(`[live] op service-account ratelimit before the joined read:\n${before}`);
      console.info(`[live] op service-account ratelimit after the joined read:\n${after}`);
    } else {
      console.info("[live] the joined read's charge was not measured: the op CLI is not on PATH.");
    }
  }, 120_000);

  it("a 61,440-byte field verifies and resolves whole", async () => {
    const ids_ = { vaultId, itemId: ids.large, sectionId: null, fieldId: "large" };
    const verified = await verifyOnePasswordField({ companyId, providerConfig, ids: ids_, env });
    expect(verified).toMatchObject({ byteLength: LARGE_FIELD_BYTES, sha256: sha256(values.large), archived: false });
    const [resolved] = await resolveOnePasswordReferences({ companyId, providerConfig, references: [reference(ids.large, "large")], env });
    expect(resolved!.ok && Buffer.byteLength(resolved!.value)).toBe(LARGE_FIELD_BYTES);
    expect(resolved!.ok && sha256(resolved!.value)).toBe(sha256(values.large));
    console.info(`[live] ${LARGE_FIELD_BYTES}-byte field: verify and resolve matched by SHA-256; connector limit fits: ${verified.fitsConnectorResultLimit}`);
  }, 120_000);

  it("a reference made of ids resolves by id when another field's label equals that id", async () => {
    const [byId] = await resolveOnePasswordReferences({ companyId, providerConfig, references: [reference(ids.lookalike, "targetid")], env });
    // If this fails, provider_resolve must read the item and pick the field by id instead of using resolveAll.
    expect(byId!.ok && sha256(byId!.value)).toBe(sha256(values.byId));
    const verified = await verifyOnePasswordField({ companyId, providerConfig, ids: { vaultId, itemId: ids.lookalike, sectionId: null, fieldId: "targetid" }, env });
    expect(verified.sha256).toBe(sha256(values.byId));
  }, 120_000);

  it("an archived item verifies as not_found", async () => {
    const error = await verifyOnePasswordField({
      companyId, providerConfig, env, ids: { vaultId, itemId: ids.archived, sectionId: null, fieldId: "credential" },
    }).catch((caught) => caught);
    expect(error).toMatchObject({ code: "not_found" });
  }, 120_000);

  it("a missing and a duplicated reference, through the real SDK", async () => {
    const good = reference(ids.plain, "credential");
    const missing = reference(ids.plain, "nosuchfield");
    const { results } = await callOnePasswordProviderWorker({ operation: "provider_resolve", references: [good, missing, good] }, { env });
    expect(results.map((result) => (result.ok ? "ok" : result.code))).toEqual(["ok", "not_found", "ok"]);
    console.info(`[live] missing field code: ${results[1]!.ok ? "ok" : results[1]!.code}`);
  }, 120_000);

  it("a failure of the whole call is a safe code and never shows the token", async () => {
    const badToken = `ops_${Buffer.from(JSON.stringify({ signInAddress: "my.1password.com", email: "synthetic@example.invalid" })).toString("base64url")}`;
    const error = await callOnePasswordProviderWorker(
      { operation: "provider_resolve", references: [reference(ids.plain, "credential")] },
      { env: { PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN: badToken } },
    ).catch((caught) => caught);
    expect(["access_denied", "provider_unavailable", "invalid_request"]).toContain(error?.code);
    expect(String(error?.message)).not.toContain(badToken);
    console.info(`[live] whole-call failure code: ${error?.code}`);
  }, 120_000);
});
