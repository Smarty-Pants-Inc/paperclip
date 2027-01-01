import { createHash } from "node:crypto";
import type { SecretProviderDescriptor } from "@paperclipai/shared";
import type {
  PreparedSecretVersion,
  RemoteSecretListEntry,
  RemoteSecretListResult,
  SecretProviderModule,
  SecretProviderVaultRuntimeConfig,
} from "./types.js";
import { SecretProviderClientError } from "./types.js";
import { callOnePasswordProviderWorker, onePasswordProviderError } from "./onepassword/client.js";
import { onePasswordListingOnce, takeOnePasswordBoardRead, takeOnePasswordRunReads } from "./onepassword/call-budget.js";
import { dropKeptOnePasswordValue, keptOnePasswordValue, onePasswordKeepSeconds } from "./onepassword/kept-values.js";
import type { OnePasswordResolvedReference, OnePasswordSafeCode, OnePasswordVerifyResult } from "./onepassword/operations.js";
import {
  formatOnePasswordReference,
  parseOnePasswordReference,
  sameOnePasswordField,
  sameOnePasswordObjectId,
  type OnePasswordFieldIds,
} from "./onepassword/reference.js";
import {
  isRefusedOnePasswordItem,
  mappedOnePasswordVault,
  readOnePasswordProviderSettings,
  type OnePasswordProviderSettings,
} from "./onepassword/settings.js";

export const ONEPASSWORD_PROVIDER_ID = "onepassword" as const;
const MATERIAL_SCHEME = "onepassword_reference_v1";

/** Fixed messages of the refusals the server makes before any call to 1Password. */
export const ONEPASSWORD_REFUSALS = {
  linkOnly: "The 1Password provider is link-only in stage 1: link an existing field by its ids, and change values in 1Password.",
  notReady: "The 1Password provider is not ready on this server.",
  vaultNotReady: "A 1Password secret needs this company's 1Password provider vault, in the ready state.",
  notMapped: "This company is not mapped to that 1Password vault on this server.",
  refusedItem: "This 1Password item is never served.",
  blankField: "This 1Password field is blank. Give it a value in 1Password first.",
  pinnedVersion: "1Password secrets use only the latest value; a pinned version is refused.",
  invalidReference: "Use a reference made of ids: op://<vaultId>/<itemId>/<fieldId>, or op://<vaultId>/<itemId>/<sectionId>/<fieldId> for a field in a section.",
  companyScopeOnly: "1Password secrets are company secrets only.",
  serviceTagged: "This 1Password item is tagged as a service's own key and cannot be linked.",
  relink: "A 1Password secret keeps the field it was linked to. Link another field as another secret.",
  nothingToRotate: "A 1Password secret has nothing to rotate in Paperclip: change the field's value in 1Password, and Paperclip reads it from there.",
  listByCompany: "A 1Password vault is listed for import through its company's secret service.",
} as const;

function refusal(code: OnePasswordSafeCode, operation: string, message: string) {
  return onePasswordProviderError(code, operation, message);
}

/** The vault id a 1Password provider vault names, or null. */
export function onePasswordConfigVaultId(providerConfig: Pick<SecretProviderVaultRuntimeConfig, "config"> | null | undefined): string | null {
  const vaultId = providerConfig?.config?.vaultId;
  return typeof vaultId === "string" && vaultId.trim() ? vaultId.trim().toLowerCase() : null;
}

/**
 * The company boundary and readiness, checked before any call to 1Password: the provider is ready; the secret's
 * provider vault exists, is this provider's, is exactly `ready` and names the company's mapped vault; the field is in
 * that vault; and its item is not refused. Throws a safe error; returns the settings read.
 */
export function assertOnePasswordTarget(input: {
  companyId: string | null | undefined;
  providerConfig: SecretProviderVaultRuntimeConfig | null | undefined;
  ids?: Pick<OnePasswordFieldIds, "vaultId" | "itemId"> | null;
  operation: string;
}): OnePasswordProviderSettings {
  const settings = readOnePasswordProviderSettings();
  if (!settings.ready) throw refusal("provider_unavailable", input.operation, ONEPASSWORD_REFUSALS.notReady);
  const config = input.providerConfig;
  if (!config || config.provider !== ONEPASSWORD_PROVIDER_ID || config.status !== "ready") {
    throw refusal("provider_unavailable", input.operation, ONEPASSWORD_REFUSALS.vaultNotReady);
  }
  const mapped = input.companyId ? mappedOnePasswordVault(settings, input.companyId) : null;
  const configVault = onePasswordConfigVaultId(config);
  if (!mapped || !sameOnePasswordObjectId(configVault, mapped)) {
    throw refusal("access_denied", input.operation, ONEPASSWORD_REFUSALS.notMapped);
  }
  if (input.ids) {
    if (!sameOnePasswordObjectId(input.ids.vaultId, mapped)) {
      throw refusal("access_denied", input.operation, ONEPASSWORD_REFUSALS.notMapped);
    }
    if (isRefusedOnePasswordItem(settings, input.ids.itemId)) {
      throw refusal("access_denied", input.operation, ONEPASSWORD_REFUSALS.refusedItem);
    }
  }
  return settings;
}

/** Parses a caller's reference, refusing anything but ids. */
export function requireOnePasswordReference(reference: string | null | undefined, operation: string): OnePasswordFieldIds {
  const ids = parseOnePasswordReference(reference);
  if (!ids) throw refusal("invalid_request", operation, ONEPASSWORD_REFUSALS.invalidReference);
  return ids;
}

export function assertOnePasswordLatestOnly(input: { providerVersionRef?: string | null; version?: number | "latest" | null }, operation: string) {
  if (input.providerVersionRef?.trim() || (input.version !== undefined && input.version !== null && input.version !== "latest")) {
    throw refusal("invalid_request", operation, ONEPASSWORD_REFUSALS.pinnedVersion);
  }
}

function referenceFingerprint(reference: string): string {
  return createHash("sha256").update(`${ONEPASSWORD_PROVIDER_ID}:${reference}`).digest("hex");
}

/** A pointer's version material: the reference by ids. Both hash columns hold the reference's fingerprint, never a value's hash. */
export function prepareOnePasswordPointerVersion(ids: OnePasswordFieldIds): PreparedSecretVersion {
  const reference = formatOnePasswordReference(ids);
  const fingerprint = referenceFingerprint(reference);
  return {
    material: { scheme: MATERIAL_SCHEME, provider: ONEPASSWORD_PROVIDER_ID, reference },
    valueSha256: fingerprint,
    fingerprintSha256: fingerprint,
    externalRef: reference,
    providerVersionRef: null,
  };
}

/**
 * Verification (`provider_verify`, one read). The ids found must equal the ids asked for; an archived item is
 * `not_found`; the item that came back is checked against the refused list again; a blank field is refused. Returns
 * the facts about the field, its SHA-256 among them. The value never leaves the worker.
 */
export async function verifyOnePasswordField(input: {
  companyId: string;
  providerConfig: SecretProviderVaultRuntimeConfig | null;
  ids: OnePasswordFieldIds;
  signal?: AbortSignal;
}): Promise<OnePasswordVerifyResult> {
  const operation = "provider_verify";
  const settings = assertOnePasswordTarget({ companyId: input.companyId, providerConfig: input.providerConfig, ids: input.ids, operation });
  takeOnePasswordBoardRead(input.companyId, operation);
  const result = await callOnePasswordProviderWorker({
    operation,
    vaultId: input.ids.vaultId,
    itemId: input.ids.itemId,
    sectionId: input.ids.sectionId,
    fieldId: input.ids.fieldId,
  }, { signal: input.signal });
  if (isRefusedOnePasswordItem(settings, result.itemId)) {
    throw refusal("access_denied", operation, ONEPASSWORD_REFUSALS.refusedItem);
  }
  if (!sameOnePasswordField(result, input.ids)) throw refusal("not_found", operation, "The 1Password field found does not match the ids asked for.");
  if (result.archived) throw onePasswordProviderError("not_found", operation);
  if (result.blank) throw refusal("invalid_request", operation, ONEPASSWORD_REFUSALS.blankField);
  return result;
}

export type OnePasswordResolution =
  | { reference: string; ok: true; value: string }
  | { reference: string; ok: false; error: SecretProviderClientError };

/** A stored reference, with the secret that holds it. Without the secret, its value is read on every use. */
export interface OnePasswordStoredReference {
  reference: string;
  secret?: { id: string; changedAt: Date };
}

/**
 * Resolution (`provider_resolve`) of one or more stored references of one company, each with one read of its item.
 * For each, the returned vault must be the company's mapped vault and the returned item the stored reference's item,
 * and the item must not be refused; only then is the value returned. A field that has become blank since it was linked
 * fails too, so a run never gets an empty value that counts as success.
 *
 * With `PAPERCLIP_SECRETS_ONEPASSWORD_KEEP_SECONDS`, a secret's value may come from an earlier read (`kept-values.ts`)
 * and each reference is read by itself. The server's own checks run at every use all the same; a change or a refusal at
 * 1Password arrives with the next read.
 */
export async function resolveOnePasswordReferences(input: {
  companyId: string;
  providerConfig: SecretProviderVaultRuntimeConfig | null;
  references: OnePasswordStoredReference[];
}): Promise<OnePasswordResolution[]> {
  const operation = "provider_resolve";
  const parsed = input.references.map(({ reference, secret }) => {
    const ids = requireOnePasswordReference(reference, operation);
    return { reference, secret, ids, stored: formatOnePasswordReference(ids) };
  });
  let settings: OnePasswordProviderSettings | null = null;
  for (const entry of parsed) {
    try {
      settings = assertOnePasswordTarget({ companyId: input.companyId, providerConfig: input.providerConfig, ids: entry.ids, operation });
    } catch (error) {
      if (entry.secret) dropKeptOnePasswordValue(entry.secret.id);
      throw error;
    }
  }
  if (!settings) return [];
  const mapped = mappedOnePasswordVault(settings, input.companyId);
  const read = async (references: string[]) => {
    // Runtime reads are bounded per company too: an hourly ceiling and a limit in flight, refused before any call.
    const release = takeOnePasswordRunReads(input.companyId, references.length);
    const { results } = await callOnePasswordProviderWorker({ operation, references }).finally(release);
    return results;
  };
  const checked = (entry: (typeof parsed)[number], result: OnePasswordResolvedReference | undefined): OnePasswordResolution => {
    if (!result || result.reference !== entry.stored) {
      return { reference: entry.reference, ok: false, error: onePasswordProviderError("provider_unavailable", operation) };
    }
    if (!result.ok) return { reference: entry.reference, ok: false, error: onePasswordProviderError(result.code, operation) };
    if (!sameOnePasswordObjectId(result.vaultId, mapped) || !sameOnePasswordObjectId(result.vaultId, entry.ids.vaultId)) {
      return { reference: entry.reference, ok: false, error: refusal("access_denied", operation, ONEPASSWORD_REFUSALS.notMapped) };
    }
    if (!sameOnePasswordObjectId(result.itemId, entry.ids.itemId)) {
      return { reference: entry.reference, ok: false, error: onePasswordProviderError("not_found", operation) };
    }
    if (isRefusedOnePasswordItem(settings!, result.itemId)) {
      return { reference: entry.reference, ok: false, error: refusal("access_denied", operation, ONEPASSWORD_REFUSALS.refusedItem) };
    }
    if (result.value.trim() === "") {
      return { reference: entry.reference, ok: false, error: refusal("invalid_request", operation, ONEPASSWORD_REFUSALS.blankField) };
    }
    return { reference: entry.reference, ok: true, value: result.value };
  };
  const keepSeconds = onePasswordKeepSeconds();
  if (keepSeconds === 0) {
    const results = await read(parsed.map((entry) => entry.stored));
    return parsed.map((entry, index) => checked(entry, results[index]));
  }
  return Promise.all(parsed.map(async (entry) => {
    const readOne = async () => (await read([entry.stored]))[0];
    return checked(entry, entry.secret
      ? await keptOnePasswordValue(
        { companyId: input.companyId, secretId: entry.secret.id, reference: entry.stored, changedAt: entry.secret.changedAt },
        keepSeconds,
        readOne,
        (result) => checked(entry, result).ok,
      )
      : await readOne());
  }));
}

/** The default field of an item listed for import: `credential` for API Credential items, `password` for Password and Login items. */
export function onePasswordDefaultFieldId(category: string): string | null {
  if (category === "ApiCredentials") return "credential";
  if (category === "Password" || category === "Login") return "password";
  return null;
}

/** Per-vault health (`provider_health`, one read): whether the mapped vault is visible to the provider's token. */
export async function checkOnePasswordVault(input: {
  companyId: string;
  providerConfig: SecretProviderVaultRuntimeConfig | null;
}): Promise<{ vaultVisible: boolean; code: OnePasswordSafeCode | null }> {
  const operation = "provider_health";
  assertOnePasswordTarget({ companyId: input.companyId, providerConfig: input.providerConfig, operation });
  takeOnePasswordBoardRead(input.companyId, operation);
  try {
    await callOnePasswordProviderWorker({ operation, vaultId: onePasswordConfigVaultId(input.providerConfig)! });
    return { vaultVisible: true, code: null };
  } catch (error) {
    return { vaultVisible: false, code: error instanceof SecretProviderClientError ? error.code as OnePasswordSafeCode : "provider_unavailable" };
  }
}

/** The global health: no company, so no call. Whether the token is present, the mapping parses and the refused list is there. */
export function onePasswordGlobalHealth() {
  const settings = readOnePasswordProviderSettings();
  return {
    ready: settings.ready,
    tokenPresent: settings.tokenPresent,
    allowedVaultsPresent: !settings.problems.includes("allowed_vaults_missing"),
    allowedVaultsParse: !settings.problems.includes("allowed_vaults_invalid"),
    mappedCompanyCount: settings.allowedVaults.size,
    deniedItemsPresent: !settings.problems.includes("denied_items_missing"),
    deniedItemsParse: !settings.problems.includes("denied_items_invalid"),
    deniedItemCount: settings.deniedItemIds.size,
    problems: [...settings.problems],
  };
}

function descriptor(): SecretProviderDescriptor {
  return {
    id: ONEPASSWORD_PROVIDER_ID,
    label: "1Password",
    requiresExternalRef: true,
    supportsManagedValues: false,
    supportsExternalReferences: true,
    supportsExternalValueWrites: false,
    listsRemoteSecrets: true,
    configured: readOnePasswordProviderSettings().ready,
  };
}

const IMPORT_PAGE_SIZE = 50;

/**
 * Listing for import (`provider_list`, one read of the vault, board only). The company boundary and readiness are
 * checked first; the read counts against the company's budget and is reused for sixty seconds. Refused items are left out
 * in the worker and again here; only items with a default field are listed, and only their title, id and category.
 */
export async function listOnePasswordVaultItems(input: {
  companyId: string;
  providerConfig: SecretProviderVaultRuntimeConfig | null;
  query?: string | null;
  nextToken?: string | null;
  pageSize?: number;
}): Promise<RemoteSecretListResult> {
  const operation = "provider_list";
  const settings = assertOnePasswordTarget({ companyId: input.companyId, providerConfig: input.providerConfig, operation });
  const vaultId = onePasswordConfigVaultId(input.providerConfig)!;
  const { items } = await onePasswordListingOnce(input.companyId, vaultId, () =>
    callOnePasswordProviderWorker({ operation, vaultId, deniedItemIds: [...settings.deniedItemIds] }));
  const query = input.query?.trim().toLowerCase() ?? "";
  const entries: RemoteSecretListEntry[] = items
    .filter((item) => !isRefusedOnePasswordItem(settings, item.id))
    .filter((item) => !query || item.title.toLowerCase().includes(query))
    .flatMap((item) => {
      const fieldId = onePasswordDefaultFieldId(item.category);
      if (!fieldId) return [];
      const externalRef = formatOnePasswordReference({ vaultId, itemId: item.id, sectionId: null, fieldId });
      return [{ externalRef, name: item.title, providerVersionRef: null, metadata: { category: item.category, itemId: item.id, fieldId } }];
    })
    .sort((a, b) => a.name.localeCompare(b.name) || a.externalRef.localeCompare(b.externalRef));
  // S pages the one list: the token is an offset.
  const pageSize = Math.max(1, Math.min(input.pageSize ?? IMPORT_PAGE_SIZE, 100));
  const offset = input.nextToken && /^\d{1,7}$/.test(input.nextToken) ? Number(input.nextToken) : 0;
  const page = entries.slice(offset, offset + pageSize);
  const next = offset + pageSize < entries.length ? String(offset + pageSize) : null;
  return { secrets: page, nextToken: next };
}

export const onePasswordProvider: SecretProviderModule = {
  id: ONEPASSWORD_PROVIDER_ID,
  descriptor,
  async validateConfig(input) {
    const health = onePasswordGlobalHealth();
    const warnings: string[] = [];
    if (!health.ready) warnings.push(ONEPASSWORD_REFUSALS.notReady);
    if (input?.providerConfig && !onePasswordConfigVaultId(input.providerConfig)) warnings.push("The provider vault names no 1Password vault id.");
    return { ok: warnings.length === 0, warnings };
  },
  async createSecret() {
    throw refusal("invalid_request", "secret.create", ONEPASSWORD_REFUSALS.linkOnly);
  },
  async createVersion() {
    throw refusal("invalid_request", "secret.rotate", ONEPASSWORD_REFUSALS.linkOnly);
  },
  async updateExternalSecretValue() {
    throw refusal("invalid_request", "secret.rotate", ONEPASSWORD_REFUSALS.linkOnly);
  },
  async linkExternalSecret(input) {
    // A link checks the form, the mapped vault and the refused ids, and makes no call to 1Password.
    const operation = "secret.link";
    assertOnePasswordLatestOnly({ providerVersionRef: input.providerVersionRef }, operation);
    const ids = requireOnePasswordReference(input.externalRef, operation);
    assertOnePasswordTarget({ companyId: input.context?.companyId, providerConfig: input.providerConfig, ids, operation });
    return prepareOnePasswordPointerVersion(ids);
  },
  async listRemoteSecrets() {
    // A listing is counted against the company's budget, so it needs the company: S lists through
    // `listOnePasswordVaultItems`.
    throw refusal("invalid_request", "provider_list", ONEPASSWORD_REFUSALS.listByCompany);
  },
  async resolveVersion(input) {
    const operation = "provider_resolve";
    assertOnePasswordLatestOnly({ providerVersionRef: input.providerVersionRef }, operation);
    const companyId = input.context?.companyId;
    if (!companyId) throw refusal("access_denied", operation, ONEPASSWORD_REFUSALS.notMapped);
    // The secret's current reference; the version's material holds the same reference by ids.
    const reference = input.externalRef ?? (typeof input.material?.reference === "string" ? input.material.reference : "");
    const [resolved] = await resolveOnePasswordReferences({
      companyId,
      providerConfig: input.providerConfig ?? null,
      references: [{
        reference,
        secret: input.context?.secretChangedAt && { id: input.context.secretId, changedAt: input.context.secretChangedAt },
      }],
    });
    if (!resolved) throw onePasswordProviderError("provider_unavailable", operation);
    if (!resolved.ok) throw resolved.error;
    return resolved.value;
  },
  async deleteOrArchive() {
    // Unlinking never changes or archives an item in 1Password.
  },
  async healthCheck(input) {
    if (!input?.providerConfig) {
      const health = onePasswordGlobalHealth();
      return {
        provider: ONEPASSWORD_PROVIDER_ID,
        status: health.ready ? "ok" : "warn",
        message: health.ready
          ? "1Password provider settings are present. Per-vault reads are checked on each provider vault."
          : "1Password provider is not ready: its token, company-to-vault mapping or refused item list is missing or invalid.",
        details: health,
      };
    }
    // Per-vault health has a company; S runs it through `checkOnePasswordVault`, which needs the company id.
    return {
      provider: ONEPASSWORD_PROVIDER_ID,
      status: "warn",
      message: "Check this provider vault's health through its company.",
    };
  },
};
