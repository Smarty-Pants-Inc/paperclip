import { isUuidLike } from "@paperclipai/shared";
import { onePasswordProviderTokenSha256 } from "../onepassword-token.js";
import { ONEPASSWORD_OBJECT_ID_RE } from "./reference.js";

/** Comma-separated `<companyId>:<vaultId>` pairs: the one vault each company may use. Set by the operator. */
export const ONEPASSWORD_ALLOWED_VAULTS_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS";
/** Comma-separated 26-character item ids that are never served. Absent means the provider is not ready. */
export const ONEPASSWORD_DENIED_ITEMS_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS";

export type OnePasswordSettingsProblem =
  | "token_missing"
  | "allowed_vaults_missing"
  | "allowed_vaults_invalid"
  | "denied_items_missing"
  | "denied_items_invalid";

/** The provider's server settings, read without any value: whether the token is present, never the token. */
export interface OnePasswordProviderSettings {
  ready: boolean;
  tokenPresent: boolean;
  /** Company id (lowercase) to vault id (lowercase). Empty when the mapping does not parse. */
  allowedVaults: ReadonlyMap<string, string>;
  /** Refused item ids (lowercase). */
  deniedItemIds: ReadonlySet<string>;
  problems: OnePasswordSettingsProblem[];
}

function splitList(raw: string): string[] {
  return raw.split(",").map((entry) => entry.trim()).filter((entry) => entry.length > 0);
}

function parseAllowedVaults(raw: string | undefined): Map<string, string> | null {
  const map = new Map<string, string>();
  if (raw === undefined) return map;
  for (const entry of splitList(raw)) {
    const separator = entry.indexOf(":");
    if (separator <= 0) return null;
    const companyId = entry.slice(0, separator).trim().toLowerCase();
    const vaultId = entry.slice(separator + 1).trim().toLowerCase();
    if (!isUuidLike(companyId) || !ONEPASSWORD_OBJECT_ID_RE.test(vaultId)) return null;
    const existing = map.get(companyId);
    // A company maps to one vault. A second, different vault for it makes the whole mapping invalid.
    if (existing !== undefined && existing !== vaultId) return null;
    map.set(companyId, vaultId);
  }
  return map;
}

function parseDeniedItems(raw: string): Set<string> | null {
  const ids = new Set<string>();
  for (const entry of splitList(raw)) {
    if (!ONEPASSWORD_OBJECT_ID_RE.test(entry)) return null;
    ids.add(entry.toLowerCase());
  }
  return ids;
}

/**
 * Reads the provider's settings. It fails closed: the provider is ready only when the token is present, the
 * mapping parses and maps at least one company, and the refused list is present and parses. An absent refused list is
 * not an empty list. The token is the server's own copy, which left the environment at startup; the mapping and the
 * refused list are read from the environment.
 */
export function readOnePasswordProviderSettings(): OnePasswordProviderSettings {
  const env = process.env;
  const problems: OnePasswordSettingsProblem[] = [];
  const tokenPresent = onePasswordProviderTokenSha256() !== null;
  if (!tokenPresent) problems.push("token_missing");
  const allowed = parseAllowedVaults(env[ONEPASSWORD_ALLOWED_VAULTS_ENV]);
  // No company mapped to a vault: the provider could serve nothing, so it is not ready.
  if (!allowed) problems.push("allowed_vaults_invalid");
  else if (allowed.size === 0) problems.push("allowed_vaults_missing");
  const deniedRaw = env[ONEPASSWORD_DENIED_ITEMS_ENV];
  const denied = deniedRaw === undefined ? null : parseDeniedItems(deniedRaw);
  if (deniedRaw === undefined) problems.push("denied_items_missing");
  else if (!denied) problems.push("denied_items_invalid");
  return {
    ready: problems.length === 0,
    tokenPresent,
    allowedVaults: allowed ?? new Map(),
    deniedItemIds: denied ?? new Set(),
    problems,
  };
}

/** The vault a company is mapped to, or null. Only a ready provider maps any company. */
export function mappedOnePasswordVault(settings: OnePasswordProviderSettings, companyId: string): string | null {
  if (!settings.ready) return null;
  return settings.allowedVaults.get(companyId.toLowerCase()) ?? null;
}

export function isRefusedOnePasswordItem(settings: OnePasswordProviderSettings, itemId: string | null | undefined): boolean {
  // Fail closed: with no readable refused list, every item is refused.
  if (!settings.ready) return true;
  return typeof itemId !== "string" || settings.deniedItemIds.has(itemId.toLowerCase());
}
