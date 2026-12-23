import { createHash } from "node:crypto";
import {
  AuthExpiredError,
  DesktopSessionExpiredError,
  RateLimitExceededError,
  type Client,
  type Item,
  type ItemField,
} from "@1password/sdk";
import { parseOnePasswordReference, type OnePasswordFieldIds } from "./reference.js";

/**
 * The provider's own worker operations. They run only inside the provider's isolated worker, which holds the token;
 * no value of a field and no text of the SDK leaves the worker except a resolved value that `provider_resolve`
 * returns to the server. Nothing here is offered to agents as a tool.
 */
export const ONEPASSWORD_PROVIDER_OPERATIONS = [
  "provider_resolve",
  "provider_verify",
  "provider_list",
  "provider_health",
] as const;
export type OnePasswordProviderOperation = (typeof ONEPASSWORD_PROVIDER_OPERATIONS)[number];

/** The fixed safe codes. Every failure fails closed with one of them. */
export type OnePasswordSafeCode = "not_found" | "invalid_request" | "throttled" | "access_denied" | "provider_unavailable";

/** The tags that mark an item as a service's own key. An item that carries both is refused at link time. */
export const ONEPASSWORD_SERVICE_TAGS = ["service/paperclip", "use/service"] as const;
/** The connection's own result limit, in string length (its worker's rule). */
export const ONEPASSWORD_CONNECTOR_RESULT_LIMIT = 1024 * 1024;

export class OnePasswordOperationError extends Error {
  readonly code: OnePasswordSafeCode;
  constructor(code: OnePasswordSafeCode) {
    super(code);
    this.name = "OnePasswordOperationError";
    this.code = code;
  }
}

/** The SDK surface the operations use, typed from SDK 0.5.0 so a fake must match it. */
export interface OnePasswordSdkClient {
  items: Pick<Client["items"], "get" | "list">;
  vaults: Pick<Client["vaults"], "getOverview">;
}

export type OnePasswordOperationInput =
  | { operation: "provider_verify"; vaultId: string; itemId: string; sectionId: string | null; fieldId: string }
  | { operation: "provider_resolve"; references: string[] }
  | { operation: "provider_list"; vaultId: string; deniedItemIds: string[] }
  | { operation: "provider_health"; vaultId: string };

/** What verification returns to the server. The field's value stays in the worker. */
export interface OnePasswordVerifyResult {
  vaultId: string;
  itemId: string;
  sectionId: string | null;
  fieldId: string;
  fieldType: string;
  /** The value is empty or only whitespace. The server never links or serves such a field. */
  blank: boolean;
  /** The value's length in UTF-8 bytes. */
  byteLength: number;
  /** SHA-256 (hex) of the value's UTF-8 bytes, the same digest a local version stores as `value_sha256`. */
  sha256: string;
  archived: boolean;
  carriesServiceTags: boolean;
  fitsConnectorResultLimit: boolean;
}

export type OnePasswordResolvedReference =
  | { reference: string; ok: true; value: string; itemId: string; vaultId: string }
  | { reference: string; ok: false; code: OnePasswordSafeCode };

export interface OnePasswordResolveResult {
  results: OnePasswordResolvedReference[];
}

export interface OnePasswordListResult {
  items: Array<{ id: string; title: string; category: string }>;
}

export interface OnePasswordHealthResult {
  vaultVisible: true;
}

export type OnePasswordOperationResult =
  | OnePasswordVerifyResult
  | OnePasswordResolveResult
  | OnePasswordListResult
  | OnePasswordHealthResult;

/**
 * Maps any failure to a safe code. The SDK's own text is read here only to classify it; it is never returned. For an
 * item that does not exist SDK 0.5.0 says "item couldn't be found", and for one that is archived or deleted "item is
 * not in an active state"; 1Password's own Terraform provider reads both as not found.
 */
export function onePasswordSafeCode(error: unknown): OnePasswordSafeCode {
  if (error instanceof OnePasswordOperationError) return error.code;
  if (error instanceof RateLimitExceededError) return "throttled";
  if (error instanceof AuthExpiredError || error instanceof DesktopSessionExpiredError) return "access_denied";
  const message = error instanceof Error ? error.message : typeof error === "string" ? error : "";
  if (/rate.?limit|too many requests|\b429\b/i.test(message)) return "throttled";
  if (/forbidden|permission|access denied|not authori[sz]ed|unauthori[sz]ed|\b40[13]\b/i.test(message)) return "access_denied";
  if (/not found|couldn't be found|not in an active state|no such|does not exist|\b404\b/i.test(message)) return "not_found";
  if (/too many|more than one|ambiguous|invalid|malformed|parse|parsing/i.test(message)) return "invalid_request";
  return "provider_unavailable";
}

function sectionOf(field: Pick<ItemField, "sectionId">): string | null {
  return typeof field.sectionId === "string" && field.sectionId.length > 0 ? field.sectionId : null;
}

/** The one field with exactly these ids: its own id and its section's id, never a label. */
function fieldByIds(item: Item, ids: Pick<OnePasswordFieldIds, "sectionId" | "fieldId">): ItemField {
  const fields = Array.isArray(item?.fields) ? item.fields : [];
  const matches = fields.filter((field) => field?.id === ids.fieldId && sectionOf(field) === (ids.sectionId ?? null));
  if (matches.length === 0) throw new OnePasswordOperationError("not_found");
  if (matches.length > 1) throw new OnePasswordOperationError("invalid_request");
  return matches[0]!;
}

/** A field's value as text; anything else counts as blank. */
function valueOf(field: ItemField): string {
  return typeof field.value === "string" ? field.value : "";
}

/** SDK 0.5.0 refuses to read an archived item. A version that returns one with its state is refused here. */
function isArchived(item: Item): boolean {
  return (item as unknown as { state?: unknown }).state === "archived";
}

function hasTag(tags: unknown, tag: string): boolean {
  return Array.isArray(tags) && tags.some((entry) => typeof entry === "string" && entry.trim().toLowerCase() === tag);
}

async function verify(client: OnePasswordSdkClient, input: Extract<OnePasswordOperationInput, { operation: "provider_verify" }>)
  : Promise<OnePasswordVerifyResult> {
  // One read: the item by its vault and item ids.
  const item = await client.items.get(input.vaultId, input.itemId);
  const field = fieldByIds(item, input);
  const value = valueOf(field);
  const bytes = Buffer.from(value, "utf8");
  return {
    vaultId: String(item.vaultId ?? ""),
    itemId: String(item.id ?? ""),
    sectionId: sectionOf(field),
    fieldId: field.id,
    fieldType: String(field.fieldType ?? "Unsupported"),
    blank: value.trim() === "",
    byteLength: bytes.byteLength,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    archived: isArchived(item),
    carriesServiceTags: ONEPASSWORD_SERVICE_TAGS.every((tag) => hasTag(item.tags, tag)),
    fitsConnectorResultLimit: JSON.stringify(item).length <= ONEPASSWORD_CONNECTOR_RESULT_LIMIT,
  };
}

async function resolve(client: OnePasswordSdkClient, input: Extract<OnePasswordOperationInput, { operation: "provider_resolve" }>)
  : Promise<OnePasswordResolveResult> {
  // The item is read and the field is picked by its ids, as verification does. Not `secrets.resolveAll`: it matches a
  // field by its id or its label, so it refuses a field when another one's label equals its id, and once the linked
  // field is gone it would serve that other field. Each item is read once per call.
  const reads = new Map<string, Promise<Item | OnePasswordSafeCode>>();
  const readItem = (vaultId: string, itemId: string) => {
    const key = `${vaultId}/${itemId}`;
    const started = reads.get(key) ?? client.items.get(vaultId, itemId).catch((error: unknown) => onePasswordSafeCode(error));
    reads.set(key, started);
    return started;
  };
  return {
    results: await Promise.all(input.references.map(async (reference): Promise<OnePasswordResolvedReference> => {
      const ids = parseOnePasswordReference(reference);
      if (!ids) return { reference, ok: false, code: "invalid_request" };
      const item = await readItem(ids.vaultId, ids.itemId);
      if (typeof item === "string") return { reference, ok: false, code: item };
      try {
        if (isArchived(item)) return { reference, ok: false, code: "not_found" };
        const field = fieldByIds(item, ids);
        return { reference, ok: true, value: valueOf(field), itemId: String(item.id ?? ""), vaultId: String(item.vaultId ?? "") };
      } catch (error) {
        return { reference, ok: false, code: onePasswordSafeCode(error) };
      }
    })),
  };
}

async function list(client: OnePasswordSdkClient, input: Extract<OnePasswordOperationInput, { operation: "provider_list" }>)
  : Promise<OnePasswordListResult> {
  // One `items.list` of the vault. The SDK returns the whole list; it has no pages. Only title, id and category are
  // kept, and refused ids are left out here, before anything leaves the worker.
  const denied = new Set(input.deniedItemIds.map((id) => id.toLowerCase()));
  const overviews = await client.items.list(input.vaultId);
  return {
    items: (Array.isArray(overviews) ? overviews : [])
      .filter((item) => typeof item?.id === "string" && !denied.has(item.id.toLowerCase()))
      .filter((item) => (item as { state?: unknown }).state === undefined || item.state === "active")
      .map((item) => ({ id: item.id, title: String(item.title ?? ""), category: String(item.category ?? "Unsupported") })),
  };
}

async function health(client: OnePasswordSdkClient, input: Extract<OnePasswordOperationInput, { operation: "provider_health" }>)
  : Promise<OnePasswordHealthResult> {
  const overview = await client.vaults.getOverview(input.vaultId);
  if (!overview || typeof overview.id !== "string" || overview.id.toLowerCase() !== input.vaultId.toLowerCase()) {
    throw new OnePasswordOperationError("not_found");
  }
  return { vaultVisible: true };
}

export async function runOnePasswordOperation(client: OnePasswordSdkClient, input: OnePasswordOperationInput)
  : Promise<OnePasswordOperationResult> {
  switch (input.operation) {
    case "provider_verify": return verify(client, input);
    case "provider_resolve": return resolve(client, input);
    case "provider_list": return list(client, input);
    case "provider_health": return health(client, input);
    default: throw new OnePasswordOperationError("invalid_request");
  }
}
