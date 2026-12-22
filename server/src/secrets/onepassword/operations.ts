import { createHash } from "node:crypto";
import {
  AuthExpiredError,
  DesktopSessionExpiredError,
  RateLimitExceededError,
  type Client,
  type ItemField,
  type ResolveReferenceError,
} from "@1password/sdk";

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
  secrets: Pick<Client["secrets"], "resolveAll">;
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
 * Each typed error `secrets.resolveAll` can return for one reference (SDK 0.5.0 `ResolveReferenceError`), mapped to
 * a safe code. The record is exhaustive: a type added or removed by another SDK version fails the typecheck.
 */
export const ONEPASSWORD_RESOLVE_ERROR_CODES: Record<ResolveReferenceError["type"], OnePasswordSafeCode> = {
  parsing: "invalid_request",
  fieldNotFound: "not_found",
  vaultNotFound: "not_found",
  tooManyVaults: "invalid_request",
  itemNotFound: "not_found",
  tooManyItems: "invalid_request",
  tooManyMatchingFields: "invalid_request",
  noMatchingSections: "not_found",
  incompatibleTOTPQueryParameterField: "provider_unavailable",
  unableToGenerateTotpCode: "provider_unavailable",
  sSHKeyMetadataNotFound: "provider_unavailable",
  unsupportedFileFormat: "provider_unavailable",
  incompatibleSshKeyQueryParameterField: "provider_unavailable",
  unableToParsePrivateKey: "provider_unavailable",
  unableToFormatPrivateKeyToOpenSsh: "provider_unavailable",
  other: "provider_unavailable",
};

/** Maps any failure to a safe code. The SDK's own text is read here only to classify it; it is never returned. */
export function onePasswordSafeCode(error: unknown): OnePasswordSafeCode {
  if (error instanceof OnePasswordOperationError) return error.code;
  if (error instanceof RateLimitExceededError) return "throttled";
  if (error instanceof AuthExpiredError || error instanceof DesktopSessionExpiredError) return "access_denied";
  const message = error instanceof Error ? error.message : typeof error === "string" ? error : "";
  if (/rate.?limit|too many requests|\b429\b/i.test(message)) return "throttled";
  if (/forbidden|permission|access denied|not authori[sz]ed|unauthori[sz]ed|\b40[13]\b/i.test(message)) return "access_denied";
  if (/not found|no such|does not exist|\b404\b/i.test(message)) return "not_found";
  if (/too many|more than one|ambiguous|invalid|malformed|parse|parsing/i.test(message)) return "invalid_request";
  return "provider_unavailable";
}

function sectionOf(field: Pick<ItemField, "sectionId">): string | null {
  return typeof field.sectionId === "string" && field.sectionId.length > 0 ? field.sectionId : null;
}

function hasTag(tags: unknown, tag: string): boolean {
  return Array.isArray(tags) && tags.some((entry) => typeof entry === "string" && entry.trim().toLowerCase() === tag);
}

async function verify(client: OnePasswordSdkClient, input: Extract<OnePasswordOperationInput, { operation: "provider_verify" }>)
  : Promise<OnePasswordVerifyResult> {
  // One read: the item by its vault and item ids. The field is found by its own id and its section's id, never by a label.
  const item = await client.items.get(input.vaultId, input.itemId);
  const fields = Array.isArray(item?.fields) ? item.fields : [];
  const matches = fields.filter((field) => field?.id === input.fieldId && sectionOf(field) === (input.sectionId ?? null));
  if (matches.length === 0) throw new OnePasswordOperationError("not_found");
  if (matches.length > 1) throw new OnePasswordOperationError("invalid_request");
  const field = matches[0]!;
  const value = typeof field.value === "string" ? field.value : "";
  const bytes = Buffer.from(value, "utf8");
  // An archived item reports its state when the SDK gives one; the live test proves how an archived item reads.
  const state = (item as unknown as { state?: unknown }).state;
  return {
    vaultId: String(item.vaultId ?? ""),
    itemId: String(item.id ?? ""),
    sectionId: sectionOf(field),
    fieldId: field.id,
    fieldType: String(field.fieldType ?? "Unsupported"),
    blank: value.trim() === "",
    byteLength: bytes.byteLength,
    sha256: createHash("sha256").update(bytes).digest("hex"),
    archived: state === "archived",
    carriesServiceTags: ONEPASSWORD_SERVICE_TAGS.every((tag) => hasTag(item.tags, tag)),
    fitsConnectorResultLimit: JSON.stringify(item).length <= ONEPASSWORD_CONNECTOR_RESULT_LIMIT,
  };
}

async function resolve(client: OnePasswordSdkClient, input: Extract<OnePasswordOperationInput, { operation: "provider_resolve" }>)
  : Promise<OnePasswordResolveResult> {
  const unique = [...new Set(input.references)];
  if (unique.length === 0) return { results: [] };
  // Always `resolveAll`, also for one reference: per reference it returns the value with its item and vault ids,
  // or a typed error. A failure of the whole call throws and is mapped by the caller.
  const response = await client.secrets.resolveAll(unique);
  const individual = response?.individualResponses ?? {};
  return {
    results: input.references.map((reference): OnePasswordResolvedReference => {
      const entry = Object.prototype.hasOwnProperty.call(individual, reference) ? individual[reference] : undefined;
      if (!entry) return { reference, ok: false, code: "provider_unavailable" };
      if (entry.error) {
        const code = ONEPASSWORD_RESOLVE_ERROR_CODES[entry.error.type as ResolveReferenceError["type"]] ?? "provider_unavailable";
        return { reference, ok: false, code };
      }
      const content = entry.content;
      if (!content || typeof content.secret !== "string" || typeof content.itemId !== "string" || typeof content.vaultId !== "string") {
        return { reference, ok: false, code: "provider_unavailable" };
      }
      return { reference, ok: true, value: content.secret, itemId: content.itemId, vaultId: content.vaultId };
    }),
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
