import type { Readable } from "node:stream";
import { loadStorageConfig } from "../../storage/config.js";
import { createStorageProviderFromConfig } from "../../storage/provider-registry.js";

/**
 * The outside ingest job writes one JSON object per company at a fixed object-store key:
 * `{ format: "trace-search-deny/v1", company_id, runs: { "<run uuid>": { conversation, reason, minute, pass } } }`.
 * A listed run's conversation later met client data, so none of its passages may be returned.
 *
 * The location is deployment configuration, not an agent argument:
 * PAPERCLIP_TRACE_SEARCH_DENY_KEYS is a comma-separated list of "<company uuid>=<object key>" entries.
 * A company with no entry has trace search disabled (definition omitted, direct calls refuse).
 * The object is read once per search call through the deployment's configured storage provider
 * (PAPERCLIP_STORAGE_*: local disk or S3, bucket, prefix, region, endpoint), at a path relative to
 * the configured storage prefix.
 */
export const TRACE_SEARCH_DENY_FORMAT = "trace-search-deny/v1";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_DENY_LIST_BYTES = 4 * 1024 * 1024;

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

/** The object key configured for this company, or null when none is configured. Throws on a malformed setting. */
export function traceSearchDenyObjectKey(companyId: string, env: NodeJS.ProcessEnv = process.env): string | null {
  const raw = env.PAPERCLIP_TRACE_SEARCH_DENY_KEYS?.trim();
  if (!raw) return null;
  const company = companyId.trim().toLowerCase();
  if (!UUID.test(company)) throw new Error("trace_search_deny_keys_invalid");
  let found: string | null = null;
  for (const entry of raw.split(",")) {
    const item = entry.trim();
    if (!item) continue;
    const separator = item.indexOf("=");
    if (separator <= 0) throw new Error("trace_search_deny_keys_invalid");
    const id = item.slice(0, separator).trim().toLowerCase();
    const objectKey = item.slice(separator + 1).trim();
    if (!UUID.test(id) || !objectKey) throw new Error("trace_search_deny_keys_invalid");
    if (id !== company) continue;
    if (found !== null) throw new Error("trace_search_deny_keys_invalid");
    found = objectKey;
  }
  return found;
}

/** Parse one company's deny list; every malformed shape refuses, never falls back to an empty list. */
export function parseTraceSearchDenyList(value: unknown, companyId: string): Set<string> {
  if (!isPlainRecord(value)) throw new Error("trace_search_deny_list_invalid");
  if (value.format !== TRACE_SEARCH_DENY_FORMAT) throw new Error("trace_search_deny_list_invalid");
  if (typeof value.company_id !== "string" || !UUID.test(value.company_id)) throw new Error("trace_search_deny_list_invalid");
  if (value.company_id.toLowerCase() !== companyId.trim().toLowerCase()) {
    throw new Error("trace_search_deny_list_company_mismatch");
  }
  if (!isPlainRecord(value.runs)) throw new Error("trace_search_deny_list_invalid");
  const runs = new Set<string>();
  for (const [runId, entry] of Object.entries(value.runs)) {
    if (!UUID.test(runId) || !isPlainRecord(entry)) throw new Error("trace_search_deny_list_invalid");
    for (const field of ["conversation", "reason", "minute", "pass"]) {
      if (typeof entry[field] !== "string" || !(entry[field] as string).trim()) throw new Error("trace_search_deny_list_invalid");
    }
    runs.add(runId.toLowerCase());
  }
  return runs;
}

async function readObjectText(stream: Readable): Promise<string> {
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of stream) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
    total += bytes.length;
    if (total > MAX_DENY_LIST_BYTES) {
      stream.destroy();
      throw new Error("trace_search_deny_list_invalid");
    }
    chunks.push(bytes);
  }
  return Buffer.concat(chunks).toString("utf8");
}

/**
 * Read and validate this company's deny list once for one search call. Any unreadable object,
 * malformed document, or document for another company throws a fixed code; the tool maps that
 * to its unavailable refusal (fail closed, never unfiltered results).
 */
export async function traceSearchDenyRuns(companyId: string): Promise<Set<string>> {
  const objectKey = traceSearchDenyObjectKey(companyId);
  if (!objectKey) throw new Error("trace_search_deny_location_unset");
  let text: string;
  try {
    const provider = createStorageProviderFromConfig(loadStorageConfig());
    const object = await provider.getObject({ objectKey });
    text = await readObjectText(object.stream);
  } catch (error) {
    if (error instanceof Error && error.message === "trace_search_deny_list_invalid") throw error;
    throw new Error("trace_search_deny_list_unreadable");
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("trace_search_deny_list_invalid");
  }
  return parseTraceSearchDenyList(parsed, companyId);
}
