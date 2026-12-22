import { GetObjectCommand, S3Client } from "@aws-sdk/client-s3";

/**
 * The outside ingest job writes one JSON object per company at a configured S3 URI:
 * `{ format: "trace-search-deny/v2", company_id, runs: { "<run uuid>": { conversation, reason, minute, pass } }, unknown: { "<run uuid>": minute } }`.
 * The conversation of a run in `runs` met client data, so none of its passages may be returned. For a run in `unknown` the job
 * cannot tell yet; it is withheld the same way until the job settles it. The older `trace-search-deny/v1` has no `unknown` map.
 *
 * The location is deployment configuration, not an agent argument:
 * PAPERCLIP_TRACE_SEARCH_DENY_URIS is a comma-separated list of "<company uuid>=s3://<bucket>/<key>" entries.
 * A company with no entry has trace search disabled (definition omitted, direct calls refuse).
 * The object is read once per search call with a plain S3 GetObject client using the same query-role
 * credentials provider as the trace search's S3 Vectors client, never the deployment's general
 * storage provider (whose credentials must not reach this separate bucket) and never the host's own
 * default credentials: without a query role (PAPERCLIP_TRACE_SEARCH_QUERY_ROLE_ARN) search is refused.
 */
export const TRACE_SEARCH_DENY_FORMAT = "trace-search-deny/v2";
const TRACE_SEARCH_DENY_FORMAT_V1 = "trace-search-deny/v1";
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const MAX_DENY_LIST_BYTES = 4 * 1024 * 1024;
/** The whole read: the role, the request and the body. The object is small and in the same region. */
const DENY_LIST_DEADLINE_MS = 10_000;

export type TraceSearchDenyLocation = { bucket: string; key: string };
export type TraceSearchQueryIdentity = {
  region: string;
  credentials?: () => Promise<{ accessKeyId: string; secretAccessKey: string; sessionToken?: string; expiration?: Date }>;
};

function isPlainRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function parseS3Uri(uri: string): TraceSearchDenyLocation {
  const invalid = () => new Error("trace_search_deny_uris_invalid");
  if (!uri.startsWith("s3://")) throw invalid();
  const rest = uri.slice(5);
  const slash = rest.indexOf("/");
  if (slash <= 0 || slash === rest.length - 1) throw invalid();
  const bucket = rest.slice(0, slash);
  const key = rest.slice(slash + 1);
  if (bucket.length < 3 || bucket.length > 63 || !/^[a-z0-9][a-z0-9.-]*[a-z0-9]$/.test(bucket)) throw invalid();
  if (!key || key.startsWith("/") || /[\s?#]/.test(key)) throw invalid();
  return { bucket, key };
}

/** The S3 object location configured for this company, or null when none is configured. Throws on a malformed setting. */
export function traceSearchDenyLocation(companyId: string, env: NodeJS.ProcessEnv = process.env): TraceSearchDenyLocation | null {
  const raw = env.PAPERCLIP_TRACE_SEARCH_DENY_URIS?.trim();
  if (!raw) return null;
  const company = companyId.trim().toLowerCase();
  if (!UUID.test(company)) throw new Error("trace_search_deny_uris_invalid");
  let found: TraceSearchDenyLocation | null = null;
  for (const entry of raw.split(",")) {
    const item = entry.trim();
    if (!item) throw new Error("trace_search_deny_uris_invalid");
    const separator = item.indexOf("=");
    if (separator <= 0) throw new Error("trace_search_deny_uris_invalid");
    const id = item.slice(0, separator).trim().toLowerCase();
    const uri = item.slice(separator + 1).trim();
    if (!UUID.test(id)) throw new Error("trace_search_deny_uris_invalid");
    const location = parseS3Uri(uri);
    if (id !== company) continue;
    if (found !== null) throw new Error("trace_search_deny_uris_invalid");
    found = location;
  }
  return found;
}

/** Parse one company's deny list; every malformed shape refuses, never falls back to an empty list. */
export function parseTraceSearchDenyList(value: unknown, companyId: string): Set<string> {
  if (!isPlainRecord(value)) throw new Error("trace_search_deny_list_invalid");
  if (value.format !== TRACE_SEARCH_DENY_FORMAT && value.format !== TRACE_SEARCH_DENY_FORMAT_V1) throw new Error("trace_search_deny_list_invalid");
  // Exactly the newer form has the map of unsettled runs: a list whose form and content disagree is not trusted.
  if (value.format === TRACE_SEARCH_DENY_FORMAT ? !isPlainRecord(value.unknown) : "unknown" in value) {
    throw new Error("trace_search_deny_list_invalid");
  }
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
  for (const [runId, minute] of Object.entries(isPlainRecord(value.unknown) ? value.unknown : {})) {
    if (!UUID.test(runId) || typeof minute !== "string" || !minute.trim()) throw new Error("trace_search_deny_list_invalid");
    runs.add(runId.toLowerCase());
  }
  return runs;
}

async function readObjectText(body: unknown, signal: AbortSignal): Promise<string> {
  if (!body || typeof (body as AsyncIterable<unknown>)[Symbol.asyncIterator] !== "function") {
    throw new Error("trace_search_deny_list_unreadable");
  }
  const stream = body as AsyncIterable<Uint8Array | Buffer> & { destroy?: () => void };
  if (signal.aborted) stream.destroy?.();
  else signal.addEventListener("abort", () => stream.destroy?.(), { once: true });
  const chunks: Buffer[] = [];
  let total = 0;
  for await (const chunk of stream) {
    const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += bytes.length;
    if (total > MAX_DENY_LIST_BYTES) {
      stream.destroy?.();
      throw new Error("trace_search_deny_list_invalid");
    }
    chunks.push(bytes);
  }
  return Buffer.concat(chunks).toString("utf8");
}

/**
 * Read and validate this company's deny list once for one search call. Any unreadable object,
 * malformed document, or document for another company throws a fixed code; the tool maps that
 * to its unavailable refusal (fail closed, never unfiltered results). A read that is not done
 * within the deadline is refused the same way, and its connection is closed.
 */
export async function traceSearchDenyRuns(companyId: string, identity: TraceSearchQueryIdentity): Promise<Set<string>> {
  const location = traceSearchDenyLocation(companyId);
  if (!location) throw new Error("trace_search_deny_location_unset");
  if (!identity.credentials) throw new Error("trace_search_deny_query_role_unset");
  const client = new S3Client({ region: identity.region, credentials: identity.credentials });
  const abort = new AbortController();
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_resolve, reject) => {
    timer = setTimeout(() => reject(new Error("trace_search_deny_list_timeout")), DENY_LIST_DEADLINE_MS);
  });
  const read = async () => {
    const output = await client.send(new GetObjectCommand({ Bucket: location.bucket, Key: location.key }), { abortSignal: abort.signal });
    return readObjectText(output.Body, abort.signal);
  };
  let text: string;
  try {
    text = await Promise.race([read(), deadline]);
  } catch (error) {
    if (error instanceof Error && ["trace_search_deny_list_invalid", "trace_search_deny_list_timeout"].includes(error.message)) throw error;
    throw new Error("trace_search_deny_list_unreadable");
  } finally {
    clearTimeout(timer);
    abort.abort();
    client.destroy();
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error("trace_search_deny_list_invalid");
  }
  return parseTraceSearchDenyList(parsed, companyId);
}
