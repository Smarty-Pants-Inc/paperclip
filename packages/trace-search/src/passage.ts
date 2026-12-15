import { createHash } from "node:crypto";
import { credentialMatches } from "./credential-check.js";
import { secretToolMatches } from "./secret-tools.js";
import { LIMITS } from "./spec.js";

/** One passage line from the trace reader (the shared NDJSON contract). */
export type Passage = {
  /** The reader's vector key, used verbatim: <run_id>#<seq> or <run_id>#<seq>.<k> for a split piece. */
  id: string;
  run_id: string;
  session_id?: string | null;
  company_id: string;
  agent_id?: string | null;
  agent_name?: string | null;
  /** The first entry of the passage (the reader packs short entries of one turn). */
  seq: number;
  /** The last entry packed into this passage, when the reader packed several. */
  seq_end?: number | null;
  part_index?: number | null;
  entry_type?: string | null;
  ts?: string | null;
  /** First and last entry times of a packed passage (ISO-8601); ts when absent. */
  ts_start?: string | null;
  ts_end?: string | null;
  role?: string | null;
  tool?: string | null;
  text: string;
  /** The reader's own bge token count (special tokens included). */
  tokens?: number | null;
  /** The packed entries: [{seq, ts, part, bytes}], from the reader. */
  entries?: unknown;
  link?: string | null;
  source?: unknown;
  part?: unknown;
  sealed?: boolean | null;
  client?: unknown;
  /** The reader marks every passage false; anything else is refused (secret-tools.ts). */
  secret_tool?: unknown;
};

export type PassageParse =
  | { kind: "passage"; passage: Passage }
  | { kind: "client" }
  | { kind: "empty" }
  | { kind: "invalid"; reason: string };

const str = (value: unknown) => typeof value === "string" && value.length > 0 ? value : null;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
/** The reader's id: <run_id>#<seq> or <run_id>#<seq>.<k> for a split piece, nothing else. */
const KEY = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}#\d{1,9}(?:\.\d{1,6})?$/;

/** Parse one NDJSON line. Client lines are dropped by contract; blank text has nothing to search. */
export function parsePassageLine(line: string): PassageParse {
  const trimmed = line.trim();
  if (!trimmed) return { kind: "empty" };
  let value: unknown;
  try { value = JSON.parse(trimmed); }
  catch { return { kind: "invalid", reason: "json" }; }
  if (!value || typeof value !== "object" || Array.isArray(value)) return { kind: "invalid", reason: "not_object" };
  const row = value as Record<string, unknown>;
  if (row.client !== undefined && row.client !== null && row.client !== false) return { kind: "client" };
  if (typeof row.run_id !== "string" || !UUID.test(row.run_id)) return { kind: "invalid", reason: "run_id" };
  // The key is the reader's full id, split suffix included; never derived here (pieces would overwrite each other).
  if (typeof row.id !== "string" || !KEY.test(row.id) || !row.id.startsWith(`${row.run_id}#`)) return { kind: "invalid", reason: "id" };
  if (typeof row.company_id !== "string" || !UUID.test(row.company_id)) return { kind: "invalid", reason: "company_id" };
  if (typeof row.seq !== "number" || !Number.isInteger(row.seq) || row.seq < 0) return { kind: "invalid", reason: "seq" };
  if (typeof row.text !== "string") return { kind: "invalid", reason: "text" };
  // A passage with nothing to search is malformed reader output, refused like any other (a blank LINE is "empty").
  if (!row.text.trim()) return { kind: "invalid", reason: "text_blank" };
  return { kind: "passage", passage: row as unknown as Passage };
}

/** Idempotent key: the reader's id, verbatim. A re-ingest of the same passage replaces it. */
export function passageKey(passage: Pick<Passage, "id">): string {
  return passage.id;
}

/** What logs may say about a passage: a hash of its id, never the id or any other value of it. */
export function passageIdHash(passage: Pick<Passage, "id">): string {
  return createHash("sha256").update(String(passage.id)).digest("hex").slice(0, 16);
}

/** What logs may say about a line that is not a valid passage: a hash of the whole line. */
export function lineHash(line: string): string {
  return createHash("sha256").update(line).digest("hex").slice(0, 16);
}

/** The reader's roles and entry types (the searchable blocks it emits). */
export const ROLES = ["user", "assistant", "tool_call", "tool_result"] as const;
export const ENTRY_TYPES = ["message", "compaction", "branch_summary", "custom_message"] as const;
const TOOL = /^[A-Za-z0-9_.:-]{1,128}$/;
/** The shapes a stored field may have (also checked on search filters and returned hits). */
export const isUuid = (value: unknown): value is string => typeof value === "string" && UUID.test(value);
export const isRole = (value: unknown): value is string => typeof value === "string" && (ROLES as readonly string[]).includes(value);
export const isToolName = (value: unknown): value is string => typeof value === "string" && TOOL.test(value);
export const isPassageKey = (value: unknown): value is string => typeof value === "string" && KEY.test(value);
const ISO_TIME = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})$/;
/** A relative path inside the run's own folder, with an optional byte range: receipt.json#11783-58334. */
const COMPACT_SOURCE = /^[A-Za-z0-9._-]{1,128}(?:\/[A-Za-z0-9._-]{1,128}){0,7}(?:#\d{1,15}-\d{1,15})?$/;
const COMPACT_SOURCE_MAX_BYTES = 256;

/**
 * Compact source for citation only: the part after the run's own path segment
 * (for example receipt.json#261762-301835). Company, agent and run are already in
 * the metadata, so the shared prefix is not stored on every vector.
 */
export function compactSource(passage: Pick<Passage, "source" | "run_id">): string | undefined {
  if (typeof passage.source !== "string") return undefined;
  const marker = `/${passage.run_id}/`;
  const at = passage.source.lastIndexOf(marker);
  return at >= 0 ? passage.source.slice(at + marker.length) : passage.source;
}

/**
 * Logical size of one vector's metadata as this package counts it everywhere (ingest
 * batching and reports, and the measure command): each key name plus its value, in
 * UTF-8 bytes, with numbers counted as their decimal digits. No JSON punctuation or
 * escaping. A model of what S3 Vectors bills, not its meter.
 */
export function metadataLogicalBytes(metadata: Record<string, string | number>): number {
  let bytes = 0;
  for (const [key, value] of Object.entries(metadata)) bytes += Buffer.byteLength(key) + Buffer.byteLength(String(value));
  return bytes;
}

export type StoredRecord = { key: string; metadata: Record<string, string | number> };
export type StoredRecordResult =
  | { ok: true; record: StoredRecord }
  /** reason names fields and pattern names only, never a value. */
  | { ok: false; secret: boolean; reason: string };

/**
 * The only fields a vector stores, each with a fixed shape: the key, run_id,
 * session_id and agent_id (UUIDs), role and entry_type (the reader's values), tool (a
 * tool name), ts_start and ts_end (epoch ms from ISO times), source (a compact relative
 * path) and text. Every other field of the line is never stored. Every input to a
 * stored field is checked first with credentialMatches (the reader's patterns and the
 * product's redaction rules, credential-check.ts): one match anywhere refuses the passage,
 * and so does a value outside its shape.
 */
export function storedRecord(passage: Passage): StoredRecordResult {
  // The result of a 1Password tool is never stored, whatever its text looks like (secret-tools.ts).
  const secretTools = secretToolMatches(passage);
  if (secretTools.length) return { ok: false, secret: true, reason: `secret_tool:${secretTools.join("+")}` };
  const inputs: Record<string, unknown> = {
    key: passage.id, run_id: passage.run_id, session_id: passage.session_id, agent_id: passage.agent_id,
    role: passage.role, tool: passage.tool, entry_type: passage.entry_type,
    ts: passage.ts, ts_start: passage.ts_start, ts_end: passage.ts_end, source: passage.source, text: passage.text,
  };
  const secrets = Object.entries(inputs).flatMap(([field, value]) => {
    if (value === undefined || value === null) return [];
    const text = typeof value === "string" ? value : JSON.stringify(value);
    const names = credentialMatches(text);
    return names.length ? [`${field}:${names.join("+")}`] : [];
  });
  if (secrets.length) return { ok: false, secret: true, reason: `secret_pattern:${secrets.join(",")}` };

  const badShape: string[] = [];
  const shaped = (field: string, valid: (value: string) => boolean): string | undefined => {
    const value = inputs[field];
    if (value === undefined || value === null) return undefined;
    if (typeof value === "string" && valid(value)) return value;
    badShape.push(field);
    return undefined;
  };
  const uuid = (value: string) => UUID.test(value);
  const run_id = shaped("run_id", uuid);
  const session_id = shaped("session_id", uuid);
  const agent_id = shaped("agent_id", uuid);
  const role = shaped("role", value => (ROLES as readonly string[]).includes(value));
  const tool = shaped("tool", value => TOOL.test(value));
  const entry_type = shaped("entry_type", value => (ENTRY_TYPES as readonly string[]).includes(value));
  const time = (field: string) => {
    const value = shaped(field, text => ISO_TIME.test(text) && Number.isFinite(Date.parse(text)));
    return value === undefined ? undefined : Date.parse(value);
  };
  const ts = time("ts"), tsStart = time("ts_start"), tsEnd = time("ts_end");
  let source: string | undefined;
  if (inputs.source !== undefined && inputs.source !== null) {
    source = compactSource(passage);
    if (source === undefined || !COMPACT_SOURCE.test(source) || Buffer.byteLength(source) > COMPACT_SOURCE_MAX_BYTES) {
      badShape.push("source");
      source = undefined;
    }
  }
  if (!KEY.test(passage.id) || run_id === undefined) badShape.push("key");
  if (badShape.length) return { ok: false, secret: false, reason: `metadata_shape:${[...new Set(badShape)].join(",")}` };

  const start = tsStart ?? ts, end = tsEnd ?? start;
  const metadata: Record<string, string | number | undefined> = {
    // Filterable.
    run_id, session_id, agent_id, role, tool, entry_type,
    // Epoch milliseconds, filterable for since/until.
    ts_start: start, ts_end: end,
    // Non-filterable (text is the BM25 field).
    text: passage.text,
    // Citation only; never returned to agents. Everything else the tool shows is derived at
    // query time: the time from ts_start, the agent name and link from agent_id and run_id,
    // and seq and part from the key.
    source,
  };
  return { ok: true, record: { key: passage.id, metadata: Object.fromEntries(
    Object.entries(metadata).filter((entry): entry is [string, string | number] => entry[1] !== undefined)) } };
}

/** Whether the text fits the index's full-text field (S3 Vectors limit); larger is refused, never cut. */
export function fitsTextField(text: string): boolean {
  return Buffer.byteLength(text, "utf8") <= LIMITS.fullTextFieldBytes;
}
